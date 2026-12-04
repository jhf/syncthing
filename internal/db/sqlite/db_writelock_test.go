// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at http://mozilla.org/MPL/2.0/.

package sqlite

import (
	"bytes"
	"context"
	"log/slog"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/syncthing/syncthing/internal/db"
	"github.com/syncthing/syncthing/lib/protocol"
)

// lockLogBuffer collects log output written from several goroutines.
type lockLogBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *lockLogBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *lockLogBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// A tidy statement that holds the write lock past the bounded-step budget
// while an Update waits must leave INFO lines naming both: the holder (tidy)
// and the waiter (Update). yarlung 2026-11-28 07:35:47 logged only
// `PRAGMA wal_checkpoint(PASSIVE)` duration=12.66680797s; nothing said
// whether a writer stood behind it.
func TestWriteLockReportsHoldWithWaiters(t *testing.T) {
	var buf lockLogBuffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(old) })

	_, fdb := openTestFolderDB(t)
	p := attachWriterProbe(t, fdb.baseDB)
	stall := 3 * gcLiveHoldTarget
	var once sync.Once
	done := make(chan error, 1)
	p.before = func(q string) {
		// tidy's first locked step. (The checkpoint, yarlung's case, no
		// longer runs under the lock: db_checkpointer.go.)
		if !strings.Contains(strings.ToUpper(q), "FREELIST_COUNT") {
			return
		}
		once.Do(func() {
			go func() {
				done <- fdb.Update(protocol.LocalDeviceID, []protocol.FileInfo{genFile("behind-checkpoint", 1, 1)}, db.UpdateOptions{})
			}()
			// A slow locked step, with the Update parked on the lock.
			time.Sleep(stall)
		})
	}
	if err := runProbedTidy(context.Background(), fdb.baseDB); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Update never completed")
	}
	out := buf.String()
	var held, waited string
	for _, line := range strings.Split(out, "\n") {
		switch {
		case strings.Contains(line, "Database write lock held while writers waited"):
			held = line
		case strings.Contains(line, "Database write lock waited"):
			waited = line
		}
	}
	if held == "" {
		t.Fatalf("no INFO line for a %v hold with a writer waiting:\n%s", stall, out)
	}
	if !strings.Contains(held, "tidy") || !strings.Contains(held, "waiters=1") {
		t.Errorf("hold line does not name tidy with one waiter: %s", held)
	}
	if waited == "" || !strings.Contains(waited, "Update") {
		t.Errorf("wait line does not name the waiting Update: %q", waited)
	}
	t.Logf("%s\n%s", held, waited)
}

// Uncontended holds, however long, and short contended ones log nothing.
func TestWriteLockQuietWithoutContention(t *testing.T) {
	var buf lockLogBuffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(old) })

	l := writeLock{db: "test.db"}
	l.Lock()
	time.Sleep(2 * gcLiveHoldTarget)
	l.Unlock()

	l.Lock()
	go func() { time.Sleep(gcLiveHoldTarget / 10); l.Unlock() }()
	l.Lock()
	l.Unlock()

	if s := buf.String(); strings.Contains(s, "Database write lock") {
		t.Fatalf("logged without a long contended hold:\n%s", s)
	}
}

// A reported Update hold names the phase that took the time. yarlung
// 2026-11-29 06:12:17 logged `held=1m13.981599932s waiters=3
// holder="folderdb_update.go:220 sqlite.(*folderDB).Update"`: the call site
// covers the rows, the COMMIT and the in-Update WAL checkpoint, so the line
// could not say which one to fix. Here the COMMIT is stalled with an Update
// waiting; the hold line must attribute the stall to "commit".
func TestWriteLockHoldNamesSlowPhase(t *testing.T) {
	var buf lockLogBuffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(old) })

	_, fdb := openTestFolderDB(t)
	p := attachWriterProbe(t, fdb.baseDB)
	stall := 3 * gcLiveHoldTarget
	var once sync.Once
	done := make(chan error, 1)
	p.beforeCommit = func() {
		once.Do(func() {
			go func() {
				done <- fdb.Update(protocol.LocalDeviceID, []protocol.FileInfo{genFile("behind-commit", 1, 2)}, db.UpdateOptions{})
			}()
			time.Sleep(stall) // a COMMIT's fsync on busy spinning disks
		})
	}
	if err := fdb.Update(protocol.LocalDeviceID, []protocol.FileInfo{genFile("slow-commit", 1, 1)}, db.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("waiting Update never completed")
	}
	var held string
	for _, line := range strings.Split(buf.String(), "\n") {
		if strings.Contains(line, "Database write lock held while writers waited") {
			held = line
		}
	}
	if held == "" {
		t.Fatalf("no hold line for a %v COMMIT with a writer waiting:\n%s", stall, buf.String())
	}
	m := regexp.MustCompile(`commit=([0-9.]+)(ms|s)`).FindStringSubmatch(held)
	if m == nil {
		t.Fatalf("hold line does not break the hold into phases: %s", held)
	}
	d, _ := time.ParseDuration(m[1] + m[2])
	if d < stall {
		t.Errorf("hold line attributes %v to commit, want at least the %v stall: %s", d, stall, held)
	}
	t.Log(held)
}

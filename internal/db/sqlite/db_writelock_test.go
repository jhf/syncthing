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
	"runtime"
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

// TestUpdateHoldBreaksRowsIntoStatements: a reported Update hold sums its
// rows phase per statement. yarlung 2026-12-12 21:42:46 held the lock for
// 5m4.7s with rows(706)=5m2.68s and no way to tell which statement read
// from disk.
func TestUpdateHoldBreaksRowsIntoStatements(t *testing.T) {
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
				done <- fdb.Update(protocol.LocalDeviceID, []protocol.FileInfo{genFile("behind", 1, 2)}, db.UpdateOptions{})
			}()
			time.Sleep(stall)
		})
	}
	if err := fdb.Update(protocol.LocalDeviceID, []protocol.FileInfo{genFile("a", 3, 1), genFile("b", 2, 2)}, db.UpdateOptions{}); err != nil {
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
		if strings.Contains(line, "Database write lock held while writers waited") && strings.Contains(line, "rows(2)") {
			held = line
		}
	}
	if held == "" {
		t.Fatalf("no hold line for the two-row Update:\n%s", buf.String())
	}
	m := regexp.MustCompile(`detail="([^"]*)"`).FindStringSubmatch(held)
	if m == nil {
		t.Fatalf("hold line does not break the rows phase into statements: %s", held)
	}
	var sum time.Duration
	for _, step := range []string{"name", "version", "retire", "file", "blocklist", "blocks", "fileinfo", "global", "prep"} {
		sm := regexp.MustCompile(`(?:^| )` + step + `=(\S+)`).FindStringSubmatch(m[1])
		if sm == nil {
			t.Fatalf("detail lacks %s: %s", step, m[1])
		}
		d, err := time.ParseDuration(sm[1])
		if err != nil {
			t.Fatalf("detail %s=%q: %v", step, sm[1], err)
		}
		if d <= 0 && step != "blocks" {
			// Every statement ran twice; only blocks is skipped (remote
			// files are not block-indexed, local ones are).
			t.Errorf("detail %s=%v: the statement ran but no time was counted: %s", step, d, m[1])
		}
		sum += d
	}
	if runtime.GOOS == "linux" {
		// The rows phase's own storage I/O and CPU time, from the thread
		// it ran on: whether a slow phase read pages, wrote them, or waited.
		for _, f := range []string{"readPages", "writePages", "majflt", "cpu", "runqWait"} {
			if !regexp.MustCompile(`(?:^| )` + f + `=\S+`).MatchString(m[1]) {
				t.Errorf("detail lacks %s: %s", f, m[1])
			}
		}
	}
	rm := regexp.MustCompile(`rows\(2\)=(\S+)`).FindStringSubmatch(held)
	if rm == nil {
		t.Fatalf("no rows(2) phase: %s", held)
	}
	rows, _ := time.ParseDuration(rm[1])
	if sum > rows+time.Millisecond { // rows is rounded to the millisecond
		t.Errorf("statements sum to %v, more than the %v rows phase: %s", sum, rows, held)
	}
	t.Log(m[1], "sum", sum)
}

// A hold's detail belongs to that hold only.
func TestWriteLockDetailResetsPerHold(t *testing.T) {
	var l writeLock
	l.Lock()
	l.Detail("x")
	l.Unlock()
	l.Lock()
	if l.detail != "" {
		t.Errorf("Lock kept the previous hold's detail %q", l.detail)
	}
	l.Detail("y")
	l.Unlock()
	if !l.TryLock() {
		t.Fatal("TryLock failed on a free lock")
	}
	if l.detail != "" {
		t.Errorf("TryLock kept the previous hold's detail %q", l.detail)
	}
	l.Unlock()
}

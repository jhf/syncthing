// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package sqlite

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/syncthing/syncthing/internal/db"
	"github.com/syncthing/syncthing/lib/protocol"
)

// A WAL checkpoint must not keep writers waiting. On yarlung (2026-12-03
// bpftrace on sqlite3WalCheckpoint) checkpoints took up to 17.7 s (explicit
// PASSIVE, Update's periodic one and tidy's) and 26.9 s (the autocheckpoint
// inside a COMMIT), nearly all of it fsync, and each ran under updateLock:
// every Update queued behind it. Here the checkpoint statement stalls (the
// fsync on busy spinning disks) and an Update starts meanwhile; it must
// finish without waiting out the stall.
func TestCheckpointDoesNotHoldWriteLock(t *testing.T) {
	stall := 4 * gcLiveHoldTarget

	// armStall makes the first checkpoint statement stall and, at that
	// moment, starts an Update; the returned channel yields how long that
	// Update took.
	armStall := func(t *testing.T, fdb *folderDB) <-chan time.Duration {
		t.Helper()
		p := attachWriterProbe(t, fdb.baseDB)
		var once sync.Once
		took := make(chan time.Duration, 1)
		p.before = func(q string) {
			if !strings.Contains(strings.ToUpper(q), "WAL_CHECKPOINT") {
				return
			}
			once.Do(func() {
				go func() {
					t0 := time.Now()
					if err := fdb.Update(protocol.LocalDeviceID, []protocol.FileInfo{genFile("behind-checkpoint", 1, 999_999)}, db.UpdateOptions{}); err != nil {
						t.Error(err)
					}
					took <- time.Since(t0)
				}()
				time.Sleep(stall)
			})
		}
		return took
	}
	check := func(t *testing.T, took <-chan time.Duration) {
		t.Helper()
		select {
		case d := <-took:
			if d >= stall/2 {
				t.Errorf("an Update waited %v behind a %v checkpoint", d, stall)
			}
			t.Logf("Update behind a %v checkpoint took %v", stall, d)
		case <-time.After(10 * time.Second):
			t.Fatal("no checkpoint ran, or the Update never finished")
		}
	}

	t.Run("periodic", func(t *testing.T) {
		_, fdb := openTestFolderDB(t)
		took := armStall(t, fdb)
		fdb.updatePoints = updatePointsThreshold // the next Update's checkpoint is due
		if err := fdb.Update(protocol.LocalDeviceID, []protocol.FileInfo{genFile("due", 1, 1)}, db.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		check(t, took)
	})

	t.Run("tidy", func(t *testing.T) {
		_, fdb := openTestFolderDB(t)
		took := armStall(t, fdb)
		if err := runProbedTidy(context.Background(), fdb.baseDB); err != nil {
			t.Fatal(err)
		}
		check(t, took)
	})

	// The size threshold, which SQLite's autocheckpoint applied inside the
	// COMMIT that crossed it.
	t.Run("threshold", func(t *testing.T) {
		t.Setenv("STDBWALAUTOCHECKPOINTMIB", "1")
		_, fdb := openTestFolderDB(t)
		took := armStall(t, fdb)
		for round := range 20 {
			fdb.updatePoints = 0 // only the threshold may trigger
			files := make([]protocol.FileInfo, 0, 100)
			for i := range 100 {
				files = append(files, genFile(fmt.Sprintf("r%02d/f%03d", round, i), 4, round*100+i+1))
			}
			if err := fdb.Update(protocol.LocalDeviceID, files, db.UpdateOptions{}); err != nil {
				t.Fatal(err)
			}
			select {
			case d := <-took:
				if d >= stall/2 {
					t.Errorf("an Update waited %v behind a %v checkpoint", d, stall)
				}
				t.Logf("round %d: Update behind a %v checkpoint took %v", round, stall, d)
				return
			case <-time.After(100 * time.Millisecond):
			}
		}
		backlog, mx, _ := walBacklog(fdb.path)
		t.Fatalf("no checkpoint over a 1 MiB threshold: WAL backlog %d of %d frames", backlog, mx)
	})
}

// A checkpoint that reaches the WAL end does not shrink the file: SQLite
// only rewinds the WAL when no reader holds a read mark, and truncates it
// only on a connection with a journal_size_limit. yarlung on dev.211
// (2026-12-04 22:47 to 23:48): four complete checkpoints, mxFrame never
// reset, the WAL file grew to 505,903,072 bytes and approached the backstop
// limit, which only incomplete checkpoints armed. The backstop must follow
// the file size after every checkpoint.
func TestWALBackstopAfterCompleteCheckpoint(t *testing.T) {
	oldBytes, oldDelay, oldMax := walBackstopBytes, walBackstopFirstDelay, walBackstopMaxDelay
	walBackstopBytes, walBackstopFirstDelay, walBackstopMaxDelay = 1<<20, 20*time.Millisecond, 50*time.Millisecond
	t.Cleanup(func() { walBackstopBytes, walBackstopFirstDelay, walBackstopMaxDelay = oldBytes, oldDelay, oldMax })

	_, fdb := openTestFolderDB(t)
	for round := range 12 {
		files := make([]protocol.FileInfo, 0, 500)
		for i := range 500 {
			files = append(files, genFile(fmt.Sprintf("r%03d/f%04d", round, i), 4, round*500+i+1))
		}
		if err := fdb.Update(protocol.LocalDeviceID, files, db.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	if walSize(fdb.path) < walBackstopBytes {
		t.Fatalf("fixture did not grow the WAL past the limit: %d bytes", walSize(fdb.path))
	}
	fdb.requestCheckpoint(true)
	deadline := time.Now().Add(10 * time.Second)
	for walSize(fdb.path) >= walBackstopBytes {
		if time.Now().After(deadline) {
			backlog, mx, _ := walBacklog(fdb.path)
			t.Fatalf("WAL still %d bytes 10 s after a checkpoint (backlog %d of %d frames): backstop not armed", walSize(fdb.path), backlog, mx)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// No connection checkpoints inside a COMMIT: SQLite's autocheckpoint is
// off on every pool connection, and the checkpointer has the threshold.
func TestNoAutocheckpointInCommit(t *testing.T) {
	t.Setenv("STDBWALAUTOCHECKPOINTMIB", "")
	_, fdb := openTestFolderDB(t)
	ctx := context.Background()
	conns := make([]interface{ Close() error }, 0, 4)
	defer func() {
		for _, c := range conns {
			c.Close()
		}
	}()
	for range 4 { // distinct pool connections
		c, err := fdb.sql.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		conns = append(conns, c)
		var pages int
		if err := c.QueryRowContext(ctx, "PRAGMA wal_autocheckpoint").Scan(&pages); err != nil {
			t.Fatal(err)
		}
		if pages != 0 {
			t.Errorf("PRAGMA wal_autocheckpoint = %d on a pool connection, want 0", pages)
		}
	}
}

// Close stops the checkpointer: the goroutine exits, and a request after
// Close starts nothing (a checkpoint on a closed pool only logs errors).
func TestCloseStopsCheckpointer(t *testing.T) {
	_, fdb := openTestFolderDB(t)
	if err := fdb.Update(protocol.LocalDeviceID, []protocol.FileInfo{genFile("f", 1, 1)}, db.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	fdb.requestCheckpoint(true)
	c := &fdb.checkpointer
	c.mu.Lock()
	started, done := c.started, c.done
	c.mu.Unlock()
	if !started {
		t.Fatal("checkpointer not started by a write and a request")
	}
	if err := fdb.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("checkpointer goroutine still running after Close")
	}
	fdb.requestCheckpoint(true)
	c.mu.Lock()
	again := c.done != done
	c.mu.Unlock()
	if again {
		t.Error("a request after Close started a new checkpointer")
	}
}

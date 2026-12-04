// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package sqlite

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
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

// Writes that land during every lock-free pass keep it short of the WAL end,
// so the WAL never rewinds: yarlung on dev.211/212 checkpointed completely
// to 111,244 frames at 2026-12-05 07:15:24 and had 143,211 frames at 15:14
// with no rewind since 00:22. The cycle must still end with a rewind, by a
// final step under the write lock once the remainder is small, and the
// lock step must hold the lock only for that remainder.
func TestCheckpointCycleRewindsUnderConcurrentWrites(t *testing.T) {
	oldBytes := walBackstopBytes
	walBackstopBytes = 1 << 40 // the backstop must not be what rewinds it
	t.Cleanup(func() { walBackstopBytes = oldBytes })
	t.Setenv("STDBWALAUTOCHECKPOINTMIB", "1")

	_, fdb := openTestFolderDB(t)
	p := attachWriterProbe(t, fdb.baseDB)
	var seq atomic.Int64
	seq.Store(1_000_000)
	write := func(n int) {
		files := make([]protocol.FileInfo, 0, n)
		for range n {
			s := int(seq.Add(1))
			files = append(files, genFile(fmt.Sprintf("w/%d", s), 2, s))
		}
		if err := fdb.Update(protocol.LocalDeviceID, files, db.UpdateOptions{}); err != nil {
			t.Error(err)
		}
	}
	// Every lock-free pass ends short of the WAL end: a
	// write commits after the pass's snapshot (pinned here by a reader that
	// opens before the write and closes when the pass returns), and the
	// remainder is below the threshold, so nothing triggers another pass.
	// That is yarlung's state: a complete pass that a write overtook.
	var passes atomic.Int32
	var reader *sql.Conn
	isPassive := func(q string) bool { return strings.Contains(strings.ToUpper(q), "WAL_CHECKPOINT(PASSIVE)") }
	// The cycle's final step holds updateLock: no writer can land then.
	unlocked := func() bool { return !fdb.checkpointer.lockStep.Load() }
	var lockSteps atomic.Int32
	p.before = func(q string) {
		if isPassive(q) && !unlocked() {
			lockSteps.Add(1)
		}
		if !isPassive(q) || !unlocked() {
			return
		}
		passes.Add(1)
		// A read transaction (the pool's Begin is IMMEDIATE, a writer).
		ctx := context.Background()
		conn, err := fdb.sql.Conn(ctx)
		if err != nil {
			t.Error(err)
			return
		}
		var n int
		if _, err := conn.ExecContext(ctx, `BEGIN DEFERRED`); err != nil {
			t.Error(err)
		} else if err := conn.QueryRowContext(ctx, `SELECT count(*) FROM file_names`).Scan(&n); err != nil {
			t.Error(err)
		}
		reader = conn
		write(50)
	}
	p.after = func(q string, _ time.Duration) {
		if isPassive(q) && reader != nil {
			_, _ = reader.ExecContext(context.Background(), `ROLLBACK`)
			_ = reader.Close()
			reader = nil
		}
	}
	_, _, salt0, _ := walHeader(fdb.path)
	for range 10 {
		write(200)
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		_, mx, salt, ok := walHeader(fdb.path)
		if ok && salt != salt0 && mx < 1000 {
			if lockSteps.Load() == 0 {
				t.Fatalf("WAL rewound without a lock step (%d lock-free passes): the fixture let a pass catch up", passes.Load())
			}
			t.Logf("WAL rewound after %d lock-free passes and %d lock steps: mxFrame %d", passes.Load(), lockSteps.Load(), mx)
			break
		}
		if time.Now().After(deadline) {
			backlog, mx, _ := walBacklog(fdb.path)
			t.Fatalf("WAL not rewound 10 s after the threshold with writes during each pass: mxFrame %d, backlog %d, passes %d", mx, backlog, passes.Load())
		}
		write(1) // the rewind happens at the next write transaction
		time.Sleep(50 * time.Millisecond)
	}
}

// The lock step's frame budget follows its measured holds and grows only
// while cycles fail to rewind: a lock step over the hold target shrinks the
// budget in proportion, one under half of it doubles the budget, each cycle
// without a rewind doubles what the lock step may take, capped at the
// checkpoint threshold.
func TestCheckpointLockBudgetAdapts(t *testing.T) {
	c := &walCheckpointer{threshold: 32768}
	if got := c.allowedLockFrames(); got != 0 {
		t.Fatalf("unseeded budget allows %d frames under the lock, want 0", got)
	}
	c.lockBudget = 1000
	c.learnLockBudget(1000, 4*gcLiveHoldTarget)
	if c.lockBudget != 250 {
		t.Errorf("after a 4x overshoot on 1000 frames: budget %d, want 250", c.lockBudget)
	}
	c.learnLockBudget(1000, 100*gcLiveHoldTarget)
	if c.lockBudget != lockBudgetMin {
		t.Errorf("after a 100x overshoot: budget %d, want the floor %d", c.lockBudget, lockBudgetMin)
	}
	c.learnLockBudget(lockBudgetMin, gcLiveHoldTarget/4)
	if c.lockBudget != 2*lockBudgetMin {
		t.Errorf("after a quick lock step: budget %d, want %d", c.lockBudget, 2*lockBudgetMin)
	}
	c.learnLockBudget(1, gcLiveHoldTarget/4)
	if c.lockBudget != 2*lockBudgetMin {
		t.Errorf("a quick step on a tiny remainder grew the budget to %d", c.lockBudget)
	}
	c.escalation = 3
	if got := c.allowedLockFrames(); got != 8*2*lockBudgetMin {
		t.Errorf("escalation 3: allowed %d, want %d", got, 8*2*lockBudgetMin)
	}
	c.escalation = 30
	if got := c.allowedLockFrames(); got != c.threshold {
		t.Errorf("escalation 30: allowed %d, want the threshold %d", got, c.threshold)
	}
}

// A cycle that ends without a rewind is retried after a pause even when
// the backlog stays under the threshold (yarlung on dev.212: after the
// complete pass at 07:15:24 the backlog grew slowly, stayed under the
// 128 MiB threshold for 8 h, and nothing tried again). And each cycle that
// fails to rewind lets the lock step take twice the remainder: a remainder
// over the learned budget is reached by escalation, not by luck.
func TestCheckpointRetriesAndEscalatesUntilRewound(t *testing.T) {
	oldBytes := walBackstopBytes
	walBackstopBytes = 1 << 40
	t.Cleanup(func() { walBackstopBytes = oldBytes })

	_, fdb := openTestFolderDB(t)
	p := attachWriterProbe(t, fdb.baseDB)
	c := &fdb.checkpointer
	var seq atomic.Int64
	seq.Store(2_000_000)
	write := func(n int) {
		files := make([]protocol.FileInfo, 0, n)
		for range n {
			s := int(seq.Add(1))
			files = append(files, genFile(fmt.Sprintf("x/%d", s), 2, s))
		}
		if err := fdb.Update(protocol.LocalDeviceID, files, db.UpdateOptions{}); err != nil {
			t.Error(err)
		}
	}
	// Every lock-free pass is overtaken by 100 files (a reader opened
	// before the write pins the pass's snapshot until the pass returns);
	// the lock budget is pinned below that remainder, so only escalation
	// can reach it.
	isPassive := func(q string) bool { return strings.Contains(strings.ToUpper(q), "WAL_CHECKPOINT(PASSIVE)") }
	var lockSteps atomic.Int32
	var reader *sql.Conn
	p.before = func(q string) {
		if !isPassive(q) {
			return
		}
		if c.lockStep.Load() {
			lockSteps.Add(1)
			return
		}
		ctx := context.Background()
		conn, err := fdb.sql.Conn(ctx)
		if err != nil {
			t.Error(err)
			return
		}
		var n int
		if _, err := conn.ExecContext(ctx, `BEGIN DEFERRED`); err != nil {
			t.Error(err)
		} else if err := conn.QueryRowContext(ctx, `SELECT count(*) FROM file_names`).Scan(&n); err != nil {
			t.Error(err)
		}
		reader = conn
		write(100)
	}
	p.after = func(q string, _ time.Duration) {
		if isPassive(q) && reader != nil {
			_, _ = reader.ExecContext(context.Background(), `ROLLBACK`)
			_ = reader.Close()
			reader = nil
		}
	}
	write(100)
	_, _, salt0, _ := walHeader(fdb.path)
	c.lockBudget = lockBudgetMin // learned elsewhere; a remainder of 100 files is several times that
	fdb.requestCheckpoint(true)  // one forced cycle; after that only retries
	deadline := time.Now().Add(20 * time.Second)
	for {
		_, mx, salt, ok := walHeader(fdb.path)
		if ok && salt != salt0 {
			t.Logf("rewound after %d lock steps, mxFrame %d", lockSteps.Load(), mx)
			break
		}
		if time.Now().After(deadline) {
			backlog, mx, _ := walBacklog(fdb.path)
			t.Fatalf("no rewind 20 s after a forced cycle that failed: mxFrame %d, backlog %d, lock steps %d", mx, backlog, lockSteps.Load())
		}
		// A small write; its write-lock release pokes the checkpointer,
		// and the write after a completed lock step does the rewind.
		write(1)
		time.Sleep(20 * time.Millisecond)
	}
	if lockSteps.Load() == 0 {
		t.Fatal("rewound without a lock step: the fixture let a pass catch up")
	}
}

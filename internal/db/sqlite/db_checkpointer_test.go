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
	"log/slog"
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
	// A bound shrunk by an earlier overshoot relaxes after a rewound cycle.
	fdb.checkpointer.lockBound.Store(int64(gcLiveHoldTarget / 2))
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
			// The cycle logs and relaxes the bound after it saw the rewind.
			for end := time.Now().Add(5 * time.Second); fdb.checkpointer.bound() != gcLiveHoldTarget && time.Now().Before(end); {
				time.Sleep(10 * time.Millisecond)
			}
			if got := fdb.checkpointer.bound(); got != gcLiveHoldTarget {
				t.Fatalf("lock bound %v after a rewound cycle from %v, want %v", got, gcLiveHoldTarget/2, gcLiveHoldTarget)
			}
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

// A cycle that ends without a rewind is retried after a pause even when
// the backlog stays under the threshold: yarlung on dev.212, after the
// complete pass at 07:15:24 the backlog grew slowly, stayed under the
// 128 MiB threshold for 8 h, and nothing tried again.
func TestCheckpointRetriesUntilRewound(t *testing.T) {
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
	// The forced cycle fails: its two passes are slow (no lock step may
	// follow them) and overtaken by growing writes (outrun). Later passes
	// are quick, and only a retry runs one: the backlog stays far under
	// the threshold.
	isPassive := func(q string) bool { return strings.Contains(strings.ToUpper(q), "WAL_CHECKPOINT(PASSIVE)") }
	var slowPasses atomic.Int32
	slowPasses.Store(2)
	var overtake atomic.Int32
	var slowActive atomic.Bool
	var slowEnd atomic.Int64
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
		if slowPasses.Add(-1) < 0 {
			return
		}
		slowActive.Store(true)
		// A reader opened before the write pins the pass at the frames
		// before it, as a commit during a real pass does: the pass ends
		// behind the WAL end. Growing batches make the second pass leave
		// more than the first (outrun), and the sleep makes both too slow
		// for a lock step.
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
		write(200 * int(overtake.Add(1)))
		time.Sleep(2 * gcLiveHoldTarget)
	}
	p.after = func(q string, _ time.Duration) {
		if isPassive(q) && reader != nil {
			_, _ = reader.ExecContext(context.Background(), `ROLLBACK`)
			_ = reader.Close()
			reader = nil
			slowEnd.Store(time.Now().UnixNano())
			slowActive.Store(false)
		}
	}
	write(100)
	_, _, salt0, _ := walHeader(fdb.path)
	fdb.requestCheckpoint(true) // one forced cycle; after that only retries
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
		// and the write after a completed lock step does the rewind. Only
		// once the forced cycle has ended (a slow pass ran, none is
		// running, and none followed within a hold target): a write during
		// the cycle is one the fixture did not plan. The cycle stops as
		// outrun after one slow pass (Linux, modernc) or two (Mac, cgo).
		if overtake.Load() >= 1 && !slowActive.Load() && time.Since(time.Unix(0, slowEnd.Load())) > gcLiveHoldTarget {
			write(1)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// The lock step follows only a lock-free pass that finished within the
// lock bound, under the disk's load of that moment. dev.213 sized it by a
// frame budget learned earlier, and on yarlung (2026-12-05 16:49:55) a lock
// step with no pass before it held the lock 1m11.4 s for 67,107 frames
// while the disk was busy with the post-restart diff. Here every lock-free
// pass is slow (a busy disk): no lock step may run, however few frames
// remain.
func TestCheckpointLockStepOnlyAfterQuickPass(t *testing.T) {
	oldBytes := walBackstopBytes
	walBackstopBytes = 1 << 40
	t.Cleanup(func() { walBackstopBytes = oldBytes })

	_, fdb := openTestFolderDB(t)
	p := attachWriterProbe(t, fdb.baseDB)
	c := &fdb.checkpointer
	write := func(name string, seq int) {
		if err := fdb.Update(protocol.LocalDeviceID, []protocol.FileInfo{genFile(name, 1, seq)}, db.UpdateOptions{}); err != nil {
			t.Error(err)
		}
	}
	isPassive := func(q string) bool { return strings.Contains(strings.ToUpper(q), "WAL_CHECKPOINT(PASSIVE)") }
	var lockSteps, passes atomic.Int32
	var n atomic.Int64
	n.Store(3_000_000)
	p.before = func(q string) {
		if !isPassive(q) {
			return
		}
		if c.lockStep.Load() {
			lockSteps.Add(1)
			return
		}
		passes.Add(1)
		time.Sleep(2 * gcLiveHoldTarget) // the disk is slow
	}
	p.after = func(q string, _ time.Duration) {
		// A commit lands while the pass syncs: it never catches up by itself.
		if isPassive(q) && !c.lockStep.Load() {
			write(fmt.Sprintf("y/%d", n.Add(1)), int(n.Load()))
		}
	}
	write("y/first", 1)
	for range 3 {
		fdb.requestCheckpoint(true)
		time.Sleep(3 * gcLiveHoldTarget)
	}
	if got := lockSteps.Load(); got != 0 {
		t.Fatalf("%d lock steps after lock-free passes of %v each, bound %v", got, 2*gcLiveHoldTarget, c.bound())
	}
	if passes.Load() == 0 {
		t.Fatal("no lock-free pass ran")
	}
	t.Logf("%d lock-free passes, 0 lock steps", passes.Load())
}

// A lock step that overshoots the hold target shrinks the bound in
// proportion; rewound cycles double it back toward the target.
func TestCheckpointLockBoundAdapts(t *testing.T) {
	c := &walCheckpointer{}
	if c.bound() != gcLiveHoldTarget {
		t.Fatalf("initial bound %v, want %v", c.bound(), gcLiveHoldTarget)
	}
	c.learnLockBound(4 * gcLiveHoldTarget)
	if want := gcLiveHoldTarget / 4; c.bound() != want {
		t.Errorf("after a 4x overshoot: bound %v, want %v", c.bound(), want)
	}
	c.learnLockBound(gcLiveHoldTarget / 10)
	if want := gcLiveHoldTarget / 4; c.bound() != want {
		t.Errorf("a short hold changed the bound to %v, want %v", c.bound(), want)
	}
	c.relaxLockBound()
	if want := gcLiveHoldTarget / 2; c.bound() != want {
		t.Errorf("after a rewound cycle: bound %v, want %v", c.bound(), want)
	}
	c.relaxLockBound()
	c.relaxLockBound()
	if c.bound() != gcLiveHoldTarget {
		t.Errorf("after rewound cycles: bound %v, want at most the hold target %v", c.bound(), gcLiveHoldTarget)
	}
}

// A reader whose snapshot predates the WAL backlog pins it: PASSIVE copies
// nothing past that snapshot, and a lock step cannot change that (it stops
// writers, not readers). yarlung 2026-12-07 19:02:53 to 20:05:59: a full
// scan's index sweep held one read open, and the checkpointer ran 13,567
// lock steps that copied nothing, one every 253 ms, each an INFO line. Here
// a reader stays open while writes poke the checkpointer: no lock step may
// run, at most the pin's first and last cycle may log at INFO, and once
// the reader is gone the WAL must still rewind.
func TestCheckpointPinnedByReaderNeitherLocksNorFloods(t *testing.T) {
	oldBytes := walBackstopBytes
	walBackstopBytes = 1 << 40
	t.Cleanup(func() { walBackstopBytes = oldBytes })
	var buf lockLogBuffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(old) })

	_, fdb := openTestFolderDB(t)
	p := attachWriterProbe(t, fdb.baseDB)
	c := &fdb.checkpointer
	var lockSteps, passes atomic.Int32
	p.before = func(q string) {
		if !strings.Contains(strings.ToUpper(q), "WAL_CHECKPOINT(PASSIVE)") {
			return
		}
		if c.lockStep.Load() {
			lockSteps.Add(1)
		} else {
			passes.Add(1)
		}
	}
	seq := 4_000_000
	write := func(n int) {
		files := make([]protocol.FileInfo, 0, n)
		for range n {
			seq++
			files = append(files, genFile(fmt.Sprintf("p/%d", seq), 2, seq))
		}
		if err := fdb.Update(protocol.LocalDeviceID, files, db.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	write(100)
	// The sweep's read: opened now, before the backlog below.
	ctx := context.Background()
	reader, err := fdb.sql.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var n int
	if _, err := reader.ExecContext(ctx, `BEGIN DEFERRED`); err != nil {
		t.Fatal(err)
	}
	if err := reader.QueryRowContext(ctx, `SELECT count(*) FROM file_names`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	// Copy what precedes the reader, so every later pass finds only
	// pinned frames.
	fdb.requestCheckpoint(true)
	time.Sleep(2 * gcLiveHoldTarget)
	lockSteps.Store(0)
	passes.Store(0)
	infoLine := "level=INFO msg=\"WAL checkpoint cycle\""
	before := strings.Count(buf.String(), infoLine)
	pokes := 24
	for range pokes {
		write(20)
		fdb.requestCheckpoint(true)
		time.Sleep(gcLiveHoldTarget / 2)
	}
	infoDuring := strings.Count(buf.String(), infoLine) - before
	if passes.Load() < 3 {
		t.Fatalf("only %d lock-free passes while pinned: the fixture did not poke the checkpointer", passes.Load())
	}
	if got := lockSteps.Load(); got != 0 {
		t.Errorf("%d lock steps while a reader pinned the WAL (%d lock-free passes)", got, passes.Load())
	}
	// Tries at doubling ages of the pin, not at every poke.
	if got := int(passes.Load()); got > pokes/2 {
		t.Errorf("%d lock-free passes for %d pokes while pinned: every poke ran a cycle", got, pokes)
	}
	if infoDuring > 1 {
		t.Errorf("%d INFO cycle lines while pinned for %d passes, want at most the pin's start", infoDuring, passes.Load())
	}
	_, _ = reader.ExecContext(ctx, `ROLLBACK`)
	_ = reader.Close()
	_, _, salt0, _ := walHeader(fdb.path)
	deadline := time.Now().Add(10 * time.Second)
	for {
		write(1)
		fdb.requestCheckpoint(true)
		time.Sleep(gcLiveHoldTarget / 2)
		if _, _, salt, ok := walHeader(fdb.path); ok && salt != salt0 {
			break
		}
		if time.Now().After(deadline) {
			backlog, mx, _ := walBacklog(fdb.path)
			t.Fatalf("WAL not rewound 10 s after the reader closed: mxFrame %d, backlog %d", mx, backlog)
		}
	}
	if !strings.Contains(buf.String(), "outcome=pinned") {
		t.Error("no cycle reported outcome=pinned")
	}
	t.Logf("pinned: %d lock-free passes, 0 lock steps, %d INFO cycle lines", passes.Load(), infoDuring)
}

// The cycle waits one hold target for the write that rewinds the WAL; when
// that write comes later, the rewind is seen at the next poke and must
// relax the bound just the same. yarlung 2026-12-06: 2 of 327 cycles saw
// the rewind themselves while the WAL rewound before 10, and the bound,
// shrunk to 579 µs at 21:39, stayed there.
func TestCheckpointBoundRelaxesOnLateRewind(t *testing.T) {
	oldBytes := walBackstopBytes
	walBackstopBytes = 1 << 40
	t.Cleanup(func() { walBackstopBytes = oldBytes })

	_, fdb := openTestFolderDB(t)
	c := &fdb.checkpointer
	seq := 5_000_000
	write := func(n int) {
		files := make([]protocol.FileInfo, 0, n)
		for range n {
			seq++
			files = append(files, genFile(fmt.Sprintf("l/%d", seq), 2, seq))
		}
		if err := fdb.Update(protocol.LocalDeviceID, files, db.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	// The first salt the checkpointer reads is no rewind: a shrunk bound
	// stays until one happens. A checkpointer that has not read a salt
	// yet, as at every start, runs on a WAL whose salt is not zero.
	shrunk := gcLiveHoldTarget / 8
	{
		_, fresh := openTestFolderDB(t)
		fresh.stopCheckpointer()
		fresh.checkpointer = walCheckpointer{threshold: fresh.checkpointer.threshold}
		fc := &fresh.checkpointer
		fc.lockBound.Store(int64(shrunk))
		if _, _, salt, _ := walHeader(fresh.path); salt == 0 {
			t.Fatal("fixture: WAL salt is 0")
		}
		fresh.requestCheckpoint(false)
		time.Sleep(gcLiveHoldTarget)
		if fc.bound() != shrunk {
			t.Fatalf("lock bound %v after a checkpointer's first poke with no rewind, want %v kept", fc.bound(), shrunk)
		}
		fresh.stopCheckpointer()
	}
	write(200)
	// A forced cycle with no write after it: it catches up but cannot see
	// a rewind within its wait.
	fdb.requestCheckpoint(true)
	time.Sleep(3 * gcLiveHoldTarget)
	c.lockBound.Store(int64(shrunk))
	_, _, salt0, _ := walHeader(fdb.path)
	write(1) // rewinds the caught-up WAL; its release pokes the checkpointer
	if _, _, salt, _ := walHeader(fdb.path); salt == salt0 {
		t.Fatal("the write after a caught-up cycle did not rewind the WAL: fixture broken")
	}
	deadline := time.Now().Add(5 * time.Second)
	for c.bound() == shrunk && time.Now().Before(deadline) {
		write(1)
		time.Sleep(20 * time.Millisecond)
	}
	if got := c.bound(); got == shrunk {
		t.Fatalf("lock bound still %v 5 s after a rewind that came after the cycle's wait", got)
	}
}

// The lock step follows a quick pass because that pass measures the disk
// of this moment; a long wait for the lock makes it stale. yarlung
// 2026-12-06 21:39:04: a 103 µs pass, 1m32.1 s waiting for the lock behind
// an Update, then a hold of 1.82 s. A lock step that waited longer than
// the bound must release the lock without checkpointing.
func TestCheckpointLockStepSkippedAfterLongWait(t *testing.T) {
	oldBytes := walBackstopBytes
	walBackstopBytes = 1 << 40
	t.Cleanup(func() { walBackstopBytes = oldBytes })

	_, fdb := openTestFolderDB(t)
	p := attachWriterProbe(t, fdb.baseDB)
	c := &fdb.checkpointer
	isPassive := func(q string) bool { return strings.Contains(strings.ToUpper(q), "WAL_CHECKPOINT(PASSIVE)") }
	var lockSteps, passes atomic.Int32
	var hold sync.Once
	held := make(chan struct{})
	p.before = func(q string) {
		if !isPassive(q) {
			return
		}
		if c.lockStep.Load() {
			lockSteps.Add(1)
			return
		}
		passes.Add(1)
	}
	p.after = func(q string, _ time.Duration) {
		// After the first quick pass, another writer takes the lock for
		// longer than the bound; a commit lands first so a remainder is
		// left for a lock step.
		if !isPassive(q) || c.lockStep.Load() {
			return
		}
		hold.Do(func() {
			if err := fdb.Update(protocol.LocalDeviceID, []protocol.FileInfo{genFile("k/late", 1, 6_000_001)}, db.UpdateOptions{}); err != nil {
				t.Error(err)
			}
			fdb.updateLock.Lock()
			go func() {
				time.Sleep(4 * gcLiveHoldTarget)
				fdb.updateLock.Unlock()
				close(held)
			}()
		})
	}
	if err := fdb.Update(protocol.LocalDeviceID, []protocol.FileInfo{genFile("k/first", 1, 6_000_000)}, db.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	fdb.requestCheckpoint(true)
	select {
	case <-held:
	case <-time.After(10 * time.Second):
		t.Fatal("the fixture's lock hold never started: no lock-free pass ran")
	}
	time.Sleep(gcLiveHoldTarget)
	if got := lockSteps.Load(); got != 0 {
		t.Fatalf("%d lock steps after waiting %v for the lock, bound %v", got, 4*gcLiveHoldTarget, c.bound())
	}
	t.Logf("%d lock-free passes, 0 lock steps after a %v lock wait", passes.Load(), 4*gcLiveHoldTarget)
}

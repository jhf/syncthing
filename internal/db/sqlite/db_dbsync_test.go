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
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/syncthing/syncthing/internal/db"
	"github.com/syncthing/syncthing/lib/protocol"
)

// A lock-free pass that ends short of the WAL end leaves its pages unsynced
// in SQLite; the checkpointer syncs the database file after it, lock-free,
// so the lock step never pays for earlier passes. yarlung 2026-12-08 20:16
// to 2026-12-09 18:26: lock steps of 5.7 to 37.5 s after passes of 65 to
// 233 ms. Here every pass ends short (a reader pins the snapshot it starts
// with and writes land during the pass): each lock step must come after a
// sync of the database file, and no sync may run under the lock.
func TestCheckpointSyncsDBAfterShortPass(t *testing.T) {
	oldBytes := walBackstopBytes
	walBackstopBytes = 1 << 40
	t.Cleanup(func() { walBackstopBytes = oldBytes })
	t.Setenv("STDBWALAUTOCHECKPOINTMIB", "1")

	// Swapped before the database opens, restored after it closed: the
	// checkpointer goroutine reads it.
	var c *walCheckpointer
	var syncs, syncsUnderLock, lockSteps, unsyncedLockSteps atomic.Int32
	var syncedSinceLock atomic.Bool
	oldSync := checkpointDBSync
	t.Cleanup(func() { checkpointDBSync = oldSync })
	checkpointDBSync = func(s *baseDB, full bool) error {
		if c.lockStep.Load() {
			syncsUnderLock.Add(1)
		}
		err := oldSync(s, full)
		if err != nil {
			t.Errorf("syncing the database file through its held handle: %v", err)
		}
		syncs.Add(1)
		syncedSinceLock.Store(true)
		return err
	}

	_, fdb := openTestFolderDB(t)
	p := attachWriterProbe(t, fdb.baseDB)
	c = &fdb.checkpointer
	var seq atomic.Int64
	seq.Store(4_000_000)
	write := func(n int) {
		files := make([]protocol.FileInfo, 0, n)
		for range n {
			s := int(seq.Add(1))
			files = append(files, genFile(fmt.Sprintf("s/%d", s), 2, s))
		}
		if err := fdb.Update(protocol.LocalDeviceID, files, db.UpdateOptions{}); err != nil {
			t.Error(err)
		}
	}

	shortPasses(t, fdb, p, func() {
		write(50)
	}, func() {
		lockSteps.Add(1)
		if !syncedSinceLock.Swap(false) {
			unsyncedLockSteps.Add(1)
		}
	})

	for range 10 {
		write(200)
	}
	deadline := time.Now().Add(10 * time.Second)
	for lockSteps.Load() < 2 && time.Now().Before(deadline) {
		write(1)
		time.Sleep(50 * time.Millisecond)
	}
	if lockSteps.Load() == 0 {
		t.Fatalf("no lock step in 10 s (%d syncs): the fixture never reached one", syncs.Load())
	}
	if n := unsyncedLockSteps.Load(); n > 0 {
		t.Errorf("%d of %d lock steps followed short passes with no database sync before them: the lock step pays their writeback", n, lockSteps.Load())
	}
	if n := syncsUnderLock.Load(); n > 0 {
		t.Errorf("%d database syncs ran under updateLock", n)
	}
	t.Logf("%d lock steps, %d database syncs", lockSteps.Load(), syncs.Load())
}

// The sync after a short pass is part of that pass's cost: a quick pass
// whose sync takes longer than the lock bound is no measurement that the
// lock step would be quick. Here the passes are quick and the syncs slow
// (a disk with a backlog of writeback): no lock step may run.
func TestCheckpointLockStepGateCountsDBSync(t *testing.T) {
	oldBytes := walBackstopBytes
	walBackstopBytes = 1 << 40
	t.Cleanup(func() { walBackstopBytes = oldBytes })

	var syncs atomic.Int32
	oldSync := checkpointDBSync
	t.Cleanup(func() { checkpointDBSync = oldSync })
	checkpointDBSync = func(s *baseDB, full bool) error {
		syncs.Add(1)
		time.Sleep(2 * gcLiveHoldTarget) // the writeback is slow
		return oldSync(s, full)
	}

	_, fdb := openTestFolderDB(t)
	p := attachWriterProbe(t, fdb.baseDB)
	c := &fdb.checkpointer
	var seq atomic.Int64
	seq.Store(5_000_000)
	write := func() {
		s := int(seq.Add(1))
		if err := fdb.Update(protocol.LocalDeviceID, []protocol.FileInfo{genFile(fmt.Sprintf("g/%d", s), 1, s)}, db.UpdateOptions{}); err != nil {
			t.Error(err)
		}
	}
	var lockSteps atomic.Int32
	passes := shortPasses(t, fdb, p, write, func() { lockSteps.Add(1) })
	write()
	for range 3 {
		fdb.requestCheckpoint(true)
		time.Sleep(4 * gcLiveHoldTarget)
	}
	if passes.Load() == 0 || syncs.Load() == 0 {
		t.Fatalf("%d lock-free passes, %d database syncs: the fixture ran no short pass", passes.Load(), syncs.Load())
	}
	if got := lockSteps.Load(); got != 0 {
		t.Fatalf("%d lock steps after quick passes whose database syncs took %v each, bound %v", got, 2*gcLiveHoldTarget, c.bound())
	}
	t.Logf("%d lock-free passes, %d database syncs, 0 lock steps", passes.Load(), syncs.Load())
}

// A rewind during a cycle restarts nBackfill at 0. The cycle counted
// copied frames as nBackfill at the end minus at the start, and logged
// copiedFrames=-21301 on yarlung (2026-12-09 17:10:43).
func TestFramesCopiedAcrossRewind(t *testing.T) {
	for _, tc := range []struct {
		b0, s0, b1, s1 uint32
		want           int64
	}{
		{100, 7, 130, 7, 30},
		{130, 7, 130, 7, 0},
		{21_801, 7, 500, 8, 500}, // rewound: the frames after the rewind
	} {
		if got := framesCopied(tc.b0, tc.s0, tc.b1, tc.s1); got != tc.want {
			t.Errorf("framesCopied(%d, %d, %d, %d) = %d, want %d", tc.b0, tc.s0, tc.b1, tc.s1, got, tc.want)
		}
	}
}

// The database file is synced through a read-only descriptor (the held
// handle): that must work on every platform we build, plain and full.
func TestSyncFileReadOnlyHandle(t *testing.T) {
	name := filepath.Join(t.TempDir(), "f")
	w, err := os.Create(name)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if _, err := w.Write(make([]byte, 1<<20)); err != nil {
		t.Fatal(err)
	}
	r, err := os.Open(name)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	for _, full := range []bool{false, true} {
		if err := syncFile(r, full); err != nil {
			t.Errorf("syncFile(read-only, full=%v): %v", full, err)
		}
	}
}

// shortPasses makes every lock-free PASSIVE pass end short of the WAL end,
// as a write that commits during a pass does on yarlung: a reader opens
// before the pass and pins the snapshot it sees, write runs, and the
// reader closes when the pass returns. The pass copies everything up to
// the reader's snapshot and leaves the write. lockStep runs before each
// PASSIVE under updateLock. It returns the count of lock-free passes.
func shortPasses(t *testing.T, fdb *folderDB, p *writerProbe, write, lockStep func()) *atomic.Int32 {
	t.Helper()
	c := &fdb.checkpointer
	isPassive := func(q string) bool { return strings.Contains(strings.ToUpper(q), "WAL_CHECKPOINT(PASSIVE)") }
	var passes atomic.Int32
	var reader *sql.Conn
	p.before = func(q string) {
		if !isPassive(q) {
			return
		}
		if c.lockStep.Load() {
			lockStep()
			return
		}
		passes.Add(1)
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
		write()
	}
	p.after = func(q string, _ time.Duration) {
		if isPassive(q) && reader != nil {
			_, _ = reader.ExecContext(context.Background(), `ROLLBACK`)
			_ = reader.Close()
			reader = nil
		}
	}
	return &passes
}

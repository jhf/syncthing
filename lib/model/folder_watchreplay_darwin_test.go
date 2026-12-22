// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at http://mozilla.org/MPL/2.0/.

//go:build darwin && !kqueue && cgo && !ios

package model

import (
	"context"
	"testing"
	"time"

	"github.com/syncthing/syncthing/lib/config"
	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/watchaggregator"
)

// drainWatchBatches mimics the folder Serve loop's watcher arm: scan each
// flushed batch and persist the journal watermark it carries.
func drainWatchBatches(ctx context.Context, f *folder) {
	for {
		select {
		case b := <-f.watchChan:
			if err := f.scanSubdirs(ctx, b.Paths); err == nil {
				f.persistWatchReplayWatermark(b.MaxEventID)
			}
		default:
			return
		}
	}
}

// TestWatchReplaySkipsInitialScan proves the restart path end to end: a
// folder whose previous run recorded a journal watermark starts watching
// from that position instead of walking the tree, and still indexes the
// changes that happened while it was down. Phase 1 doubles as the control:
// without a watermark the same code must do (and count) a full scan.
func TestWatchReplaySkipsInitialScan(t *testing.T) {
	// Replay state is process-global and other tests' completed scans arm
	// it (scan completion arms replay now); start from a clean, disarmed
	// baseline so this test's watcher does not replay history first.
	fs.ResetWatchReplay()
	t.Cleanup(fs.ResetWatchReplay)

	w, fcfg := newDefaultCfgWrapper(t)
	dir := t.TempDir()
	fcfg.FilesystemType = config.FilesystemTypeBasic
	fcfg.Path = dir
	fcfg.FSWatcherEnabled = true
	fcfg.FSWatcherDelayS = 1 // seconds; keep the test fast
	if _, err := w.Modify(func(cfg *config.Configuration) { cfg.SetFolder(fcfg) }); err != nil {
		t.Fatal(err)
	}
	m := setupModel(t, w)
	m.cancel()
	<-m.stopped
	r, _ := m.folderRunners.Get(fcfg.ID)
	fA := r.(*sendReceiveFolder).folder
	ffs := fA.Filesystem()
	ctx := t.Context()

	// --- Phase 1: with no recorded watermark, arming must refuse and an
	// explicit initial full scan must happen (control). The model's
	// background scan on this tiny dir may already have persisted a
	// watermark (scan completion now records one), so clear it for
	// deterministic no-watermark semantics.
	must(t, m.sdb.DeleteKV(watchReplayWatermarkKVPrefix+fcfg.ID))
	fA.lastReplayWatermark.Store(0)
	if fA.tryArmWatchReplay(ctx) {
		t.Fatal("armed replay without a recorded watermark")
	}
	baseScans := fA.fullScanCount.Load()
	if err := fA.scanTimerFired(ctx); err != nil {
		t.Fatal(err)
	}
	if n := fA.fullScanCount.Load(); n != baseScans+1 {
		t.Fatalf("control: expected exactly one more full scan, got %d -> %d", baseScans, n)
	}

	// Watch, change a file, and wait until the change is scanned and the
	// watermark is persisted.
	fA.startWatch(ctx)
	writeFile(t, ffs, "a.txt", []byte("a"))
	deadline := time.Now().Add(30 * time.Second)
	for {
		drainWatchBatches(ctx, fA)
		if wm, _, err := fA.watchReplayWatermark(); err == nil && wm != 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("no journal watermark persisted while watching")
		}
		time.Sleep(100 * time.Millisecond)
	}
	wm, _, err := fA.watchReplayWatermark()
	if err != nil || wm == 0 {
		t.Fatalf("watermark: %d, %v", wm, err)
	}
	fA.stopWatch()

	// --- Downtime: changes no watcher sees.
	writeFile(t, ffs, "b.txt", []byte("b"))
	must(t, ffs.Remove("a.txt"))
	// Age the changes past the stream-creation redelivery race window, so
	// their later delivery can only be journal replay (see the fs-level
	// replay tests).
	time.Sleep(5 * time.Second)

	// --- Phase 2: the restart. A fresh folder object over the same
	// database and config, like a new process would construct.
	fB := newFolder(m.model, fA.ignores, fA.FolderConfiguration, fA.evLogger, fA.ioLimiter, nil)
	if !fB.tryArmWatchReplay(ctx) {
		t.Fatal("replay not armed despite recorded watermark and completed initial scan")
	}
	select {
	case <-fB.initialScanFinished:
	default:
		t.Fatal("armed replay must mark the initial scan as finished")
	}
	fB.startWatch(ctx)
	defer fB.stopWatch()

	deadline = time.Now().Add(30 * time.Second)
	for {
		drainWatchBatches(ctx, fB)
		names := liveLocalNames(t, m.model, fcfg.ID)
		_, hasB := names["b.txt"]
		_, hasA := names["a.txt"]
		if hasB && !hasA {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("downtime changes not indexed via replay (b.txt: %v, a.txt still present: %v)", hasB, hasA)
		}
		time.Sleep(100 * time.Millisecond)
	}
	if n := fB.fullScanCount.Load(); n != 0 {
		t.Fatalf("full scan ran on the replay path: %d", n)
	}
}

// TestDrainWatchQueueOnShutdown proves the shutdown flush: queued watch
// batches are scanned and their journal position persisted, an empty queue
// persists nothing, and a queued root rescan leaves the watermark alone.
func TestDrainWatchQueueOnShutdown(t *testing.T) {
	fs.ResetWatchReplay()
	t.Cleanup(fs.ResetWatchReplay)

	w, fcfg := newDefaultCfgWrapper(t)
	dir := t.TempDir()
	fcfg.FilesystemType = config.FilesystemTypeBasic
	fcfg.Path = dir
	fcfg.FSWatcherEnabled = true
	if _, err := w.Modify(func(cfg *config.Configuration) { cfg.SetFolder(fcfg) }); err != nil {
		t.Fatal(err)
	}
	m := setupModel(t, w)
	m.cancel()
	<-m.stopped
	r, _ := m.folderRunners.Get(fcfg.ID)
	fA := r.(*sendReceiveFolder).folder
	ffs := fA.Filesystem()
	ctx := t.Context()

	// The model's background scan on this tiny dir may already have
	// persisted a watermark (scan completion records one now); clear it
	// so the empty-drain check starts from nothing.
	must(t, m.sdb.DeleteKV(watchReplayWatermarkKVPrefix+fcfg.ID))
	fA.lastReplayWatermark.Store(0)

	// Empty queue: no watermark.
	fA.drainWatchQueueOnShutdown(ctx)
	if wm, _, err := fA.watchReplayWatermark(); err != nil || wm != 0 {
		t.Fatalf("empty drain: watermark=%d, err=%v", wm, err)
	}

	// Detach the aggregator and substitute a buffered channel so batches
	// can be queued synchronously.
	fA.startWatch(ctx)
	fA.stopWatch()
	fA.watchMut.Lock()
	fA.watchChan = make(chan watchaggregator.Batch, 4)
	fA.watchMut.Unlock()

	// A queued batch is scanned and its journal position persisted.
	writeFile(t, ffs, "drain.txt", []byte("x"))
	const fakeID = 1_234_567
	fA.watchChan <- watchaggregator.Batch{Paths: []string{"drain.txt"}, MaxEventID: fakeID}
	fA.drainWatchQueueOnShutdown(ctx)
	if wm, _, err := fA.watchReplayWatermark(); err != nil || wm != fakeID {
		t.Fatalf("after drain: watermark=%d, want %d, err=%v", wm, fakeID, err)
	}
	if _, ok := liveLocalNames(t, m.model, fcfg.ID)["drain.txt"]; !ok {
		t.Fatal("drain.txt not indexed by shutdown drain")
	}

	// A queued root rescan cannot be drained cheaply: watermark unchanged.
	fA.watchChan <- watchaggregator.Batch{Paths: []string{"."}, MaxEventID: fakeID + 100}
	fA.drainWatchQueueOnShutdown(ctx)
	if wm, _, err := fA.watchReplayWatermark(); err != nil || wm != fakeID {
		t.Fatalf("root-rescan drain: watermark=%d, want unchanged %d, err=%v", wm, fakeID, err)
	}
}

// TestWatchReplayArmsAfterFullScan covers the boot-time miss: when the
// persisted watermark is too old (or absent) and tryArmWatchReplay rightly
// refuses, the first completed full scan must arm replay by itself.
// Otherwise every fseventsd drop flag for the whole process lifetime
// escalates to a full rescan; on a busy tree drops arrive faster than
// scans complete and scanning never stops (measured 2026-10-13: ~22
// drops/min against ~20 min scans, an endless scan loop).
//
// Teeth: without the arming call in scanSubdirs, WatchReplayArmed stays
// false after the scan and the test fails.
func TestWatchReplayArmsAfterFullScan(t *testing.T) {
	// Replay state is process-global in the notify layer; start disarmed
	// and leave no arming behind for other tests.
	fs.ResetWatchReplay()
	t.Cleanup(fs.ResetWatchReplay)

	w, fcfg := newDefaultCfgWrapper(t)
	dir := t.TempDir()
	fcfg.FilesystemType = config.FilesystemTypeBasic
	fcfg.Path = dir
	if _, err := w.Modify(func(cfg *config.Configuration) { cfg.SetFolder(fcfg) }); err != nil {
		t.Fatal(err)
	}
	m := setupModel(t, w)
	m.cancel()
	<-m.stopped
	r, _ := m.folderRunners.Get(fcfg.ID)
	f := r.(*sendReceiveFolder).folder
	ctx := t.Context()

	// The folder's background initial scan on the tiny test dir may already
	// have run (and, with the fix, armed replay). Simulate the boot-time
	// miss instead: replay disarmed, as when the watermark was too old for
	// tryArmWatchReplay.
	fs.ResetWatchReplay()
	if fs.WatchReplayArmed() {
		t.Fatal("replay still armed after reset; test precondition broken")
	}

	if err := f.scanTimerFired(ctx); err != nil {
		t.Fatal(err)
	}

	if !fs.WatchReplayArmed() {
		t.Fatal("replay not armed after completed full scan")
	}
	wm, _, err := f.watchReplayWatermark()
	if err != nil || wm == 0 {
		t.Fatalf("no watermark persisted by full scan: %d, %v", wm, err)
	}
}

// TestFullScanRebasesWatermarkAfterJournalReset: fseventsd started its
// event IDs over on 2026-12-16 (head 27.9M, persisted watermark 3.54G).
// A completed full scan makes the index complete as of the new head, so
// the watermark must move DOWN to it. With the advancements-only guard it
// stayed at 3.54G, so every later boot saw "watermark ahead of the
// journal" and paid a full scan, and every batch watermark below 3.54G
// was discarded. Teeth: before the fix the KV keeps the stale value.
func TestFullScanRebasesWatermarkAfterJournalReset(t *testing.T) {
	fs.ResetWatchReplay()
	t.Cleanup(fs.ResetWatchReplay)
	_, f := setupSendReceiveFolder(t)
	ctx := t.Context()
	stale := uint64(1) << 62
	f.lastReplayWatermark.Store(0)
	f.persistWatchReplayWatermark(stale)
	if f.lastReplayWatermark.Load() != stale {
		t.Fatal("fixture: stale watermark not persisted")
	}
	head := fs.CurrentWatchEventID()
	if head == 0 || head >= stale {
		t.Skipf("journal head %d unusable for this test", head)
	}

	f.armWatchReplayAfterFullScan(ctx)

	got, _, err := f.watchReplayWatermark()
	must(t, err)
	if got >= stale || got < head {
		t.Fatalf("persisted watermark = %d after full scan, want the new head (>= %d, < stale %d)", got, head, stale)
	}
	if f.lastReplayWatermark.Load() != got {
		t.Fatalf("in-memory watermark %d != persisted %d", f.lastReplayWatermark.Load(), got)
	}
	// Ordinary batch watermarks on the new journal must advance again.
	f.persistWatchReplayWatermark(got + 5)
	if f.lastReplayWatermark.Load() != got+5 {
		t.Fatal("batch watermark above the rebased position was discarded")
	}
}

// 2026-12-22 18:25:20: an ignore change restarted the watch, which replayed
// from the position the process had started from at 17:44 (9.8M event IDs
// back) instead of the persisted watermark. The replay never caught up.
func TestRestartWatchContinuesFromPersistedWatermark(t *testing.T) {
	fs.ResetWatchReplay()
	t.Cleanup(fs.ResetWatchReplay)
	_, f := setupSendReceiveFolder(t)
	head := fs.CurrentWatchEventID()
	if head < 2000 {
		t.Skipf("journal head %d unusable for this test", head)
	}
	fs.SetWatchReplaySince(head - 1000) // boot
	f.lastReplayWatermark.Store(head - 1000)
	f.persistWatchReplayWatermark(head - 10) // scanned since

	must(t, f.restartWatch(t.Context()))
	t.Cleanup(f.stopWatch)

	if got := fs.WatchReplaySince(); got < head-10 {
		t.Fatalf("restarted watch replays from %d, want the watermark %d", got, head-10)
	}
	if !fs.WatchReplayArmed() {
		t.Fatal("replay disarmed by the restart")
	}
}

// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/protocol"
	"github.com/syncthing/syncthing/lib/watchaggregator"
)

// cancelFS cancels a context when name is looked at or walked over.
type cancelFS struct {
	fs.Filesystem
	name   string
	cancel context.CancelFunc
}

func (c *cancelFS) Lstat(name string) (fs.FileInfo, error) {
	if name == c.name {
		c.cancel()
	}
	return c.Filesystem.Lstat(name)
}

func (c *cancelFS) Walk(root string, walkFn fs.WalkFunc) error {
	return c.Filesystem.Walk(root, func(path string, info fs.FileInfo, err error) error {
		if path == c.name {
			c.cancel()
		}
		return walkFn(path, info, err)
	})
}

// A shutdown in the middle of a scan must not make it count as done.
// yarlung, 2026-12-23 18:22:25: a stop interrupted the replay scan of
// 115,936 paths; it logged "Slow scan finished" with sweepEntries=0 and
// "Skipping initial scan, applied btrfs snapshot diff", and the shutdown
// paired a new baseline, so no later boot would have looked at the rest.
func TestCancelledScanIsNotComplete(t *testing.T) {
	for _, phase := range []string{"walk", "sweep"} {
		t.Run(phase, func(t *testing.T) {
			_, f := setupSendReceiveFolder(t)
			must(t, f.mtimefs.MkdirAll("a", 0o755))
			for _, n := range []string{"1", "2", "3"} {
				writeFile(t, f.mtimefs, filepath.Join("a", n), []byte(n))
			}
			must(t, f.scanSubdirs(t.Context(), nil))
			f.fullScanOK.Store(false)

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			plain, mtime := f.fs, f.mtimefs
			name := filepath.Join("a", "2")
			if phase == "walk" {
				f.mtimefs = &cancelFS{mtime, name, cancel}
			} else {
				f.fs = &cancelFS{plain, name, cancel}
			}
			err := f.scanSubdirs(ctx, nil)
			f.fs, f.mtimefs = plain, mtime
			if ctx.Err() == nil {
				t.Fatal("the scan never looked at the file")
			}
			if !errors.Is(err, context.Canceled) {
				t.Errorf("a cancelled scan returned %v", err)
			}
			if f.fullScanOK.Load() {
				t.Error("a cancelled full scan was recorded as complete")
			}
		})
	}
}

// The batch whose scan a shutdown cancels is in no queue any more. It must
// stay pending, or the shutdown pairs a baseline without it.
func TestCancelledWatchBatchStaysPending(t *testing.T) {
	_, f := setupSendReceiveFolder(t)
	must(t, f.mtimefs.MkdirAll("a", 0o755))
	writeFile(t, f.mtimefs, filepath.Join("a", "new"), []byte("x"))

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	mtime := f.mtimefs
	f.mtimefs = &cancelFS{mtime, filepath.Join("a", "new"), cancel}
	err := f.scanWatchBatch(ctx, watchaggregator.Batch{Paths: []string{"a"}, MaxEventID: 7})
	f.mtimefs = mtime
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want a cancellation", err)
	}
	if f.watchPending == nil || f.watchPending.maxID != 7 {
		t.Fatal("the cancelled batch was forgotten")
	}
	// The shutdown drain has no journal position to save on Linux. It may
	// leave the paths to the pairing, but not drop them.
	f.watchPending.maxID = 0
	f.watchChan = make(chan watchaggregator.Batch)
	f.drainWatchQueueOnShutdown(t.Context())
	if !f.drainWatchPending(t.Context()) {
		t.Fatal("drain failed")
	}
	if _, ok, err := f.db.GetDeviceFile(f.folderID, protocol.LocalDeviceID, filepath.Join("a", "new")); err != nil || !ok {
		t.Errorf("the drain did not index the batch: ok=%v err=%v", ok, err)
	}
}

// A full scan that is still owed at shutdown must keep the baseline from
// being paired, whether it was deferred or still queued.
func TestShutdownKeepsOwedFullScan(t *testing.T) {
	for _, queued := range []bool{false, true} {
		_, f := setupSendReceiveFolder(t)
		f.watchChan = make(chan watchaggregator.Batch, 1)
		root := watchaggregator.Batch{Paths: []string{"."}, MaxEventID: 7}
		if queued {
			f.watchChan <- root
		} else {
			f.deferWatchPaths(root.Paths, root.MaxEventID)
		}
		f.drainWatchQueueOnShutdown(t.Context())
		if f.watchPending == nil || !f.watchPending.set.Root() {
			t.Errorf("queued=%v: the owed full scan was forgotten", queued)
		}
	}
}

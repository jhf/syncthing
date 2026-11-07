// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"context"
	"fmt"
	"iter"
	"sync/atomic"
	"testing"
	"time"

	"github.com/syncthing/syncthing/internal/db"
	"github.com/syncthing/syncthing/lib/protocol"
)

// readCountingDB counts the local-file reads the sweep has open.
type readCountingDB struct {
	db.DB
	open atomic.Int32
}

func (r *readCountingDB) AllLocalFilesWithPrefix(folder string, device protocol.DeviceID, prefix string) (iter.Seq[protocol.FileInfo], func() error) {
	it, errFn := r.DB.AllLocalFilesWithPrefix(folder, device, prefix)
	return func(yield func(protocol.FileInfo) bool) {
		r.open.Add(1)
		defer r.open.Add(-1)
		for v := range it {
			if !yield(v) {
				return
			}
		}
	}, errFn
}

func (r *readCountingDB) AllLocalFilesFrom(folder string, device protocol.DeviceID, prefix string, from db.LocalFilesCursor) (iter.Seq2[protocol.FileInfo, db.LocalFilesCursor], func() error) {
	it, errFn := r.DB.AllLocalFilesFrom(folder, device, prefix, from)
	return func(yield func(protocol.FileInfo, db.LocalFilesCursor) bool) {
		r.open.Add(1)
		defer r.open.Add(-1)
		for v, c := range it {
			if !yield(v, c) {
				return
			}
		}
	}, errFn
}

// readCheckPuller records whether a sweep read was open while it ran, and
// queues itself again so the next boundary services a pull too.
type readCheckPuller struct {
	f          *sendReceiveFolder
	reads      *readCountingDB
	calls      int
	openDuring int
}

func (p *readCheckPuller) pull(context.Context) (bool, error) {
	p.calls++
	if p.reads.open.Load() > 0 {
		p.openDuring++
	}
	p.f.SchedulePull()
	return true, nil
}

// The deleted-and-ignored sweep services pulls at its chunk boundaries, and
// no read may stay open across one: a reader's snapshot stops every WAL
// checkpoint at it. yarlung 2026-12-07: a full scan's sweep of
// 1h7m52.174480771s kept one read open for all of it, 13m33s of it
// servicing pulls, and the WAL could not rewind for the hour (remainder up
// to 105,124 frames). Every serviced pull here must find no sweep read
// open, and the sweep, resumed at each boundary, must still mark every
// deleted file.
func TestSweepHoldsNoReadWhileServicing(t *testing.T) {
	for _, sub := range []string{"", "a"} {
		t.Run(fmt.Sprintf("prefix=%q", sub), func(t *testing.T) {
			// Not parallel: mutates a package-level budget.
			old := scanChunkBudget
			t.Cleanup(func() { scanChunkBudget = old })

			m, f := setupSendReceiveFolder(t)
			ffs := f.Filesystem()
			// Bounded: a sweep that stops making progress must fail, not hang.
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			must(t, ffs.MkdirAll("a", 0o755))
			const n = 40
			for i := range n {
				writeFile(t, ffs, fmt.Sprintf("a/f%02d", i), []byte(fmt.Sprint(i)))
			}
			must(t, f.scanSubdirs(ctx, nil))
			var gone []string
			for i := 0; i < n; i += 4 {
				name := fmt.Sprintf("a/f%02d", i)
				must(t, ffs.Remove(name))
				gone = append(gone, name)
			}
			// Something must be needed or folder.pull returns before the puller.
			must(t, m.sdb.Update(f.ID, device1, []protocol.FileInfo{{
				Name:     "needed",
				Size:     5,
				Version:  protocol.Vector{}.Update(device1.Short()),
				Sequence: 1,
				Blocks:   []protocol.BlockInfo{{Hash: []byte("01234567890123456789012345678901"), Size: 5}},
			}}))

			reads := &readCountingDB{DB: f.db}
			f.db = reads
			p := &readCheckPuller{f: f, reads: reads}
			oldPuller := f.puller
			f.puller = p
			t.Cleanup(func() { f.puller = oldPuller })
			scanChunkBudget = 0 // a boundary after every entry
			f.SchedulePull()

			// The sweep alone, as in TestScanSweepServicesWatch, holding
			// the I/O token the scan would hold.
			must(t, f.ioLimiter.TakeWithContext(ctx, 1))
			defer f.ioLimiter.Give(1)
			batch := f.newScanBatch()
			_, err := f.scanSubdirsDeletedAndIgnored(ctx, []string{sub}, batch)
			must(t, err)
			must(t, batch.Flush())
			if ctx.Err() != nil {
				t.Fatalf("sweep of %d entries did not finish in 20 s (%d pulls serviced)", n, p.calls)
			}

			if p.calls < n/2 {
				t.Fatalf("fixture broken: %d pulls serviced over a sweep of %d entries with a boundary after each", p.calls, n)
			}
			if p.openDuring > 0 {
				t.Errorf("%d of %d serviced pulls ran with a sweep read open", p.openDuring, p.calls)
			}
			for _, name := range gone {
				fi, ok, err := m.sdb.GetDeviceFile(f.ID, protocol.LocalDeviceID, name)
				must(t, err)
				if !ok || !fi.IsDeleted() {
					t.Errorf("%s removed from disk but not marked deleted by the resumed sweep", name)
				}
			}
			if live := liveLocalNames(t, m.model, f.ID); len(live) != n-len(gone) {
				t.Errorf("%d live files after the sweep, want %d", len(live), n-len(gone))
			}
			t.Logf("%d pulls serviced, %d with a sweep read open", p.calls, p.openDuring)
		})
	}
}

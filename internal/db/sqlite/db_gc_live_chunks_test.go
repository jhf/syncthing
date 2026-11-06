// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package sqlite

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/syncthing/syncthing/internal/db"
	"github.com/syncthing/syncthing/lib/protocol"
)

// The live-table GC (old deleted files, unreferenced names and versions)
// must hold updateLock for one bounded batch at a time and stop at ctx
// cancellation between batches, also when one span has all the rows to
// delete.
//
// yarlung 2026-11-26: the periodic GC held the folder's updateLock in one
// statement per table over 18.8M files rows and 12.9M names. The folder's
// Serve loop sat in PendingInstalls waiting for the lock for over 30 min
// after a restart, the index receiver sat in Update, and a stop during an
// earlier run overran its budget: the statements ran without ctx.
//
// Teeth: the hook between chunks proves an Update can take the lock while
// GC is mid-run, then cancels ctx. Without chunking there is no point
// between chunks: the hook never fires, and the GC deletes every old row
// regardless of the cancellation.
func TestGCLiveTablesYieldLockAndHonourCtx(t *testing.T) {
	// Not parallel: mutates package-level GC knobs.
	for _, needBuilt := range []bool{false, true} {
		t.Run(fmt.Sprintf("needBuilt=%v", needBuilt), func(t *testing.T) {
			sdb, err := Open(t.TempDir(), WithDeleteRetention(time.Hour))
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := sdb.Close(); err != nil {
					t.Fatal(err)
				}
			}()
			fdb, err := sdb.getFolderDB(folderID, true)
			if err != nil {
				t.Fatal(err)
			}

			// 20 remote files, then deletions of them, then a newer local
			// file so the index sender's high-water mark is not one of them.
			const n = 20
			var files []protocol.FileInfo
			for i := range n {
				files = append(files, genFile(fmt.Sprintf("f%02d", i), 1, i+1))
			}
			if err := sdb.Update(folderID, protocol.DeviceID{1}, files); err != nil {
				t.Fatal(err)
			}
			for i := range files {
				files[i].SetDeleted(1)
				files[i].Version = files[i].Version.Update(1)
				files[i].Sequence = int64(n + i + 1)
			}
			if err := sdb.Update(folderID, protocol.DeviceID{1}, files); err != nil {
				t.Fatal(err)
			}
			if err := sdb.Update(folderID, protocol.LocalDeviceID, []protocol.FileInfo{genFile("local", 1, 1)}); err != nil {
				t.Fatal(err)
			}
			// Age the deletions past retention.
			if _, err := fdb.sql.Exec(`UPDATE files SET modified = ? WHERE deleted`, time.Now().Add(-48*time.Hour).UnixNano()); err != nil {
				t.Fatal(err)
			}
			fdb.needBuilt.Store(needBuilt)
			old := countOldDeleted(t, fdb)
			if old != n {
				t.Fatalf("fixture: %d old deleted rows, want %d", old, n)
			}

			oldBatch, oldTarget, oldHook := gcLiveBatchStart, gcLiveHoldTarget, gcLiveChunkHook
			defer func() { gcLiveBatchStart, gcLiveHoldTarget, gcLiveChunkHook = oldBatch, oldTarget, oldHook }()
			gcLiveBatchStart, gcLiveHoldTarget = 1, 0

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			chunks := 0
			updated := false
			gcLiveChunkHook = func() {
				chunks++
				if countOldDeleted(t, fdb) == old {
					return // nothing dropped yet: wait for a chunk that did
				}
				if updated {
					return
				}
				updated = true
				done := make(chan error, 1)
				go func() {
					done <- fdb.Update(protocol.LocalDeviceID, []protocol.FileInfo{genFile("mid-gc", 1, 2)}, db.UpdateOptions{})
				}()
				select {
				case err := <-done:
					if err != nil {
						t.Error(err)
					}
				case <-time.After(5 * time.Second):
					t.Error("an Update could not take updateLock between GC chunks")
				}
				cancel()
			}

			err = garbageCollectOldDeleted(ctx, fdb)
			if !updated {
				t.Fatalf("no point between GC chunks where an Update could run (chunks=%d): GC holds updateLock for the whole table", chunks)
			}
			if !errors.Is(err, context.Canceled) {
				t.Errorf("GC returned %v after ctx was cancelled mid-run, want context.Canceled", err)
			}
			if left := countOldDeleted(t, fdb); left == 0 || left == old {
				t.Errorf("%d of %d old deleted rows left: want GC to stop part way at cancellation", left, old)
			}

			// A fresh run completes and drops the rest.
			gcLiveChunkHook = nil
			if err := garbageCollectOldDeleted(context.Background(), fdb); err != nil {
				t.Fatal(err)
			}
			if left := countOldDeleted(t, fdb); left != 0 {
				t.Errorf("%d old deleted rows left after a full run", left)
			}

			// Names and versions: chunked the same way.
			ctx2, cancel2 := context.WithCancel(context.Background())
			defer cancel2()
			nameChunks := 0
			gcLiveChunkHook = func() {
				nameChunks++
				if nameChunks == 2 {
					cancel2()
				}
			}
			if err := garbageCollectNamesAndVersions(ctx2, fdb); !errors.Is(err, context.Canceled) {
				t.Errorf("names/versions GC returned %v after ctx was cancelled between chunks (chunks=%d), want context.Canceled", err, nameChunks)
			}
		})
	}
}

func countOldDeleted(t *testing.T, fdb *folderDB) int {
	t.Helper()
	var c int
	if err := fdb.sql.Get(&c, `SELECT count(*) FROM files WHERE deleted AND modified < ?`, time.Now().Add(-24*time.Hour).UnixNano()); err != nil {
		t.Fatal(err)
	}
	return c
}

// A live-table GC span is sized in rows, not keys. On yarlung 2026-11-29
// 16:22-16:26 files.sequence held 18,668 rows in [0, 2.1M) and 5,568,596 in
// [50.9M, 59.2M): a span sized in keys that suited the sparse range covered
// millions of rows in the dense one. Without the lock such a span no longer
// blocks writers, but as one long read it keeps the WAL from being reset.
//
// The fixture is a sparse key range (16 rows 100,000 keys apart) followed
// by 4,096 consecutive keys.
//
// Teeth: size spans in keys (hi := lo + span) and one dense span has all
// 4,096 rows, or the sparse range takes thousands of empty spans.
func TestGCLiveSpanBoundedByRowsNotKeys(t *testing.T) {
	// Not parallel: mutates package-level GC knobs.
	sdb, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := sdb.Close(); err != nil {
			t.Fatal(err)
		}
	}()
	fdb, err := sdb.getFolderDB(folderID, true)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fdb.sql.Exec(`CREATE TABLE gc_density (k INTEGER PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	const sparse, gap, dense = 16, 100_000, 4096
	for i := range sparse {
		if _, err := fdb.sql.Exec(`INSERT INTO gc_density (k) VALUES (?)`, int64(i)*gap); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := fdb.sql.Exec(`
		WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i+1 FROM n WHERE i+1 < ?)
		INSERT INTO gc_density (k) SELECT ? + i FROM n`, dense, int64(sparse)*gap); err != nil {
		t.Fatal(err)
	}

	oldSpan := gcLiveSpanRows
	defer func() { gcLiveSpanRows = oldSpan }()
	gcLiveSpanRows = 4

	spans, covered := 0, 0
	err = gcLiveChunks(context.Background(), fdb, "gc_density", "k", func(lo, hi int64) ([]int64, error) {
		var n int
		if err := fdb.sql.Get(&n, `SELECT count(*) FROM gc_density WHERE k >= ? AND k < ?`, lo, hi); err != nil {
			return nil, err
		}
		if n == 0 || int64(n) > gcLiveSpanRows {
			t.Errorf("span [%d, %d) has %d rows, want 1 to %d: spans are sized in keys, not rows", lo, hi, n, gcLiveSpanRows)
		}
		spans++
		covered += n
		return nil, nil
	}, func(keys []int64) (int64, error) {
		t.Errorf("asked to drop %d rows, none were found", len(keys))
		return 0, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if covered != sparse+dense {
		t.Fatalf("%d spans covered %d rows, want all %d", spans, covered, sparse+dense)
	}
}

// The name/version GC finds unreferenced rows without updateLock and takes
// the lock only for spans that have some. On yarlung 2026-11-30 00:42 the
// first run with row-sized spans held the lock 15.5 s, 17.4 s and 11.6 s
// over file_versions spans of 32,768, 16,374 and 8,155 rows that deleted
// 0, 10 and 37: the NOT EXISTS probe into files ran under the lock on cold
// pages (the same query warm: 0.07 s).
//
// Teeth: run the DELETE over the whole span under the lock (no prepare)
// and every span takes the lock: 6 for 20 names and versions, 1 of them
// unreferenced.
func TestGCNamesLockOnlySpansWithCandidates(t *testing.T) {
	// Not parallel: mutates package-level GC knobs.
	sdb, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := sdb.Close(); err != nil {
			t.Fatal(err)
		}
	}()
	fdb, err := sdb.getFolderDB(folderID, true)
	if err != nil {
		t.Fatal(err)
	}
	const n = 20
	var files []protocol.FileInfo
	for i := range n {
		files = append(files, genFile(fmt.Sprintf("f%02d", i), 1, i+1))
	}
	if err := sdb.Update(folderID, protocol.DeviceID{1}, files); err != nil {
		t.Fatal(err)
	}
	// Orphan exactly one name: drop the only file row that references it.
	var orphan int64
	if err := fdb.sql.Get(&orphan, `SELECT idx FROM file_names WHERE name = 'f07'`); err != nil {
		t.Fatal(err)
	}
	if _, err := fdb.sql.Exec(`DELETE FROM files WHERE name_idx = ?`, orphan); err != nil {
		t.Fatal(err)
	}

	oldSpan, oldHook := gcLiveSpanRows, gcLiveChunkHook
	defer func() { gcLiveSpanRows, gcLiveChunkHook = oldSpan, oldHook }()
	gcLiveSpanRows = 1 // one row per span: many lock decisions
	locked := 0
	gcLiveChunkHook = func() { locked++ }

	if err := garbageCollectNamesAndVersions(context.Background(), fdb); err != nil {
		t.Fatal(err)
	}
	var left int
	if err := fdb.sql.Get(&left, `SELECT count(*) FROM file_names WHERE idx = ?`, orphan); err != nil {
		t.Fatal(err)
	}
	if left != 0 {
		t.Fatal("the unreferenced name was not collected")
	}
	var names int
	if err := fdb.sql.Get(&names, `SELECT count(*) FROM file_names`); err != nil {
		t.Fatal(err)
	}
	if names != n-1 {
		t.Fatalf("%d names left, want %d: a referenced name was collected", names, n-1)
	}
	// One span for the orphaned name, at most one for a version.
	if locked > 2 {
		t.Fatalf("the name/version GC took updateLock for %d spans with 1 unreferenced name: it decides under the lock what to delete", locked)
	}
}

// openOldDeletedFixture returns a folder with n remote files, one local file
// newer than them, and the given remote files deleted longer ago than the
// retention.
func openOldDeletedFixture(t *testing.T, needBuilt bool, n int, oldDeleted ...int) *folderDB {
	t.Helper()
	sdb, err := Open(t.TempDir(), WithDeleteRetention(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := sdb.Close(); err != nil {
			t.Error(err)
		}
	})
	fdb, err := sdb.getFolderDB(folderID, true)
	if err != nil {
		t.Fatal(err)
	}
	var files []protocol.FileInfo
	for i := range n {
		files = append(files, genFile(fmt.Sprintf("f%02d", i), 1, i+1))
	}
	for _, i := range oldDeleted {
		files[i].SetDeleted(1)
	}
	if err := sdb.Update(folderID, protocol.DeviceID{1}, files); err != nil {
		t.Fatal(err)
	}
	if err := sdb.Update(folderID, protocol.LocalDeviceID, []protocol.FileInfo{genFile("local", 1, 1)}); err != nil {
		t.Fatal(err)
	}
	if _, err := fdb.sql.Exec(`UPDATE files SET modified = ? WHERE deleted`, time.Now().Add(-48*time.Hour).UnixNano()); err != nil {
		t.Fatal(err)
	}
	fdb.needBuilt.Store(needBuilt)
	return fdb
}

// The deleted-file GC searches without updateLock and takes the lock only to
// delete what it found. On yarlung 2026-12-23, during a full scan and a
// 27,000-item pull, it held the lock 20 times between 20:48 and 21:18 for
// 142.8 s, up to 31.9 s with 6 writers waiting, mostly over spans that
// deleted nothing: the search ran under the lock.
//
// The test holds updateLock itself while the GC runs over rows that are all
// to be kept, so any use of the lock blocks. Teeth: search under the lock
// and the GC never returns.
func TestGCOldDeletedSearchesWithoutLock(t *testing.T) {
	// Not parallel: mutates package-level GC knobs.
	oldSpan, oldHook := gcLiveSpanRows, gcLiveChunkHook
	defer func() { gcLiveSpanRows, gcLiveChunkHook = oldSpan, oldHook }()
	gcLiveSpanRows = 2

	for _, needBuilt := range []bool{false, true} {
		t.Run(fmt.Sprintf("needBuilt=%v", needBuilt), func(t *testing.T) {
			gcLiveChunkHook = nil
			fdb := openOldDeletedFixture(t, needBuilt, 20)
			fdb.updateLock.Lock()
			done := make(chan error, 1)
			go func() { done <- garbageCollectOldDeleted(context.Background(), fdb) }()
			select {
			case err := <-done:
				fdb.updateLock.Unlock()
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(10 * time.Second):
				fdb.updateLock.Unlock()
				<-done
				t.Fatal("the deleted-file GC waited for updateLock with nothing to delete")
			}

			// With one old deletion, the lock is taken once.
			fdb = openOldDeletedFixture(t, needBuilt, 20, 7)
			locked := 0
			gcLiveChunkHook = func() { locked++ }
			if err := garbageCollectOldDeleted(context.Background(), fdb); err != nil {
				t.Fatal(err)
			}
			if left := countOldDeleted(t, fdb); left != 0 {
				t.Errorf("%d old deleted rows left, want 0", left)
			}
			if locked != 1 {
				t.Errorf("updateLock taken %d times for one old deleted row, want 1", locked)
			}
			var rows int
			if err := fdb.sql.Get(&rows, `SELECT count(*) FROM files`); err != nil {
				t.Fatal(err)
			}
			if rows != 20 { // 19 remote, 1 local
				t.Errorf("%d rows left, want 20: a row that was not old and deleted was dropped", rows)
			}
		})
	}
}

// Between the search and the lock an Update may change what was found. The
// delete checks each row again: only rows that are still old deleted ones
// go.
//
// Teeth: delete by sequence alone and every row goes.
func TestGCOldDeletedRechecksUnderLock(t *testing.T) {
	t.Parallel()
	for _, needBuilt := range []bool{false, true} {
		t.Run(fmt.Sprintf("needBuilt=%v", needBuilt), func(t *testing.T) {
			t.Parallel()
			fdb := openOldDeletedFixture(t, needBuilt, 6, 0, 1, 2, 3, 4)
			seqOf := func(name string) int64 {
				t.Helper()
				var seq int64
				if err := fdb.sql.Get(&seq, `SELECT f.sequence FROM files f INNER JOIN file_names n ON n.idx = f.name_idx WHERE n.name = ?`, name); err != nil {
					t.Fatal(err)
				}
				return seq
			}
			var seqs []int64
			for _, name := range []string{"f00", "f01", "f02", "f03", "f04", "f05"} {
				seqs = append(seqs, seqOf(name))
			}
			// f00 is still old and deleted. The others stopped qualifying
			// after they were found: f01 was deleted recently, f02 is
			// needed, f03 is receive-encrypted, f04 is the index sender's
			// high-water mark. f05 was never deleted.
			for _, c := range []struct {
				query string
				args  []any
			}{
				{`UPDATE files SET modified = ? WHERE sequence = ?`, []any{time.Now().UnixNano(), seqs[1]}},
				{`UPDATE files SET local_flags = local_flags | ? WHERE sequence = ?`, []any{protocol.FlagLocalNeeded, seqs[2]}},
				{`UPDATE files SET modified = ? WHERE sequence = ?`, []any{1234567890 * time.Second, seqs[3]}},
				{`UPDATE indexids SET sequence = ? WHERE device_idx = ?`, []any{seqs[4], fdb.localDeviceIdx}},
			} {
				res, err := fdb.sql.Exec(c.query, c.args...)
				if err != nil {
					t.Fatal(err)
				}
				if n, _ := res.RowsAffected(); n != 1 {
					t.Fatalf("fixture: %s changed %d rows, want 1", c.query, n)
				}
			}

			fdb.updateLock.Lock()
			n, err := dropOldDeletedLocked(context.Background(), fdb, time.Now().Add(-time.Hour).UnixNano(), seqs)
			fdb.updateLock.Unlock()
			if err != nil {
				t.Fatal(err)
			}
			if n != 1 {
				t.Errorf("dropped %d rows, want 1", n)
			}
			var left []string
			if err := fdb.sql.Select(&left, `SELECT n.name FROM files f INNER JOIN file_names n ON n.idx = f.name_idx ORDER BY n.name`); err != nil {
				t.Fatal(err)
			}
			if want := []string{"f01", "f02", "f03", "f04", "f05", "local"}; !slices.Equal(left, want) {
				t.Errorf("rows left: %v, want %v", left, want)
			}
		})
	}
}

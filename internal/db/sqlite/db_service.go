// Copyright (C) 2025 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package sqlite

import (
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"math/rand"
	"strings"
	"time"

	"github.com/jmoiron/sqlx"
	"github.com/syncthing/syncthing/internal/db"
	"github.com/syncthing/syncthing/internal/slogutil"
	"github.com/syncthing/syncthing/lib/protocol"
)

const (
	internalMetaPrefix     = "dbsvc"
	lastMaintKey           = "lastMaint"
	lastSuccessfulGCSeqKey = "lastSuccessfulGCSeq"
	gcNeedsFullScanKey     = "gcNeedsFullScan"

	gcMinChunks = 5
	gcChunkSize = 100_000 // approximate number of rows to process in a single gc query
)

// gcRetiredBatchSize bounds one retired-blocklist GC batch; a var so
// tests can force multiple batches.
var gcRetiredBatchSize = 10_000

// gcRetiredBatchHook, when set, runs between retired-GC batches with
// updateLock released. Tests only.
var gcRetiredBatchHook func()

// gcLiveHoldTarget is how long one live-table GC batch may hold updateLock.
// It is the same quantum a scan chunk holds the folder's Serve loop
// (lib/model scanChunkBudget): a writer queued behind GC waits at most about
// this long. The number of rows a batch deletes adapts to it from the
// measured cost of the previous batch. A var so tests can force one-row
// batches.
var gcLiveHoldTarget = 250 * time.Millisecond

// gcLiveSpanRows is how many rows of a live table GC reads at a time, without
// updateLock, to find the ones to delete. A var so tests can force one-row
// spans.
var gcLiveSpanRows int64 = 4096

// gcLiveBatchStart is how many rows the first live-table GC batch deletes
// under updateLock; later batches adapt, up to gcLiveBatchMax. It starts
// small because a cold row costs several disk seeks (its name, its other
// versions). A var for tests.
var gcLiveBatchStart = 16

// gcLiveBatchMax bounds the bound parameters of one live-table GC statement,
// under SQLite's default limit of 32,766.
const gcLiveBatchMax = 1000

// gcLiveChunkHook, when set, runs after each live-table GC batch with
// updateLock released. Tests only.
var gcLiveChunkHook func()

// gcMaxRuntime is the max time to spend on gc, per table, per run. It is a var
// rather than a const so tests can force the interrupted path.
var gcMaxRuntime = 5 * time.Minute

func (s *DB) Service(maintenanceInterval time.Duration) db.DBService {
	return newService(s, maintenanceInterval)
}

type Service struct {
	sdb                 *DB
	maintenanceInterval time.Duration
	internalMeta        *db.Typed
	start               chan chan error
}

func (s *Service) String() string {
	return fmt.Sprintf("sqlite.service@%p", s)
}

func newService(sdb *DB, maintenanceInterval time.Duration) *Service {
	return &Service{
		sdb:                 sdb,
		maintenanceInterval: maintenanceInterval,
		internalMeta:        db.NewTyped(sdb, internalMetaPrefix),
		start:               make(chan chan error),
	}
}

func (s *Service) StartMaintenance() <-chan error {
	finishChan := make(chan error, 1)
	select {
	case s.start <- finishChan:
	default:
	}
	return finishChan
}

func (s *Service) Serve(ctx context.Context) error {
	// Run periodic maintenance
	// Figure out when we last ran maintenance and schedule accordingly. If
	// it was never, do it now.
	lastMaint, _, _ := s.internalMeta.Time(lastMaintKey)
	nextMaint := lastMaint.Add(s.maintenanceInterval)
	wait := time.Until(nextMaint)
	if wait < 0 {
		wait = time.Minute
	}
	slog.DebugContext(ctx, "Next periodic run due", "after", wait)
	timer := time.NewTimer(wait)

	if s.maintenanceInterval == 0 {
		timer.Stop()
	}

	for {
		var finishChan chan error
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
		case finishChan = <-s.start:
		}

		err := s.periodic(ctx)
		if finishChan != nil {
			finishChan <- err
		}

		if err != nil {
			return wrap(err)
		}

		if s.maintenanceInterval != 0 {
			timer.Reset(s.maintenanceInterval)
			slog.DebugContext(ctx, "Next periodic run due", "after", s.maintenanceInterval)
		}

		_ = s.internalMeta.PutTime(lastMaintKey, time.Now())
	}
}

func (s *Service) LastMaintenanceTime() time.Time {
	lastMaint, _, _ := s.internalMeta.Time(lastMaintKey)
	return lastMaint
}

func (s *Service) periodic(ctx context.Context) error {
	t0 := time.Now()
	slog.DebugContext(ctx, "Periodic start")

	t1 := time.Now()
	defer func() { slog.DebugContext(ctx, "Periodic done in", "t1", time.Since(t1), "t0t1", t1.Sub(t0)) }()

	if err := tidy(ctx, s.sdb.baseDB); err != nil {
		return err
	}

	return wrap(s.sdb.forEachFolder(func(fdb *folderDB) error {
		// Get the current device sequence, for comparison in the next step.
		seq, err := fdb.GetDeviceSequence(protocol.LocalDeviceID)
		if err != nil {
			return wrap(err)
		}
		// Get the last successful GC sequence. If it's the same as the
		// current sequence, nothing has changed and we can skip the GC
		// entirely.
		meta := db.NewTyped(fdb, internalMetaPrefix)
		if prev, _, err := meta.Int64(lastSuccessfulGCSeqKey); err != nil {
			return wrap(err)
		} else if seq == prev {
			var pending int
			if err := fdb.sql.Get(&pending, `SELECT count(*) FROM gc_retired_blocklists`); err != nil {
				return wrap(err)
			}
			if pending == 0 {
				slog.DebugContext(ctx, "Skipping unnecessary GC", "folder", fdb.folderID, "fdb", fdb.baseName)
				return nil
			}
		}

		// Every GC step takes updateLock per bounded chunk and releases it
		// between chunks, checking ctx there.
		if err := garbageCollectOldDeleted(ctx, fdb); err != nil {
			return wrap(err)
		}
		if err := garbageCollectNamesAndVersions(ctx, fdb); err != nil {
			return wrap(err)
		}

		if err := garbageCollectBlocklistsAndBlocks(ctx, fdb); err != nil {
			return wrap(err)
		}

		// Maintenance yields updateLock between bounded statements.
		if err := tidy(ctx, fdb.baseDB); err != nil {
			return wrap(err)
		}

		// Update the successful GC sequence.
		return wrap(meta.PutInt64(lastSuccessfulGCSeqKey, seq))
	}))
}

const tidyVacuumPages = 64

// Work limits bound SQLite work, not elapsed time on stalled storage.
func tidy(ctx context.Context, db *baseDB) error {
	conn, err := db.sql.Conn(ctx)
	if err != nil {
		return wrap(err)
	}
	defer conn.Close()

	step := func(stmt string, scan func(*sql.Rows) ([]any, error)) error {
		db.updateLock.Lock()
		start := time.Now()
		rows, err := conn.QueryContext(ctx, stmt)
		count := 0
		var values []any
		if err == nil {
			for rows.Next() {
				count++
				if scan != nil {
					if values, err = scan(rows); err != nil {
						break
					}
				} else {
					cols, _ := rows.Columns()
					values = make([]any, len(cols))
					ptrs := make([]any, len(cols))
					for i := range ptrs {
						ptrs[i] = &values[i]
					}
					if err = rows.Scan(ptrs...); err != nil {
						break
					}
				}
			}
			if err == nil {
				err = rows.Err()
			}
			if closeErr := rows.Close(); err == nil {
				err = closeErr
			}
		}
		duration := time.Since(start)
		db.updateLock.Unlock()
		slog.InfoContext(ctx, "Database tidy statement", "db", db.path, "statement", stmt, "duration", duration, "rows", count, "result", values, "error", err)
		return wrap(err)
	}

	// Statistics are refreshed only by PRAGMA optimize, under a hard time
	// budget. Full per-table ANALYZE moved to the offline maintenance
	// restart (analyzeOffline, db_analyze.go): on yarlung's 10 GB HDD folder
	// DB, ANALYZE "blocks" (4M rows, WITHOUT ROWID) walked the whole table
	// despite analysis_limit and held updateLock for 7m48s (2026-11-06 15:00
	// UTC), stalling Update and index handling into connection resets.
	// optimize re-analyzes only tables whose row count drifted materially;
	// statistics are rarely stale here. analysis_limit is per connection.
	if err := step(`PRAGMA analysis_limit = 1000`, nil); err != nil {
		return err
	}
	if err := tidyBudgetedStep(ctx, db, conn, `PRAGMA optimize`, tidyOptimizeBudget); err != nil {
		return err
	}
	freePages := 0
	readFree := func() error {
		return step(`PRAGMA freelist_count`, func(rows *sql.Rows) ([]any, error) {
			err := rows.Scan(&freePages)
			return []any{freePages}, err
		})
	}
	if err := readFree(); err != nil {
		return err
	}
	// Cap this run at its initial freelist, even if concurrent Updates free
	// more pages. Stop if auto_vacuum is off or a batch makes no progress.
	for budget := freePages; budget > 0; budget -= tidyVacuumPages {
		before := freePages
		if err := step(`PRAGMA incremental_vacuum(64)`, nil); err != nil {
			return err
		}
		if err := readFree(); err != nil {
			return err
		}
		if freePages == 0 || freePages >= before {
			break
		}
	}
	// The checkpoint runs in the checkpointer goroutine, without updateLock
	// (db_checkpointer.go): as a locked step it held the lock through its
	// fsyncs, 12.7 s on yarlung 2026-11-28 07:35:47. PASSIVE, as before:
	// TRUNCATE can wait on a pinned reader whose consumer is waiting for
	// Update. The checkpointer sets journal_size_limit on its connection.
	db.requestCheckpoint(true)
	return nil
}

func garbageCollectNamesAndVersions(ctx context.Context, fdb *folderDB) error {
	l := slog.With("folder", fdb.folderID, "fdb", fdb.baseName)

	for _, t := range []struct{ table, column string }{
		{"file_names", "name_idx"},
		{"file_versions", "version_idx"},
	} {
		var affected int64
		unreferenced := `NOT EXISTS (SELECT 1 FROM files f WHERE f.` + t.column + ` = ` + t.table + `.idx)`
		err := gcLiveChunks(ctx, fdb, t.table, "idx", func(lo, hi int64) ([]int64, error) {
			var idxs []int64
			err := fdb.sql.SelectContext(ctx, &idxs, `
				SELECT idx FROM `+t.table+`
				WHERE idx >= ? AND idx < ? AND `+unreferenced, lo, hi)
			return idxs, err
		}, func(idxs []int64) (int64, error) {
			// Rechecked: a row referenced since it was found stays.
			in, args := inKeys("idx", idxs)
			res, err := fdb.sql.ExecContext(ctx, `DELETE FROM `+t.table+` WHERE `+in+` AND `+unreferenced, args...)
			if err != nil {
				return 0, err
			}
			n, err := res.RowsAffected()
			affected += n
			return n, err
		})
		if err != nil {
			return wrap(err, "delete "+t.table)
		}
		l.DebugContext(ctx, "Removed unreferenced rows", "table", t.table, "affected", affected)
	}
	return nil
}

// inKeys returns the condition that column is one of keys, with its
// arguments. keys must not be empty.
func inKeys(column string, keys []int64) (string, []any) {
	args := make([]any, len(keys))
	for i, k := range keys {
		args[i] = k
	}
	return column + ` IN (?` + strings.Repeat(`,?`, len(keys)-1) + `)`, args
}

// gcLiveChunks deletes rows from a live table, up to the maximum key at the
// start, holding updateLock only to delete rows already found. Rows added
// later have higher keys and wait for the next run. key is the table's
// INTEGER PRIMARY KEY.
//
// find returns the keys to delete in the span [lo, hi) and runs without the
// lock, as a WAL reader. drop deletes the given keys and runs with the lock;
// it must recheck why they were to go, as an Update may have come between.
// It returns the number of rows it deleted. A span where find returns
// nothing never takes the lock.
//
// The search is what costs: on yarlung (18.8M files rows, 15 GB of memory)
// it reads mostly cold pages, and almost all spans have nothing to delete.
// Searching under the lock held it for over 30 min per run as one statement
// (2026-11-26), 30-60 s per span sized in keys (2026-11-29), 11.6-17.4 s
// for the name/version GC sized in rows (2026-11-30), and up to 31.9 s for
// the deleted-file GC (2026-12-23 20:55:41, no rows deleted, 6 writers
// waiting) even though walking the span first had just read it: under
// memory and disk pressure neither the size of a span nor reading it ahead
// bounds the search.
//
// A span is gcLiveSpanRows rows, not keys: its end is the key of that row
// from lo. Key density varies by orders of magnitude (yarlung 2026-11-29:
// [0, 2.1M) of files.sequence held 18,668 rows, [50.9M, 59.2M) 5,568,596).
//
// The size of a batch adapts to gcLiveHoldTarget from the measured hold of
// the previous one: it doubles while a batch holds the lock for under half
// the target and halves when one exceeds it.
func gcLiveChunks(ctx context.Context, fdb *folderDB, table, key string, find func(lo, hi int64) ([]int64, error), drop func(keys []int64) (int64, error)) error {
	var maxKey int64
	if err := fdb.sql.GetContext(ctx, &maxKey, `SELECT COALESCE(MAX(`+key+`), 0) FROM `+table); err != nil {
		return err
	}
	boundQuery := `SELECT ` + key + ` FROM ` + table + ` WHERE ` + key + ` >= ? ORDER BY ` + key + ` LIMIT 1 OFFSET ?`
	batch := max(gcLiveBatchStart, 1)
	for lo := int64(0); lo <= maxKey; {
		if err := ctx.Err(); err != nil {
			return err
		}
		// The end of the span is the key gcLiveSpanRows rows past lo, or
		// past the run's maximum when fewer rows remain.
		hi := maxKey + 1
		var next int64
		switch err := fdb.sql.GetContext(ctx, &next, boundQuery, lo, max(gcLiveSpanRows, 1)); {
		case err == nil:
			hi = min(next, hi)
		case !errors.Is(err, sql.ErrNoRows):
			return err
		}
		keys, err := find(lo, hi)
		if err != nil {
			return err
		}
		for len(keys) > 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
			cur := keys[:min(batch, len(keys))]
			keys = keys[len(cur):]
			held, err := gcLiveBatch(fdb, table, cur, drop)
			if err != nil {
				return err
			}
			if gcLiveChunkHook != nil {
				gcLiveChunkHook()
			}
			switch {
			case held > gcLiveHoldTarget:
				batch = max(batch/2, 1)
			case held < gcLiveHoldTarget/2 && len(cur) == batch:
				batch = min(2*batch, gcLiveBatchMax)
			}
		}
		lo = hi
	}
	return nil
}

// gcLiveBatch runs drop on keys under updateLock and returns how long it
// held the lock.
func gcLiveBatch(fdb *folderDB, table string, keys []int64, drop func(keys []int64) (int64, error)) (time.Duration, error) {
	fdb.updateLock.Lock()
	defer fdb.updateLock.Unlock()
	t0 := time.Now()
	n, err := drop(keys)
	fdb.updateLock.Mark(fmt.Sprintf("%s[%d,%d]found=%d deleted=%d", table, keys[0], keys[len(keys)-1], len(keys), n))
	if err == nil && n > 0 {
		// Readers between batches must not see need counts cached from
		// before the rows this batch dropped.
		fdb.invalidateNeedCounts()
	}
	return time.Since(t0), err
}

// oldDeletedCond selects the file rows the deleted-file GC drops: deleted
// longer than the retention ago and not needed. Receive-encrypted rows (a
// fixed timestamp says nothing about their age) and rows the index sender's
// high-water mark refers to are kept. Its arguments are those of
// oldDeletedArgs.
const oldDeletedCond = `f.deleted AND f.modified != ? AND f.modified < ? AND f.local_flags & ? = 0
	AND f.sequence NOT IN (SELECT sequence FROM indexids WHERE device_idx = ?)`

func oldDeletedArgs(fdb *folderDB, cutoff int64) []any {
	recvEncModified := 1234567890 * time.Second
	return []any{recvEncModified, cutoff, protocol.FlagLocalNeeded, fdb.localDeviceIdx}
}

func garbageCollectOldDeleted(ctx context.Context, fdb *folderDB) error {
	l := slog.With("folder", fdb.folderID, "fdb", fdb.baseName)
	if fdb.deleteRetention <= 0 {
		slog.DebugContext(ctx, "Delete retention is infinite, skipping cleanup")
		return nil
	}

	// Remove deleted files that are marked as not needed (we have processed
	// them) and they were deleted more than MaxDeletedFileAge ago.
	l.DebugContext(ctx, "Forgetting deleted files", "retention", fdb.deleteRetention)
	cutoff := time.Now().Add(-fdb.deleteRetention).UnixNano()
	var affected int64
	err := gcLiveChunks(ctx, fdb, "files", "sequence", func(lo, hi int64) ([]int64, error) {
		var seqs []int64
		err := fdb.sql.SelectContext(ctx, &seqs, `
			SELECT f.sequence FROM files f
			WHERE f.sequence >= ? AND f.sequence < ? AND `+oldDeletedCond,
			append([]any{lo, hi}, oldDeletedArgs(fdb, cutoff)...)...)
		return seqs, err
	}, func(seqs []int64) (int64, error) {
		n, err := dropOldDeletedLocked(ctx, fdb, cutoff, seqs)
		affected += n
		return n, err
	})
	if err != nil {
		return err
	}
	l.DebugContext(ctx, "Removed old deleted file records", "affected", affected)
	return nil
}

// dropOldDeletedLocked drops those of the given file rows that are still old
// deleted ones. The caller holds updateLock; this must not take it again
// (sync.Mutex is not reentrant: a re-lock self-deadlocks the GC service and
// wedges every later Update, observed live as a phantom connection whose
// dispatcherLoop blocked in Update forever).
func dropOldDeletedLocked(ctx context.Context, fdb *folderDB, cutoff int64, seqs []int64) (int64, error) {
	if len(seqs) == 0 {
		return 0, nil
	}
	// Rechecked: a row may have been needed, or taken as the index sender's
	// high-water mark, since it was found. A row that was replaced has a new
	// sequence.
	in, args := inKeys("f.sequence", seqs)
	where := ` WHERE ` + in + ` AND ` + oldDeletedCond
	args = append(args, oldDeletedArgs(fdb, cutoff)...)

	if !fdb.needBuilt.Load() {
		res, err := fdb.sql.ExecContext(ctx, `DELETE FROM files AS f`+where, args...)
		if err != nil {
			return 0, err
		}
		return res.RowsAffected()
	}

	// With the need tables maintained, dropping rows must be followed by a
	// per-name recalc: the dropped row may have carried the global flag or
	// been the row that satisfied a device's need.
	tx, err := fdb.sql.BeginTxx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback() //nolint:errcheck
	txp := &txPreparedStmts{Tx: tx}
	var names []string
	if err := txp.SelectContext(ctx, &names, `
		SELECT DISTINCT n.name FROM files f
		INNER JOIN file_names n ON n.idx = f.name_idx`+where, args...); err != nil {
		return 0, err
	}
	if len(names) == 0 {
		return 0, nil
	}
	res, err := txp.ExecContext(ctx, `DELETE FROM files AS f`+where, args...)
	if err != nil {
		return 0, err
	}
	for _, name := range names {
		if err := fdb.recalcGlobalForFile(txp, name); err != nil {
			return 0, err
		}
	}
	if err := txp.Commit(); err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

// garbageCollectBlocklistsAndBlocks removes blocklists and blocks not
// referred to by any files. The caller must NOT hold updateLock: the queue
// and full-scan paths acquire it per batch/chunk and release it between
// them so a long GC run does not wedge folder updates.
func garbageCollectBlocklistsAndBlocks(ctx context.Context, fdb *folderDB) error {
	// Remove blocklists not referred to by any files, then the blocks that
	// belonged to those hashes. File updates record retired hashes in
	// gc_retired_blocklists so the common path does not scan live tables.
	//
	// Foreign keys are disabled for the connection so we can delete orphans
	// without paying the FK trigger cost. Each unit of work runs in its own
	// transaction so a 5 minute time limit does not leave a multi-GB WAL from
	// one uncommitted DELETE, and so the folder lock can be released between
	// chunks.
	conn, err := fdb.sql.Connx(ctx)
	if err != nil {
		return wrap(err)
	}
	defer conn.Close()

	if _, err := conn.ExecContext(ctx, `PRAGMA foreign_keys = 0`); err != nil {
		return wrap(err)
	}
	defer func() { //nolint:contextcheck
		_, _ = conn.ExecContext(context.Background(), `PRAGMA foreign_keys = 1`)
	}()

	var pending int64
	if err := conn.GetContext(ctx, &pending, `SELECT count(*) FROM gc_retired_blocklists`); err != nil {
		return wrap(err)
	}

	meta := db.NewTyped(fdb, internalMetaPrefix)
	needsFull, ok, err := meta.Bool(gcNeedsFullScanKey)
	if err != nil {
		return wrap(err)
	}
	if !ok {
		// Unset means a pre-queue database: one live-table scan, then queue-only.
		if _, hadSeq, err := meta.Int64(lastSuccessfulGCSeqKey); err != nil {
			return wrap(err)
		} else if hadSeq {
			needsFull = true
		}
	}

	if pending > 0 {
		if err := garbageCollectRetiredBlocklists(ctx, fdb, conn); err != nil {
			return err
		}
	}

	if !needsFull {
		// Queue path is the source of truth after the first full scan.
		return nil
	}

	completed, err := garbageCollectOrphanBlocklistsFull(ctx, fdb, conn, gcMaxRuntime)
	if err != nil {
		return err
	}
	if !completed {
		// Time limit hit. Leave the flag set so the next run continues, rather
		// than claiming a full scan we did not finish.
		return nil
	}
	return meta.PutBool(gcNeedsFullScanKey, false)
}

// garbageCollectRetiredBlocklists processes the retirement queue in batches,
// holding updateLock only for one batch at a time. The NOT EXISTS predicates
// must be serialized against file updates (hence the lock), but a single
// unbatched transaction over a large queue holds the lock for many minutes on
// a multi-million-name folder, wedging every Update behind it; observed live
// on yarlung 2026-10-13 as a ~10 minute stall that parked a connection
// dispatcher long enough to recreate the phantom-connection state.
//
// The queue is walked once per run in hash order from a cursor, and every
// hash in a batch leaves it: a hash no file references has its blocklist
// and blocks deleted, and a hash some file still references is dropped,
// because every path that later removes that reference (replace, drop
// device, drop names) enqueues it again. Before, still-referenced hashes
// stayed queued and every batch was read from the head: on yarlung
// (2026-11-30, 1,128,870 queued) 9,996 of the first 10,000 were still
// referenced, each run re-read that head, deleted almost nothing and
// stopped ("made no progress"), and the batch held updateLock 1m54.98s
// (blocklists(118 of 10000)=10.956s blocks(2222)=1m43.94s), as it had at
// 2026-11-29 08:21 (1m56.8s). The deletes under the lock recheck the
// reference, so a wrong classification can only keep a row, never delete
// a referenced one.
//
// Each batch is classified and its blocklist and block rows read without
// the lock, so the locked deletes run on warm pages. The batch size
// adapts to gcLiveHoldTarget like gcLiveChunks, up to gcRetiredBatchSize,
// and the size a run ends with is where the next run starts (one hash for
// the first run of the process). An oversized batch shrinks the next one
// in proportion to its hold. The size used to restart at the full batch
// on every run and only halve after a batch had held the lock: on yarlung
// 2026-12-02 20:00:08 the first batch
// held updateLock 6m4.1s with 63 writers waiting (blocklists(9009 of
// 10000)=29.99s blocks(40133)=3m8.32s commit=2m4.898s), the second, at
// 5,000, 3m45.4s; earlier runs that day opened with 41.1 s and 42.0 s.
func garbageCollectRetiredBlocklists(ctx context.Context, fdb *folderDB, conn *sqlx.Conn) error {
	l := slog.With("folder", fdb.folderID, "db", fdb.baseName, "table", "gc_retired_blocklists")
	t0 := time.Now()
	var totalLists, totalBlocks, totalReferenced int64

	size := min(max(fdb.gcRetiredBatch.Load(), 1), int64(max(gcRetiredBatchSize, 1)))
	after := []byte{}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		// Without the lock: the next batch after the cursor, with whether
		// a file references each hash, and a read of the rows the locked
		// deletes will touch.
		var batch []struct {
			Hash       []byte `db:"blocklist_hash"`
			Referenced bool   `db:"referenced"`
		}
		if err := conn.SelectContext(ctx, &batch, `
			SELECT q.blocklist_hash,
				EXISTS (SELECT 1 FROM files f WHERE f.blocklist_hash = q.blocklist_hash) AS referenced
			FROM gc_retired_blocklists q
			WHERE q.blocklist_hash > ?
			ORDER BY q.blocklist_hash LIMIT ?`, after, size); err != nil {
			return wrap(err, "select retired batch")
		}
		if len(batch) == 0 {
			break
		}
		after = batch[len(batch)-1].Hash
		all := make([][]byte, len(batch))
		var unreferenced [][]byte
		for i, b := range batch {
			all[i] = b.Hash
			if !b.Referenced {
				unreferenced = append(unreferenced, b.Hash)
			}
		}
		if len(unreferenced) > 0 {
			// Columns outside the indexes, so the read pulls the table
			// pages the deletes rewrite, not only the index pages.
			in, args := blobInClause(unreferenced)
			var warm sql.NullInt64
			if err := conn.GetContext(ctx, &warm, `
				SELECT (SELECT sum(length(blprotobuf)) FROM blocklists WHERE blocklist_hash IN (`+in+`))
				     + (SELECT sum(size) FROM blocks WHERE blocklist_hash IN (`+in+`))`, append(args, args...)...); err != nil {
				return wrap(err, "read retired rows")
			}
		}

		fdb.updateLock.Lock()
		heldFrom := time.Now()
		deletedLists, deletedBlocks, dropped, err := gcRetiredBatchLocked(ctx, fdb, conn, all, unreferenced)
		held := time.Since(heldFrom)
		fdb.updateLock.Unlock()
		if err != nil {
			return err
		}
		totalLists += deletedLists
		totalBlocks += deletedBlocks
		totalReferenced += dropped

		// Test hook: runs with updateLock released, between batches. Lets
		// tests deterministically interleave an update. Nil in production.
		if gcRetiredBatchHook != nil {
			gcRetiredBatchHook()
		}
		switch {
		case held > gcLiveHoldTarget:
			// Shrink in proportion to the overshoot: halving after the 6m4s
			// batch above still left 3m45s for the next one.
			size = max(int64(float64(size)*float64(gcLiveHoldTarget)/float64(held)), 1)
		case held < gcLiveHoldTarget/2:
			size = min(size*2, int64(max(gcRetiredBatchSize, 1)))
		}
		fdb.gcRetiredBatch.Store(size)
	}

	l.DebugContext(ctx, "Retired GC", "runtime", time.Since(t0), "blocklists", totalLists, "blocks", totalBlocks, "stillReferenced", totalReferenced)
	return nil
}

// gcRetiredBatchLocked deletes the blocklists and blocks of the batch's
// unreferenced hashes and removes every batch hash from the queue that is
// either still referenced or fully deleted, in one transaction. The caller
// holds updateLock. Returns blocklists and blocks deleted and queue rows
// dropped as still referenced.
func gcRetiredBatchLocked(ctx context.Context, fdb *folderDB, conn *sqlx.Conn, all, unreferenced [][]byte) (int64, int64, int64, error) {
	tx, err := conn.BeginTxx(ctx, nil)
	if err != nil {
		return 0, 0, 0, wrap(err)
	}
	defer tx.Rollback() //nolint:errcheck

	var deletedLists, deletedBlocks int64
	if len(unreferenced) > 0 {
		in, args := blobInClause(unreferenced)
		deletedLists, err = execRowsAffected(ctx, tx, `
			DELETE FROM blocklists
			WHERE blocklist_hash IN (`+in+`)
			  AND NOT EXISTS (
				SELECT 1 FROM files WHERE files.blocklist_hash = blocklists.blocklist_hash
			  )`, args)
		if err != nil {
			return 0, 0, 0, wrap(err, "delete retired blocklists")
		}
		fdb.updateLock.Mark(fmt.Sprintf("blocklists(%d of %d)", deletedLists, len(all)))

		deletedBlocks, err = execRowsAffected(ctx, tx, `
			DELETE FROM blocks
			WHERE blocklist_hash IN (`+in+`)
			  AND NOT EXISTS (
				SELECT 1 FROM files WHERE files.blocklist_hash = blocks.blocklist_hash
			  )`, args)
		if err != nil {
			return 0, 0, 0, wrap(err, "delete retired blocks")
		}
		fdb.updateLock.Mark(fmt.Sprintf("blocks(%d)", deletedBlocks))
	}

	// Every batch hash leaves the queue: referenced ones are re-enqueued by
	// whatever removes their last reference; the rest are gone from both
	// tables now.
	in, args := blobInClause(all)
	dropped, err := execRowsAffected(ctx, tx, `
		DELETE FROM gc_retired_blocklists
		WHERE blocklist_hash IN (`+in+`)
		  AND EXISTS (
			SELECT 1 FROM files WHERE files.blocklist_hash = gc_retired_blocklists.blocklist_hash
		  )`, args)
	if err != nil {
		return 0, 0, 0, wrap(err, "drop referenced retired")
	}
	if _, err := tx.ExecContext(ctx, `
		DELETE FROM gc_retired_blocklists
		WHERE blocklist_hash IN (`+in+`)
		AND NOT EXISTS (
			SELECT 1 FROM blocklists WHERE blocklists.blocklist_hash = gc_retired_blocklists.blocklist_hash
		)
		AND NOT EXISTS (
			SELECT 1 FROM blocks WHERE blocks.blocklist_hash = gc_retired_blocklists.blocklist_hash
		)`, args...); err != nil {
		return 0, 0, 0, wrap(err, "delete retired queue")
	}
	fdb.updateLock.Mark(fmt.Sprintf("queue(%d referenced)", dropped))

	if err := tx.Commit(); err != nil {
		return 0, 0, 0, wrap(err, "commit retired gc")
	}
	fdb.updateLock.Mark("commit")
	return deletedLists, deletedBlocks, dropped, nil
}

// blobInClause returns an "?, ?, ..." placeholder string with one slot per
// blob and the blobs as args, for IN clauses. Batches are bounded by
// gcRetiredBatchSize, well under SQLITE_MAX_VARIABLE_NUMBER.
func blobInClause(blobs [][]byte) (string, []any) {
	var sb strings.Builder
	args := make([]any, 0, len(blobs))
	for i, b := range blobs {
		if i > 0 {
			sb.WriteString(", ")
		}
		sb.WriteString("?")
		args = append(args, b)
	}
	return sb.String(), args
}

// execRowsAffected runs a statement and reports affected rows, folding the
// RowsAffected error into the exec error.
func execRowsAffected(ctx context.Context, tx *sqlx.Tx, query string, args []any) (int64, error) {
	res, err := tx.ExecContext(ctx, query, args...)
	if err != nil {
		return 0, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return 0, err
	}
	return n, nil
}

// garbageCollectOrphanBlocklistsFull scans every blocklist with the NOT EXISTS
// files predicate, in time-bounded chunks. It returns completed=false when the
// time limit stopped it early, so the caller can leave the "needs a full scan"
// flag set and try again next run. Clearing that flag on an interrupted scan
// would silently strand the orphans that predate the retirement queue.
func garbageCollectOrphanBlocklistsFull(ctx context.Context, fdb *folderDB, conn *sqlx.Conn, maxRuntime time.Duration) (bool, error) {
	var rows int64
	if err := conn.GetContext(ctx, &rows, `SELECT count(*) FROM blocklists`); err != nil {
		return false, wrap(err)
	}
	chunks := max(gcMinChunks, rows/gcChunkSize)
	l := slog.With("folder", fdb.folderID, "fdb", fdb.baseName, "table", "blocklists", "rows", rows, "chunks", chunks)
	t0 := time.Now()

	for i, br := range randomBlobRanges(int(chunks)) {
		if d := time.Since(t0); d > maxRuntime {
			l.InfoContext(ctx, "GC was interrupted due to exceeding time limit", "processed", i, "runtime", time.Since(t0))
			return false, nil
		}

		q := fmt.Sprintf(`
			DELETE FROM blocklists
			WHERE %s AND NOT EXISTS (
				SELECT 1 FROM files WHERE files.blocklist_hash = blocklists.blocklist_hash
			)`, br.SQL("blocklists.blocklist_hash"))

		fdb.updateLock.Lock()
		tx, err := conn.BeginTxx(ctx, nil)
		if err != nil {
			fdb.updateLock.Unlock()
			return false, wrap(err)
		}
		res, err := tx.ExecContext(ctx, q)
		if err != nil {
			_ = tx.Rollback()
			fdb.updateLock.Unlock()
			return false, wrap(err, "delete from blocklists")
		}

		if _, err := tx.ExecContext(ctx, `
			DELETE FROM blocks
			WHERE NOT EXISTS (
				SELECT 1 FROM files WHERE files.blocklist_hash = blocks.blocklist_hash
			)
			AND NOT EXISTS (
				SELECT 1 FROM blocklists WHERE blocklists.blocklist_hash = blocks.blocklist_hash
			)`); err != nil {
			_ = tx.Rollback()
			fdb.updateLock.Unlock()
			return false, wrap(err, "delete orphan blocks")
		}

		if err := tx.Commit(); err != nil {
			fdb.updateLock.Unlock()
			return false, wrap(err, "commit blocklists")
		}
		fdb.updateLock.Unlock()

		l.DebugContext(ctx, "GC query result", "processed", i, "runtime", time.Since(t0), "result", slogutil.Expensive(func() any {
			n, err := res.RowsAffected()
			if err != nil {
				return slogutil.Error(err)
			}
			return slog.Int64("rows", n)
		}))
	}
	return true, nil
}

// blobRange defines a range for blob searching. A range is open ended if
// start or end is nil.
type blobRange struct {
	start, end []byte
}

// SQL returns the SQL where clause for the given range, e.g.
// `column >= x'49249248' AND column < x'6db6db6c'`
func (r blobRange) SQL(name string) string {
	var sb strings.Builder
	if r.start != nil {
		fmt.Fprintf(&sb, "%s >= x'%x'", name, r.start)
	}
	if r.start != nil && r.end != nil {
		sb.WriteString(" AND ")
	}
	if r.end != nil {
		fmt.Fprintf(&sb, "%s < x'%x'", name, r.end)
	}
	return sb.String()
}

// randomBlobRanges returns n blobRanges in random order
func randomBlobRanges(n int) []blobRange {
	ranges := blobRanges(n)
	rand.Shuffle(len(ranges), func(i, j int) { ranges[i], ranges[j] = ranges[j], ranges[i] })
	return ranges
}

// blobRanges returns n blobRanges
func blobRanges(n int) []blobRange {
	// We use three byte (24 bit) prefixes to get fairly granular ranges and easy bit
	// conversions.
	rangeSize := (1 << 24) / n
	ranges := make([]blobRange, 0, n)
	var prev []byte
	for i := range n {
		var pref []byte
		if i < n-1 {
			end := (i + 1) * rangeSize
			pref = intToBlob(end)
		}
		ranges = append(ranges, blobRange{prev, pref})
		prev = pref
	}
	return ranges
}

func intToBlob(n int) []byte {
	var pref [4]byte
	binary.BigEndian.PutUint32(pref[:], uint32(n)) //nolint:gosec
	// first byte is always zero and not part of the range
	return pref[1:]
}

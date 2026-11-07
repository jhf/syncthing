// Copyright (C) 2025 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package sqlite

import (
	"bytes"
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"slices"
	"time"

	"github.com/jmoiron/sqlx"
	"github.com/syncthing/syncthing/internal/db"
	"github.com/syncthing/syncthing/internal/gen/dbproto"
	"github.com/syncthing/syncthing/internal/itererr"
	"github.com/syncthing/syncthing/internal/slogutil"
	"github.com/syncthing/syncthing/lib/osutil"
	"github.com/syncthing/syncthing/lib/protocol"
	"github.com/syncthing/syncthing/lib/sliceutil"
	"google.golang.org/protobuf/proto"
)

const (
	// Arbitrarily chosen values for checkpoint frequency....
	updatePointsPerFile   = 100
	updatePointsPerBlock  = 1
	updatePointsThreshold = 250_000
)

func (s *folderDB) Update(device protocol.DeviceID, fs []protocol.FileInfo, options db.UpdateOptions) error {
	// Update runs on one OS thread so its storage counters say whether the
	// prefetch and the rows phase read pages from disk, wrote them out, or
	// waited on neither.
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	pfStart, pfT := sampleThreadIO(), time.Now()
	s.prefetchUpdate(device, fs, options)
	prefetch := fmt.Sprintf(" prefetch=%v", time.Since(pfT).Round(time.Microsecond)) + sampleThreadIO().readPages(pfStart, "prefetchReadPages")
	s.updateLock.Lock()
	defer s.updateLock.Unlock()
	// This can change global flags, so every cached need count is suspect.
	defer s.invalidateNeedCounts()

	deviceIdx, err := s.deviceIdxLocked(device)
	if err != nil {
		return wrap(err)
	}

	var tx *sqlx.Tx
	if options.Durable {
		conn, release, err := s.pullCommitConnectionLocked()
		if err != nil {
			return wrap(err)
		}
		defer release()
		tx, err = conn.BeginTxx(context.Background(), nil)
		if err != nil {
			return wrap(err)
		}
	} else {
		tx, err = s.sql.BeginTxx(context.Background(), nil)
	}
	if err != nil {
		return wrap(err)
	}
	defer tx.Rollback() //nolint:errcheck
	txp := &txPreparedStmts{Tx: tx}

	// A device the need tracking does not know yet gets its full detail set
	// before the batch lands; the batch's per-name maintenance then adjusts
	// the names it announces.
	if device != protocol.LocalDeviceID && s.needBuilt.Load() {
		if err := s.backfillNeedForDevice(txp, deviceIdx); err != nil {
			return wrap(err)
		}
		s.updateLock.Mark("backfill")
	}

	//nolint:sqlclosecheck
	insertNameStmt, err := txp.Preparex(`
		INSERT INTO file_names(name)
		VALUES (?)
		ON CONFLICT(name) DO UPDATE
			SET name = excluded.name
		RETURNING idx
	`)
	if err != nil {
		return wrap(err, "prepare insert name")
	}

	//nolint:sqlclosecheck
	insertVersionStmt, err := txp.Preparex(`
		INSERT INTO file_versions (version)
		VALUES (?)
		ON CONFLICT(version) DO UPDATE
			SET version = excluded.version
		RETURNING idx
	`)
	if err != nil {
		return wrap(err, "prepare insert version")
	}

	//nolint:sqlclosecheck
	insertFileStmt, err := txp.Preparex(`
		INSERT OR REPLACE INTO files (device_idx, remote_sequence, type, modified, size, deleted, local_flags, blocklist_hash, name_idx, version_idx)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		RETURNING sequence
	`)
	if err != nil {
		return wrap(err, "prepare insert file")
	}

	//nolint:sqlclosecheck
	insertFileInfoStmt, err := txp.Preparex(`
		INSERT INTO fileinfos (sequence, fiprotobuf)
		VALUES (?, ?)
	`)
	if err != nil {
		return wrap(err, "prepare insert fileinfo")
	}

	//nolint:sqlclosecheck
	insertBlockListStmt, err := txp.Preparex(`
		INSERT OR IGNORE INTO blocklists (blocklist_hash, blprotobuf)
		VALUES (?, ?)
	`)
	if err != nil {
		return wrap(err, "prepare insert blocklist")
	}

	var prevRemoteSeq int64
	s.updateLock.Mark("begin")
	// Each row runs the same statements; summing their time per statement
	// tells which one a long rows phase spent its time in.
	var steps updateRowSteps
	ioStart := sampleThreadIO()
	t := time.Now()
	lap := func(d *time.Duration) {
		now := time.Now()
		*d += now.Sub(t)
		t = now
	}
	for i, f := range fs {
		f.Name = osutil.NormalizedFilename(f.Name)

		var blockshash *[]byte
		if len(f.Blocks) > 0 {
			f.BlocksHash = protocol.BlocksHash(f.Blocks)
			blockshash = &f.BlocksHash
		} else {
			f.BlocksHash = nil
		}

		// Insert the file.
		//
		// If it is a remote file, set remote_sequence otherwise leave it at
		// null. Returns the new local sequence.
		var remoteSeq *int64
		if device != protocol.LocalDeviceID {
			if i > 0 && f.Sequence == prevRemoteSeq {
				return fmt.Errorf("duplicate remote sequence number %d", prevRemoteSeq)
			}
			prevRemoteSeq = f.Sequence
			remoteSeq = &f.Sequence
		}

		var nameIdx int64
		lap(&steps.prep)
		if err := insertNameStmt.Get(&nameIdx, f.Name); err != nil {
			return wrap(err, "insert name")
		}
		lap(&steps.name)

		var versionIdx int64
		if err := insertVersionStmt.Get(&versionIdx, f.Version.String()); err != nil {
			return wrap(err, "insert version")
		}
		lap(&steps.version)

		var newHash []byte
		if blockshash != nil {
			newHash = *blockshash
		}
		if err := retireReplacedBlocklist(txp, deviceIdx, nameIdx, newHash); err != nil {
			return wrap(err)
		}
		lap(&steps.retire)

		var localSeq int64
		if err := insertFileStmt.Get(&localSeq, deviceIdx, remoteSeq, f.Type, f.ModTime().UnixNano(), f.Size, f.IsDeleted(), f.LocalFlags, blockshash, nameIdx, versionIdx); err != nil {
			return wrap(err, "insert file")
		}
		lap(&steps.file)

		if len(f.Blocks) > 0 {
			// Indirect the block list
			blocks := sliceutil.Map(f.Blocks, protocol.BlockInfo.ToWire)
			bs, err := proto.Marshal(&dbproto.BlockList{Blocks: blocks})
			if err != nil {
				return wrap(err, "marshal blocklist")
			}
			if _, err := insertBlockListStmt.Exec(f.BlocksHash, bs); err != nil {
				return wrap(err, "insert blocklist")
			}
			lap(&steps.blocklist)
			if device == protocol.LocalDeviceID && !options.SkipBlockIndex {
				// Insert all blocks
				if err := s.insertBlocksLocked(txp, f.BlocksHash, f.Blocks); err != nil {
					return wrap(err, "insert blocks")
				}
				lap(&steps.blocks)
			}

			f.Blocks = nil
		}

		// Insert the fileinfo
		if device == protocol.LocalDeviceID {
			f.Sequence = localSeq
		}
		bs, err := proto.Marshal(f.ToWire(true))
		if err != nil {
			return wrap(err, "marshal fileinfo")
		}
		if _, err := insertFileInfoStmt.Exec(localSeq, bs); err != nil {
			return wrap(err, "insert fileinfo")
		}
		lap(&steps.fileinfo)

		// Update global and need
		if err := s.recalcGlobalForFile(txp, f.Name); err != nil {
			return wrap(err)
		}
		lap(&steps.global)
	}

	ioRows := sampleThreadIO().sub(ioStart)
	s.updateLock.Mark(fmt.Sprintf("rows(%d)", len(fs)))
	s.updateLock.Detail(steps.String() + ioRows + prefetch)
	if err := tx.Commit(); err != nil {
		return wrap(err)
	}
	s.updateLock.Mark("commit")

	s.periodicCheckpointLocked(fs)
	s.updateLock.Mark("checkpoint")
	return nil
}

// updateRowSteps sums an Update's rows phase per statement; prep is the Go
// work between statements (hashing, marshalling).
type updateRowSteps struct {
	prep, name, version, retire, file, blocklist, blocks, fileinfo, global time.Duration
}

func (r updateRowSteps) String() string {
	ms := func(d time.Duration) time.Duration { return d.Round(time.Microsecond) }
	return fmt.Sprintf("name=%v version=%v retire=%v file=%v blocklist=%v blocks=%v fileinfo=%v global=%v prep=%v",
		ms(r.name), ms(r.version), ms(r.retire), ms(r.file), ms(r.blocklist), ms(r.blocks), ms(r.fileinfo), ms(r.global), ms(r.prep))
}

func enqueueRetiredBlocklist(txp *txPreparedStmts, hash []byte) error {
	if len(hash) == 0 {
		return nil
	}
	stmt, err := txp.Preparex(`
		INSERT OR IGNORE INTO gc_retired_blocklists (blocklist_hash)
		VALUES (?)
	`)
	if err != nil {
		return wrap(err, "prepare retire blocklist")
	}
	_, err = stmt.Exec(hash)
	return wrap(err, "retire blocklist")
}

func retireReplacedBlocklist(txp *txPreparedStmts, deviceIdx, nameIdx int64, newHash []byte) error {
	stmt, err := txp.Preparex(`
		SELECT blocklist_hash FROM files
		WHERE device_idx = ? AND name_idx = ?
	`)
	if err != nil {
		return wrap(err, "prepare select old blocklist")
	}
	var old []byte
	if err := stmt.Get(&old, deviceIdx, nameIdx); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		return wrap(err, "select old blocklist")
	}
	if len(old) == 0 || bytes.Equal(old, newHash) {
		return nil
	}
	return enqueueRetiredBlocklist(txp, old)
}

func retireBlocklistsForDevice(txp *txPreparedStmts, deviceIdx int64) error {
	stmt, err := txp.Preparex(`
		INSERT OR IGNORE INTO gc_retired_blocklists (blocklist_hash)
		SELECT DISTINCT blocklist_hash FROM files
		WHERE device_idx = ? AND blocklist_hash IS NOT NULL
	`)
	if err != nil {
		return wrap(err, "prepare retire device blocklists")
	}
	_, err = stmt.Exec(deviceIdx)
	return wrap(err, "retire device blocklists")
}

func retireBlocklistsForNamedFiles(txp *txPreparedStmts, deviceIdx int64, names []string) error {
	if len(names) == 0 {
		return nil
	}
	query, args, err := sqlx.In(`
		INSERT OR IGNORE INTO gc_retired_blocklists (blocklist_hash)
		SELECT DISTINCT f.blocklist_hash FROM files f
		INNER JOIN file_names n ON n.idx = f.name_idx
		WHERE f.device_idx = ? AND n.name IN (?) AND f.blocklist_hash IS NOT NULL
	`, deviceIdx, names)
	if err != nil {
		return wrap(err, "prepare retire named blocklists")
	}
	_, err = txp.Exec(query, args...)
	return wrap(err, "retire named blocklists")
}

func (s *folderDB) DropDevice(device protocol.DeviceID) error {
	if device == protocol.LocalDeviceID {
		panic("bug: cannot drop local device")
	}

	s.updateLock.Lock()
	defer s.updateLock.Unlock()
	// Cascades to this device's files, so cached need counts are suspect.
	defer s.invalidateNeedCounts()

	tx, err := s.sql.BeginTxx(context.Background(), nil)
	if err != nil {
		return wrap(err)
	}
	defer tx.Rollback() //nolint:errcheck
	txp := &txPreparedStmts{Tx: tx}

	var deviceIdx int64
	if err := tx.Get(&deviceIdx, `SELECT idx FROM devices WHERE device_id = ?`, device.String()); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return wrap(tx.Commit())
		}
		return wrap(err)
	}
	if err := retireBlocklistsForDevice(txp, deviceIdx); err != nil {
		return wrap(err)
	}

	// Drop the device, which cascades to delete all files etc for it
	if _, err := tx.Exec(`DELETE FROM devices WHERE device_id = ?`, device.String()); err != nil {
		return wrap(err)
	}

	// Recalc the globals for all affected folders
	if err := s.recalcGlobalForFolder(txp); err != nil {
		return wrap(err)
	}

	// The cascade removed every row the device had, which moves globals and
	// changes every other device's needs in ways per-name maintenance does
	// not see; rebuild the need tables in the background instead.
	if s.needTrackingActive() {
		if err := s.resetNeedTracking(txp); err != nil {
			return wrap(err)
		}
	}

	return wrap(tx.Commit())
}

func (s *folderDB) DropAllFiles(device protocol.DeviceID) error {
	s.updateLock.Lock()
	defer s.updateLock.Unlock()
	defer s.invalidateNeedCounts()

	// This is a two part operation, first dropping all the files and then
	// recalculating the global state for the entire folder.

	deviceIdx, err := s.deviceIdxLocked(device)
	if err != nil {
		return wrap(err)
	}

	tx, err := s.sql.BeginTxx(context.Background(), nil)
	if err != nil {
		return wrap(err)
	}
	defer tx.Rollback() //nolint:errcheck
	txp := &txPreparedStmts{Tx: tx}

	if _, err := tx.Exec(`
		UPDATE indexids SET sequence = 0
		WHERE device_idx = ?
	`, deviceIdx); err != nil {
		return wrap(err)
	}

	if err := retireBlocklistsForDevice(txp, deviceIdx); err != nil {
		return wrap(err)
	}

	// Drop all the file entries

	result, err := tx.Exec(`
		DELETE FROM files
		WHERE device_idx = ?
	`, deviceIdx)
	if err != nil {
		return wrap(err)
	}
	if n, err := result.RowsAffected(); err == nil && n == 0 {
		// The delete affected no rows, so we don't need to redo the entire
		// global/need calculation.
		return wrap(tx.Commit())
	}

	// Recalc global for the entire folder

	if err := s.recalcGlobalForFolder(txp); err != nil {
		return wrap(err)
	}

	// The device's rows are all gone: it now needs every global, and globals
	// it held moved to other rows. Too broad for per-name maintenance; reset
	// and let the background builder redo the need tables.
	if s.needTrackingActive() {
		if err := s.resetNeedTracking(txp); err != nil {
			return wrap(err)
		}
	}
	return wrap(tx.Commit())
}

func (s *folderDB) DropFilesNamed(device protocol.DeviceID, names []string) error {
	for i := range names {
		names[i] = osutil.NormalizedFilename(names[i])
	}

	s.updateLock.Lock()
	defer s.updateLock.Unlock()
	defer s.invalidateNeedCounts()

	deviceIdx, err := s.deviceIdxLocked(device)
	if err != nil {
		return wrap(err)
	}

	tx, err := s.sql.BeginTxx(context.Background(), nil)
	if err != nil {
		return wrap(err)
	}
	defer tx.Rollback() //nolint:errcheck
	txp := &txPreparedStmts{Tx: tx}

	if err := retireBlocklistsForNamedFiles(txp, deviceIdx, names); err != nil {
		return wrap(err)
	}

	// Drop the named files

	query, args, err := sqlx.In(`
		DELETE FROM files
		WHERE device_idx = ? AND name_idx IN (
			SELECT idx FROM file_names WHERE name IN (?)
		)
	`, deviceIdx, names)
	if err != nil {
		return wrap(err)
	}
	if _, err := tx.Exec(query, args...); err != nil {
		return wrap(err)
	}

	// Recalc globals for the named files

	for _, name := range names {
		if err := s.recalcGlobalForFile(txp, name); err != nil {
			return wrap(err)
		}
	}

	return wrap(tx.Commit())
}

func (s *folderDB) blockIndexEmpty() (bool, error) {
	var exists bool
	err := s.sql.Get(&exists, `SELECT EXISTS (SELECT 1 FROM blocks LIMIT 1)`)
	if err != nil {
		return false, wrap(err)
	}
	return !exists, nil
}

func (s *folderDB) DropBlockIndex() error {
	s.updateLock.Lock()
	defer s.updateLock.Unlock()

	empty, err := s.blockIndexEmpty()
	if err != nil || empty {
		return err
	}

	if _, err := s.sql.Exec(`DELETE FROM blocks`); err != nil {
		return wrap(err)
	}

	return s.vacuumAndOptimize()
}

func (s *folderDB) PopulateBlockIndex() error {
	s.updateLock.Lock()
	defer s.updateLock.Unlock()

	empty, err := s.blockIndexEmpty()
	if err != nil || !empty {
		return err
	}

	tx, err := s.sql.BeginTxx(context.Background(), nil)
	if err != nil {
		return wrap(err)
	}
	defer tx.Rollback()
	txp := &txPreparedStmts{Tx: tx}

	// Iterate all local files that have a blocklist
	rows, err := tx.Queryx(`
		SELECT f.blocklist_hash, bl.blprotobuf FROM files f
		INNER JOIN blocklists bl ON bl.blocklist_hash = f.blocklist_hash
		WHERE f.device_idx = ? AND f.blocklist_hash IS NOT NULL
	`, s.localDeviceIdx)
	if err != nil {
		return wrap(err)
	}
	defer rows.Close()

	for rows.Next() {
		var blocklistHash []byte
		var blProtobuf []byte
		if err := rows.Scan(&blocklistHash, &blProtobuf); err != nil {
			return wrap(err)
		}

		var bl dbproto.BlockList
		if err := proto.Unmarshal(blProtobuf, &bl); err != nil {
			return wrap(err, "unmarshal blocklist")
		}

		blocks := make([]protocol.BlockInfo, len(bl.Blocks))
		for i, b := range bl.Blocks {
			blocks[i] = protocol.BlockInfoFromWire(b)
		}

		if err := s.insertBlocksLocked(txp, blocklistHash, blocks); err != nil {
			return wrap(err, "insert blocks")
		}
	}
	if err := rows.Err(); err != nil {
		return wrap(err)
	}

	return wrap(tx.Commit())
}

func (*folderDB) insertBlocksLocked(tx *txPreparedStmts, blocklistHash []byte, blocks []protocol.BlockInfo) error {
	if len(blocks) == 0 {
		return nil
	}
	bs := make([]map[string]any, len(blocks))
	for i, b := range blocks {
		bs[i] = map[string]any{
			"hash":           b.Hash,
			"blocklist_hash": blocklistHash,
			"idx":            i,
			"offset":         b.Offset,
			"size":           b.Size,
		}
	}

	// Very large block lists (>8000 blocks) result in "too many variables"
	// error. Chunk it to a reasonable size.
	for chunk := range slices.Chunk(bs, 1000) {
		if _, err := tx.NamedExec(`
			INSERT OR IGNORE INTO blocks (hash, blocklist_hash, idx, offset, size)
			VALUES (:hash, :blocklist_hash, :idx, :offset, :size)
		`, chunk); err != nil {
			return wrap(err)
		}
	}
	return nil
}

func (s *folderDB) recalcGlobalForFolder(txp *txPreparedStmts) error {
	// Select files where there is no global, those are the ones we need to
	// recalculate.
	//nolint:sqlclosecheck
	namesStmt, err := txp.Preparex(`
		SELECT n.name FROM files f
		INNER JOIN file_names n ON n.idx = f.name_idx
		WHERE NOT EXISTS (
			SELECT 1 FROM files g
			WHERE g.name_idx = f.name_idx AND g.local_flags & ? != 0
		)
		GROUP BY n.name
	`)
	if err != nil {
		return wrap(err)
	}
	rows, err := namesStmt.Queryx(protocol.FlagLocalGlobal)
	if err != nil {
		return wrap(err)
	}
	defer rows.Close()
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return wrap(err)
		}
		if err := s.recalcGlobalForFile(txp, name); err != nil {
			return wrap(err)
		}
	}
	return wrap(rows.Err())
}

func (s *folderDB) recalcGlobalForFile(txp *txPreparedStmts, file string) error {
	//nolint:sqlclosecheck
	selStmt, err := txp.Preparex(`
		SELECT n.name, n.idx AS name_idx, f.device_idx, f.sequence, f.type, f.modified, f.size, v.version, f.deleted, f.local_flags FROM files f
		INNER JOIN file_versions v ON v.idx = f.version_idx
		INNER JOIN file_names n ON n.idx = f.name_idx
		WHERE n.name = ?
	`)
	if err != nil {
		return wrap(err, "prepare select")
	}
	es, err := itererr.Collect(iterStructs[fileRow](selStmt.Queryx(file)))
	if err != nil {
		return wrap(err)
	}
	if len(es) == 0 {
		// All rows for the name are gone; make sure the maintained need
		// tables do not keep a stale contribution for it.
		if s.needTrackingActive() {
			return s.clearNeedForName(txp, file)
		}
		return nil
	}

	// Sort the entries; the global entry is at the head of the list
	slices.SortFunc(es, fileRow.Compare)

	// The global version is the first one in the list that is not invalid,
	// or just the first one in the list if all are invalid.
	globRaw := slices.IndexFunc(es, func(e fileRow) bool { return !e.IsInvalid() })
	globalValid := globRaw >= 0
	global := es[max(globRaw, 0)]

	// We "have" the file if the position in the list of versions is at the
	// global version or better, or if the version is the same as the global
	// file (we might be further down the list due to invalid flags), or if
	// the global is deleted and we don't have it at all...
	localIdx := slices.IndexFunc(es, func(e fileRow) bool { return e.DeviceIdx == s.localDeviceIdx })
	hasLocal := localIdx >= 0 && localIdx <= max(globRaw, 0) || // have a better or equal version
		localIdx >= 0 && es[localIdx].Version.Equal(global.Version.Vector) || // have an equal version but invalid/ignored
		localIdx < 0 && global.Deleted // missing it, but the global is also deleted

	// Set the global flag on the global entry. Set the need flag if the
	// local device needs this file, unless it's invalid.
	global.LocalFlags |= protocol.FlagLocalGlobal
	if hasLocal || global.IsInvalid() {
		global.LocalFlags &= ^protocol.FlagLocalNeeded
	} else {
		global.LocalFlags |= protocol.FlagLocalNeeded
	}
	//nolint:sqlclosecheck
	upStmt, err := txp.Preparex(`
		UPDATE files SET local_flags = ?
		WHERE device_idx = ? AND sequence = ?
	`)
	if err != nil {
		return wrap(err)
	}
	if _, err := upStmt.Exec(global.LocalFlags, global.DeviceIdx, global.Sequence); err != nil {
		return wrap(err)
	}

	// Clear the need and global flags on all other entries
	//nolint:sqlclosecheck
	upStmt, err = txp.Preparex(`
		UPDATE files SET local_flags = local_flags & ?
		WHERE name_idx = (SELECT idx FROM file_names WHERE name = ?) AND sequence != ? AND local_flags & ? != 0
	`)
	if err != nil {
		return wrap(err, "prepare update")
	}
	if _, err := upStmt.Exec(^(protocol.FlagLocalNeeded | protocol.FlagLocalGlobal), global.Name, global.Sequence, protocol.FlagLocalNeeded|protocol.FlagLocalGlobal); err != nil {
		return wrap(err)
	}

	// Maintain the incremental need tables (and the build journal while the
	// initial build is running) from the rows already loaded above.
	if s.needTrackingActive() {
		if err := s.recalcNeedForFile(txp, global.NameIdx, es, global, globalValid); err != nil {
			return err
		}
		if !s.needBuilt.Load() {
			if err := s.journalNeedBuildName(txp, global.NameIdx); err != nil {
				return err
			}
		}
	}

	return nil
}

func (s *DB) folderIdxLocked(folderID string) (int64, error) {
	if _, err := s.stmt(`
		INSERT OR IGNORE INTO folders(folder_id)
		VALUES (?)
	`).Exec(folderID); err != nil {
		return 0, wrap(err)
	}
	var idx int64
	if err := s.stmt(`
		SELECT idx FROM folders
		WHERE folder_id = ?
	`).Get(&idx, folderID); err != nil {
		return 0, wrap(err)
	}

	return idx, nil
}

type fileRow struct {
	Name       string
	NameIdx    int64 `db:"name_idx"`
	Version    dbVector
	DeviceIdx  int64 `db:"device_idx"`
	Sequence   int64
	Type       protocol.FileInfoType `db:"type"`
	Modified   int64
	Size       int64
	LocalFlags protocol.FlagLocal `db:"local_flags"`
	Deleted    bool
}

func (e fileRow) Compare(other fileRow) int {
	// From FileInfo.WinsConflict
	vc := e.Version.Compare(other.Version.Vector)
	switch vc {
	case protocol.Equal:
		if e.IsInvalid() != other.IsInvalid() {
			if e.IsInvalid() {
				return 1
			}
			return -1
		}

		// Compare the device ID index, lower is better. This is only
		// deterministic to the extent that LocalDeviceID will always be the
		// lowest one, order between remote devices is random (and
		// irrelevant).
		return cmp.Compare(e.DeviceIdx, other.DeviceIdx)
	case protocol.Greater: // we are newer
		return -1
	case protocol.Lesser: // we are older
		return 1
	case protocol.ConcurrentGreater, protocol.ConcurrentLesser: // there is a conflict
		if e.IsInvalid() != other.IsInvalid() {
			if e.IsInvalid() { // we are invalid, we lose
				return 1
			}
			return -1 // they are invalid, we win
		}
		if d := cmp.Compare(e.Modified, other.Modified); d != 0 {
			return -d // positive d means we were newer, so we win (negative return)
		}
		if vc == protocol.ConcurrentGreater {
			return -1 // we have a better device ID, we win
		}
		return 1 // they win
	default:
		return 0
	}
}

func (e fileRow) IsInvalid() bool {
	return e.LocalFlags.IsInvalid()
}

func (s *folderDB) periodicCheckpointLocked(fs []protocol.FileInfo) {
	// Induce periodic checkpoints. We add points for each file and block,
	// and checkpoint when we've written more than a threshold of points.
	// This ensures we do not go too long without a checkpoint, while also
	// not doing it incessantly for every update.
	s.updatePoints += updatePointsPerFile * len(fs)
	for _, f := range fs {
		s.updatePoints += len(f.Blocks) * updatePointsPerBlock
	}
	if s.updatePoints > updatePointsThreshold {
		conn, err := s.sql.Conn(context.Background())
		if err != nil {
			slog.Debug("Connection error", slog.String("db", s.baseName), slogutil.Error(err))
			return
		}
		defer conn.Close()
		if _, err := conn.ExecContext(context.Background(), `PRAGMA journal_size_limit = 8388608`); err != nil {
			slog.Debug("PRAGMA journal_size_limit error", slog.String("db", s.baseName), slogutil.Error(err))
		}

		// Checkpoint in PASSIVE mode: it copies what it can without waiting on
		// readers and returns immediately. This runs synchronously in whatever
		// goroutine happened to update the database - the folder serve loop
		// during a scan sweep - where RESTART/TRUNCATE must wait for readers,
		// and the sweep's own iteration snapshot is such a reader: the
		// checkpoint could not complete, returned busy, and the escalating
		// retry logic then attempted ever more TRUNCATEs against the same
		// pinned snapshot. Measured 2026-10-19 on a 197k-entry deletion
		// sweep: ~100 marks/s at 0% CPU, the serve loop parked in the
		// checkpoint's sqlite3_step. PASSIVE never stalls the writer; the WAL
		// size stays bounded by journal_size_limit, and checkpoints complete
		// fully once readers drain, when the machine is quiet.
		cmd := `PRAGMA wal_checkpoint(PASSIVE)`
		row := conn.QueryRowContext(context.Background(), cmd)

		var res, modified, moved int
		if row.Err() != nil {
			slog.Debug("Command error", slog.String("db", s.baseName), slog.String("cmd", cmd), slogutil.Error(err))
		} else if err := row.Scan(&res, &modified, &moved); err != nil {
			slog.Debug("Command scan error", slog.String("db", s.baseName), slog.String("cmd", cmd), slogutil.Error(err))
		} else {
			slog.Debug("Checkpoint result", "db", s.baseName, "checkpointscount", s.checkpointsCount, "updatepoints", s.updatePoints, "res", res, "modified", modified, "moved", moved)
		}

		// PASSIVE never blocks, so a busy result is not expected; moved <
		// modified simply means readers pinned part of the WAL, which is fine
		// - the next checkpoint continues where this one stopped. If a reader
		// never lets go, though, the WAL never resets and grows without
		// bound: past walBackstopBytes the backstop goroutine takes over.
		// It never blocks this writer.
		if res == 0 && moved == modified {
			s.checkpointsCount = 0
		} else {
			s.checkpointsCount++
			s.maybeStartWALBackstop()
		}
		s.updatePoints = 0
	}
}

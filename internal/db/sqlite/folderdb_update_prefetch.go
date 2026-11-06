// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at http://mozilla.org/MPL/2.0/.

package sqlite

import (
	"context"
	"log/slog"

	"github.com/jmoiron/sqlx"

	"github.com/syncthing/syncthing/internal/db"
	"github.com/syncthing/syncthing/lib/osutil"
	"github.com/syncthing/syncthing/lib/protocol"
)

// prefetchUpdate runs, before Update takes the write lock, read-only
// lookups that bring the b-tree pages Update's rows will read or change
// into the page cache. Under memory pressure those pages are on disk; a
// lookup here pays the disk read while other writers run, and the locked
// rows then find the pages in memory. It is a cache warm only: errors are
// ignored, and it changes nothing.
//
// Each lookup locates a key that one of the rows' statements reads,
// inserts or deletes. TestUpdateReadsNoPagesUnderLockAfterEviction pins
// the ones whose loss costs most there (name rows, device row, fileinfo,
// blocklist, block siblings); the version, blocklist-index and
// blocks-by-blocklist lookups each saved fewer than 15 pages in that test.
func (s *folderDB) prefetchUpdate(device protocol.DeviceID, fs []protocol.FileInfo, options db.UpdateOptions) {
	ctx := context.Background()
	conn, err := s.sql.Connx(ctx)
	if err != nil {
		return
	}
	defer conn.Close()

	const (
		qNameRows = iota
		qDeviceRow
		qVersion
		qFileInfo
		qBlocklistFiles
		qBlocklist
		qBlocklistBlocks
		qBlocksBefore
		qBlocksAfter
		qPageSize
	)
	queries := []string{
		// The name's rows on every device with their versions: the global
		// recalculation reads them all, and the replace deletes one.
		qNameRows:  `SELECT f.sequence, f.blocklist_hash, v.version FROM files f INNER JOIN file_versions v ON v.idx = f.version_idx INNER JOIN file_names n ON n.idx = f.name_idx WHERE n.name = ?`,
		qDeviceRow: `SELECT 1 FROM files WHERE device_idx = (SELECT idx FROM devices WHERE device_id = ?) AND name_idx = (SELECT idx FROM file_names WHERE name = ?)`,
		qVersion:   `SELECT 1 FROM file_versions WHERE version = ?`,
		// The fileinfo the replace deletes (ON DELETE CASCADE).
		qFileInfo: `SELECT 1 FROM fileinfos WHERE sequence = ?`,
		// The files_blocklist_hash_only entries the replace deletes and
		// inserts.
		qBlocklistFiles:  `SELECT 1 FROM files WHERE blocklist_hash = ? LIMIT 1`,
		qBlocklist:       `SELECT 1 FROM blocklists WHERE blocklist_hash = ?`,
		qBlocklistBlocks: `SELECT 1 FROM blocks WHERE blocklist_hash = ? LIMIT 1`,
		qBlocksBefore:    `SELECT count(*) FROM (SELECT 1 FROM blocks WHERE hash < ? ORDER BY hash DESC LIMIT ?)`,
		qBlocksAfter:     `SELECT count(*) FROM (SELECT 1 FROM blocks WHERE hash > ? ORDER BY hash LIMIT ?)`,
		qPageSize:        `PRAGMA page_size`,
	}
	stmts := make([]*sqlx.Stmt, len(queries))
	for i, q := range queries {
		st, err := conn.PreparexContext(ctx, q)
		if err != nil {
			slog.Debug("Update prefetch skipped", "query", i, "error", err)
			return
		}
		defer st.Close()
		stmts[i] = st
	}
	touch := func(i int, args ...any) {
		rows, err := stmts[i].Queryx(args...)
		if err != nil {
			return
		}
		for rows.Next() {
		}
		rows.Close()
	}
	var pageSize int
	_ = stmts[qPageSize].Get(&pageSize)

	type nameRow struct {
		Sequence      int64   `db:"sequence"`
		BlocklistHash []byte  `db:"blocklist_hash"`
		Version       *string `db:"version"`
	}
	devStr := device.String()
	blockIndex := device == protocol.LocalDeviceID && !options.SkipBlockIndex
	for _, f := range fs {
		name := osutil.NormalizedFilename(f.Name)

		var olds []nameRow
		if rows, err := stmts[qNameRows].Queryx(name); err == nil {
			for rows.Next() {
				var r nameRow
				if rows.StructScan(&r) == nil {
					olds = append(olds, r)
				}
			}
			rows.Close()
		}
		touch(qDeviceRow, devStr, name)
		touch(qVersion, f.Version.String())
		for _, r := range olds {
			touch(qFileInfo, r.Sequence)
			if len(r.BlocklistHash) > 0 {
				touch(qBlocklistFiles, r.BlocklistHash)
			}
		}

		if len(f.Blocks) == 0 {
			continue
		}
		hash := protocol.BlocksHash(f.Blocks)
		touch(qBlocklistFiles, hash)
		touch(qBlocklist, hash)
		if !blockIndex || pageSize <= 0 {
			continue
		}
		touch(qBlocklistBlocks, hash)
		// An insert into a full leaf rebalances it with its left and
		// right siblings and reads them. A blocks row holds at least its
		// two hashes, so a leaf holds fewer than
		// pageSize/(len(hash)+len(blocklist hash)) rows, and that many rows
		// either side of the key reach the key's leaf and both siblings.
		for _, b := range f.Blocks {
			span := pageSize / (len(b.Hash) + len(hash))
			touch(qBlocksBefore, b.Hash, span)
			touch(qBlocksAfter, b.Hash, span)
		}
	}
}

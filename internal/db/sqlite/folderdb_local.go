// Copyright (C) 2025 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package sqlite

import (
	"database/sql"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"iter"
	"math"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/jmoiron/sqlx"
	"github.com/syncthing/syncthing/internal/db"
	"github.com/syncthing/syncthing/internal/itererr"
	"github.com/syncthing/syncthing/lib/osutil"
	"github.com/syncthing/syncthing/lib/protocol"
)

func (s *folderDB) GetDeviceFile(device protocol.DeviceID, file string) (protocol.FileInfo, bool, error) {
	file = osutil.NormalizedFilename(file)

	var ind indirectFI
	err := s.stmt(`
		SELECT fi.fiprotobuf, bl.blprotobuf FROM fileinfos fi
		INNER JOIN files f on fi.sequence = f.sequence
		LEFT JOIN blocklists bl ON bl.blocklist_hash = f.blocklist_hash
		INNER JOIN devices d ON f.device_idx = d.idx
		INNER JOIN file_names n ON f.name_idx = n.idx
		WHERE d.device_id = ? AND n.name = ?
	`).Get(&ind, device.String(), file)
	if errors.Is(err, sql.ErrNoRows) {
		return protocol.FileInfo{}, false, nil
	}
	if err != nil {
		return protocol.FileInfo{}, false, wrap(err)
	}
	fi, err := ind.FileInfo()
	if err != nil {
		return protocol.FileInfo{}, false, wrap(err, "indirect")
	}
	return fi, true, nil
}

func (s *folderDB) AllLocalFiles(device protocol.DeviceID) (iter.Seq[protocol.FileInfo], func() error) {
	it, errFn := iterStructs[indirectFI](s.stmt(`
		SELECT fi.fiprotobuf, bl.blprotobuf FROM fileinfos fi
		INNER JOIN files f on fi.sequence = f.sequence
		LEFT JOIN blocklists bl ON bl.blocklist_hash = f.blocklist_hash
		INNER JOIN devices d ON d.idx = f.device_idx
		WHERE d.device_id = ?
	`).Queryx(device.String()))
	return itererr.Map(it, errFn, indirectFI.FileInfo)
}

func (s *folderDB) AllLocalFilesBySequence(device protocol.DeviceID, startSeq int64, limit int) (iter.Seq[protocol.FileInfo], func() error) {
	if limit <= 0 {
		limit = -1
	}
	it, errFn := iterStructs[indirectFI](s.stmt(`
		SELECT fi.fiprotobuf, bl.blprotobuf FROM fileinfos fi
		INNER JOIN files f on fi.sequence = f.sequence
		LEFT JOIN blocklists bl ON bl.blocklist_hash = f.blocklist_hash
		INNER JOIN devices d ON d.idx = f.device_idx
		WHERE d.device_id = ? AND f.sequence >= ?
		ORDER BY f.sequence LIMIT ?
	`).Queryx(device.String(), startSeq, limit))
	return itererr.Map(it, errFn, indirectFI.FileInfo)
}

// LocalNamesSinceSequence returns the distinct names of the device's file
// entries whose sequence is above seq: every name the index has written
// for the device since that point. Name-only, so it reads the files rows
// and file_names, never the fileinfo blobs.
func (s *folderDB) LocalNamesSinceSequence(device protocol.DeviceID, seq int64) ([]string, error) {
	var names []string
	err := s.stmt(`
		SELECT DISTINCT n.name FROM files f
		INNER JOIN file_names n ON n.idx = f.name_idx
		WHERE f.device_idx = (SELECT idx FROM devices WHERE device_id = ?) AND f.sequence > ?
	`).Select(&names, device.String(), seq)
	return names, wrap(err)
}

func (s *folderDB) AllLocalFilesWithPrefix(device protocol.DeviceID, prefix string) (iter.Seq[protocol.FileInfo], func() error) {
	if prefix == "" {
		return s.AllLocalFiles(device)
	}

	prefix = osutil.NormalizedFilename(prefix)
	end := prefixEnd(prefix)

	// Drive the query from the name range and look each name up in
	// files_device_name, never the other way round. Upstream's form joins
	// devices and lets the planner pick files_device_name(device_idx=?) as
	// the outer loop: it then walks EVERY file of the device in name_idx
	// (insertion) order and fetches each name only to discard it. On
	// yarlung (2.9M local files, HDD) that cost ~2.5 s per call even for a
	// one-file prefix, and the post-pull rescan sweep makes such calls
	// back to back: the read never ends, PASSIVE checkpoints stop at it,
	// and the WAL grew to 824 MiB (2026-11-07). CROSS JOIN pins the order;
	// the device index is a scalar subquery so the join is a point lookup.
	it, errFn := iterStructs[indirectFI](s.sql.Queryx(localPrefixQuery, device.String(), prefix, end))
	return itererr.Map(it, errFn, indirectFI.FileInfo)
}

// localPrefixQuery: see AllLocalFilesWithPrefix. Args: device ID, prefix,
// prefixEnd(prefix).
const localPrefixQuery = `
		SELECT fi.fiprotobuf, bl.blprotobuf FROM file_names n
		CROSS JOIN files f ON f.name_idx = n.idx AND f.device_idx = (SELECT idx FROM devices WHERE device_id = ?)
		INNER JOIN fileinfos fi ON fi.sequence = f.sequence
		LEFT JOIN blocklists bl ON bl.blocklist_hash = f.blocklist_hash
		WHERE n.name >= ? AND n.name < ?
		ORDER BY n.name
	`

// cursorFI is indirectFI with the key AllLocalFilesFrom resumes from.
type cursorFI struct {
	NameIdx    int64  `db:"name_idx"`
	Name       string `db:"name"`
	FiProtobuf []byte
	BlProtobuf []byte
}

// AllLocalFilesFrom is AllLocalFilesWithPrefix that can stop and resume:
// each file comes with the cursor just past it, and a later call from that
// cursor continues with the next file. Full scans keep AllLocalFiles'
// name_idx order (files_device_name; name order cost 4.4x on the Mac,
// 3.88 s against 0.88 s for 300,000 entries), prefixes keep
// localPrefixQuery's name order; each resumes by an index seek.
func (s *folderDB) AllLocalFilesFrom(device protocol.DeviceID, prefix string, from db.LocalFilesCursor) (iter.Seq2[protocol.FileInfo, db.LocalFilesCursor], func() error) {
	var rows *sqlx.Rows
	var err error
	full := prefix == ""
	if full {
		after := int64(math.MinInt64)
		if from.After {
			after = from.NameIdx
		}
		rows, err = s.stmt(localFromQuery).Queryx(device.String(), after)
	} else {
		prefix = osutil.NormalizedFilename(prefix)
		if from.After {
			rows, err = s.sql.Queryx(localPrefixAfterQuery, device.String(), from.Name, prefixEnd(prefix))
		} else {
			rows, err = s.sql.Queryx(localPrefixFromQuery, device.String(), prefix, prefixEnd(prefix))
		}
	}
	it, errFn := iterStructs[cursorFI](rows, err)
	return itererr.Map2(it, errFn, func(c cursorFI) (protocol.FileInfo, db.LocalFilesCursor, error) {
		fi, err := indirectFI{FiProtobuf: c.FiProtobuf, BlProtobuf: c.BlProtobuf}.FileInfo()
		if full {
			return fi, db.LocalFilesCursor{After: true, NameIdx: c.NameIdx}, err
		}
		return fi, db.LocalFilesCursor{After: true, Name: c.Name}, err
	})
}

// localFromQuery: AllLocalFilesFrom over the whole folder. Args: device
// ID, the name_idx to continue after.
const localFromQuery = `
		SELECT f.name_idx, fi.fiprotobuf, bl.blprotobuf FROM files f
		INNER JOIN fileinfos fi ON fi.sequence = f.sequence
		LEFT JOIN blocklists bl ON bl.blocklist_hash = f.blocklist_hash
		WHERE f.device_idx = (SELECT idx FROM devices WHERE device_id = ?) AND f.name_idx > ?
		ORDER BY f.name_idx
	`

// localPrefixFromQuery and localPrefixAfterQuery: localPrefixQuery with
// the name returned. Args: device ID, the prefix (From) or the name to
// continue after (After), prefixEnd(prefix).
const (
	localPrefixFromQuery = `
		SELECT n.name, fi.fiprotobuf, bl.blprotobuf FROM file_names n
		CROSS JOIN files f ON f.name_idx = n.idx AND f.device_idx = (SELECT idx FROM devices WHERE device_id = ?)
		INNER JOIN fileinfos fi ON fi.sequence = f.sequence
		LEFT JOIN blocklists bl ON bl.blocklist_hash = f.blocklist_hash
		WHERE n.name >= ? AND n.name < ?
		ORDER BY n.name
	`
	localPrefixAfterQuery = `
		SELECT n.name, fi.fiprotobuf, bl.blprotobuf FROM file_names n
		CROSS JOIN files f ON f.name_idx = n.idx AND f.device_idx = (SELECT idx FROM devices WHERE device_id = ?)
		INNER JOIN fileinfos fi ON fi.sequence = f.sequence
		LEFT JOIN blocklists bl ON bl.blocklist_hash = f.blocklist_hash
		WHERE n.name > ? AND n.name < ?
		ORDER BY n.name
	`
)

func (s *folderDB) AllLocalFilesWithBlocksHash(h []byte) (iter.Seq[db.FileMetadata], func() error) {
	return iterStructs[db.FileMetadata](s.stmt(`
		SELECT f.sequence, n.name, f.type, f.modified as modnanos, f.size, f.deleted, f.local_flags as localflags FROM files f
		INNER JOIN file_names n ON f.name_idx = n.idx
		WHERE f.device_idx = {{.LocalDeviceIdx}} AND f.blocklist_hash = ?
	`).Queryx(h))
}

func (s *folderDB) AllLocalBlocksWithHash(hash []byte) (iter.Seq[db.BlockMapEntry], func() error) {
	// We involve the files table in this select because deletion of blocks
	// & blocklists is deferred (garbage collected) while the files list is
	// not. This filters out blocks that are in fact deleted.
	return iterStructs[db.BlockMapEntry](s.stmt(`
		SELECT f.blocklist_hash as blocklisthash, b.idx as blockindex, b.offset, b.size, n.name as filename FROM files f
		INNER JOIN file_names n ON f.name_idx = n.idx
		LEFT JOIN blocks b ON f.blocklist_hash = b.blocklist_hash
		WHERE f.device_idx = {{.LocalDeviceIdx}} AND b.hash = ?
	`).Queryx(hash))
}

func (s *folderDB) ListDevicesForFolder() ([]protocol.DeviceID, error) {
	var res []string
	err := s.stmt(`
		SELECT DISTINCT d.device_id FROM counts s
		INNER JOIN devices d ON d.idx = s.device_idx
		WHERE s.count > 0 AND s.device_idx != {{.LocalDeviceIdx}}
		ORDER BY d.device_id
	`).Select(&res)
	if err != nil {
		return nil, wrap(err)
	}

	devs := make([]protocol.DeviceID, len(res))
	for i, s := range res {
		devs[i], err = protocol.DeviceIDFromString(s)
		if err != nil {
			return nil, wrap(err)
		}
	}
	return devs, nil
}

func (s *folderDB) DebugCounts(out io.Writer) error {
	type deviceCountsRow struct {
		countsRow

		DeviceID string
	}

	delMap := map[bool]string{
		true:  "del",
		false: "---",
	}

	var res []deviceCountsRow
	if err := s.stmt(`
		SELECT d.device_id as deviceid, s.type, s.count, s.size, s.local_flags, s.deleted FROM counts s
		INNER JOIN devices d ON d.idx = s.device_idx
	`).Select(&res); err != nil {
		return wrap(err)
	}

	tw := tabwriter.NewWriter(out, 2, 2, 2, ' ', 0)
	fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\n", "DEVICE", "TYPE", "FLAGS", "DELETED", "COUNT", "SIZE")
	for _, row := range res {
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%d\t%d\n", shortDevice(row.DeviceID), shortType(row.Type), row.LocalFlags.HumanString(), delMap[row.Deleted], row.Count, row.Size)
	}
	return tw.Flush()
}

func (s *folderDB) DebugFilePattern(out io.Writer, name string) error {
	type hashFileMetadata struct {
		db.FileMetadata

		Version       dbVector
		BlocklistHash []byte
		DeviceID      string
	}
	name = "%" + name + "%"
	res := itererr.Zip(iterStructs[hashFileMetadata](s.stmt(`
		SELECT f.sequence, n.name, f.type, f.modified as modnanos, f.size, f.deleted, f.local_flags as localflags, v.version, f.blocklist_hash as blocklisthash, d.device_id as deviceid FROM files f
		INNER JOIN devices d ON d.idx = f.device_idx
		INNER JOIN file_names n ON n.idx = f.name_idx
		INNER JOIN file_versions v ON v.idx = f.version_idx
		WHERE n.name LIKE ?
		ORDER BY n.name, f.device_idx
	`).Queryx(name)))

	delMap := map[bool]string{
		true:  "del",
		false: "---",
	}

	tw := tabwriter.NewWriter(out, 2, 2, 2, ' ', 0)
	fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n", "DEVICE", "TYPE", "NAME", "SEQUENCE", "DELETED", "MODIFIED", "SIZE", "FLAGS", "VERSION", "BLOCKLIST")
	for row, err := range res {
		if err != nil {
			return err
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%d\t%s\t%s\t%d\t%s\t%s\t%s\n", shortDevice(row.DeviceID), shortType(row.Type), row.Name, row.Sequence, delMap[row.Deleted], row.ModTime().UTC().Format(time.RFC3339Nano), row.Size, row.LocalFlags.HumanString(), row.Version.HumanString(), shortHash(row.BlocklistHash))
	}
	return tw.Flush()
}

func shortDevice(s string) string {
	if dev, err := protocol.DeviceIDFromString(s); err == nil && dev == protocol.LocalDeviceID {
		return "-local-"
	}
	short, _, _ := strings.Cut(s, "-")
	return short
}

func shortType(t protocol.FileInfoType) string {
	return strings.TrimPrefix(t.String(), "FILE_INFO_TYPE_")
}

func shortHash(bs []byte) string {
	if len(bs) == 0 {
		return "-nil-"
	}
	return base64.RawStdEncoding.EncodeToString(bs)[:8]
}

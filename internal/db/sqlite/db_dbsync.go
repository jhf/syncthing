// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package sqlite

import (
	"context"
	"database/sql"
	"errors"
)

// A PASSIVE checkpoint syncs the database file only when it reaches the
// WAL end (walCheckpoint: mxSafeFrame equal to the header's mxFrame before
// sqlite3OsSync on the database). A lock-free pass that a write or a
// reader's snapshot leaves short writes its pages and returns without that
// sync, and the next checkpoint that reaches the end pays the writeback of
// all of them. On yarlung that was the lock step: 10.2 s, 13.8 s, 5.7 s,
// 26.5 s and 37.5 s under updateLock (2026-12-08 20:16 to 2026-12-09
// 18:26), each after a lock-free pass of 65 to 233 ms that had written
// 18k to 34k pages unsynced, while the lock step itself copied 17 to 1,868
// frames. The checkpointer therefore syncs the database file itself after
// a short pass, lock-free, the way SQLite would have.

var errNoDBFile = errors.New("database file not found")

// dbSyncMode reports how SQLite's checkpoints on conn sync the database
// file (sqlite3PagerSetFlags): not at all under synchronous=OFF, and with
// F_FULLFSYNC, where the platform has it, when fullfsync or
// checkpoint_fullfsync is on.
func dbSyncMode(ctx context.Context, conn *sql.Conn) (syncs, full bool, err error) {
	var synchronous, fullfsync, ckptFullfsync int
	for _, q := range []struct {
		pragma string
		v      *int
	}{{"synchronous", &synchronous}, {"fullfsync", &fullfsync}, {"checkpoint_fullfsync", &ckptFullfsync}} {
		if err := conn.QueryRowContext(ctx, "PRAGMA "+q.pragma).Scan(q.v); err != nil {
			return false, false, err
		}
	}
	return synchronous != 0, fullfsync != 0 || ckptFullfsync != 0, nil
}

// syncDBFile syncs the database file through its held handle (heldFiles:
// closing a descriptor of its own would drop SQLite's locks on the file).
func (s *baseDB) syncDBFile(full bool) error {
	f := heldFile(s.path)
	if f == nil {
		return errNoDBFile
	}
	return syncFile(f, full)
}

// checkpointDBSync is syncDBFile; tests replace it.
var checkpointDBSync = func(s *baseDB, full bool) error { return s.syncDBFile(full) }

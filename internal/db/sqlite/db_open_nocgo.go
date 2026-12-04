// Copyright (C) 2025 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

//go:build !cgo && !wazero

package sqlite

import (
	"fmt"

	"github.com/syncthing/syncthing/lib/build"
	_ "modernc.org/sqlite" // register sqlite database driver
)

const (
	dbDriver = "sqlite"
	// busy_timeout: see db_open_cgo.go. Live same-baseDB writers wait on
	// updateLock. This SQLite timeout remains for foreign/separate handles
	// and exclusive startup/migration, not ordinary writer scheduling.
	commonOptions = "_pragma=journal_mode(wal)&_pragma=foreign_keys(1)&_pragma=recursive_triggers(1)&_pragma=synchronous(1)&_txlock=immediate&_pragma=busy_timeout(30000)"
)

// pageCacheDSNOption returns a DSN option setting the page cache size, in
// KiB, for every connection the pool opens (modernc.org/sqlite _pragma
// options are executed on each new connection).
func pageCacheDSNOption(kib int) string {
	return fmt.Sprintf("&_pragma=cache_size(-%d)", kib)
}

// walAutocheckpointOffDSNOption turns the WAL autocheckpoint off for every
// connection the pool opens (modernc.org/sqlite _pragma options are executed
// on each new connection): no checkpoint inside a COMMIT, the checkpointer
// runs them without the write lock (db_checkpointer.go).
func walAutocheckpointOffDSNOption() string {
	return "&_pragma=wal_autocheckpoint(0)"
}

func init() {
	build.AddTag("modernc-sqlite")
}

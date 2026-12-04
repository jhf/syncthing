// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package sqlite

import (
	"errors"
	"os"
	"syscall"

	"golang.org/x/sys/unix"
)

// syncFile syncs f as SQLite's unix VFS does on Darwin (full_fsync):
// F_FULLFSYNC when full, falling back to fsync if that fails, and plain
// fsync otherwise. (Go's File.Sync always uses F_FULLFSYNC here.)
func syncFile(f *os.File, full bool) error {
	rc, err := f.SyscallConn()
	if err != nil {
		return err
	}
	var serr error
	if err := rc.Control(func(fd uintptr) {
		if full {
			if _, serr = unix.FcntlInt(fd, unix.F_FULLFSYNC, 0); serr == nil {
				return
			}
		}
		for {
			serr = unix.Fsync(int(fd))
			if !errors.Is(serr, syscall.EINTR) {
				return
			}
		}
	}); err != nil {
		return err
	}
	return serr
}

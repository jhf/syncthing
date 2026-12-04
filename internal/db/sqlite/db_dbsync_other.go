// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

//go:build !linux && !darwin

package sqlite

import "os"

// syncFile syncs f with the platform's file sync.
func syncFile(f *os.File, _ bool) error {
	return f.Sync()
}

// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package fs

import "path/filepath"

// NoSyncMarker is the name of the file that keeps the directory holding it,
// and everything below, on this device.
const NoSyncMarker = ".nosync"

// IsNoSyncMarker reports whether name is a NoSyncMarker. Markers are never
// synced themselves, but their events must reach the scanner.
func IsNoSyncMarker(name string) bool {
	return filepath.Base(name) == NoSyncMarker
}

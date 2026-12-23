// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"database/sql"
	"encoding/json"
	"errors"
	"log/slog"
	"path/filepath"

	"github.com/syncthing/syncthing/internal/slogutil"
	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/osutil"
)

// noSyncKVPrefix namespaces the per-folder list of directories kept local by
// a fs.NoSyncMarker. A boot that resumes from a journal walks nothing, so
// without the list a pull right after it would write into them.
const noSyncKVPrefix = "model/noSyncDirs/"

// initNoSync loads the remembered marked directories into the matcher and
// persists every change from then on. Called before the folder is started.
func (f *folder) initNoSync() {
	if f.ignores == nil {
		return
	}
	var dirs []string
	switch b, err := f.db.GetKV(noSyncKVPrefix + f.folderID); {
	case errors.Is(err, sql.ErrNoRows):
	case err != nil:
		f.sl.Warn("Failed to load directories marked with "+fs.NoSyncMarker, slogutil.Error(err))
	default:
		if err := json.Unmarshal(b, &dirs); err != nil {
			f.sl.Warn("Failed to load directories marked with "+fs.NoSyncMarker, slogutil.Error(err))
		}
	}
	for i := range dirs {
		dirs[i] = osutil.NativeFilename(dirs[i])
	}
	f.ignores.InitNoSync(dirs, func(dir string, marked bool) {
		if marked {
			f.sl.Info("Directory is kept on this device ("+fs.NoSyncMarker+" found)", slogutil.FilePath(dir))
		} else {
			f.sl.Info("Directory syncs again ("+fs.NoSyncMarker+" removed)", slogutil.FilePath(dir))
		}
		f.persistNoSync()
	})
}

func (f *folder) persistNoSync() {
	dirs := f.ignores.NoSyncDirs()
	for i := range dirs {
		dirs[i] = osutil.NormalizedFilename(dirs[i])
	}
	b, err := json.Marshal(dirs)
	if err == nil {
		err = f.db.PutKV(noSyncKVPrefix+f.folderID, b)
	}
	if err != nil {
		f.sl.Warn("Failed to remember directories marked with "+fs.NoSyncMarker, slogutil.Error(err), slog.Int("dirs", len(dirs)))
	}
}

// applyNoSyncMarkers brings the matcher up to date before a scan of subDirs
// and returns what to scan: the directory for each marker that changed, plus
// every directory whose marker has gone, whether or not its event arrived.
func (f *folder) applyNoSyncMarkers(subDirs []string) []string {
	full := subDirs == nil
	out := make([]string, 0, len(subDirs))
	for _, sub := range subDirs {
		if fs.IsNoSyncMarker(sub) {
			dir := filepath.Dir(sub)
			if dir == "." {
				f.sl.Warn("Ignoring " + fs.NoSyncMarker + " in the folder root; pause or remove the folder instead")
				continue
			}
			f.ignores.CheckNoSync(dir)
			sub = dir
		}
		out = append(out, sub)
	}
	for _, dir := range f.ignores.NoSyncDirs() {
		if !f.ignores.CheckNoSync(dir) {
			out = append(out, dir)
		}
	}
	if full {
		return nil
	}
	return out
}

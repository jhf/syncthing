// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"path/filepath"
	"testing"

	"github.com/syncthing/syncthing/internal/itererr"
	"github.com/syncthing/syncthing/lib/config"
	"github.com/syncthing/syncthing/lib/ignore"
	"github.com/syncthing/syncthing/lib/protocol"
)

// noSyncState is what the other devices are told about name: "synced",
// "local" (ignored here, so they keep what they have), "deleted" or "none".
func noSyncState(t *testing.T, f *sendReceiveFolder, name string) string {
	t.Helper()
	fi, ok, err := f.model.sdb.GetDeviceFile(f.folderID, protocol.LocalDeviceID, filepath.FromSlash(name))
	must(t, err)
	switch {
	case !ok:
		return "none"
	case fi.IsIgnored():
		return "local"
	case fi.IsDeleted():
		return "deleted"
	}
	return "synced"
}

func wantNoSync(t *testing.T, f *sendReceiveFolder, step string, want map[string]string) {
	t.Helper()
	for name, w := range want {
		if got := noSyncState(t, f, name); got != w {
			t.Errorf("%s: %s is %s, want %s", step, name, got, w)
		}
	}
}

func noSyncFolder(t *testing.T, files ...string) *sendReceiveFolder {
	t.Helper()
	_, f := setupSendReceiveFolder(t)
	for _, name := range files {
		writeNoSync(t, f, name)
	}
	return f
}

func writeNoSync(t *testing.T, f *sendReceiveFolder, name string) {
	t.Helper()
	name = filepath.FromSlash(name)
	if dir := filepath.Dir(name); dir != "." { // fakefs would create a child named "."
		must(t, f.mtimefs.MkdirAll(dir, 0o755))
	}
	fd, err := f.mtimefs.Create(name)
	must(t, err)
	_, err = fd.Write([]byte(name))
	must(t, err)
	must(t, fd.Close())
}

func scanNoSync(t *testing.T, f *sendReceiveFolder, subs ...string) {
	t.Helper()
	for i := range subs {
		subs[i] = filepath.FromSlash(subs[i])
	}
	must(t, f.scanSubdirs(t.Context(), subs))
}

// Creating the marker keeps the directory local from its event on, removing
// it syncs the directory again. Neighbours are never affected.
func TestNoSyncMarkerEvents(t *testing.T) {
	f := noSyncFolder(t, "a/x/.early", "a/x/one", "a/x/sub/two", "a/xy", "b")
	scanNoSync(t, f)
	wantNoSync(t, f, "before", map[string]string{"a/x/one": "synced", "a/x/sub/two": "synced"})

	writeNoSync(t, f, "a/x/.nosync")
	scanNoSync(t, f, "a/x/.nosync")
	wantNoSync(t, f, "marked", map[string]string{
		"a/x": "local", "a/x/.early": "local", "a/x/one": "local", "a/x/sub": "local", "a/x/sub/two": "local",
		"a/x/.nosync": "none", "a": "synced", "a/xy": "synced", "b": "synced",
	})

	writeNoSync(t, f, "a/x/new")
	scanNoSync(t, f, "a/x/new")
	scanNoSync(t, f)
	wantNoSync(t, f, "new file, full scan", map[string]string{"a/x/new": "none", "a/x/one": "local", "a/xy": "synced"})

	must(t, f.mtimefs.Remove(filepath.FromSlash("a/x/.nosync")))
	scanNoSync(t, f, "a/x/.nosync")
	wantNoSync(t, f, "unmarked", map[string]string{
		"a/x": "synced", "a/x/.early": "synced", "a/x/one": "synced", "a/x/sub/two": "synced", "a/x/new": "synced", "a/x/.nosync": "none",
	})
}

// A scan finds the marker without an event: on a first scan, when the event
// was merged into one for the parent, and after a move, for which macOS
// reports only the directory itself.
func TestNoSyncMarkerFoundByScan(t *testing.T) {
	f := noSyncFolder(t, "a/x/.early", "a/x/.nosync", "a/x/one", "a/y/two")
	scanNoSync(t, f)
	wantNoSync(t, f, "first scan", map[string]string{"a/x": "none", "a/x/.early": "none", "a/x/one": "none", "a/y/two": "synced"})

	must(t, f.mtimefs.Rename(filepath.FromSlash("a/x"), "moved"))
	scanNoSync(t, f, "a/x", "moved")
	wantNoSync(t, f, "moved", map[string]string{"moved": "none", "moved/one": "none", "a/y/two": "synced"})
}

// Deleting a marked directory must not delete the copies elsewhere, nor
// fetch them back. A new directory of that name without a marker syncs.
func TestNoSyncMarkedDirectoryDeleted(t *testing.T) {
	f := noSyncFolder(t, "a/x/one")
	scanNoSync(t, f)
	writeNoSync(t, f, "a/x/.nosync")
	scanNoSync(t, f, "a/x/.nosync")

	must(t, f.mtimefs.RemoveAll(filepath.FromSlash("a/x")))
	scanNoSync(t, f, "a/x")
	scanNoSync(t, f)
	wantNoSync(t, f, "deleted", map[string]string{"a/x": "local", "a/x/one": "local"})
	if !f.ignores.Match(filepath.FromSlash("a/x/one")).IsIgnored() {
		t.Error("a pull would fetch the deleted directory back")
	}

	writeNoSync(t, f, "a/x/fresh")
	scanNoSync(t, f, "a/x")
	wantNoSync(t, f, "recreated", map[string]string{"a/x": "synced", "a/x/fresh": "synced"})
}

// A boot that resumes from a journal walks nothing: the marks must be known
// before the first pull or request. A marker removed while Syncthing was
// not running is noticed by the first scan of anything.
func TestNoSyncMarkerSurvivesRestart(t *testing.T) {
	f := noSyncFolder(t, "a/x/one", "b")
	scanNoSync(t, f)
	writeNoSync(t, f, "a/x/.nosync")
	scanNoSync(t, f, "a/x/.nosync")

	restart := func() {
		f.ignores = ignore.New(f.FolderConfiguration.Filesystem())
		f.initNoSync()
	}
	restart()
	if !f.ignores.Match(filepath.FromSlash("a/x/one")).IsIgnored() {
		t.Fatal("the mark was forgotten by a restart")
	}

	must(t, f.mtimefs.Remove(filepath.FromSlash("a/x/.nosync")))
	restart()
	scanNoSync(t, f, "b")
	wantNoSync(t, f, "unmarked while stopped", map[string]string{"a/x/one": "synced"})
}

// A marker in the folder root would stop the whole folder: it is refused,
// and must not turn into a scan of everything either.
func TestNoSyncMarkerInRootIsRefused(t *testing.T) {
	f := noSyncFolder(t, "b", ".nosync")
	scanNoSync(t, f, ".nosync")
	wantNoSync(t, f, "marker event", map[string]string{"b": "none"})
	scanNoSync(t, f)
	wantNoSync(t, f, "full scan", map[string]string{"b": "synced", ".nosync": "none"})
}

// While a directory is marked, a file another device adds to it is accepted
// as ignored. Removing the marker must make it needed, not announce it as
// deleted here.
func TestNoSyncUnmarkFetchesRemoteFiles(t *testing.T) {
	f := noSyncFolder(t, "a/x/.nosync")
	scanNoSync(t, f)

	name := filepath.FromSlash("a/x/remote")
	remote := protocol.FileInfo{
		Name: name, Type: protocol.FileInfoTypeFile, Size: 1,
		Version: protocol.Vector{}.Update(device1.Short()), Sequence: 1,
		Blocks: []protocol.BlockInfo{{Size: 1, Hash: []byte("h")}},
	}
	must(t, f.model.sdb.Update(f.folderID, device1, []protocol.FileInfo{remote}))
	local := remote
	local.SetIgnored()
	must(t, f.model.sdb.Update(f.folderID, protocol.LocalDeviceID, []protocol.FileInfo{local}))

	needed := func() bool {
		for file, err := range itererr.Zip(f.model.sdb.AllNeededGlobalFiles(f.folderID, protocol.LocalDeviceID, config.PullOrderAlphabetic, 0, 0)) {
			must(t, err)
			if file.Name == name && !file.IsDeleted() {
				return true
			}
		}
		return false
	}
	scanNoSync(t, f)
	if needed() {
		t.Error("needed while the directory is marked")
	}
	must(t, f.mtimefs.Remove(filepath.FromSlash("a/x/.nosync")))
	scanNoSync(t, f, "a/x/.nosync")
	if !needed() {
		t.Errorf("not needed after removing the marker; local state is %s", noSyncState(t, f, "a/x/remote"))
	}
	if len(f.pullScheduled) == 0 {
		t.Error("no pull scheduled")
	}
}

// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package main

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/syncthing/syncthing/lib/locations"
)

func TestCleanConfigDirectoryRemovesUnusedLogs(t *testing.T) {
	dir := t.TempDir()
	for _, base := range []locations.BaseDirEnum{locations.ConfigBaseDir, locations.DataBaseDir} {
		old := locations.GetBaseDir(base)
		if err := locations.SetBaseDir(base, dir); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = locations.SetBaseDir(base, old) })
	}

	const day = 24 * time.Hour
	files := []struct {
		name string
		age  time.Duration
		keep bool
	}{
		{"syncthing.log", 0, true},
		{"syncthing.0.log", 29 * day, true},
		{"former-name.log", 31 * day, false},
		{"former-name.0.log", 31 * day, false},
		{"archive.log.zst", 31 * day, false},
		{"panic-20260101-000000.log", 8 * day, false},
		{"config.xml", 400 * day, true},
		{"logtraps.json", 400 * day, true},
		{"serve-stderr.txt", 400 * day, true},
	}
	for _, f := range files {
		path := filepath.Join(dir, f.name)
		if err := os.WriteFile(path, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
		when := time.Now().Add(-f.age)
		if err := os.Chtimes(path, when, when); err != nil {
			t.Fatal(err)
		}
	}

	cleanConfigDirectory()

	for _, f := range files {
		_, err := os.Lstat(filepath.Join(dir, f.name))
		if kept := err == nil; kept != f.keep {
			t.Errorf("%s, %v old: kept=%v, want %v", f.name, f.age, kept, f.keep)
		}
	}
}

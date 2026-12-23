// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package ignore

import (
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/syncthing/syncthing/lib/fs"
)

// noSyncDirs is the set of directories known to hold a fs.NoSyncMarker.
// Reads happen for every matched path, so the set is immutable and swapped.
type noSyncDirs struct {
	set      atomic.Pointer[map[string]struct{}]
	mut      sync.Mutex // serialises writers
	onChange func(dir string, marked bool)
}

// NoSync reports whether file is a marked directory or below one.
func (m *Matcher) NoSync(file string) bool {
	set := m.noSync.set.Load()
	if set == nil || len(*set) == 0 {
		return false
	}
	for {
		if _, ok := (*set)[file]; ok {
			return true
		}
		i := strings.LastIndexByte(file, fs.PathSeparator)
		if i < 0 {
			return false
		}
		file = file[:i]
	}
}

// CheckNoSync looks for the marker in dir, updates the set and reports
// whether dir is kept local. A marked directory that has gone keeps its
// mark: the other devices may still hold a copy, and dropping the mark would
// fetch it back. It ends when the directory exists again without a marker.
// The folder root cannot be marked.
func (m *Matcher) CheckNoSync(dir string) bool {
	if m.fs == nil || dir == "." || dir == "" {
		return false
	}
	_, err := m.fs.Lstat(filepath.Join(dir, fs.NoSyncMarker))
	switch {
	case err == nil:
		m.setNoSync(dir, true)
	case fs.IsNotExist(err) && m.isNoSyncDir(dir):
		if _, err := m.fs.Lstat(dir); err == nil {
			m.setNoSync(dir, false)
		}
	}
	return m.NoSync(dir)
}

func (m *Matcher) isNoSyncDir(dir string) bool {
	set := m.noSync.set.Load()
	if set == nil {
		return false
	}
	_, ok := (*set)[dir]
	return ok
}

func (m *Matcher) setNoSync(dir string, marked bool) {
	m.noSync.mut.Lock()
	defer m.noSync.mut.Unlock()
	if m.isNoSyncDir(dir) == marked {
		return
	}
	next := make(map[string]struct{})
	if cur := m.noSync.set.Load(); cur != nil {
		maps.Copy(next, *cur)
	}
	if marked {
		next[dir] = struct{}{}
	} else {
		delete(next, dir)
	}
	m.noSync.set.Store(&next)
	if m.noSync.onChange != nil {
		m.noSync.onChange(dir, marked)
	}
}

// NoSyncDirs returns the known marked directories, sorted.
func (m *Matcher) NoSyncDirs() []string {
	set := m.noSync.set.Load()
	if set == nil {
		return nil
	}
	return slices.Sorted(maps.Keys(*set))
}

// InitNoSync sets the marked directories remembered from the previous run,
// and the function called with every later change. Must be called before the
// matcher is shared.
func (m *Matcher) InitNoSync(dirs []string, onChange func(dir string, marked bool)) {
	set := make(map[string]struct{}, len(dirs))
	for _, d := range dirs {
		set[d] = struct{}{}
	}
	m.noSync.set.Store(&set)
	m.noSync.onChange = onChange
}

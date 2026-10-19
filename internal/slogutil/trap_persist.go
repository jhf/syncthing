// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package slogutil

import (
	"encoding/json"
	"errors"
	"io/fs"
	"log/slog"
	"os"
	"sync"
	"time"
)

// Armed traps survive restarts. A trap is armed for an event nobody can
// predict, and every restart (a deploy, the scheduled maintenance restart,
// the monitor re-exec after a crash) used to disarm it silently: on
// 2026-11-29 the Mac's 04:17 maintenance restart cleared its trap and
// nothing said so. The registry is written to one small JSON file on every
// arm and disarm, and RestoreLogTraps re-arms it at startup. Only the
// specs persist; fire counts and active windows start fresh, so a trap
// that was mid-window comes back armed, not elevated.

type persistedTrap struct {
	Contains string   `json:"contains,omitempty"`
	Regex    string   `json:"regex,omitempty"`
	Packages []string `json:"packages"`
	Level    string   `json:"level"`
	Duration string   `json:"duration"`
	Cooldown string   `json:"cooldown"`
	Dump     bool     `json:"dump,omitempty"`
}

type persistedTraps struct {
	Traps []persistedTrap `json:"traps"`
}

var trapStore struct {
	// mu serialises the registry snapshot and the file write, so the file
	// always holds the registry as of the latest arm or disarm.
	mu       sync.Mutex
	path     string                  // empty: persistence off (tests, tools)
	dumpPath func(tag string) string // dump target for specs with Dump set
}

// RestoreLogTraps re-arms the traps saved in path and keeps path current
// from then on. dumpPath maps a dump tag ("pre"/"post") to a file and is
// used for every trap armed with Dump. A missing file means no traps; an
// unreadable file or record is logged and skipped, never fatal.
func RestoreLogTraps(path string, dumpPath func(tag string) string) {
	trapStore.mu.Lock()
	trapStore.dumpPath = dumpPath
	trapStore.mu.Unlock()

	restored := 0
	bs, err := os.ReadFile(path)
	switch {
	case errors.Is(err, fs.ErrNotExist):
	case err != nil:
		slog.Warn("Log traps not restored", FilePath(path), Error(err))
	default:
		var file persistedTraps
		if err := json.Unmarshal(bs, &file); err != nil {
			slog.Warn("Log traps not restored", FilePath(path), Error(err))
			break
		}
		for _, p := range file.Traps {
			spec, err := p.spec()
			if err == nil {
				err = AddLogTrap(spec)
			}
			if err != nil {
				slog.Warn("Log trap not restored", slog.String("match", p.Contains+p.Regex), Error(err))
				continue
			}
			restored++
		}
	}

	// Saving starts only now, so the restore itself does not rewrite the
	// file one trap at a time.
	trapStore.mu.Lock()
	trapStore.path = path
	trapStore.mu.Unlock()
	if restored > 0 {
		slog.Info("Log traps restored", slog.Int("count", restored), FilePath(path))
	}
}

// saveTraps writes the registry to the store, atomically. A failed write
// is logged; the armed traps themselves are unaffected.
func saveTraps() {
	path, err := writeTraps()
	if err != nil {
		// Logged outside trapStore.mu: logging re-enters the trap machinery,
		// and a firing trap reads the store's dump target.
		slog.Warn("Log traps not saved; they will not survive a restart", FilePath(path), Error(err))
	}
}

func writeTraps() (string, error) {
	trapStore.mu.Lock()
	defer trapStore.mu.Unlock()
	if trapStore.path == "" {
		return "", nil
	}
	trapRegistry.Lock()
	file := persistedTraps{Traps: make([]persistedTrap, 0, len(trapRegistry.traps))}
	for _, t := range trapRegistry.traps {
		file.Traps = append(file.Traps, persistedFrom(t.spec)) // spec is immutable once armed
	}
	trapRegistry.Unlock()

	bs, err := json.MarshalIndent(file, "", "  ")
	if err == nil {
		tmp := trapStore.path + ".tmp"
		if err = os.WriteFile(tmp, append(bs, '\n'), 0o600); err == nil {
			err = os.Rename(tmp, trapStore.path)
		}
	}
	return trapStore.path, err
}

// dumpPathFor resolves where a trap dumps the ring for tag: its own
// DumpPath if it has one, else the store's dump target if it dumps.
func dumpPathFor(spec TrapSpec, tag string) string {
	if spec.DumpPath != nil {
		return spec.DumpPath(tag)
	}
	if !spec.Dump {
		return ""
	}
	trapStore.mu.Lock()
	dumpPath := trapStore.dumpPath
	trapStore.mu.Unlock()
	if dumpPath == nil {
		return ""
	}
	return dumpPath(tag)
}

func persistedFrom(spec TrapSpec) persistedTrap {
	return persistedTrap{
		Contains: spec.Contains,
		Regex:    spec.Regex,
		Packages: spec.Packages,
		Level:    spec.Level.String(),
		Duration: spec.Duration.String(),
		Cooldown: spec.Cooldown.String(),
		Dump:     spec.Dump || spec.DumpPath != nil,
	}
}

func (p persistedTrap) spec() (TrapSpec, error) {
	spec := TrapSpec{Contains: p.Contains, Regex: p.Regex, Packages: p.Packages, Dump: p.Dump}
	if err := spec.Level.UnmarshalText([]byte(p.Level)); err != nil {
		return spec, err
	}
	var err error
	if spec.Duration, err = time.ParseDuration(p.Duration); err != nil {
		return spec, err
	}
	if spec.Cooldown, err = time.ParseDuration(p.Cooldown); err != nil {
		return spec, err
	}
	return spec, nil
}

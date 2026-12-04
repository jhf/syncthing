// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package sqlite

import (
	"encoding/binary"
	"log/slog"
	"os"
	"sync"
	"time"
)

// Close observability. The app gives the database 10 s to close and then
// exits anyway ("Database failed to stop within 10s"); on yarlung that
// happened on 4 of the last 10 stops, once with no shutdown work at all
// (2026-11-24 18:30), so the time goes into the close itself. Which step
// is not visible from outside: the close runs an mtime flush, waits for a
// background need build, closes cached statements under updateLock, and
// the last connection's sqlite3_close checkpoints the whole WAL backlog
// into the database. Each step logs its duration at INFO, together with
// the WAL backlog at the start (frames written but not yet copied into the
// database, from the -shm header), and a step that is still running after
// closeProgressInterval logs that too: a close abandoned by the 10 s exit
// still names the step it was in.
var closeProgressInterval = 2 * time.Second

// walBacklog reads the WAL index header from the -shm file: mxFrame (last
// valid frame) and nBackfill (frames already checkpointed). backlog is
// their difference: the frames a checkpoint still has to copy. Read-only
// and lock-free; the values may be one transaction stale, which is fine
// for a log line. ok is false when there is no WAL index (not in WAL mode,
// or already removed by a completed close).
func walBacklog(path string) (backlog, mxFrame uint32, ok bool) {
	backfill, mx, _, ok := walHeader(path)
	if !ok {
		return 0, 0, false
	}
	if backfill > mx {
		return 0, mx, true
	}
	return mx - backfill, mx, true
}

// heldFiles holds one open read-only handle per database file this
// process reads or syncs beside SQLite (the -shm header, the database
// file the checkpointer syncs), from first use until the database has
// closed its connections (releaseHeldFiles). A handle is never closed
// earlier: closing any descriptor of a file drops every POSIX lock this
// process holds on it, SQLite's included, and another process that opens
// the database then finds the -shm unlocked, takes itself for the first
// opener and truncates it under this process's mapping. Opening and
// closing the -shm at each read crashed the Mac with SIGBUS on 2026-12-08
// (20:27:59 and 20:47:49 UTC), seconds after another process opened the
// database.
var heldFiles = struct {
	sync.Mutex
	m map[string]*os.File
}{m: make(map[string]*os.File)}

// heldFileLocked returns the held handle for name, opening it if needed,
// or nil when there is no such file. A handle to a file that has since
// been replaced (the database was dropped or recreated) is reopened;
// closing it drops no lock on the current file, which is another inode.
func heldFileLocked(name string) *os.File {
	cur, err := os.Stat(name)
	if err != nil {
		return nil
	}
	if f := heldFiles.m[name]; f != nil {
		if held, err := f.Stat(); err == nil && os.SameFile(held, cur) {
			return f
		}
		f.Close()
		delete(heldFiles.m, name)
	}
	f, err := os.Open(name)
	if err != nil {
		return nil
	}
	heldFiles.m[name] = f
	return f
}

// heldFile is heldFileLocked under the registry lock.
func heldFile(name string) *os.File {
	heldFiles.Lock()
	defer heldFiles.Unlock()
	return heldFileLocked(name)
}

// releaseHeldFiles closes the held handles of the database at path, once
// its own connections are closed and so hold no lock a close could drop.
func releaseHeldFiles(path string) {
	heldFiles.Lock()
	defer heldFiles.Unlock()
	for _, name := range []string{path, path + "-shm"} {
		if f := heldFiles.m[name]; f != nil {
			f.Close()
			delete(heldFiles.m, name)
		}
	}
}

// walHeader reads nBackfill, mxFrame and the first WAL salt from the -shm
// header, read-only and lock-free. SQLite increments salt[0] each time it
// rewinds the WAL to its start (walRestartHdr), so a changed salt means the
// WAL was rewound in between, even if mxFrame has since grown again.
func walHeader(path string) (nBackfill, mxFrame, salt uint32, ok bool) {
	f := heldFile(path + "-shm")
	if f == nil {
		return 0, 0, 0, false
	}
	// WalIndexHdr (48 bytes) at offset 0: mxFrame at 16, aSalt[0] at 32;
	// WalCkptInfo at 96 with nBackfill first. Integers are in host byte
	// order; every platform we build for is little-endian.
	var b [100]byte
	if _, err := f.ReadAt(b[:], 0); err != nil {
		return 0, 0, 0, false
	}
	return binary.LittleEndian.Uint32(b[96:]), binary.LittleEndian.Uint32(b[16:]), binary.LittleEndian.Uint32(b[32:]), true
}

// closeStep runs fn as one named step of closing db, logging its duration
// and, while it runs past closeProgressInterval, that it is still running.
func closeStep(db, step string, fn func()) {
	start := time.Now()
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		t := time.NewTicker(closeProgressInterval)
		defer t.Stop()
		for {
			select {
			case <-done:
				return
			case <-t.C:
				slog.Info("Database close step still running", slog.String("db", db), slog.String("step", step), slog.Duration("elapsed", time.Since(start).Round(time.Millisecond)))
			}
		}
	}()
	fn()
	close(done)
	wg.Wait()
	slog.Info("Database close step done", slog.String("db", db), slog.String("step", step), slog.Duration("took", time.Since(start).Round(time.Millisecond)))
}

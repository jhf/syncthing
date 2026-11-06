// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at http://mozilla.org/MPL/2.0/.

package sqlite

import (
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/syncthing/syncthing/internal/db"
	"github.com/syncthing/syncthing/lib/protocol"
)

// evictDir drops every file under dir from the OS page cache, as memory
// pressure does: the next read of any page goes to storage.
func evictDir(t *testing.T, dir string) {
	t.Helper()
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || !d.Type().IsRegular() {
			return err
		}
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		defer f.Close()
		if err := f.Sync(); err != nil {
			return err
		}
		return unix.Fadvise(int(f.Fd()), 0, 0, unix.FADV_DONTNEED)
	})
	if err != nil {
		t.Fatal(err)
	}
}

// updateUnderEviction builds a folder database with build, closes it,
// drops it from the page cache, reopens it, drops it again, and runs
// update with a writer queued behind it. It returns the hold's detail and
// its readPages: the pages the rows phase read from storage under the
// write lock.
func updateUnderEviction(t *testing.T, build func(*folderDB), update func(*folderDB) error) (string, int) {
	t.Helper()
	dir := t.TempDir()
	sdb, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	fdb, err := sdb.getFolderDB("test", true)
	if err != nil {
		t.Fatal(err)
	}
	build(fdb)
	if err := sdb.Close(); err != nil {
		t.Fatal(err)
	}
	evictDir(t, dir)

	var buf lockLogBuffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	defer slog.SetDefault(old)

	sdb, err = Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer sdb.Close()
	fdb, err = sdb.getFolderDB("test", true)
	if err != nil {
		t.Fatal(err)
	}
	// Opening reads the schema and the first pages of some tables; evict
	// again so only the Update's own reads remain.
	evictDir(t, dir)

	// A writer queued behind the Update makes the hold contended, so the
	// hold line with its detail is logged.
	p := attachWriterProbe(t, fdb.baseDB)
	var once sync.Once
	done := make(chan error, 1)
	p.beforeCommit = func() {
		once.Do(func() {
			go func() {
				done <- fdb.Update(protocol.LocalDeviceID, []protocol.FileInfo{genFile("behind", 1, 2)}, db.UpdateOptions{})
			}()
			time.Sleep(3 * gcLiveHoldTarget)
		})
	}
	if err := update(fdb); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("waiting Update never completed")
	}

	for _, line := range strings.Split(buf.String(), "\n") {
		if !strings.Contains(line, "Database write lock held while writers waited") {
			continue
		}
		m := regexp.MustCompile(`readPages=(\d+)`).FindStringSubmatch(line)
		if m == nil {
			continue
		}
		read, _ := strconv.Atoi(m[1])
		return regexp.MustCompile(`detail="[^"]*"`).FindString(line), read
	}
	t.Fatalf("no hold line with readPages for the Update:\n%s", buf.String())
	return "", 0
}

// yarlung 2026-12-14 22:39:29: one local file's Update held the folder's
// write lock 1m7.2s, rows(1)=48.571s, of which blocks=48.342772s with
// readPages=2365: each new block key landed on a blocks leaf that memory
// pressure had evicted, and every one of those reads ran under the lock.
// The reads that find where each row goes belong before the lock.
func TestUpdateReadsNoPagesUnderLockAfterEviction(t *testing.T) {
	t.Run("new blocks", func(t *testing.T) {
		const files, blocksPerFile, newBlocks = 200, 1000, 4000
		detail, read := updateUnderEviction(t, func(fdb *folderDB) {
			for i := 0; i < files; i += 10 {
				var batch []protocol.FileInfo
				for j := i; j < i+10; j++ {
					batch = append(batch, genFile(fmt.Sprintf("old/f%d", j), blocksPerFile, j+1))
				}
				if err := fdb.Update(protocol.LocalDeviceID, batch, db.UpdateOptions{}); err != nil {
					t.Fatal(err)
				}
			}
		}, func(fdb *folderDB) error {
			return fdb.Update(protocol.LocalDeviceID, []protocol.FileInfo{genFile("new", newBlocks, files+1)}, db.UpdateOptions{})
		})
		t.Log(detail)
		// Each new block key lands on its own leaf of a 200,000-row
		// blocks table. Allow one read per hundred keys.
		if read > newBlocks/100 {
			t.Errorf("Update of a file with %d new blocks read %d pages from storage under the write lock, want at most %d", newBlocks, read, newBlocks/100)
		}
	})

	// yarlung 2026-12-14 22:12:37: rows(26)=1m46.954s in file, blocklist
	// and global, readPages=387: replacing existing files reads their
	// names, rows on every device, index entries and blocklists.
	t.Run("replaced files", func(t *testing.T) {
		const files, replaced = 20000, 500
		remote := protocol.DeviceID{1, 2, 3}
		detail, read := updateUnderEviction(t, func(fdb *folderDB) {
			for i := 0; i < files; i += 1000 {
				var local, rem []protocol.FileInfo
				for j := i; j < i+1000; j++ {
					local = append(local, genFile(fmt.Sprintf("d%d/f%d", j%97, j), 2, j+1))
					rem = append(rem, genFile(fmt.Sprintf("d%d/f%d", j%97, j), 2, j+1))
				}
				if err := fdb.Update(protocol.LocalDeviceID, local, db.UpdateOptions{}); err != nil {
					t.Fatal(err)
				}
				if err := fdb.Update(remote, rem, db.UpdateOptions{}); err != nil {
					t.Fatal(err)
				}
			}
		}, func(fdb *folderDB) error {
			var batch []protocol.FileInfo
			for k := 0; k < replaced; k++ {
				j := k * (files / replaced)
				f := genFile(fmt.Sprintf("d%d/f%d", j%97, j), 2, j+1)
				f.Blocks = genBlocks(f.Name, 1, 2)
				f.Version = f.Version.Update(2)
				batch = append(batch, f)
			}
			return fdb.Update(protocol.LocalDeviceID, batch, db.UpdateOptions{})
		})
		t.Log(detail)
		if read > replaced/10 {
			t.Errorf("Update replacing %d files read %d pages from storage under the write lock, want at most %d", replaced, read, replaced/10)
		}
	})
}

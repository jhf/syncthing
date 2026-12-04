// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package sqlite

import (
	"bytes"
	"database/sql"
	"encoding/binary"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/syncthing/syncthing/internal/db"
	"github.com/syncthing/syncthing/lib/protocol"
)

const shmWriterDirEnv = "STSQLITE_SHM_WRITER_DIR"

// Another process may open the database while Syncthing writes to it (the
// sqlite3 shell, a backup tool). SQLite coordinates the processes with
// POSIX locks on the -shm file; closing any descriptor of a file drops
// every POSIX lock the process holds on it, SQLite's included. The -shm
// header read (walHeader) opened and closed the file on every
// checkpointer poke, so a second process could find the -shm unlocked,
// take it as the first opener, reinitialise it, and the writer died with
// SIGBUS in its mapping: the Mac on 2026-12-08 at 20:27:59 and 20:47:49
// UTC, "SIGBUS: bus error ... signal arrived during cgo execution" in a
// COMMIT and in a statement reset. Here a writer process commits while
// this process opens and queries the same database again and again; the
// writer must survive.
func TestExternalOpenerDoesNotCrashWriter(t *testing.T) {
	if dir := os.Getenv(shmWriterDirEnv); dir != "" {
		shmWriterProcess(t, dir)
		return
	}
	dir := t.TempDir()
	cmd := exec.Command(os.Args[0], "-test.run=^TestExternalOpenerDoesNotCrashWriter$", "-test.v", "-test.count=1")
	cmd.Env = append(os.Environ(), shmWriterDirEnv+"="+dir)
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()
	stop := func() { _ = os.WriteFile(filepath.Join(dir, "stop"), nil, 0o644) }
	defer stop()

	var path string
	for deadline := time.Now().Add(30 * time.Second); path == ""; {
		if _, err := os.Stat(filepath.Join(dir, "ready")); err == nil {
			m, _ := filepath.Glob(filepath.Join(dir, "folder.*.db"))
			if len(m) == 1 {
				path = m[0]
				break
			}
		}
		select {
		case err := <-exited:
			t.Fatalf("writer process exited before it was ready: %v\n%s", err, out.String())
		case <-time.After(10 * time.Millisecond):
		}
		if time.Now().After(deadline) {
			t.Fatalf("writer process not ready after 30 s\n%s", out.String())
		}
	}

	opens := 0
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end); opens++ {
		select {
		case err := <-exited:
			t.Fatalf("writer process died after %d opens of its database by another process: %v: %s", opens, err, crashLine(out.Bytes()))
		default:
		}
		other, err := sql.Open(dbDriver, path)
		if err != nil {
			t.Fatal(err)
		}
		var n int
		if err := other.QueryRow(`SELECT count(*) FROM files`).Scan(&n); err != nil {
			t.Logf("open %d: %v", opens, err)
		}
		other.Close()
	}
	stop()
	select {
	case err := <-exited:
		if err != nil {
			t.Fatalf("writer process died after %d opens of its database by another process: %v: %s", opens, err, crashLine(out.Bytes()))
		}
	case <-time.After(30 * time.Second):
		_ = cmd.Process.Kill()
		t.Fatalf("writer process did not stop\n%s", out.String())
	}
	t.Logf("writer survived %d opens by another process: %s", opens, bytes.TrimSpace(lastLine(out.Bytes(), "writes=")))
}

// shmWriterProcess commits to a folder database until dir/stop appears;
// every commit releases the write lock and so pokes the checkpointer,
// which reads the -shm header.
func shmWriterProcess(t *testing.T, dir string) {
	sdb, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer sdb.Close()
	seq, writes := 0, 0
	write := func() {
		files := make([]protocol.FileInfo, 0, 20)
		for range 20 {
			seq++
			files = append(files, genFile(fmt.Sprintf("d/%d", seq), 1, seq))
		}
		if err := sdb.Update("test", protocol.LocalDeviceID, files); err != nil {
			t.Fatal(err)
		}
		writes++
	}
	write()
	if err := os.WriteFile(filepath.Join(dir, "ready"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(60 * time.Second); time.Now().Before(deadline); {
		if _, err := os.Stat(filepath.Join(dir, "stop")); err == nil {
			break
		}
		write()
	}
	t.Logf("writes=%d", writes)
}

// The held -shm and database file handles go when the database closes (no
// descriptor leak per database), and a -shm replaced on disk is read
// afresh, not through a handle to the old file.
func TestSHMHandleReleasedAndRefreshed(t *testing.T) {
	sdb, fdb := openTestFolderDB(t)
	if err := fdb.Update(protocol.LocalDeviceID, []protocol.FileInfo{genFile("a", 1, 1)}, db.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, _, _, ok := walHeader(fdb.path); !ok {
		t.Fatal("no -shm header on an open database")
	}
	if heldFile(fdb.path) == nil {
		t.Fatal("no handle to the open database file")
	}
	if err := sdb.Close(); err != nil {
		t.Fatal(err)
	}
	heldFiles.Lock()
	for _, name := range []string{fdb.path, fdb.path + "-shm"} {
		if _, held := heldFiles.m[name]; held {
			t.Errorf("handle of %s still held after the database closed", filepath.Base(name))
		}
	}
	heldFiles.Unlock()

	path := filepath.Join(t.TempDir(), "x.db")
	t.Cleanup(func() { releaseHeldFiles(path) })
	put := func(mx uint32) {
		t.Helper()
		b := make([]byte, 100)
		binary.LittleEndian.PutUint32(b[16:], mx)
		if err := os.WriteFile(path+".tmp", b, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(path+".tmp", path+"-shm"); err != nil {
			t.Fatal(err)
		}
	}
	put(7)
	if _, mx, _, _ := walHeader(path); mx != 7 {
		t.Fatalf("mxFrame %d, want 7", mx)
	}
	put(9)
	if _, mx, _, _ := walHeader(path); mx != 9 {
		t.Errorf("mxFrame %d after the -shm was replaced, want 9: read through the old file's handle", mx)
	}
}

// crashLine returns the runtime's first crash line (signal, fatal error or
// panic) from a child's output, or its last 2000 bytes.
func crashLine(b []byte) string {
	for _, l := range bytes.Split(b, []byte("\n")) {
		for _, p := range []string{"SIGBUS", "SIGSEGV", "fatal error", "panic:", "--- FAIL"} {
			if bytes.HasPrefix(bytes.TrimSpace(l), []byte(p)) {
				if p == "--- FAIL" {
					// The writer's own failure message (go test prints it
					// before the FAIL line).
					if m := lastLine(b, "_test.go:"); m != nil {
						return string(bytes.TrimSpace(m))
					}
				}
				return string(bytes.TrimSpace(l))
			}
		}
	}
	if len(b) > 2000 {
		b = b[len(b)-2000:]
	}
	return string(b)
}

func lastLine(b []byte, substr string) []byte {
	var last []byte
	for _, l := range bytes.Split(b, []byte("\n")) {
		if bytes.Contains(l, []byte(substr)) {
			last = l
		}
	}
	return last
}

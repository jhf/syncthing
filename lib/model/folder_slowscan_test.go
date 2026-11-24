// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"bytes"
	"context"
	"log/slog"
	"path/filepath"
	"regexp"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/protocol"
)

type slowScanLogBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *slowScanLogBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *slowScanLogBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// slowPuller stands in for a pull that installs files on slow disks.
type slowPuller struct {
	d     time.Duration
	calls int
}

func (p *slowPuller) pull(context.Context) (bool, error) {
	p.calls++
	time.Sleep(p.d)
	return true, nil
}

// "Slow scan finished" must say how much of a scan's wall time went to
// queued work serviced at chunk boundaries. yarlung 2026-11-27 22:14:28
// logged duration=17m18.966752351s changes=0 for 11 unchanged
// .git/objects directories while 577 files were synced in the same window;
// the line could not tell walking from pulling.
func TestSlowScanReportsServicedTime(t *testing.T) {
	// Not parallel: mutates package-level budgets.
	oldBudget, oldThreshold := scanChunkBudget, slowScanLogThreshold
	t.Cleanup(func() { scanChunkBudget, slowScanLogThreshold = oldBudget, oldThreshold })
	scanChunkBudget = 0 // a boundary after every item
	slowScanLogThreshold = 0

	m, f := setupSendReceiveFolder(t)
	ffs := f.Filesystem()
	ctx := t.Context()
	must(t, ffs.MkdirAll("a", 0o755))
	for _, n := range []string{"a/1", "a/2", "a/3"} {
		writeFile(t, ffs, n, []byte(n))
	}
	// Something must be needed or folder.pull returns before the puller.
	must(t, m.sdb.Update(f.ID, device1, []protocol.FileInfo{{
		Name:     "needed",
		Size:     5,
		Version:  protocol.Vector{}.Update(device1.Short()),
		Sequence: 1,
		Blocks:   []protocol.BlockInfo{{Hash: []byte("01234567890123456789012345678901"), Size: 5}},
	}}))
	slow := &slowPuller{d: 200 * time.Millisecond}
	old := f.puller
	f.puller = slow
	t.Cleanup(func() { f.puller = old })

	var buf slowScanLogBuffer
	f.sl = slog.New(slog.NewTextHandler(&buf, nil))
	f.SchedulePull()
	must(t, f.scanSubdirs(ctx, []string{"a"}))

	if slow.calls == 0 {
		t.Fatal("fixture broken: the queued pull was not serviced during the scan")
	}
	line := regexp.MustCompile(`msg="Slow scan finished".*`).FindString(buf.String())
	if line == "" {
		t.Fatalf("no slow-scan line:\n%s", buf.String())
	}
	m2 := regexp.MustCompile(`serviced=(\S+) servicedPulls=(\d+)`).FindStringSubmatch(line)
	if m2 == nil {
		t.Fatalf("slow-scan line does not report serviced time: %s", line)
	}
	serviced, err := time.ParseDuration(m2[1])
	if err != nil {
		t.Fatal(err)
	}
	if serviced < slow.d || m2[2] == "0" {
		t.Fatalf("serviced=%s servicedPulls=%s, want >= %s and >= 1: %s", serviced, m2[2], slow.d, line)
	}
	// The rest of the duration must be split too: database writes and the
	// deleted-and-ignored pass. The Mac's 22 slow scans of 1m15s to 2m42s on
	// 2026-12-03 reported serviced=1.5ms..117.6ms, leaving minutes unexplained.
	m3 := regexp.MustCompile(`dbWrites=(\S+) dbFlushes=(\d+) deletePass=(\S+)`).FindStringSubmatch(line)
	if m3 == nil {
		t.Fatalf("slow-scan line does not split database writes and the index pass: %s", line)
	}
	if m3[2] == "0" {
		t.Fatalf("dbFlushes=0 for a scan that found 3 new files: %s", line)
	}
	for _, s := range []string{m3[1], m3[3]} {
		if d, err := time.ParseDuration(s); err != nil || d <= 0 {
			t.Fatalf("duration %q not positive: %s", s, line)
		}
	}
	t.Log(line)
}

// slowLstatFS delays Lstat of one path, like a cold inode read on a busy
// disk.
type slowLstatFS struct {
	fs.Filesystem
	name string
	d    time.Duration
}

func (s *slowLstatFS) Lstat(name string) (fs.FileInfo, error) {
	if name == s.name {
		time.Sleep(s.d)
	}
	return s.Filesystem.Lstat(name)
}

// The deleted-and-ignored pass must say where its time went: entries,
// index reads, the per-entry existence checks and the slowest one with its
// path. yarlung 2026-12-04 21:56:30 logged deletePass=10m40.6s for one
// subdir (ssb); the same checks over all 461,171 entries of that tree took
// 34.9 s cold on an idle disk on 2026-12-05, and the line could not say
// which part grew.
func TestSlowScanSplitsDeletePass(t *testing.T) {
	// Not parallel: mutates package-level thresholds.
	oldThreshold := slowScanLogThreshold
	t.Cleanup(func() { slowScanLogThreshold = oldThreshold })
	slowScanLogThreshold = 0

	_, f := setupSendReceiveFolder(t)
	ffs := f.Filesystem()
	ctx := t.Context()
	must(t, ffs.MkdirAll("a", 0o755))
	for _, n := range []string{"a/1", "a/2", "a/3"} {
		writeFile(t, ffs, n, []byte(n))
	}
	must(t, f.scanSubdirs(ctx, []string{"a"})) // index them

	const delay = 300 * time.Millisecond
	old := f.fs // the deletion checks use the plain filesystem
	f.fs = &slowLstatFS{Filesystem: old, name: filepath.Join("a", "2"), d: delay}
	t.Cleanup(func() { f.fs = old })
	var buf slowScanLogBuffer
	f.sl = slog.New(slog.NewTextHandler(&buf, nil))
	must(t, f.scanSubdirs(ctx, []string{"a"}))

	line := regexp.MustCompile(`msg="Slow scan finished".*`).FindString(buf.String())
	if line == "" {
		t.Fatalf("no slow-scan line:\n%s", buf.String())
	}
	m := regexp.MustCompile(`sweepEntries=(\d+) sweepDBRead=(\S+) sweepFSChecks=(\d+) sweepFSCheck=(\S+) sweepWorst=(\S+) sweepWorstPath=(\S+) sweepServiced=(\S+)`).FindStringSubmatch(line)
	if m == nil {
		t.Fatalf("slow-scan line does not split the deleted-and-ignored pass: %s", line)
	}
	if n, _ := strconv.Atoi(m[1]); n < 4 {
		t.Errorf("sweepEntries=%s, want >= 4 (a and its 3 files): %s", m[1], line)
	}
	if n, _ := strconv.Atoi(m[3]); n < 4 {
		t.Errorf("sweepFSChecks=%s, want >= 4: %s", m[3], line)
	}
	for i, min := range map[int]time.Duration{4: delay, 5: delay} {
		if d, err := time.ParseDuration(m[i]); err != nil || d < min {
			t.Errorf("field %d = %q, want >= %v: %s", i, m[i], min, line)
		}
	}
	if m[6] != filepath.Join("a", "2") {
		t.Errorf("sweepWorstPath=%s, want a/2: %s", m[6], line)
	}
	if d, err := time.ParseDuration(m[2]); err != nil || d <= 0 || d >= delay {
		t.Errorf("sweepDBRead=%q, want > 0 and without the %v filesystem check: %s", m[2], delay, line)
	}
	t.Log(line)
}

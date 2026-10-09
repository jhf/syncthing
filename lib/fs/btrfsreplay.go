// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at http://mozilla.org/MPL/2.0/.

package fs

import (
	"bufio"
	"bytes"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

// parseCancelledSendExit reads the helper's "cancelled-send-exit=<seconds>"
// line from rmsnap output: how long a killed btrfs send took to exit. -1
// when absent (no send was running). Pure; shared so it is testable off
// Linux.
func parseCancelledSendExit(out string) time.Duration {
	for line := range strings.Lines(out) {
		v, ok := strings.CutPrefix(strings.TrimSpace(line), "cancelled-send-exit=")
		if !ok {
			continue
		}
		s, err := strconv.ParseFloat(v, 64)
		if err != nil || s < 0 {
			return -1
		}
		return time.Duration(s * float64(time.Second))
	}
	return -1
}

// pairingSnapBasename matches the snapshot basenames the pairing ritual
// creates (btrfsSnapName in lib/model: "<trigger>-<folderID>-<unixnano>",
// folderID cleaned to [a-z0-9.-]). Anything in the helper's snapshot dir
// matching this and not named "baseline" is residue of an interrupted
// pairing: a completed pairing renames its snapshot to the baseline, a
// failed one removes it. Crash, SIGKILL, or a helper hiccup defeats the
// deferred removal; the residue pins every block it shared with the live
// tree until someone deletes it.
var pairingSnapBasename = regexp.MustCompile(`^(?:boot|shutdown|post-replay|runtime)-[a-z0-9.-]+-[0-9]+$`)

// stalePairingSnapNames extracts the pairing-snapshot residue from a
// helper "subvols" listing: basenames matching pairingSnapBasename whose
// parent is the helper's ".snapshots/syncthing" staging dir. A same-named
// subvolume anywhere else in the tree is user data, never a candidate.
// Pure; shared so the filter is testable off Linux.
func stalePairingSnapNames(subvolsOutput string) []string {
	var out []string
	for line := range strings.Lines(subvolsOutput) {
		line = strings.TrimSpace(line)
		i := strings.LastIndexByte(line, '/')
		if i < 0 {
			continue
		}
		if !strings.HasSuffix(line[:i], "/.snapshots/syncthing") {
			continue
		}
		if base := line[i+1:]; pairingSnapBasename.MatchString(base) {
			out = append(out, base)
		}
	}
	return out
}

// parseBtrfsDump parses `btrfs receive --dump` output into the set of
// folder-relative paths touched by the diff. A dump line is a command
// followed by space-separated fields where spaces inside paths are
// backslash-escaped:
//
//	mkfile          ./now/o26769075-3765333-0
//	rename          ./now/o26769075-3765333-0       dest=./now/jhf/a file.txt
//	unlink          ./now/jhf/gone.txt
//
// Tree paths always start with "./"; symlink payloads and hardlink sources do
// not. Every "./" token (positional or key=value) is collected, the snapshot
// component stripped, and paths outside the folder prefix dropped.
// Over-collection is safe (scanning an unchanged path is a no-op), so unknown
// commands default to collecting.
//
// One class is dropped: a path whose only command is utimes and under which
// the dump lists another path. That is a directory whose times changed
// because entries in it changed, and those entries are listed themselves.
// The index does not compare directory times (protocol.FileInfo
// isEquivalent), but the replay scans each listed directory recursively, so
// keeping it rescans its whole subtree: on yarlung, 2026-12-10, an hour of
// changes listed 5,083 paths, 623 of them such directories, whose subtrees
// held 155,919 entries; without them the scan roots held 4,895.
//
// Also dropped is a path whose only command is utimes with a ctime before
// unchangedBefore (zero: none are). Everything that changes a file or
// directory sets its ctime, except reading it: under relatime the first read
// in 24 hours writes the access time. Syncthing's own watch setup reads every
// directory at boot, while the diff's snapshot is taken: on yarlung,
// 2026-12-23 18:06, a restart 1 s after pairing listed 115,936 paths.
func parseBtrfsDump(dump []byte, prefix string, unchangedBefore time.Time) ([]string, error) {
	seen := make(map[string]struct{})
	var paths []string
	onlyUtimes := make(map[string]bool)
	onlyRead := make(map[string]bool)
	add := func(p, cmd string, read bool) {
		// Strip "./<snapshot>/" and the folder prefix.
		rest, ok := strings.CutPrefix(p, "./")
		if !ok {
			return
		}
		_, rest, ok = strings.Cut(rest, "/")
		if !ok {
			return
		}
		if prefix != "." {
			rest, ok = strings.CutPrefix(rest, prefix+"/")
			if !ok {
				return
			}
		}
		if rest == "" {
			return
		}
		if _, dup := seen[rest]; !dup {
			seen[rest] = struct{}{}
			paths = append(paths, rest)
			onlyUtimes[rest] = cmd == "utimes"
			onlyRead[rest] = read
		} else {
			if cmd != "utimes" {
				onlyUtimes[rest] = false
			}
			if !read {
				onlyRead[rest] = false
			}
		}
	}

	sc := bufio.NewScanner(bytes.NewReader(dump))
	sc.Buffer(make([]byte, 64*1024), 4*1024*1024)
	for sc.Scan() {
		line := sc.Text()
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := splitDumpFields(line)
		if len(fields) < 2 {
			continue
		}
		switch fields[0] {
		case "snapshot", "subvol", "At":
			continue
		}
		read := fields[0] == "utimes" && ctimeBefore(fields, unchangedBefore)
		for _, f := range fields[1:] {
			add(f, fields[0], read)
			if k, v, ok := strings.Cut(f, "="); ok && k != "" {
				add(v, fields[0], read)
			}
		}
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}

	// Everything under p sorts contiguously from p+"/".
	sorted := slices.Clone(paths)
	slices.Sort(sorted)
	hasListedChild := func(p string) bool {
		i, _ := slices.BinarySearch(sorted, p+"/")
		return i < len(sorted) && strings.HasPrefix(sorted[i], p+"/")
	}
	kept := paths[:0]
	for _, p := range paths {
		if onlyRead[p] || onlyUtimes[p] && hasListedChild(p) {
			continue
		}
		kept = append(kept, p)
	}
	return kept, nil
}

// ctimeBefore reports whether a utimes line's ctime is before t. A line
// without a readable ctime is not.
func ctimeBefore(fields []string, t time.Time) bool {
	for _, f := range fields {
		if v, ok := strings.CutPrefix(f, "ctime="); ok {
			ctime, err := time.Parse("2006-01-02T15:04:05-0700", v)
			return err == nil && ctime.Before(t)
		}
	}
	return false
}

// splitDumpFields splits a dump line on unescaped spaces and removes the
// backslash escapes (the dump escapes at least space and dash).
func splitDumpFields(line string) []string {
	var fields []string
	var cur strings.Builder
	inToken := false
	for i := 0; i < len(line); i++ {
		c := line[i]
		switch {
		case c == '\\' && i+1 < len(line):
			cur.WriteByte(line[i+1])
			i++
			inToken = true
		case c == ' ' || c == '\t':
			if inToken {
				fields = append(fields, cur.String())
				cur.Reset()
				inToken = false
			}
		default:
			cur.WriteByte(c)
			inToken = true
		}
	}
	if inToken {
		fields = append(fields, cur.String())
	}
	return fields
}

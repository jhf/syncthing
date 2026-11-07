// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package sqlite

import (
	"slices"
	"strings"
	"testing"

	"github.com/syncthing/syncthing/internal/db"
	"github.com/syncthing/syncthing/internal/itererr"
	"github.com/syncthing/syncthing/lib/protocol"
)

// AllLocalFilesFrom lets the scan's deleted-and-ignored sweep close its
// read at every chunk boundary and resume after the last file it
// processed. Read one file per call, resuming each time, it must return
// what one uninterrupted read returns, in the same order, and see a file
// added past the cursor between two reads, not one added before it.
func TestAllLocalFilesFromResumes(t *testing.T) {
	t.Parallel()
	const folderID = "test"
	sdb, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer sdb.Close()

	seq := 0
	var files []protocol.FileInfo
	// Inserted out of name order, so name_idx order differs from name order.
	for _, n := range []string{"sub/z", "a/1", "sub/dir/y", "subway", "zz/9", "sub/dir/x", "b/2", "sub/a"} {
		seq++
		files = append(files, genFile(n, 1, seq))
	}
	if err := sdb.Update(folderID, protocol.LocalDeviceID, files); err != nil {
		t.Fatal(err)
	}

	for _, prefix := range []string{"", "sub"} {
		var whole []string
		for fi, err := range itererr.Zip(sdb.AllLocalFilesWithPrefix(folderID, protocol.LocalDeviceID, prefix)) {
			if err != nil {
				t.Fatal(err)
			}
			whole = append(whole, fi.Name)
		}
		got := oneAtATime(t, sdb, folderID, prefix, nil)
		if !slices.Equal(got, whole) {
			t.Errorf("prefix %q: resumed one file per read %v, one read %v", prefix, got, whole)
		}
	}

	// Between two reads of a prefix sweep: a name past the cursor appears
	// and must be read; a name before it must not be read again or late.
	got := oneAtATime(t, sdb, folderID, "sub", func(read int) {
		if read != 2 { // after sub/a, sub/dir/x
			return
		}
		seq++
		late := genFile("sub/dir/w", 1, seq) // before the cursor
		seq++
		next := genFile("sub/q", 1, seq) // past it
		if err := sdb.Update(folderID, protocol.LocalDeviceID, []protocol.FileInfo{late, next}); err != nil {
			t.Fatal(err)
		}
	})
	want := []string{"sub/a", "sub/dir/x", "sub/dir/y", "sub/q", "sub/z", "subway"}
	if !slices.Equal(got, want) {
		t.Errorf("prefix sweep with names added between reads: %v, want %v", got, want)
	}
}

// oneAtATime reads prefix with AllLocalFilesFrom, taking one file per call
// and resuming from its cursor; between calls it runs between(files read).
func oneAtATime(t *testing.T, sdb *DB, folderID, prefix string, between func(int)) []string {
	t.Helper()
	var names []string
	var from db.LocalFilesCursor
	for {
		it, errFn := sdb.AllLocalFilesFrom(folderID, protocol.LocalDeviceID, prefix, from)
		took := false
		for fi, next := range it {
			names = append(names, fi.Name)
			from = next
			took = true
			break
		}
		if err := errFn(); err != nil {
			t.Fatal(err)
		}
		if !took {
			return names
		}
		if len(names) > 100 {
			t.Fatalf("prefix %q: no end after 100 reads: %v", prefix, names)
		}
		if between != nil {
			between(len(names))
		}
	}
}

// Each resumed read must start with an index seek, not a scan or a sort:
// on yarlung (2.9M local files) a sweep resumes thousands of times.
func TestAllLocalFilesFromPlansSeek(t *testing.T) {
	t.Parallel()
	_, fdb := openTestFolderDB(t)
	for _, q := range []struct {
		name string
		sql  string
		args []any
		seek string
	}{
		{"full", localFromQuery, []any{protocol.LocalDeviceID.String(), int64(5)}, "files_device_name (device_idx=? AND name_idx>?)"},
		{"prefix", localPrefixFromQuery, []any{protocol.LocalDeviceID.String(), "sub", "suc"}, "file_names (name>? AND name<?)"},
		{"prefix after", localPrefixAfterQuery, []any{protocol.LocalDeviceID.String(), "sub/a", "suc"}, "file_names (name>? AND name<?)"},
	} {
		rows, err := fdb.sql.Queryx(`EXPLAIN QUERY PLAN `+q.sql, q.args...)
		if err != nil {
			t.Fatal(err)
		}
		var plan []string
		for rows.Next() {
			var id, parent, notused int
			var detail string
			if err := rows.Scan(&id, &parent, &notused, &detail); err != nil {
				t.Fatal(err)
			}
			plan = append(plan, detail)
		}
		rows.Close()
		all := strings.Join(plan, " | ")
		if !strings.Contains(all, strings.SplitN(q.seek, " ", 2)[1]) || strings.Contains(all, "SCAN ") || strings.Contains(all, "TEMP B-TREE") {
			t.Errorf("%s: plan %q, want a seek %s and no scan or sort", q.name, all, q.seek)
		}
	}
}

// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at http://mozilla.org/MPL/2.0/.

package fs

import (
	"slices"
	"testing"
	"time"
)

// TestParseBtrfsDump feeds the parser real `btrfs receive --dump` output
// captured on yarlung (btrfs-progs 6.17.1, 2026-10-09): a create with a
// backslash-escaped spaced name, a symlink via temp-name + rename, a
// hardlink (dest= without ./ is the unchanged source, not a tree path), an
// unlink, an rmdir, and chatter outside the folder prefix that must be
// dropped.
func TestParseBtrfsDump(t *testing.T) {
	dump := []byte(`# newsnap=/home/.snapshots/syncthing/now
At subvol /home/.snapshots/syncthing/now
snapshot        ./now                           uuid=a1c8de05-c882-4f4a-b5e4-085a96b1d342 transid=3765342 parent_uuid=9a714e68-ee00-3841-98b7-ec34e277b43f parent_transid=3765341
mkfile          ./now/o26769070-3765330-0
rename          ./now/o26769070-3765330-0    dest=./now/jhf/space\ name\ test\ -\ kopi.txt
update_extent   ./now/jhf/space\ name\ test\ -\ kopi.txt offset=0 len=2
chown           ./now/jhf/space\ name\ test\ -\ kopi.txt gid=0 uid=0
chmod           ./now/jhf/space\ name\ test\ -\ kopi.txt mode=644
utimes          ./now/jhf/space\ name\ test\ -\ kopi.txt atime=2026-10-09T15:15:07+0000 mtime=2026-10-09T15:15:07+0000 ctime=2026-10-09T15:15:07+0000
link            ./now/jhf/fmt-test/renamed-a.txt dest=jhf/fmt-test/file-a.txt
unlink          ./now/jhf/fmt-test/file-a.txt
symlink         ./now/o26769084-3765342-0       dest=file-a.txt
rename          ./now/o26769084-3765342-0       dest=./now/jhf/fmt-test/link\ to\ a.txt
rmdir           ./now/jhf/fmt-test/sub
utimes          ./now/otheruser/secret.txt atime=2026-10-09T15:15:07+0000 mtime=2026-10-09T15:15:07+0000 ctime=2026-10-09T15:15:07+0000
utimes          ./now/jhf atime=2026-10-09T15:15:07+0000 mtime=2026-10-09T15:15:07+0000 ctime=2026-10-09T15:15:07+0000
`)

	got, err := parseBtrfsDump(dump, "jhf", time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		"space name test - kopi.txt",
		"fmt-test/renamed-a.txt",
		"fmt-test/file-a.txt",
		"fmt-test/link to a.txt",
		"fmt-test/sub",
	}
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Errorf("got %q, want %q", got, want)
	}
}

// TestSplitDumpFields verifies escape-aware tokenization.
func TestSplitDumpFields(t *testing.T) {
	fields := splitDumpFields(`rename          ./now/o26769084-3765342-0       dest=./now/jhf/fmt-test/link\ to\ a.txt`)
	want := []string{"rename", "./now/o26769084-3765342-0", "dest=./now/jhf/fmt-test/link to a.txt"}
	if !slices.Equal(fields, want) {
		t.Errorf("got %q, want %q", fields, want)
	}
}

// TestParseBtrfsDumpRootFolder checks a folder mounted at the subvolume root
// (prefix ".").
func TestParseBtrfsDumpRootFolder(t *testing.T) {
	dump := []byte("unlink          ./snap/a/b.txt\nutimes          ./snap atime=x mtime=y ctime=z\n")
	got, err := parseBtrfsDump(dump, ".", time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, []string{"a/b.txt"}) {
		t.Errorf("got %q, want %q", got, []string{"a/b.txt"})
	}
}

// TestParseBtrfsDumpDropsTimesOnlyAncestors: a directory touched only by
// utimes, with changed entries listed under it, is not a scan root (the
// replay scans roots recursively and the index ignores directory times).
// Everything else stays: a file or leaf directory touched only by utimes,
// a renamed or created directory (its subtree must be rescanned), a
// directory whose mode changed, and a directory whose only "child" in sort
// order is a sibling with a longer name ("a" before, "d" after its
// children's place; "c" has both).
func TestParseBtrfsDumpDropsTimesOnlyAncestors(t *testing.T) {
	dump := []byte(`utimes          ./now/jhf/proj atime=x mtime=y ctime=z
update_extent   ./now/jhf/proj/src/main.go offset=0 len=10
utimes          ./now/jhf/proj/src atime=x mtime=y ctime=z
utimes          ./now/jhf/proj/src/main.go atime=x mtime=y ctime=z
utimes          ./now/jhf/touched.txt atime=x mtime=y ctime=z
utimes          ./now/jhf/emptydir atime=x mtime=y ctime=z
rename          ./now/jhf/old dest=./now/jhf/new
utimes          ./now/jhf/new atime=x mtime=y ctime=z
utimes          ./now/jhf/new/f.txt atime=x mtime=y ctime=z
mkdir           ./now/o261-1-0
rename          ./now/o261-1-0 dest=./now/jhf/made
mkfile          ./now/o262-1-0
rename          ./now/o262-1-0 dest=./now/jhf/made/g.txt
utimes          ./now/jhf/made atime=x mtime=y ctime=z
utimes          ./now/jhf/perm atime=x mtime=y ctime=z
chmod           ./now/jhf/perm mode=700
unlink          ./now/jhf/perm/gone.txt
utimes          ./now/jhf/a atime=x mtime=y ctime=z
unlink          ./now/jhf/a\ b
utimes          ./now/jhf/c atime=x mtime=y ctime=z
unlink          ./now/jhf/c\ b
unlink          ./now/jhf/c/x
utimes          ./now/jhf/d atime=x mtime=y ctime=z
unlink          ./now/jhf/d0
`)
	got, err := parseBtrfsDump(dump, "jhf", time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		"proj/src/main.go",
		"touched.txt",
		"emptydir",
		"old", "new", "new/f.txt",
		"made", "made/g.txt",
		"perm", "perm/gone.txt",
		"a", "a b",
		"c b", "c/x",
		"d", "d0",
	}
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Errorf("got %q, want %q", got, want)
	}
}

// TestParseBtrfsDumpDropsReadOnlyPaths: reading a directory or file writes
// its access time and nothing else, so its ctime stays older than the
// baseline. A replay after a boot listed every directory the watch setup had
// read for the first time in 24 hours (yarlung, 2026-12-23: 115,936 paths).
// A path stays when its ctime is newer, when anything else happened to it in
// either order, or when its ctime cannot be read.
func TestParseBtrfsDumpDropsReadOnlyPaths(t *testing.T) {
	dump := []byte(`utimes          ./now/jhf/read atime=2026-12-23T18:09:12+0000 mtime=2024-09-28T11:06:45+0000 ctime=2024-09-28T11:06:45+0000
utimes          ./now/jhf/read/sub atime=2026-12-23T18:09:12+0000 mtime=2024-09-28T11:06:45+0000 ctime=2024-09-28T11:06:45+0000
utimes          ./now/jhf/touched atime=2026-12-23T18:09:12+0000 mtime=2020-01-01T00:00:00+0000 ctime=2026-12-23T18:06:30+0000
utimes          ./now/jhf/zone atime=2026-12-23T18:09:12+0000 mtime=2020-01-01T00:00:00+0000 ctime=2026-12-23T19:06:30+0100
utimes          ./now/jhf/unlinked-in atime=2026-12-23T18:09:12+0000 mtime=2024-09-28T11:06:45+0000 ctime=2024-09-28T11:06:45+0000
unlink          ./now/jhf/unlinked-in
rename          ./now/jhf/old dest=./now/jhf/moved
utimes          ./now/jhf/moved atime=2026-12-23T18:09:12+0000 mtime=2024-09-28T11:06:45+0000 ctime=2024-09-28T11:06:45+0000
utimes          ./now/jhf/unreadable atime=x mtime=y ctime=z
`)
	pairedAt := time.Date(2026, 12, 23, 18, 6, 0, 0, time.UTC)
	for _, tc := range []struct {
		since time.Time
		want  []string
	}{
		{pairedAt, []string{"moved", "old", "touched", "unlinked-in", "unreadable", "zone"}},
		// Without a pairing time nothing is assumed ("read" goes, as an
		// ancestor of "read/sub").
		{time.Time{}, []string{"moved", "old", "read/sub", "touched", "unlinked-in", "unreadable", "zone"}},
	} {
		got, err := parseBtrfsDump(dump, "jhf", tc.since)
		if err != nil {
			t.Fatal(err)
		}
		slices.Sort(got)
		if !slices.Equal(got, tc.want) {
			t.Errorf("since %v: got %q, want %q", tc.since, got, tc.want)
		}
	}
}

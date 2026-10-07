// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package scanner

import (
	"context"
	"fmt"
	"math/rand"
	"path/filepath"
	"slices"
	"testing"

	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/osutil"
)

// walkRecordingFS records the root of every Walk and counts the lstats made
// directly by the scanner (the symlink check on each sub's parents).
type walkRecordingFS struct {
	fs.Filesystem
	roots  []string
	lstats int
	onWalk func()
}

func (r *walkRecordingFS) Walk(root string, fn fs.WalkFunc) error {
	r.roots = append(r.roots, osutil.NormalizedFilename(root))
	if r.onWalk != nil {
		r.onWalk()
	}
	return r.Filesystem.Walk(root, fn)
}

func (r *walkRecordingFS) Lstat(name string) (fs.FileInfo, error) {
	r.lstats++
	return r.Filesystem.Lstat(name)
}

func newSubsFS(t *testing.T, names ...string) *walkRecordingFS {
	t.Helper()
	fsys := fs.NewFilesystem(fs.FilesystemTypeBasic, t.TempDir())
	for _, name := range names {
		if err := fsys.MkdirAll(filepath.Dir(name), 0o755); err != nil {
			t.Fatal(err)
		}
		fd, err := fsys.Create(name)
		if err != nil {
			t.Fatal(err)
		}
		fd.Close()
	}
	return &walkRecordingFS{Filesystem: fsys}
}

func walkSubs(ctx context.Context, t *testing.T, fsys fs.Filesystem, subs []string, marker string) []string {
	t.Helper()
	cfg, cancel := testConfig()
	defer cancel()
	cfg.Filesystem = fsys
	cfg.Subs = subs
	cfg.ResumeFrom = marker
	cfg.ProgressTickIntervalS = -1
	var names []string
	for res := range Walk(ctx, cfg) {
		if res.Err == nil && !res.File.IsDirectory() {
			names = append(names, osutil.NormalizedFilename(res.File.Name))
		}
	}
	slices.Sort(names)
	return names
}

func manySubs(n int) []string {
	subs := make([]string, n)
	for i := range subs {
		subs[i] = filepath.Join(fmt.Sprintf("d%02d", i/100), fmt.Sprintf("f%04d", i))
	}
	return subs
}

// yarlung 2026-12-20 17:56 to 12-22 17:29: a boot replay of 59,839 subs ran
// for 47h32m, against a full-scan median of 2h56m. Every resumed chunk
// looked up every sub an earlier chunk had finished, so the budget went into
// covered ground (debug log: resumeFrom=.gemini/..., walkFrontier=.cargo/...).
func TestWalkResumeSkipsCoveredSubs(t *testing.T) {
	subs := manySubs(1000)
	fsys := newSubsFS(t, subs...)
	got := walkSubs(t.Context(), t, fsys, subs, subs[990])
	if len(got) != 10 {
		t.Errorf("resumed walk reported %d files, want 10", len(got))
	}
	if len(fsys.roots) != 10 {
		t.Errorf("resumed walk walked %d subs, want the 10 not yet covered", len(fsys.roots))
	}
	if fsys.lstats > 10 {
		t.Errorf("resumed walk made %d parent lookups, want at most 10", fsys.lstats)
	}
}

// Once the chunk is cut, the remaining subs must not be looked up either.
func TestWalkStopsAtCancelledSub(t *testing.T) {
	subs := manySubs(1000)
	fsys := newSubsFS(t, subs...)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	fsys.onWalk = cancel
	walkSubs(ctx, t, fsys, subs, "")
	if len(fsys.roots) != 1 {
		t.Errorf("walked %d subs after the cut, want 1", len(fsys.roots))
	}
}

// The resume marker is in walk order, so the subs must be walked in that
// order: with "documents.txt" first (string order), a cut there would skip
// "documents/z" for good.
func TestWalkSubsInWalkOrder(t *testing.T) {
	subs := []string{"documents.txt", filepath.Join("documents", "z"), "n-old", filepath.Join("n", "1")}
	orig := slices.Clone(subs)
	fsys := newSubsFS(t, subs...)
	walkSubs(t.Context(), t, fsys, subs, "")
	if want := []string{"documents/z", "documents.txt", "n/1", "n-old"}; !slices.Equal(fsys.roots, want) {
		t.Errorf("walked %v, want %v", fsys.roots, want)
	}
	if !slices.Equal(subs, orig) {
		t.Errorf("the caller's subs were reordered to %v", subs)
	}
}

// A sub that is a parent of the marker still holds entries after it.
func TestWalkResumeInsideSub(t *testing.T) {
	fsys := newSubsFS(t, "a/1", "d/1", "d/5", "d/9", "e/1")
	got := walkSubs(t.Context(), t, fsys, []string{"a", "d", "e"}, filepath.Join("d", "5"))
	if want := []string{"d/5", "d/9", "e/1"}; !slices.Equal(got, want) {
		t.Errorf("reported %v, want %v", got, want)
	}
	if want := []string{"d", "e"}; !slices.Equal(fsys.roots, want) {
		t.Errorf("walked %v, want %v", fsys.roots, want)
	}
}

func TestWalkOrderLessMatchesComponents(t *testing.T) {
	ref := func(a, b string) bool { return slices.Compare(fs.PathComponents(a), fs.PathComponents(b)) < 0 }
	rnd := rand.New(rand.NewSource(1))
	alphabet := []byte{'a', 'b', '-', '.', 0x01, 0xc3, filepath.Separator, filepath.Separator}
	path := func() string {
		b := make([]byte, rnd.Intn(7))
		for i := range b {
			b[i] = alphabet[rnd.Intn(len(alphabet))]
		}
		return string(b)
	}
	for range 200000 {
		if a, b := path(), path(); WalkOrderLess(a, b) != ref(a, b) {
			t.Fatalf("WalkOrderLess(%q, %q) = %v, components say %v", a, b, WalkOrderLess(a, b), ref(a, b))
		}
	}
}

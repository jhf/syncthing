// Copyright (C) 2019 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package main

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestFilterLogLines(t *testing.T) {
	in := []byte(`[ABCD123] syncthing version whatever
here is more log data
and more
...
and some more
yet more
Panic detected at like right now
here is panic data
and yet more panic stuff
`)

	filtered := []byte(`syncthing version whatever
Panic detected at like right now
here is panic data
and yet more panic stuff
`)

	result := filterLogLines(in)
	if !bytes.Equal(result, filtered) {
		t.Logf("%q\n", result)
		t.Error("it should have been filtered")
	}
}

func TestUploadPanicLogsSkipsLogTrapDumps(t *testing.T) {
	var mu sync.Mutex
	var uploaded []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut {
			mu.Lock()
			uploaded = append(uploaded, r.URL.Path)
			mu.Unlock()
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	dir := t.TempDir()
	now := time.Date(2026, 12, 22, 17, 0, 0, 0, time.UTC)
	traps := []string{logTrapDumpPath(dir, "pre", now), logTrapDumpPath(dir, "post", now)}
	for _, p := range traps {
		if err := os.WriteFile(p, []byte("syncthing v2\nring line\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	crash := filepath.Join(dir, "panic-20261222-170000.log")
	if err := os.WriteFile(crash, []byte("syncthing v2\nPanic at now\ntrace\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	uploadPanicLogs(t.Context(), srv.URL, dir)

	if len(uploaded) != 1 {
		t.Fatalf("uploaded %d logs, want only the panic log", len(uploaded))
	}
	for _, p := range traps {
		if _, err := os.Stat(p); err != nil {
			t.Errorf("log-trap dump %s was reported as a crash: %v", filepath.Base(p), err)
		}
	}
	if _, err := os.Stat(strings.Replace(crash, ".log", ".reported.log", 1)); err != nil {
		t.Errorf("panic log not marked reported: %v", err)
	}
}

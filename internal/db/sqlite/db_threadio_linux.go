// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at http://mozilla.org/MPL/2.0/.

package sqlite

import (
	"bytes"
	"fmt"
	"os"
	"strconv"
	"time"
)

// threadIO is the calling OS thread's storage I/O, major faults and CPU
// time so far, from /proc/thread-self/io (bytes the thread caused to be read
// from or written to storage, page-cache hits excluded), /proc/thread-self/stat
// (major page faults: code or mapped pages read back from disk) and
// /proc/thread-self/schedstat (time on a CPU and time runnable but waiting
// for one). Wall time minus cpu and runqWait is time blocked: disk reads,
// dirty-page throttling, or locks. The caller must hold its goroutine on the
// thread (runtime.LockOSThread) between two samples.
type threadIO struct {
	ok                  bool
	readBytes, writeBts int64
	majflt              int64
	cpu, runqWait       time.Duration
}

func sampleThreadIO() threadIO {
	io, err := os.ReadFile("/proc/thread-self/io")
	if err != nil {
		return threadIO{}
	}
	sched, err := os.ReadFile("/proc/thread-self/schedstat")
	if err != nil {
		return threadIO{}
	}
	t := threadIO{ok: true}
	for _, line := range bytes.Split(io, []byte("\n")) {
		k, v, found := bytes.Cut(line, []byte(": "))
		if !found {
			continue
		}
		n, _ := strconv.ParseInt(string(v), 10, 64)
		switch string(k) {
		case "read_bytes":
			t.readBytes = n
		case "write_bytes":
			t.writeBts = n
		}
	}
	if f := bytes.Fields(sched); len(f) > 1 {
		ns, _ := strconv.ParseInt(string(f[0]), 10, 64)
		t.cpu = time.Duration(ns)
		ns, _ = strconv.ParseInt(string(f[1]), 10, 64)
		t.runqWait = time.Duration(ns)
	}
	stat, err := os.ReadFile("/proc/thread-self/stat")
	if err != nil {
		return threadIO{}
	}
	// Fields after the parenthesised command name; majflt is field 12 of
	// stat(5), the tenth after ")".
	if i := bytes.LastIndexByte(stat, ')'); i >= 0 {
		if f := bytes.Fields(stat[i+1:]); len(f) > 9 {
			t.majflt, _ = strconv.ParseInt(string(f[9]), 10, 64)
		}
	}
	return t
}

// sub renders the counters between two samples: storage reads and writes
// in 4 KiB pages (SQLite's page size), major faults, CPU time and run-queue
// wait.
func (t threadIO) sub(start threadIO) string {
	if !t.ok || !start.ok {
		return ""
	}
	return fmt.Sprintf(" readPages=%d writePages=%d majflt=%d cpu=%v runqWait=%v",
		(t.readBytes-start.readBytes)/4096, (t.writeBts-start.writeBts)/4096, t.majflt-start.majflt,
		(t.cpu - start.cpu).Round(time.Microsecond), (t.runqWait - start.runqWait).Round(time.Microsecond))
}

// readPages renders the storage reads between two samples, in 4 KiB pages,
// as " label=N".
func (t threadIO) readPages(start threadIO, label string) string {
	if !t.ok || !start.ok {
		return ""
	}
	return fmt.Sprintf(" %s=%d", label, (t.readBytes-start.readBytes)/4096)
}

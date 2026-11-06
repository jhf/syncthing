// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at http://mozilla.org/MPL/2.0/.

package sqlite

import (
	"regexp"
	"runtime"
	"testing"
	"time"
)

// The counters are the calling thread's: CPU burnt on it shows as cpu.
func TestThreadIOCountsCallingThread(t *testing.T) {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()

	start := sampleThreadIO()
	for end := time.Now().Add(50 * time.Millisecond); time.Now().Before(end); {
	}
	got := sampleThreadIO().sub(start)
	t.Log(got)

	m := regexp.MustCompile(`^ readPages=(\d+) writePages=(\d+) majflt=(\d+) cpu=(\S+) runqWait=(\S+)$`).FindStringSubmatch(got)
	if m == nil {
		t.Fatalf("counters %q: want readPages= writePages= majflt= cpu= runqWait=", got)
	}
	cpu, err := time.ParseDuration(m[4])
	if err != nil || cpu < 10*time.Millisecond {
		t.Errorf("50ms busy loop on this thread counted cpu=%s, want at least 10ms", m[4])
	}
	if _, err := time.ParseDuration(m[5]); err != nil {
		t.Errorf("runqWait=%s: %v", m[5], err)
	}
}

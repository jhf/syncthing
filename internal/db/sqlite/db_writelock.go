// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at http://mozilla.org/MPL/2.0/.

package sqlite

import (
	"fmt"
	"log/slog"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// writeLock is a baseDB's updateLock: the mutex every writer holds (see
// baseDB). It reports, at INFO and so into the log rings, every hold that
// kept another writer waiting longer than gcLiveHoldTarget, the bounded-step
// budget of the single-writer design, naming the holder and each waiter by
// call site. Without this a long hold (tidy's 12.7 s WAL checkpoint on
// yarlung, 2026-11-28 07:35:47) shows only its own duration, never whether
// a pull or scan stood behind it.
//
// The uncontended path costs one TryLock and one time.Now; call sites are
// resolved only for a hold or wait that is reported.
type writeLock struct {
	mu      sync.Mutex
	db      string
	since   time.Time    // guarded by mu
	phases  []lockPhase  // guarded by mu: Mark calls of the current hold
	detail  string       // guarded by mu: Detail of the current hold
	waiting atomic.Int32 // goroutines blocked in Lock
	// released, when set, runs after every release, outside the mutex. It
	// must not block (baseDB: pokes the WAL checkpointer).
	released func()
}

// lockPhase is one named step of a hold, ending at its offset from Lock.
type lockPhase struct {
	name string
	end  time.Duration
}

// Mark ends a named phase of the current hold. A reported hold lists its
// phases with their own durations, so a long hold says which step took the
// time: a function name alone did not separate an Update's rows, its
// COMMIT and its checkpoint (yarlung 2026-11-29: Update held 1m13.98s).
// Only the holder may call it; the cost is one time.Since and an append
// into a slice reused across holds.
func (l *writeLock) Mark(name string) {
	l.phases = append(l.phases, lockPhase{name: name, end: time.Since(l.since)})
}

// Detail attaches a breakdown that phases cannot express, reported with
// them as "detail": an Update's rows phase interleaves its statements per
// row, so its time is summed per statement instead (yarlung 2026-12-12
// 21:42:46: rows(706)=5m2.68s under memory pressure, with no way to tell
// which statement read from disk). Only the holder may call it.
func (l *writeLock) Detail(s string) {
	l.detail = s
}

func (l *writeLock) Lock() {
	if !l.mu.TryLock() {
		l.waiting.Add(1)
		t0 := time.Now()
		l.mu.Lock()
		l.waiting.Add(-1)
		if waited := time.Since(t0); waited > gcLiveHoldTarget {
			slog.Info("Database write lock waited", slog.String("db", l.db), slog.Duration("waited", waited), slog.String("waiter", callSite(2)))
		}
	}
	l.since = time.Now()
	l.phases = l.phases[:0]
	l.detail = ""
}

func (l *writeLock) TryLock() bool {
	if !l.mu.TryLock() {
		return false
	}
	l.since = time.Now()
	l.phases = l.phases[:0]
	l.detail = ""
	return true
}

func (l *writeLock) Unlock() {
	held := time.Since(l.since)
	waiters := l.waiting.Load()
	var phases, detail string
	if waiters > 0 && held > gcLiveHoldTarget && len(l.phases) > 0 {
		phases = formatPhases(l.phases, held)
		detail = l.detail
	}
	l.mu.Unlock()
	if waiters > 0 && held > gcLiveHoldTarget {
		attrs := []any{slog.String("db", l.db), slog.Duration("held", held), slog.Int("waiters", int(waiters)), slog.String("holder", callSite(2))}
		if phases != "" {
			attrs = append(attrs, slog.String("phases", phases))
		}
		if detail != "" {
			attrs = append(attrs, slog.String("detail", detail))
		}
		slog.Info("Database write lock held while writers waited", attrs...)
	}
	if l.released != nil {
		l.released()
	}
}

// formatPhases renders marked phases as "name=duration ...", each phase
// timed from the end of the previous one, plus "rest=" for the time after
// the last mark.
func formatPhases(phases []lockPhase, held time.Duration) string {
	var b strings.Builder
	var prev time.Duration
	for _, p := range phases {
		fmt.Fprintf(&b, "%s=%v ", p.name, (p.end - prev).Round(time.Millisecond))
		prev = p.end
	}
	fmt.Fprintf(&b, "rest=%v", (held - prev).Round(time.Millisecond))
	return b.String()
}

// callSite names the function skip frames above callSite, as
// "file.go:line func".
func callSite(skip int) string {
	pc, file, line, ok := runtime.Caller(skip)
	if !ok {
		return "unknown"
	}
	name := "?"
	if fn := runtime.FuncForPC(pc); fn != nil {
		name = filepath.Base(fn.Name())
	}
	return fmt.Sprintf("%s:%d %s", filepath.Base(file), line, name)
}

// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

// Package netcost reports whether the network this machine currently uses
// is one where bulk data costs the user: a phone hotspot or cellular link
// the OS marks as expensive, or a network the user put in Low Data Mode.
//
// Only macOS reports it (Network.framework nw_path_monitor); elsewhere the
// network is always cheap. The monitor is event driven: it costs nothing
// while the path does not change.
package netcost

import (
	"strings"
	"sync"
)

// State is the cost of the current network path.
type State struct {
	Expensive   bool // the OS marks the path expensive (cellular, hotspot)
	Constrained bool // the user turned on Low Data Mode for the network
}

// Costly reports whether bulk transfers should wait.
func (s State) Costly() bool { return s.Expensive || s.Constrained }

// Reason names why the network is costly, for logs and for the deferral
// reply to a peer: "expensive", "constrained" or "expensive,constrained".
// Empty when the network is cheap.
func (s State) Reason() string {
	var r []string
	if s.Expensive {
		r = append(r, "expensive")
	}
	if s.Constrained {
		r = append(r, "constrained")
	}
	return strings.Join(r, ",")
}

// Monitor holds the current State and notifies subscribers when it
// changes.
type Monitor struct {
	mu    sync.Mutex
	state State
	subs  map[int]func(State)
	next  int
}

// Current returns the latest State.
func (m *Monitor) Current() State {
	if m == nil {
		return State{}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.state
}

// Subscribe registers fn to run after each change, in order of changes,
// until the returned cancel func is called. fn runs on the notifying
// goroutine and must not block.
func (m *Monitor) Subscribe(fn func(State)) (cancel func()) {
	m.mu.Lock()
	if m.subs == nil {
		m.subs = make(map[int]func(State))
	}
	id := m.next
	m.next++
	m.subs[id] = fn
	m.mu.Unlock()
	return func() {
		m.mu.Lock()
		delete(m.subs, id)
		m.mu.Unlock()
	}
}

// Set records a new State and notifies subscribers if it differs from the
// previous one. The OS monitor calls it from one goroutine, so
// notifications arrive in the order of changes; tests call it directly.
func (m *Monitor) Set(s State) {
	m.mu.Lock()
	if s == m.state {
		m.mu.Unlock()
		return
	}
	m.state = s
	subs := make([]func(State), 0, len(m.subs))
	for _, fn := range m.subs {
		subs = append(subs, fn)
	}
	m.mu.Unlock()
	for _, fn := range subs {
		fn(s)
	}
}

// Default is the process-wide monitor, fed by the OS where it reports
// network cost (see Start).
var Default = new(Monitor)

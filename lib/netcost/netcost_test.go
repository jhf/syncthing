// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package netcost

import "testing"

func TestReason(t *testing.T) {
	for _, c := range []struct {
		s      State
		costly bool
		reason string
	}{
		{State{}, false, ""},
		{State{Expensive: true}, true, "expensive"},
		{State{Constrained: true}, true, "constrained"},
		{State{Expensive: true, Constrained: true}, true, "expensive,constrained"},
	} {
		if c.s.Costly() != c.costly || c.s.Reason() != c.reason {
			t.Errorf("%+v: Costly %v Reason %q, want %v %q", c.s, c.s.Costly(), c.s.Reason(), c.costly, c.reason)
		}
	}
}

// Subscribers hear each change once, in order, and nothing after cancel.
func TestMonitorNotifiesChangesOnly(t *testing.T) {
	m := new(Monitor)
	var got []State
	cancel := m.Subscribe(func(s State) { got = append(got, s) })
	m.Set(State{Expensive: true})
	m.Set(State{Expensive: true}) // no change
	m.Set(State{})
	cancel()
	m.Set(State{Constrained: true})
	if len(got) != 2 || got[0] != (State{Expensive: true}) || got[1] != (State{}) {
		t.Fatalf("notified %+v, want [expensive, cheap]", got)
	}
	if m.Current() != (State{Constrained: true}) {
		t.Fatalf("Current %+v after the last Set", m.Current())
	}
	var nilMon *Monitor
	if nilMon.Current().Costly() {
		t.Fatal("a nil monitor reports a costly network")
	}
}

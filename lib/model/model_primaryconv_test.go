// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"testing"
	"time"

	"github.com/syncthing/syncthing/lib/protocol"
)

// 2026-12-17 11:40:28 UTC, Mac on hotel WiFi: the Mac's primary connection
// to yarlung timed out on the Mac, which promoted another connection and
// sent its ClusterConfig there. yarlung's side of the old primary was
// half-open: it had read within ReceiveTimeout, so yarlung kept it as its
// primary, never re-sent its ClusterConfig, and the Mac (whose index
// handler died with the old connection) sent no index data for 2 min 53 s
// (215 bytes) until yarlung's read timeout at 11:43:21. A primary
// ClusterConfig on another connection, from a peer that had been using our
// primary, says the peer has given that connection up: adopt the peer's
// connection at once and close the abandoned one.
func TestPeerPrimaryMoveAdoptsAndClosesAbandoned(t *testing.T) {
	wcfg, _ := newDefaultCfgWrapper(t)
	m := setupModel(t, wcfg)
	defer cleanupModel(m)

	old := newFakeConnection(device1, m)
	old.StatisticsReturns(protocol.Statistics{LastReadAt: time.Now()})
	m.AddConnection(old, protocol.Hello{})
	m.promoteConnections()
	must(t, m.ClusterConfig(old, basicClusterConfig(myID, device1, "default")))

	moved := newFakeConnection(device1, m)
	moved.StatisticsReturns(protocol.Statistics{LastReadAt: time.Now()})
	m.AddConnection(moved, protocol.Hello{})
	m.promoteConnections()
	ccBefore := moved.ClusterConfigCallCount()

	// The peer gave up `old` and promoted `moved`.
	must(t, m.ClusterConfig(moved, basicClusterConfig(myID, device1, "default")))

	select {
	case <-old.closed:
	case <-time.After(5 * time.Second):
		t.Fatal("connection the peer abandoned as primary stayed open")
	}
	m.promoteConnections()
	m.mut.RLock()
	primary := m.promotedConnID[device1]
	m.mut.RUnlock()
	if primary != moved.ConnectionID() {
		t.Fatalf("promoted %q, want the peer's new primary %q", primary, moved.ConnectionID())
	}
	if n := moved.ClusterConfigCallCount(); n <= ccBefore {
		t.Fatal("no ClusterConfig sent on the adopted primary")
	}
	if cc, _ := moved.ClusterConfigArgsForCall(moved.ClusterConfigCallCount() - 1); cc.Secondary {
		t.Fatal("adopted primary got a secondary ClusterConfig")
	}
}

// Control: the peer re-sending its ClusterConfig on our agreed primary
// (e.g. after a config change) changes nothing.
func TestPeerPrimaryRepeatKeepsConnections(t *testing.T) {
	wcfg, _ := newDefaultCfgWrapper(t)
	m := setupModel(t, wcfg)
	defer cleanupModel(m)

	p := newFakeConnection(device1, m)
	p.StatisticsReturns(protocol.Statistics{LastReadAt: time.Now()})
	m.AddConnection(p, protocol.Hello{})
	s := newFakeConnection(device1, m)
	s.StatisticsReturns(protocol.Statistics{LastReadAt: time.Now()})
	m.AddConnection(s, protocol.Hello{})
	m.promoteConnections()
	must(t, m.ClusterConfig(p, basicClusterConfig(myID, device1, "default")))
	must(t, m.ClusterConfig(p, basicClusterConfig(myID, device1, "default")))
	m.promoteConnections()

	if p.CloseCallCount()+s.CloseCallCount() != 0 {
		t.Fatal("connection closed on a repeated primary ClusterConfig")
	}
	m.mut.RLock()
	primary := m.promotedConnID[device1]
	m.mut.RUnlock()
	if primary != p.ConnectionID() {
		t.Fatalf("promoted %q, want unchanged %q", primary, p.ConnectionID())
	}
}

// 2026-12-17 11:52-11:54 UTC: 13 connection losses, 5 of them "handling
// index-update for home: home: folder is not running": after both sides
// lost a primary they promoted different successors, each sent index data
// on the connection the other did not treat as primary, and the receiver
// closed it. When the two sides disagree without either having abandoned
// an agreed primary, one deterministic side must yield, or adopting the
// peer's choice would ping-pong: the lower device ID's choice wins.
func TestPrimaryAdoptionDecision(t *testing.T) {
	low, high := device1, myID // AIR6LPZ < ZNWFSWE
	if low.Compare(high) >= 0 {
		t.Fatal("fixture: device1 must sort below myID")
	}
	cases := []struct {
		name                              string
		us, peer                          protocol.DeviceID
		primary, handler, incoming        string
		quiet                             bool
		wantAdopt, wantCloseOld, wantSend bool
	}{
		{"agreed primary repeated", high, low, "P", "P", "P", false, false, false, false},
		{"peer abandoned our agreed primary (we are higher)", high, low, "P", "P", "C", false, true, true, false},
		{"peer abandoned our agreed primary (we are lower)", low, high, "P", "P", "C", false, true, true, false},
		{"disagreement, peer lower wins", high, low, "P", "", "C", false, true, false, false},
		{"disagreement, we are lower: keep and re-announce", low, high, "P", "", "C", false, false, false, true},
		{"storm: handler on a newer conn, we are lower", low, high, "P", "X", "C", false, false, false, true},
		{"no primary yet", high, low, "", "", "C", false, false, false, false},
		// 2026-12-21 16:44:54: yarlung (lower) re-announced a primary that
		// had read nothing for 4 min 19 s; it read-timed out 41 s later.
		{"disagreement, we are lower but our primary is quiet: adopt", low, high, "P", "", "C", true, true, false, false},
		{"storm, we are lower but our primary is quiet: adopt", low, high, "P", "X", "C", true, true, false, false},
		{"quiet agreed primary the peer abandoned: adopt and close", low, high, "P", "P", "C", true, true, true, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			adopt, closeOld, resend := primaryAdoption(c.us, c.peer, c.primary, c.handler, c.incoming, c.quiet)
			if adopt != c.wantAdopt || closeOld != c.wantCloseOld || resend != c.wantSend {
				t.Fatalf("adopt=%v closeOld=%v resend=%v, want %v %v %v", adopt, closeOld, resend, c.wantAdopt, c.wantCloseOld, c.wantSend)
			}
		})
	}
}

// Two sides applying the rule (adopt: reorder and announce on the adopted
// connection; resend: announce on our own primary again) converge on one
// connection, which both use as primary and as index handler.
func TestPrimaryAdoptionConverges(t *testing.T) {
	type side struct {
		id               protocol.DeviceID
		primary, handler string
		closed           []string
		quiet            map[string]bool
	}
	type msg struct {
		to, from *side
		conn     string
	}
	run := func(t *testing.T, low, high *side, queue []msg) {
		t.Helper()
		for i := 0; len(queue) > 0; i++ {
			if i > 20 {
				t.Fatalf("no convergence: low=%+v high=%+v", *low, *high)
			}
			m := queue[0]
			queue = queue[1:]
			adopt, closeOld, resend := primaryAdoption(m.to.id, m.from.id, m.to.primary, m.to.handler, m.conn, m.to.quiet[m.to.primary])
			m.to.handler = m.conn
			switch {
			case adopt:
				if closeOld {
					m.to.closed = append(m.to.closed, m.to.primary)
				}
				m.to.primary = m.conn
				queue = append(queue, msg{m.from, m.to, m.conn})
			case resend:
				queue = append(queue, msg{m.from, m.to, m.to.primary})
			}
		}
		if low.primary != high.primary || low.handler != low.primary || high.handler != high.primary {
			t.Fatalf("diverged: low=%+v high=%+v", *low, *high)
		}
	}
	t.Run("simultaneous promotion", func(t *testing.T) {
		low := &side{id: device1, primary: "X"}
		high := &side{id: myID, primary: "Y"}
		run(t, low, high, []msg{{high, low, "X"}, {low, high, "Y"}})
		if low.primary != "X" {
			t.Fatalf("converged on %q, want the lower device's X", low.primary)
		}
	})
	t.Run("storm 2026-12-17 11:52: higher side's new connection, lower keeps older", func(t *testing.T) {
		// yarlung (lower) primary P, handler on the Mac's previous connection;
		// the Mac (higher) promoted its new connection C, handler on P.
		low := &side{id: device1, primary: "P", handler: "Cprev"}
		high := &side{id: myID, primary: "C", handler: "P"}
		run(t, low, high, []msg{{low, high, "C"}})
		if low.primary != "P" || len(low.closed)+len(high.closed) != 0 {
			t.Fatalf("want both on P with nothing closed, got low=%+v high=%+v", *low, *high)
		}
	})
	t.Run("2026-12-21 16:44: lower side's primary quiet, it yields", func(t *testing.T) {
		low := &side{id: device1, primary: "P", quiet: map[string]bool{"P": true}}
		high := &side{id: myID, primary: "C"}
		run(t, low, high, []msg{{low, high, "C"}})
		if low.primary != "C" || len(low.closed)+len(high.closed) != 0 {
			t.Fatalf("want both on the live C with nothing closed, got low=%+v high=%+v", *low, *high)
		}
	})
	t.Run("half-open 2026-12-17 11:40: higher side abandoned the agreed primary", func(t *testing.T) {
		low := &side{id: device1, primary: "P1", handler: "P1"}
		high := &side{id: myID, primary: "P2", handler: ""} // P1 died on the Mac
		run(t, low, high, []msg{{low, high, "P2"}})
		if low.primary != "P2" || len(low.closed) != 1 || low.closed[0] != "P1" {
			t.Fatalf("want both on P2 and P1 closed by the lower side, got low=%+v high=%+v", *low, *high)
		}
	})
}

// Our model is the higher device ID in this package's fixtures; on a
// disagreement where the peer had not been using our primary, we adopt
// the peer's choice and close nothing.
func TestPeerPrimaryDisagreementHigherSideAdopts(t *testing.T) {
	wcfg, _ := newDefaultCfgWrapper(t)
	m := setupModel(t, wcfg)
	defer cleanupModel(m)

	p := newFakeConnection(device1, m)
	p.StatisticsReturns(protocol.Statistics{LastReadAt: time.Now()})
	m.AddConnection(p, protocol.Hello{})
	c := newFakeConnection(device1, m)
	c.StatisticsReturns(protocol.Statistics{LastReadAt: time.Now()})
	m.AddConnection(c, protocol.Hello{})
	m.promoteConnections()

	must(t, m.ClusterConfig(c, basicClusterConfig(myID, device1, "default")))
	m.promoteConnections()

	if p.CloseCallCount()+c.CloseCallCount() != 0 {
		t.Fatal("a connection was closed on a plain disagreement")
	}
	m.mut.RLock()
	primary := m.promotedConnID[device1]
	m.mut.RUnlock()
	if primary != c.ConnectionID() {
		t.Fatalf("promoted %q, want the lower peer's choice %q", primary, c.ConnectionID())
	}
}

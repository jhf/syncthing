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

// After a Mac wake the pre-sleep primary connection is dead (the peer timed
// it out while we slept) but pingReceiver, which checks every
// ReceiveTimeout/2 on a monotonic clock that stops during sleep, has not
// noticed yet: on 2026-12-01 it lingered 148 s after the 08:40:32 UTC wake.
// The peer's new connection arrives, we keep the dead one as primary, the
// peer promotes the new one, and every index update lands on a connection
// the receiver does not consider primary and closes it ("handling
// index-update for home: home: folder is not running"); 8 connections in
// 63 s. A new connection must drop connections that are already dead by
// pingReceiver's own rule, so the new one becomes primary.
func TestNewConnectionDropsStaleConnections(t *testing.T) {
	wcfg, _ := newDefaultCfgWrapper(t)
	m := setupModel(t, wcfg)
	defer cleanupModel(m)

	old := newFakeConnection(device1, m)
	old.StatisticsReturns(protocol.Statistics{LastReadAt: time.Now().Add(-protocol.ReceiveTimeout - 30*time.Second)})
	m.AddConnection(old, protocol.Hello{})
	m.promoteConnections()

	fresh := newFakeConnection(device1, m)
	fresh.StatisticsReturns(protocol.Statistics{LastReadAt: time.Now()})
	m.AddConnection(fresh, protocol.Hello{})
	m.promoteConnections()

	select {
	case <-old.closed:
	case <-time.After(5 * time.Second):
		t.Fatal("connection idle past ReceiveTimeout survived a new connection to the same device")
	}
	if n := old.CloseCallCount(); n != 1 {
		t.Fatalf("stale connection closed %d times, want 1", n)
	}
	if err := old.CloseArgsForCall(0); err != protocol.ErrTimeout {
		t.Errorf("stale connection closed with %v, want %v", err, protocol.ErrTimeout)
	}

	m.mut.RLock()
	primary := m.promotedConnID[device1]
	ids := append([]string(nil), m.deviceConnIDs[device1]...)
	m.mut.RUnlock()
	if primary != fresh.ConnectionID() {
		t.Errorf("promoted connection %q, want the new connection %q", primary, fresh.ConnectionID())
	}
	if len(ids) != 1 || ids[0] != fresh.ConnectionID() {
		t.Errorf("device connections %v, want only the new connection", ids)
	}
}

// Control: a connection that read recently is alive and stays primary when a
// second connection arrives.
func TestNewConnectionKeepsLiveConnections(t *testing.T) {
	wcfg, _ := newDefaultCfgWrapper(t)
	m := setupModel(t, wcfg)
	defer cleanupModel(m)

	old := newFakeConnection(device1, m)
	old.StatisticsReturns(protocol.Statistics{LastReadAt: time.Now().Add(-10 * time.Second)})
	m.AddConnection(old, protocol.Hello{})
	m.promoteConnections()

	fresh := newFakeConnection(device1, m)
	fresh.StatisticsReturns(protocol.Statistics{LastReadAt: time.Now()})
	m.AddConnection(fresh, protocol.Hello{})
	m.promoteConnections()

	if n := old.CloseCallCount(); n != 0 {
		t.Fatalf("live connection closed %d times on a new connection", n)
	}
	m.mut.RLock()
	primary := m.promotedConnID[device1]
	m.mut.RUnlock()
	if primary != old.ConnectionID() {
		t.Errorf("promoted connection %q, want the existing live connection %q", primary, old.ConnectionID())
	}
}

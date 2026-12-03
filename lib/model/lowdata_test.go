// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"context"
	"crypto/sha256"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/syncthing/syncthing/lib/netcost"
	"github.com/syncthing/syncthing/lib/protocol"
)

// On a costly network (phone hotspot, Low Data Mode) a block request from
// a peer over a non-LAN connection is answered at once with a deferral and
// its reason, instead of sending the data. A LAN peer is still served.
// Index exchange is untouched (not a Request).
func TestLowDataServeDefersNonLANRequests(t *testing.T) {
	wrapper, fcfg := newDefaultCfgWrapper(t)
	ffs := fcfg.Filesystem()
	m := setupModel(t, wrapper)
	defer cleanupModel(m)
	mon := new(netcost.Monitor)
	m.netCost = mon

	fd, err := ffs.Create("foo")
	must(t, err)
	_, err = fd.Write([]byte("foobar"))
	must(t, err)
	fd.Close()
	m.ScanFolder("default")
	hash := sha256.Sum256([]byte("foobar"))
	req := func(conn protocol.Connection) error {
		res, err := m.Request(conn, &protocol.Request{Folder: "default", Name: "foo", Size: 6, Hash: hash[:]})
		if res != nil {
			res.Close()
		}
		return err
	}

	wan := newFakeConnection(device1, m)
	wan.IsLocalReturns(false)
	lan := newFakeConnection(device1, m)
	lan.IsLocalReturns(true)

	if err := req(wan); err != nil {
		t.Fatalf("cheap network: request refused: %v", err)
	}

	mon.Set(netcost.State{Expensive: true})
	err = req(wan)
	de, ok := errors.AsType[*protocol.DeferredError](err)
	if !ok {
		t.Fatalf("costly network: a non-LAN block request got %v, want a deferral", err)
	}
	if de.Reason != "expensive" {
		t.Fatalf("deferral reason %q, want %q", de.Reason, "expensive")
	}
	if err := req(lan); err != nil {
		t.Fatalf("costly network: a LAN request was refused: %v", err)
	}

	mon.Set(netcost.State{})
	if err := req(wan); err != nil {
		t.Fatalf("cheap again: request refused: %v", err)
	}
}

// A peer that defers our block requests is not a failure: the file is held
// without a failed item and without the retry cooldown, nothing more is
// asked of that peer, and the file is pulled as soon as the peer announces
// itself again with a ClusterConfig. Before, the deferral read as a
// generic error: "Failed to sync" per file, and pull backoff doubling up to
// an hour, so yarlung could sit idle long after the Mac was back on WiFi.
func TestLowDataPullHoldsDeferredSourceAndResumes(t *testing.T) {
	m, f, conn, _ := retryPeerFixture(t)
	conn.addFile("big", 0o644, protocol.FileInfoTypeFile, []byte("bulk data"))
	retryPeerIndex(t, m, f, conn)

	var asked atomic.Int64
	deferring := true
	conn.RequestCalls(func(_ context.Context, req *protocol.Request) ([]byte, error) {
		asked.Add(1)
		if deferring {
			return nil, &protocol.DeferredError{Reason: "expensive"}
		}
		return conn.fileData[req.Name][req.Offset : req.Offset+int64(req.Size)], nil
	})

	success, err := f.folder.pull(t.Context())
	must(t, err)
	if success {
		t.Fatal("pull reported success with the file still needed")
	}
	if errs := f.Errors(); len(errs) != 0 {
		t.Fatalf("a deferred file became a failed item: %v", errs)
	}
	if s := f.RetryStatus(); s.actualFailures != 0 || len(f.retry.entries) != 0 {
		t.Fatalf("a deferred file was counted as a failure: %+v, %d cooldown entries", s, len(f.retry.entries))
	}
	first := asked.Load()
	if first == 0 {
		t.Fatal("the peer was never asked")
	}

	// Pulls before the peer announces itself do not ask it again, and a
	// retry pull that only holds files does not back the folder off.
	pause := f.pullPause
	must(t, f.serviceRetryPull(t.Context()))
	if n := asked.Load(); n != first {
		t.Fatalf("the deferring peer was asked %d more times before announcing itself", n-first)
	}
	if f.pullPause != pause {
		t.Fatalf("holding files backed the folder off: pause %v, was %v", f.pullPause, pause)
	}
	if errs := f.Errors(); len(errs) != 0 {
		t.Fatalf("a deferred file became a failed item on retry: %v", errs)
	}

	// The peer's network became cheap: it sends a ClusterConfig.
	deferring = false
	m.lowDataPeerAnnounced(device1)
	success, err = f.pull(t.Context())
	must(t, err)
	if !success {
		t.Fatalf("pull after the peer resumed: success=%v errors=%v", success, f.Errors())
	}
	data, err := f.mtimefs.Open("big")
	must(t, err)
	data.Close()
}

// A deferral answered to a request sent before the peer's latest
// ClusterConfig is stale: the peer has resumed since, so it stays a
// source.
func TestLowDataStaleDeferralIgnored(t *testing.T) {
	d := newLowData()
	gen := d.peerGen(device1)
	d.peerAnnounced(device1)
	if d.markDeferred(device1, gen, "expensive") || d.isDeferred(device1) {
		t.Fatal("a deferral older than the peer's last ClusterConfig was recorded")
	}
	gen = d.peerGen(device1)
	if !d.markDeferred(device1, gen, "expensive") || !d.isDeferred(device1) {
		t.Fatal("a current deferral was not recorded")
	}
}

// While this machine's network is costly it does not pull blocks from
// peers reached over non-LAN connections; files wait without errors.
func TestLowDataPullWaitsOnCostlyLocalNetwork(t *testing.T) {
	m, f, conn, _ := retryPeerFixture(t)
	mon := new(netcost.Monitor)
	m.netCost = mon
	conn.IsLocalReturns(false)
	conn.addFile("big", 0o644, protocol.FileInfoTypeFile, []byte("bulk data"))
	retryPeerIndex(t, m, f, conn)
	var asked atomic.Int64
	conn.RequestCalls(func(_ context.Context, req *protocol.Request) ([]byte, error) {
		asked.Add(1)
		return conn.fileData[req.Name][req.Offset : req.Offset+int64(req.Size)], nil
	})

	mon.Set(netcost.State{Constrained: true})
	success, err := f.pull(t.Context())
	must(t, err)
	if success || asked.Load() != 0 {
		t.Fatalf("costly network: success=%v, asked a non-LAN peer %d times", success, asked.Load())
	}
	if errs := f.Errors(); len(errs) != 0 {
		t.Fatalf("waiting files became failed items: %v", errs)
	}

	mon.Set(netcost.State{})
	deadline := time.Now().Add(5 * time.Second)
	for {
		success, err = f.pull(t.Context())
		must(t, err)
		if success || time.Now().After(deadline) {
			break
		}
	}
	if !success || asked.Load() == 0 {
		t.Fatalf("cheap network: success=%v asked=%d errors=%v", success, asked.Load(), f.Errors())
	}
}

// A peer that deferred our requests and then dropped its connections (a
// hotspot's read timeouts) still waits for a cheap network: its files are
// held, not failed as "no connected device has the required version of
// this file", and the folder does not back off. On 2026-12-04 yarlung
// logged 2,822 such failures and its pull pause doubled from 1m to 1h5m
// while the Mac was on a costly network. The next ClusterConfig from the
// peer clears the deferral and the file is pulled.
func TestLowDataDeferringPeerDisconnectHolds(t *testing.T) {
	m, f, conn, _ := retryPeerFixture(t)
	m.mut.Lock()
	m.closed[conn.ConnectionID()] = make(chan struct{})
	m.mut.Unlock()
	conn.addFile("big", 0o644, protocol.FileInfoTypeFile, []byte("bulk data"))
	retryPeerIndex(t, m, f, conn)

	deferring := true
	conn.RequestCalls(func(_ context.Context, req *protocol.Request) ([]byte, error) {
		if deferring {
			return nil, &protocol.DeferredError{Reason: "expensive"}
		}
		return conn.fileData[req.Name][req.Offset : req.Offset+int64(req.Size)], nil
	})
	_, err := f.folder.pull(t.Context())
	must(t, err)
	if !m.lowData.isDeferred(device1) {
		t.Fatal("fixture broken: the peer's deferral was not recorded")
	}

	// The peer's only connection drops while its network is still costly.
	m.Closed(conn, errors.New("read timeout"))

	pause := f.pullPause
	must(t, f.serviceRetryPull(t.Context()))
	if errs := f.Errors(); len(errs) != 0 {
		t.Fatalf("a file held for a deferring peer failed once the peer disconnected: %v", errs)
	}
	if f.pullPause != pause {
		t.Fatalf("a disconnected deferring peer backed the folder off: pause %v, was %v", f.pullPause, pause)
	}
	if held, pure := f.LowDataHold(); held == 0 || !pure {
		t.Fatalf("held=%d pure=%v, want the file held", held, pure)
	}

	// The peer reconnects on a cheap network: its ClusterConfig clears the
	// deferral and the file is pulled.
	deferring = false
	m.mut.Lock()
	id := conn.ConnectionID()
	m.connections[id] = conn
	m.deviceConnIDs[device1] = []string{id}
	m.remoteFolderStates[device1] = map[string]remoteFolderState{f.folderID: remoteFolderValid}
	m.deviceDownloads[device1] = newDeviceDownloadState()
	m.mut.Unlock()
	m.lowDataPeerAnnounced(device1)
	success, err := f.folder.pull(t.Context())
	must(t, err)
	if !success {
		t.Fatalf("pull after the peer reconnected: success=%v errors=%v", success, f.Errors())
	}
}

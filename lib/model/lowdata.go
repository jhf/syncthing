// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"errors"
	"fmt"
	"log/slog"
	"sync"

	"github.com/syncthing/syncthing/lib/netcost"
	"github.com/syncthing/syncthing/lib/protocol"
)

// Low-data deferral. While this machine's network costs data (macOS marks
// it expensive, e.g. a phone hotspot, or the user turned on Low Data Mode),
// bulk block transfers over non-LAN connections wait and index exchange
// continues:
//
//   - serving: a block request from a peer over a non-LAN connection is
//     answered at once with protocol.DeferredError carrying the reason, so
//     the peer stops asking instead of counting a failure;
//   - pulling: devices reached only over non-LAN connections are not used
//     as block sources, and a file with no other source is held without an
//     error and without a retry timer;
//   - a peer that deferred our requests is not asked again until its next
//     ClusterConfig, which it sends when its network becomes cheap (and on
//     every new connection). A disconnect does not clear the deferral: a
//     hotspot drops connections by read timeout while it is still costly,
//     and a file whose only source is such a peer is held, not failed as
//     errNotAvailable.

// errLowDataHeld holds a file whose only sources are deferred: not a pull
// failure, retried when a source resumes.
var errLowDataHeld = fmt.Errorf("%w: waiting for a source on a cheap network", protocol.ErrDeferred)

type lowData struct {
	mu sync.Mutex
	// peers that deferred our block requests, with their reason
	deferredBy map[protocol.DeviceID]string
	// per-device ClusterConfig generation: a deferral answered to a request
	// sent before the peer's latest ClusterConfig is stale and ignored
	gen map[protocol.DeviceID]uint64
	// devices told we defer during the current costly period (logged once)
	servingLogged map[protocol.DeviceID]bool
}

func newLowData() *lowData {
	return &lowData{
		deferredBy:    make(map[protocol.DeviceID]string),
		gen:           make(map[protocol.DeviceID]uint64),
		servingLogged: make(map[protocol.DeviceID]bool),
	}
}

// peerGen returns the device's ClusterConfig generation, to pass to
// markDeferred for a request sent now.
func (d *lowData) peerGen(dev protocol.DeviceID) uint64 {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.gen[dev]
}

// markDeferred records that dev deferred a request sent at generation gen.
// It reports whether this starts a deferral (for logging).
func (d *lowData) markDeferred(dev protocol.DeviceID, gen uint64, reason string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.gen[dev] != gen {
		return false // the peer announced itself since the request was sent
	}
	_, was := d.deferredBy[dev]
	d.deferredBy[dev] = reason
	return !was
}

// peerAnnounced clears dev's deferral on a ClusterConfig or a closed
// device and reports whether one was cleared.
func (d *lowData) peerAnnounced(dev protocol.DeviceID) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.gen[dev]++
	_, was := d.deferredBy[dev]
	delete(d.deferredBy, dev)
	return was
}

func (d *lowData) isDeferred(dev protocol.DeviceID) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	_, ok := d.deferredBy[dev]
	return ok
}

// servingDeferred reports whether dev has not yet been logged as deferred
// in this costly period, and marks it.
func (d *lowData) servingDeferred(dev protocol.DeviceID) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.servingLogged[dev] {
		return false
	}
	d.servingLogged[dev] = true
	return true
}

func (d *lowData) resetServing() {
	d.mu.Lock()
	clear(d.servingLogged)
	d.mu.Unlock()
}

// lowDataServe returns a DeferredError when a block request from conn must
// wait for a cheap network: the local network is costly and conn is not a
// LAN connection.
func (m *model) lowDataServe(conn protocol.Connection) error {
	s := m.netCost.Current()
	if !s.Costly() || conn.IsLocal() {
		return nil
	}
	if m.lowData.servingDeferred(conn.DeviceID()) {
		slog.Info("Deferring block requests until the network is cheap", conn.DeviceID().LogAttr(), slog.String("reason", s.Reason()))
	}
	return &protocol.DeferredError{Reason: s.Reason()}
}

// lowDataSources drops the block sources that must not be asked now: peers
// that deferred our requests, and, while the local network is costly,
// devices with a non-LAN connection. held reports whether any were dropped.
func (m *model) lowDataSources(cands []Availability) (kept []Availability, held bool) {
	costly := m.netCost.Current().Costly()
	m.mut.RLock()
	defer m.mut.RUnlock()
	kept = cands[:0:0]
	for _, c := range cands {
		if m.lowData.isDeferred(c.ID) || costly && !m.onlyLANRLocked(c.ID) {
			held = true
			continue
		}
		kept = append(kept, c)
	}
	return kept, held
}

func (m *model) onlyLANRLocked(dev protocol.DeviceID) bool {
	ids := m.deviceConnIDs[dev]
	for _, id := range ids {
		if c, ok := m.connections[id]; !ok || !c.IsLocal() {
			return false
		}
	}
	return len(ids) > 0
}

// lowDataDeferredReply records a deferral answered by dev to a request sent
// at generation gen.
func (m *model) lowDataDeferredReply(dev protocol.DeviceID, gen uint64, err error) {
	reason := ""
	if de, ok := errors.AsType[*protocol.DeferredError](err); ok {
		reason = de.Reason
	}
	if m.lowData.markDeferred(dev, gen, reason) {
		slog.Info("Peer deferred block requests; waiting for it to announce a cheap network", dev.LogAttr(), slog.String("reason", reason))
	}
}

// lowDataPeerAnnounced runs on a ClusterConfig from dev: a deferring peer
// becomes a source again, and the folders pull what was held.
func (m *model) lowDataPeerAnnounced(dev protocol.DeviceID) {
	if !m.lowData.peerAnnounced(dev) {
		return
	}
	slog.Info("Peer resumed serving blocks", dev.LogAttr())
	m.schedulePullAll()
}

// netCostChanged runs on each change of the local network cost, on the
// OS monitor's goroutine, so the work runs on its own. On a cheap network
// it tells every peer (a ClusterConfig clears their deferral) and pulls
// what was held here.
func (m *model) netCostChanged(netcost.State) {
	go m.applyNetCost()
}

func (m *model) applyNetCost() {
	s := m.netCost.Current() // the latest, whatever order the goroutines run in
	if s.Costly() {
		slog.Info("Network is costly; block transfers over non-LAN connections wait", slog.String("reason", s.Reason()))
		return
	}
	slog.Info("Network is cheap; block transfers resume")
	m.lowData.resetServing()
	m.mut.RLock()
	devs := make([]protocol.DeviceID, 0, len(m.deviceConnIDs))
	for dev := range m.deviceConnIDs {
		devs = append(devs, dev)
	}
	m.mut.RUnlock()
	m.sendClusterConfig(devs)
	m.schedulePullAll()
}

func (m *model) schedulePullAll() {
	_ = m.folderRunners.Each(func(_ string, r service) error {
		r.SchedulePull()
		return nil
	})
}

// LowDataHold reports how many files the last pull held for a cheap
// network, and whether they were all it left undone.
func (f *sendReceiveFolder) LowDataHold() (held int64, pure bool) {
	return f.lowDataHeld.Load(), f.lowDataPure.Load()
}

// lowDataPureHold is true when the folder's last pull left nothing undone
// but files held for a cheap network: a wait, not a failure.
func (f *folder) lowDataPureHold() (int64, bool) {
	h, ok := f.puller.(interface{ LowDataHold() (int64, bool) })
	if !ok {
		return 0, false
	}
	return h.LowDataHold()
}

// lowDataHeldFile reports whether a file with no connected source waits for
// a peer that deferred our requests: a device that has it announced a
// costly network and has not announced a cheap one since, whether or not
// it is connected now.
func (m *model) lowDataHeldFile(folder, name string) bool {
	devs, err := m.sdb.GetGlobalAvailability(folder, name)
	if err != nil {
		return false
	}
	for _, dev := range devs {
		if m.lowData.isDeferred(dev) {
			return true
		}
	}
	return false
}

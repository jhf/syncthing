// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

//go:build darwin && cgo && !ios

package netcost

/*
#cgo LDFLAGS: -framework Network
#include <Network/Network.h>
#include <dispatch/dispatch.h>

extern void goNetcostUpdate(int expensive, int constrained);

static void netcostStart(void) {
	nw_path_monitor_t m = nw_path_monitor_create();
	nw_path_monitor_set_queue(m, dispatch_queue_create("syncthing.netcost", DISPATCH_QUEUE_SERIAL));
	nw_path_monitor_set_update_handler(m, ^(nw_path_t p) {
		goNetcostUpdate(nw_path_is_expensive(p), nw_path_is_constrained(p));
	});
	nw_path_monitor_start(m);
}
*/
import "C"

import "sync"

var startOnce sync.Once

// Start begins feeding Default from the OS path monitor. The monitor lives
// for the process; its serial dispatch queue delivers changes in order.
func Start() {
	startOnce.Do(func() { C.netcostStart() })
}

//export goNetcostUpdate
func goNetcostUpdate(expensive, constrained C.int) {
	Default.Set(State{Expensive: expensive != 0, Constrained: constrained != 0})
}

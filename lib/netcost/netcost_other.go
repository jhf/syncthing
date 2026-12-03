// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

//go:build !darwin || !cgo || ios

package netcost

// Start does nothing where the OS does not report network cost: the
// network stays cheap.
func Start() {}

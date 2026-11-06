// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at http://mozilla.org/MPL/2.0/.

//go:build !linux

package sqlite

// threadIO has no per-thread storage counters outside Linux.
type threadIO struct{}

func sampleThreadIO() threadIO { return threadIO{} }

func (threadIO) sub(threadIO) string { return "" }

func (threadIO) readPages(threadIO, string) string { return "" }

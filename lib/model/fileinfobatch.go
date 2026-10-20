// Copyright (C) 2021 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"github.com/syncthing/syncthing/lib/protocol"
)

// How many files & blocks to send in each Index/IndexUpdate message.
const (
	MaxBatchSizeFiles  = 1000
	MaxBatchSizeBlocks = 5000
)

// How many pulled files the dbUpdater accumulates before committing. Larger
// than the wire batch: measured on the HDD receiver (2026-10-20, batch of
// 3000 x 20 KiB files), WAL growth was 134 MiB / 3000 files = 45 KiB per
// file against a 20 KiB payload — each small commit rewrites the same hot
// index leaf pages at 4 KiB granularity, so commit cadence, not row size,
// dominates the WAL. Quadrupling the batch amortizes those page writes.
// Memory cost is ~4 MiB of FileInfos; crash rework is bounded by the batch
// plus the flush interval. These caps do not affect the wire.
const (
	dbUpdateBatchSizeFiles  = 4000
	dbUpdateBatchSizeBlocks = 20000
)

// FileInfoBatch is a utility to do file operations on the database in suitably
// sized batches.
type FileInfoBatch struct {
	infos     []protocol.FileInfo
	nblocks   int
	maxFiles  int
	maxBlocks int
	flushFn   func([]protocol.FileInfo) error
	error     error
}

// NewFileInfoBatch returns a new FileInfoBatch that calls fn when it's time
// to flush. Errors from the flush function are considered non-recoverable;
// once an error is returned the flush function wil not be called again, and
// any further calls to Flush will return the same error (unless Reset is
// called).
func NewFileInfoBatch(fn func([]protocol.FileInfo) error) *FileInfoBatch {
	return NewFileInfoBatchSized(MaxBatchSizeFiles, MaxBatchSizeBlocks, fn)
}

// NewFileInfoBatchSized is NewFileInfoBatch with explicit flush thresholds.
func NewFileInfoBatchSized(maxFiles, maxBlocks int, fn func([]protocol.FileInfo) error) *FileInfoBatch {
	return &FileInfoBatch{maxFiles: maxFiles, maxBlocks: maxBlocks, flushFn: fn}
}

func (b *FileInfoBatch) SetFlushFunc(fn func([]protocol.FileInfo) error) {
	b.flushFn = fn
}

func (b *FileInfoBatch) Append(f protocol.FileInfo) {
	if b.error != nil {
		panic("bug: calling append on a failed batch")
	}
	if b.infos == nil {
		b.infos = make([]protocol.FileInfo, 0, min(b.maxFiles, 256))
	}
	b.infos = append(b.infos, f)
	b.nblocks += len(f.Blocks)
}

func (b *FileInfoBatch) Full() bool {
	return len(b.infos) >= b.maxFiles || b.nblocks >= b.maxBlocks
}

// Len is the number of files waiting to be flushed.
func (b *FileInfoBatch) Len() int { return len(b.infos) }

func (b *FileInfoBatch) FlushIfFull() error {
	if b.error != nil {
		return b.error
	}
	if b.Full() {
		return b.Flush()
	}
	return nil
}

func (b *FileInfoBatch) Flush() error {
	if b.error != nil {
		return b.error
	}
	if len(b.infos) == 0 {
		return nil
	}
	if err := b.flushFn(b.infos); err != nil {
		b.error = err
		return err
	}
	b.Reset()
	return nil
}

func (b *FileInfoBatch) Reset() {
	b.infos = nil
	b.error = nil
	b.nblocks = 0
}

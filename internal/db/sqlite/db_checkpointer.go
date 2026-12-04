// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package sqlite

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/syncthing/syncthing/internal/slogutil"
)

// WAL checkpointer. Every checkpoint of a published baseDB runs here: one
// goroutine, its own pool connection, never under updateLock.
//
// A checkpoint's cost is its fsyncs. Traced on yarlung 2026-12-03 (bpftrace
// on sqlite3WalCheckpoint, pwrites=0 throughout): explicit PASSIVE
// checkpoints up to 17.7 s, 17.2 s of it fsync; SQLite's autocheckpoint
// inside a COMMIT 26.9 s, 26.8 s fsync. Both ran under updateLock: the
// periodic one inside Update, tidy's as a locked step, the autocheckpoint
// inside whichever writer's COMMIT crossed the threshold (a retired-GC hold
// of 34.5 s was 347 ms of batch work plus such a COMMIT). Every writer
// queued behind them.
//
// A PASSIVE checkpoint does not need the write lock. It takes SQLite's
// checkpoint lock, not the WAL write lock, copies only frames no reader
// pins and never waits (measured on the Mac: PASSIVE over 100,446 frames on
// another connection took ~1 s while a writer with busy_timeout=0 committed
// 32,822 times with 0 errors, worst commit 20.7 ms). So:
//
//   - wal_autocheckpoint is 0 on every connection: no COMMIT checkpoints.
//   - After each write-lock release the checkpointer is poked. It reads the
//     WAL backlog (frames not yet backfilled) from the shm header and runs
//     PASSIVE once the backlog reaches the threshold the autocheckpoint
//     used (walAutocheckpointPagesFor: 128 MiB NOCOW, 1 GiB CoW).
//   - Update's periodic checkpoint and tidy's request a checkpoint here
//     regardless of the threshold, as they ran before, without the lock.
//
// A PASSIVE that falls short of the WAL end because a reader pins it hands
// over to the WAL backstop (db_walbackstop.go) once the WAL is past
// walBackstopBytes, as before.
type walCheckpointer struct {
	mu      sync.Mutex
	started bool          // guarded by mu
	closed  bool          // guarded by mu
	cancel  func()        // guarded by mu
	done    chan struct{} // guarded by mu; closed when the goroutine exits

	kick      chan struct{} // capacity 1: pending pokes coalesce
	forced    atomic.Bool   // a requester wants a checkpoint regardless of the threshold
	threshold uint32        // backlog frames that trigger a checkpoint; set at open
	lastMx    uint32        // goroutine only: WAL end at the last incomplete attempt
}

// requestCheckpoint pokes the checkpointer, starting it on first use. It
// never blocks. force asks for a checkpoint even below the threshold.
func (s *baseDB) requestCheckpoint(force bool) {
	c := &s.checkpointer
	if force {
		c.forced.Store(true)
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	if !c.started {
		c.started = true
		ctx, cancel := context.WithCancel(context.Background())
		c.cancel = cancel
		c.done = make(chan struct{})
		c.kick = make(chan struct{}, 1)
		go s.runCheckpointer(ctx, c.kick, c.done)
	}
	kick := c.kick
	c.mu.Unlock()
	select {
	case kick <- struct{}{}:
	default:
	}
}

// stopCheckpointer interrupts a running checkpoint and waits for the
// goroutine to exit. Later requests are ignored.
func (s *baseDB) stopCheckpointer() {
	c := &s.checkpointer
	c.mu.Lock()
	c.closed = true
	started, cancel, done := c.started, c.cancel, c.done
	c.mu.Unlock()
	if started {
		cancel()
		<-done
	}
}

func (s *baseDB) runCheckpointer(ctx context.Context, kick <-chan struct{}, done chan<- struct{}) {
	defer close(done)
	c := &s.checkpointer
	for {
		select {
		case <-ctx.Done():
			return
		case <-kick:
		}
		force := c.forced.Swap(false)
		backlog, mx, ok := walBacklog(s.path)
		if !ok {
			continue // not in WAL mode, or no shm yet
		}
		if !force && (backlog < c.threshold || mx == c.lastMx) {
			// Under the threshold, or nothing written since an attempt
			// that a reader stopped short: that attempt would repeat.
			continue
		}
		complete := s.checkpointPassive(ctx, force, backlog)
		if complete {
			c.lastMx = 0
		} else {
			c.lastMx = mx
		}
		// Also after a complete checkpoint: it empties the backlog but not
		// the file. SQLite rewinds the WAL only at a write with no reader
		// on it, and truncates it only on a connection with a
		// journal_size_limit; under steady reads neither happens (yarlung
		// dev.211, 2026-12-04: four complete checkpoints 22:47 to 23:48,
		// no rewind, WAL file 505,903,072 bytes). The backstop only stats
		// the file below its limit.
		s.maybeStartWALBackstop()
	}
}

// checkpointPassive runs one PASSIVE checkpoint on its own connection and
// reports whether it reached the end of the WAL.
func (s *baseDB) checkpointPassive(ctx context.Context, forced bool, backlog uint32) bool {
	conn, err := s.sql.Conn(ctx)
	if err != nil {
		slog.Debug("Checkpoint connection error", slog.String("db", s.baseName), slogutil.Error(err))
		return false
	}
	defer conn.Close()
	// Connection-local: a WAL reset by this connection is truncated to 8 MiB.
	if _, err := conn.ExecContext(ctx, `PRAGMA journal_size_limit = 8388608`); err != nil {
		slog.Debug("PRAGMA journal_size_limit error", slog.String("db", s.baseName), slogutil.Error(err))
	}
	start := time.Now()
	var res, logPages, moved int
	if err := conn.QueryRowContext(ctx, `PRAGMA wal_checkpoint(PASSIVE)`).Scan(&res, &logPages, &moved); err != nil {
		slog.Debug("Checkpoint error", slog.String("db", s.baseName), slogutil.Error(err))
		return false
	}
	took := time.Since(start)
	attrs := []any{slog.String("db", s.baseName), slog.Bool("forced", forced), slog.Uint64("backlogFrames", uint64(backlog)),
		slog.Int("res", res), slog.Int("walFrames", logPages), slog.Int("checkpointedFrames", moved), slog.Duration("took", took)}
	if took > gcLiveHoldTarget {
		// The same bar as a reported write-lock hold: this time would have
		// been a hold before the checkpointer.
		slog.Info("WAL checkpoint without the write lock", attrs...)
	} else {
		slog.Debug("WAL checkpoint without the write lock", attrs...)
	}
	return res == 0 && moved == logPages
}

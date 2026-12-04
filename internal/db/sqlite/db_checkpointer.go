// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package sqlite

import (
	"context"
	"database/sql"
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
// Copying the frames is not enough: the WAL file is only reused from its
// start ("rewound") at the first write transaction that finds every frame
// copied (nBackfill == mxFrame) and no reader in read slots 1..4
// (walRestartLog). Without the lock a pass races the writers and ends behind
// the WAL end, so with steady writes that moment never comes (yarlung
// dev.211/212: complete to frame 111,244 at 2026-12-05 07:15:24, 143,211
// frames and no rewind since 00:22 by 15:14). Each checkpoint is therefore
// a cycle (checkpointCycle) that converges instead of a single pass:
//
//  1. Lock-free PASSIVE passes back to back; each copies only what arrived
//     during the previous one, so the remainder shrinks.
//  2. One PASSIVE under updateLock, which ends at the WAL end because
//     nothing can append, but only right after a lock-free pass that itself
//     finished within the lock bound. A checkpoint's time is its fsyncs, and
//     an fsync's time is the disk's current load, not the frame count:
//     dev.213's frame budget let a lock step with no fresh pass before it
//     hold the lock 1m11.4 s on yarlung (2026-12-05 16:49:55, during the
//     post-restart diff of 4,336 paths). The pass just before is the
//     measurement: it copied what arrived during the pass before it and
//     synced, under the disk's load of this moment. A pass that ends short
//     of the WAL end does not sync the database file in SQLite, so the
//     checkpointer syncs it after the pass and counts that in the pass
//     (db_dbsync.go): otherwise the lock step, which reaches the end,
//     paid the writeback of every pass before it (yarlung up to 37.5 s
//     after a 233 ms pass). The bound starts at the hold target
//     (gcLiveHoldTarget, 250 ms), shrinks in proportion when a lock step
//     overshoots it, and doubles back toward the target with every
//     rewound cycle.
//     The lock step is skipped when the wait for the lock itself exceeded
//     the bound: the pass no longer measures the moment the step would run
//     in (yarlung 2026-12-06 21:39:04: a 103 µs pass, then 1m32.1 s waiting
//     for the lock behind an Update, then a hold of 1.82 s).
//  3. A pass that leaves at least as much as the previous one means writes
//     outrun the passes: the cycle stops. A pass that copies nothing while
//     frames remain means a reader pins the WAL (PASSIVE copies only up
//     to the oldest reader's snapshot). A lock step cannot help, since it
//     stops writers, not readers, so the cycle stops as pinned without the
//     lock step or the wait for a rewind. While the pin lasts, the next
//     try waits as long as it has lasted so far (tries at doubling ages);
//     a pin logs at INFO when it starts and when it ends. yarlung
//     2026-12-07 19:02:53 to 20:05:59: a full scan's index sweep held one
//     read open for an hour, and the cycle ran 13,567 lock steps that
//     copied nothing, one every 253 ms, each logged at INFO.
//  4. The salt in the -shm header tells whether the WAL rewound. If not,
//     another cycle runs after a pause as long as this one took, also
//     under the threshold, so the checkpointer takes at most about half the
//     disk time and the first calm moment ends it. A rewind seen at any
//     later poke counts as well: the cycle waits only one hold target for
//     the write that rewinds, and on yarlung 2 of 327 cycles saw it there
//     while the WAL rewound before 10 (2026-12-06), so the bound, relaxed
//     only on those 2, stayed at 579 µs.
//
// The WAL backstop (db_walbackstop.go) stays as the last resort past
// walBackstopBytes: armed after every cycle, it waits for a reader gap and
// TRUNCATEs under the lock.
type walCheckpointer struct {
	mu      sync.Mutex
	started bool          // guarded by mu
	closed  bool          // guarded by mu
	cancel  func()        // guarded by mu
	done    chan struct{} // guarded by mu; closed when the goroutine exits

	kick      chan struct{} // capacity 1: pending pokes coalesce
	forced    atomic.Bool   // a requester wants a checkpoint regardless of the threshold
	threshold uint32        // backlog frames that trigger a checkpoint; set at open
	lockStep  atomic.Bool   // a cycle's final step holds updateLock (tests)

	// Goroutine only.
	lockBound    atomic.Int64 // ns; a lock step needs a pass at most this long just before it; 0: gcLiveHoldTarget (atomic for tests)
	retry        bool         // the last cycle ended without a rewind
	retrySalt    uint32       // WAL salt at the last cycle or poke: a rewind since changes it
	saltKnown    bool         // retrySalt was read from this WAL
	retryAfter   time.Time    // earliest next cycle after one without a rewind
	pinnedSince  time.Time    // the first cycle of the current pin; zero: not pinned
	pinnedCycles int          // cycles of the current pin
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
		backfill, mx, salt, ok := walHeader(s.path)
		if !ok {
			continue // not in WAL mode, or no shm yet
		}
		if !c.saltKnown {
			c.retrySalt, c.saltKnown = salt, true // the first salt seen is no rewind
		}
		if salt != c.retrySalt {
			// Rewound since the last cycle or poke: a write found it caught
			// up after the cycle stopped waiting for one.
			c.retry = false
			c.retrySalt = salt
			c.relaxLockBound()
		}
		if !c.pinnedSince.IsZero() && time.Now().Before(c.retryAfter) {
			// A reader pins the WAL; no trigger can help until it ends. A
			// forced request stays pending for the next try.
			continue
		}
		force := c.forced.Swap(false)
		backlog := mx - min(backfill, mx)
		switch {
		case force, backlog >= c.threshold:
			// Due: a requested checkpoint or the size threshold.
		case c.retry && backlog > 0 && time.Now().After(c.retryAfter):
			// The last cycle ended without a rewind and none came since.
		default:
			continue
		}
		s.checkpointCycle(ctx, force)
		s.maybeStartWALBackstop()
	}
}

// checkpointCycle runs lock-free PASSIVE passes until the remainder fits
// the learned lock budget, then one PASSIVE under updateLock, and reports
// whether the WAL rewound. Never blocks a writer longer than the lock step.
func (s *baseDB) checkpointCycle(ctx context.Context, forced bool) {
	c := &s.checkpointer
	t0 := time.Now()
	_, mx0, salt0, _ := walHeader(s.path)
	conn, err := s.sql.Conn(ctx)
	if err != nil {
		slog.Debug("Checkpoint connection error", slog.String("db", s.baseName), slogutil.Error(err))
		return
	}
	defer conn.Close()
	// Connection-local: a WAL rewound by this connection is truncated to 8 MiB.
	if _, err := conn.ExecContext(ctx, `PRAGMA journal_size_limit = 8388608`); err != nil {
		slog.Debug("PRAGMA journal_size_limit error", slog.String("db", s.baseName), slogutil.Error(err))
	}

	// A short pass leaves the database file unsynced (db_dbsync.go); the
	// checkpointer syncs it as SQLite's checkpoint would.
	dbSyncs, dbSyncFull, err := dbSyncMode(ctx, conn)
	if err != nil {
		slog.Debug("Checkpoint sync mode error", slog.String("db", s.baseName), slogutil.Error(err))
	}

	var (
		passes     int
		remainders []uint32
		lastPass   time.Duration
		lockHeld   time.Duration
		lockWait   time.Duration
		outcome    string
		copied     int64
		syncs      int
		syncTime   time.Duration
	)
	prevRemain := uint32(1<<32 - 1)
	for {
		if ctx.Err() != nil {
			return
		}
		backfill, mx, salt, ok := walHeader(s.path)
		if !ok {
			return
		}
		remain := mx - min(backfill, mx)
		if remain == 0 {
			outcome = "caught-up"
			break
		}
		if passes > 0 && lastPass <= c.bound() {
			held, waited, err := s.checkpointLocked(ctx, conn, c.bound())
			lockHeld, lockWait = held, waited
			backfillAfter, _, saltAfter, _ := walHeader(s.path)
			copied += framesCopied(backfill, salt, backfillAfter, saltAfter)
			if err != nil {
				outcome = "error"
				break
			}
			if waited > c.bound() {
				outcome = "lock-late"
				break
			}
			c.learnLockBound(held)
			outcome = "lock-step"
			break
		}
		if passes > 0 && remain >= prevRemain {
			// Writes arrive faster than a pass copies them.
			outcome = "outrun"
			break
		}
		prevRemain = remain
		tp := time.Now()
		if err := passive(ctx, conn); err != nil {
			slog.Debug("Checkpoint error", slog.String("db", s.baseName), slogutil.Error(err))
			outcome = "error"
			break
		}
		passes++
		backfillAfter, mxAfter, saltAfter, _ := walHeader(s.path)
		n := framesCopied(backfill, salt, backfillAfter, saltAfter)
		copied += n
		left := mxAfter - min(backfillAfter, mxAfter)
		remainders = append(remainders, left)
		if dbSyncs && n > 0 && left > 0 {
			// Short of the WAL end: SQLite did not sync what this pass
			// wrote. The pass's cost, and so the lock step's gate, includes
			// that sync.
			ts := time.Now()
			if err := checkpointDBSync(s, dbSyncFull); err != nil {
				slog.Debug("Checkpoint database sync error", slog.String("db", s.baseName), slogutil.Error(err))
			} else {
				syncs++
				syncTime += time.Since(ts)
			}
		}
		lastPass = time.Since(tp)
		if saltAfter == salt && n == 0 && left > 0 {
			// Nothing copied, frames left: a reader's snapshot ends the
			// copy where it already stood (or the backstop holds the
			// checkpoint lock; either way a lock step cannot help).
			outcome = "pinned"
			break
		}
	}

	// The rewind happens at the next write transaction; any write after the
	// final step does it. Check on the next poke: the salt changes.
	rewound := false
	if outcome == "caught-up" || outcome == "lock-step" {
		rewound = s.awaitRewind(ctx, salt0)
	}
	took := time.Since(t0)
	_, _, salt1, _ := walHeader(s.path)
	c.retry = !rewound
	c.retrySalt, c.saltKnown = salt1, true
	if rewound {
		c.relaxLockBound()
	}
	c.retryAfter = time.Now().Add(took)
	// A pin is reported when it starts and when it ends; the cycles between
	// log at debug. Each costs a pass of microseconds, so while it lasts the
	// next try waits as long as the pin has lasted so far: tries at doubling
	// ages, and a pin is seen to end at most twice its length after it began.
	var pinnedFor time.Duration
	pinStart, pinEnd := false, false
	pinnedCycles := 0
	if outcome == "pinned" {
		if c.pinnedSince.IsZero() {
			c.pinnedSince, c.pinnedCycles, pinStart = t0, 0, true
		}
		c.pinnedCycles++
		pinnedFor, pinnedCycles = time.Since(c.pinnedSince), c.pinnedCycles
		c.retryAfter = time.Now().Add(max(took, pinnedFor))
	} else if !c.pinnedSince.IsZero() {
		pinnedFor, pinnedCycles, pinEnd = t0.Sub(c.pinnedSince), c.pinnedCycles, true
		c.pinnedSince, c.pinnedCycles = time.Time{}, 0
	}
	attrs := []any{slog.String("db", s.baseName), slog.Bool("forced", forced), slog.Uint64("walFramesBefore", uint64(mx0)),
		slog.Int("passes", passes), slog.Int64("copiedFrames", copied), slog.Any("remainders", remainders), slog.Duration("lastPass", lastPass),
		slog.Int("dbSyncs", syncs), slog.Duration("dbSyncTime", syncTime),
		slog.String("outcome", outcome), slog.Duration("lockWait", lockWait), slog.Duration("lockHeld", lockHeld), slog.Duration("lockBound", c.bound()),
		slog.Bool("rewound", rewound), slog.Duration("pinnedFor", pinnedFor), slog.Int("pinnedCycles", pinnedCycles), slog.Duration("took", took)}
	switch {
	case outcome == "pinned" && !pinStart:
		slog.Debug("WAL checkpoint cycle", attrs...)
	case took > gcLiveHoldTarget || !rewound || pinStart || pinEnd:
		slog.Info("WAL checkpoint cycle", attrs...)
	default:
		slog.Debug("WAL checkpoint cycle", attrs...)
	}
}

// framesCopied is how many frames a checkpoint step copied, from nBackfill
// and the salt before and after it. A rewind in between (salt changed)
// restarts nBackfill at 0, so the step copied the frames after it.
func framesCopied(backfill0, salt0, backfill1, salt1 uint32) int64 {
	if salt1 != salt0 {
		return int64(backfill1)
	}
	return max(int64(backfill1)-int64(backfill0), 0)
}

// passive runs one PASSIVE checkpoint.
func passive(ctx context.Context, conn *sql.Conn) error {
	var res, logPages, moved int
	return conn.QueryRowContext(ctx, `PRAGMA wal_checkpoint(PASSIVE)`).Scan(&res, &logPages, &moved)
}

// checkpointLocked runs the cycle's final PASSIVE under updateLock: no
// writer can append meanwhile, so it ends at the WAL end. Readers still
// may pin frames; PASSIVE never waits for them. When getting the lock took
// longer than bound, it releases the lock at once and checkpoints nothing.
func (s *baseDB) checkpointLocked(ctx context.Context, conn *sql.Conn, bound time.Duration) (held, waited time.Duration, err error) {
	c := &s.checkpointer
	w0 := time.Now()
	s.updateLock.Lock()
	waited = time.Since(w0)
	if waited > bound {
		s.updateLock.Unlock()
		return 0, waited, nil
	}
	c.lockStep.Store(true)
	t0 := time.Now()
	err = passive(ctx, conn)
	held = time.Since(t0)
	c.lockStep.Store(false)
	s.updateLock.Unlock()
	return held, waited, err
}

// bound is the longest lock-free pass after which a lock step may follow.
func (c *walCheckpointer) bound() time.Duration {
	if b := time.Duration(c.lockBound.Load()); b > 0 {
		return b
	}
	return gcLiveHoldTarget
}

// learnLockBound shrinks the bound in proportion when a lock step held the
// lock past the hold target: the pass before it predicted too little.
// Rewound cycles double it back toward the target (checkpointCycle).
func (c *walCheckpointer) learnLockBound(held time.Duration) {
	if held > gcLiveHoldTarget {
		c.lockBound.Store(int64(max(time.Duration(float64(c.bound())*float64(gcLiveHoldTarget)/float64(held)), time.Microsecond)))
	}
}

// relaxLockBound doubles the bound back toward the hold target after a
// rewound cycle: a shrink reflected the disk's load then, not for good.
func (c *walCheckpointer) relaxLockBound() {
	c.lockBound.Store(int64(min(2*c.bound(), gcLiveHoldTarget)))
}

// awaitRewind reports whether the WAL rewound (salt changed) since salt0,
// waiting up to one hold target for the next write transaction to do it.
func (s *baseDB) awaitRewind(ctx context.Context, salt0 uint32) bool {
	deadline := time.Now().Add(gcLiveHoldTarget)
	for {
		if _, _, salt, ok := walHeader(s.path); ok && salt != salt0 {
			return true
		}
		if time.Now().After(deadline) || ctx.Err() != nil {
			return false
		}
		time.Sleep(gcLiveHoldTarget / 10)
	}
}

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
//  2. When the remainder fits the lock budget, one PASSIVE under
//     updateLock: nothing can be appended meanwhile, so it ends at the WAL
//     end. The budget is the frames one hold target (gcLiveHoldTarget, the
//     same 250 ms every bounded lock step uses) can copy: seeded at half
//     what the first lock-free pass copied per hold target, then corrected
//     by every lock step like the retired-GC batch (in proportion to an
//     overshoot, doubled after a step under half the target).
//  3. A pass that leaves at least as much as the previous one means writes
//     outrun the passes; the cycle stops and retries later. Each
//     consecutive cycle that ends without a rewind doubles the remainder
//     the lock step may take (escalation); a rewind resets it. So under
//     steady writes the lock step grows only as far as it must for the
//     cycle to converge, and on a quiet disk it stays at one hold target.
//  4. After the cycle the salt in the -shm header tells whether the WAL
//     rewound. If not (writes outran it, or a reader held a slot at the
//     moment of the next write), another cycle runs after a pause as long
//     as this one took, so the checkpointer takes at most about half the
//     disk time, and only while no rewind has happened since.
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
	lockBudget uint32    // frames the final step may copy under the lock; 0 until seeded
	retry      bool      // the last cycle ended without a rewind
	escalation uint      // consecutive cycles without a rewind: lock budget << escalation
	retrySalt  uint32    // WAL salt then: a rewind since changes it
	retryAfter time.Time // earliest next cycle after one without a rewind
}

// lockBudgetMin is the floor of the learned lock-step budget: one 256 KiB
// batch of 4 KiB pages.
const lockBudgetMin = 64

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
		backfill, mx, salt, ok := walHeader(s.path)
		if !ok {
			continue // not in WAL mode, or no shm yet
		}
		if c.retry && salt != c.retrySalt {
			c.retry = false // rewound since: a later write found it caught up
			c.escalation = 0
		}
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

	var (
		passes     int
		copied     int
		remainders []uint32
		lockHeld   time.Duration
		outcome    string
	)
	prevRemain := uint32(1<<32 - 1)
	for {
		if ctx.Err() != nil {
			return
		}
		backfill, mx, _, ok := walHeader(s.path)
		if !ok {
			return
		}
		remain := mx - min(backfill, mx)
		if remain == 0 {
			outcome = "caught-up"
			break
		}
		if allowed := c.allowedLockFrames(); allowed > 0 && remain <= allowed {
			held, moved, err := s.checkpointLocked(ctx, conn)
			lockHeld, copied = held, copied+moved
			if err != nil {
				outcome = "error"
				break
			}
			c.learnLockBudget(remain, held)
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
		moved, err := passive(ctx, conn)
		if err != nil {
			slog.Debug("Checkpoint error", slog.String("db", s.baseName), slogutil.Error(err))
			outcome = "error"
			break
		}
		passes++
		copied += moved
		if c.lockBudget == 0 && moved > 0 {
			// Seed: half of what this pass copied per hold target.
			perTarget := float64(moved) * float64(gcLiveHoldTarget) / float64(max(time.Since(tp), time.Microsecond))
			c.lockBudget = max(uint32(min(perTarget/2, float64(c.threshold))), lockBudgetMin)
		}
		backfill, mx, _, _ = walHeader(s.path)
		remainders = append(remainders, mx-min(backfill, mx))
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
	c.retrySalt = salt1
	if rewound {
		c.escalation = 0
	} else if c.lockBudget<<c.escalation < c.threshold {
		c.escalation++
	}
	c.retryAfter = time.Now().Add(took)
	attrs := []any{slog.String("db", s.baseName), slog.Bool("forced", forced), slog.Uint64("walFramesBefore", uint64(mx0)),
		slog.Int("passes", passes), slog.Int("copiedFrames", copied), slog.Any("remainders", remainders),
		slog.String("outcome", outcome), slog.Duration("lockHeld", lockHeld), slog.Uint64("lockBudgetFrames", uint64(c.lockBudget)), slog.Uint64("escalation", uint64(c.escalation)),
		slog.Bool("rewound", rewound), slog.Duration("took", took)}
	if took > gcLiveHoldTarget || !rewound {
		slog.Info("WAL checkpoint cycle", attrs...)
	} else {
		slog.Debug("WAL checkpoint cycle", attrs...)
	}
}

// passive runs one PASSIVE checkpoint and returns the frames it copied.
func passive(ctx context.Context, conn *sql.Conn) (int, error) {
	var res, logPages, moved int
	if err := conn.QueryRowContext(ctx, `PRAGMA wal_checkpoint(PASSIVE)`).Scan(&res, &logPages, &moved); err != nil {
		return 0, err
	}
	return moved, nil
}

// checkpointLocked runs the cycle's final PASSIVE under updateLock: no
// writer can append meanwhile, so it ends at the WAL end. Readers still
// may pin frames; PASSIVE never waits for them.
func (s *baseDB) checkpointLocked(ctx context.Context, conn *sql.Conn) (time.Duration, int, error) {
	c := &s.checkpointer
	s.updateLock.Lock()
	c.lockStep.Store(true)
	t0 := time.Now()
	moved, err := passive(ctx, conn)
	held := time.Since(t0)
	c.lockStep.Store(false)
	s.updateLock.Unlock()
	return held, moved, err
}

// allowedLockFrames is the remainder the lock step may take now: the
// learned budget, doubled per consecutive cycle without a rewind, at most
// the checkpoint threshold. 0 until the budget is seeded.
func (c *walCheckpointer) allowedLockFrames() uint32 {
	if c.lockBudget == 0 {
		return 0
	}
	return min(uint64ToU32(uint64(c.lockBudget)<<c.escalation), max(c.threshold, c.lockBudget))
}

func uint64ToU32(v uint64) uint32 {
	if v > 1<<32-1 {
		return 1<<32 - 1
	}
	return uint32(v)
}

// learnLockBudget adapts the frames the lock step may copy to the hold
// target: double after a step under half of it, shrink in proportion to an
// overshoot (the retired-GC batch rule), never below lockBudgetMin.
func (c *walCheckpointer) learnLockBudget(frames uint32, held time.Duration) {
	switch {
	case held > gcLiveHoldTarget:
		c.lockBudget = max(uint32(float64(frames)*float64(gcLiveHoldTarget)/float64(held)), lockBudgetMin)
	case held < gcLiveHoldTarget/2 && frames*2 > c.lockBudget:
		c.lockBudget = min(max(c.lockBudget*2, lockBudgetMin), c.threshold)
	}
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

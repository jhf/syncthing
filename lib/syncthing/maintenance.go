// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package syncthing

import (
	"log/slog"
	"os"
	"path/filepath"
	"time"

	"github.com/syncthing/syncthing/internal/activityhist"
	"github.com/syncthing/syncthing/internal/db/sqlite"
	"github.com/syncthing/syncthing/internal/slogutil"
	"github.com/syncthing/syncthing/lib/locations"
	"github.com/syncthing/syncthing/lib/svcutil"
)

// Cyclical maintenance scheduling.
//
// Expensive database work — currently the db_defrag.go recopy, which
// costs minutes of startup time — should not happen at an arbitrary
// restart. This scheduler watches the clock against the activity
// histogram (internal/activityhist, fed by the log sink): each night, at
// the START of the deepest predicted idle run (minute-of-day precision,
// hour-of-week weighting, weekly decay, deterministic per-day jitter,
// default sleep window 01:00-06:00 until ~7 days of data exist), it
// evaluates the fragmentation gate for every database. If any database
// is due, it arms it via a pending flag file and gracefully restarts
// itself through the standard ExitRestart path — the monitor re-execs,
// the defrag runs in the small hours, and daytime restarts stay fast.
//
// Admission control: a job starts only when the predicted idle run is at
// least durationSafetyFactor times the job's size-scaled duration
// estimate (the job's own per-byte rate EMA times the bytes now due).
// Starting at the run's beginning leaves the whole run available, so a
// 1.5x margin for variation suffices.
// A too-short night is skipped with an INF line rather than spending
// the window on a job that cannot finish.
//
// Static overrides, per fork convention: STMAINTENANCETIME=HH:MM pins a
// fixed daily time (histogram ignored), STDBDEFRAG=0 disables the whole
// mechanism.

const (
	activityHistFile    = "activityhist.json"
	maintenanceLastFile = "maintenance.last"

	// minMaintenanceInterval: evaluate at most once per this period, so a
	// restart inside the window does not retrigger.
	minMaintenanceInterval = 20 * time.Hour

	// durationSafetyFactor: the idle run must fit this many expected
	// durations before we spend it (1.5x margin for variation).
	durationSafetyFactor = 1.5

	maintenanceTick      = time.Minute
	activityHistSaveTick = 5 * time.Minute
)

func (a *App) loadActivityHist() {
	path := filepath.Join(locations.Get(locations.Database), activityHistFile)
	h, err := activityhist.Load(path)
	if err != nil {
		slog.Warn("Activity history unreadable; starting fresh", slogutil.FilePath(path), slogutil.Error(err))
		return
	}
	activityhist.Global.MergeFrom(h)
}

func (a *App) startMaintenanceScheduler() {
	if os.Getenv("STDBDEFRAG") == "0" {
		return
	}
	go a.maintenanceLoop()
}

func (a *App) maintenanceLoop() {
	dir := locations.Get(locations.Database)
	histPath := filepath.Join(dir, activityHistFile)
	tick := time.NewTicker(maintenanceTick)
	defer tick.Stop()
	saveTick := time.NewTicker(activityHistSaveTick)
	defer saveTick.Stop()
	for {
		select {
		case <-a.stopped:
			_ = activityhist.Global.Save(histPath)
			return
		case <-saveTick.C:
			_ = activityhist.Global.Save(histPath)
		case <-tick.C:
			a.maintenanceEval(dir, time.Now())
		}
	}
}

// inMaintenanceWindow reports whether now falls inside tonight's
// maintenance window: [pick, pick + min(runLen, 3h)). A missed window
// (machine off overnight, daytime deploy) waits for tomorrow rather than
// spending daytime minutes on a defrag restart — first-boot on a fresh
// install must NOT fire at 21:15 just because 21:15 is after 03:30
// (observed doing exactly that on dev.137).
func inMaintenanceWindow(now, pick time.Time, runLenMin int) bool {
	if now.Before(pick) {
		return false
	}
	return now.Before(pick.Add(time.Duration(min(runLenMin, 180)) * time.Minute))
}

func (a *App) maintenanceEval(dir string, now time.Time) {
	lastPath := filepath.Join(dir, maintenanceLastFile)
	if fi, err := os.Stat(lastPath); err == nil && now.Sub(fi.ModTime()) < minMaintenanceInterval {
		return
	}

	plan, ok := a.maintenancePlanFor(dir, now)
	if !ok || !inMaintenanceWindow(now, plan.pick, plan.windowMin) {
		return
	}

	// The window is here and the last evaluation is old: evaluate. Mark it
	// even when nothing is due, so the process this evaluation restarts
	// does not evaluate the same window again. Create the file: Chtimes
	// alone fails on a missing file and leaves no mark.
	if fd, err := os.Create(lastPath); err == nil {
		fd.Close() //nolint:errcheck
	}
	_ = os.Chtimes(lastPath, now, now)

	jobs := maintenanceJobsDue(dir, now)
	if len(jobs.defrag) == 0 && len(jobs.analyze) == 0 {
		return
	}
	if plan.fixed && time.Duration(durationSafetyFactor*float64(jobs.expected)) > time.Duration(plan.windowMin)*time.Minute {
		slog.Info("Maintenance skipped: fixed maintenance window too short for database maintenance",
			slog.Int("windowMinutes", plan.windowMin),
			slog.Duration("expectedDuration", jobs.expected),
			slog.Int64("dueBytes", jobs.defragBytes),
			slog.Int64("analyzeBytes", jobs.analyzeBytes),
			slog.Int("databasesDue", len(jobs.defrag)),
			slog.Int("databasesAnalyzeDue", len(jobs.analyze)))
		return
	}

	for _, db := range jobs.defrag {
		fd, err := os.Create(db + sqlite.DefragPendingSuffix)
		if err != nil {
			slog.Warn("Maintenance arming failed", slogutil.FilePath(db), slogutil.Error(err))
			return
		}
		fd.Close() //nolint:errcheck
	}
	for _, db := range jobs.analyze {
		fd, err := os.Create(db + sqlite.AnalyzePendingSuffix)
		if err != nil {
			slog.Warn("Maintenance arming failed", slogutil.FilePath(db), slogutil.Error(err))
			return
		}
		fd.Close() //nolint:errcheck
	}
	slog.Info("Maintenance window: restarting for scheduled database maintenance",
		slog.Time("picked", plan.pick),
		slog.Int("windowMinutes", plan.windowMin),
		slog.Duration("expectedDuration", jobs.expected),
		slog.Int("databasesDefragDue", len(jobs.defrag)),
		slog.Int("databasesAnalyzeDue", len(jobs.analyze)))
	_ = activityhist.Global.Save(filepath.Join(dir, activityHistFile))
	a.Stop(svcutil.ExitRestart)
}

// maintenancePlan is one local day's maintenance window: starts are
// admissible in [pick, pick+windowMin).
type maintenancePlan struct {
	day       string
	pick      time.Time
	windowMin int
	fixed     bool // STMAINTENANCETIME: the window is not sized to the job
}

// maintenancePlanFor returns today's window, computed once per local day.
// The window is sized to the work due today: starts are admissible in the
// quietest stretch that still leaves room for the whole expected duration
// after the last admissible start. A job never measured has no size; it
// gets the longest predicted idle run, as before.
func (a *App) maintenancePlanFor(dir string, now time.Time) (maintenancePlan, bool) {
	day := now.Format("2006-01-02")
	if a.maintPlan != nil && a.maintPlan.day == day {
		return *a.maintPlan, true
	}
	p := maintenancePlan{day: day}
	if fixed := os.Getenv("STMAINTENANCETIME"); fixed != "" {
		t, err := time.Parse("15:04", fixed)
		if err != nil {
			slog.Warn("STMAINTENANCETIME unparsable, ignoring", slog.String("value", fixed))
			return p, false
		}
		y, m, d := now.Date()
		p.pick = time.Date(y, m, d, t.Hour(), t.Minute(), 0, 0, now.Location())
		p.windowMin = 60 // fixed window: assume an hour fits
		p.fixed = true
	} else if jobs := maintenanceJobsDue(dir, now); jobs.expected > 0 {
		// Starts are admissible for half the expected duration (the
		// durationSafetyFactor margin) plus two scheduler ticks, so one late
		// or dropped tick cannot miss a short job's window; the quiet
		// stretch searched is that window plus the job itself.
		p.windowMin = ceilMinutes(time.Duration((durationSafetyFactor-1)*float64(jobs.expected))) + 2*int(maintenanceTick/time.Minute)
		p.pick = activityhist.Global.PickFor(now, p.windowMin+ceilMinutes(jobs.expected))
		slog.Info("Maintenance planned",
			slog.Time("picked", p.pick),
			slog.Int("windowMinutes", p.windowMin),
			slog.Duration("expectedDuration", jobs.expected),
			slog.Int("databasesDefragDue", len(jobs.defrag)),
			slog.Int("databasesAnalyzeDue", len(jobs.analyze)))
	} else {
		var runLen int
		p.pick, runLen = activityhist.Global.Pick(now)
		p.windowMin = runLen
	}
	a.maintPlan = &p
	return p, true
}

func ceilMinutes(d time.Duration) int {
	return int((d + time.Minute - 1) / time.Minute)
}

// maintenanceJobs is the database work due by the end of the local day.
type maintenanceJobs struct {
	defrag, analyze           []string
	defragBytes, analyzeBytes int64
	expected                  time.Duration
}

// maintenanceJobsDue lists the databases due for defrag and for ANALYZE by
// the end of now's local day, so today's window takes what comes due
// today, and estimates the total duration from the jobs actually due: a
// job that is not due costs nothing (its absolute duration EMA added 6m39s
// to every yarlung estimate with no defrag due).
func maintenanceJobsDue(dir string, now time.Time) maintenanceJobs {
	y, m, d := now.Date()
	endOfDay := time.Date(y, m, d+1, 0, 0, 0, 0, now.Location())
	var j maintenanceJobs
	dbs, _ := filepath.Glob(filepath.Join(dir, "*.db"))
	for _, db := range dbs {
		if sqlite.DefragDue(db) {
			j.defrag = append(j.defrag, db)
		}
	}
	// Planner statistics: a weekly offline ANALYZE rides the same
	// restart. It alone justifies a restart once statistics are stale.
	// When one database is due, all are analyzed together: completion
	// markers written seconds apart would otherwise come due seconds apart
	// a week later, each with its own restart.
	for _, db := range dbs {
		if sqlite.AnalyzeDue(db, endOfDay) {
			j.analyze = dbs
			break
		}
	}
	for _, db := range j.defrag {
		if fi, err := os.Stat(db); err == nil {
			j.defragBytes += fi.Size()
			if wi, err := os.Stat(db + "-wal"); err == nil {
				j.defragBytes += wi.Size()
			}
		}
	}
	for _, db := range j.analyze {
		if fi, err := os.Stat(db); err == nil {
			j.analyzeBytes += fi.Size()
		}
	}
	if len(j.defrag) > 0 {
		j.expected += activityhist.Global.ExpectedDurationFor("db-defrag", j.defragBytes)
	}
	if len(j.analyze) > 0 {
		j.expected += activityhist.Global.ExpectedDurationFor("db-analyze", j.analyzeBytes)
	}
	return j
}

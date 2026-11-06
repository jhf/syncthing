// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package activityhist

import (
	"path/filepath"
	"testing"
	"time"
)

func day(s string) time.Time {
	t, err := time.ParseInLocation("2006-01-02 15:04", s, time.Local)
	if err != nil {
		panic(err)
	}
	return t
}

func TestAddBuckets(t *testing.T) {
	h := &Hist{}
	ts := day("2026-10-20 14:37") // a Tuesday
	h.Add(ts)
	minute := 14*60 + 37
	if h.MinuteOfDay[minute] != 1 {
		t.Errorf("MinuteOfDay[%d] = %d, want 1", minute, h.MinuteOfDay[minute])
	}
	weekHour := int(ts.Weekday())*24 + 14
	if h.HourOfWeek[weekHour] != 1 {
		t.Errorf("HourOfWeek[%d] = %d, want 1", weekHour, h.HourOfWeek[weekHour])
	}
	if !h.Days["2026-10-20"] {
		t.Error("day not recorded")
	}
}

func TestDecayHalvesWeekly(t *testing.T) {
	h := &Hist{Days: map[string]bool{}}
	first := day("2026-10-01 03:00")
	h.Add(first)
	for i := 0; i < 99; i++ {
		h.Add(first)
	}
	// Eight days later: decay fires once on the next Add (101 halved).
	later := first.Add(8 * 24 * time.Hour)
	h.Add(later)
	if got := h.MinuteOfDay[180]; got != 50 {
		t.Errorf("after decay MinuteOfDay[180] = %d, want 50", got)
	}
	if h.LastDecay.IsZero() {
		t.Error("LastDecay not set by decay")
	}
}

func TestPersistRoundTrip(t *testing.T) {
	h := &Hist{Days: map[string]bool{}, DurationsNs: map[string]int64{}}
	h.Add(day("2026-10-20 22:10"))
	h.RecordDuration("db-defrag", 7*time.Minute)
	path := filepath.Join(t.TempDir(), "hist.json")
	if err := h.Save(path); err != nil {
		t.Fatal(err)
	}
	back, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if back.MinuteOfDay[22*60+10] != 1 || !back.Days["2026-10-20"] {
		t.Error("counters or days lost in round trip")
	}
	if back.ExpectedDuration("db-defrag") != 7*time.Minute {
		t.Errorf("duration = %v, want 7m", back.ExpectedDuration("db-defrag"))
	}
}

func TestMergeFrom(t *testing.T) {
	a := &Hist{Days: map[string]bool{}, DurationsNs: map[string]int64{}}
	a.Add(day("2026-10-19 03:00"))
	b := &Hist{Days: map[string]bool{}, DurationsNs: map[string]int64{"db-defrag": int64(5 * time.Minute)}}
	b.Add(day("2026-10-20 03:00"))
	b.Add(day("2026-10-20 03:00"))
	a.MergeFrom(b)
	if a.MinuteOfDay[180] != 3 {
		t.Errorf("merged minute counter = %d, want 3", a.MinuteOfDay[180])
	}
	if len(a.Days) != 2 {
		t.Errorf("merged days = %d, want 2", len(a.Days))
	}
	// A fresh measurement in the receiver beats a stale one in the merge.
	fresh := &Hist{DurationsNs: map[string]int64{"db-defrag": int64(9 * time.Minute)}}
	c := &Hist{DurationsNs: map[string]int64{"db-defrag": int64(time.Minute)}}
	fresh.MergeFrom(c)
	if got := fresh.ExpectedDuration("db-defrag"); got != 9*time.Minute {
		t.Errorf("fresh duration overwritten by stale merge: %v", got)
	}
	// A job only the source knows about carries over.
	d := &Hist{}
	d.MergeFrom(c)
	if got := d.ExpectedDuration("db-defrag"); got != time.Minute {
		t.Errorf("carried duration = %v, want 1m", got)
	}
}

func TestDurationEMA(t *testing.T) {
	h := &Hist{}
	h.RecordDuration("db-defrag", 10*time.Minute)
	h.RecordDuration("db-defrag", 6*time.Minute)
	if got := h.ExpectedDuration("db-defrag"); got != 8*time.Minute {
		t.Errorf("EMA = %v, want 8m", got)
	}
	if got := h.ExpectedDuration("never-run"); got != 0 {
		t.Errorf("unknown job = %v, want 0 (admissible)", got)
	}
}

func TestDurationRateScaling(t *testing.T) {
	h := &Hist{}
	const gib = 1 << 30
	// Exactly 1 ns/byte: 5 GiB in 5 GiB nanoseconds (~5.37 s).
	h.RecordDurationBytes("db-defrag", time.Duration(5*gib), 5*gib)
	if got := h.ExpectedDurationFor("db-defrag", 10*gib); got != time.Duration(10*gib) {
		t.Errorf("10 GiB estimate = %v, want %v (scales with size)", got, time.Duration(10*gib))
	}
	if got := h.ExpectedDurationFor("db-defrag", 2*gib+(512<<20)); got != time.Duration(5*gib/2) {
		t.Errorf("2.5 GiB estimate = %v, want %v", got, time.Duration(5*gib/2))
	}
	if got := h.ExpectedDurationFor("never-run", 10*gib); got != 0 {
		t.Errorf("unknown job = %v, want 0 (admissible)", got)
	}
	// A size-less observation falls back to the absolute EMA.
	h.RecordDurationBytes("other", 3*time.Minute, 0)
	if got := h.ExpectedDurationFor("other", 0); got != 3*time.Minute {
		t.Errorf("absolute fallback = %v, want 3m", got)
	}
	// EMA of rates on a fresh hist: 2 then 4 ns/byte -> 1+2 = 3.
	h2 := &Hist{}
	h2.RecordDurationBytes("db-defrag", time.Duration(10*gib), 5*gib) // 2 ns/byte
	h2.RecordDurationBytes("db-defrag", time.Duration(20*gib), 5*gib) // 4 ns/byte
	if got := h2.ExpectedDurationFor("db-defrag", 5*gib); got != time.Duration(15*gib) {
		t.Errorf("rate EMA = %v, want %v", got, time.Duration(15*gib))
	}
}

func TestPickDefaultsToSleepWindow(t *testing.T) {
	h := &Hist{Days: map[string]bool{}} // no data
	pick, runLen := h.Pick(day("2026-10-20 12:00"))
	minute := pick.Hour()*60 + pick.Minute()
	if minute < 45 || minute > 75 { // start of 01:00-06:00 = 01:00, ±15m jitter
		t.Errorf("pick = %v, want ~01:00 (window 00:45-01:15 with jitter)", pick)
	}
	if runLen != 300 {
		t.Errorf("runLen = %d, want 300 (default window)", runLen)
	}
}

func TestPickFindsIdleRun(t *testing.T) {
	h := &Hist{Days: map[string]bool{}}
	// Ten days of identical pattern: busy 08:00-23:00, quiet 00:00-06:00.
	for d := 0; d < 10; d++ {
		date := day("2026-10-05 00:00").Add(time.Duration(d) * 24 * time.Hour)
		h.Days[date.Format("2006-01-02")] = true
		for m := 8 * 60; m < 23*60; m++ {
			h.MinuteOfDay[m] += 100
		}
		for m := 23*60 + 30; m < 24*60; m++ { // evening wind-down, half busy
			h.MinuteOfDay[m] += 50
		}
	}
	pick, runLen := h.Pick(day("2026-10-20 12:00"))
	if pick.Hour() > 2 && pick.Hour() < 22 {
		t.Errorf("pick = %v, want start of the 00:00-06:00 quiet run (~00:00)", pick)
	}
	if runLen < 5*60 {
		t.Errorf("runLen = %d, want at least the 5 quiet hours", runLen)
	}
}

func TestPickJitterDeterministic(t *testing.T) {
	h := &Hist{Days: map[string]bool{}}
	d := day("2026-10-20 12:00")
	p1, _ := h.Pick(d)
	p2, _ := h.Pick(d)
	if !p1.Equal(p2) {
		t.Errorf("same-day picks differ: %v vs %v", p1, p2)
	}
	// Across a week the jitter should visibly move the pick.
	seen := map[int]bool{}
	for i := 0; i < 7; i++ {
		p, _ := h.Pick(d.Add(time.Duration(i) * 24 * time.Hour))
		seen[p.Hour()*60+p.Minute()] = true
	}
	if len(seen) < 2 {
		t.Errorf("jitter never moved the pick across 7 days: %v", seen)
	}
}

// A quiet evening broken up by short bursts every 20 minutes (a cron job,
// a periodic pairing) still holds a 40-minute job, and PickFor must find
// it. The longest near-minimum run stops at each burst, so Pick's window
// is shorter than the job; this shape put yarlung's longest run at 13
// minutes inside a five-hour quiet evening (2026-11-28).
func TestPickForFindsQuietStretchInFragmentedEvening(t *testing.T) {
	h := &Hist{Days: map[string]bool{}}
	for d := 0; d < 10; d++ {
		date := day("2026-10-05 00:00").Add(time.Duration(d) * 24 * time.Hour)
		h.Days[date.Format("2006-01-02")] = true
	}
	for m := 0; m < minutesPerDay; m++ {
		h.MinuteOfDay[m] = 1000 // busy all day
	}
	for m := 16 * 60; m < 21*60; m++ { // quiet 16:00-21:00 ...
		h.MinuteOfDay[m] = 10
		if m%20 == 0 { // ... but for a two-minute burst every 20 minutes
			h.MinuteOfDay[m] = 3000
			h.MinuteOfDay[m+1] = 3000
		}
	}
	d := day("2026-10-20 12:00")
	_, runLen := h.Pick(d)
	if runLen >= 40 {
		t.Fatalf("fixture: Pick's longest run is %d minutes; the evening must look fragmented to it", runLen)
	}
	got := h.PickFor(d, 40)
	minute := got.Hour()*60 + got.Minute()
	if minute < 16*60-smoothRadiusMin || minute+40 > 21*60+smoothRadiusMin {
		t.Errorf("PickFor(40 min) = %v, want a start inside the 16:00-21:00 quiet evening", got)
	}
}

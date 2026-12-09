/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

// Package ledger implements the daily reputation ledger core.
//
// Every reputation entry keeps three timestamps:
//   - OccurredAt: the original event time (activity.created_at). The daily
//     quota is sliced by this moment, so cancelling and re-booking an old
//     entry never moves its score into the current day.
//   - BookedAt:   the booking / last-write time (activity.updated_at).
//   - CancelledAt: the undo time (activity.cancelled_at); zero while the
//     entry is active.
//
// Cancellation removes the entry's exact applied contribution from the day
// it was originally attributed to. The quota account is never clamped by the
// user-total rank floor, so a reversal always equals the amount that was
// actually booked.
package ledger

import (
	"errors"
	"strconv"
	"sync"
	"time"

	"github.com/apache/answer/internal/entity"
)

// ErrEntryNotFound is returned when cancelling an unknown ledger key.
var ErrEntryNotFound = errors.New("reputation ledger: entry not found")

// DayKey is a compact, sortable local-calendar-day key encoded as YYYYMMDD.
type DayKey int32

// String renders the key as YYYYMMDD.
func (d DayKey) String() string { return strconv.Itoa(int(d)) }

// DayKeyOf returns the DayKey for t in t's location.
func DayKeyOf(t time.Time) DayKey {
	return DayKey(t.Year()*10000 + int(t.Month())*100 + t.Day())
}

// DayRange returns the local day start (00:00:00) and the last nanosecond
// of the day (23:59:59.999999999) for t.
func DayRange(t time.Time) (start time.Time, end time.Time) {
	start = time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, t.Location())
	return start, start.Add(24*time.Hour - time.Nanosecond)
}

// Entry is one reputation ledger row view.
//
// The struct is intentionally compact: all times are unix seconds and the
// only reference fields are the two identity strings. A single entry stays
// well below the 1 KiB per-entry accounting budget.
type Entry struct {
	ID           int64
	UserID       string
	ObjectID     string
	TriggerID    int64
	ActivityType int
	// Marker uses entity.ActivityAvailable (0) / entity.ActivityCancelled (1).
	// The marker values are part of the storage contract and must not change.
	Marker      int
	Rank        int
	Applied     int
	OccurredAt  int64
	BookedAt    int64
	CancelledAt int64
}

// IsActive reports whether the entry currently contributes to quota.
func (e Entry) IsActive() bool {
	return e.Marker == entity.ActivityAvailable && e.CancelledAt == 0
}

// Day is the quota day the entry is attributed to: its original time.
func (e Entry) Day() DayKey {
	return DayKeyOf(time.Unix(e.OccurredAt, 0))
}

// Key uniquely identifies the logical vote/accept row.
type Key struct {
	UserID       string
	ObjectID     string
	TriggerID    int64
	ActivityType int
}

// Key returns the logical identity key of the entry.
func (e Entry) Key() Key {
	return Key{
		UserID:       e.UserID,
		ObjectID:     e.ObjectID,
		TriggerID:    e.TriggerID,
		ActivityType: e.ActivityType,
	}
}

// Request is one proposed reputation booking (the scoring interface input).
type Request struct {
	Key Key
	// OccurredAt is the original event time. The zero value means now.
	OccurredAt time.Time
	// BookedAt is the booking/write time. The zero value means now.
	BookedAt time.Time
	// Rank is the nominal signed delta configured for the activity type.
	Rank int
}

// Decision is the result of a scoring request.
type Decision struct {
	// Entry is the stored ledger entry after the decision.
	Entry Entry
	// Applied is the effective delta booked to the quota day. It is 0 when
	// the daily cap blocks the booking.
	Applied int
	// Blocked is true when the daily cap zeroed a positive request.
	Blocked bool
	// Revived is true when a previously cancelled entry was re-activated.
	Revived bool
	// UsedBefore is the active quota sum of the attribution day before.
	UsedBefore int
	// UsedAfter is the active quota sum of the attribution day after.
	UsedAfter int
	// Limit is the configured daily cap.
	Limit int
}

// Ledger is an in-memory daily reputation ledger with O(1) booking and
// cancellation and an authoritative recompute path. It is the fast core used
// by the accounting rules; the durable application ledger remains the
// activity table, whose day aggregation follows the same rules.
type Ledger struct {
	limit int
	now   func() time.Time

	mu      sync.Mutex
	entries map[Key]*Entry
	dayUsed map[string]map[DayKey]int
	nextID  int64
}

// New creates a ledger with the given daily cap (max active earned rank per
// user per original day).
func New(limit int) *Ledger {
	return &Ledger{
		limit:   limit,
		now:     time.Now,
		entries: make(map[Key]*Entry),
		dayUsed: make(map[string]map[DayKey]int),
	}
}

// SetClock overrides the clock used for default timestamps. Tests use it to
// drive deterministic cross-day scenarios.
func (l *Ledger) SetClock(now func() time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.now = now
}

// Limit returns the configured daily cap.
func (l *Ledger) Limit() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.limit
}

// Len returns the number of logical entries currently known to the ledger.
func (l *Ledger) Len() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.entries)
}

func (l *Ledger) daySumLocked(userID string, day DayKey) int {
	days := l.dayUsed[userID]
	if days == nil {
		return 0
	}
	return days[day]
}

func (l *Ledger) addDayLocked(userID string, day DayKey, delta int) {
	days := l.dayUsed[userID]
	if days == nil {
		if delta == 0 {
			return
		}
		days = make(map[DayKey]int)
		l.dayUsed[userID] = days
	}
	sum := days[day] + delta
	if sum == 0 {
		delete(days, day)
		return
	}
	days[day] = sum
}

// Score evaluates and records one booking. A positive request is granted in
// full while the attribution day has not reached the cap; once the day is at
// or above the cap the booking is recorded with Applied == 0 (the entry still
// exists as the history row). Negative deltas (down-votes) are always applied.
//
// Re-booking an existing cancelled key revives the same entry and keeps its
// original occurrence day, so the score is attributed to the day the vote
// originally happened.
func (l *Ledger) Score(req Request) Decision {
	l.mu.Lock()
	defer l.mu.Unlock()

	now := l.now()
	occurred := req.OccurredAt
	if occurred.IsZero() {
		occurred = now
	}
	booked := req.BookedAt
	if booked.IsZero() {
		booked = now
	}
	day := DayKeyOf(occurred)
	usedBefore := l.daySumLocked(req.Key.UserID, day)

	if existing, ok := l.entries[req.Key]; ok {
		if existing.IsActive() {
			// Idempotent booking of an already active logical entry.
			return Decision{
				Entry:      *existing,
				Applied:    existing.Applied,
				UsedBefore: usedBefore,
				UsedAfter:  usedBefore,
				Limit:      l.limit,
			}
		}
		// Revive the cancelled entry: preserve the original time/day and the
		// nominal rank, then re-run the cap decision for that original day.
		reviveDay := existing.Day()
		reviveUsedBefore := l.daySumLocked(req.Key.UserID, reviveDay)
		applied := req.Rank
		blocked := false
		if req.Rank > 0 && reviveUsedBefore >= l.limit {
			applied = 0
			blocked = true
		}
		existing.Marker = entity.ActivityAvailable
		existing.Rank = req.Rank
		existing.Applied = applied
		existing.BookedAt = booked.Unix()
		existing.CancelledAt = 0
		if applied != 0 {
			l.addDayLocked(req.Key.UserID, reviveDay, applied)
		}
		return Decision{
			Entry:      *existing,
			Applied:    applied,
			Blocked:    blocked,
			Revived:    true,
			UsedBefore: reviveUsedBefore,
			UsedAfter:  reviveUsedBefore + applied,
			Limit:      l.limit,
		}
	}

	applied := req.Rank
	blocked := false
	if req.Rank > 0 && usedBefore >= l.limit {
		applied = 0
		blocked = true
	}

	l.nextID++
	entry := &Entry{
		ID:           l.nextID,
		UserID:       req.Key.UserID,
		ObjectID:     req.Key.ObjectID,
		TriggerID:    req.Key.TriggerID,
		ActivityType: req.Key.ActivityType,
		Marker:       entity.ActivityAvailable,
		Rank:         req.Rank,
		Applied:      applied,
		OccurredAt:   occurred.Unix(),
		BookedAt:     booked.Unix(),
		CancelledAt:  0,
	}
	l.entries[req.Key] = entry
	if applied != 0 {
		l.addDayLocked(req.Key.UserID, day, applied)
	}
	return Decision{
		Entry:      *entry,
		Applied:    applied,
		Blocked:    blocked,
		UsedBefore: usedBefore,
		UsedAfter:  usedBefore + applied,
		Limit:      l.limit,
	}
}

// Cancel marks the entry for key cancelled at undoAt (zero => now) and
// reverses its exact applied contribution on its original day. It returns the
// cancelled entry. The quota restoration is exact: no floor or cap clamp is
// applied to the reversal.
func (l *Ledger) Cancel(key Key, undoAt time.Time) (Entry, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	entry, ok := l.entries[key]
	if !ok {
		return Entry{}, ErrEntryNotFound
	}
	if !entry.IsActive() {
		// Repeated cancellation is a no-op for the quota, mirroring the
		// repository's already-cancelled handling.
		return *entry, nil
	}
	if undoAt.IsZero() {
		undoAt = l.now()
	}
	entry.Marker = entity.ActivityCancelled
	entry.CancelledAt = undoAt.Unix()
	l.addDayLocked(entry.UserID, entry.Day(), -entry.Applied)
	return *entry, nil
}

// Entry returns a copy of the entry for key.
func (l *Ledger) Entry(key Key) (Entry, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	entry, ok := l.entries[key]
	if !ok {
		return Entry{}, false
	}
	return *entry, true
}

// DayUsed returns the incremental active quota sum for user on day.
func (l *Ledger) DayUsed(userID string, day DayKey) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.daySumLocked(userID, day)
}

// RecomputeDay recomputes the active quota sum for user on day by scanning
// every stored entry and slicing by the original time. It is the authoritative
// "recompute by day" check used to verify the incremental account.
func (l *Ledger) RecomputeDay(userID string, day DayKey) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	sum := 0
	for _, entry := range l.entries {
		if entry.UserID == userID && entry.Day() == day && entry.IsActive() {
			sum += entry.Applied
		}
	}
	return sum
}

// RecomputeUser returns the authoritative per-day active sums for one user.
func (l *Ledger) RecomputeUser(userID string) map[DayKey]int {
	l.mu.Lock()
	defer l.mu.Unlock()
	result := make(map[DayKey]int)
	for _, entry := range l.entries {
		if entry.UserID != userID || !entry.IsActive() {
			continue
		}
		result[entry.Day()] += entry.Applied
	}
	return result
}

// SnapshotDayUsed returns a copy of the incremental per-day sums for user.
func (l *Ledger) SnapshotDayUsed(userID string) map[DayKey]int {
	l.mu.Lock()
	defer l.mu.Unlock()
	source := l.dayUsed[userID]
	result := make(map[DayKey]int, len(source))
	for day, sum := range source {
		result[day] = sum
	}
	return result
}

// ApplyUserRank applies a reputation delta to a user total while honoring the
// site rule that rank never drops below one. The quota ledger itself never
// uses this clamp: callers reverse Entry.Applied exactly and may apply the
// floor only to the denormalized user.rank total.
func ApplyUserRank(currentRank, delta int) int {
	next := currentRank + delta
	if delta < 0 && next < 1 {
		return 1
	}
	return next
}

// DayUsedFromEntries is the allocation-light pure recompute used by callers
// that already hold an entry slice (for example a repository loading rows).
func DayUsedFromEntries(entries []Entry, userID string, day DayKey) int {
	sum := 0
	for i := range entries {
		entry := &entries[i]
		if entry.UserID == userID && entry.Day() == day && entry.IsActive() {
			sum += entry.Applied
		}
	}
	return sum
}

// RecomputeUserFromEntries recomputes per-day active sums from a raw slice.
func RecomputeUserFromEntries(entries []Entry, userID string) map[DayKey]int {
	result := make(map[DayKey]int)
	for i := range entries {
		entry := &entries[i]
		if entry.UserID != userID || !entry.IsActive() {
			continue
		}
		result[entry.Day()] += entry.Applied
	}
	return result
}

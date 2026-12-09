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

package rank

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/apache/answer/internal/base/data"
	"github.com/apache/answer/internal/entity"
	"github.com/apache/answer/internal/service/config"
	"github.com/apache/answer/internal/service/rank/ledger"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"xorm.io/xorm"
)

func newRankLedgerTestRepo(t *testing.T) (*UserRankRepo, *xorm.Engine) {
	t.Helper()
	engine, err := data.NewDB(false, &data.Database{
		Driver:     "sqlite",
		Connection: filepath.Join(t.TempDir(), "rank-ledger.db"),
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = engine.Close() })
	require.NoError(t, engine.Sync2(new(entity.Activity), new(entity.User)))

	repo := NewUserRankRepo(&data.Data{DB: engine}, config.NewConfigService(nil))
	userRankRepo, ok := repo.(*UserRankRepo)
	require.True(t, ok)
	return userRankRepo, engine
}

// insertActivityRow inserts an activity and then pins its timestamps so the
// test can independently control the original (created_at), booking
// (updated_at) and undo (cancelled_at) times.
func insertActivityRow(t *testing.T, engine *xorm.Engine, row *entity.Activity, createdAt, updatedAt time.Time) {
	t.Helper()
	_, err := engine.Insert(row)
	require.NoError(t, err)
	_, err = engine.Exec("UPDATE activity SET created_at = ?, updated_at = ? WHERE id = ?",
		createdAt, updatedAt, row.ID)
	require.NoError(t, err)
}

func TestCheckReachLimitAttributesByOriginalDay(t *testing.T) {
	repo, engine := newRankLedgerTestRepo(t)
	ctx := context.Background()
	now := time.Now()
	threeDaysAgo := now.Add(-3 * 24 * time.Hour)
	oldDay := ledger.DayKeyOf(threeDaysAgo)
	todayKey := ledger.DayKeyOf(now)

	_, err := engine.Insert(&entity.User{ID: "1001", Rank: 500})
	require.NoError(t, err)

	// A three-day-old active entry whose booking time was bumped to now
	// (cancel/re-book row reuse). Under the old updated_at window it would be
	// counted in today's quota; the fixed rule attributes it to its old day.
	oldRow := &entity.Activity{
		UserID: "1001", TriggerUserID: 42, ObjectID: "old-answer",
		ActivityType: 2, Cancelled: entity.ActivityAvailable, Rank: 10, HasRank: 1,
	}
	insertActivityRow(t, engine, oldRow, threeDaysAgo, now)

	// Nineteen fresh today entries of +10 => today's original-day sum is 190.
	for i := 0; i < 19; i++ {
		row := &entity.Activity{
			UserID: "1001", TriggerUserID: int64(100 + i), ObjectID: "today-answer",
			ActivityType: 2, Cancelled: entity.ActivityAvailable, Rank: 10, HasRank: 1,
		}
		insertActivityRow(t, engine, row, now.Add(time.Duration(i)*time.Minute), now.Add(time.Duration(i)*time.Minute))
	}

	session := engine.Context(ctx)
	defer session.Close()

	reach, err := repo.CheckReachLimit(ctx, session, "1001", 200)
	require.NoError(t, err)
	assert.False(t, reach, "190 today should not reach 200 even though the old row was booked now")

	todayUsed, err := repo.dailyRankSum(ctx, session, "1001", now)
	require.NoError(t, err)
	assert.Equal(t, 190, todayUsed)

	oldUsed, err := repo.dailyRankSum(ctx, session, "1001", threeDaysAgo)
	require.NoError(t, err)
	assert.Equal(t, 10, oldUsed, "old entry belongs to its original day %d", oldDay)
	assert.Equal(t, todayKey, ledger.DayKeyOf(now))

	// One more today entry fills the cap exactly.
	last := &entity.Activity{
		UserID: "1001", TriggerUserID: 999, ObjectID: "today-answer-last",
		ActivityType: 2, Cancelled: entity.ActivityAvailable, Rank: 10, HasRank: 1,
	}
	insertActivityRow(t, engine, last, now, now)
	reach, err = repo.CheckReachLimit(ctx, session, "1001", 200)
	require.NoError(t, err)
	assert.True(t, reach, "200 today must reach the cap")

	// Cancelling the old entry restores the OLD day exactly and leaves today
	// at the cap.
	_, err = engine.Exec("UPDATE activity SET cancelled = ?, cancelled_at = ? WHERE id = ?",
		entity.ActivityCancelled, now, oldRow.ID)
	require.NoError(t, err)
	oldUsed, err = repo.dailyRankSum(ctx, session, "1001", threeDaysAgo)
	require.NoError(t, err)
	assert.Equal(t, 0, oldUsed, "cancelling the old entry restores its day by exactly 10")
	reachOld, err := repo.CheckReachLimitOnDay(ctx, session, "1001", 10, threeDaysAgo)
	require.NoError(t, err)
	assert.False(t, reachOld)
	reachToday, err := repo.CheckReachLimit(ctx, session, "1001", 200)
	require.NoError(t, err)
	assert.True(t, reachToday, "today cap must be unaffected by cancelling an old entry")

	// Re-activating the old row (same original day) restores its contribution.
	_, err = engine.Exec("UPDATE activity SET cancelled = ?, cancelled_at = '0001-01-01 00:00:00' WHERE id = ?",
		entity.ActivityAvailable, oldRow.ID)
	require.NoError(t, err)
	oldUsed, err = repo.dailyRankSum(ctx, session, "1001", threeDaysAgo)
	require.NoError(t, err)
	assert.Equal(t, 10, oldUsed)
	reachOld, err = repo.CheckReachLimitOnDay(ctx, session, "1001", 10, threeDaysAgo)
	require.NoError(t, err)
	assert.True(t, reachOld, "old day at exactly its limit must report reached")
}

func TestCheckReachLimitSessionIsReusableAfterSum(t *testing.T) {
	repo, engine := newRankLedgerTestRepo(t)
	ctx := context.Background()
	now := time.Now()
	threeDaysAgo := now.Add(-3 * 24 * time.Hour)

	_, err := engine.Insert(&entity.User{ID: "1002", Rank: 10})
	require.NoError(t, err)
	oldRow := &entity.Activity{
		UserID: "1002", TriggerUserID: 7, ObjectID: "obj",
		ActivityType: 2, Cancelled: entity.ActivityCancelled, Rank: 10, HasRank: 1,
	}
	insertActivityRow(t, engine, oldRow, threeDaysAgo, now)

	session := engine.NewSession()
	defer session.Close()
	require.NoError(t, session.Begin())

	// The aggregate must not leave WHERE clauses on the shared session.
	_, err = repo.CheckReachLimit(ctx, session, "1002", 200)
	require.NoError(t, err)

	found := &entity.Activity{}
	exist, err := session.ID(oldRow.ID).Get(found)
	require.NoError(t, err)
	assert.True(t, exist, "subsequent lookup on the same session must see the cancelled old row")
	assert.Equal(t, entity.ActivityCancelled, found.Cancelled)

	require.NoError(t, session.Commit())
}

func TestChangeUserRankFloorKeepsUserAtOne(t *testing.T) {
	repo, engine := newRankLedgerTestRepo(t)
	ctx := context.Background()
	_, err := engine.Insert(&entity.User{ID: "1003", Rank: 1})
	require.NoError(t, err)

	session := engine.Context(ctx)
	defer session.Close()
	require.NoError(t, repo.ChangeUserRank(ctx, session, "1003", 1, -10))

	user := &entity.User{ID: "1003"}
	exist, err := engine.ID("1003").Get(user)
	require.NoError(t, err)
	require.True(t, exist)
	assert.Equal(t, 1, user.Rank, "user rank floor is 1")
}

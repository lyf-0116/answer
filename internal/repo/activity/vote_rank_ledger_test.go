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

package activity

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/apache/answer/internal/base/data"
	"github.com/apache/answer/internal/entity"
	configrepo "github.com/apache/answer/internal/repo/config"
	rankrepo "github.com/apache/answer/internal/repo/rank"
	"github.com/apache/answer/internal/schema"
	configsvc "github.com/apache/answer/internal/service/config"
	"github.com/apache/answer/internal/service/noticequeue"
	"github.com/apache/answer/internal/service/rank/ledger"
	"github.com/segmentfault/pacman/contrib/cache/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"xorm.io/builder"
	"xorm.io/xorm"
)

const (
	activityTypeVoterUp        = 30 // config key answer.vote_up, rank 0
	activityTypeAnswerVotedUp  = 2  // config key answer.voted_up, rank +10
	activityTypeAnswerAccept   = 5  // config key answer.accept, rank +2
	activityTypeAnswerAccepted = 1  // config key answer.accepted, rank +15
)

type rankLedgerFixture struct {
	t          *testing.T
	engine     *xorm.Engine
	voteRepo   *VoteRepo
	answerRepo *AnswerActivityRepo
}

func newRankLedgerFixture(t *testing.T) *rankLedgerFixture {
	t.Helper()
	engine, err := data.NewDB(false, &data.Database{
		Driver:     "sqlite",
		Connection: filepath.Join(t.TempDir(), "vote-rank-ledger.db"),
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = engine.Close() })
	require.NoError(t, engine.Sync2(new(entity.Activity), new(entity.User), new(entity.Config)))

	cache := memory.NewCache()
	d := &data.Data{DB: engine, Cache: cache}
	configService := configsvc.NewConfigService(configrepo.NewConfigRepo(d))
	userRankRepo := rankrepo.NewUserRankRepo(d, configService)
	queueService := noticequeue.NewService()
	t.Cleanup(queueService.Close)

	return &rankLedgerFixture{
		t:      t,
		engine: engine,
		voteRepo: &VoteRepo{
			data:                     d,
			userRankRepo:             userRankRepo,
			notificationQueueService: queueService,
		},
		answerRepo: &AnswerActivityRepo{
			data:                     d,
			userRankRepo:             userRankRepo,
			notificationQueueService: queueService,
		},
	}
}

func (f *rankLedgerFixture) seedDailyLimit(value string) {
	_, err := f.engine.Insert(&entity.Config{ID: 22, Key: "daily_rank_limit", Value: value})
	require.NoError(f.t, err)
}

func (f *rankLedgerFixture) seedUser(id string, rank int) {
	_, err := f.engine.Insert(&entity.User{
		ID: id, Rank: rank, Username: "user-" + id, EMail: id + "@example.com",
	})
	require.NoError(f.t, err)
}

func (f *rankLedgerFixture) userRank(id string) int {
	user := &entity.User{ID: id}
	exist, err := f.engine.ID(id).Get(user)
	require.NoError(f.t, err)
	require.True(f.t, exist)
	return user.Rank
}

func (f *rankLedgerFixture) activityByKey(objectID, userID, triggerUserID string, activityType int) *entity.Activity {
	activity := &entity.Activity{}
	exist, err := f.engine.
		Where(builder.Eq{"object_id": objectID}).
		And(builder.Eq{"user_id": userID}).
		And(builder.Eq{"trigger_user_id": triggerUserID}).
		And(builder.Eq{"activity_type": activityType}).
		Get(activity)
	require.NoError(f.t, err)
	require.True(f.t, exist, "activity %s/%s/%s/%d not found", objectID, userID, triggerUserID, activityType)
	return activity
}

func (f *rankLedgerFixture) pinTimestamps(id string, createdAt, updatedAt time.Time) {
	_, err := f.engine.Exec("UPDATE activity SET created_at = ?, updated_at = ? WHERE id = ?",
		createdAt, updatedAt, id)
	require.NoError(f.t, err)
}

func (f *rankLedgerFixture) daySum(userID string, day time.Time) int {
	start, end := ledger.DayRange(day)
	session := f.engine.Context(context.Background())
	defer session.Close()
	earned, err := session.Where(builder.And(
		builder.Eq{"user_id": userID},
		builder.Eq{"cancelled": entity.ActivityAvailable},
		builder.Between{Col: "created_at", LessVal: start, MoreVal: end},
	)).SumInt(&entity.Activity{}, "`rank`")
	require.NoError(f.t, err)
	return int(earned)
}

func answerVoteOp(objectID, authorID, voterID string) *schema.VoteOperationInfo {
	return &schema.VoteOperationInfo{
		ObjectID:            objectID,
		ObjectType:          "answer",
		ObjectCreatorUserID: authorID,
		OperatingUserID:     voterID,
		VoteUp:              true,
		Activities: []*schema.VoteActivity{
			{ActivityType: activityTypeVoterUp, ActivityUserID: voterID, TriggerUserID: "0", Rank: 0},
			{ActivityType: activityTypeAnswerVotedUp, ActivityUserID: authorID, TriggerUserID: voterID, Rank: 10},
		},
	}
}

// TestVoteRepoMaxTodayThenCancelOldVoteRestoresExactly drives the exact
// incident through the real VoteRepo and AnswerActivityRepo against SQLite:
// fill today's cap, prove every path stops adding, cancel a three-day-old
// vote and verify the old day quota and user rank are restored exactly, then
// re-book and cancel again without any drift.
func TestVoteRepoMaxTodayThenCancelOldVoteRestoresExactly(t *testing.T) {
	f := newRankLedgerFixture(t)
	ctx := context.Background()
	f.seedDailyLimit("200")

	const author = "2001"
	const oldVoter = "4001"
	f.seedUser(author, 1000)
	f.seedUser(oldVoter, 100)
	for i := 1; i <= 20; i++ {
		f.seedUser(fmt.Sprintf("30%02d", i), 100)
	}
	f.seedUser("2002", 100)
	f.seedUser("5001", 100)

	now := time.Now()
	threeDaysAgo := now.Add(-3 * 24 * time.Hour)

	// The three-day-old upvote: author earning row (+10) and voter-side row (0).
	oldAuthorRow := &entity.Activity{
		UserID: author, TriggerUserID: 4001, ObjectID: "answer-old", OriginalObjectID: "answer-old",
		ActivityType: activityTypeAnswerVotedUp, Cancelled: entity.ActivityAvailable, Rank: 10, HasRank: 1,
	}
	_, err := f.engine.Insert(oldAuthorRow)
	require.NoError(t, err)
	f.pinTimestamps(oldAuthorRow.ID, threeDaysAgo, threeDaysAgo)

	oldVoterRow := &entity.Activity{
		UserID: oldVoter, TriggerUserID: 0, ObjectID: "answer-old",
		ActivityType: activityTypeVoterUp, Cancelled: entity.ActivityAvailable, Rank: 0, HasRank: 0,
	}
	_, err = f.engine.Insert(oldVoterRow)
	require.NoError(t, err)
	f.pinTimestamps(oldVoterRow.ID, threeDaysAgo, threeDaysAgo)

	// Fill today's cap with twenty +10 votes from distinct voters/answers.
	for i := 0; i < 20; i++ {
		voter := fmt.Sprintf("30%02d", i+1)
		op := answerVoteOp(fmt.Sprintf("answer-today-%d", i), author, voter)
		require.NoError(t, f.voteRepo.Vote(ctx, op))
		assert.Equal(t, 10, op.Activities[1].Rank, "fill vote %d keeps full rank", i)
	}
	assert.Equal(t, 1200, f.userRank(author))
	assert.Equal(t, 200, f.daySum(author, now), "today quota filled exactly to the cap")
	assert.Equal(t, 10, f.daySum(author, threeDaysAgo), "old vote stays on its original day")

	// G1 via the vote path: one more today vote is zeroed and adds nothing.
	cappedOp := answerVoteOp("answer-capped-1", author, "3001")
	require.NoError(t, f.voteRepo.Vote(ctx, cappedOp))
	assert.Equal(t, 0, cappedOp.Activities[1].Rank, "capped vote rank must be zeroed")
	cappedRow := f.activityByKey("answer-capped-1", author, "3001", activityTypeAnswerVotedUp)
	assert.Equal(t, 0, cappedRow.Rank)
	assert.Equal(t, 0, cappedRow.HasRank)
	assert.Equal(t, 1200, f.userRank(author))
	assert.Equal(t, 200, f.daySum(author, now))

	// G1 via the accept-answer path: the maxed author's +15 is blocked while
	// the unrelated question-asker action on another user is unaffected.
	acceptOp := &schema.AcceptAnswerOperationInfo{
		TriggerUserID: "5001", QuestionObjectID: "question-1", QuestionUserID: "2002",
		AnswerObjectID: "answer-accept-1", AnswerUserID: author,
		Activities: []*schema.AcceptAnswerActivity{
			{ActivityType: activityTypeAnswerAccept, ActivityUserID: "2002", TriggerUserID: "5001", OriginalObjectID: "question-1", Rank: 2},
			{ActivityType: activityTypeAnswerAccepted, ActivityUserID: author, TriggerUserID: "5001", OriginalObjectID: "answer-accept-1", Rank: 15},
		},
	}
	require.NoError(t, f.answerRepo.SaveAcceptAnswerActivity(ctx, acceptOp))
	assert.Equal(t, 2, acceptOp.Activities[0].Rank, "uncapped asker action is granted")
	assert.Equal(t, 0, acceptOp.Activities[1].Rank, "accepted-answer for maxed author must be blocked")
	assert.Equal(t, 102, f.userRank("2002"))
	assert.Equal(t, 1200, f.userRank(author))
	assert.Equal(t, 200, f.daySum(author, now))

	// Cancel the three-day-old like: the old day and the author total are
	// restored by exactly the booked +10; today's cap is untouched.
	cancelOp := answerVoteOp("answer-old", author, oldVoter)
	require.NoError(t, f.voteRepo.CancelVote(ctx, cancelOp))
	cancelledOld := f.activityByKey("answer-old", author, oldVoter, activityTypeAnswerVotedUp)
	assert.Equal(t, entity.ActivityCancelled, cancelledOld.Cancelled, "cancel marker stays 1")
	assert.NotZero(t, cancelledOld.CancelledAt)
	assert.Equal(t, 1190, f.userRank(author))
	assert.Equal(t, 0, f.daySum(author, threeDaysAgo), "old day restored exactly by 10")
	assert.Equal(t, 200, f.daySum(author, now), "today must not move when an old vote is cancelled")

	// Re-click the old like while today is full: the same row revives on its
	// original day with its original rank instead of being overwritten by a
	// cap-zeroed increment.
	rebookOp := answerVoteOp("answer-old", author, oldVoter)
	require.NoError(t, f.voteRepo.Vote(ctx, rebookOp))
	revivedOld := f.activityByKey("answer-old", author, oldVoter, activityTypeAnswerVotedUp)
	assert.Equal(t, entity.ActivityAvailable, revivedOld.Cancelled)
	assert.Equal(t, 10, revivedOld.Rank, "original effective rank preserved on revive")
	assert.Equal(t, 1, revivedOld.HasRank)
	assert.True(t, revivedOld.CreatedAt.Before(now.Add(-24*time.Hour)), "original time must be preserved")
	assert.Equal(t, 1200, f.userRank(author))
	assert.Equal(t, 10, f.daySum(author, threeDaysAgo))
	assert.Equal(t, 200, f.daySum(author, now))

	// Cancel once more: the reversal is again exactly +10.
	require.NoError(t, f.voteRepo.CancelVote(ctx, cancelOp))
	cancelledAgain := f.activityByKey("answer-old", author, oldVoter, activityTypeAnswerVotedUp)
	assert.Equal(t, entity.ActivityCancelled, cancelledAgain.Cancelled)
	assert.Equal(t, 10, cancelledAgain.Rank, "stored rank remains the exact booked amount")
	assert.Equal(t, 1190, f.userRank(author))
	assert.Equal(t, 0, f.daySum(author, threeDaysAgo))
	assert.Equal(t, 200, f.daySum(author, now))
}

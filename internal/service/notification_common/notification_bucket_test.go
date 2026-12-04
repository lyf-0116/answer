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

package notificationcommon

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/apache/answer/internal/base/constant"
	"github.com/apache/answer/internal/base/data"
	"github.com/apache/answer/internal/entity"
	"github.com/apache/answer/internal/schema"
	"github.com/segmentfault/pacman/contrib/cache/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type bucketTestNotificationRepo struct {
	notifications map[string]*entity.Notification
}

const bucketTestQuestionID = "10000000000000001"

func newBucketTestNotificationRepo(notifications ...*entity.Notification) *bucketTestNotificationRepo {
	repo := &bucketTestNotificationRepo{notifications: make(map[string]*entity.Notification)}
	for _, notification := range notifications {
		repo.notifications[notification.ID] = notification
	}
	return repo
}

func (r *bucketTestNotificationRepo) AddNotification(_ context.Context, notification *entity.Notification) error {
	r.notifications[notification.ID] = notification
	return nil
}

func (r *bucketTestNotificationRepo) GetNotificationPage(_ context.Context, search *schema.NotificationSearch) (
	[]*entity.Notification, int64, error) {
	list := make([]*entity.Notification, 0)
	for _, notification := range r.notifications {
		if notification.UserID == search.UserID && notification.Type == search.Type {
			list = append(list, notification)
		}
	}
	return list, int64(len(list)), nil
}

func (r *bucketTestNotificationRepo) ClearUnRead(_ context.Context, _ string, _ int) error {
	return nil
}

func (r *bucketTestNotificationRepo) ClearIDUnRead(_ context.Context, _ string, _ string) (int64, error) {
	return 0, nil
}

func (r *bucketTestNotificationRepo) GetByUserIdObjectIdTypeId(_ context.Context, userID, objectID string,
	notificationType int) (*entity.Notification, bool, error) {
	for _, notification := range r.notifications {
		if notification.UserID == userID && notification.ObjectID == objectID && notification.Type == notificationType {
			return notification, true, nil
		}
	}
	return nil, false, nil
}

func (r *bucketTestNotificationRepo) UpdateNotificationContent(_ context.Context, notification *entity.Notification) error {
	r.notifications[notification.ID] = notification
	return nil
}

func (r *bucketTestNotificationRepo) GetById(_ context.Context, id string) (*entity.Notification, bool, error) {
	notification, exist := r.notifications[id]
	return notification, exist, nil
}

func (r *bucketTestNotificationRepo) CountNotificationByUser(_ context.Context, cond *entity.Notification) (int64, error) {
	var count int64
	for _, notification := range r.notifications {
		if notification.UserID == cond.UserID && notification.Type == cond.Type {
			count++
		}
	}
	return count, nil
}

func (r *bucketTestNotificationRepo) DeleteNotification(_ context.Context, _ string) error {
	return nil
}

func (r *bucketTestNotificationRepo) DeleteUserNotificationConfig(_ context.Context, _ string) error {
	return nil
}

func (r *bucketTestNotificationRepo) GetUnreadByUserAndType(_ context.Context, userID string,
	notificationType int) ([]*entity.Notification, error) {
	list := make([]*entity.Notification, 0)
	for _, notification := range r.notifications {
		if notification.UserID == userID && notification.Type == notificationType &&
			notification.IsRead == schema.NotificationNotRead {
			list = append(list, notification)
		}
	}
	return list, nil
}

func newBucketTestNotification(t *testing.T, id, userID, questionID, action string,
	isRead int) *entity.Notification {
	t.Helper()
	content, err := json.Marshal(&schema.NotificationContent{
		ObjectInfo: schema.ObjectInfo{
			ObjectMap: map[string]string{"question": questionID},
		},
		NotificationAction: action,
		Count:              1,
	})
	require.NoError(t, err)
	return &entity.Notification{
		ID:       id,
		UserID:   userID,
		ObjectID: "answer-" + id,
		Content:  string(content),
		Type:     schema.NotificationTypeInbox,
		IsRead:   isRead,
		Status:   schema.NotificationStatusNormal,
	}
}

func TestNotificationBucketRecoversUnreadRowAfterPointerLoss(t *testing.T) {
	cache := memory.NewCache()
	notification := newBucketTestNotification(t, "1", "user", bucketTestQuestionID,
		constant.NotificationAnswerTheQuestion, schema.NotificationNotRead)
	repo := newBucketTestNotificationRepo(notification)
	service := &NotificationCommon{data: &data.Data{Cache: cache}, notificationRepo: repo}
	ctx := context.Background()

	bucket, exist := service.getNotificationBucket(ctx, "user", bucketTestQuestionID, constant.NotificationAnswerTheQuestion)
	require.True(t, exist)
	assert.Equal(t, "1", bucket.ID)

	key := fmt.Sprintf(constant.NotificationAggregateCacheKey, "user", bucketTestQuestionID, constant.NotificationAnswerTheQuestion)
	pointer, exist, err := cache.GetString(ctx, key)
	require.NoError(t, err)
	require.True(t, exist)
	assert.Equal(t, "1", pointer)

	require.NoError(t, cache.Del(ctx, key))
	bucket, exist = service.getNotificationBucket(ctx, "user", bucketTestQuestionID, constant.NotificationAnswerTheQuestion)
	require.True(t, exist)
	assert.Equal(t, "1", bucket.ID)
}

func TestNotificationBucketDoesNotReuseReadRow(t *testing.T) {
	cache := memory.NewCache()
	notification := newBucketTestNotification(t, "1", "user", bucketTestQuestionID,
		constant.NotificationAnswerTheQuestion, schema.NotificationRead)
	repo := newBucketTestNotificationRepo(notification)
	service := &NotificationCommon{data: &data.Data{Cache: cache}, notificationRepo: repo}

	_, exist := service.getNotificationBucket(context.Background(), "user", bucketTestQuestionID,
		constant.NotificationAnswerTheQuestion)
	assert.False(t, exist)
}

func TestNotificationContentCountDefaultsToOne(t *testing.T) {
	assert.Equal(t, 1, NotificationContentCount(&schema.NotificationContent{}))
	assert.Equal(t, 3, NotificationContentCount(&schema.NotificationContent{Count: 3}))
	assert.Equal(t, 4, NotificationContentCount(&schema.NotificationContent{NotificationCount: 4}))
}

func TestRemoveNotificationBucketOnlyRemovesMatchingPointer(t *testing.T) {
	cache := memory.NewCache()
	service := &NotificationCommon{data: &data.Data{Cache: cache}}
	key := fmt.Sprintf(constant.NotificationAggregateCacheKey, "user", bucketTestQuestionID, constant.NotificationAnswerTheQuestion)
	require.NoError(t, cache.SetString(context.Background(), key, "1", constant.NotificationAggregateCacheTime))

	service.RemoveNotificationBucket(context.Background(), "user", bucketTestQuestionID,
		constant.NotificationAnswerTheQuestion, "2")
	pointer, exist, err := cache.GetString(context.Background(), key)
	require.NoError(t, err)
	require.True(t, exist)
	assert.Equal(t, "1", pointer)

	service.RemoveNotificationBucket(context.Background(), "user", bucketTestQuestionID,
		constant.NotificationAnswerTheQuestion, "1")
	_, exist, err = cache.GetString(context.Background(), key)
	require.NoError(t, err)
	assert.False(t, exist)
}

func TestRemoveNotificationEmailWindow(t *testing.T) {
	cache := memory.NewCache()
	service := &NotificationCommon{data: &data.Data{Cache: cache}}
	key := fmt.Sprintf(constant.NotificationAggregateEmailCacheKey, "user", bucketTestQuestionID,
		constant.NotificationAnswerTheQuestion)
	require.NoError(t, cache.SetString(context.Background(), key, "1", constant.NotificationAggregateCacheTime))

	service.RemoveNotificationEmailWindow(context.Background(), "user", bucketTestQuestionID,
		constant.NotificationAnswerTheQuestion)
	_, exist, err := cache.GetString(context.Background(), key)
	require.NoError(t, err)
	assert.False(t, exist)
}

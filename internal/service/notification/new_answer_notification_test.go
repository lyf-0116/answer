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

package notification

import (
	"context"
	"testing"

	"github.com/apache/answer/internal/base/data"
	"github.com/segmentfault/pacman/contrib/cache/memory"
	"github.com/stretchr/testify/assert"
)

func TestReserveNewAnswerEmailWindowDeduplicatesWithinWindow(t *testing.T) {
	service := &ExternalNotificationService{data: &data.Data{Cache: memory.NewCache()}}
	ctx := context.Background()

	assert.True(t, service.reserveNewAnswerEmailWindow(ctx, "user", "question"))
	assert.False(t, service.reserveNewAnswerEmailWindow(ctx, "user", "question"))
	assert.True(t, service.reserveNewAnswerEmailWindow(ctx, "user", "another-question"))
	assert.True(t, service.reserveNewAnswerEmailWindow(ctx, "another-user", "question"))
}

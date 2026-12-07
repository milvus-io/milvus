// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package datacoord

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	dckv "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
)

func TestShardSplitDropBeforeBroadcastAndDuringFence(t *testing.T) {
	s, task, _, _ := splitFixture(t)
	ctx := t.Context()
	task.State = datapb.ShardSplitTaskState_ShardSplitFencing
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, task))
	require.NoError(t, s.CheckShardSplitOperation(ctx, task.CollectionId, "DropCollection"))
	// Losing the client or coordinator before the ordinary Drop was journalled
	// leaves a recoverable, runnable Fence candidate.
	require.NoError(t, s.meta.RecoverShardSplits(ctx))
	require.False(t, activeSplitTask(t, s, task.CollectionId).CollectionDropping)

	// Drop takes the collection key first. An in-flight scheduler step that
	// already read the old task must revalidate after the Drop ACK releases it.
	var acquired []message.ResourceKey
	entered, released := make(chan struct{}), make(chan struct{})
	guard := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(func(_ context.Context, keys ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
		acquired = keys
		close(entered)
		<-released
		return &recoveryProbe{}, nil
	}).Build()
	defer guard.UnPatch()
	result := make(chan error, 1)
	go func() { result <- s.appendSplitFence(ctx, task) }()
	<-entered
	c := s.meta.GetCollection(task.CollectionId)
	require.ElementsMatch(t, []message.ResourceKey{
		message.NewSharedDBNameResourceKey(c.DatabaseName),
		message.NewExclusiveCollectionNameResourceKey(c.DatabaseName, c.Schema.GetName()),
	}, acquired)
	require.NoError(t, s.BeginDroppedShardSplit(ctx, task.CollectionId))
	close(released)
	require.NoError(t, <-result)
	require.NoError(t, s.meta.RecoverShardSplits(ctx))
	after := activeSplitTask(t, s, task.CollectionId)
	require.True(t, after.CollectionDropping)
	require.Equal(t, datapb.ShardSplitFenceAttempt_ShardSplitFenceNotIssued, after.FenceAttempt)
	require.NoError(t, s.BeginDroppedShardSplit(ctx, task.CollectionId))
}

func TestShardSplitDropRetriesAdoptionPagesAfterTaskRemoval(t *testing.T) {
	s, task, _, _ := splitFixture(t)
	ctx := t.Context()
	cat := s.meta.Catalog.(*dckv.Catalog)
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, task))
	_, err := cat.StageAdoption(ctx, task, []*datapb.ShardSplitAdoptChunk{{}})
	require.NoError(t, err)
	prefix := metautil.ShardSplitTaskKey(task.CollectionId, task.TaskId) + "/adopt-chunk/"
	require.NoError(t, s.BeginDroppedShardSplit(ctx, task.CollectionId))
	failure := merr.WrapErrServiceUnavailableMsg("lost store access after removing the active root")
	fault := mockey.Mock((*dckv.Catalog).DropAdoption).Return(failure).Build()
	func() {
		defer fault.UnPatch()
		require.ErrorIs(t, s.CompleteDroppedShardSplit(ctx, task.CollectionId, nil), failure)
	}()
	active, err := cat.ActiveShardSplit(ctx, task.CollectionId)
	require.NoError(t, err)
	require.Nil(t, active)
	has, err := cat.MetaKv.HasPrefix(ctx, prefix)
	require.NoError(t, err)
	require.True(t, has)
	require.NoError(t, s.CompleteDroppedShardSplit(ctx, task.CollectionId, nil))
	has, err = cat.MetaKv.HasPrefix(ctx, prefix)
	require.NoError(t, err)
	require.False(t, has)
	require.Nil(t, activeSplitTask(t, s, task.CollectionId))
}

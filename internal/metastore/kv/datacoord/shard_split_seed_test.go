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
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestDropSeedReceiptPreservesFirstLocalACKAndRejectsStaleGC(t *testing.T) {
	ctx := t.Context()
	c, _ := newEtcdRecordCatalog(t)
	task := &datapb.ShardSplitTaskInfo{CollectionId: 83, TaskId: 12, SourceVchannel: "s", TargetVchannels: []string{"a", "b"}, SwitchTimeTick: 100}
	require.NoError(t, c.RecordDroppedShardSplitSeeds(ctx, 83, task, map[string]uint64{"s": 105, "a": 110}))
	first, err := c.ListShardSplitSeedGC(ctx, 83)
	require.NoError(t, err)
	require.Len(t, first, 1)
	require.Equal(t, map[string]uint64{"s": 105, "a": 110}, first[0].DropTicks)

	// Replay sees b's first local ACK. A newer delivery for a must preserve
	// a's original evidence. A GC scan that read the prior record must retry.
	require.NoError(t, c.RecordDroppedShardSplitSeeds(ctx, 83, task, map[string]uint64{"a": 135, "b": 125, "other": 190}))
	err = c.FinishShardSplitSeedGC(ctx, first[0])
	require.True(t, errors.Is(err, predicates.ErrNotMet), "%v", err)
	current, err := c.ListShardSplitSeedGC(ctx, 0)
	require.NoError(t, err)
	require.Len(t, current, 1)
	require.Equal(t, map[string]uint64{"s": 105, "a": 110, "b": 125}, current[0].DropTicks)
	require.NoError(t, c.FinishShardSplitSeedGC(ctx, current[0]))
	remaining, err := c.ListShardSplitSeedGC(ctx, 83)
	require.NoError(t, err)
	require.Empty(t, remaining)
}

func TestSeedGCRejectsReceiptUnderAnotherCollection(t *testing.T) {
	ctx := t.Context()
	c, _ := newEtcdRecordCatalog(t)
	task := &datapb.ShardSplitTaskInfo{CollectionId: 83, TaskId: 12, SourceVchannel: "s", TargetVchannels: []string{"a", "b"}}
	require.NoError(t, c.RecordDroppedShardSplitSeeds(ctx, 83, task, map[string]uint64{"s": 200}))
	key := seedGCKey(seedGCRecord(task))
	receipt, err := c.MetaKv.Load(ctx, key)
	require.NoError(t, err)
	foreign := splitSeedGCPrefix + "/84/12"
	require.NoError(t, c.MetaKv.Save(ctx, foreign, receipt))
	_, err = c.ListShardSplitSeedGC(ctx, 84)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	actual, err := c.MetaKv.Load(ctx, key)
	require.NoError(t, err)
	require.Equal(t, receipt, actual)
}

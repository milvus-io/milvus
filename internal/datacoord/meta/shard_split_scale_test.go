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

package meta

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore"
	catalogkv "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
)

type interruptSplitMetaKv struct {
	kv.MetaKv
	remaining int
}

func (k *interruptSplitMetaKv) MultiSave(ctx context.Context, kvs map[string]string) error {
	if k.remaining == 0 {
		return context.Canceled
	}
	k.remaining--
	return k.MetaKv.MultiSave(ctx, kvs)
}

type updateCountCatalog struct {
	metastore.GenericCatalog
	metastore.ShardSplitCatalog
	updateCalls int
}

func (c *updateCountCatalog) Update(ctx context.Context, actions ...metastore.UpdateAction) error {
	c.updateCalls++
	return c.GenericCatalog.Update(ctx, actions...)
}

func TestShardSplitLargeDrainRestart(t *testing.T) {
	ctx := t.Context()
	m, task := splitFixture(t)
	catalog := m.Catalog.(*catalogkv.Catalog)
	var bases []dataview.LoadableSegment
	owners := map[int64]string{31: "a", 32: "b"}
	root := strings.Repeat(strings.Repeat("<", 120)+"/", 4)
	pathFor := func(id, version int64) string {
		return packed.MarshalManifestPath(fmt.Sprintf("%sinsert_log/19/%d/%d", root, id%7+1, id), version)
	}
	for i := int64(0); i < 200; i++ {
		id := 1000 + i
		target := task.TargetVchannels[i%2]
		seg := &datapb.SegmentInfo{
			ID: id, CollectionID: 19, PartitionID: id%7 + 1, InsertChannel: "s", SplitTargetVchannel: target,
			State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, DataVersion: 2,
			StorageVersion: storage.StorageV3, ManifestPath: pathFor(id, 2), TransformStartAfterTimetick: 50,
		}
		require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(seg)))
		owners[id] = target
		bases = append(bases, dataview.LoadableSegment{SegmentID: id, PartitionID: seg.PartitionID, VChannel: "s", ManifestVersion: 2, TransformStartAfterTimetick: 50})
	}
	view, commit, abort, err := m.DataViewManager.PrepareFlush(ctx, dataview.FlushDataViewEvent{CollectionID: 19, Segments: bases})
	require.NoError(t, err)
	defer abort()
	require.NoError(t, catalog.Update(ctx, metastore.SaveDataView(view)))
	commit()

	activating := proto.CloneOf(task)
	activating.State = datapb.ShardSplitTaskState_ShardSplitSwitching
	require.NoError(t, m.SaveShardSplitTask(ctx, task, activating))
	switched, err := m.TrySwitchShardSplitView(ctx, activating, 60, 65)
	require.NoError(t, err)
	require.True(t, switched)

	draining, err := m.ActiveShardSplit(ctx, 19)
	require.NoError(t, err)
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitDraining, draining.State)
	targetView, err := m.DataViewManager.Latest(ctx, 19)
	require.NoError(t, err)
	published := map[int64]string{}
	for _, shard := range targetView.DataView().GetShards() {
		if shard.Vchannel == "a" || shard.Vchannel == "b" {
			require.NotNil(t, shard.GetSplitSource())
			require.EqualValues(t, 60, shard.GetSplitSource().GetSwitchTimetick())
		}
		for _, part := range shard.Partitions {
			for _, id := range part.SegmentIds {
				published[id] = shard.Vchannel
			}
		}
	}
	targetView.Deref()
	require.Equal(t, owners, published)

	// Interrupt TryFinishShardSplitDrain partway through chunked etcd segment ownership rewrites,
	// while verifying TryFinishShardSplitDrain batches all segment updates into a single Catalog.Update.
	partialCat := catalogkv.NewCatalog(&interruptSplitMetaKv{MetaKv: catalog.MetaKv, remaining: 1}, "")
	counted := &updateCountCatalog{GenericCatalog: partialCat, ShardSplitCatalog: partialCat}
	m.Catalog = counted
	_, err = m.TryFinishShardSplitDrain(ctx, draining)
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, 1, counted.updateCalls)

	// Restart recovers remaining source rows and completes TryFinishShardSplitDrain idempotently in 1 Update call.
	restarted := BootMetaWithLoader(t, catalog, 19, withoutDomainMetas)
	restarted.DataViewManager, err = dataview.RecoverManager(ctx, catalog, func(context.Context, int64) (bool, error) { return true, nil }, nil, nil, nil)
	require.NoError(t, err)
	require.NoError(t, restarted.RecoverShardSplits(ctx))
	restartedCount := &updateCountCatalog{GenericCatalog: catalog, ShardSplitCatalog: catalog}
	restarted.Catalog = restartedCount
	liveTask, err := restarted.ActiveShardSplit(ctx, 19)
	require.NoError(t, err)
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitDraining, liveTask.State)
	drained, err := restarted.TryFinishShardSplitDrain(ctx, liveTask)
	require.NoError(t, err)
	require.True(t, drained)
	require.Equal(t, 1, restartedCount.updateCalls)

	retiring, err := restarted.ActiveShardSplit(ctx, 19)
	require.NoError(t, err)
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitRetiringSource, retiring.State)

	ref, err := restarted.DataViewManager.Latest(ctx, 19)
	require.NoError(t, err)
	for _, shard := range ref.DataView().GetShards() {
		require.Nil(t, shard.GetSplitSource())
	}
	ref.Deref()

	rows, err := metastore.ListSegments(ctx, catalog, 19, "")
	require.NoError(t, err)
	require.Len(t, rows, len(owners))
	for _, s := range rows {
		require.Equal(t, owners[s.ID], s.GetInsertChannel())
		require.Empty(t, s.GetSplitTargetVchannel())
		require.GreaterOrEqual(t, s.GetTransformStartAfterTimetick(), uint64(60))
	}
}

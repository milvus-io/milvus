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

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestGlobalStatsCatalogRoundTrip(t *testing.T) {
	ctx := t.Context()
	catalog := NewCatalog(newCatalogCompactionTargetMemoryKV(), "")
	key := model.GlobalStatsKey{CollectionID: 1, VChannel: "shard/0", FieldID: 101, GlobalID: 1}
	empty := &model.GlobalStatsInfo{Key: key, Format: model.GlobalStatsFormatMap}
	require.NoError(t, catalog.Update(ctx, metastore.SaveGlobalStatsInfo(empty)))
	loaded, err := metastore.ListGlobalStats(ctx, catalog)
	require.NoError(t, err)
	require.Equal(t, []*model.GlobalStatsInfo{empty}, loaded)

	// A plan ID and a segment ID can have the same numeric value.
	segment := metastore.GlobalStatsOwner{Key: key, Type: model.GlobalStatsSegment, OwnerID: 7}
	plan := metastore.GlobalStatsOwner{Key: key, Type: model.GlobalStatsCompaction, OwnerID: 7}
	info := &model.GlobalStatsInfo{
		Key: key, Format: model.GlobalStatsFormatMap, Version: 2, Main: 10, MainDmlTs: 80,
		Partitions: []model.GlobalStatsPartition{{PartitionID: 1, Main: 11}, {PartitionID: 2, Main: 12}},
	}
	require.NoError(t, catalog.Update(ctx,
		metastore.SaveGlobalStatsInfo(info),
		metastore.SaveGlobalStatsVersion(model.GlobalStatsRef{Key: key, Version: info.Version}),
		metastore.SaveGlobalStatsDiff(segment, map[int64][]int64{1: {13}}, 90),
		metastore.SaveGlobalStatsDiff(plan, map[int64][]int64{1: {14}, 2: {15}}, 91),
		metastore.SaveGlobalStatsMerged(key, 7),
		metastore.SaveGlobalStatsTruncate(key, 70),
		metastore.SaveGlobalStatsDroppedPartitions(key, []int64{2}),
	))
	info.TruncateTT = 70
	info.MergedSegments = typeutil.NewUniqueSet(7)
	info.DroppedPartitions = []int64{2}
	info.Partitions[0].Diffs = model.GlobalStatsDiffs{
		model.GlobalStatsSegment:    {7: {FileIDs: []int64{13}, DmlTs: 90}},
		model.GlobalStatsCompaction: {7: {FileIDs: []int64{14}, DmlTs: 91}},
	}
	info.Partitions[1].Diffs = model.GlobalStatsDiffs{model.GlobalStatsCompaction: {7: {FileIDs: []int64{15}, DmlTs: 91}}}
	loaded, err = metastore.ListGlobalStats(ctx, catalog)
	require.NoError(t, err)
	require.Equal(t, []*model.GlobalStatsInfo{info}, loaded)

	require.NoError(t, catalog.Update(ctx,
		metastore.DropGlobalStatsDiff(segment),
		metastore.DropGlobalStatsMerged(key, 7),
		metastore.SaveGlobalStatsVersion(model.GlobalStatsRef{Key: key, Version: 3}),
		metastore.SaveGlobalStatsComplete(key, 3),
	))
	info.Version, info.CompleteVersion = 3, 3
	info.MergedSegments = nil
	delete(info.Partitions[0].Diffs, model.GlobalStatsSegment)
	loaded, err = metastore.ListGlobalStats(ctx, catalog)
	require.NoError(t, err)
	require.Equal(t, []*model.GlobalStatsInfo{info}, loaded)

	other := *empty
	other.Key.GlobalID = 10
	require.NoError(t, catalog.Update(ctx, metastore.SaveGlobalStatsInfo(&other)))
	require.NoError(t, catalog.Update(ctx, metastore.DropGlobalStatsInstance(key)))
	loaded, err = metastore.ListGlobalStats(ctx, catalog)
	require.NoError(t, err)
	require.Equal(t, []*model.GlobalStatsInfo{&other}, loaded)
}

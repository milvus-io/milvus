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

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/datacoord/broker"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/metastore"
	catalogmocks "github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
)

func TestMetaPrefetchReplacesRecoveryScans(t *testing.T) {
	ctx := context.Background()
	catalog := catalogmocks.NewGenericCatalog(t)
	catalog.EXPECT().List(mock.Anything, metastore.IndexType, []string(nil), metastore.ListOptions{}).Return(metastore.ListResult{}, nil).Once()
	catalog.EXPECT().List(mock.Anything, metastore.SegmentIndexType, []string{"1"}, metastore.ListOptions{}).Return(catalogmocks.ListResultOf([]*model.SegmentIndex{{
		CollectionID: 1, PartitionID: 100, SegmentID: 10, IndexID: 1000, BuildID: 10000,
	}}), nil).Once()
	catalog.EXPECT().List(mock.Anything, metastore.SegmentIndexType, []string{"2"}, metastore.ListOptions{}).Return(metastore.ListResult{}, nil).Once()
	catalogmocks.ExpectListSegments(catalog, int64(1), []*datapb.SegmentInfo{{ID: 10, CollectionID: 1, PartitionID: 100, State: commonpb.SegmentState_Flushed}}, nil).Once()
	catalogmocks.ExpectListSegments(catalog, int64(2), []*datapb.SegmentInfo{{ID: 20, CollectionID: 2, PartitionID: 200, State: commonpb.SegmentState_Flushed}}, nil).Once()
	catalog.EXPECT().List(mock.Anything, metastore.ChannelCheckpointType, []string(nil), metastore.ListOptions{}).Return(catalogmocks.ChannelCheckpointsResult(map[string]*msgpb.MsgPosition{"ch-1": {Timestamp: 1000}}), nil).Once()
	catalog.EXPECT().List(mock.Anything, metastore.AnalyzeTaskType, []string(nil), metastore.ListOptions{}).Return(metastore.ListResult{}, nil).Once()
	catalog.EXPECT().List(mock.Anything, metastore.SegmentGroupType, []string(nil), metastore.ListOptions{}).Return(metastore.ListResult{}, nil).Once()
	catalog.EXPECT().List(mock.Anything, metastore.GlobalStatsType, []string(nil), metastore.ListOptions{}).Return(metastore.ListResult{}, nil).Once()
	catalog.EXPECT().List(mock.Anything, metastore.ImportGlobalStatsType, []string(nil), metastore.ListOptions{}).Return(metastore.ListResult{}, nil).Once()
	catalog.EXPECT().List(mock.Anything, metastore.CompactionTaskType, []string(nil), metastore.ListOptions{}).Return(metastore.ListResult{}, nil)
	catalog.EXPECT().List(mock.Anything, metastore.CompactionTargetType, []string(nil), metastore.ListOptions{}).Return(metastore.ListResult{}, nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.PartitionStatsInfoType, []string(nil), metastore.ListOptions{}).Return(metastore.ListResult{}, nil)
	catalog.EXPECT().List(mock.Anything, metastore.StatsTaskType, []string(nil), metastore.ListOptions{}).Return(metastore.ListResult{}, nil)
	catalog.EXPECT().List(mock.Anything, metastore.SnapshotType, []string(nil), metastore.ListOptions{}).Return(metastore.ListResult{}, nil)
	catalog.EXPECT().List(mock.Anything, metastore.RefreshJobType, []string(nil), metastore.ListOptions{}).Return(metastore.ListResult{}, nil)
	catalog.EXPECT().List(mock.Anything, metastore.RefreshTaskType, []string(nil), metastore.ListOptions{}).Return(metastore.ListResult{}, nil)
	catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.SegmentIndexType)).RunAndReturn(func(ctx context.Context, _ ...metastore.UpdateAction) error {
		return ctx.Err()
	}).Once()
	store := meta.NewMetaStoreWithCollections(catalog, 1, 2)
	prefetched := startMetaPrefetch(ctx, catalog, store, []int64{2, 1})
	defer prefetched.close()
	indexMeta, err := prefetched.index.Await()
	require.NoError(t, err)
	dm := &domainMetas{}
	recovered, err := meta.NewMetaWithPrefetch(ctx, catalog, nil, store, broker.NewMockBroker(t), loadDomainMetas(catalog, nil, dm, prefetched.index), prefetched.segments, nil)
	require.NoError(t, err)
	defer recovered.CloseManifestCommitExecutor()
	defer dm.snapshotMeta.Close()
	require.Same(t, indexMeta, recovered.IndexCatalog)
	require.NotNil(t, recovered.GetSegment(ctx, 10))
	require.NotNil(t, recovered.GetSegment(ctx, 20))
	require.EqualValues(t, 1000, recovered.GetChannelCheckpoint("ch-1").GetTimestamp())
	prefetched.close()
	require.NoError(t, dm.indexMeta.UpdateVersion(10000, 7), "adopted metadata must remain writable after cleanup")
}

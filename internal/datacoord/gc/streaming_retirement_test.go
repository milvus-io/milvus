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

package gc

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestStreamingRetirementProtectsSourceThroughHandoffAndOldViews(t *testing.T) {
	ctx := t.Context()
	m, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	m.AddCollection(&meta.CollectionInfo{ID: 1, Schema: &schemapb.CollectionSchema{}})
	manager := dataview.NewManager(m.Catalog.(dataview.Catalog), nil)
	m.DataViewManager = manager
	_, err = manager.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{CollectionID: 1, VChannels: []string{"ch1"}})
	require.NoError(t, err)
	old, err := manager.Latest(ctx, 1)
	require.NoError(t, err)
	require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 10, CollectionID: 1, PartitionID: 1, InsertChannel: "ch1", Level: datapb.SegmentLevel_L1,
		State: commonpb.SegmentState_Flushed, NumOfRows: 100, IsInvisible: true,
	})))
	_, _, err = m.StageAdmittedChange(ctx, &model.SegmentChangeGroup{
		GroupID: 10, SourceJobID: 10, StreamingSegmentID: 10, Source: model.SegmentChangeSourceStreamingFlush,
		CollectionID: 1, PartitionID: 1, VChannel: "ch1", NewSegmentIDs: []int64{10},
	}, true)
	require.NoError(t, err)
	gc := &GarbageCollector{Meta: m, ctx: ctx}
	require.NoError(t, m.TruncateChannelByTime(ctx, "ch1", 200))
	require.Contains(t, gc.dataViewCompactionProtection(nil), int64(10), "crash before fencing must retain the source")
	require.ErrorIs(t, m.DeleteSegmentChangeGroup(ctx, 1, 10), merr.ErrDataIntegrity)
	require.NoError(t, m.FenceRetiredStreamingFlush(ctx, 10))
	g := m.GetSegmentChangeGroup(ctx, 1, 10)
	require.NotNil(t, g.StreamingDataVersion)
	require.Contains(t, gc.dataViewCompactionProtection(nil), int64(10), "SN has not persisted the version yet")
	require.NoError(t, m.AcknowledgeStreamingFlush(ctx, 10, g.StreamingDataVersion))
	require.Contains(t, gc.dataViewCompactionProtection(nil), int64(10), "an older retained view can still query growing rows")
	require.NoError(t, manager.GarbageCollect(ctx, 1, 1))
	require.Contains(t, gc.dataViewCompactionProtection(nil), int64(10), "the active old-view reference blocks reclamation")
	old.Deref()
	require.NoError(t, manager.GarbageCollect(ctx, 1, 1))
	require.NotContains(t, gc.dataViewCompactionProtection(nil), int64(10))
	require.ErrorIs(t, m.DeleteSegmentChangeGroup(ctx, 1, 10), merr.ErrDataIntegrity, "keep the receipt until physical source cleanup")
}

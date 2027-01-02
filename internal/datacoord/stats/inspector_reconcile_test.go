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

package stats

import (
	"context"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestGetStatsReconcileInterval(t *testing.T) {
	pt := paramtable.Get()
	defer func() {
		pt.Reset(pt.DataCoordCfg.StatsReconcileInterval.Key)
		pt.Reset(pt.DataCoordCfg.TaskCheckInterval.Key)
	}()

	pt.Save(pt.DataCoordCfg.TaskCheckInterval.Key, "10")
	assert.Equal(t, 1800*time.Second, getStatsReconcileInterval())

	pt.Save(pt.DataCoordCfg.StatsReconcileInterval.Key, "240")
	assert.Equal(t, 240*time.Second, getStatsReconcileInterval())

	pt.Save(pt.DataCoordCfg.StatsReconcileInterval.Key, "0")
	assert.Equal(t, 100*time.Second, getStatsReconcileInterval())

	// Even if both StatsReconcileInterval and TaskCheckInterval are <= 0, never return <= 0 (would panic ticker.Reset).
	pt.Save(pt.DataCoordCfg.TaskCheckInterval.Key, "0")
	assert.Equal(t, defaultStatsReconcileFallbackInterval, getStatsReconcileInterval())
}

func TestStatsInspectorSkipsCollectionsWithoutStatsFields(t *testing.T) {
	pt := paramtable.Get()
	pt.Save(pt.CommonCfg.EnabledJSONKeyStats.Key, "true")
	defer pt.Reset(pt.CommonCfg.EnabledJSONKeyStats.Key)

	store := metacache.NewMetaStore(nil)
	segs := meta.NewSegmentsInfo(store)
	mt := &meta.Meta{MetaStore: store, Segments: segs}

	// Collection 1: plain scalar + vector fields (no text match, no JSON)
	store.PutCollection(&meta.CollectionInfo{
		ID: 1,
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector},
			},
		},
	})
	// Collection 2: has text match field
	store.PutCollection(&meta.CollectionInfo{
		ID: 2,
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{
					FieldID: 102, Name: "txt", DataType: schemapb.DataType_VarChar,
					TypeParams: []*commonpb.KeyValuePair{{Key: "enable_match", Value: "true"}},
				},
			},
		},
	})
	segs.SetSegment(10, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 10, CollectionID: 1, State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, IsSorted: true, NumOfRows: 100,
	}))
	segs.SetSegment(20, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 20, CollectionID: 2, State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, IsSorted: true, NumOfRows: 100,
	}))

	selectCalls := 0
	mockSelect := mockey.Mock((*meta.Meta).SelectSegments).To(func(m *meta.Meta, ctx context.Context, filters ...meta.SegmentFilter) []*meta.SegmentInfo {
		selectCalls++
		return m.Segments.GetSegmentsBySelector(filters...)
	}).Build()
	defer mockSelect.UnPatch()

	stm := &StatsTaskMeta{
		tasks:           typeutil.NewConcurrentMap[UniqueID, *indexpb.StatsTask](),
		segmentID2Tasks: typeutil.NewConcurrentMap[string, *indexpb.StatsTask](),
	}
	insp := NewStatsInspector(context.Background(), nil, mt, stm, nil, nil, nil, nil, nil)
	got := insp.getStatsCandidateSegments(context.Background(), mt.GetCollection(1), mt.GetCollection(2))

	// Collection 1 must be skipped before SelectSegments; only collection 2 triggers SelectSegments.
	assert.Equal(t, 1, selectCalls)
	assert.Equal(t, []UniqueID{20}, got)
}

func TestResetTickerDrainsStaleTick(t *testing.T) {
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()

	// Confirm the ticker is active, then allow at least one period to elapse
	// unconsumed before resetting to a long interval.
	select {
	case <-ticker.C:
	case <-time.After(time.Second):
		t.Fatal("expected initial tick")
	}
	<-time.After(5 * time.Millisecond)

	// Resetting to a long interval must stop and drain any pending/stale tick.
	resetTicker(ticker, time.Hour)
	select {
	case <-ticker.C:
		t.Fatal("expected stale tick to be drained on resetTicker")
	default:
	}

	// Resetting an idle ticker to a short interval must not block and must deliver a fresh tick.
	resetTicker(ticker, time.Millisecond)
	select {
	case <-ticker.C:
	case <-time.After(time.Second):
		t.Fatal("expected ticker to fire after resetTicker")
	}
}

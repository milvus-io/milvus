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

package index

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestGetIndexReconcileInterval(t *testing.T) {
	pt := paramtable.Get()
	defer func() {
		pt.Reset(pt.DataCoordCfg.IndexReconcileInterval.Key)
		pt.Reset(pt.DataCoordCfg.TaskCheckInterval.Key)
	}()

	// Default is decoupled at 1800s regardless of TaskCheckInterval.
	pt.Save(pt.DataCoordCfg.TaskCheckInterval.Key, "10")
	assert.Equal(t, 1800*time.Second, getIndexReconcileInterval())

	// Explicit positive override takes effect dynamically.
	pt.Save(pt.DataCoordCfg.IndexReconcileInterval.Key, "300")
	assert.Equal(t, 300*time.Second, getIndexReconcileInterval())

	// Non-positive value falls back to legacy TaskCheckInterval * 10.
	pt.Save(pt.DataCoordCfg.IndexReconcileInterval.Key, "0")
	assert.Equal(t, 100*time.Second, getIndexReconcileInterval())

	// Even if both IndexReconcileInterval and TaskCheckInterval are <= 0, never return <= 0 (would panic ticker.Reset).
	pt.Save(pt.DataCoordCfg.TaskCheckInterval.Key, "0")
	assert.Equal(t, defaultIndexReconcileFallbackInterval, getIndexReconcileInterval())
}

func TestIndexInspectorGetUnIndexTaskSegmentsRespectsContext(t *testing.T) {
	store := metacache.NewMetaStore(nil)
	segs := meta.NewSegmentsInfo(store)
	segs.SetSegment(1, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 1, CollectionID: 100, State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, IsSorted: true,
	}))
	mt := &meta.Meta{MetaStore: store, Segments: segs}
	im := &IndexMeta{
		Indexes: map[UniqueID]map[UniqueID]*model.Index{
			100: {
				10: {CollectionID: 100, FieldID: 101, IndexID: 10, IndexName: "vec_idx"},
			},
		},
		SegmentIndexes: typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]](),
	}
	insp := &IndexInspector{meta: mt, indexMeta: im}

	assert.Equal(t, []UniqueID{1}, insp.getUnIndexTaskSegments(context.Background()))

	cancelledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	assert.Nil(t, insp.getUnIndexTaskSegments(cancelledCtx))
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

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

package policy

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestL0CompactionPolicy_ActiveCollectionsRetentionAndEviction(t *testing.T) {
	paramtable.Init()
	pt := paramtable.Get()
	pt.Save(pt.DataCoordCfg.L0CompactionTriggerInterval.Key, "10")
	defer pt.Reset(pt.DataCoordCfg.L0CompactionTriggerInterval.Key)

	schema := &schemapb.CollectionSchema{
		Name: "l0_active_test",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		},
	}

	t.Run("retains active collection with compactable non-L0 segment and evicts after 3 idle ticks", func(t *testing.T) {
		store := metacache.NewMetaStore(nil)
		const collID = int64(100)
		store.PutCollection(&meta.CollectionInfo{
			ID:     collID,
			State:  etcdpb.CollectionState_CollectionCreated,
			Schema: schema,
		})

		segs := meta.NewSegmentsInfo(store)
		// Only a flushed L1 segment exists (no L0 segments), so HasCompactableSegment is true.
		segs.SetSegment(1001, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID:            1001,
			CollectionID:  collID,
			PartitionID:   10,
			InsertChannel: "ch-1",
			State:         commonpb.SegmentState_Flushed,
			Level:         datapb.SegmentLevel_L1,
			NumOfRows:     100,
		}))

		mt := &meta.Meta{MetaStore: store, Segments: segs}
		require.Empty(t, mt.GetCompactableSegmentGroupByCollection())
		require.True(t, mt.HasCompactableSegment(collID))

		p := NewL0CompactionPolicy(mt, allocator.NewMockAllocator(t))
		p.OnCollectionUpdate(collID)
		require.Equal(t, []int64{collID}, p.ActiveCollections.GetActiveCollections())

		// Age LastRefresh past 3 * L0CompactionTriggerInterval so eviction is governed
		// deterministically by the 3 consecutive idle reads without sleeping.
		interval := pt.DataCoordCfg.L0CompactionTriggerInterval.GetAsDuration(time.Second)
		p.ActiveCollections.collGuard.Lock()
		p.ActiveCollections.Collections[collID].LastRefresh = time.Now().Add(-4 * interval)
		p.ActiveCollections.collGuard.Unlock()

		ctx := context.Background()

		// Tick 1: first miss retains collection in ActiveCollections (ReadCount = 1).
		events, err := p.Trigger(ctx)
		require.NoError(t, err)
		assert.Empty(t, events)
		assert.ElementsMatch(t, []int64{collID}, p.ActiveCollections.GetActiveCollections())
		assert.Equal(t, int64(1), p.ActiveCollections.Collections[collID].ReadCount.Load())

		// Tick 2: second miss still retains collection (ReadCount = 2).
		events, err = p.Trigger(ctx)
		require.NoError(t, err)
		assert.Empty(t, events)
		assert.ElementsMatch(t, []int64{collID}, p.ActiveCollections.GetActiveCollections())
		assert.Equal(t, int64(2), p.ActiveCollections.Collections[collID].ReadCount.Load())

		// Tick 3: third consecutive idle miss naturally evicts collection via Read().
		events, err = p.Trigger(ctx)
		require.NoError(t, err)
		assert.Empty(t, events)
		assert.Empty(t, p.ActiveCollections.GetActiveCollections())
	})

	t.Run("immediately evicts active collection without compactable segments via ClearMissCached", func(t *testing.T) {
		store := metacache.NewMetaStore(nil)
		const (
			emptyCollID      = int64(200)
			onlyGrowingColl  = int64(201)
			compactingCollID = int64(202)
		)
		for _, id := range []int64{emptyCollID, onlyGrowingColl, compactingCollID} {
			store.PutCollection(&meta.CollectionInfo{
				ID:     id,
				State:  etcdpb.CollectionState_CollectionCreated,
				Schema: schema,
			})
		}

		segs := meta.NewSegmentsInfo(store)
		// Collection 201 only has a Growing segment (not compactable).
		segs.SetSegment(2001, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID:            2001,
			CollectionID:  onlyGrowingColl,
			PartitionID:   20,
			InsertChannel: "ch-1",
			State:         commonpb.SegmentState_Growing,
			Level:         datapb.SegmentLevel_L1,
			NumOfRows:     100,
		}))
		// Collection 202 only has an already-compacting Flushed segment (not compactable).
		compactingSeg := meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID:            2002,
			CollectionID:  compactingCollID,
			PartitionID:   20,
			InsertChannel: "ch-1",
			State:         commonpb.SegmentState_Flushed,
			Level:         datapb.SegmentLevel_L1,
			NumOfRows:     100,
		})
		compactingSeg.IsCompacting = true
		segs.SetSegment(2002, compactingSeg)

		mt := &meta.Meta{MetaStore: store, Segments: segs}
		require.Empty(t, mt.GetCompactableSegmentGroupByCollection())
		require.False(t, mt.HasCompactableSegment(emptyCollID))
		require.False(t, mt.HasCompactableSegment(onlyGrowingColl))
		require.False(t, mt.HasCompactableSegment(compactingCollID))

		p := NewL0CompactionPolicy(mt, allocator.NewMockAllocator(t))
		// Keep LastRefresh fresh (now) so Read() could not evict them;
		// eviction on the first Trigger proves ClearMissCached ran.
		p.OnCollectionUpdate(emptyCollID)
		p.OnCollectionUpdate(onlyGrowingColl)
		p.OnCollectionUpdate(compactingCollID)
		require.ElementsMatch(t, []int64{emptyCollID, onlyGrowingColl, compactingCollID}, p.ActiveCollections.GetActiveCollections())

		events, err := p.Trigger(context.Background())
		require.NoError(t, err)
		assert.Empty(t, events)
		assert.Empty(t, p.ActiveCollections.GetActiveCollections())
	})
}

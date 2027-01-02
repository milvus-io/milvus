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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type stubCompactionProtection struct {
	blocked map[int64]bool
}

func (s stubCompactionProtection) IsSegmentCompactionProtected(int64) bool { return false }
func (s stubCompactionProtection) IsCollectionCompactionBlocked(collectionID int64) bool {
	return s.blocked[collectionID]
}

type stubPKUniqueJobFence struct {
	blocked   map[int64]bool
	ttlPaused map[int64]bool
}

func (s stubPKUniqueJobFence) IsCollectionCompactionBlocked(collectionID int64) bool {
	return s.blocked[collectionID]
}

func (s stubPKUniqueJobFence) IsCollectionTTLCompactionPaused(collectionID int64) bool {
	return s.ttlPaused[collectionID]
}

func TestMeta_PKUniqueJobFenceSplit(t *testing.T) {
	const (
		snapshotColl  int64 = 100
		uniqueJobColl int64 = 200
		bothColl      int64 = 300
		freeColl      int64 = 400
	)

	m := &Meta{}
	// Zero state: neither protection nor fence installed.
	assert.False(t, m.IsSnapshotCompactionBlocked(snapshotColl))
	assert.False(t, m.IsPKUniqueJobCompactionBlocked(uniqueJobColl))
	assert.False(t, m.IsCollectionCompactionBlocked(bothColl))
	assert.False(t, m.IsCollectionTTLCompactionPaused(uniqueJobColl))

	// Snapshot protection only.
	m.CompactionProtection = stubCompactionProtection{
		blocked: map[int64]bool{snapshotColl: true, bothColl: true},
	}
	assert.True(t, m.IsSnapshotCompactionBlocked(snapshotColl))
	assert.False(t, m.IsPKUniqueJobCompactionBlocked(snapshotColl))
	assert.True(t, m.IsCollectionCompactionBlocked(snapshotColl))
	assert.False(t, m.IsCollectionTTLCompactionPaused(snapshotColl))

	// Add PKUniqueJobFence.
	m.SetPKUniqueJobFence(stubPKUniqueJobFence{
		blocked:   map[int64]bool{uniqueJobColl: true, bothColl: true},
		ttlPaused: map[int64]bool{uniqueJobColl: true, bothColl: true},
	})
	assert.True(t, m.IsSnapshotCompactionBlocked(snapshotColl))
	assert.False(t, m.IsPKUniqueJobCompactionBlocked(snapshotColl))
	assert.True(t, m.IsCollectionCompactionBlocked(snapshotColl))
	assert.False(t, m.IsCollectionTTLCompactionPaused(snapshotColl))

	assert.False(t, m.IsSnapshotCompactionBlocked(uniqueJobColl))
	assert.True(t, m.IsPKUniqueJobCompactionBlocked(uniqueJobColl))
	assert.True(t, m.IsCollectionCompactionBlocked(uniqueJobColl))
	assert.True(t, m.IsCollectionTTLCompactionPaused(uniqueJobColl))

	assert.True(t, m.IsSnapshotCompactionBlocked(bothColl))
	assert.True(t, m.IsPKUniqueJobCompactionBlocked(bothColl))
	assert.True(t, m.IsCollectionCompactionBlocked(bothColl))
	assert.True(t, m.IsCollectionTTLCompactionPaused(bothColl))

	assert.False(t, m.IsSnapshotCompactionBlocked(freeColl))
	assert.False(t, m.IsPKUniqueJobCompactionBlocked(freeColl))
	assert.False(t, m.IsCollectionCompactionBlocked(freeColl))
	assert.False(t, m.IsCollectionTTLCompactionPaused(freeColl))

	// Clearing fence with nil must not panic and leaves snapshot protection intact.
	m.SetPKUniqueJobFence(nil)
	assert.True(t, m.IsSnapshotCompactionBlocked(bothColl))
	assert.False(t, m.IsPKUniqueJobCompactionBlocked(bothColl))
	assert.True(t, m.IsCollectionCompactionBlocked(bothColl))
	assert.False(t, m.IsCollectionTTLCompactionPaused(bothColl))
	assert.False(t, m.IsCollectionCompactionBlocked(uniqueJobColl))
}

func TestMeta_ValidateSegmentStateBeforeCompleteCompactionMutation_PKUniqueJobFence(t *testing.T) {
	const (
		snapshotColl  int64 = 100
		uniqueJobColl int64 = 200
		freeColl      int64 = 300
	)

	m, err := NewMemoryMeta(t)
	require.NoError(t, err)
	m.CompactionProtection = stubCompactionProtection{
		blocked: map[int64]bool{snapshotColl: true},
	}
	m.SetPKUniqueJobFence(stubPKUniqueJobFence{
		blocked: map[int64]bool{uniqueJobColl: true},
	})

	ctx := context.Background()
	addSeg := func(segID, collID int64, level datapb.SegmentLevel) {
		require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
			ID:           segID,
			CollectionID: collID,
			PartitionID:  10,
			Level:        level,
			State:        commonpb.SegmentState_Flushed,
		})))
	}
	addSeg(1, snapshotColl, datapb.SegmentLevel_L0)
	addSeg(2, snapshotColl, datapb.SegmentLevel_L1)
	addSeg(3, uniqueJobColl, datapb.SegmentLevel_L0)
	addSeg(4, uniqueJobColl, datapb.SegmentLevel_L1)
	addSeg(5, freeColl, datapb.SegmentLevel_L0)
	addSeg(6, freeColl, datapb.SegmentLevel_L1)

	for _, l0Type := range []datapb.CompactionType{
		datapb.CompactionType_Level0DeleteCompaction,
		datapb.CompactionType_RestoreLevel0DeleteCompaction,
	} {
		t.Run(l0Type.String()+" blocked by PKUniqueJobFence", func(t *testing.T) {
			err := m.ValidateSegmentStateBeforeCompleteCompactionMutation(&datapb.CompactionTask{
				PlanID:        1001,
				Type:          l0Type,
				CollectionID:  uniqueJobColl,
				InputSegments: []int64{3},
			})
			require.ErrorIs(t, err, merr.ErrCompactionBlocked)
			assert.Contains(t, err.Error(), "active primary key unique job")
			assert.NotContains(t, err.Error(), "pending snapshot")
		})

		t.Run(l0Type.String()+" still allowed under snapshot protection", func(t *testing.T) {
			err := m.ValidateSegmentStateBeforeCompleteCompactionMutation(&datapb.CompactionTask{
				PlanID:        1002,
				Type:          l0Type,
				CollectionID:  snapshotColl,
				InputSegments: []int64{1},
			})
			require.NoError(t, err)
		})
	}

	t.Run("MixCompaction distinguishes PKUniqueJobFence vs snapshot rejection text", func(t *testing.T) {
		err := m.ValidateSegmentStateBeforeCompleteCompactionMutation(&datapb.CompactionTask{
			PlanID:        2001,
			Type:          datapb.CompactionType_MixCompaction,
			CollectionID:  uniqueJobColl,
			InputSegments: []int64{4},
		})
		require.ErrorIs(t, err, merr.ErrCompactionBlocked)
		assert.Contains(t, err.Error(), "active primary key unique job")
		assert.NotContains(t, err.Error(), "pending snapshot")

		err = m.ValidateSegmentStateBeforeCompleteCompactionMutation(&datapb.CompactionTask{
			PlanID:        2002,
			Type:          datapb.CompactionType_MixCompaction,
			CollectionID:  snapshotColl,
			InputSegments: []int64{2},
		})
		require.ErrorIs(t, err, merr.ErrCompactionBlocked)
		assert.Contains(t, err.Error(), "pending snapshot or unloaded snapshot RefIndex")

		err = m.ValidateSegmentStateBeforeCompleteCompactionMutation(&datapb.CompactionTask{
			PlanID:        2003,
			Type:          datapb.CompactionType_MixCompaction,
			CollectionID:  freeColl,
			InputSegments: []int64{6},
		})
		require.NoError(t, err)
	})
}

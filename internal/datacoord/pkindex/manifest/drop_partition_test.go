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

package manifest

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/proto/pkindexpb"
)

func TestManifestDroppedPartitionsFlushAndCompaction(t *testing.T) {
	ctx := context.Background()
	meta := NewFakeMetaStore()
	store := NewFakeObjectStore()
	mgr := New(meta, store, "files")
	meta.AssignPChannel("p", 1)

	// 1. Flush with empty SSTs clears DroppedPartitions (no SSTs exist to hold dropped rows).
	m1, err := mgr.CommitFlush(ctx, &pkindexpb.CommitFlushRequest{
		CollectionId:       1,
		IndexId:            2,
		Vchannel:           "p_1v0",
		PchannelTerm:       1,
		CheckpointTimeTick: 10,
		AddDroppedPartitions: []*pkindexpb.DroppedPartition{
			{PartitionId: 20, DropTimeTick: 10},
		},
	})
	require.NoError(t, err)
	assert.Empty(t, m1.GetDroppedPartitions())

	// 2. Flush adding SST 1 and unsorted/duplicate drop markers -> sorted, deduplicated keeping max TT.
	m2, err := mgr.CommitFlush(ctx, &pkindexpb.CommitFlushRequest{
		CollectionId:       1,
		IndexId:            2,
		Vchannel:           "p_1v0",
		PchannelTerm:       1,
		CheckpointTimeTick: 50,
		AddSsts:            []*pkindexpb.SSTRef{{Id: 1, Size: 100}},
		AddDroppedPartitions: []*pkindexpb.DroppedPartition{
			{PartitionId: 30, DropTimeTick: 40},
			{PartitionId: 10, DropTimeTick: 30},
			{PartitionId: 30, DropTimeTick: 45},
		},
	})
	require.NoError(t, err)
	require.Len(t, m2.GetDroppedPartitions(), 2)
	assert.EqualValues(t, 10, m2.GetDroppedPartitions()[0].GetPartitionId())
	assert.EqualValues(t, 30, m2.GetDroppedPartitions()[0].GetDropTimeTick())
	assert.EqualValues(t, 30, m2.GetDroppedPartitions()[1].GetPartitionId())
	assert.EqualValues(t, 45, m2.GetDroppedPartitions()[1].GetDropTimeTick())

	// 3. Concurrent flush prepends SST 2 and adds newer drop P40@80 AND P10@90 while compaction
	//    planned on [SST 1] at checkpoint=50 is running.
	m3, err := mgr.CommitFlush(ctx, &pkindexpb.CommitFlushRequest{
		CollectionId:       1,
		IndexId:            2,
		Vchannel:           "p_1v0",
		PchannelTerm:       1,
		CheckpointTimeTick: 100,
		AddSsts:            []*pkindexpb.SSTRef{{Id: 2, Size: 100}},
		AddDroppedPartitions: []*pkindexpb.DroppedPartition{
			{PartitionId: 40, DropTimeTick: 80},
			{PartitionId: 10, DropTimeTick: 90},
		},
	})
	require.NoError(t, err)
	require.Len(t, m3.GetDroppedPartitions(), 3)

	// 4. Tail-reaching full compaction planned at checkpoint=50 retires P30@45 (<=50)
	//    while preserving P10@90 (>50) and P40@80 (not in RetiredPartitions).
	comp := Compaction{
		Inputs:                 []int64{1},
		Outputs:                []*pkindexpb.SSTRef{{Id: 10, Size: 50, MinKey: []byte("a"), MaxKey: []byte("z"), SortedRunId: 5}},
		PlanCheckpointTimeTick: 50,
		RetiredPartitions:      []int64{10, 30},
	}
	m4, err := mgr.CommitCompaction(ctx, 1, 2, "p_1v0", comp)
	require.NoError(t, err)
	require.Len(t, m4.GetDroppedPartitions(), 2)
	assert.EqualValues(t, 10, m4.GetDroppedPartitions()[0].GetPartitionId())
	assert.EqualValues(t, 90, m4.GetDroppedPartitions()[0].GetDropTimeTick())
	assert.EqualValues(t, 40, m4.GetDroppedPartitions()[1].GetPartitionId())
	assert.EqualValues(t, 80, m4.GetDroppedPartitions()[1].GetDropTimeTick())

	// 5. Retry of the same compaction is idempotent via isAppliedCompaction.
	m4Retry, err := mgr.CommitCompaction(ctx, 1, 2, "p_1v0", comp)
	require.NoError(t, err)
	assert.Equal(t, m4.GetVersion(), m4Retry.GetVersion())

	// 6. isAppliedCompaction must NOT treat a non-retiring compaction as applied when
	//    covered drop markers are still present in cur.
	curStillDropped := &pkindexpb.Manifest{
		Ssts: []*pkindexpb.SSTRef{{Id: 10, SortedRunId: 5}},
		DroppedPartitions: []*pkindexpb.DroppedPartition{
			{PartitionId: 30, DropTimeTick: 45},
		},
	}
	assert.False(t, isAppliedCompaction(curStillDropped, comp))

	// 7. Reset flush drops markers with drop_time_tick <= reset_time_tick while keeping > reset_time_tick.
	m5, err := mgr.CommitFlush(ctx, &pkindexpb.CommitFlushRequest{
		CollectionId:       1,
		IndexId:            2,
		Vchannel:           "p_1v0",
		PchannelTerm:       1,
		CheckpointTimeTick: 200,
		ResetTimeTick:      150,
		AddSsts:            []*pkindexpb.SSTRef{{Id: 20, Size: 50}},
		AddDroppedPartitions: []*pkindexpb.DroppedPartition{
			{PartitionId: 50, DropTimeTick: 180},
		},
	})
	require.NoError(t, err)
	require.Len(t, m5.GetDroppedPartitions(), 1)
	assert.EqualValues(t, 50, m5.GetDroppedPartitions()[0].GetPartitionId())
	assert.EqualValues(t, 180, m5.GetDroppedPartitions()[0].GetDropTimeTick())

	// 8. Compaction producing empty SST list clears DroppedPartitions.
	m6, err := mgr.CommitCompaction(ctx, 1, 2, "p_1v0", Compaction{
		Inputs:                 []int64{20},
		Outputs:                nil,
		PlanCheckpointTimeTick: 200,
		RetiredPartitions:      []int64{50},
	})
	require.NoError(t, err)
	assert.Empty(t, m6.GetSsts())
	assert.Empty(t, m6.GetDroppedPartitions())
}

// TestCommitFlushDoesNotResurrectRetiredDropMarker verifies that once full
// compaction retires {P1, dropTT}, a subsequent CommitFlush carrying a stale
// {P1, dropTT} (dropTT <= base.CheckpointTimeTick) does NOT resurrect P1 in
// Manifest.DroppedPartitions, and a subsequent retry of the same
// CommitCompaction succeeds idempotently without ErrStaleEdit.
func TestCommitFlushDoesNotResurrectRetiredDropMarker(t *testing.T) {
	ctx := context.Background()
	meta := NewFakeMetaStore()
	store := NewFakeObjectStore()
	mgr := New(meta, store, "files")
	meta.AssignPChannel("p", 1)

	// 1. Initial flush commits SST 1 and {P1, dropTT=30} at checkpoint=50.
	m1, err := mgr.CommitFlush(ctx, &pkindexpb.CommitFlushRequest{
		CollectionId:       1,
		IndexId:            2,
		Vchannel:           "p_1v0",
		PchannelTerm:       1,
		CheckpointTimeTick: 50,
		AddSsts:            []*pkindexpb.SSTRef{{Id: 1, Size: 100}},
		AddDroppedPartitions: []*pkindexpb.DroppedPartition{
			{PartitionId: 1, DropTimeTick: 30},
		},
	})
	require.NoError(t, err)
	require.Len(t, m1.GetDroppedPartitions(), 1)

	// 2. Full compaction compacts SST 1 -> SST 10 and retires P1@30.
	comp := Compaction{
		Inputs:                 []int64{1},
		Outputs:                []*pkindexpb.SSTRef{{Id: 10, Size: 50, MinKey: []byte("a"), MaxKey: []byte("z"), SortedRunId: 5}},
		PlanCheckpointTimeTick: 50,
		RetiredPartitions:      []int64{1},
	}
	m2, err := mgr.CommitCompaction(ctx, 1, 2, "p_1v0", comp)
	require.NoError(t, err)
	assert.Empty(t, m2.GetDroppedPartitions())

	// 3. Subsequent CommitFlush at checkpoint=80 mistakenly re-sends stale P1@30
	//    (plus a legitimately new P2@60 > baseCheckpoint=50). P1@30 must be ignored;
	//    only P2@60 is added.
	m3, err := mgr.CommitFlush(ctx, &pkindexpb.CommitFlushRequest{
		CollectionId:       1,
		IndexId:            2,
		Vchannel:           "p_1v0",
		PchannelTerm:       1,
		CheckpointTimeTick: 80,
		AddSsts:            []*pkindexpb.SSTRef{{Id: 2, Size: 100}},
		AddDroppedPartitions: []*pkindexpb.DroppedPartition{
			{PartitionId: 1, DropTimeTick: 30},
			{PartitionId: 2, DropTimeTick: 60},
		},
	})
	require.NoError(t, err)
	require.Len(t, m3.GetDroppedPartitions(), 1)
	assert.EqualValues(t, 2, m3.GetDroppedPartitions()[0].GetPartitionId())
	assert.EqualValues(t, 60, m3.GetDroppedPartitions()[0].GetDropTimeTick())

	// 4. Retrying the earlier CommitCompaction against m3 succeeds idempotently
	//    (isAppliedCompaction returns true; no ErrStaleEdit).
	m3Retry, err := mgr.CommitCompaction(ctx, 1, 2, "p_1v0", comp)
	require.NoError(t, err)
	assert.Equal(t, m3.GetVersion(), m3Retry.GetVersion())
}

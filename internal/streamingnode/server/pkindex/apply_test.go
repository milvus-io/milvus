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

package pkindex

import (
	"context"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/pkindex/dedup"
	"github.com/milvus-io/milvus/internal/pkindex/engine"
)

func TestApplySkipsWritesAtOrBelowTheCommittedCheckpoint(t *testing.T) {
	ctx := context.Background()
	idx := newTestIndex(t)
	idx.lastCommitted.Store(10)

	dirtied, err := idx.Apply(ctx, Write{Puts: puts(5, 1), TimeTick: 10})
	require.NoError(t, err)
	assert.False(t, dirtied)
	assert.Zero(t, idx.segmentOf(t, 1), "a write at the checkpoint is in the committed tables already")

	dirtied, err = idx.Apply(ctx, Write{Puts: puts(5, 1), TimeTick: 11})
	require.NoError(t, err)
	assert.True(t, dirtied, "the first write since the last rotate")
	assert.EqualValues(t, 5, idx.segmentOf(t, 1))

	dirtied, err = idx.Apply(ctx, Write{Puts: puts(5, 2), TimeTick: 12})
	require.NoError(t, err)
	assert.False(t, dirtied, "the Index was dirty already")

	dirtied, err = idx.Apply(ctx, Write{TimeTick: 13})
	require.NoError(t, err)
	assert.False(t, dirtied, "an empty write changes nothing")
}

func TestApplyWritesDeletesBeforePuts(t *testing.T) {
	ctx := context.Background()
	idx := newTestIndex(t)

	// An insert of pk 1 with its companion delete: the same key in Deletes and Puts.
	_, err := idx.Apply(ctx, Write{Deletes: int64PKs(1), Puts: puts(7, 1), TimeTick: 5})
	require.NoError(t, err)
	assert.EqualValues(t, 7, idx.segmentOf(t, 1), "the put survives the delete of the same batch")

	// A plain delete writes a tombstone, also for a key the index never saw.
	_, err = idx.Apply(ctx, Write{Deletes: int64PKs(1, 9), TimeTick: 6})
	require.NoError(t, err)
	assert.Zero(t, idx.segmentOf(t, 1))
	assert.Zero(t, idx.segmentOf(t, 9))
	values, err := idx.eng.MultiGet(ctx, [][]byte{int64PKs(9)[0].Encode()})
	require.NoError(t, err)
	assert.Nil(t, values[0], "a tombstone reads as absent")
}

func TestApplyOnAClosedIndexReturnsClosed(t *testing.T) {
	idx := newTestIndex(t)
	require.NoError(t, idx.eng.Close())
	_, err := idx.Apply(context.Background(), Write{Puts: puts(1, 1), TimeTick: 1})
	require.Error(t, err)
	assert.True(t, errors.Is(err, engine.ErrClosed))
}

func TestApplyPutsIntoSeveralSegments(t *testing.T) {
	idx := newTestIndex(t)

	// Multiple puts into different segments in one Write.
	w := Write{Puts: append(append(puts(1, 1), puts(2, 2)...), puts(1, 3)...), TimeTick: 5}
	_, err := idx.Apply(context.Background(), w)
	require.NoError(t, err)
	assert.EqualValues(t, 1, idx.segmentOf(t, 1))
	assert.EqualValues(t, 2, idx.segmentOf(t, 2))
	assert.EqualValues(t, 1, idx.segmentOf(t, 3))
}

func TestApplyEncodesSegmentAndPartitionID(t *testing.T) {
	ctx := context.Background()
	idx := newTestIndex(t)

	// Verify encode cache keys on BOTH SegmentID and PartitionID.
	w := Write{
		Puts: []Put{
			{PK: dedup.Int64PK(1), SegmentID: 10, PartitionID: 100},
			{PK: dedup.Int64PK(2), SegmentID: 10, PartitionID: 200},
			{PK: dedup.Int64PK(3), SegmentID: 20, PartitionID: 200},
			{PK: dedup.Int64PK(4), SegmentID: 0, PartitionID: 0},
		},
		TimeTick: 5,
	}
	_, err := idx.Apply(ctx, w)
	require.NoError(t, err)
	assert.EqualValues(t, 10, idx.segmentOf(t, 1))
	assert.EqualValues(t, 100, idx.partitionOf(t, 1))
	assert.EqualValues(t, 10, idx.segmentOf(t, 2))
	assert.EqualValues(t, 200, idx.partitionOf(t, 2))
	assert.EqualValues(t, 20, idx.segmentOf(t, 3))
	assert.EqualValues(t, 200, idx.partitionOf(t, 3))
	assert.EqualValues(t, 0, idx.segmentOf(t, 4))
	assert.EqualValues(t, 0, idx.partitionOf(t, 4))
	// Confirm PK 4 is actually stored (not nil) even with SegmentID=0, PartitionID=0.
	vals, err := idx.eng.MultiGet(ctx, [][]byte{dedup.Int64PK(4).Encode()})
	require.NoError(t, err)
	assert.NotNil(t, vals[0])
}

func TestApplySinglePartitionDeleteWritesTombstoneAndRetiresInflight(t *testing.T) {
	ctx := context.Background()
	idx := newTestIndex(t)
	idx.MarkReady(ctx)

	_, err := idx.Apply(ctx, Write{
		Puts:     []Put{{PK: dedup.Int64PK(1), SegmentID: 10, PartitionID: 100}},
		TimeTick: 5,
	})
	require.NoError(t, err)

	intent, err := idx.Decider().Decide(ctx, dedup.DecideRequest{
		Kind:        dedup.KindDelete,
		PKs:         int64PKs(1),
		PartitionID: 100,
	})
	require.NoError(t, err)
	require.Equal(t, []int{0}, intent.MatchedIndices())
	intent.Appended(10)
	require.Equal(t, 1, dedup.InflightLenForTest(idx.Decider()))

	dirtied, err := idx.Apply(ctx, Write{Deletes: int64PKs(1), TimeTick: 10})
	require.NoError(t, err)
	assert.False(t, dirtied) // already dirty from tt=5
	assert.Equal(t, 0, dedup.InflightLenForTest(idx.Decider()))
	assert.Zero(t, idx.segmentOf(t, 1))
}

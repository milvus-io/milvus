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

package dedup

import (
	"context"
	"testing"

	cerrors "github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	pkroot "github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/pkindex/codec"
	"github.com/milvus-io/milvus/internal/pkindex/engine"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

func TestDeciderDroppedPartitions(t *testing.T) {
	ctx := context.Background()
	eng := NewMemoryEngine()
	d := New("v1", eng, Config{})
	defer d.Close()

	// Seed pk1 in P10 (engine), pk2 in P20 (engine), pk3 in P10 (inflight), pk4 in P20 (inflight).
	require.NoError(t, eng.Write(ctx, []engine.Mutation{
		{Key: Int64PK(1).Encode(), Value: codec.EncodePKEntry(codec.PKEntry{PartitionID: 10})},
		{Key: Int64PK(2).Encode(), Value: codec.EncodePKEntry(codec.PKEntry{PartitionID: 20})},
	}))
	w3, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(3, 4), PartitionIDs: []int64{10, 20}})
	require.NoError(t, err)
	w3.Appended(100)

	// Mark P10 as dropped (caller mutating map afterward must not affect decider).
	dropMap := map[int64]struct{}{10: {}}
	d.SetDroppedPartitions(dropMap)
	dropMap[20] = struct{}{}

	// KindPut sees pk1 (engine P10) and pk3 (inflight P10) as absent, pk2 & pk4 as present.
	putIntent, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(1, 2, 3, 4), PartitionIDs: []int64{20}})
	require.NoError(t, err)
	assert.Equal(t, int64PKs(2, 4), putIntent.CompanionDeletePKs())
	putIntent.NotAppended()

	// KindDelete(AllPartitionsID) skips pk1 & pk3, matches pk2 & pk4.
	delAll, err := d.Decide(ctx, DecideRequest{Kind: KindDelete, PKs: int64PKs(1, 2, 3, 4), PartitionID: common.AllPartitionsID})
	require.NoError(t, err)
	assert.Equal(t, []int{1, 3}, delAll.MatchedIndices())
	delAll.NotAppended()

	// KindDelete(P10) returns 0-match (immediate abort).
	delP10, err := d.Decide(ctx, DecideRequest{Kind: KindDelete, PKs: int64PKs(1, 3), PartitionID: 10})
	require.NoError(t, err)
	assert.Nil(t, delP10.MatchedIndices())
	delP10.NotAppended()

	// Clearing dropped partitions restores zero-decode fast path (even raw bytes are treated as present).
	d.SetDroppedPartitions(nil)
	require.NoError(t, eng.Write(ctx, []engine.Mutation{{Key: Int64PK(99).Encode(), Value: []byte{0x01, 0x02}}}))
	fastPut, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(99), PartitionIDs: []int64{20}})
	require.NoError(t, err)
	assert.Equal(t, int64PKs(99), fastPut.CompanionDeletePKs())
	fastPut.NotAppended()

	// Re-enabling dropped partitions decodes engine values -> corrupt bytes return ErrCorrupted.
	d.SetDroppedPartitions(map[int64]struct{}{10: {}})
	_, err = d.Decide(ctx, DecideRequest{PKs: int64PKs(99), PartitionIDs: []int64{20}})
	require.True(t, cerrors.Is(err, pkroot.ErrCorrupted), "got %v", err)
}

func TestDeciderTTLCollectionSeconds(t *testing.T) {
	ctx := context.Background()
	eng := NewMemoryEngine()
	t0 := tsoutil.ComposeTS(10_000, 0) // 10s
	d := New("v1", eng, Config{
		InitialObservedTT: t0,
		TTLMode:           TTLModeCollectionSeconds,
		TTLSeconds:        5, // expires at write_ms + 5000ms
	})
	defer d.Close()

	// Seed pk1 in engine written at t0 -> expires at 15_000_000 us.
	require.NoError(t, eng.Write(ctx, []engine.Mutation{
		{
			Key: Int64PK(1).Encode(),
			Value: codec.EncodePKEntry(codec.PKEntry{
				PartitionID: 10,
				HasExpireAt: true,
				ExpireAtUs:  codec.ExpireAtUsFromTimeTick(t0, 5),
			}),
		},
	}))

	// Write pk2 into inflightSet committed at t1 = 11_000ms -> expires at 16_000_000 us.
	t1 := tsoutil.ComposeTS(11_000, 0)
	w2, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(2), PartitionIDs: []int64{10}})
	require.NoError(t, err)
	w2.Appended(t1)

	// At observedTT = 14_999ms: both pk1 and pk2 are live.
	d.Observe(tsoutil.ComposeTS(14_999, 0), nil)
	p, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(1, 2), PartitionIDs: []int64{10}})
	require.NoError(t, err)
	assert.Equal(t, int64PKs(1, 2), p.CompanionDeletePKs())
	p.NotAppended()

	// At observedTT = 15_000ms: pk1 (engine) expired, pk2 (inflight) still live.
	d.Observe(tsoutil.ComposeTS(15_000, 0), nil)
	p, err = d.Decide(ctx, DecideRequest{PKs: int64PKs(1, 2), PartitionIDs: []int64{10}})
	require.NoError(t, err)
	assert.Equal(t, int64PKs(2), p.CompanionDeletePKs())
	p.NotAppended()

	// Delete(AllPartitions) at 15_000ms matches only pk2, not expired pk1.
	del, err := d.Decide(ctx, DecideRequest{Kind: KindDelete, PKs: int64PKs(1, 2), PartitionID: common.AllPartitionsID})
	require.NoError(t, err)
	assert.Equal(t, []int{1}, del.MatchedIndices())
	del.NotAppended()

	// At observedTT = 16_000ms (volatile TimeTick without observing pk2):
	// pk2 in inflightSet ALSO expires!
	d.Observe(tsoutil.ComposeTS(16_000, 0), nil)
	p, err = d.Decide(ctx, DecideRequest{PKs: int64PKs(1, 2), PartitionIDs: []int64{10}})
	require.NoError(t, err)
	assert.Empty(t, p.CompanionDeletePKs())
	p.NotAppended()
}

func TestDeciderTTLFieldAndNoEngineFallthrough(t *testing.T) {
	ctx := context.Background()
	eng := NewMemoryEngine()
	// observedTT == 0 must never spuriously expire even negative/zero timestamps.
	dZero := New("v0", eng, Config{TTLMode: TTLModeField})
	defer dZero.Close()
	require.NoError(t, eng.Write(ctx, []engine.Mutation{
		{Key: Int64PK(1).Encode(), Value: codec.EncodePKEntry(codec.PKEntry{PartitionID: 10, HasExpireAt: true, ExpireAtUs: -1_000_000})},
	}))
	p0, err := dZero.Decide(ctx, DecideRequest{PKs: int64PKs(1), PartitionIDs: []int64{10}})
	require.NoError(t, err)
	assert.Equal(t, int64PKs(1), p0.CompanionDeletePKs())
	p0.NotAppended()

	// Active clock at 10_000ms (10_000_000 us).
	eng2 := NewMemoryEngine()
	d := New("v2", eng2, Config{
		InitialObservedTT: tsoutil.ComposeTS(10_000, 0),
		TTLMode:           TTLModeField,
	})
	defer d.Close()

	// Seed engine:
	//   pk1: NULL (0x01, never expires)
	//   pk2: expired (10_000_000 us == safeNowUs)
	//   pk3: future (20_000_000 us)
	//   pk4: negative (-500 us, expired)
	//   pk5: LIVE (NULL) in engine, soon overwritten in inflightSet with an EXPIRED ttl_field!
	require.NoError(t, eng2.Write(ctx, []engine.Mutation{
		{Key: Int64PK(1).Encode(), Value: codec.EncodePKEntry(codec.PKEntry{PartitionID: 10})},
		{Key: Int64PK(2).Encode(), Value: codec.EncodePKEntry(codec.PKEntry{PartitionID: 10, HasExpireAt: true, ExpireAtUs: 10_000_000})},
		{Key: Int64PK(3).Encode(), Value: codec.EncodePKEntry(codec.PKEntry{PartitionID: 10, HasExpireAt: true, ExpireAtUs: 20_000_000})},
		{Key: Int64PK(4).Encode(), Value: codec.EncodePKEntry(codec.PKEntry{PartitionID: 10, HasExpireAt: true, ExpireAtUs: -500})},
		{Key: Int64PK(5).Encode(), Value: codec.EncodePKEntry(codec.PKEntry{PartitionID: 10})},
	}))

	// Overwrite pk5 in inflightSet with an already-expired timestamp (5_000_000 us < 10_000_000 us).
	w5, err := d.Decide(ctx, DecideRequest{
		PKs:          int64PKs(5),
		PartitionIDs: []int64{10},
		Expirations:  []Expiration{{HasExpireAt: true, ExpireAtUs: 5_000_000}},
	})
	require.NoError(t, err)
	assert.Equal(t, int64PKs(5), w5.CompanionDeletePKs())
	w5.Appended(tsoutil.ComposeTS(10_001, 0))

	// Subsequent Decide on [1, 2, 3, 4, 5]:
	//   pk1 (NULL): LIVE
	//   pk2 (expired): ABSENT
	//   pk3 (future): LIVE
	//   pk4 (negative): ABSENT
	//   pk5 (expired in inflightSet): ABSENT — MUST NOT fall through to engine's older NULL row!
	p, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(1, 2, 3, 4, 5), PartitionIDs: []int64{10}})
	require.NoError(t, err)
	assert.Equal(t, int64PKs(1, 3), p.CompanionDeletePKs())
	p.NotAppended()

	// Single-partition Delete on [1, 2, 3, 4, 5] in P10 matches only [0, 2] (pk1, pk3).
	del, err := d.Decide(ctx, DecideRequest{Kind: KindDelete, PKs: int64PKs(1, 2, 3, 4, 5), PartitionID: 10})
	require.NoError(t, err)
	assert.Equal(t, []int{0, 2}, del.MatchedIndices())
	del.NotAppended()

	// Mismatched Expirations length rejected.
	_, err = d.Decide(ctx, DecideRequest{
		PKs:          int64PKs(1, 2),
		PartitionIDs: []int64{10},
		Expirations:  []Expiration{{HasExpireAt: true, ExpireAtUs: 100}},
	})
	require.True(t, cerrors.Is(err, errExpirationCountMismatch))
}

func TestDecideNowTimeTickExpiresWithoutAdvancingObserved(t *testing.T) {
	ctx := context.Background()
	eng := NewMemoryEngine()
	tt10 := tsoutil.ComposeTS(10_000, 0)
	tt15 := tsoutil.ComposeTS(15_000, 0) // past 10s + 2s TTL

	d := New("ch1", eng, Config{
		InitialObservedTT: tt10,
		TTLMode:           TTLModeCollectionSeconds,
		TTLSeconds:        2,
	})
	defer d.Close()

	// Write pk=1 into engine with expireAt = 12s while observedTT stays at 10s
	// (simulating an idle replica-recovery channel with no persisted ticks).
	require.NoError(t, eng.Write(ctx, []engine.Mutation{
		{Key: Int64PK(1).Encode(), Value: codec.EncodePKEntry(codec.PKEntry{
			PartitionID: 10,
			HasExpireAt: true,
			ExpireAtUs:  12_000_000,
		})},
	}))

	// Without NowTimeTick, observedTT=10s < 12s -> pk=1 is still live.
	w1, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(1), PartitionIDs: []int64{10}, RejectOnConflict: true})
	require.NoError(t, err)
	assert.Equal(t, []int{0}, w1.ConflictIndices())

	// With NowTimeTick=15s (from WriteAheadBuffer.LatestTimeTick), pk=1 is expired
	// for both KindPut and KindDelete without advancing inflightSet.observed!
	w2, err := d.Decide(ctx, DecideRequest{
		PKs:              int64PKs(1),
		PartitionIDs:     []int64{10},
		RejectOnConflict: true,
		NowTimeTick:      tt15,
	})
	require.NoError(t, err)
	assert.Empty(t, w2.ConflictIndices())
	w2.NotAppended()

	del, err := d.Decide(ctx, DecideRequest{
		Kind:        KindDelete,
		PKs:         int64PKs(1),
		PartitionID: 10,
		NowTimeTick: tt15,
	})
	require.NoError(t, err)
	assert.Empty(t, del.MatchedIndices())

	// Verify Rule A: WaitUntil(tt15) still returns *WaitError because NowTimeTick
	// never advances inflightSet.observed.
	d.WaitUntil(tt15)
	_, err = d.Decide(ctx, DecideRequest{PKs: int64PKs(1), PartitionIDs: []int64{10}, NowTimeTick: tt15})
	var waitErr *WaitError
	require.ErrorAs(t, err, &waitErr)
}

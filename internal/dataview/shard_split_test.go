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

package dataview

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
)

func TestDataViewSplitSourceRetentionAndDrainingFlush(t *testing.T) {
	ctx := t.Context()
	catalog := &fakeDataViewCatalog{}
	m := NewManager(catalog, nil).(*dataViewManager)

	// Uncreated collection returns error from BeginSplitViewUpdate.
	_, _, _, _, _, err := m.BeginSplitViewUpdate(ctx, 999)
	require.Error(t, err)

	_, err = m.OnCreateCollection(ctx, CreateCollectionDataViewEvent{
		CollectionID:    1,
		VChannels:       []string{"p0_1v0"},
		TransformStarts: map[string]uint64{"p0_1v0": 20},
	})
	require.NoError(t, err)

	// Publish prewarm target shards (SwitchTimeTick == 0) alongside S.
	_, next, commit, abort, _, err := m.BeginSplitViewUpdate(ctx, 1)
	require.NoError(t, err)
	next.Shards = append(next.Shards,
		&viewpb.DataViewOfShard{
			Vchannel:                             "p1_1v1",
			CompactedTransformStartAfterTimetick: 18,
			GrowingTransformStartAfterTimetick:   20,
			SplitSource:                          &viewpb.SplitSource{ParentVchannel: "p0_1v0", GrowingStartAfterTimetick: 20, SwitchTimetick: 0},
		},
		&viewpb.DataViewOfShard{
			Vchannel:                             "p2_1v2",
			CompactedTransformStartAfterTimetick: 20,
			GrowingTransformStartAfterTimetick:   20,
			SplitSource:                          &viewpb.SplitSource{ParentVchannel: "p0_1v0", GrowingStartAfterTimetick: 20, SwitchTimetick: 0},
		},
	)
	require.NoError(t, commit())
	abort()
	require.NoError(t, m.GarbageCollect(ctx, 1, 1))

	// Prewarm shards do not retain their own target pchannels, but pin S on p0.
	require.Empty(t, m.DataViewRetention("p1"))
	require.Empty(t, m.DataViewRetention("p2"))
	require.Equal(t, map[string]uint64{"p0_1v0": 18}, m.DataViewRetention("p0"))

	// Cut over: remove S and set SplitSource.SwitchTimetick = 50 on T1/T2.
	_, next, commit, abort, _, err = m.BeginSplitViewUpdate(ctx, 1)
	require.NoError(t, err)
	next.Shards = []*viewpb.DataViewOfShard{
		{
			Vchannel:                             "p1_1v1",
			CompactedTransformStartAfterTimetick: 20,
			GrowingTransformStartAfterTimetick:   60,
			SplitSource:                          &viewpb.SplitSource{ParentVchannel: "p0_1v0", GrowingStartAfterTimetick: 20, SwitchTimetick: 50},
		},
		{
			Vchannel:                             "p2_1v2",
			CompactedTransformStartAfterTimetick: 20,
			GrowingTransformStartAfterTimetick:   60,
			SplitSource:                          &viewpb.SplitSource{ParentVchannel: "p0_1v0", GrowingStartAfterTimetick: 20, SwitchTimetick: 50},
		},
	}
	require.NoError(t, commit())
	abort()
	require.NoError(t, m.GarbageCollect(ctx, 1, 1))

	// S is no longer in view.Shards, yet DataViewRetention("p0") still pins S at 20.
	require.Equal(t, map[string]uint64{"p0_1v0": 20}, m.DataViewRetention("p0"))
	require.Equal(t, map[string]uint64{"p1_1v1": 20}, m.DataViewRetention("p1"))

	// Tail flush from switched-out S with SplitTargetVchannel="p1_1v1" is remapped
	// into p1_1v1 without regressing its transform frontier (empty target had a=20),
	// and SplitSource.GrowingStartAfterTimetick advances capped at SwitchTimeTick (50).
	flushView, commitFlush, abortFlush, err := m.PrepareFlush(ctx, FlushDataViewEvent{
		CollectionID:           1,
		GrowingTransformStarts: map[string]uint64{"p0_1v0": 70, "p1_1v1": 65},
		Segments: []LoadableSegment{{
			SegmentID:                   101,
			PartitionID:                 7,
			VChannel:                    "p0_1v0",
			SplitTargetVchannel:         "p1_1v1",
			ManifestVersion:             1,
			TransformStartAfterTimetick: 35,
		}},
	})
	require.NoError(t, err)
	commitFlush()
	abortFlush()
	require.Len(t, flushView.GetShards(), 2)
	for _, sh := range flushView.GetShards() {
		require.EqualValues(t, 50, sh.GetSplitSource().GetGrowingStartAfterTimetick())
		if sh.GetVchannel() == "p1_1v1" {
			require.Len(t, sh.GetPartitions(), 1)
			require.Equal(t, []int64{101}, sh.GetPartitions()[0].GetSegmentIds())
			require.EqualValues(t, 35, sh.GetCompactedTransformStartAfterTimetick())
			require.EqualValues(t, 65, sh.GetGrowingTransformStartAfterTimetick())
		} else {
			require.EqualValues(t, 50, sh.GetCompactedTransformStartAfterTimetick())
		}
	}

	// Clear SplitSource (FinishShardSplitDrain) -> GC releases S retention on p0.
	_, next, commit, abort, _, err = m.BeginSplitViewUpdate(ctx, 1)
	require.NoError(t, err)
	for _, sh := range next.GetShards() {
		sh.SplitSource = nil
		sh.CompactedTransformStartAfterTimetick = 50
		for _, p := range sh.GetPartitions() {
			for i := range p.SegmentTransformStartAfterTimeticks {
				p.SegmentTransformStartAfterTimeticks[i] = 50
			}
		}
	}
	require.NoError(t, commit())
	abort()
	require.NoError(t, m.GarbageCollect(ctx, 1, 1))
	require.Empty(t, m.DataViewRetention("p0"))
	require.Equal(t, map[string]uint64{"p1_1v1": 50}, m.DataViewRetention("p1"))
}

func TestDataViewQuarantineSyncsCommittedViewBeforeConcurrentFlush(t *testing.T) {
	ctx := t.Context()
	catalog := &fakeDataViewCatalog{}
	m := NewManager(catalog, nil).(*dataViewManager)
	_, err := m.OnCreateCollection(ctx, CreateCollectionDataViewEvent{
		CollectionID:    7,
		VChannels:       []string{"s"},
		TransformStarts: map[string]uint64{"s": 10},
	})
	require.NoError(t, err)

	// Simulate an ambiguous split view write that committed in catalog but lost its response.
	_, next, _, _, quarantine, err := m.BeginSplitViewUpdate(ctx, 7)
	require.NoError(t, err)
	next.Shards = []*viewpb.DataViewOfShard{
		{Vchannel: "a", GrowingTransformStartAfterTimetick: 40, CompactedTransformStartAfterTimetick: 10, SplitSource: &viewpb.SplitSource{ParentVchannel: "s", GrowingStartAfterTimetick: 10, SwitchTimetick: 35}},
		{Vchannel: "b", GrowingTransformStartAfterTimetick: 40, CompactedTransformStartAfterTimetick: 10, SplitSource: &viewpb.SplitSource{ParentVchannel: "s", GrowingStartAfterTimetick: 10, SwitchTimetick: 35}},
	}
	require.NoError(t, catalog.Update(ctx, metastore.SaveDataView(next)))
	quarantine()

	// Subscribe to state.changed before quarantine sync triggers; A-H3 ensures
	// syncQuarantinedStateLocked fires NotifyAll once after inserting missing
	// catalog versions so waiters are never stranded.
	state := m.states[7]
	state.mu.Lock()
	beforeChanged := state.changed.Listen(syncutil.VersionedListenAtLatest)
	state.mu.Unlock()

	latestRef, err := m.Latest(ctx, 7)
	require.NoError(t, err)
	require.True(t, proto.Equal(next.GetDataVersion(), latestRef.Version()))
	latestRef.Deref()
	select {
	case <-beforeChanged.WaitChan():
	default:
		t.Fatal("expected state.changed notification after quarantine catalog sync")
	}

	// Concurrent PrepareFlush sees the synced post-switch view and remaps draining
	// source segment 88 onto target "a" instead of resurrecting "s".
	flushed, commitFlush, abortFlush, err := m.PrepareFlush(ctx, FlushDataViewEvent{
		CollectionID:           7,
		GrowingTransformStarts: map[string]uint64{"s": 35},
		Segments:               []LoadableSegment{{SegmentID: 88, PartitionID: 1, VChannel: "s", SplitTargetVchannel: "a", ManifestVersion: 1, TransformStartAfterTimetick: 20}},
	})
	require.NoError(t, err)
	require.NoError(t, catalog.Update(ctx, metastore.SaveDataView(flushed)))
	commitFlush()
	abortFlush()
	require.Len(t, flushed.GetShards(), 2)
	for _, sh := range flushed.GetShards() {
		require.NotEqual(t, "s", sh.GetVchannel())
		if sh.GetVchannel() == "a" {
			require.Equal(t, []int64{88}, sh.GetPartitions()[0].GetSegmentIds())
		}
	}
}

func TestDataViewDrainingSplitSourceGrowingStartClampedByPendingConstraint(t *testing.T) {
	ctx := t.Context()
	catalog := &fakeDataViewCatalog{}
	m := NewManager(catalog, nil, WithPendingTransformProjector(func(_ context.Context, _ *viewpb.DataViewOfCollection) (map[string]uint64, error) {
		return map[string]uint64{"p1_1v1": 35}, nil
	})).(*dataViewManager)

	_, err := m.OnCreateCollection(ctx, CreateCollectionDataViewEvent{
		CollectionID:    11,
		VChannels:       []string{"p0_1v0"},
		TransformStarts: map[string]uint64{"p0_1v0": 20},
	})
	require.NoError(t, err)

	_, next, commit, abort, _, err := m.BeginSplitViewUpdate(ctx, 11)
	require.NoError(t, err)
	next.Shards = []*viewpb.DataViewOfShard{
		{
			Vchannel:                             "p1_1v1",
			CompactedTransformStartAfterTimetick: 20,
			GrowingTransformStartAfterTimetick:   60,
			SplitSource:                          &viewpb.SplitSource{ParentVchannel: "p0_1v0", GrowingStartAfterTimetick: 20, SwitchTimetick: 50},
		},
		{
			Vchannel:                             "p2_1v2",
			CompactedTransformStartAfterTimetick: 20,
			GrowingTransformStartAfterTimetick:   60,
			SplitSource:                          &viewpb.SplitSource{ParentVchannel: "p0_1v0", GrowingStartAfterTimetick: 20, SwitchTimetick: 50},
		},
	}
	require.NoError(t, commit())
	abort()

	// event.GrowingTransformStarts stays untouched by remapDrainingSplitFlush, and
	// advanceTransformFrontiers clamps p1_1v1's SplitSource.GrowingStartAfterTimetick
	// to constraints["p1_1v1"]=35 while advancing unconstrained p2_1v2 to SwitchTimetick=50.
	starts := map[string]uint64{"p0_1v0": 70, "p1_1v1": 65}
	flushView, commitFlush, abortFlush, err := m.PrepareFlush(ctx, FlushDataViewEvent{
		CollectionID:           11,
		GrowingTransformStarts: starts,
	})
	require.NoError(t, err)
	commitFlush()
	abortFlush()
	require.Equal(t, map[string]uint64{"p0_1v0": 70, "p1_1v1": 65}, starts)
	for _, sh := range flushView.GetShards() {
		if sh.GetVchannel() == "p1_1v1" {
			require.EqualValues(t, 35, sh.GetSplitSource().GetGrowingStartAfterTimetick())
			require.EqualValues(t, 35, sh.GetCompactedTransformStartAfterTimetick())
		} else {
			require.EqualValues(t, 50, sh.GetSplitSource().GetGrowingStartAfterTimetick())
			require.EqualValues(t, 50, sh.GetCompactedTransformStartAfterTimetick())
		}
	}
}

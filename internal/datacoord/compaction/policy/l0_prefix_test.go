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

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/compaction/view"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/metacache"
	kvstreamingnode "github.com/milvus-io/milvus/internal/metastore/kv/streamingnode"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestL0CompleteMaterializedPrefix(t *testing.T) {
	require.NoError(t, Params.Save(Params.ProxyCfg.PKUpdateEnabled.Key, "true"))
	defer Params.Reset(Params.ProxyCfg.PKUpdateEnabled.Key)
	for _, tc := range []struct {
		name                     string
		all, reserved, straddles bool
		want                     map[int64][]int64
	}{
		{name: "private scopes", want: map[int64][]int64{1: {10}, 2: {11}}},
		{name: "all scopes", all: true, want: map[int64][]int64{-1: {10, 11, 12}}},
		{name: "reserved private input blocks its scope", reserved: true, want: map[int64][]int64{2: {11}}},
		{name: "reserved input blocks all scopes", all: true, reserved: true, want: map[int64][]int64{}},
		{name: "straddling input preserves complete prefix", straddles: true, want: map[int64][]int64{1: {10}, 2: {11}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := metacache.NewMetaStore(nil)
			mt := &meta.Meta{Ctx: t.Context(), Segments: meta.NewSegmentsInfo(store), MetaStore: store, StreamingNodeCatalog: kvstreamingnode.NewCataLog(nil)}
			store.PutCollection(&meta.CollectionInfo{ID: 100, Schema: &schemapb.CollectionSchema{}})
			add := func(id, part int64, start, end uint64, reserved bool) {
				seg := meta.NewSegmentInfo(&datapb.SegmentInfo{
					ID:            id,
					CollectionID:  100,
					PartitionID:   part,
					InsertChannel: "p1_100v0",
					Level:         datapb.SegmentLevel_L0,
					State:         commonpb.SegmentState_Flushed,
					StartPosition: &msgpb.MsgPosition{Timestamp: start},
					DmlPosition:   &msgpb.MsgPosition{Timestamp: end},
				})
				seg.IsCompacting = reserved
				mt.Segments.SetSegment(id, seg)
			}
			add(10, 1, 90, 100, tc.reserved)
			add(11, 2, 120, 130, false)
			start := uint64(210)
			if tc.straddles {
				start = 190
			}
			add(13, 1, start, 220, false)
			if tc.all {
				add(12, -1, 150, 160, false)
			}
			read := mockey.Mock(mockey.GetMethod(mt.StreamingNodeCatalog, "GetVChannelBases")).To(func(_ context.Context, channels []string) (map[string]*streamingpb.VChannelMeta, error) {
				require.Equal(t, []string{"p1_100v0"}, channels)
				return map[string]*streamingpb.VChannelMeta{"p1_100v0": {Vchannel: "p1_100v0", TransformMaterializedTimeTick: 200}}, nil
			}).Build()
			defer read.UnPatch()
			alloc := allocator.NewMockAllocator(t)
			alloc.EXPECT().AllocID(mock.Anything).Return(int64(1), nil)
			p := NewL0CompactionPolicy(mt, alloc)
			check := func(views []view.CompactionView) {
				got := map[int64][]int64{}
				for _, v := range views {
					for _, s := range v.GetSegmentsView() {
						got[v.GetGroupLabel().PartitionID] = append(got[v.GetGroupLabel().PartitionID], s.ID)
					}
				}
				require.Len(t, got, len(tc.want))
				for part, ids := range tc.want {
					require.ElementsMatch(t, ids, got[part])
				}
			}
			events, err := p.Trigger(t.Context())
			require.NoError(t, err)
			var views []view.CompactionView
			for _, vs := range events {
				views = append(views, vs...)
			}
			check(views)
			views, _, err = p.TriggerOneCollection(t.Context(), 100)
			require.NoError(t, err)
			check(views)
		})
	}
}

func TestL0PrefixWholeIntervals(t *testing.T) {
	pick := func(in []*meta.SegmentInfo, m0 uint64) ([]*meta.SegmentInfo, uint64) {
		sortL0Inputs(in)
		return pickL0Prefix(in, m0)
	}
	seg := func(id int64, from, to uint64, mib int64) *meta.SegmentInfo {
		return meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID:            id,
			Level:         datapb.SegmentLevel_L0,
			StartPosition: &msgpb.MsgPosition{Timestamp: from},
			DmlPosition:   &msgpb.MsgPosition{Timestamp: to},
			Stats:         &datapb.Statistics{DeltaBinlogSize: mib << 20, DeltaBinlogCount: 1},
		})
	}
	a, b, c, d := seg(1, 10, 20, 20), seg(2, 15, 30, 16), seg(3, 31, 40, 20), seg(4, 38, 50, 16)
	picked, through := pick([]*meta.SegmentInfo{d, b, c, a}, 60)
	require.Equal(t, []*meta.SegmentInfo{a, b}, picked)
	require.EqualValues(t, 30, through)
	c.StartPosition.Timestamp = 30
	last := seg(5, 51, 53, 1)
	picked, through = pick([]*meta.SegmentInfo{last, d, a, c, b}, 60)
	require.Len(t, picked, 4)
	require.EqualValues(t, 50, through)
	last.CommitTimestamp = 45
	picked, through = pick([]*meta.SegmentInfo{last, d, a, c, b}, 60)
	require.Len(t, picked, 5)
	require.EqualValues(t, 60, through)
	require.NoError(t, Params.Save(Params.DataCoordCfg.LevelZeroCompactionTriggerDeltalogMaxNum.Key, "1"))
	defer Params.Reset(Params.DataCoordCfg.LevelZeroCompactionTriggerDeltalogMaxNum.Key)
	picked, through = pick([]*meta.SegmentInfo{d, a, b}, 60)
	require.Len(t, picked, 2)
	require.EqualValues(t, 30, through)
}

func TestL0SchedulingGateAndPrefilter(t *testing.T) {
	store := metacache.NewMetaStore(nil)
	mt := &meta.Meta{Ctx: t.Context(), Segments: meta.NewSegmentsInfo(store), MetaStore: store, StreamingNodeCatalog: kvstreamingnode.NewCataLog(nil)}
	add := func(id int64, ch string, part int64, n int64, reserved bool) *meta.SegmentInfo {
		b := &datapb.Binlog{LogID: id, EntriesNum: 1, MemorySize: n << 20}
		if reserved {
			b.UpdateKeys = 1
		}
		s := meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID:            id,
			CollectionID:  100,
			PartitionID:   part,
			InsertChannel: ch,
			Level:         datapb.SegmentLevel_L0,
			State:         commonpb.SegmentState_Flushed,
			StartPosition: &msgpb.MsgPosition{Timestamp: 10},
			DmlPosition:   &msgpb.MsgPosition{Timestamp: 20},
			Deltalogs:     []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{b}}},
		})
		s.IsCompacting = reserved
		mt.Segments.SetSegment(id, s)
		return s
	}
	a, b, c := "p1_100v0", "p2_100v1", "p3_100v2"
	candidates := map[int64][]*meta.SegmentInfo{100: {add(1, a, 1, 1, false), add(2, b, 2, 4, false), add(3, b, -1, 5, false), add(4, c, 3, 2, false)}}
	add(5, c, 3, 1, true)
	var queried []string
	read := mockey.Mock(mockey.GetMethod(mt.StreamingNodeCatalog, "GetVChannelBases")).To(func(ctx context.Context, channels []string) (map[string]*streamingpb.VChannelMeta, error) {
		queried = channels
		return map[string]*streamingpb.VChannelMeta{b: {Vchannel: b, TransformMaterializedTimeTick: 50}}, nil
	}).Build()
	defer read.UnPatch()
	p := NewL0CompactionPolicy(mt, nil)
	key := Params.ProxyCfg.PKUpdateEnabled.Key
	require.NoError(t, Params.Save(key, "false"))
	defer Params.Reset(key)
	vs, err := p.groupL0Views(t.Context(), candidates, nil, 1, false, nil)
	require.NoError(t, err)
	require.Len(t, vs, 3)
	require.Zero(t, read.Times())
	for _, v := range vs {
		require.NotEqual(t, c, v.GetGroupLabel().Channel)
		require.Zero(t, v.(*view.LevelZeroCompactionView).DispatchThrough)
	}
	require.NoError(t, Params.Save(key, "true"))
	vs, err = p.groupL0Views(t.Context(), candidates, nil, 2, false, nil)
	require.NoError(t, err)
	require.Equal(t, []string{b}, queried)
	require.Len(t, vs, 1)
	require.Len(t, vs[0].GetSegmentsView(), 2)
	require.EqualValues(t, -1, vs[0].GetGroupLabel().PartitionID)
	vs, err = p.groupL0Views(t.Context(), candidates, map[int64]struct{}{100: {}}, 3, false, nil)
	require.NoError(t, err)
	require.ElementsMatch(t, []string{a, b, c}, queried)
	require.Len(t, vs, 1)
}

func TestL0ManualDrainsSnapshot(t *testing.T) {
	for k, v := range map[string]string{
		Params.ProxyCfg.PKUpdateEnabled.Key:                       "true",
		Params.DataCoordCfg.EnableAutoCompaction.Key:              "false",
		Params.DataCoordCfg.LevelZeroCompactionTriggerMaxSize.Key: "10",
	} {
		require.NoError(t, Params.Save(k, v))
		defer Params.Reset(k)
	}
	store := metacache.NewMetaStore(nil)
	mt := &meta.Meta{Ctx: t.Context(), Segments: meta.NewSegmentsInfo(store), MetaStore: store, StreamingNodeCatalog: kvstreamingnode.NewCataLog(nil)}
	store.PutCollection(&meta.CollectionInfo{ID: 100, Schema: &schemapb.CollectionSchema{}})
	const ch = "p1_100v0"
	for i, r := range [][3]int64{{1, 10, 20}, {-1, 20, 25}, {2, 28, 40}, {1, 51, 60}} {
		id := int64(10 + i)
		mt.Segments.SetSegment(id, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID:            id,
			CollectionID:  100,
			PartitionID:   r[0],
			InsertChannel: ch,
			Level:         datapb.SegmentLevel_L0,
			State:         commonpb.SegmentState_Flushed,
			StartPosition: &msgpb.MsgPosition{Timestamp: uint64(r[1])},
			DmlPosition:   &msgpb.MsgPosition{Timestamp: uint64(r[2])},
			Deltalogs:     []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogID: id, MemorySize: 6, TimestampFrom: uint64(r[1]), TimestampTo: uint64(r[2])}}}},
		}))
	}
	read := mockey.Mock(mockey.GetMethod(mt.StreamingNodeCatalog, "GetVChannelBases")).Return(map[string]*streamingpb.VChannelMeta{ch: {Vchannel: ch, TransformMaterializedTimeTick: 50}}, nil).Build()
	defer read.UnPatch()
	alloc := allocator.NewMockAllocator(t)
	alloc.EXPECT().AllocID(mock.Anything).Return(int64(17), nil).Once()
	p := NewL0CompactionPolicy(mt, alloc)
	views, id, err := p.TriggerOneCollection(t.Context(), 100)
	require.NoError(t, err)
	require.EqualValues(t, 17, id)
	require.Len(t, views, 2)
	require.EqualValues(t, 1, read.Times())
	for i, v := range views {
		require.Equal(t, id, v.GetTriggerID())
		require.EqualValues(t, -1, v.GetGroupLabel().PartitionID)
		require.Equal(t, []uint64{25, 50}[i], v.(*view.LevelZeroCompactionView).DispatchThrough)
		ids := []int64{}
		for _, s := range v.GetSegmentsView() {
			ids = append(ids, s.ID)
		}
		require.Equal(t, [][]int64{{10, 11}, {12}}[i], ids)
	}
}

func TestL0UpdateIntervals(t *testing.T) {
	require.NoError(t, Params.Save(Params.ProxyCfg.PKUpdateEnabled.Key, "true"))
	defer Params.Reset(Params.ProxyCfg.PKUpdateEnabled.Key)
	for _, c := range []struct {
		name                 string
		start, end, from, to uint64
		all, legacy          bool
		want                 []int64
	}{
		{"exact", 80, 100, 80, 100, false, false, []int64{1, 2}},
		{"within", 80, 100, 91, 91, false, false, []int64{1, 2}},
		{"too late", 80, 100, 90, 120, false, false, []int64{2}},
		{"too early", 80, 100, 79, 99, false, false, []int64{2}},
		{"reversed", 80, 100, 95, 92, false, false, []int64{2}},
		{"missing from", 80, 100, 0, 100, false, false, []int64{2}},
		{"missing to", 80, 100, 80, 0, false, false, []int64{2}},
		{"missing both", 80, 100, 0, 0, false, false, []int64{2}},
		{"legacy", 80, 100, 0, 0, false, true, []int64{1, 2}},
		{"bad private blocks ALL", 80, 100, 90, 120, true, false, nil},
		{"bad source claiming to start after M", 221, 230, 180, 190, false, false, []int64{2}},
		{"valid future", 221, 230, 222, 230, false, false, []int64{1, 2}},
	} {
		t.Run(c.name, func(t *testing.T) {
			store := metacache.NewMetaStore(nil)
			mt := &meta.Meta{Ctx: t.Context(), Segments: meta.NewSegmentsInfo(store), MetaStore: store, StreamingNodeCatalog: kvstreamingnode.NewCataLog(nil)}
			store.PutCollection(&meta.CollectionInfo{ID: 100, Schema: &schemapb.CollectionSchema{}})
			add := func(id, part int64, start, end uint64, logs ...*datapb.Binlog) {
				seg := meta.NewSegmentInfo(&datapb.SegmentInfo{
					ID:            id,
					CollectionID:  100,
					PartitionID:   part,
					InsertChannel: "p1_100v0",
					Level:         datapb.SegmentLevel_L0,
					State:         commonpb.SegmentState_Flushed,
					StartPosition: &msgpb.MsgPosition{Timestamp: start},
					DmlPosition:   &msgpb.MsgPosition{Timestamp: end},
					Deltalogs:     []*datapb.FieldBinlog{{Binlogs: logs}},
				})
				mt.Segments.SetSegment(id, seg)
			}
			f := &datapb.Binlog{UpdateKeys: 5, EntriesNum: 1, TimestampFrom: c.from, TimestampTo: c.to}
			if c.legacy {
				f.UpdateKeys = 0
			}
			add(9, 1, 50, 60, &datapb.Binlog{EntriesNum: 1})
			add(10, 1, c.start, c.end, &datapb.Binlog{EntriesNum: 1}, f)
			add(11, 2, 120, 130, &datapb.Binlog{EntriesNum: 2})
			if c.all {
				add(12, -1, 150, 160, &datapb.Binlog{EntriesNum: 2})
			}
			defer mockey.Mock(mockey.GetMethod(mt.StreamingNodeCatalog, "GetVChannelBases")).To(func(_ context.Context, channels []string) (map[string]*streamingpb.VChannelMeta, error) {
				return map[string]*streamingpb.VChannelMeta{"p1_100v0": {Vchannel: "p1_100v0", TransformMaterializedTimeTick: 200}}, nil
			}).Build().UnPatch()
			alloc := allocator.NewMockAllocator(t)
			alloc.EXPECT().AllocID(mock.Anything).Return(int64(1), nil)
			p := NewL0CompactionPolicy(mt, alloc)
			check := func(views []view.CompactionView) {
				var got []int64
				for _, v := range views {
					got = append(got, v.GetGroupLabel().PartitionID)
				}
				require.ElementsMatch(t, c.want, got)
			}
			events, err := p.Trigger(t.Context())
			require.NoError(t, err)
			var vs []view.CompactionView
			for _, v := range events {
				vs = append(vs, v...)
			}
			check(vs)
			vs, _, err = p.TriggerOneCollection(t.Context(), 100)
			require.NoError(t, err)
			check(vs)
		})
	}
}

func TestL0NegativeUpdateCount(t *testing.T) {
	require.NoError(t, Params.Save(Params.ProxyCfg.PKUpdateEnabled.Key, "true"))
	defer Params.Reset(Params.ProxyCfg.PKUpdateEnabled.Key)
	for _, c := range []struct {
		name                 string
		start, end, from, to uint64
		all, legacy          bool
		want                 []int64
	}{
		{"negative shared", 80, 100, 80, 100, true, false, nil},
		{"negative future", 221, 230, 225, 229, false, false, []int64{2}},
		{"negative private", 80, 100, 80, 100, false, false, []int64{2}},
	} {
		t.Run(c.name, func(t *testing.T) {
			store := metacache.NewMetaStore(nil)
			mt := &meta.Meta{Ctx: t.Context(), Segments: meta.NewSegmentsInfo(store), MetaStore: store, StreamingNodeCatalog: kvstreamingnode.NewCataLog(nil)}
			store.PutCollection(&meta.CollectionInfo{ID: 100, Schema: &schemapb.CollectionSchema{}})
			add := func(id, part int64, start, end uint64, logs ...*datapb.Binlog) {
				seg := meta.NewSegmentInfo(&datapb.SegmentInfo{
					ID:            id,
					CollectionID:  100,
					PartitionID:   part,
					InsertChannel: "p1_100v0",
					Level:         datapb.SegmentLevel_L0,
					State:         commonpb.SegmentState_Flushed,
					StartPosition: &msgpb.MsgPosition{Timestamp: start},
					DmlPosition:   &msgpb.MsgPosition{Timestamp: end},
					Deltalogs:     []*datapb.FieldBinlog{{Binlogs: logs}},
				})
				mt.Segments.SetSegment(id, seg)
			}
			f := &datapb.Binlog{UpdateKeys: -1, EntriesNum: 1, TimestampFrom: c.from, TimestampTo: c.to}
			if c.legacy {
				f.UpdateKeys = 0
			}
			add(9, 1, 50, 60, &datapb.Binlog{EntriesNum: 1})
			add(10, 1, c.start, c.end, &datapb.Binlog{EntriesNum: 1}, f)
			add(11, 2, 120, 130, &datapb.Binlog{EntriesNum: 2})
			if c.all {
				add(12, -1, 150, 160, &datapb.Binlog{EntriesNum: 2})
			}
			defer mockey.Mock(mockey.GetMethod(mt.StreamingNodeCatalog, "GetVChannelBases")).To(func(_ context.Context, channels []string) (map[string]*streamingpb.VChannelMeta, error) {
				return map[string]*streamingpb.VChannelMeta{"p1_100v0": {Vchannel: "p1_100v0", TransformMaterializedTimeTick: 200}}, nil
			}).Build().UnPatch()
			alloc := allocator.NewMockAllocator(t)
			alloc.EXPECT().AllocID(mock.Anything).Return(int64(1), nil)
			p := NewL0CompactionPolicy(mt, alloc)
			check := func(views []view.CompactionView) {
				var got []int64
				for _, v := range views {
					got = append(got, v.GetGroupLabel().PartitionID)
				}
				require.ElementsMatch(t, c.want, got)
			}
			events, err := p.Trigger(t.Context())
			require.NoError(t, err)
			var vs []view.CompactionView
			for _, v := range events {
				vs = append(vs, v...)
			}
			check(vs)
			vs, _, err = p.TriggerOneCollection(t.Context(), 100)
			require.NoError(t, err)
			check(vs)
			require.True(t, mt.HasPendingL0Updates(100, "p1_100v0"))
			require.NoError(t, Params.Save(Params.ProxyCfg.PKUpdateEnabled.Key, "false"))
			defer Params.Save(Params.ProxyCfg.PKUpdateEnabled.Key, "true")
			vs, _, err = p.TriggerOneCollection(t.Context(), 100)
			require.NoError(t, err)
			require.Empty(t, vs)
		})
	}
}

func TestL0ManualCrossing(t *testing.T) {
	for k, v := range map[string]string{
		Params.ProxyCfg.PKUpdateEnabled.Key:                       "true",
		Params.DataCoordCfg.EnableAutoCompaction.Key:              "false",
		Params.DataCoordCfg.LevelZeroCompactionTriggerMaxSize.Key: "10",
	} {
		require.NoError(t, Params.Save(k, v))
		defer Params.Reset(k)
	}
	store := metacache.NewMetaStore(nil)
	mt := &meta.Meta{Ctx: t.Context(), Segments: meta.NewSegmentsInfo(store), MetaStore: store, StreamingNodeCatalog: kvstreamingnode.NewCataLog(nil)}
	store.PutCollection(&meta.CollectionInfo{ID: 100, Schema: &schemapb.CollectionSchema{}})
	const ch = "p1_100v0"
	for i, r := range [][3]int64{{1, 10, 20}, {-1, 20, 25}, {2, 28, 40}, {1, 42, 45}, {2, 45, 49}, {-1, 49, 65}, {2, 50, 55}} {
		id := int64(10 + i)
		mt.Segments.SetSegment(id, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID:            id,
			CollectionID:  100,
			PartitionID:   r[0],
			InsertChannel: ch,
			Level:         datapb.SegmentLevel_L0,
			State:         commonpb.SegmentState_Flushed,
			StartPosition: &msgpb.MsgPosition{Timestamp: uint64(r[1])},
			DmlPosition:   &msgpb.MsgPosition{Timestamp: uint64(r[2])},
			Deltalogs:     []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogID: id, MemorySize: 6, TimestampFrom: uint64(r[1]), TimestampTo: uint64(r[2])}}}},
		}))
	}
	read := mockey.Mock(mockey.GetMethod(mt.StreamingNodeCatalog, "GetVChannelBases")).Return(map[string]*streamingpb.VChannelMeta{ch: {Vchannel: ch, TransformMaterializedTimeTick: 50}}, nil).Build()
	defer read.UnPatch()
	alloc := allocator.NewMockAllocator(t)
	alloc.EXPECT().AllocID(mock.Anything).Return(int64(17), nil).Once()
	p := NewL0CompactionPolicy(mt, alloc)
	views, id, err := p.TriggerOneCollection(t.Context(), 100)
	require.NoError(t, err)
	require.EqualValues(t, 17, id)
	require.Len(t, views, 2)
	require.EqualValues(t, 1, read.Times())
	for i, v := range views {
		require.Equal(t, id, v.GetTriggerID())
		require.EqualValues(t, -1, v.GetGroupLabel().PartitionID)
		require.Equal(t, []uint64{25, 40}[i], v.(*view.LevelZeroCompactionView).DispatchThrough)
		ids := []int64{}
		for _, s := range v.GetSegmentsView() {
			ids = append(ids, s.ID)
		}
		require.Equal(t, [][]int64{{10, 11}, {12}}[i], ids)
	}
}

func TestL0PrefixGuards(t *testing.T) {
	for k, v := range map[string]string{
		Params.ProxyCfg.PKUpdateEnabled.Key:                              "true",
		Params.DataCoordCfg.LevelZeroCompactionTriggerDeltalogMinNum.Key: "2",
		Params.DataCoordCfg.LevelZeroCompactionTriggerMinSize.Key:        "10000",
	} {
		require.NoError(t, Params.Save(k, v))
		defer Params.Reset(k)
	}
	for _, tc := range []struct {
		name                         string
		start, end, from, to, commit uint64
		want                         uint64
		auto                         bool
	}{
		{"crossing", 90, 110, 90, 110, 0, 20, false},
		{"touch", 20, 110, 20, 110, 0, 0, false},
		{"unknown", 0, 110, 0, 0, 0, 0, false},
		{"reverse", 60, 50, 0, 0, 0, 0, false},
		{"legacy", 50, 60, 0, 0, 0, 100, false},
		{"import", 50, 60, 10, 120, 80, 100, false},
		{"invalid-delete", 50, 60, 50, 80, 0, 0, false},
		{"invalid-start", 50, 60, 45, 60, 0, 0, false},
		{"partial-from", 50, 60, 10, 0, 0, 0, false},
		{"partial-to", 50, 60, 0, 80, 0, 0, false},
		{"no-trigger-for-incomplete", 90, 110, 90, 110, 0, 0, true},
		{"exact", 90, 100, 90, 100, 0, 100, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := metacache.NewMetaStore(nil)
			mt := &meta.Meta{Ctx: t.Context(), Segments: meta.NewSegmentsInfo(store), MetaStore: store, StreamingNodeCatalog: kvstreamingnode.NewCataLog(nil)}
			const ch = "p1_100v0"
			add := func(id int64, start, end, from, to, commit uint64) *meta.SegmentInfo {
				seg := meta.NewSegmentInfo(&datapb.SegmentInfo{
					ID:              id,
					CollectionID:    100,
					PartitionID:     1,
					InsertChannel:   ch,
					Level:           datapb.SegmentLevel_L0,
					State:           commonpb.SegmentState_Flushed,
					StartPosition:   &msgpb.MsgPosition{Timestamp: start},
					DmlPosition:     &msgpb.MsgPosition{Timestamp: end},
					CommitTimestamp: commit,
					Stats:           &datapb.Statistics{DeltaBinlogCount: 1, DeltaBinlogSize: 6},
					Deltalogs:       []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{EntriesNum: 1, TimestampFrom: from, TimestampTo: to}}}},
				})
				mt.Segments.SetSegment(id, seg)
				return seg
			}
			a := add(10, 10, 20, 10, 20, 0)
			b := add(11, tc.start, tc.end, tc.from, tc.to, tc.commit)
			defer mockey.Mock(mockey.GetMethod(mt.StreamingNodeCatalog, "GetVChannelBases")).Return(map[string]*streamingpb.VChannelMeta{ch: {Vchannel: ch, TransformMaterializedTimeTick: 100}}, nil).Build().UnPatch()
			p := NewL0CompactionPolicy(mt, nil)
			forced := typeutil.NewUniqueSet()
			if !tc.auto {
				forced.Insert(100)
			}
			vs, err := p.groupL0Views(t.Context(), map[int64][]*meta.SegmentInfo{100: {a, b}}, forced, 1, !tc.auto, nil)
			require.NoError(t, err)
			if tc.want == 0 {
				require.Empty(t, vs)
				return
			}
			require.Len(t, vs, 1)
			lv := vs[0].(*view.LevelZeroCompactionView)
			require.Equal(t, tc.want, lv.DispatchThrough)
			require.Equal(t, tc.want, lv.LatestDeletePos.Timestamp)
			if tc.want == 20 {
				require.Len(t, lv.L0Segments, 1)
				require.EqualValues(t, 10, lv.L0Segments[0].ID)
			}
		})
	}
}

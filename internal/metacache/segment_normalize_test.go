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

package metacache

import (
	"context"
	"maps"
	"strings"
	"sync/atomic"
	"testing"
	"unique"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	snapshotformat "github.com/milvus-io/milvus/pkg/v3/snapshotio/format"
	"github.com/milvus-io/milvus/pkg/v3/storagev2"
	"github.com/milvus-io/milvus/pkg/v3/util/externalspec/specutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestNormalizeStats_NullCounts(t *testing.T) {
	mixed := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, DataType: schemapb.DataType_FloatVector},
		{FieldID: 102, DataType: schemapb.DataType_VarChar, Nullable: true},
	}}
	allNullable := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 101, DataType: schemapb.DataType_FloatVector, Nullable: true},
		{FieldID: 102, DataType: schemapb.DataType_VarChar, Nullable: true},
	}}
	withStruct := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 102, DataType: schemapb.DataType_VarChar, Nullable: true},
		},
		StructArrayFields: []*schemapb.StructArrayFieldSchema{{
			FieldID: 1000,
			Fields: []*schemapb.FieldSchema{
				{FieldID: 1001, DataType: schemapb.DataType_ArrayOfVector},
			},
		}},
	}
	withVectorArray := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 104, DataType: schemapb.DataType_ArrayOfVector},
		},
		StructArrayFields: []*schemapb.StructArrayFieldSchema{{
			FieldID: 1000,
			Fields: []*schemapb.FieldSchema{
				{FieldID: 1001, DataType: schemapb.DataType_ArrayOfVector},
				{FieldID: 1002, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int32},
			},
		}},
	}
	withFunctionOutput := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 102, DataType: schemapb.DataType_VarChar, Nullable: true},
		{FieldID: 103, DataType: schemapb.DataType_SparseFloatVector, IsFunctionOutput: true},
	}}

	tests := []struct {
		name     string
		stats    *datapb.Statistics
		schema   *schemapb.CollectionSchema
		want     map[int64]int64
		samePtr  bool
		wantNil  bool
		inputLen int
	}{
		{
			name:     "drops not-nullable keys only",
			stats:    &datapb.Statistics{NullCounts: map[int64]int64{100: 0, 101: 0, 102: 3}, DeleteNumRows: 7},
			schema:   mixed,
			want:     map[int64]int64{102: 3},
			inputLen: 3,
		},
		{
			name:     "all nullable keeps the same object",
			stats:    &datapb.Statistics{NullCounts: map[int64]int64{101: 0, 102: 3}},
			schema:   allNullable,
			want:     map[int64]int64{101: 0, 102: 3},
			samePtr:  true,
			inputLen: 2,
		},
		{
			name:     "all not-nullable empties the map to nil",
			stats:    &datapb.Statistics{NullCounts: map[int64]int64{100: 0, 101: 0}},
			schema:   mixed,
			want:     nil,
			inputLen: 2,
		},
		{
			name:     "not-nullable VectorArray struct sub-field is kept",
			stats:    &datapb.Statistics{NullCounts: map[int64]int64{102: 1, 1001: 0}},
			schema:   withStruct,
			want:     map[int64]int64{102: 1, 1001: 0},
			samePtr:  true,
			inputLen: 2,
		},
		{
			name:     "not-nullable VectorArray keys are kept, other not-nullable keys dropped",
			stats:    &datapb.Statistics{NullCounts: map[int64]int64{100: 0, 104: 0, 1001: 0, 1002: 0}},
			schema:   withVectorArray,
			want:     map[int64]int64{104: 0, 1001: 0},
			inputLen: 4,
		},
		{
			name:     "only not-nullable VectorArray keys keeps the same object",
			stats:    &datapb.Statistics{NullCounts: map[int64]int64{104: 0, 1001: 0}},
			schema:   withVectorArray,
			want:     map[int64]int64{104: 0, 1001: 0},
			samePtr:  true,
			inputLen: 2,
		},
		{
			name:     "key not in schema is kept",
			stats:    &datapb.Statistics{NullCounts: map[int64]int64{102: 1, 999: 0}},
			schema:   mixed,
			want:     map[int64]int64{102: 1, 999: 0},
			samePtr:  true,
			inputLen: 2,
		},
		{
			name:     "function output field is dropped",
			stats:    &datapb.Statistics{NullCounts: map[int64]int64{102: 0, 103: 0}},
			schema:   withFunctionOutput,
			want:     map[int64]int64{102: 0},
			inputLen: 2,
		},
		{
			name:    "nil stats",
			stats:   nil,
			schema:  mixed,
			wantNil: true,
		},
		{
			name:     "nil schema keeps the same object",
			stats:    &datapb.Statistics{NullCounts: map[int64]int64{100: 0, 102: 3}},
			schema:   nil,
			want:     map[int64]int64{100: 0, 102: 3},
			samePtr:  true,
			inputLen: 2,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := normalizeStats(test.stats, prunableFields(test.schema), true)
			if test.wantNil {
				assert.Nil(t, got)
				return
			}
			if test.samePtr {
				assert.Same(t, test.stats, got)
			} else {
				assert.NotSame(t, test.stats, got)
				assert.Equal(t, test.stats.GetDeleteNumRows(), got.GetDeleteNumRows(),
					"the clone keeps every other field")
			}
			if test.want == nil {
				assert.Nil(t, got.NullCounts)
			} else {
				assert.Equal(t, test.want, got.GetNullCounts())
			}
			assert.Len(t, test.stats.GetNullCounts(), test.inputLen, "the input map must not be modified")
		})
	}
}

func TestKeptNullCounts(t *testing.T) {
	prunable := map[int64]struct{}{100: {}, 101: {}}
	tests := []struct {
		name        string
		in          map[int64]int64
		want        map[int64]int64
		wantChanged bool
	}{
		{"some kept", map[int64]int64{100: 0, 101: 0, 102: 3}, map[int64]int64{102: 3}, true},
		{"all dropped", map[int64]int64{100: 0, 101: 0}, nil, true},
		{"nothing dropped", map[int64]int64{102: 3, 999: 0}, map[int64]int64{102: 3, 999: 0}, false},
		{"nil map", nil, nil, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			before := maps.Clone(tt.in)
			got, changed := keptNullCounts(tt.in, prunable)
			assert.Equal(t, tt.want, got)
			assert.Equal(t, tt.wantChanged, changed)
			assert.Equal(t, before, tt.in, "the input map is never written")
		})
	}
}

// interned returns the copy unique.Make currently holds for s.
func interned(s string) string {
	return unique.Make(s).Value()
}

// fresh returns a copy of s with its own backing data, as proto decoding
// gives every decoded string.
func fresh(s string) string {
	return strings.Clone(s)
}

func TestOwnedString(t *testing.T) {
	owner := fresh("ownedstring-ch")
	owners := []string{fresh("ownedstring-other"), owner}
	freshCopy := fresh(owner)
	unlisted := fresh("ownedstring-unlisted")

	tests := []struct {
		name        string
		owners      []string
		in          string
		want        string
		wantChanged bool
	}{
		{name: "fresh copy of an owner", owners: owners, in: freshCopy, want: owner, wantChanged: true},
		{name: "the owner itself", owners: owners, in: owner, want: owner},
		{name: "unlisted", owners: owners, in: unlisted, want: unlisted},
		{name: "no owners", owners: nil, in: freshCopy, want: freshCopy},
		{name: "empty", owners: owners, in: "", want: ""},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, changed := ownedString(test.owners, test.in)
			assert.Equal(t, test.wantChanged, changed)
			assert.True(t, sameStringData(test.want, got), "got %q", got)
		})
	}
}

func TestNormalizePosition(t *testing.T) {
	ch := fresh("normpos-ch")
	vchannels := []string{ch}
	group := "normpos-group"
	internedGroup := interned(group)

	tests := []struct {
		name        string
		pos         *msgpb.MsgPosition
		copyOnWrite bool
		samePtr     bool
		// wantChannel and wantGroup are the copies the result holds; empty
		// means the input's own.
		wantChannel string
		wantGroup   string
	}{
		{name: "nil", pos: nil, copyOnWrite: true, samePtr: true},
		{name: "nil in place", pos: nil, samePtr: true},
		{
			name:        "owned channel",
			pos:         &msgpb.MsgPosition{ChannelName: ch, MsgGroup: fresh(group), Timestamp: 7},
			copyOnWrite: true, samePtr: true,
		},
		{
			name:        "fresh channel is cloned, group untouched",
			pos:         &msgpb.MsgPosition{ChannelName: fresh(ch), MsgGroup: fresh(group), MsgID: []byte{1}, Timestamp: 7},
			copyOnWrite: true, wantChannel: ch,
		},
		{
			name:        "unlisted channel, fresh group",
			pos:         &msgpb.MsgPosition{ChannelName: fresh("normpos-unlisted"), MsgGroup: fresh(group), Timestamp: 7},
			copyOnWrite: true, samePtr: true,
		},
		{
			name:    "in place: fresh channel and group",
			pos:     &msgpb.MsgPosition{ChannelName: fresh(ch), MsgGroup: fresh(group), Timestamp: 7},
			samePtr: true, wantChannel: ch, wantGroup: internedGroup,
		},
		{
			name:    "in place: unlisted channel, fresh group",
			pos:     &msgpb.MsgPosition{ChannelName: fresh("normpos-unlisted"), MsgGroup: fresh(group), Timestamp: 7},
			samePtr: true, wantGroup: internedGroup,
		},
		{
			name:    "in place: empty strings",
			pos:     &msgpb.MsgPosition{MsgID: []byte{1}, Timestamp: 7},
			samePtr: true,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var before *msgpb.MsgPosition
			if test.pos != nil {
				before = proto.Clone(test.pos).(*msgpb.MsgPosition)
			}
			inCh, inGroup := test.pos.GetChannelName(), test.pos.GetMsgGroup()

			got := normalizePosition(test.pos, vchannels, test.copyOnWrite)
			if test.samePtr {
				require.Same(t, test.pos, got)
			} else {
				require.NotSame(t, test.pos, got)
				// The input is not written.
				assert.True(t, proto.Equal(before, test.pos))
				assert.True(t, sameStringData(inCh, test.pos.GetChannelName()))
				assert.True(t, sameStringData(inGroup, test.pos.GetMsgGroup()))
			}
			if got == nil {
				return
			}
			assert.True(t, proto.Equal(before, got), "the result keeps every value")
			wantCh, wantGroup := inCh, inGroup
			if test.wantChannel != "" {
				wantCh = test.wantChannel
			}
			if test.wantGroup != "" {
				wantGroup = test.wantGroup
			}
			assert.True(t, sameStringData(wantCh, got.GetChannelName()), "channel copy")
			assert.True(t, sameStringData(wantGroup, got.GetMsgGroup()), "group copy")
		})
	}
}

func TestNormalizeStats_Formats(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 102, DataType: schemapb.DataType_VarChar, Nullable: true},
	}}
	unknown := fresh("normstats-unknown-format")

	tests := []struct {
		name        string
		stats       *datapb.Statistics
		schema      *schemapb.CollectionSchema
		samePtr     bool
		wantFormats []string // the copies the result holds
		wantCounts  map[int64]int64
	}{
		{
			name:        "constant formats, nothing to prune",
			stats:       &datapb.Statistics{Formats: []string{specutil.FormatParquet}, NullCounts: map[int64]int64{102: 1}},
			schema:      schema,
			samePtr:     true,
			wantFormats: []string{specutil.FormatParquet}, wantCounts: map[int64]int64{102: 1},
		},
		{
			name:        "unknown format only",
			stats:       &datapb.Statistics{Formats: []string{unknown}},
			samePtr:     true,
			wantFormats: []string{unknown},
		},
		{
			name:        "fresh formats, unknown schema",
			stats:       &datapb.Statistics{Formats: []string{fresh("parquet"), fresh("vortex")}, NullCounts: map[int64]int64{100: 0}},
			wantFormats: []string{specutil.FormatParquet, specutil.FormatVortex},
			wantCounts:  map[int64]int64{100: 0},
		},
		{
			name:        "fresh, unknown and empty formats with prune in one clone",
			stats:       &datapb.Statistics{Formats: []string{unknown, fresh("lance-table"), ""}, NullCounts: map[int64]int64{100: 0, 102: 1}},
			schema:      schema,
			wantFormats: []string{unknown, specutil.FormatLanceTable, ""},
			wantCounts:  map[int64]int64{102: 1},
		},
		{
			name:        "constant formats, prune",
			stats:       &datapb.Statistics{Formats: []string{specutil.FormatVortex}, NullCounts: map[int64]int64{100: 0, 102: 1}},
			schema:      schema,
			wantFormats: []string{specutil.FormatVortex},
			wantCounts:  map[int64]int64{102: 1},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			before := proto.Clone(test.stats).(*datapb.Statistics)
			inFormats := append([]string(nil), test.stats.GetFormats()...)

			got := normalizeStats(test.stats, prunableFields(test.schema), true)
			if test.samePtr {
				assert.Same(t, test.stats, got)
			} else {
				assert.NotSame(t, test.stats, got)
			}
			assert.Equal(t, test.wantCounts, got.GetNullCounts())
			assert.Equal(t, before.GetFormats(), got.GetFormats())
			for i, f := range got.GetFormats() {
				assert.True(t, sameStringData(test.wantFormats[i], f), "format %q", f)
			}
			// The input is not written.
			assert.True(t, proto.Equal(before, test.stats))
			for i, f := range test.stats.GetFormats() {
				assert.True(t, sameStringData(inFormats[i], f))
			}
		})
	}
}

func TestNormalizeWith_V3ResidualBinlogs(t *testing.T) {
	mkLogs := func(fieldID, logID int64) []*datapb.FieldBinlog {
		return []*datapb.FieldBinlog{{FieldID: fieldID, Binlogs: []*datapb.Binlog{{LogID: logID, EntriesNum: 5}}}}
	}
	baseV3 := func(state commonpb.SegmentState) *datapb.SegmentInfo {
		return &datapb.SegmentInfo{
			ID:             1,
			CollectionID:   10,
			StorageVersion: storage.StorageV3,
			ManifestPath:   `{"ver":1,"base_path":"files/insert_log/10/1/1"}`,
			State:          state,
			Stats: &datapb.Statistics{
				InsertBinlogCount: 1,
				Formats:           []string{specutil.FormatParquet},
				LoadResource: &datapb.LoadResourceStatistics{
					ColumnGroups: []*datapb.ColumnGroupStatistics{{GroupId: 100, FieldIds: []int64{100}, MemorySize: 128}},
				},
			},
			Binlogs:       mkLogs(100, 1),
			Statslogs:     mkLogs(100, 2),
			Bm25Statslogs: mkLogs(101, 3),
			Deltalogs:     mkLogs(100, 4),
		}
	}

	t.Run("Flushed V3 clears Binlogs/Statslogs/Bm25Statslogs and preserves Deltalogs", func(t *testing.T) {
		seg := baseV3(commonpb.SegmentState_Flushed)
		normalizeWith(seg, nil, nil, false, true)
		assert.Nil(t, seg.Binlogs)
		assert.Nil(t, seg.Statslogs)
		assert.Nil(t, seg.Bm25Statslogs)
		assert.Len(t, seg.Deltalogs, 1, "Flushed V3 must preserve Deltalogs for L0 retry dedup")
	})

	t.Run("Flushed V3 with preserveBinlogs keeps Binlogs intact", func(t *testing.T) {
		seg := baseV3(commonpb.SegmentState_Flushed)
		normalizeWith(seg, nil, nil, true, true)
		assert.Len(t, seg.Binlogs, 1, "external or schema-unknown Flushed V3 must preserve live Binlogs")
		assert.Nil(t, seg.Statslogs)
		assert.Nil(t, seg.Bm25Statslogs)
		assert.Len(t, seg.Deltalogs, 1)
	})

	t.Run("Dropped V3 clears Binlogs/Statslogs/Bm25Statslogs and Deltalogs", func(t *testing.T) {
		seg := baseV3(commonpb.SegmentState_Dropped)
		normalizeWith(seg, nil, nil, false, true)
		assert.Nil(t, seg.Binlogs)
		assert.Nil(t, seg.Statslogs)
		assert.Nil(t, seg.Bm25Statslogs)
		assert.Nil(t, seg.Deltalogs)
	})

	guards := []struct {
		name   string
		mutate func(*datapb.SegmentInfo)
	}{
		{"IsImporting true", func(s *datapb.SegmentInfo) { s.IsImporting = true }},
		{"ManifestPath empty", func(s *datapb.SegmentInfo) { s.ManifestPath = "" }},
		{"ManifestEarliest uncommitted", func(s *datapb.SegmentInfo) {
			s.ManifestPath = storagev2.MarshalManifestPath("files/insert_log/10/1/1", storagev2.ManifestEarliest)
		}},
		{"Dropped ManifestEarliest uncommitted", func(s *datapb.SegmentInfo) {
			s.State = commonpb.SegmentState_Dropped
			s.ManifestPath = storagev2.MarshalManifestPath("files/insert_log/10/1/1", storagev2.ManifestEarliest)
		}},
		{"ManifestPath malformed", func(s *datapb.SegmentInfo) { s.ManifestPath = "not-a-manifest" }},
		{"ManifestPath empty base_path", func(s *datapb.SegmentInfo) {
			s.ManifestPath = storagev2.MarshalManifestPath("   ", 1)
		}},
		{"Stats nil", func(s *datapb.SegmentInfo) { s.Stats = nil }},
		{"State Growing", func(s *datapb.SegmentInfo) { s.State = commonpb.SegmentState_Growing }},
		{"StorageV2", func(s *datapb.SegmentInfo) { s.StorageVersion = storage.StorageV2 }},
	}
	for _, g := range guards {
		t.Run("guard preserves logs when "+g.name, func(t *testing.T) {
			seg := baseV3(commonpb.SegmentState_Flushed)
			g.mutate(seg)
			normalizeWith(seg, nil, nil, false, true)
			assert.Len(t, seg.Binlogs, 1)
			assert.Len(t, seg.Statslogs, 1)
			assert.Len(t, seg.Bm25Statslogs, 1)
			assert.Len(t, seg.Deltalogs, 1)
		})
	}

	t.Run("MetaStore preserves V3 Binlogs for external and schema-unknown collections while clearing native", func(t *testing.T) {
		store := NewMetaStore(nil)
		nativeSchema := &schemapb.CollectionSchema{
			Name: "native_coll",
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			},
		}
		externalSchema := &schemapb.CollectionSchema{
			Name:           "external_coll",
			ExternalSource: "s3://bucket/source",
			ExternalSpec:   `{"format":"parquet"}`,
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true, ExternalField: "pk"},
			},
		}
		store.PutCollection(&CollectionInfo{ID: 10, Schema: nativeSchema})
		store.PutCollection(&CollectionInfo{ID: 20, Schema: externalSchema})
		store.PutCollection(&CollectionInfo{ID: 30, Schema: nil})

		// Native Flushed V3 segment clears Binlogs/Statslogs/Bm25Statslogs and keeps Deltalogs.
		nativeSeg := baseV3(commonpb.SegmentState_Flushed)
		nativeSeg.ID = 101
		nativeSeg.CollectionID = 10
		store.PutSegment(nativeSeg)
		gotNative, ok := store.GetSegment(101)
		require.True(t, ok)
		assert.Nil(t, gotNative.GetBinlogs())
		assert.Nil(t, gotNative.GetStatslogs())
		assert.Nil(t, gotNative.GetBm25Statslogs())
		assert.Len(t, gotNative.GetDeltalogs(), 1)

		// External Flushed V3 segment (initial refresh) preserves Binlogs via PutSegment.
		extSeg := baseV3(commonpb.SegmentState_Flushed)
		extSeg.ID = 201
		extSeg.CollectionID = 20
		store.PutSegment(extSeg)
		gotExt, ok := store.GetSegment(201)
		require.True(t, ok)
		assert.Len(t, gotExt.GetBinlogs(), 1, "external Flushed V3 segment must keep sampled Binlogs")

		// External Flushed V3 segment (same-ID add-column refresh) preserves Binlogs via ApplySegments
		// even if collection metadata is absent (segment-level LastExternalRefreshJobId marker).
		extPatched := baseV3(commonpb.SegmentState_Flushed)
		extPatched.ID = 202
		extPatched.CollectionID = 999 // coll == nil
		extPatched.LastExternalRefreshJobId = 77
		store.ApplySegments([]*datapb.SegmentInfo{extPatched}, nil, nil)
		gotExtPatched, ok := store.GetSegment(202)
		require.True(t, ok)
		assert.Len(t, gotExtPatched.GetBinlogs(), 1, "patched external V3 segment must keep sampled Binlogs even when coll is nil")

		// Unknown-schema Flushed V3 segment (coll.Schema == nil or coll == nil) preserves Binlogs conservatively.
		unknownSchemaSeg := baseV3(commonpb.SegmentState_Flushed)
		unknownSchemaSeg.ID = 301
		unknownSchemaSeg.CollectionID = 30
		store.PutSegment(unknownSchemaSeg)
		gotUnknownSchema, ok := store.GetSegment(301)
		require.True(t, ok)
		assert.Len(t, gotUnknownSchema.GetBinlogs(), 1, "Flushed V3 segment with nil schema must preserve Binlogs conservatively")

		// Dropped native V3 segment clears all log slices including Deltalogs.
		droppedNative := baseV3(commonpb.SegmentState_Dropped)
		droppedNative.ID = 102
		droppedNative.CollectionID = 10
		store.PutSegment(droppedNative)
		gotDroppedNative, ok := store.GetSegment(102)
		require.True(t, ok)
		assert.Nil(t, gotDroppedNative.GetBinlogs())
		assert.Nil(t, gotDroppedNative.GetStatslogs())
		assert.Nil(t, gotDroppedNative.GetBm25Statslogs())
		assert.Nil(t, gotDroppedNative.GetDeltalogs())

		// Dropped external V3 segment keeps Binlogs untouched while still clearing Statslogs/Bm25Statslogs/Deltalogs.
		droppedExt := baseV3(commonpb.SegmentState_Dropped)
		droppedExt.ID = 203
		droppedExt.CollectionID = 20
		droppedExt.LastExternalRefreshJobId = 77
		store.PutSegment(droppedExt)
		gotDroppedExt, ok := store.GetSegment(203)
		require.True(t, ok)
		assert.Len(t, gotDroppedExt.GetBinlogs(), 1)
		assert.Nil(t, gotDroppedExt.GetStatslogs())
		assert.Nil(t, gotDroppedExt.GetBm25Statslogs())
		assert.Nil(t, gotDroppedExt.GetDeltalogs())
	})
}

func TestNormalizeWith_V3StatsFilesCleared(t *testing.T) {
	const base = "files/insert_log/10/1/1"
	committedManifest := storagev2.MarshalManifestPath(base, 1)
	t.Run("V3 copyOnWrite clears Files without mutating shared structs and preserves scalars", func(t *testing.T) {
		origTextFiles := []string{base + "/_stats/text_index.100/a.bin", base + "/_stats/text_index.100/b.bin"}
		origText := &datapb.TextIndexStats{
			FieldID: 100, Version: 2, BuildID: 11, LogSize: 123, MemorySize: 456, CurrentScalarIndexVersion: 3,
			Files: origTextFiles,
		}
		origJSON := &datapb.JsonKeyStats{
			FieldID: 101, Version: 3, BuildID: 22, LogSize: 789, MemorySize: 1011, JsonKeyStatsDataFormat: 3,
			Files: []string{"meta.json", "shared_key_index/0"},
		}
		origTextNoFiles := &datapb.TextIndexStats{FieldID: 102, BuildID: 33}
		seg := &datapb.SegmentInfo{
			ID:             1,
			StorageVersion: storage.StorageV3,
			ManifestPath:   committedManifest,
			State:          commonpb.SegmentState_Flushed,
			TextStatsLogs:  map[int64]*datapb.TextIndexStats{100: origText, 102: origTextNoFiles},
			JsonKeyStats:   map[int64]*datapb.JsonKeyStats{101: origJSON},
		}

		normalizeWith(seg, nil, nil, false, true)

		require.Contains(t, seg.TextStatsLogs, int64(100))
		assert.Nil(t, seg.TextStatsLogs[100].Files)
		assert.EqualValues(t, 11, seg.TextStatsLogs[100].GetBuildID())
		assert.EqualValues(t, 2, seg.TextStatsLogs[100].GetVersion())
		assert.EqualValues(t, 123, seg.TextStatsLogs[100].GetLogSize())
		assert.EqualValues(t, 456, seg.TextStatsLogs[100].GetMemorySize())
		assert.EqualValues(t, 3, seg.TextStatsLogs[100].GetCurrentScalarIndexVersion())
		assert.Same(t, origTextNoFiles, seg.TextStatsLogs[102])

		require.Contains(t, seg.JsonKeyStats, int64(101))
		assert.Nil(t, seg.JsonKeyStats[101].Files)
		assert.EqualValues(t, 22, seg.JsonKeyStats[101].GetBuildID())
		assert.EqualValues(t, 3, seg.JsonKeyStats[101].GetVersion())
		assert.EqualValues(t, 789, seg.JsonKeyStats[101].GetLogSize())
		assert.EqualValues(t, 1011, seg.JsonKeyStats[101].GetMemorySize())
		assert.EqualValues(t, 3, seg.JsonKeyStats[101].GetJsonKeyStatsDataFormat())

		// Caller's shared structs must remain completely untouched.
		assert.Equal(t, origTextFiles, origText.Files)
		assert.Equal(t, []string{"meta.json", "shared_key_index/0"}, origJSON.Files)

		// Second pass is a zero-copy no-op.
		prevText := seg.TextStatsLogs[100]
		prevJSON := seg.JsonKeyStats[101]
		normalizeWith(seg, nil, nil, false, true)
		assert.Same(t, prevText, seg.TextStatsLogs[100])
		assert.Same(t, prevJSON, seg.JsonKeyStats[101])
	})

	t.Run("V3 in-place clears Files directly", func(t *testing.T) {
		origText := &datapb.TextIndexStats{FieldID: 100, BuildID: 11, Files: []string{base + "/_stats/text_index.100/a.bin"}}
		origJSON := &datapb.JsonKeyStats{FieldID: 101, BuildID: 22, Files: []string{"meta.json"}}
		seg := &datapb.SegmentInfo{
			ID: 2, StorageVersion: storage.StorageV3, ManifestPath: committedManifest,
			TextStatsLogs: map[int64]*datapb.TextIndexStats{100: origText},
			JsonKeyStats:  map[int64]*datapb.JsonKeyStats{101: origJSON},
		}
		normalizeWith(seg, nil, nil, false, false)
		assert.Same(t, origText, seg.TextStatsLogs[100])
		assert.Same(t, origJSON, seg.JsonKeyStats[101])
		assert.Nil(t, origText.Files)
		assert.Nil(t, origJSON.Files)
	})

	t.Run("V2 and uncommitted or malformed V3 manifests keep Files intact", func(t *testing.T) {
		cases := []struct {
			name           string
			storageVersion int64
			manifestPath   string
		}{
			{"V2", storage.StorageV2, ""},
			{"V3_earliest", storage.StorageV3, storagev2.MarshalManifestPath("files/insert_log/10/1/3", storagev2.ManifestEarliest)},
			{"V3_malformed", storage.StorageV3, "manifest"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				seg := &datapb.SegmentInfo{
					ID: 3, StorageVersion: tc.storageVersion, ManifestPath: tc.manifestPath,
					TextStatsLogs: map[int64]*datapb.TextIndexStats{100: {FieldID: 100, Files: []string{"a.bin"}}},
					JsonKeyStats:  map[int64]*datapb.JsonKeyStats{101: {FieldID: 101, Files: []string{"meta.json"}}},
				}
				normalizeWith(seg, nil, nil, false, true)
				assert.Equal(t, []string{"a.bin"}, seg.TextStatsLogs[100].GetFiles())
				assert.Equal(t, []string{"meta.json"}, seg.JsonKeyStats[101].GetFiles())
			})
		}
	})
}

func TestNormalizeV3Binlogs_HoistsAndDefersExternalCheck(t *testing.T) {
	manifest := storagev2.MarshalManifestPath("files/insert_log/10/1/1", 1)
	mkLogs := func() []*datapb.FieldBinlog {
		return []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 1, EntriesNum: 5}}}}
	}
	nativeSchema := &schemapb.CollectionSchema{
		Name:   "native",
		Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}},
	}
	externalSchema := &schemapb.CollectionSchema{
		Name:           "external",
		ExternalSource: "s3://bucket/source",
		ExternalSpec:   `{"format":"parquet"}`,
		Fields:         []*schemapb.FieldSchema{{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true, ExternalField: "pk"}},
	}

	var calls atomic.Int32
	patch := mockey.Mock(typeutil.IsExternalCollection).To(func(schema *schemapb.CollectionSchema) bool {
		calls.Add(1)
		return schema.GetExternalSource() != "" || schema.GetExternalSpec() != ""
	}).Build()
	defer patch.UnPatch()

	store := NewMetaStore(nil).(*metaStore)
	store.PutCollection(&CollectionInfo{ID: 10, Schema: nativeSchema})
	store.PutCollection(&CollectionInfo{ID: 20, Schema: externalSchema})

	t.Run("batch load computes IsExternal once per native collection", func(t *testing.T) {
		calls.Store(0)
		segs := make([]*datapb.SegmentInfo, 5)
		for i := range segs {
			segs[i] = &datapb.SegmentInfo{
				ID: int64(100 + i), CollectionID: 10, State: commonpb.SegmentState_Flushed,
				StorageVersion: storage.StorageV3, ManifestPath: manifest,
				Stats: &datapb.Statistics{
					InsertBinlogCount: 1,
					LoadResource: &datapb.LoadResourceStatistics{
						ColumnGroups: []*datapb.ColumnGroupStatistics{{GroupId: 100, FieldIds: []int64{100}, MemorySize: 64}},
					},
				},
				Binlogs: mkLogs(),
			}
		}
		out, err := store.normalizeCollectionSegments(context.Background(), 10, segs, nil)
		require.NoError(t, err)
		assert.EqualValues(t, 1, calls.Load(), "IsExternalCollection must be hoisted once per collection")
		for _, seg := range out {
			assert.Nil(t, seg.GetBinlogs())
		}
	})

	t.Run("batch load computes IsExternal once per external collection and preserves Binlogs", func(t *testing.T) {
		calls.Store(0)
		segs := make([]*datapb.SegmentInfo, 5)
		for i := range segs {
			segs[i] = &datapb.SegmentInfo{
				ID: int64(200 + i), CollectionID: 20, State: commonpb.SegmentState_Flushed,
				StorageVersion: storage.StorageV3, ManifestPath: manifest,
				Stats: &datapb.Statistics{
					InsertBinlogCount: 1,
					LoadResource: &datapb.LoadResourceStatistics{
						ColumnGroups: []*datapb.ColumnGroupStatistics{{GroupId: 100, FieldIds: []int64{100}, MemorySize: 64}},
					},
				},
				Binlogs: mkLogs(),
			}
		}
		out, err := store.normalizeCollectionSegments(context.Background(), 20, segs, nil)
		require.NoError(t, err)
		assert.EqualValues(t, 1, calls.Load(), "IsExternalCollection must be hoisted once per collection")
		for _, seg := range out {
			assert.Len(t, seg.GetBinlogs(), 1)
		}
	})

	t.Run("batch load skips IsExternal completely for recovered V3 segments without Binlogs", func(t *testing.T) {
		calls.Store(0)
		segs := make([]*datapb.SegmentInfo, 5)
		for i := range segs {
			segs[i] = &datapb.SegmentInfo{
				ID: int64(300 + i), CollectionID: 10, State: commonpb.SegmentState_Flushed,
				StorageVersion: storage.StorageV3, ManifestPath: manifest,
				Stats: &datapb.Statistics{InsertBinlogCount: 1},
			}
		}
		_, err := store.normalizeCollectionSegments(context.Background(), 10, segs, nil)
		require.NoError(t, err)
		assert.EqualValues(t, 0, calls.Load(), "recovered V3 segments without Binlogs must not call IsExternalCollection")
	})

	t.Run("runtime PutSegment defers IsExternal when segment does not qualify for binlog clearing", func(t *testing.T) {
		calls.Store(0)
		nonQualifying := []*datapb.SegmentInfo{
			{ID: 401, CollectionID: 10, State: commonpb.SegmentState_Flushed, StorageVersion: storage.StorageV3, ManifestPath: manifest, Stats: &datapb.Statistics{InsertBinlogCount: 1}},
			{ID: 402, CollectionID: 10, State: commonpb.SegmentState_Growing, StorageVersion: storage.StorageV3, ManifestPath: manifest, Stats: &datapb.Statistics{InsertBinlogCount: 1}, Binlogs: mkLogs()},
			{ID: 403, CollectionID: 10, State: commonpb.SegmentState_Flushed, StorageVersion: storage.StorageV2, Stats: &datapb.Statistics{InsertBinlogCount: 1}, Binlogs: mkLogs()},
			{ID: 404, CollectionID: 10, State: commonpb.SegmentState_Flushed, StorageVersion: storage.StorageV3, ManifestPath: manifest, Stats: &datapb.Statistics{InsertBinlogCount: 1}, Binlogs: mkLogs(), LastExternalRefreshJobId: 9},
		}
		for _, seg := range nonQualifying {
			store.PutSegment(seg)
		}
		assert.EqualValues(t, 0, calls.Load(), "non-qualifying runtime puts must not call IsExternalCollection")
	})
}

func TestNormalizeWith_SkipsManifestDecodeWhenNothingToClear(t *testing.T) {
	manifest := storagev2.MarshalManifestPath("files/insert_log/10/1/1", 1)
	var decodeCalls atomic.Int32
	patch := mockey.Mock(storagev2.CommittedManifestBasePath).To(func(desc string) (string, bool) {
		decodeCalls.Add(1)
		if desc == manifest {
			return "files/insert_log/10/1/1", true
		}
		return "", false
	}).Build()
	defer patch.UnPatch()

	flushedRecovered := &datapb.SegmentInfo{
		ID:             1,
		StorageVersion: storage.StorageV3,
		ManifestPath:   manifest,
		State:          commonpb.SegmentState_Flushed,
		Stats:          &datapb.Statistics{InsertBinlogCount: 1},
		Deltalogs:      []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 1}}}},
		TextStatsLogs:  map[int64]*datapb.TextIndexStats{100: {FieldID: 100, BuildID: 10}},
		JsonKeyStats:   map[int64]*datapb.JsonKeyStats{101: {FieldID: 101, BuildID: 20}},
	}
	normalizeWith(flushedRecovered, nil, nil, false, false)
	assert.EqualValues(t, 0, decodeCalls.Load(), "recovered Flushed V3 segment with no clearable logs/files must not decode manifest")
	assert.Len(t, flushedRecovered.GetDeltalogs(), 1)

	droppedRecovered := &datapb.SegmentInfo{
		ID:             2,
		StorageVersion: storage.StorageV3,
		ManifestPath:   manifest,
		State:          commonpb.SegmentState_Dropped,
		Stats:          &datapb.Statistics{InsertBinlogCount: 1},
		TextStatsLogs:  map[int64]*datapb.TextIndexStats{100: {FieldID: 100, BuildID: 10}},
		JsonKeyStats:   map[int64]*datapb.JsonKeyStats{101: {FieldID: 101, BuildID: 20}},
	}
	normalizeWith(droppedRecovered, nil, nil, false, false)
	assert.EqualValues(t, 0, decodeCalls.Load(), "recovered Dropped V3 segment with no clearable logs/files must not decode manifest")
}

func TestNormalizeWith_V3RollingUpgradeStatsGuards(t *testing.T) {
	manifest := storagev2.MarshalManifestPath("files/insert_log/10/1/1", 1)
	lr := &datapb.LoadResourceStatistics{
		ColumnGroups: []*datapb.ColumnGroupStatistics{{GroupId: 100, FieldIds: []int64{100}, MemorySize: 128}},
	}
	mkBinlogs := func(format string) []*datapb.FieldBinlog {
		return []*datapb.FieldBinlog{{
			FieldID: 100,
			Format:  format,
			Binlogs: []*datapb.Binlog{{LogID: 1, EntriesNum: 5, MemorySize: 128}},
		}}
	}
	mkAux := func() []*datapb.FieldBinlog {
		return []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 2, EntriesNum: 5}}}}
	}

	t.Run("preserves Binlogs when Stats lacks LoadResource", func(t *testing.T) {
		seg := &datapb.SegmentInfo{
			ID: 1, StorageVersion: storage.StorageV3, ManifestPath: manifest, State: commonpb.SegmentState_Flushed,
			Stats:         &datapb.Statistics{InsertBinlogCount: 1, Formats: []string{specutil.FormatParquet}},
			Binlogs:       mkBinlogs(specutil.FormatParquet),
			Statslogs:     mkAux(),
			Bm25Statslogs: mkAux(),
			Deltalogs:     mkAux(),
		}
		normalizeWith(seg, nil, nil, false, true)
		assert.Len(t, seg.GetBinlogs(), 1, "Binlogs must be preserved when Stats.LoadResource is nil")
		assert.Nil(t, seg.GetStatslogs())
		assert.Nil(t, seg.GetBm25Statslogs())
		assert.Len(t, seg.GetDeltalogs(), 1)
	})

	t.Run("preserves Binlogs when Stats has empty LoadResourceStatistics", func(t *testing.T) {
		seg := &datapb.SegmentInfo{
			ID: 11, StorageVersion: storage.StorageV3, ManifestPath: manifest, State: commonpb.SegmentState_Flushed,
			Stats:         &datapb.Statistics{InsertBinlogCount: 1, LoadResource: &datapb.LoadResourceStatistics{}, Formats: []string{specutil.FormatParquet}},
			Binlogs:       mkBinlogs(specutil.FormatParquet),
			Statslogs:     mkAux(),
			Bm25Statslogs: mkAux(),
		}
		normalizeWith(seg, nil, nil, false, true)
		assert.Len(t, seg.GetBinlogs(), 1, "Binlogs must be preserved when Stats.LoadResource.ColumnGroups is empty")
		assert.Nil(t, seg.GetStatslogs())
		assert.Nil(t, seg.GetBm25Statslogs())
	})

	t.Run("preserves Binlogs when Stats lacks Formats while Binlogs carries a format", func(t *testing.T) {
		seg := &datapb.SegmentInfo{
			ID: 2, StorageVersion: storage.StorageV3, ManifestPath: manifest, State: commonpb.SegmentState_Flushed,
			Stats:         &datapb.Statistics{InsertBinlogCount: 1, LoadResource: lr},
			Binlogs:       mkBinlogs(specutil.FormatVortex),
			Statslogs:     mkAux(),
			Bm25Statslogs: mkAux(),
		}
		normalizeWith(seg, nil, nil, false, true)
		assert.Len(t, seg.GetBinlogs(), 1, "Binlogs must be preserved when Stats.Formats is empty and Binlogs carries a format")
		assert.Nil(t, seg.GetStatslogs())
		assert.Nil(t, seg.GetBm25Statslogs())
	})

	t.Run("clears Binlogs when Stats has LoadResource and Binlogs carry no format", func(t *testing.T) {
		seg := &datapb.SegmentInfo{
			ID: 3, StorageVersion: storage.StorageV3, ManifestPath: manifest, State: commonpb.SegmentState_Flushed,
			Stats:   &datapb.Statistics{InsertBinlogCount: 1, LoadResource: lr},
			Binlogs: mkBinlogs(""),
		}
		normalizeWith(seg, nil, nil, false, true)
		assert.Nil(t, seg.GetBinlogs())
	})

	t.Run("clears Binlogs on complete V3 Stats with LoadResource and Formats", func(t *testing.T) {
		seg := &datapb.SegmentInfo{
			ID: 4, StorageVersion: storage.StorageV3, ManifestPath: manifest, State: commonpb.SegmentState_Flushed,
			Stats:   &datapb.Statistics{InsertBinlogCount: 1, LoadResource: lr, Formats: []string{specutil.FormatVortex}},
			Binlogs: mkBinlogs(specutil.FormatVortex),
		}
		normalizeWith(seg, nil, nil, false, true)
		assert.Nil(t, seg.GetBinlogs())
	})
}

func TestNormalizeWith_V3PreservesLegacyExternalStatsFiles(t *testing.T) {
	const base = "files/insert_log/10/1/42"
	manifest := storagev2.MarshalManifestPath(base, 3)

	legacyText := []string{"files/text_log/500/1/10/1/42/100/index.bin"}
	bareText := []string{"index.bin"}
	legacyJSON := []string{"files/json_stats/3/600/1/10/1/42/101/meta.json"}
	nativeText := []string{base + "/_stats/text_index.102/index.bin"}
	nativeJSON := []string{"shared_key_index/0"}

	for _, copyOnWrite := range []bool{true, false} {
		name := "in-place"
		if copyOnWrite {
			name = "copyOnWrite"
		}
		t.Run(name, func(t *testing.T) {
			seg := &datapb.SegmentInfo{
				ID:             42,
				StorageVersion: storage.StorageV3,
				ManifestPath:   manifest,
				State:          commonpb.SegmentState_Flushed,
				TextStatsLogs: map[int64]*datapb.TextIndexStats{
					100: {FieldID: 100, BuildID: 500, Version: 1, Files: append([]string(nil), legacyText...)},
					104: {FieldID: 104, BuildID: 504, Version: 1, Files: append([]string(nil), bareText...)},
					102: {FieldID: 102, BuildID: 502, Version: 1, Files: append([]string(nil), nativeText...)},
				},
				JsonKeyStats: map[int64]*datapb.JsonKeyStats{
					101: {FieldID: 101, BuildID: 600, Version: 1, JsonKeyStatsDataFormat: 3, Files: append([]string(nil), legacyJSON...)},
					103: {FieldID: 103, BuildID: 603, Version: 1, JsonKeyStatsDataFormat: 3, Files: append([]string(nil), nativeJSON...)},
				},
			}
			normalizeWith(seg, nil, nil, false, copyOnWrite)

			// Explicit legacy external entries keep Files intact; manifest-owned and bare-filename V3 entries clear Files to nil.
			assert.Equal(t, legacyText, seg.GetTextStatsLogs()[100].GetFiles())
			assert.Nil(t, seg.GetTextStatsLogs()[104].GetFiles())
			assert.Nil(t, seg.GetTextStatsLogs()[102].GetFiles())
			assert.Equal(t, legacyJSON, seg.GetJsonKeyStats()[101].GetFiles())
			assert.Nil(t, seg.GetJsonKeyStats()[103].GetFiles())

			// Snapshot writer sees preserved legacy external Files and rejects inlining (falls back to Avro).
			assert.False(t, snapshotformat.CanInlineV3Segment(&datapb.SegmentDescription{
				SegmentId:         42,
				StorageVersion:    storage.StorageV3,
				SegmentLevel:      datapb.SegmentLevel_L1,
				ManifestPath:      manifest,
				ManifestHasIndex:  proto.Bool(true),
				TextIndexFiles:    seg.GetTextStatsLogs(),
				JsonKeyIndexFiles: seg.GetJsonKeyStats(),
			}))

			// Removing only the explicit legacy external entries leaves manifest-owned and cleared bare-filename entries eligible for inlining.
			assert.True(t, snapshotformat.CanInlineV3Segment(&datapb.SegmentDescription{
				SegmentId:        42,
				StorageVersion:   storage.StorageV3,
				SegmentLevel:     datapb.SegmentLevel_L1,
				ManifestPath:     manifest,
				ManifestHasIndex: proto.Bool(true),
				TextIndexFiles: map[int64]*datapb.TextIndexStats{
					102: seg.GetTextStatsLogs()[102],
					104: seg.GetTextStatsLogs()[104],
				},
				JsonKeyIndexFiles: map[int64]*datapb.JsonKeyStats{103: seg.GetJsonKeyStats()[103]},
			}))
		})
	}
}

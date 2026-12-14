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

package segments

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/segcorepb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func makeSegcoreIntIDs(ids []int64) *schemapb.IDs {
	return &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: ids}}}
}

func makeSegcoreStrIDs(ids []string) *schemapb.IDs {
	return &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: ids}}}
}

func makeSegcoreTsField(ts []int64) *schemapb.FieldData {
	return &schemapb.FieldData{
		FieldId: common.TimeStampField,
		Type:    schemapb.DataType_Int64,
		Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: ts}},
			},
		},
	}
}

func TestMergeByPKWithOffsetsOperator(t *testing.T) {
	ctx := context.Background()

	t.Run("basic merge", func(t *testing.T) {
		op := NewMergeByPKWithOffsetsOperator(10, reduce.IReduceNoOrder)
		res1 := &segcorepb.RetrieveResults{Ids: makeSegcoreIntIDs([]int64{1, 3, 5}), Offset: []int64{10, 30, 50}, FieldsData: []*schemapb.FieldData{makeSegcoreTsField([]int64{1, 1, 1})}}
		res2 := &segcorepb.RetrieveResults{Ids: makeSegcoreIntIDs([]int64{2, 4, 6}), Offset: []int64{20, 40, 60}, FieldsData: []*schemapb.FieldData{makeSegcoreTsField([]int64{1, 1, 1})}}

		outs, err := op.Run(ctx, nil, []*segcorepb.RetrieveResults{res1, res2})
		require.NoError(t, err)
		merged := outs[0].(*MergedResultWithOffsets)
		assert.Equal(t, []int64{1, 2, 3, 4, 5, 6}, merged.IDs.GetIntId().GetData())
		assert.Len(t, merged.Selections, 6)
	})

	t.Run("topk truncation", func(t *testing.T) {
		op := NewMergeByPKWithOffsetsOperator(3, reduce.IReduceNoOrder)
		res1 := &segcorepb.RetrieveResults{Ids: makeSegcoreIntIDs([]int64{1, 3, 5}), Offset: []int64{10, 30, 50}, FieldsData: []*schemapb.FieldData{makeSegcoreTsField([]int64{1, 1, 1})}}
		res2 := &segcorepb.RetrieveResults{Ids: makeSegcoreIntIDs([]int64{2, 4, 6}), Offset: []int64{20, 40, 60}, FieldsData: []*schemapb.FieldData{makeSegcoreTsField([]int64{1, 1, 1})}}

		outs, err := op.Run(ctx, nil, []*segcorepb.RetrieveResults{res1, res2})
		require.NoError(t, err)
		merged := outs[0].(*MergedResultWithOffsets)
		assert.Equal(t, []int64{1, 2, 3}, merged.IDs.GetIntId().GetData())
	})

	t.Run("pk dedup", func(t *testing.T) {
		op := NewMergeByPKWithOffsetsOperator(10, reduce.IReduceNoOrder)
		res1 := &segcorepb.RetrieveResults{Ids: makeSegcoreIntIDs([]int64{1, 2, 3}), Offset: []int64{11, 12, 13}, FieldsData: []*schemapb.FieldData{makeSegcoreTsField([]int64{1, 1, 1})}}
		res2 := &segcorepb.RetrieveResults{Ids: makeSegcoreIntIDs([]int64{2, 3, 4}), Offset: []int64{22, 23, 24}, FieldsData: []*schemapb.FieldData{makeSegcoreTsField([]int64{1, 1, 1})}}

		outs, err := op.Run(ctx, nil, []*segcorepb.RetrieveResults{res1, res2})
		require.NoError(t, err)
		merged := outs[0].(*MergedResultWithOffsets)
		assert.Equal(t, []int64{1, 2, 3, 4}, merged.IDs.GetIntId().GetData())
		assert.Len(t, merged.Selections, 4)
	})

	t.Run("timestamp dedup keeps latest", func(t *testing.T) {
		op := NewMergeByPKWithOffsetsOperator(10, reduce.IReduceNoOrder)
		res1 := &segcorepb.RetrieveResults{Ids: makeSegcoreIntIDs([]int64{1, 2}), Offset: []int64{100, 200}, FieldsData: []*schemapb.FieldData{makeSegcoreTsField([]int64{100, 100})}}
		res2 := &segcorepb.RetrieveResults{Ids: makeSegcoreIntIDs([]int64{1, 3}), Offset: []int64{101, 300}, FieldsData: []*schemapb.FieldData{makeSegcoreTsField([]int64{200, 100})}}

		outs, err := op.Run(ctx, nil, []*segcorepb.RetrieveResults{res1, res2})
		require.NoError(t, err)
		merged := outs[0].(*MergedResultWithOffsets)
		assert.Equal(t, []int64{1, 2, 3}, merged.IDs.GetIntId().GetData())
		assert.Equal(t, int64(101), merged.Selections[0].Offset)
	})

	t.Run("single result", func(t *testing.T) {
		op := NewMergeByPKWithOffsetsOperator(10, reduce.IReduceNoOrder)
		res := &segcorepb.RetrieveResults{Ids: makeSegcoreIntIDs([]int64{1, 2}), Offset: []int64{10, 20}, FieldsData: []*schemapb.FieldData{makeSegcoreTsField([]int64{1, 1})}}
		outs, err := op.Run(ctx, nil, []*segcorepb.RetrieveResults{res})
		require.NoError(t, err)
		merged := outs[0].(*MergedResultWithOffsets)
		assert.Equal(t, []int64{1, 2}, merged.IDs.GetIntId().GetData())
	})

	t.Run("empty input", func(t *testing.T) {
		op := NewMergeByPKWithOffsetsOperator(10, reduce.IReduceNoOrder)
		outs, err := op.Run(ctx, nil, []*segcorepb.RetrieveResults{})
		require.NoError(t, err)
		merged := outs[0].(*MergedResultWithOffsets)
		assert.Nil(t, merged.IDs.GetIdField())
		assert.Empty(t, merged.Selections)
	})

	t.Run("string pk", func(t *testing.T) {
		op := NewMergeByPKWithOffsetsOperator(10, reduce.IReduceNoOrder)
		res1 := &segcorepb.RetrieveResults{Ids: makeSegcoreStrIDs([]string{"a", "c", "e"}), Offset: []int64{1, 3, 5}, FieldsData: []*schemapb.FieldData{makeSegcoreTsField([]int64{1, 1, 1})}}
		res2 := &segcorepb.RetrieveResults{Ids: makeSegcoreStrIDs([]string{"b", "d", "f"}), Offset: []int64{2, 4, 6}, FieldsData: []*schemapb.FieldData{makeSegcoreTsField([]int64{1, 1, 1})}}
		outs, err := op.Run(ctx, nil, []*segcorepb.RetrieveResults{res1, res2})
		require.NoError(t, err)
		merged := outs[0].(*MergedResultWithOffsets)
		assert.Equal(t, []string{"a", "b", "c", "d", "e", "f"}, merged.IDs.GetStrId().GetData())
	})
}

func TestFetchFieldsDataOperator_EmptySelections(t *testing.T) {
	paramtable.Init()
	op := NewFetchFieldsDataOperator(nil, nil, nil, nil)
	outs, err := op.Run(context.Background(), nil, &MergedResultWithOffsets{IDs: makeSegcoreIntIDs([]int64{1, 2}), Selections: nil})
	require.NoError(t, err)
	out := outs[0].(*segcorepb.RetrieveResults)
	assert.Equal(t, []int64{1, 2}, out.GetIds().GetIntId().GetData())
	assert.Empty(t, out.GetFieldsData())
}

// =========================================================================
// Element-level tests for MergeByPKWithOffsetsOperator
// =========================================================================

func makeElementIndices(indices ...int32) *segcorepb.ElementIndices {
	return &segcorepb.ElementIndices{Indices: indices}
}

func TestMergeByPKWithOffsetsOperator_ElementLevel_Basic(t *testing.T) {
	ctx := context.Background()
	op := NewMergeByPKWithOffsetsOperator(100, reduce.IReduceNoOrder)

	res1 := &segcorepb.RetrieveResults{
		Ids:            makeSegcoreIntIDs([]int64{1, 3}),
		Offset:         []int64{10, 30},
		FieldsData:     []*schemapb.FieldData{makeSegcoreTsField([]int64{1, 1})},
		ElementLevel:   true,
		ElementIndices: []*segcorepb.ElementIndices{makeElementIndices(0, 1), makeElementIndices(2)},
	}
	res2 := &segcorepb.RetrieveResults{
		Ids:            makeSegcoreIntIDs([]int64{2}),
		Offset:         []int64{20},
		FieldsData:     []*schemapb.FieldData{makeSegcoreTsField([]int64{1})},
		ElementLevel:   true,
		ElementIndices: []*segcorepb.ElementIndices{makeElementIndices(0, 3, 5)},
	}

	outs, err := op.Run(ctx, nil, []*segcorepb.RetrieveResults{res1, res2})
	require.NoError(t, err)
	merged := outs[0].(*MergedResultWithOffsets)

	assert.True(t, merged.ElementLevel)
	assert.Equal(t, []int64{1, 2, 3}, merged.IDs.GetIntId().GetData())
	assert.Len(t, merged.Selections, 3)
	// PK=1 has 2 elements, PK=2 has 3 elements, PK=3 has 1 element
	assert.Equal(t, []int32{0, 1}, merged.Selections[0].ElementIndices.GetIndices())
	assert.Equal(t, []int32{0, 3, 5}, merged.Selections[1].ElementIndices.GetIndices())
	assert.Equal(t, []int32{2}, merged.Selections[2].ElementIndices.GetIndices())
}

func TestMergeByPKWithOffsetsOperator_ElementLevel_LimitByElementCount(t *testing.T) {
	ctx := context.Background()
	// limit=4: PK=1 has 2 elements, PK=2 has 3 elements → 2+3=5 > 4, so PK=2 still included
	// (limit check is "availableCount < limit" at loop start, not after increment)
	op := NewMergeByPKWithOffsetsOperator(4, reduce.IReduceNoOrder)

	res := &segcorepb.RetrieveResults{
		Ids:            makeSegcoreIntIDs([]int64{1, 2, 3}),
		Offset:         []int64{10, 20, 30},
		FieldsData:     []*schemapb.FieldData{makeSegcoreTsField([]int64{1, 1, 1})},
		ElementLevel:   true,
		ElementIndices: []*segcorepb.ElementIndices{makeElementIndices(0, 1), makeElementIndices(0, 1, 2), makeElementIndices(0)},
	}

	outs, err := op.Run(ctx, nil, []*segcorepb.RetrieveResults{res})
	require.NoError(t, err)
	merged := outs[0].(*MergedResultWithOffsets)

	// PK=1 (2 elems) + PK=2 (3 elems) = 5 >= limit=4, PK=3 excluded
	assert.Equal(t, []int64{1, 2}, merged.IDs.GetIntId().GetData())
	assert.Len(t, merged.Selections, 2)
}

func TestMergeByPKWithOffsetsOperator_ElementLevel_EmptySegments(t *testing.T) {
	for _, emptyFirst := range []bool{true, false} {
		name := "empty_last"
		if emptyFirst {
			name = "empty_first"
		}
		t.Run(name, func(t *testing.T) {
			empty := &segcorepb.RetrieveResults{
				FieldsData:   []*schemapb.FieldData{makeSegcoreTsField(nil)},
				ElementLevel: true,
			}
			nonempty := &segcorepb.RetrieveResults{
				Ids:            makeSegcoreIntIDs([]int64{1, 2, 3}),
				Offset:         []int64{10, 20, 30},
				FieldsData:     []*schemapb.FieldData{makeSegcoreTsField([]int64{1, 1, 1})},
				ElementLevel:   true,
				ElementIndices: []*segcorepb.ElementIndices{makeElementIndices(1, 3), makeElementIndices(0, 2, 4), makeElementIndices(0)},
			}
			results := []*segcorepb.RetrieveResults{nonempty, empty}
			segmentIndex := 0
			if emptyFirst {
				results = []*segcorepb.RetrieveResults{empty, nonempty}
				segmentIndex = 1
			}
			// Four elements require two documents; counting documents instead
			// would incorrectly retain PK=3. Exact element trimming happens later.
			op := NewMergeByPKWithOffsetsOperator(4, reduce.IReduceNoOrder)
			outs, err := op.Run(context.Background(), nil, results)
			require.NoError(t, err)
			merged := outs[0].(*MergedResultWithOffsets)
			require.True(t, merged.ElementLevel)
			require.Equal(t, []int64{1, 2}, merged.IDs.GetIntId().GetData())
			require.Len(t, merged.Selections, 2)
			for i, selection := range merged.Selections {
				assert.Equal(t, segmentIndex, selection.SegmentIndex)
				assert.Equal(t, nonempty.Offset[i], selection.Offset)
				assert.Equal(t, nonempty.ElementIndices[i].GetIndices(), selection.ElementIndices.GetIndices())
			}
		})
	}
}

func TestMergeByPKWithOffsetsOperator_ElementLevel_DupPK_HigherTsWins(t *testing.T) {
	ctx := context.Background()
	op := NewMergeByPKWithOffsetsOperator(100, reduce.IReduceNoOrder)

	// res1: PK=1 with ts=100, 2 elements
	// res2: PK=1 with ts=200, 3 elements (should replace)
	res1 := &segcorepb.RetrieveResults{
		Ids:            makeSegcoreIntIDs([]int64{1}),
		Offset:         []int64{10},
		FieldsData:     []*schemapb.FieldData{makeSegcoreTsField([]int64{100})},
		ElementLevel:   true,
		ElementIndices: []*segcorepb.ElementIndices{makeElementIndices(0, 1)},
	}
	res2 := &segcorepb.RetrieveResults{
		Ids:            makeSegcoreIntIDs([]int64{1}),
		Offset:         []int64{20},
		FieldsData:     []*schemapb.FieldData{makeSegcoreTsField([]int64{200})},
		ElementLevel:   true,
		ElementIndices: []*segcorepb.ElementIndices{makeElementIndices(0, 1, 2)},
	}

	outs, err := op.Run(ctx, nil, []*segcorepb.RetrieveResults{res1, res2})
	require.NoError(t, err)
	merged := outs[0].(*MergedResultWithOffsets)

	assert.Equal(t, []int64{1}, merged.IDs.GetIntId().GetData())
	// Should have the higher-ts version with 3 elements
	assert.Equal(t, []int32{0, 1, 2}, merged.Selections[0].ElementIndices.GetIndices())
	assert.Equal(t, int64(20), merged.Selections[0].Offset)
}

func TestMergeByPKWithOffsetsOperator_ElementLevel_InconsistentFlag(t *testing.T) {
	ctx := context.Background()
	op := NewMergeByPKWithOffsetsOperator(100, reduce.IReduceNoOrder)

	res1 := &segcorepb.RetrieveResults{
		Ids: makeSegcoreIntIDs([]int64{1}), Offset: []int64{10},
		FieldsData:   []*schemapb.FieldData{makeSegcoreTsField([]int64{1})},
		ElementLevel: true, ElementIndices: []*segcorepb.ElementIndices{makeElementIndices(0)},
	}
	res2 := &segcorepb.RetrieveResults{
		Ids: makeSegcoreIntIDs([]int64{2}), Offset: []int64{20},
		FieldsData:   []*schemapb.FieldData{makeSegcoreTsField([]int64{1})},
		ElementLevel: false,
	}

	_, err := op.Run(ctx, nil, []*segcorepb.RetrieveResults{res1, res2})
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "inconsistent element-level flag")
}

func TestMergeByPKWithOffsetsOperator_ElementLevel_IndicesLengthMismatch(t *testing.T) {
	ctx := context.Background()
	op := NewMergeByPKWithOffsetsOperator(100, reduce.IReduceNoOrder)

	res := &segcorepb.RetrieveResults{
		Ids: makeSegcoreIntIDs([]int64{1, 2}), Offset: []int64{10, 20},
		FieldsData:     []*schemapb.FieldData{makeSegcoreTsField([]int64{1, 1})},
		ElementLevel:   true,
		ElementIndices: []*segcorepb.ElementIndices{makeElementIndices(0)}, // length 1 != ids length 2
	}

	_, err := op.Run(ctx, nil, []*segcorepb.RetrieveResults{res})
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "element_indices length")
}

func TestFetchFieldsDataOperatorArrowCompatibility(t *testing.T) {
	paramtable.Init()
	cfg := &paramtable.Get().CommonCfg.InterfaceZeroCopyEnabled
	old := cfg.GetValue()
	defer paramtable.Get().Save(cfg.Key, old)
	require.NoError(t, paramtable.Get().Save(cfg.Key, "true"))
	for _, tc := range []struct {
		name     string
		segments []Segment
	}{
		{"local", []Segment{&LocalSegment{}, &LocalSegment{}}},
		{"sn", []Segment{&viewQueryGrowingSegment{}, &viewQueryGrowingSegment{}}},
		{"mixed", []Segment{&LocalSegment{}, &viewQueryGrowingSegment{}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			arrow := mockey.Mock(fetchFieldsArrow).Return([]any{"arrow"}, nil).Build()
			defer arrow.UnPatch()
			fallback := mockey.Mock(fetchFieldsProto).Return([]any{"proto"}, nil).Build()
			defer fallback.UnPatch()
			op := NewFetchFieldsDataOperator(tc.segments, nil, nil, nil)
			out, err := op.Run(context.Background(), nil, &MergedResultWithOffsets{
				IDs: makeSegcoreIntIDs([]int64{1}), Selections: []OffsetSelection{{SegmentIndex: 0, Offset: 0}},
			})
			require.NoError(t, err)
			require.Equal(t, []any{"arrow"}, out)
			require.Zero(t, fallback.Times())
		})
	}
}

func TestFetchFieldsAsRecordReleasesLocalPins(t *testing.T) {
	// The mocked native fill receives a valid handle after pinning.
	native := struct{ segcore.CSegment }{}
	local, failed := &LocalSegment{csegment: native}, &LocalSegment{}
	sn := &viewQueryGrowingSegment{csegment: native}
	for _, tc := range []struct {
		name                         string
		segments                     []Segment
		wantPin, wantUnpin, wantFill int
	}{
		{"sn", []Segment{sn}, 0, 0, 1},
		{"sealed_read_state", []Segment{&sealedReadState{native: native}}, 0, 0, 1},
		{"missing_read_state", []Segment{&sealedReadState{}}, 0, 0, 0},
		{"mixed_fill_failure", []Segment{sn, local}, 1, 1, 1},
		{"partial_pin_failure", []Segment{local, sn, failed}, 2, 1, 0},
		{"unsupported_segment", []Segment{local, nil}, 1, 1, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pin := mockey.Mock((*LocalSegment).PinIfNotReleased).To(func(s *LocalSegment) error {
				if s == failed {
					return merr.ErrSegmentNotLoaded
				}
				return nil
			}).Build()
			defer pin.UnPatch()
			unpin := mockey.Mock((*LocalSegment).Unpin).To(func(s *LocalSegment) {
				require.Same(t, local, s, "only a successfully acquired local pin may be released")
			}).Build()
			defer unpin.UnPatch()
			fill := mockey.Mock(segcore.FillRetrieveFieldsOrdered).Return(nil, context.Canceled).Build()
			defer fill.UnPatch()
			_, err := fetchFieldsAsRecord(context.Background(), tc.segments, nil, &MergedResultWithOffsets{}, 1024)
			require.Error(t, err)
			require.EqualValues(t, tc.wantPin, pin.Times())
			require.EqualValues(t, tc.wantUnpin, unpin.Times())
			require.EqualValues(t, tc.wantFill, fill.Times())
		})
	}
}

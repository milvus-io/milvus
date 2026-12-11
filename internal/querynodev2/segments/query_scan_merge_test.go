// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package segments

import (
	"context"
	"fmt"
	"math/rand"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/function/chain"
	"github.com/milvus-io/milvus/internal/util/function/chain/types"
	"github.com/milvus-io/milvus/internal/util/queryutil"
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/segcorepb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func scanIdentityRecord(pool memory.Allocator, offsets, pks, timestamps []int64, stringPK bool) arrow.Record {
	ob, tb := array.NewInt64Builder(pool), array.NewInt64Builder(pool)
	defer ob.Release()
	defer tb.Release()
	ob.AppendValues(offsets, nil)
	tb.AppendValues(timestamps, nil)
	var pk arrow.Array
	if stringPK {
		b := array.NewStringBuilder(pool)
		defer b.Release()
		for _, id := range pks {
			b.Append(fmt.Sprintf("pk-%02d", id))
		}
		pk = b.NewArray()
	} else {
		b := array.NewInt64Builder(pool)
		defer b.Release()
		b.AppendValues(pks, nil)
		pk = b.NewArray()
	}
	cols := []arrow.Array{ob.NewArray(), pk, tb.NewArray()}
	defer func() {
		for _, col := range cols {
			col.Release()
		}
	}()
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "$seg_offset", Type: arrow.PrimitiveTypes.Int64},
		{Name: "$id", Type: pk.DataType()},
		{Name: "$timestamp", Type: arrow.PrimitiveTypes.Int64},
	}, nil)
	return array.NewRecord(schema, cols, int64(len(offsets)))
}

// Compare against the pre-existing reducer, including stable ties, duplicate
// replacement, all reduce modes, empty inputs and query limits. The source row
// must follow the chosen identity rather than the sorted row position.
func TestQueryScanArrowMergeMatchesProto(t *testing.T) {
	for _, stringPK := range []bool{false, true} {
		t.Run(fmt.Sprint(stringPK), func(t *testing.T) {
			pool := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer pool.AssertSize(t, 0)
			rng := rand.New(rand.NewSource(71))
			for trial := 0; trial < 40; trial++ {
				var scans []*chain.DataFrame
				var reference []*segcorepb.RetrieveResults
				for seg := 0; seg < 4; seg++ {
					n := rng.Intn(15)
					offsets, pks, timestamps := make([]int64, n), make([]int64, n), make([]int64, n)
					ids := &schemapb.IDs{}
					for i := 0; i < n; i++ {
						offsets[i] = int64(i*3 + 7)
						pks[i] = int64(rng.Intn(8))
						timestamps[i] = int64(rng.Intn(5))
						if stringPK {
							typeutil.AppendPKs(ids, fmt.Sprintf("pk-%02d", pks[i]))
						} else {
							typeutil.AppendPKs(ids, pks[i])
						}
					}
					order := make([]int, n)
					for i := range order {
						order[i] = i
					}
					sort.SliceStable(order, func(i, j int) bool { return pks[order[i]] < pks[order[j]] })
					sortedOffsets, sortedPKs, sortedTS := make([]int64, n), make([]int64, n), make([]int64, n)
					for i, row := range order {
						sortedOffsets[i], sortedPKs[i], sortedTS[i] = offsets[row], pks[row], timestamps[row]
					}
					record := scanIdentityRecord(pool, sortedOffsets, sortedPKs, sortedTS, stringPK)
					scan := scanFrameFromRecord(t, record)
					record.Release()
					scans = append(scans, scan)
					ref := &segcorepb.RetrieveResults{Ids: ids, Offset: append([]int64(nil), offsets...), FieldsData: []*schemapb.FieldData{makeSegcoreTsField(timestamps)}}
					sort.Stable(&byPK{r: ref})
					reference = append(reference, ref)
				}
				for _, mode := range []reduce.IReduceType{reduce.IReduceNoOrder, reduce.IReduceInOrder, reduce.IReduceInOrderForBest} {
					for _, limit := range []int64{-1, 0, 1, 3, 100} {
						expected, err := NewMergeByPKWithOffsetsOperator(limit, mode).Run(context.Background(), nil, reference)
						require.NoError(t, err)
						actual, err := mergeQueryScanResults(scans, limit, mode)
						require.NoError(t, err)
						want := expected[0].(*MergedResultWithOffsets)
						exported, err := chain.ToRetrieveResults(actual.Frame)
						require.NoError(t, err)
						if len(want.Selections) > 0 {
							require.True(t, proto.Equal(want.IDs, exported.Ids))
						}
						require.Equal(t, want.Selections, actual.Selections)
						if len(actual.Selections) > 0 {
							offsets, err := queryFrameInt64Column(actual.Frame, "$seg_offset")
							require.NoError(t, err)
							for i, sel := range actual.Selections {
								require.Equal(t, sel.Offset, offsets.Value(i))
							}
						}
						actual.Frame.Release()
					}
				}
				for _, scan := range scans {
					scan.Release()
				}
			}
		})
	}
}

func TestQueryScanArrowIdentityValidation(t *testing.T) {
	pool := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer pool.AssertSize(t, 0)
	record := scanIdentityRecord(pool, []int64{8, 3}, []int64{200, 100}, []int64{1, 2}, false)
	defer record.Release()
	scan := scanFrameFromRecord(t, record)
	defer scan.Release()
	view, err := prepareQueryFrame(scan)
	require.NoError(t, err)
	require.Equal(t, 2, view.rows)
	_, err = queryScanColumn(nil, "$seg_offset")
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	_, err = queryScanColumn(record, "missing")
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	strings := scanIdentityRecord(pool, []int64{8}, []int64{100}, []int64{1}, true)
	defer strings.Release()
	stringFrame := scanFrameFromRecord(t, strings)
	defer stringFrame.Release()
	_, err = queryFrameInt64Column(stringFrame, "$id")
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	nulls := array.NewInt64Builder(pool)
	nulls.AppendNull()
	nullColumn := nulls.NewArray()
	nulls.Release()
	nullRecord := array.NewRecord(arrow.NewSchema([]arrow.Field{{Name: "$seg_offset", Type: arrow.PrimitiveTypes.Int64, Nullable: true}}, nil), []arrow.Array{nullColumn}, 1)
	nullColumn.Release()
	_, err = queryScanColumn(nullRecord, "$seg_offset")
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	nullRecord.Release()
	duplicateRecord := array.NewRecord(arrow.NewSchema([]arrow.Field{{Name: "$seg_offset", Type: arrow.PrimitiveTypes.Int64}, {Name: "$seg_offset", Type: arrow.PrimitiveTypes.Int64}}, nil), []arrow.Array{record.Column(0), record.Column(0)}, 2)
	_, err = queryScanColumn(duplicateRecord, "$seg_offset")
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	duplicateRecord.Release()
	other := scanFrameFromRecord(t, strings)
	defer other.Release()
	_, err = mergeQueryScanResults([]*chain.DataFrame{scan, other}, -1, reduce.IReduceNoOrder)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
}

func scanFrameFromRecord(t *testing.T, record arrow.Record) *chain.DataFrame {
	t.Helper()
	builder := chain.NewDataFrameBuilder().SetChunkSizes([]int64{record.NumRows()})
	defer builder.Release()
	for i, field := range record.Schema().Fields() {
		column := record.Column(i)
		column.Retain()
		require.NoError(t, builder.AddColumnFromChunks(field.Name, []arrow.Array{column}))
	}
	return builder.Build()
}

func TestQueryScanFrameOwnsIdentityColumns(t *testing.T) {
	pool := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer pool.AssertSize(t, 0)
	record := scanIdentityRecord(pool, []int64{3, 8}, []int64{100, 200}, []int64{2, 1}, false)
	frame := scanFrameFromRecord(t, record)
	record.Release()
	defer frame.Release()
	view, err := prepareQueryFrame(frame)
	require.NoError(t, err)
	require.Equal(t, int64(100), view.pk(0))
	require.Equal(t, []int64{3, 8}, view.offsets.Int64Values())
}

func TestQueryScanLateIdentitiesOwnBuffers(t *testing.T) {
	pool := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer pool.AssertSize(t, 0)
	identities := scanIdentityRecord(pool, []int64{3, 8}, []int64{100, 200}, []int64{2, 1}, false)
	offsets := array.NewRecord(arrow.NewSchema([]arrow.Field{identities.Schema().Field(0)}, nil), []arrow.Array{identities.Column(0)}, 2)
	frame := scanFrameFromRecord(t, offsets)
	offsets.Release()
	joined, err := withQueryIdentities(frame, identities)
	require.NoError(t, err)
	frame.Release()
	identities.Release()
	defer joined.Release()
	view, err := prepareQueryFrame(joined)
	require.NoError(t, err)
	require.Equal(t, int64(100), view.pk(0))
	require.Equal(t, []int64{3, 8}, view.offsets.Int64Values())
	require.Equal(t, []int64{2, 1}, view.timestamps.Int64Values())
}

func TestQueryScanIdentityFrameOwnership(t *testing.T) {
	for _, offsets := range [][]int64{{8, 3}, {3, 8}, {8}} {
		pool := memory.NewCheckedAllocator(memory.DefaultAllocator)
		func() {
			record := scanIdentityRecord(pool, []int64{8, 3}, []int64{200, 100}, []int64{1, 2}, false)
			defer func() {
				if record != nil {
					record.Release()
				}
			}()
			builder := chain.NewDataFrameBuilder().SetChunkSizes([]int64{int64(len(offsets))})
			defer builder.Release()
			values := array.NewInt64Builder(pool)
			values.AppendValues(offsets, nil)
			require.NoError(t, builder.AddColumnFromChunks("$seg_offset", []arrow.Array{values.NewArray()}))
			values.AppendValues(offsets, nil)
			require.NoError(t, builder.AddColumnFromChunks("result", []arrow.Array{values.NewArray()}))
			values.Release()
			frame := builder.Build()
			joined, err := withQueryIdentities(frame, record)
			if len(offsets) != 2 || offsets[0] != 8 {
				require.ErrorIs(t, err, merr.ErrServiceInternal)
				require.Nil(t, joined)
				frame.Release()
				return
			}
			require.NoError(t, err)
			require.Same(t, frame.Column("result"), joined.Column("result"))
			frame.Release()
			// The joined frame owns PK/timestamp references after the original record dies.
			record.Release()
			record = nil
			defer joined.Release()
			view, err := prepareQueryFrame(joined)
			require.NoError(t, err)
			require.Equal(t, int64(200), view.pk(0))
			require.Equal(t, 2, view.rows)
			require.Equal(t, []int64{8, 3}, joined.Column("result").Chunk(0).(*array.Int64).Int64Values())
		}()
		pool.AssertSize(t, 0)
	}
}

func TestQueryScanMergedFrameOwnsComputedRows(t *testing.T) {
	pool := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer pool.AssertSize(t, 0)
	var frames []*chain.DataFrame
	for i, inputs := range [][]string{
		{`[{"content":"one","starts":[1],"ends":[2]}]`, `[{"content":"old","starts":[3],"ends":[4]}]`},
		{`[{"content":"two","starts":[2],"ends":[3]}]`, `[{"content":"latest","starts":[4,5],"ends":[5,6]}]`},
	} {
		pks, offsets := []int64{1, 3}, []int64{10, 30}
		if i == 1 {
			pks, offsets = []int64{2, 3}, []int64{20, 31}
		}
		record := scanIdentityRecord(pool, offsets, pks, []int64{int64(i + 1), int64(i + 1)}, false)
		base := scanFrameFromRecord(t, record)
		record.Release()
		builder := chain.NewDataFrameBuilder().SetChunkSizes([]int64{2})
		names := base.ColumnNames()
		if i == 1 {
			for left, right := 0, len(names)-1; left < right; left, right = left+1, right-1 {
				names[left], names[right] = names[right], names[left]
			}
		}
		for _, name := range names {
			require.NoError(t, builder.AddColumnFrom(base, name))
		}
		base.Release()
		values := array.NewBinaryBuilder(pool, arrow.BinaryTypes.Binary)
		for _, input := range inputs {
			values.Append([]byte(input))
		}
		require.NoError(t, builder.SetComputedField(arrow.Field{Name: "matches", Type: arrow.BinaryTypes.Binary, Metadata: arrow.NewMetadata(
			[]string{chain.ArrowDataTypeMetadataKey}, []string{fmt.Sprint(int(schemapb.DataType_JSON))},
		)}))
		require.NoError(t, builder.AddColumnFromChunks("matches", []arrow.Array{values.NewArray()}))
		values.Release()
		lists := array.NewListBuilder(pool, arrow.PrimitiveTypes.Int32)
		for row := 0; row < 2; row++ {
			lists.Append(true)
			lists.ValueBuilder().(*array.Int32Builder).AppendValues([]int32{int32(i), int32(row + 3)}, nil)
		}
		require.NoError(t, builder.AddColumnFromChunks(types.QueryElementIndicesFieldName, []arrow.Array{lists.NewArray()}))
		lists.Release()
		frames = append(frames, builder.Build())
		builder.Release()
	}
	// Two selected elements fill the worker quota with one document.
	// The complete list and its computed output stay aligned.
	capped, err := mergeQueryScanResults(frames, 2, reduce.IReduceNoOrder)
	require.NoError(t, err)
	cappedResult, err := chain.ToRetrieveResults(capped.Frame)
	require.NoError(t, err)
	capped.Frame.Release()
	require.Equal(t, []int64{1}, cappedResult.Ids.GetIntId().Data)
	require.Len(t, cappedResult.ElementIndices, 1)
	require.Equal(t, []int32{0, 3}, cappedResult.ElementIndices[0].Indices)
	columnOrders := make([][]string, len(frames))
	for i, frame := range frames {
		columnOrders[i] = append([]string(nil), frame.ColumnNames()...)
	}
	merged, err := mergeQueryScanResults(frames, -1, reduce.IReduceNoOrder)
	require.NoError(t, err)
	require.Equal(t, columnOrders[0], merged.Frame.ColumnNames())
	for i, frame := range frames {
		require.Equal(t, columnOrders[i], frame.ColumnNames())
		frame.Release()
	}
	defer merged.Frame.Release()
	require.Equal(t, []OffsetSelection{{SegmentIndex: 0, Offset: 10}, {SegmentIndex: 1, Offset: 20}, {SegmentIndex: 1, Offset: 31}}, merged.Selections)
	result, err := chain.ToRetrieveResults(merged.Frame)
	require.NoError(t, err)
	require.Equal(t, []int64{1, 2, 3}, result.Ids.GetIntId().Data)
	require.True(t, result.ElementLevel)
	require.Len(t, result.ElementIndices, 3)
	require.Equal(t, []int32{0, 3}, result.ElementIndices[0].Indices)
	require.Equal(t, []int32{1, 3}, result.ElementIndices[1].Indices)
	require.Equal(t, []int32{1, 4}, result.ElementIndices[2].Indices)
	require.Len(t, result.FieldsData, 1)
	require.Equal(t, []int64{1, 2, 2}, result.FieldsData[0].GetScalars().GetLongData().Data)
	require.Equal(t, schemapb.DataType_JSON, result.ComputedResults[0].Type)
	require.JSONEq(t, `[{"content":"latest","starts":[4,5],"ends":[5,6]}]`, string(result.ComputedResults[0].GetScalars().GetJsonData().Data[2]))
}

func TestQueryScanEmptyFramePreservesColumns(t *testing.T) {
	for _, pkType := range []schemapb.DataType{schemapb.DataType_Int64, schemapb.DataType_VarChar} {
		t.Run(pkType.String(), func(t *testing.T) {
			pk := &schemapb.FieldSchema{Name: "pk", FieldID: 100, DataType: pkType, IsPrimaryKey: true}
			vector := &schemapb.FieldSchema{
				Name: "vector", FieldID: 101, DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "8"}},
			}
			schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{pk, vector}}
			computed := arrow.NewSchema([]arrow.Field{{Name: "matches", Type: arrow.BinaryTypes.Binary, Metadata: arrow.NewMetadata(
				[]string{chain.ArrowDataTypeMetadataKey}, []string{fmt.Sprint(int(schemapb.DataType_JSON))},
			)}}, nil)
			frame, err := emptyQueryFrame(schema, []*schemapb.FieldSchema{pk, vector}, computed, true)
			require.NoError(t, err)
			defer frame.Release()
			require.Zero(t, frame.NumRows())
			require.False(t, frame.Schema().Field(frame.Schema().FieldIndices("matches")[0]).Nullable)
			require.ElementsMatch(t, []string{"$id", "$timestamp", "pk", "vector", "matches", types.QueryElementIndicesFieldName}, frame.ColumnNames())
			for _, name := range frame.ColumnNames() {
				require.NotEqual(t, arrow.NULL, frame.Column(name).DataType().ID())
				require.Empty(t, frame.Column(name).Chunks())
			}
			result, err := chain.ToRetrieveResults(frame)
			require.NoError(t, err)
			require.True(t, result.ElementLevel)
			require.Empty(t, result.ElementIndices)
			if pkType == schemapb.DataType_Int64 {
				require.NotNil(t, result.Ids.GetIntId())
			} else {
				require.NotNil(t, result.Ids.GetStrId())
			}
			require.Len(t, result.FieldsData, 3)
			require.Equal(t, int64(8), result.FieldsData[1].GetVectors().Dim)
			require.NotNil(t, result.FieldsData[2].GetScalars().GetLongData())
			require.Len(t, result.ComputedResults, 1)
			require.Equal(t, schemapb.DataType_JSON, result.ComputedResults[0].Type)
			require.NotNil(t, result.ComputedResults[0].GetScalars().GetJsonData())
			require.Empty(t, result.ComputedResults[0].GetScalars().GetJsonData().Data)
		})
	}
}

func TestQueryScanGatherRejectsMismatchedColumns(t *testing.T) {
	makeFrame := func(fields []arrow.Field) *chain.DataFrame {
		b := chain.NewDataFrameBuilder().SetChunkSizes([]int64{0})
		defer b.Release()
		for _, field := range fields {
			require.NoError(t, b.SetComputedField(field))
			require.NoError(t, b.AddColumns([]string{field.Name}, []*arrow.Chunked{arrow.NewChunked(field.Type, nil)}))
		}
		return b.Build()
	}
	field := arrow.Field{Name: "value", Type: arrow.PrimitiveTypes.Int64}
	otherField := arrow.Field{Name: "other", Type: arrow.PrimitiveTypes.Int64}
	first := makeFrame([]arrow.Field{field, otherField})
	defer first.Release()
	for name, fields := range map[string][]arrow.Field{
		"missing":  {field},
		"extra":    {field, otherField, {Name: "extra", Type: arrow.PrimitiveTypes.Int64}},
		"renamed":  {field, {Name: "renamed", Type: arrow.PrimitiveTypes.Int64}},
		"type":     {{Name: "value", Type: arrow.BinaryTypes.String}, otherField},
		"nullable": {{Name: "value", Type: arrow.PrimitiveTypes.Int64, Nullable: true}, otherField},
	} {
		t.Run(name, func(t *testing.T) {
			other := makeFrame(fields)
			defer other.Release()
			out, err := gatherQueryFrames([]*chain.DataFrame{first, other}, nil, nil)
			require.Nil(t, out)
			require.ErrorIs(t, err, merr.ErrServiceInternal)
		})
	}
}

func TestQueryScanOutputEstimateBeforeMaterialization(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	old := params.QuotaConfig.MaxOutputSize.GetValue()
	defer params.Save(params.QuotaConfig.MaxOutputSize.Key, old)
	pool := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer pool.AssertSize(t, 0)
	record := scanIdentityRecord(pool, []int64{0, 1, 2}, []int64{1, 2, 3}, []int64{1, 1, 1}, false)
	base := scanFrameFromRecord(t, record)
	record.Release()
	builder := chain.NewDataFrameBuilder().SetChunkSizes([]int64{3})
	for _, name := range base.ColumnNames() {
		require.NoError(t, builder.AddColumnFrom(base, name))
	}
	base.Release()
	values := array.NewBinaryBuilder(pool, arrow.BinaryTypes.Binary)
	values.Append([]byte("[]"))
	values.Append([]byte(strings.Repeat("x", 1024)))
	values.Append([]byte(strings.Repeat("y", 1024)))
	require.NoError(t, builder.SetComputedField(arrow.Field{Name: "matches", Type: arrow.BinaryTypes.Binary, Metadata: arrow.NewMetadata(
		[]string{chain.ArrowDataTypeMetadataKey}, []string{strconv.Itoa(int(schemapb.DataType_JSON))},
	)}))
	require.NoError(t, builder.AddColumnFromChunks("matches", []arrow.Array{values.NewArray()}))
	values.Release()
	frame := builder.Build()
	builder.Release()
	defer frame.Release()
	selected, err := mergeQueryScanResults([]*chain.DataFrame{frame}, 1, reduce.IReduceNoOrder)
	require.NoError(t, err)
	defer selected.Frame.Release()
	require.EqualValues(t, 1, selected.Frame.NumRows())
	check := func(t *testing.T, selected *queryScanMergeResult, limit, expectedBudget int64) {
		t.Helper()
		require.NoError(t, params.Save(params.QuotaConfig.MaxOutputSize.Key, strconv.FormatInt(limit, 10)))
		budget, err := queryFrameBudget(selected)
		if expectedBudget < 0 {
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			require.Equal(t, merr.InputError, merr.GetErrorType(err))
		} else {
			require.NoError(t, err)
			require.Equal(t, expectedBudget, budget)
		}
	}
	computedSize := int64(selected.Frame.Column("matches").Chunk(0).Data().SizeInBytes())
	t.Run("remaining budget for ordinary fields", func(t *testing.T) {
		check(t, selected, computedSize+123, 123)
	})
	t.Run("exact computed budget leaves zero for ordinary fields", func(t *testing.T) {
		check(t, selected, computedSize, 0)
	})
	t.Run("computed output alone exceeds budget", func(t *testing.T) {
		check(t, selected, computedSize-1, -1)
	})
	t.Run("element quota avoids materializing excess document payloads", func(t *testing.T) {
		var frames []*chain.DataFrame
		for i, payload := range []string{"[]", strings.Repeat("x", 1024), strings.Repeat("y", 1024)} {
			record := scanIdentityRecord(pool, []int64{int64(i)}, []int64{int64(i + 1)}, []int64{1}, false)
			base := scanFrameFromRecord(t, record)
			record.Release()
			builder := chain.NewDataFrameBuilder().SetChunkSizes([]int64{1})
			for _, name := range base.ColumnNames() {
				require.NoError(t, builder.AddColumnFrom(base, name))
			}
			base.Release()
			values := array.NewBinaryBuilder(pool, arrow.BinaryTypes.Binary)
			values.Append([]byte(payload))
			require.NoError(t, builder.SetComputedField(frame.Schema().Field(frame.Schema().FieldIndices("matches")[0])))
			require.NoError(t, builder.AddColumnFromChunks("matches", []arrow.Array{values.NewArray()}))
			values.Release()
			base = builder.Build()
			builder.Release()
			elements := withQueryScanElements(t, pool, base, [][]int32{{0, 1}})
			base.Release()
			defer elements.Release()
			frames = append(frames, elements)
		}
		capped, err := mergeQueryScanResults(frames, 2, reduce.IReduceNoOrder)
		require.NoError(t, err)
		defer capped.Frame.Release()
		require.Equal(t, []OffsetSelection{{SegmentIndex: 0, Offset: 0}}, capped.Selections)
		size := int64(capped.Frame.Column("matches").Chunk(0).Data().SizeInBytes())
		check(t, capped, size+123, 123)
		uncapped, err := mergeQueryScanResults(frames, -1, reduce.IReduceNoOrder)
		require.NoError(t, err)
		defer uncapped.Frame.Release()
		check(t, uncapped, size+123, -1)
	})
	t.Run("numeric computed output", func(t *testing.T) {
		record := scanIdentityRecord(pool, []int64{0, 1}, []int64{1, 2}, []int64{1, 1}, false)
		base := scanFrameFromRecord(t, record)
		record.Release()
		builder := chain.NewDataFrameBuilder().SetChunkSizes([]int64{2})
		defer builder.Release()
		for _, name := range base.ColumnNames() {
			require.NoError(t, builder.AddColumnFrom(base, name))
		}
		base.Release()
		require.NoError(t, builder.SetComputedField(arrow.Field{Name: "scores", Type: arrow.PrimitiveTypes.Int64}))
		numbers := array.NewInt64Builder(pool)
		numbers.AppendValues([]int64{10, 20}, nil)
		values := numbers.NewArray()
		numbers.Release()
		computedBytes := int64(values.Data().SizeInBytes())
		require.NoError(t, builder.AddColumnFromChunks("scores", []arrow.Array{values}))
		frame := builder.Build()
		defer frame.Release()
		result := &queryScanMergeResult{Frame: frame, Selections: []OffsetSelection{{Offset: 0}, {Offset: 1}}}
		check(t, result, computedBytes+16, 16)
	})
	t.Run("no computed projection passes full budget", func(t *testing.T) {
		record := scanIdentityRecord(pool, []int64{0, 1}, []int64{1, 2}, []int64{1, 1}, false)
		plain := scanFrameFromRecord(t, record)
		record.Release()
		defer plain.Release()
		result := &queryScanMergeResult{Frame: plain, Selections: []OffsetSelection{{Offset: 0}, {Offset: 1}}}
		check(t, result, 100, 100)
	})
}

// A per-segment element quota cannot replace the document cap without a refill
// contract: another segment can replace a selected version with fewer elements.
func TestQueryScanElementLimitAfterVersionReplacement(t *testing.T) {
	for _, truncateOldSegment := range []bool{false, true} {
		name := "complete candidates fill page"
		if truncateOldSegment {
			name = "element cap without refill underfills page"
		}
		t.Run(name, func(t *testing.T) {
			pool := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer pool.AssertSize(t, 0)
			makeFrame := func(offsets, pks, timestamps []int64, elements [][]int32, details []int64) *chain.DataFrame {
				record := scanIdentityRecord(pool, offsets, pks, timestamps, false)
				base := scanFrameFromRecord(t, record)
				record.Release()
				defer base.Release()
				builder := chain.NewDataFrameBuilder().SetChunkSizes([]int64{int64(len(pks))})
				defer builder.Release()
				for _, name := range base.ColumnNames() {
					require.NoError(t, builder.AddColumnFrom(base, name))
				}
				lists := array.NewListBuilder(pool, arrow.PrimitiveTypes.Int32)
				defer lists.Release()
				for _, indices := range elements {
					lists.Append(true)
					lists.ValueBuilder().(*array.Int32Builder).AppendValues(indices, nil)
				}
				require.NoError(t, builder.AddColumnFromChunks(types.QueryElementIndicesFieldName, []arrow.Array{lists.NewArray()}))
				values := array.NewInt64Builder(pool)
				defer values.Release()
				values.AppendValues(details, nil)
				require.NoError(t, builder.SetComputedField(arrow.Field{Name: "matches", Type: arrow.PrimitiveTypes.Int64}))
				require.NoError(t, builder.AddColumnFromChunks("matches", []arrow.Array{values.NewArray()}))
				return builder.Build()
			}
			offsets, pks, timestamps := []int64{10, 20}, []int64{1, 2}, []int64{10, 10}
			elements, details := [][]int32{{0, 1, 2, 3}, {1, 3, 5}}, []int64{100, 200}
			if truncateOldSegment {
				// Simulate stopping Grep after PK 1 alone contributes four elements.
				offsets, pks, timestamps = offsets[:1], pks[:1], timestamps[:1]
				elements, details = elements[:1], details[:1]
			}
			old := makeFrame(offsets, pks, timestamps, elements, details)
			newer := makeFrame([]int64{30}, []int64{1}, []int64{20}, [][]int32{{7}}, []int64{101})
			defer old.Release()
			defer newer.Release()
			merged, err := mergeQueryScanResults([]*chain.DataFrame{old, newer}, 4, reduce.IReduceNoOrder)
			require.NoError(t, err)
			defer merged.Frame.Release()
			exported, err := chain.ToRetrieveResults(merged.Frame)
			require.NoError(t, err)
			reply := &internalpb.RetrieveResults{
				Ids: exported.Ids, FieldsData: exported.FieldsData,
				ComputedResults: exported.ComputedResults, ElementLevel: exported.ElementLevel,
				ElementIndices: convertSegcoreElementIndicesToInternal(exported.ElementIndices),
			}
			out, err := queryutil.NewSortAndCheckPKPageOperator(reduce.IReduceNoOrder, nil, 4, 0).Run(context.Background(), nil, []*internalpb.RetrieveResults{reply})
			require.NoError(t, err)
			page := out[0].(*internalpb.RetrieveResults)
			require.True(t, page.ElementLevel)
			require.Equal(t, []int32{7}, page.ElementIndices[0].Indices)
			actualDetails := page.ComputedResults[0].GetScalars().GetLongData().Data
			if truncateOldSegment {
				require.Equal(t, []int64{1}, page.Ids.GetIntId().Data)
				require.Equal(t, []int64{101}, actualDetails)
			} else {
				require.Equal(t, []int64{1, 2}, page.Ids.GetIntId().Data)
				require.Equal(t, []int32{1, 3, 5}, page.ElementIndices[1].Indices)
				require.Equal(t, []int64{101, 200}, actualDetails)
				require.Equal(t, 4, len(page.ElementIndices[0].Indices)+len(page.ElementIndices[1].Indices))
				require.Equal(t, []OffsetSelection{{SegmentIndex: 1, Offset: 30}, {SegmentIndex: 0, Offset: 20}}, merged.Selections)
			}
		})
	}
}

func withQueryScanElements(t *testing.T, pool memory.Allocator, frame *chain.DataFrame, elements [][]int32) *chain.DataFrame {
	t.Helper()
	require.EqualValues(t, frame.NumRows(), len(elements))
	builder := chain.NewDataFrameBuilder().SetChunkSizes([]int64{frame.NumRows()})
	defer builder.Release()
	for _, name := range frame.ColumnNames() {
		require.NoError(t, builder.AddColumnFrom(frame, name))
	}
	lists := array.NewListBuilder(pool, arrow.PrimitiveTypes.Int32)
	defer lists.Release()
	// Exercise a sliced Arrow list whose first offset is not zero.
	lists.Append(true)
	lists.ValueBuilder().(*array.Int32Builder).AppendValues([]int32{99, 100}, nil)
	for _, indices := range elements {
		lists.Append(true)
		lists.ValueBuilder().(*array.Int32Builder).AppendValues(indices, nil)
	}
	values := lists.NewArray()
	defer values.Release()
	require.NoError(t, builder.AddColumnFromChunks(types.QueryElementIndicesFieldName, []arrow.Array{array.NewSlice(values, 1, int64(len(elements)+1))}))
	return builder.Build()
}

func TestQueryScanElementMergeCountsWinningVersions(t *testing.T) {
	for _, stringPK := range []bool{false, true} {
		t.Run(fmt.Sprint(stringPK), func(t *testing.T) {
			pool := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer pool.AssertSize(t, 0)
			makeFrame := func(pks, timestamps []int64, elements [][]int32) *chain.DataFrame {
				record := scanIdentityRecord(pool, pks, pks, timestamps, stringPK)
				defer record.Release()
				base := scanFrameFromRecord(t, record)
				defer base.Release()
				return withQueryScanElements(t, pool, base, elements)
			}
			old := makeFrame([]int64{1, 3, 5}, []int64{10, 10, 10}, [][]int32{{0, 1, 2, 3}, {0, 2, 4}, {1, 2}})
			newer := makeFrame([]int64{1, 2, 4}, []int64{20, 20, 20}, [][]int32{{7}, {0, 3}, {1, 2, 3, 4}})
			defer old.Release()
			defer newer.Release()
			for _, tc := range []struct {
				limit int64
				mode  reduce.IReduceType
				pks   []int64
			}{
				{0, reduce.IReduceNoOrder, nil},
				{1, reduce.IReduceNoOrder, []int64{1}},
				{3, reduce.IReduceNoOrder, []int64{1, 2}},
				{4, reduce.IReduceNoOrder, []int64{1, 2, 3}},
				{4, reduce.IReduceInOrder, []int64{1, 2, 3}},
				{-1, reduce.IReduceNoOrder, []int64{1, 2, 3, 4, 5}},
				{1, reduce.IReduceInOrderForBest, []int64{1, 2, 3, 4, 5}},
			} {
				merged, err := mergeQueryScanResults([]*chain.DataFrame{old, newer}, tc.limit, tc.mode)
				require.NoError(t, err)
				out, err := chain.ToRetrieveResults(merged.Frame)
				merged.Frame.Release()
				require.NoError(t, err)
				require.Len(t, merged.Selections, len(tc.pks))
				for i, pk := range tc.pks {
					want := any(pk)
					if stringPK {
						want = fmt.Sprintf("pk-%02d", pk)
					}
					require.Equal(t, want, typeutil.GetPK(out.Ids, int64(i)))
				}
				if len(tc.pks) > 0 {
					require.Equal(t, []int32{7}, out.ElementIndices[0].Indices)
				}
				if tc.limit == 4 && tc.mode == reduce.IReduceNoOrder {
					// Worker retains six elements for limit+offset=4. Proxy alone
					// applies offset=1 and trims the final document to one element.
					require.Equal(t, []int32{0, 2, 4}, out.ElementIndices[2].Indices)
					reply := &internalpb.RetrieveResults{
						Ids:            out.Ids,
						FieldsData:     out.FieldsData,
						ElementLevel:   true,
						ElementIndices: convertSegcoreElementIndicesToInternal(out.ElementIndices),
					}
					page, err := queryutil.NewSliceOperator(3, 1).Run(context.Background(), nil, reply)
					require.NoError(t, err)
					got := page[0].(*internalpb.RetrieveResults)
					require.Len(t, got.ElementIndices, 2)
					require.Equal(t, []int32{0, 3}, got.ElementIndices[0].Indices)
					require.Equal(t, []int32{0}, got.ElementIndices[1].Indices)
				}
			}
			for _, counts := range [][][]int32{{{0}, {2, 3, 4}, {5}, {6}}, {{0, 1, 2}, {3}, {4}, {5, 6}}} {
				// Replacements within one input must adjust, not accumulate, counts.
				frame := makeFrame([]int64{1, 1, 2, 3}, []int64{1, 2, 1, 1}, counts)
				merged, err := mergeQueryScanResults([]*chain.DataFrame{frame}, 4, reduce.IReduceNoOrder)
				require.NoError(t, err)
				out, err := chain.ToRetrieveResults(merged.Frame)
				merged.Frame.Release()
				frame.Release()
				require.NoError(t, err)
				wantRows := 3
				if len(counts[1]) == 3 {
					wantRows = 2
				}
				require.Len(t, out.ElementIndices, wantRows)
				require.Equal(t, counts[1], out.ElementIndices[0].Indices)
			}
			// Equal timestamps preserve the first version and its whole list.
			tied := makeFrame([]int64{1}, []int64{10}, [][]int32{{7}})
			defer tied.Release()
			merged, err := mergeQueryScanResults([]*chain.DataFrame{old, tied}, 3, reduce.IReduceNoOrder)
			require.NoError(t, err)
			defer merged.Frame.Release()
			require.Equal(t, []OffsetSelection{{SegmentIndex: 0, Offset: 1}}, merged.Selections)
		})
	}
}

func TestQueryScanElementModeValidation(t *testing.T) {
	pool := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer pool.AssertSize(t, 0)
	for _, count := range []int{0, 1} {
		record := scanIdentityRecord(pool, []int64{0}[:count], []int64{1}[:count], []int64{1}[:count], false)
		base := scanFrameFromRecord(t, record)
		record.Release()
		element := withQueryScanElements(t, pool, base, [][]int32{{0, 1}}[:count])
		for _, frames := range [][]*chain.DataFrame{{base, element}, {element, base}} {
			merged, err := mergeQueryScanResults(frames, 1, reduce.IReduceNoOrder)
			require.Nil(t, merged)
			require.ErrorIs(t, err, merr.ErrServiceInternal)
			require.Equal(t, merr.SystemError, merr.GetErrorType(err))
		}
		merged, err := mergeQueryScanResults([]*chain.DataFrame{element}, 1, reduce.IReduceNoOrder)
		require.NoError(t, err)
		merged.Frame.Release()
		element.Release()
		for _, wrongType := range []bool{false, true} {
			builder := chain.NewDataFrameBuilder().SetChunkSizes([]int64{int64(count)})
			for _, name := range base.ColumnNames() {
				require.NoError(t, builder.AddColumnFrom(base, name))
			}
			child := arrow.PrimitiveTypes.Int32
			if wrongType {
				child = arrow.PrimitiveTypes.Int64
			}
			lists := array.NewListBuilder(pool, child)
			if count > 0 {
				lists.AppendNull()
			}
			require.NoError(t, builder.AddColumnFromChunks(types.QueryElementIndicesFieldName, []arrow.Array{lists.NewArray()}))
			lists.Release()
			bad := builder.Build()
			builder.Release()
			merged, err := mergeQueryScanResults([]*chain.DataFrame{bad}, 1, reduce.IReduceNoOrder)
			if count == 0 && !wrongType {
				require.NoError(t, err)
				merged.Frame.Release()
			} else {
				require.Nil(t, merged)
				require.ErrorIs(t, err, merr.ErrServiceInternal)
				require.Equal(t, merr.SystemError, merr.GetErrorType(err))
			}
			bad.Release()
		}
		base.Release()
	}
}

func TestQueryScanReduceOutputBoundaries(t *testing.T) {
	pool := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer pool.AssertSize(t, 0)
	record := scanIdentityRecord(pool, []int64{0}, []int64{1}, []int64{1}, false)
	frame := scanFrameFromRecord(t, record)
	record.Release()
	defer frame.Release()
	req := &internalpb.RetrieveRequest{}
	scan := &QueryScan{
		req:      &querypb.QueryRequest{Req: req},
		results:  []RetrieveSegmentResult{{}},
		scanned:  []*chain.DataFrame{frame},
		schema:   &schemapb.CollectionSchema{},
		prepared: &chain.QueryChainPlan{OutputSchema: arrow.NewSchema(nil, nil)},
	}
	t.Run("unknown output field", func(t *testing.T) {
		req.OutputFieldsId = []int64{100}
		defer func() { req.OutputFieldsId = nil }()
		_, err := scan.Reduce(t.Context())
		require.ErrorContains(t, err, "missing retrieve output field")
	})
	t.Run("zero limit still requires the primary key schema", func(t *testing.T) {
		out, err := scan.Reduce(t.Context())
		require.NoError(t, err)
		defer out.Release()
		_, err = out.Finish(t.Context())
		require.ErrorContains(t, err, "missing QueryScan primary field schema")
	})
	t.Run("invalid budget before fetching fields", func(t *testing.T) {
		req.Limit = 1
		paramtable.Init()
		limit := &paramtable.Get().QuotaConfig.MaxOutputSize
		old := limit.SwapTempValue("-1")
		defer limit.SwapTempValue(old)
		_, err := scan.Reduce(t.Context())
		require.ErrorIs(t, err, merr.ErrServiceInternal)
	})
}

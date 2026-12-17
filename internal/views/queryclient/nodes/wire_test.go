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

package nodes

import (
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func geometryColumn(blobs ...[]byte) *schemapb.FieldData {
	return &schemapb.FieldData{FieldName: "geo", FieldId: 108, Type: schemapb.DataType_Geometry, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
		Data: &schemapb.ScalarField_GeometryData{GeometryData: &schemapb.GeometryArray{Data: blobs}},
	}}}
}

func timeColumn() *schemapb.FieldData {
	ts := time.Date(2025, 10, 21, 5, 6, 7, 891230000, time.UTC)
	return &schemapb.FieldData{FieldName: "time", FieldId: 109, Type: schemapb.DataType_Timestamptz, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
		Data: &schemapb.ScalarField_TimestamptzData{TimestamptzData: &schemapb.TimestamptzArray{Data: []int64{ts.UnixMicro()}}},
	}}}
}

func wireMeta() frame.ExecutionMeta {
	return frame.NewExecutionMeta(&frame.ReadBinding{ReadSchema: schema()}, winningPlans())
}

func TestSearchWireFinalizeNodeIteratorAndLegacyGeometry(t *testing.T) {
	wkb, err := common.ConvertWKTToWKB("POINT (2 5)")
	require.NoError(t, err)
	data := searchData([]int64{27}, []float32{.7567})
	data.ElementIndices = &schemapb.LongArray{Data: []int64{5}}
	data.FieldsData = []*schemapb.FieldData{geometryColumn(wkb), timeColumn()}
	data.GroupByFieldValues = []*schemapb.FieldData{geometryColumn(wkb)}
	f := searchFrame(data)
	f.ExecutionMeta = wireMeta()
	f.ResultSizeInsufficient = true
	f.CollectionName = "alias"
	before := proto.Clone(data)
	observed := 0
	var b dag.Builder
	input := dag.AddInput[*frame.SearchFrame](&b, "project")
	node := SearchWireFinalizeNode{ID: "wire", Input: input, Wire: frame.SearchWireSpec{
		WireSpec:   frame.WireSpec{IsIterator: true, SessionTs: 66, Timezone: "UTC", OnReduced: func() { observed++ }, MeasureReturnedBytes: true},
		Output:     frame.SearchOutputSpec{PrimaryField: schema().Fields[0]},
		QueryInfos: []*planpb.QueryInfo{{RoundDecimal: 2, SearchIteratorV2Info: &planpb.SearchIteratorV2Info{Token: "page"}}},
		MetricType: "IP", LegacyGroupByWire: true,
	}}
	require.Equal(t, frame.KindShape, node.Spec().Kind)
	require.Equal(t, dag.OutputMaterialized, node.Spec().OutputMode)
	out, err := run(t, &b, input.Bind(f), dag.Add(&b, node))
	require.NoError(t, err)
	require.Equal(t, 1, observed)
	require.True(t, merr.Ok(out.Result.Status))
	require.Equal(t, "alias", out.Result.CollectionName)
	require.EqualValues(t, 66, out.Result.SessionTs)
	require.True(t, out.ResultSizeInsufficient)
	require.Equal(t, f.ChannelSnapshots, out.ChannelSnapshots)
	require.Positive(t, out.ReturnedBytes)
	result := out.Result.Results
	require.Equal(t, []float32{.76}, result.Scores)
	iter := result.SearchIteratorV2Results
	require.Equal(t, "page", iter.GetToken())
	require.Equal(t, float32(.7567), iter.GetLastBound())
	// Pin the existing c1 layout independently of the decoder: float32
	// 0.7567, both flags, Int64, little-endian element 5, big-endian PK 27.
	require.Equal(t, "c1:F7dBPwMFBQAAAAAAAAAAAAAb", iter.Cursor)
	bound, typ, hasPK, pk, index, ok := frame.DecodeSearchIterCursor(iter.Cursor)
	require.True(t, ok && hasPK)
	require.Equal(t, float32(.7567), bound)
	require.Equal(t, schemapb.DataType_Int64, typ)
	require.Equal(t, frame.Int64ToBigEndianBytes(27), pk)
	require.EqualValues(t, 5, *index)
	require.Nil(t, result.GroupByFieldValues)
	for _, column := range []*schemapb.FieldData{result.FieldsData[0], result.GroupByFieldValue} {
		require.Equal(t, []string{"POINT (2 5)"}, column.GetScalars().GetGeometryWktData().GetData())
	}
	require.Equal(t, []string{"2025-10-21T05:06:07.89123Z"}, result.FieldsData[1].GetScalars().GetStringData().GetData())
	require.True(t, proto.Equal(before, data))

	// A second reader sees the untouched plural channel and unrounded scores.
	node.Wire.GuaranteeTimestamp = 1
	node.Wire.LegacyGroupByWire = false
	node.Wire.MeasureReturnedBytes = false
	f.IsAdvanced = true
	modern, err := node.Finalize(t.Context(), f)
	require.NoError(t, err)
	require.Zero(t, modern.Result.SessionTs)
	require.Nil(t, modern.Result.Results.GroupByFieldValue)
	require.Len(t, modern.Result.Results.GroupByFieldValues, 1)
	require.Equal(t, data.Scores, modern.Result.Results.Scores)
	require.True(t, proto.Equal(before, data))
}

func TestSearchWireCursorRejectsMalformedContinuation(t *testing.T) {
	for _, token := range []string{
		"c1:!",          // Invalid base64.
		"c1:AA",         // Truncated header.
		"c1:AAAAAAQF",   // Unknown flag.
		"c1:AAAAAAIFAQ", // Truncated element index.
		"c1:AAAAAAAFAQ", // Trailing data without a PK.
	} {
		_, _, _, _, _, ok := frame.DecodeSearchIterCursor(token)
		require.False(t, ok, token)
	}
	for _, ids := range []*schemapb.IDs{{}, testSearchResultStringIDs()} {
		hasPK, key, index := frame.LastPageCursorState(&schemapb.SearchResultData{Ids: ids})
		require.False(t, hasPK)
		require.Nil(t, key)
		require.Nil(t, index)
	}
}

func TestSearchWireFinalizeNodeGeometryOrdering(t *testing.T) {
	wkb, err := common.ConvertWKTToWKB("POINT (3 6)")
	require.NoError(t, err)
	col := geometryColumn(wkb, []byte{42})
	typeutil.SetFieldDataValidData(col, []bool{true, false})
	data := searchData(nil, nil)
	data.GroupByFieldValues = []*schemapb.FieldData{col, geometryColumn(wkb)}
	f := searchFrame(data)
	f.ExecutionMeta = wireMeta()
	observed := 0
	node := SearchWireFinalizeNode{Wire: frame.SearchWireSpec{WireSpec: frame.WireSpec{OnReduced: func() { observed++ }}, LegacyGroupByWire: true}}
	out, err := node.Finalize(t.Context(), f)
	require.NoError(t, err)
	values := out.Result.Results.GroupByFieldValues
	require.Len(t, values, 2)
	require.Nil(t, out.Result.Results.GroupByFieldValue)
	require.Equal(t, []string{"POINT (3 6)", ""}, values[0].GetScalars().GetGeometryWktData().GetData())
	require.Equal(t, []bool{true, false}, typeutil.GetFieldDataValidData(values[0]))
	require.Equal(t, []string{"POINT (3 6)"}, values[1].GetScalars().GetGeometryWktData().GetData())
	require.NoError(t, convertGeometry(t.Context(), values))
	require.Equal(t, 1, observed)
	for _, fields := range [][]*schemapb.FieldData{{geometryColumn([]byte{1})}, {col, geometryColumn([]byte{2})}} {
		data.GroupByFieldValues = fields
		before := proto.Clone(data)
		out, err = node.Finalize(t.Context(), f)
		require.Error(t, err)
		require.Nil(t, out)
		require.True(t, proto.Equal(before, data))
	}
	data.FieldsData = []*schemapb.FieldData{geometryColumn([]byte{3})}
	data.GroupByFieldValues = nil
	_, err = node.Finalize(t.Context(), f)
	require.Error(t, err)
	require.Equal(t, 1, observed, "geometry failures precede the reduce observation")
	data.FieldsData = []*schemapb.FieldData{timeColumn()}
	node.Wire.Timezone = "not/a/timezone"
	_, err = node.Finalize(t.Context(), f)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.Equal(t, 2, observed, "timestamp formatting follows the reduce observation")
}

func TestSearchWireFinalizeNodeAggregateAndEmptyBounds(t *testing.T) {
	data := searchData(nil, nil)
	data.AggBuckets = []*schemapb.AggBucket{{Count: 1, Hits: []*schemapb.AggHit{{Score: .62, Fields: []*schemapb.AggHitField{{}, {}}}}}}
	f := searchFrame(data)
	f.ExecutionMeta = wireMeta()
	f.Mode = frame.SearchAgg
	before := proto.Clone(data)
	node := SearchWireFinalizeNode{Wire: frame.SearchWireSpec{Output: frame.SearchOutputSpec{
		CollectionName: "alias", PrimaryField: schema().Fields[0], UserOutputFields: []string{"val"},
	}}}
	out, err := node.Finalize(t.Context(), f)
	require.NoError(t, err)
	require.Equal(t, "alias", out.Result.CollectionName)
	require.Equal(t, "pk", out.Result.Results.PrimaryFieldName)
	require.Equal(t, []string{"val"}, out.Result.Results.OutputFields)
	require.Len(t, out.Result.Results.AggBuckets[0].Hits[0].Fields, 2)
	require.True(t, proto.Equal(before, data))
	require.Equal(t, float32(math.MaxFloat32), lastBound(data, nil, "IP"))
	require.Equal(t, -float32(math.MaxFloat32), lastBound(data, nil, "L2"))
	incoming := float32(.44)
	require.Equal(t, incoming, lastBound(data, &incoming, "IP"))
	_, err = node.Finalize(t.Context(), &frame.SearchFrame{})
	require.ErrorIs(t, err, merr.ErrServiceInternal)
}

func TestQueryWireFinalizeNodeEmptyThenComputed(t *testing.T) {
	computed := longs(0)
	computed.FieldName = "computed"
	f := &frame.QueryFrame{
		QueryMeta: frame.QueryMeta{ExecutionMeta: wireMeta(), ReadUsage: &internalpb.QueryReadUsage{DataBytes: 81}},
		Result:    &internalpb.RetrieveResults{ComputedResults: []*schemapb.FieldData{computed}},
	}
	before := proto.Clone(f.Result)
	var b dag.Builder
	input := dag.AddInput[*frame.QueryFrame](&b, "query")
	node := QueryWireFinalizeNode{ID: "wire", Input: input, Wire: frame.QueryWireSpec{
		WireSpec:       frame.WireSpec{IsIterator: true, SessionTs: 21, MeasureReturnedBytes: true},
		OutputFieldIDs: []int64{100, 101}, OutputFields: []string{"pk", "val", "computed"}, CollectionName: "alias", PrimaryFieldName: "pk",
	}}
	require.Equal(t, frame.KindShape, node.Spec().Kind)
	require.Equal(t, dag.OutputMaterialized, node.Spec().OutputMode)
	output := dag.Add(&b, node)
	out, err := run(t, &b, input.Bind(f), output)
	require.NoError(t, err)
	require.True(t, merr.Ok(out.Result.Status))
	require.Equal(t, f.ChannelSnapshots, out.ChannelSnapshots)
	require.EqualValues(t, 81, out.ReadUsage.DataBytes)
	require.Zero(t, out.ReturnedBytes)
	require.Equal(t, "alias", out.Result.CollectionName)
	require.Equal(t, "pk", out.Result.PrimaryFieldName)
	require.EqualValues(t, 21, out.Result.SessionTs)
	fields := out.Result.FieldsData
	require.Len(t, fields, 3)
	require.EqualValues(t, 100, fields[0].FieldId)
	require.EqualValues(t, 101, fields[1].FieldId)
	require.Equal(t, "computed", fields[2].FieldName)
	require.NotSame(t, computed, fields[2])
	require.True(t, proto.Equal(before, f.Result))
	node.Wire.OutputFieldIDs = []int64{99999}
	_, err = node.Finalize(t.Context(), f)
	require.Error(t, err)
}

func TestQueryWireFinalizeNodeRequeryAndStructOwnership(t *testing.T) {
	wkb, err := common.ConvertWKTToWKB("POINT (4 7)")
	require.NoError(t, err)
	child := longs(201, 9)
	child.FieldName = "clips[size]"
	internal := &internalpb.RetrieveResults{
		FieldsData:   []*schemapb.FieldData{child, geometryColumn(wkb), timeColumn()},
		ElementLevel: true, ElementIndices: []*internalpb.ElementIndices{{Indices: []int32{3, 7}}, nil},
	}
	f := &frame.QueryFrame{QueryMeta: frame.QueryMeta{ExecutionMeta: wireMeta()}, Result: internal}
	f.Binding.ReadSchema.StructArrayFields = []*schemapb.StructArrayFieldSchema{{FieldID: 200, Name: "clips", Fields: []*schemapb.FieldSchema{{FieldID: 201}}}}
	before := proto.Clone(internal)
	observed := 0
	node := QueryWireFinalizeNode{Wire: frame.QueryWireSpec{
		WireSpec: frame.WireSpec{
			IsIterator: true, SessionTs: 55, GuaranteeTimestamp: 8, Timezone: "Asia/Shanghai", MeasureReturnedBytes: true,
			TimeFields: []string{"YEAR", "month", "day", "hour", "minute", "second", "microsecond"}, OnReduced: func() { observed++ },
		},
		OutputFields: []string{"clips[size]", "geo", "time"},
	}}
	resp, err := node.Finalize(t.Context(), f)
	require.NoError(t, err)
	require.Positive(t, resp.ReturnedBytes)
	require.Zero(t, resp.Result.SessionTs)
	require.Equal(t, []string{"geo", "time", "clips"}, resp.Result.OutputFields)
	fields := resp.Result.FieldsData
	require.Equal(t, []string{"POINT (4 7)"}, fields[0].GetScalars().GetGeometryWktData().GetData())
	require.Equal(t, schemapb.DataType_Array, fields[1].Type)
	require.Equal(t, []int64{2025, 10, 21, 13, 6, 7, 891230}, fields[1].GetScalars().GetArrayData().GetData()[0].GetLongData().GetData())
	require.Equal(t, "size", fields[2].GetStructArrays().GetFields()[0].GetFieldName())
	require.Equal(t, []int64{3, 7}, resp.Result.ElementIndices[0].GetIndices().GetData())
	require.Nil(t, resp.Result.ElementIndices[1])
	require.True(t, proto.Equal(before, internal))

	node.Wire.Requery = true
	node.Wire.Timezone = "not/a/timezone"
	read, err := node.Finalize(t.Context(), f)
	require.NoError(t, err)
	require.Equal(t, 2, observed)
	require.Zero(t, read.ReturnedBytes)
	require.Equal(t, "clips[size]", read.Result.FieldsData[0].GetFieldName())
	require.NotNil(t, read.Result.FieldsData[1].GetScalars().GetGeometryWktData())
	require.NotNil(t, read.Result.FieldsData[2].GetScalars().GetTimestamptzData())
	require.Equal(t, node.Wire.OutputFields, read.Result.OutputFields)
	require.True(t, proto.Equal(before, internal))
}

func TestQueryWireFinalizeNodeFormatsAfterGeometryAndMeasuresLast(t *testing.T) {
	observed := 0
	node := QueryWireFinalizeNode{Wire: frame.QueryWireSpec{WireSpec: frame.WireSpec{
		OnReduced: func() { observed++ }, Timezone: "UTC", TimeFields: []string{}, MeasureReturnedBytes: true,
	}}}
	f := &frame.QueryFrame{QueryMeta: frame.QueryMeta{ExecutionMeta: wireMeta()}, Result: &internalpb.RetrieveResults{
		FieldsData: []*schemapb.FieldData{longs(101, 6)}, ElementLevel: true, ElementIndices: []*internalpb.ElementIndices{{Indices: []int32{1, 3}}},
	}}
	out, err := node.Finalize(t.Context(), f)
	require.NoError(t, err)
	require.EqualValues(t, 24, out.ReturnedBytes)
	f.Result.FieldsData = []*schemapb.FieldData{geometryColumn([]byte{3})}
	_, err = node.Finalize(t.Context(), f)
	require.Error(t, err)
	require.Equal(t, 1, observed)
	f.Result.FieldsData = []*schemapb.FieldData{timeColumn()}
	node.Wire.Timezone = "not/a/timezone"
	node.Wire.TimeFields = []string{"year"}
	_, err = node.Finalize(t.Context(), f)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.ErrorContains(t, err, "invalid timezone")
	require.Equal(t, 2, observed)
	node.Wire.Timezone = "UTC"
	node.Wire.TimeFields = []string{"weekday"}
	_, err = node.Finalize(t.Context(), f)
	require.ErrorContains(t, err, "unsupported field")
	node.Wire.TimeFields = []string{}
	out, err = node.Finalize(t.Context(), f)
	require.NoError(t, err)
	require.Equal(t, []string{"2025-10-21T05:06:07.89123Z"}, out.Result.FieldsData[0].GetScalars().GetStringData().GetData())
	require.NotNil(t, f.Result.FieldsData[0].GetScalars().GetTimestamptzData())
	bad := longs(110, 8)
	bad.Type = schemapb.DataType_Timestamptz
	require.ErrorIs(t, FormatTimeFields(t.Context(), []*schemapb.FieldData{bad}, "UTC", nil), merr.ErrParameterInvalid)
	bad.Field = nil
	require.NoError(t, FormatTimeFields(t.Context(), []*schemapb.FieldData{bad}, "UTC", nil))
}

func TestWireNodesRejectUnboundInputsAndMalformedSizes(t *testing.T) {
	// The bitmap has two present values but the payload has only one.
	bad := longs(101, 1)
	typeutil.SetFieldDataValidData(bad, []bool{true, true})
	hits := searchFrame(searchData([]int64{1}, []float32{.7}))
	hits.ExecutionMeta = wireMeta()
	hits.Results[0].FieldsData = []*schemapb.FieldData{bad}
	rows := &frame.QueryFrame{QueryMeta: frame.QueryMeta{ExecutionMeta: wireMeta()}, Result: &internalpb.RetrieveResults{FieldsData: []*schemapb.FieldData{bad}}}
	var b, other dag.Builder
	search := dag.AddInput[*frame.SearchFrame](&b, "hits")
	query := dag.AddInput[*frame.QueryFrame](&b, "rows")
	args, err := dag.NewExecutor(dag.ExecConfig{}).Run(t.Context(), graph(t, &b, search.NodeID(), query.NodeID()), search.Bind(hits), query.Bind(rows))
	require.NoError(t, err)
	wire := frame.WireSpec{MeasureReturnedBytes: true}
	s := SearchWireFinalizeNode{Input: search, Wire: frame.SearchWireSpec{WireSpec: wire}}
	q := QueryWireFinalizeNode{Input: query, Wire: frame.QueryWireSpec{WireSpec: wire}}
	_, err = s.Run(t.Context(), nil, args)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	require.ErrorContains(t, err, "logical size")
	_, err = q.Run(t.Context(), nil, args)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	require.ErrorContains(t, err, "logical size")
	s.Input = dag.AddInput[*frame.SearchFrame](&other, "hits")
	q.Input = dag.AddInput[*frame.QueryFrame](&other, "rows")
	_, err = s.Run(t.Context(), nil, args)
	require.ErrorContains(t, err, "another graph")
	_, err = q.Run(t.Context(), nil, args)
	require.ErrorContains(t, err, "another graph")
}

func TestQueryWireFinalizeNodeCalcDistanceZeroIDAndMaxOutputSize(t *testing.T) {
	t.Run("zero-row calc_distance rewrite and zero-ID output append", func(t *testing.T) {
		computed := longs(0)
		computed.FieldName = "rounded"
		f := &frame.QueryFrame{
			QueryMeta: frame.QueryMeta{ExecutionMeta: wireMeta()},
			Result:    &internalpb.RetrieveResults{ComputedResults: []*schemapb.FieldData{computed}},
		}
		node := QueryWireFinalizeNode{Wire: frame.QueryWireSpec{
			OutputFieldIDs:         []int64{100, common.CalcDistanceFieldID},
			OutputFields:           []string{"pk"},
			CalcDistanceOutputName: "distance",
		}}
		out, err := node.Finalize(t.Context(), f)
		require.NoError(t, err)
		require.Equal(t, []string{"pk", "distance", "rounded"}, out.Result.OutputFields)
		require.Len(t, out.Result.FieldsData, 3)
		dist := out.Result.FieldsData[1]
		require.Equal(t, common.CalcDistanceFieldID, dist.GetFieldId())
		require.Equal(t, schemapb.DataType_Float, dist.GetType())
		require.Equal(t, "distance", dist.GetFieldName())
		require.NotNil(t, dist.GetScalars().GetFloatData())
	})

	t.Run("non-empty calc_distance preserves float data and valid bitmap", func(t *testing.T) {
		dist := &schemapb.FieldData{
			Type:      schemapb.DataType_Float,
			FieldId:   common.CalcDistanceFieldID,
			FieldName: "score",
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_FloatData{FloatData: &schemapb.FloatArray{Data: []float32{1.5, 0}}},
				},
			},
		}
		typeutil.SetFieldDataValidData(dist, []bool{true, false})
		f := &frame.QueryFrame{
			QueryMeta: frame.QueryMeta{ExecutionMeta: wireMeta()},
			Result:    &internalpb.RetrieveResults{FieldsData: []*schemapb.FieldData{longs(100, 1, 2), dist}},
		}
		node := QueryWireFinalizeNode{Wire: frame.QueryWireSpec{
			OutputFieldIDs:         []int64{100, common.CalcDistanceFieldID},
			OutputFields:           []string{"pk"},
			CalcDistanceOutputName: "score",
		}}
		out, err := node.Finalize(t.Context(), f)
		require.NoError(t, err)
		require.Equal(t, []string{"pk", "score"}, out.Result.OutputFields)
		require.Equal(t, []float32{1.5, 0}, out.Result.FieldsData[1].GetScalars().GetFloatData().GetData())
		require.Equal(t, []bool{true, false}, typeutil.GetFieldDataValidData(out.Result.FieldsData[1]))
	})

	t.Run("missing calc_distance column does not advertise name and maxOutputSize enforced", func(t *testing.T) {
		f := &frame.QueryFrame{
			QueryMeta: frame.QueryMeta{ExecutionMeta: wireMeta()},
			Result:    &internalpb.RetrieveResults{FieldsData: []*schemapb.FieldData{longs(100, 1)}},
		}
		node := QueryWireFinalizeNode{Wire: frame.QueryWireSpec{
			OutputFieldIDs:         []int64{100},
			OutputFields:           []string{"pk"},
			CalcDistanceOutputName: "distance",
		}}
		out, err := node.Finalize(t.Context(), f)
		require.NoError(t, err)
		require.Equal(t, []string{"pk"}, out.Result.OutputFields)

		node.Wire.MaxOutputSize = 1
		_, err = node.Finalize(t.Context(), f)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.ErrorContains(t, err, "maxOutputSize Limit")
	})
}

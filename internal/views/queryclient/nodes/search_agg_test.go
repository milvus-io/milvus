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
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/searchutil/agg"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/pkg/v3/util/testutils"
)

func (s *SearchNodeSuite) TestSerializeBucketKeyPreservesRequestedOrder() {
	bucket := &agg.AggBucketResult{
		Key: map[int64]interface{}{
			200: "brand-a",
			100: "category-x",
		},
	}
	fieldIDToName := map[int64]string{
		200: "brand",
		100: "category",
	}

	serialized := serializeAggBucket(bucket, fieldIDToName, []agg.LevelContext{{OwnFieldIDs: []int64{200, 100}}}, 0)

	s.Require().Len(serialized.GetKey(), 2)
	s.Equal(int64(200), serialized.GetKey()[0].GetFieldId())
	s.Equal("brand", serialized.GetKey()[0].GetFieldName())
	s.Equal("brand-a", serialized.GetKey()[0].GetStringVal())
	s.Equal(int64(100), serialized.GetKey()[1].GetFieldId())
	s.Equal("category", serialized.GetKey()[1].GetFieldName())
	s.Equal("category-x", serialized.GetKey()[1].GetStringVal())
}

func (s *SearchNodeSuite) TestSerializeBucketKeyLeavesNullValueUnset() {
	bucket := &agg.AggBucketResult{
		Key: map[int64]interface{}{
			100: nil,
		},
	}
	fieldIDToName := map[int64]string{100: "category"}

	serialized := serializeAggBucket(bucket, fieldIDToName, []agg.LevelContext{{OwnFieldIDs: []int64{100}}}, 0)

	s.Require().Len(serialized.GetKey(), 1)
	s.Equal(int64(100), serialized.GetKey()[0].GetFieldId())
	s.Equal("category", serialized.GetKey()[0].GetFieldName())
	s.Nil(serialized.GetKey()[0].GetValue())
}

func (s *SearchNodeSuite) TestSerializeAggHitFieldsLeavesNullValueUnset() {
	fields := serializeAggHitFields(map[int64]interface{}{100: nil}, map[int64]string{100: "nullable_field"})

	s.Require().Len(fields, 1)
	s.Equal(int64(100), fields[0].GetFieldId())
	s.Equal("nullable_field", fields[0].GetFieldName())
	s.Nil(fields[0].GetValue())
}

func (s *SearchNodeSuite) TestRoundAggHitScores() {
	// Aggregation searches bypass endOperator, so hit scores are rounded at the
	// aggregate operator's terminal step. Covers nested sub-aggregation buckets.
	buckets := []*agg.AggBucketResult{
		{
			Hits: []*agg.HitResult{{Score: 0.49}, {Score: 0.36}},
			SubAggBuckets: []*agg.AggBucketResult{
				{Hits: []*agg.HitResult{{Score: 0.51}, nil}},
			},
		},
		nil,
	}

	roundAggHitScores(buckets, 0)

	s.Equal(float32(0), buckets[0].Hits[0].Score)
	s.Equal(float32(0), buckets[0].Hits[1].Score)
	s.Equal(float32(1), buckets[0].SubAggBuckets[0].Hits[0].Score)
}

func (s *SearchNodeSuite) TestRoundAggHitScoresDisabled() {
	buckets := []*agg.AggBucketResult{
		{Hits: []*agg.HitResult{{Score: 0.49}, {Score: 0.36}}},
	}

	roundAggHitScores(buckets, -1)

	s.Equal(float32(0.49), buckets[0].Hits[0].Score)
	s.Equal(float32(0.36), buckets[0].Hits[1].Score)
}

func (s *SearchNodeSuite) TestAggregateOperatorRun() {
	aggCtx, err := agg.NewContext(1,
		[]agg.LevelContext{{
			OwnFieldIDs: []int64{101},
			Size:        100,
			Metrics: map[string]agg.MetricSpec{
				"sum_value": {Op: "sum", FieldID: 102, FieldType: schemapb.DataType_Int64},
			},
			TopHits: &agg.TopHitsConfig{Size: 100},
			Order:   []agg.OrderCriterion{{Key: "_key", Dir: "asc"}},
		}},
		nil,
		[]int64{102},
	)
	s.Require().NoError(err)

	data := &schemapb.SearchResultData{
		NumQueries: 1,
		Topks:      []int64{3},
		Ids: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{
			Data: []int64{1, 2, 3},
		}}},
		Scores: []float32{0.9, 0.8, 0.7},
		FieldsData: []*schemapb.FieldData{
			testutils.GenerateScalarFieldDataWithValue(schemapb.DataType_Int64, "value", 102, []int64{10, 20, 30}),
		},
		GroupByFieldValues: []*schemapb.FieldData{
			testutils.GenerateScalarFieldDataWithValue(schemapb.DataType_VarChar, "brand", 101, []string{"A", "A", "B"}),
		},
	}

	var b dag.Builder
	input := dag.AddInput[*frame.SearchFrame](&b, "reduced")
	output := dag.Add(&b, SearchAggNode("aggregate", input, aggCtx, nil, -1))
	f, err := run(s.T(), &b, input.Bind(&frame.SearchFrame{Results: []*schemapb.SearchResultData{data}, SearchLayout: frame.SearchLayout{Scores: []frame.ScoreInfo{{MetricType: "IP"}}}}), output)
	s.Require().NoError(err)
	s.Len(f.Results, 1)
	s.Equal(frame.SearchAgg, f.Mode)
	result := &milvuspb.SearchResults{Results: f.Results[0]}
	s.NotNil(result)
	s.NotNil(result.GetResults())
	s.Equal(int64(1), result.GetResults().GetNumQueries())
	s.Equal([]int64{2}, result.GetResults().GetAggTopks())
	s.Len(result.GetResults().GetAggBuckets(), 2)
}

func (s *SearchNodeSuite) TestNestedAggregateFrame() {
	spec, err := agg.NewContext(2, []agg.LevelContext{
		{OwnFieldIDs: []int64{101}, Size: 2},
		{OwnFieldIDs: []int64{102}, Size: 2, TopHits: &agg.TopHitsConfig{Size: 1}},
	}, nil, nil)
	s.Require().NoError(err)
	d := searchData([]int64{1, 2}, []float32{.123, .978})
	d.NumQueries = 2
	d.Topks = []int64{2, 0}
	d.GroupByFieldValues = []*schemapb.FieldData{longs(101, 9, 9), longs(102, 42, 42)}
	d.AllSearchCount = 137
	var b dag.Builder
	in := dag.AddInput[*frame.SearchFrame](&b, "reduced")
	out := dag.Add(&b, SearchAggNode("agg", in, spec, schema(), 2))
	g := graph(s.T(), &b, out.NodeID())
	exec := dag.NewExecutor(dag.ExecConfig{})
	for _, rewritten := range []bool{false, true} {
		f := searchFrame(d)
		f.NQ = 2
		f.ResultSizeInsufficient = true
		f.Scores = []frame.ScoreInfo{{MetricType: "L2", ScoreRewritten: rewritten}}
		raw, err := exec.Run(s.T().Context(), g, in.Bind(f))
		s.Require().NoError(err)
		result, err := dag.MustRead(raw, out)
		s.Require().NoError(err)
		s.Equal(frame.SearchAgg, result.Mode)
		s.False(result.ResultSizeInsufficient)
		s.True(f.ResultSizeInsufficient)
		r := result.Results[0]
		s.Equal(d.AllSearchCount, r.AllSearchCount)
		s.Equal([]int64{0, 0}, r.Topks)
		s.Equal([]int64{1, 0}, r.AggTopks)
		s.Require().Len(r.AggBuckets, 1)
		parent := r.AggBuckets[0]
		s.Equal("val", parent.GetKey()[0].GetFieldName())
		s.Require().Len(parent.SubGroups, 1)
		hit := parent.SubGroups[0].Hits[0]
		if rewritten {
			s.EqualValues(2, hit.GetIntPk())
			s.Equal(float32(.98), hit.GetScore())
		} else {
			s.EqualValues(1, hit.GetIntPk())
			s.Equal(float32(.12), hit.GetScore())
		}
		s.Equal([]float32{.123, .978}, d.Scores)
	}
	for _, f := range []*frame.SearchFrame{searchFrame(), {Results: []*schemapb.SearchResultData{d}}, searchFrame(searchData(nil, nil))} {
		_, err := exec.Run(s.T().Context(), g, in.Bind(f))
		s.Error(err)
	}
}

func (s *SearchNodeSuite) TestAggregateScalarEncodings() {
	for _, value := range []any{int(7), int8(7), int16(7), int32(7), int64(7)} {
		s.EqualValues(7, serializeAggMetrics(map[string]any{"m": value})["m"].GetIntVal())
	}
	values := map[int64]any{1: int(7), 2: int8(7), 3: int16(7), 4: int32(7), 5: int64(7), 6: uint(7), 7: uint8(7), 8: uint16(7), 9: uint32(7), 10: uint64(7)}
	for _, entry := range serializeBucketKey(values, nil, nil) {
		s.EqualValues(7, entry.GetIntVal())
	}
	for _, field := range serializeAggHitFields(values, nil) {
		s.EqualValues(7, field.GetIntVal())
	}
	s.Nil(serializeBucketKey(nil, nil, nil))
	s.Nil(serializeAggBucket(nil, nil, nil, 0))
	s.Nil(serializeAggMetrics(map[string]any{"missing": nil}))
	buckets := serializeAggBuckets([]*agg.AggBucketResult{nil, {
		Key:     map[int64]any{1: true, 2: []int{3}},
		Metrics: map[string]any{"f": float32(.5), "d": .25, "s": "text", "b": true, "other": []int{3}},
		Hits:    []*agg.HitResult{nil, {PK: "doc", Fields: map[int64]any{1: true, 2: float32(.5), 3: .25, 4: "abc", 5: []byte{1, 2}, 6: []int{3}}}},
	}}, nil, []agg.LevelContext{{OwnFieldIDs: []int64{1, 2}}}, 0)
	s.Require().Len(buckets, 1)
	b := buckets[0]
	s.True(b.Key[0].GetBoolVal())
	s.Equal("[3]", b.Key[1].GetStringVal())
	s.Equal(.5, b.Metrics["f"].GetDoubleVal())
	s.Equal(.25, b.Metrics["d"].GetDoubleVal())
	s.Equal("text", b.Metrics["s"].GetStringVal())
	s.True(b.Metrics["b"].GetBoolVal())
	s.Equal("[3]", b.Metrics["other"].GetStringVal())
	s.Require().Len(b.Hits, 1)
	s.Equal("doc", b.Hits[0].GetStrPk())
	fields := b.Hits[0].Fields
	s.True(fields[0].GetBoolVal())
	s.Equal(float32(.5), fields[1].GetFloatVal())
	s.Equal(.25, fields[2].GetDoubleVal())
	s.Equal("abc", fields[3].GetStringVal())
	s.Equal([]byte{1, 2}, fields[4].GetBytesVal())
	s.Equal("[3]", fields[5].GetStringVal())
	s.Equal(float32(.512), RoundScore(.512, -1))
}

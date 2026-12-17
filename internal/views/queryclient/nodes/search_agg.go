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
	"context"
	"fmt"
	"math"
	"sort"

	"go.opentelemetry.io/otel"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/searchutil/agg"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// SearchAggNode is terminal. Ordinary Topks stay zero so bucket counts
// cannot be mistaken for a truncated list of hits.
func SearchAggNode(id dag.NodeID, input dag.Ref[*frame.SearchFrame], spec *agg.SearchAggregationContext, schema *schemapb.CollectionSchema, roundDecimal int64) dag.Node[*frame.SearchFrame] {
	return searchNode(id, frame.KindCompute, input, func(ctx context.Context, f *frame.SearchFrame) (*frame.SearchFrame, error) {
		ctx, sp := otel.Tracer(typeutil.ProxyRole).Start(ctx, "aggregateOperator")
		defer sp.End()
		if len(f.Results) != 1 || f.Results[0] == nil {
			return nil, merr.WrapErrServiceInternal("aggregateOperator received empty reduced results")
		}
		if len(f.Scores) != 1 {
			return nil, merr.WrapErrServiceInternal("aggregateOperator: expected one search score info")
		}
		computer := agg.NewSearchAggregationComputer(f.Results[0], spec, f.Scores[0].LargerIsBetter())
		nqAggResults, err := computer.Compute(ctx)
		if err != nil {
			return nil, err
		}

		fieldIDToName := make(map[int64]string, len(schema.GetFields()))
		for _, f := range schema.GetFields() {
			fieldIDToName[f.GetFieldID()] = f.GetName()
		}

		aggBuckets := make([]*schemapb.AggBucket, 0)
		aggTopks := make([]int64, 0, len(nqAggResults))
		for _, buckets := range nqAggResults {
			roundAggHitScores(buckets, roundDecimal)
			aggTopks = append(aggTopks, int64(len(buckets)))
			aggBuckets = append(aggBuckets, serializeAggBuckets(buckets, fieldIDToName, spec.Levels, 0)...)
		}

		out := withResults(f, &schemapb.SearchResultData{
			NumQueries: spec.NQ, Topks: make([]int64, spec.NQ), AggBuckets: aggBuckets, AggTopks: aggTopks, AllSearchCount: f.AllSearchCount,
		})
		out.Mode = frame.SearchAgg
		out.ResultSizeInsufficient = false
		return out, nil
	})
}

func serializeAggBuckets(buckets []*agg.AggBucketResult, fieldIDToName map[int64]string, levels []agg.LevelContext, levelIdx int) []*schemapb.AggBucket {
	if len(buckets) == 0 {
		return nil
	}
	serialized := make([]*schemapb.AggBucket, 0, len(buckets))
	for _, bucket := range buckets {
		if bucket == nil {
			continue
		}
		serialized = append(serialized, serializeAggBucket(bucket, fieldIDToName, levels, levelIdx))
	}
	return serialized
}

func serializeAggBucket(bucket *agg.AggBucketResult, fieldIDToName map[int64]string, levels []agg.LevelContext, levelIdx int) *schemapb.AggBucket {
	if bucket == nil {
		return nil
	}

	var fieldOrder []int64
	if levelIdx < len(levels) {
		fieldOrder = levels[levelIdx].OwnFieldIDs
	}
	result := &schemapb.AggBucket{
		Key:       serializeBucketKey(bucket.Key, fieldIDToName, fieldOrder),
		Count:     bucket.Count,
		Metrics:   serializeAggMetrics(bucket.Metrics),
		Hits:      serializeAggHits(bucket.Hits, fieldIDToName),
		SubGroups: serializeAggBuckets(bucket.SubAggBuckets, fieldIDToName, levels, levelIdx+1),
	}
	return result
}

// serializeAggMetrics maps each metric alias value into the proto MetricValue
// oneof. Numeric widths collapse: all signed ints → int_val, all floats →
// double_val. nil (accumulator never received a non-null row) is dropped.
func serializeAggMetrics(metrics map[string]any) map[string]*schemapb.MetricValue {
	if len(metrics) == 0 {
		return nil
	}
	out := make(map[string]*schemapb.MetricValue, len(metrics))
	for alias, v := range metrics {
		if v == nil {
			continue
		}
		mv := &schemapb.MetricValue{}
		switch val := v.(type) {
		case int:
			mv.Value = &schemapb.MetricValue_IntVal{IntVal: int64(val)}
		case int8:
			mv.Value = &schemapb.MetricValue_IntVal{IntVal: int64(val)}
		case int16:
			mv.Value = &schemapb.MetricValue_IntVal{IntVal: int64(val)}
		case int32:
			mv.Value = &schemapb.MetricValue_IntVal{IntVal: int64(val)}
		case int64:
			mv.Value = &schemapb.MetricValue_IntVal{IntVal: val}
		case float32:
			mv.Value = &schemapb.MetricValue_DoubleVal{DoubleVal: float64(val)}
		case float64:
			mv.Value = &schemapb.MetricValue_DoubleVal{DoubleVal: val}
		case string:
			mv.Value = &schemapb.MetricValue_StringVal{StringVal: val}
		case bool:
			mv.Value = &schemapb.MetricValue_BoolVal{BoolVal: val}
		default:
			// Unknown scalar: fall back to string representation so the SDK
			// still sees some result rather than a dropped alias.
			mv.Value = &schemapb.MetricValue_StringVal{StringVal: fmt.Sprintf("%v", val)}
		}
		out[alias] = mv
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// Bucket keys and hit fields share the same integer representation on the wire.
func aggFieldValue(value any) any {
	switch v := value.(type) {
	case int:
		return int64(v)
	case int8:
		return int64(v)
	case int16:
		return int64(v)
	case int32:
		return int64(v)
	case uint:
		return int64(v)
	case uint8:
		return int64(v)
	case uint16:
		return int64(v)
	case uint32:
		return int64(v)
	case uint64:
		return int64(v)
	default:
		return value
	}
}

func serializeBucketKey(key map[int64]interface{}, fieldIDToName map[int64]string, fieldOrder []int64) []*schemapb.BucketKeyEntry {
	if len(key) == 0 {
		return nil
	}
	fieldIDs := make([]int64, 0, len(key))
	seen := make(map[int64]struct{}, len(key))
	for _, fieldID := range fieldOrder {
		if _, ok := key[fieldID]; ok {
			fieldIDs = append(fieldIDs, fieldID)
			seen[fieldID] = struct{}{}
		}
	}
	for fieldID := range key {
		if _, ok := seen[fieldID]; ok {
			continue
		}
		fieldIDs = append(fieldIDs, fieldID)
	}

	entries := make([]*schemapb.BucketKeyEntry, 0, len(fieldIDs))
	for _, fieldID := range fieldIDs {
		entry := &schemapb.BucketKeyEntry{FieldId: fieldID, FieldName: fieldIDToName[fieldID]}
		value := key[fieldID]
		if value == nil {
			entries = append(entries, entry)
			continue
		}
		switch value := aggFieldValue(value).(type) {
		case int64:
			entry.Value = &schemapb.BucketKeyEntry_IntVal{IntVal: value}
		case string:
			entry.Value = &schemapb.BucketKeyEntry_StringVal{StringVal: value}
		case bool:
			entry.Value = &schemapb.BucketKeyEntry_BoolVal{BoolVal: value}
		default:
			entry.Value = &schemapb.BucketKeyEntry_StringVal{StringVal: fmt.Sprintf("%v", value)}
		}
		entries = append(entries, entry)
	}
	return entries
}

func serializeAggHits(hits []*agg.HitResult, fieldIDToName map[int64]string) []*schemapb.AggHit {
	if len(hits) == 0 {
		return nil
	}
	serialized := make([]*schemapb.AggHit, 0, len(hits))
	for _, hit := range hits {
		if hit == nil {
			continue
		}
		aggHit := &schemapb.AggHit{Score: hit.Score}
		switch pk := hit.PK.(type) {
		case int64:
			aggHit.Pk = &schemapb.AggHit_IntPk{IntPk: pk}
		case string:
			aggHit.Pk = &schemapb.AggHit_StrPk{StrPk: pk}
		}
		aggHit.Fields = serializeAggHitFields(hit.Fields, fieldIDToName)
		serialized = append(serialized, aggHit)
	}
	return serialized
}

func serializeAggHitFields(fields map[int64]interface{}, fieldIDToName map[int64]string) []*schemapb.AggHitField {
	if len(fields) == 0 {
		return nil
	}
	fieldIDs := make([]int64, 0, len(fields))
	for fieldID := range fields {
		fieldIDs = append(fieldIDs, fieldID)
	}
	sort.Slice(fieldIDs, func(i, j int) bool { return fieldIDs[i] < fieldIDs[j] })

	serialized := make([]*schemapb.AggHitField, 0, len(fieldIDs))
	for _, fieldID := range fieldIDs {
		field := &schemapb.AggHitField{FieldId: fieldID, FieldName: fieldIDToName[fieldID]}
		value := fields[fieldID]
		if value == nil {
			serialized = append(serialized, field)
			continue
		}
		switch value := aggFieldValue(value).(type) {
		case int64:
			field.Value = &schemapb.AggHitField_IntVal{IntVal: value}
		case bool:
			field.Value = &schemapb.AggHitField_BoolVal{BoolVal: value}
		case float32:
			field.Value = &schemapb.AggHitField_FloatVal{FloatVal: value}
		case float64:
			field.Value = &schemapb.AggHitField_DoubleVal{DoubleVal: value}
		case string:
			field.Value = &schemapb.AggHitField_StringVal{StringVal: value}
		case []byte:
			field.Value = &schemapb.AggHitField_BytesVal{BytesVal: value}
		default:
			field.Value = &schemapb.AggHitField_StringVal{StringVal: fmt.Sprintf("%v", value)}
		}
		serialized = append(serialized, field)
	}
	return serialized
}

func RoundScore(score float32, roundDecimal int64) float32 {
	if roundDecimal < 0 {
		return score
	}
	multiplier := math.Pow(10.0, float64(roundDecimal))
	return float32(math.Floor(float64(score)*multiplier+0.5) / multiplier)
}

func roundAggHitScores(buckets []*agg.AggBucketResult, roundDecimal int64) {
	if roundDecimal < 0 {
		return
	}
	for _, b := range buckets {
		if b == nil {
			continue
		}
		for _, h := range b.Hits {
			if h != nil {
				h.Score = RoundScore(h.Score, roundDecimal)
			}
		}
		roundAggHitScores(b.SubAggBuckets, roundDecimal)
	}
}

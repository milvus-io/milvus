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

package milvusclient

import (
	"reflect"
	"runtime/debug"

	"github.com/cockroachdb/errors"
	"github.com/samber/lo"

	"github.com/milvus-io/milvus/client/v3/column"
	"github.com/milvus-io/milvus/client/v3/entity"
	"github.com/milvus-io/milvus/client/v3/row"
)

// ResultSet is struct for search result set.
type ResultSet struct {
	// internal schema for unmarshaling
	sch *entity.Schema

	ResultCount  int // the returning entry count
	GroupByValue column.Column
	IDs          column.Column // auto generated id, can be mapped to the columns from `Insert` API
	Fields       DataSet       // output field data
	// AggregationBuckets contains search aggregation results for this query.
	AggregationBuckets []AggregationBucket
	Scores             []float32 // distance to the target vector
	// ElementOffsets holds, for an element-level search, the offset of the matched struct element
	// within its row, one per hit. It is nil for other searches.
	ElementOffsets []int64
	// QueryElementOffsets holds, for an element-level query (element_filter), the offsets of the
	// matched struct elements of each returned row. It is nil for other queries.
	QueryElementOffsets [][]int64
	Recall              float32 // recall of the query vector's search result (estimated by zilliz cloud)
	Err                 error   // search error if any
	// SessionTs is the server-assigned session timestamp of the enclosing
	// response, used by session-like operations (e.g. iterators).
	SessionTs uint64
	// HighlightResults holds the highlighter output of the hits of this result
	// set, one entry per field. It is nil when no highlighter was requested or
	// returned. Each entry's Datas has one element per hit (row).
	HighlightResults []*entity.HighlightResult
}

// ExplainLevel controls the verbosity of execution explain output.
type ExplainLevel string

const (
	// ExplainLevelSummary requests the aggregated query-level execution summary.
	ExplainLevelSummary ExplainLevel = "summary"
	// ExplainLevelDetail requests per-segment execution breakdowns alongside the summary.
	// Requires server support for detailed execution explain.
	ExplainLevelDetail ExplainLevel = "detail"
)

// ExplainFormat controls the encoding of ExplainResult.Text.
type ExplainFormat string

const (
	// ExplainFormatText renders human-readable tree text (server default).
	ExplainFormatText ExplainFormat = "text"
	// ExplainFormatJSON renders a structured JSON document in ExplainResult.Text.
	ExplainFormatJSON ExplainFormat = "json"
)

// ExplainOption configures execution explain for SearchWithExplain,
// HybridSearchWithExplain, QueryWithExplain, and GetWithExplain.
// When Level is empty, it defaults to ExplainLevelSummary. Non-empty Level
// values other than ExplainLevelSummary or ExplainLevelDetail are rejected
// before sending the RPC.
// When Format is empty, the server default (ExplainFormatText) is used.
type ExplainOption struct {
	Level  ExplainLevel
	Format ExplainFormat
}

// ExplainResult holds the execution explain payload returned by
// SearchWithExplain, HybridSearchWithExplain, QueryWithExplain, or
// GetWithExplain.
type ExplainResult struct {
	Format ExplainFormat
	Text   string
}

// GetColumn returns column with provided field name.
func (rs *ResultSet) GetColumn(fieldName string) column.Column {
	for _, column := range rs.Fields {
		if column.Name() == fieldName {
			return column
		}
	}
	return nil
}

func (rs ResultSet) Len() int {
	return rs.ResultCount
}

func (rs ResultSet) Slice(start, end int) ResultSet {
	start, end = normalizeResultSliceRange(start, end, rs.rowCount())
	result := ResultSet{
		sch: rs.sch,
		Fields: lo.Map(rs.Fields, func(column column.Column, _ int) column.Column {
			return column.Slice(start, end)
		}),
		AggregationBuckets: rs.AggregationBuckets,
		ResultCount:        end - start,
		// Recall will not be sliced
		Err:       rs.Err,
		SessionTs: rs.SessionTs,
	}

	// Handle IDs - may be nil for Query results
	if rs.IDs != nil {
		result.IDs = rs.IDs.Slice(start, end)
	}

	if rs.GroupByValue != nil {
		result.GroupByValue = rs.GroupByValue.Slice(start, end)
	}

	if len(rs.HighlightResults) > 0 {
		result.HighlightResults = lo.Map(rs.HighlightResults, func(hl *entity.HighlightResult, _ int) *entity.HighlightResult {
			var datas []*entity.HighlightData
			if start < len(hl.Datas) {
				datas = hl.Datas[start:min(end, len(hl.Datas))]
			}
			return &entity.HighlightResult{
				FieldName: hl.FieldName,
				Datas:     datas,
			}
		})
	}

	// Scores and offsets may be nil or empty for Query results
	result.Scores = sliceResultRows(rs.Scores, start, end)
	result.ElementOffsets = sliceResultRows(rs.ElementOffsets, start, end)
	result.QueryElementOffsets = sliceResultRows(rs.QueryElementOffsets, start, end)

	return result
}

// rowCount returns the number of rows held by the result set's row-aligned data.
func (rs ResultSet) rowCount() int {
	if rs.IDs != nil {
		return rs.IDs.Len()
	}
	if len(rs.Fields) > 0 {
		return rs.Fields[0].Len()
	}
	return rs.ResultCount
}

// normalizeResultSliceRange clamps [start, end) into [0, l]; end == -1 means l.
func normalizeResultSliceRange(start, end, l int) (int, int) {
	if end < 0 || end > l {
		end = l
	}
	start = max(start, 0)
	start = min(start, end)
	return start, end
}

func sliceResultRows[T any](rows []T, start, end int) []T {
	if len(rows) == 0 || start == end {
		return nil
	}
	return rows[min(start, len(rows)):min(end, len(rows))]
}

// Unmarshal puts dataset into receiver in row based way.
// `receiver` shall be a slice of pointer of model struct
// eg, []*Records, in which type `Record` defines the row data.
// note that distance/score is not unmarshaled here.
func (sr *ResultSet) Unmarshal(receiver any) (err error) {
	err = sr.Fields.Unmarshal(receiver)
	if err != nil {
		return err
	}
	if sr.IDs == nil {
		return nil
	}
	return sr.fillPKEntry(receiver)
}

func (sr *ResultSet) fillPKEntry(receiver any) (err error) {
	defer func() {
		if x := recover(); x != nil {
			err = errors.Newf("failed to unmarshal result set: %v, stack: %v", x, string(debug.Stack()))
		}
	}()
	rr := reflect.ValueOf(receiver)

	if rr.Kind() == reflect.Ptr {
		if rr.IsNil() && rr.CanAddr() {
			rr.Set(reflect.New(rr.Type().Elem()))
		}
		rr = rr.Elem()
	}

	rt := rr.Type()
	rv := rr

	switch rt.Kind() {
	case reflect.Slice:
		pkField := sr.sch.PKField()

		et := rt.Elem()
		for et.Kind() == reflect.Ptr {
			et = et.Elem()
		}

		rc := row.GetReceiverCandidate(et)
		candi, ok := rc.Name2FieldIndex(pkField.Name)
		if !ok {
			// pk field not found in struct, skip
			return nil
		}
		for i := 0; i < sr.IDs.Len(); i++ {
			row := rv.Index(i)
			for row.Kind() == reflect.Ptr {
				row = row.Elem()
			}

			val, err := sr.IDs.Get(i)
			if err != nil {
				return err
			}
			field := row.Field(candi)
			if field.Kind() == reflect.Ptr {
				ptr := reflect.New(field.Type().Elem())
				ptr.Elem().Set(reflect.ValueOf(val))
				field.Set(ptr)
			} else {
				field.Set(reflect.ValueOf(val))
			}
		}
		rr.Set(rv)
	default:
		return errors.Newf("receiver need to be slice or array but get %v", rt.Kind())
	}
	return nil
}

// DataSet is an alias type for column slice.
// Returned by query API.
type DataSet []column.Column

// Len returns the row count of dataset.
// if there is no column, it shall return 0.
func (ds DataSet) Len() int {
	if len(ds) == 0 {
		return 0
	}
	return ds[0].Len()
}

// Unmarshal puts dataset into receiver in row based way.
// `receiver` shall be a slice of pointer of model struct
// eg, []*Records, in which type `Record` defines the row data.
func (ds DataSet) Unmarshal(receiver any) (err error) {
	defer func() {
		if x := recover(); x != nil {
			err = errors.Newf("failed to unmarshal result set: %v, stack: %v", x, string(debug.Stack()))
		}
	}()
	rr := reflect.ValueOf(receiver)

	if rr.Kind() == reflect.Ptr {
		if rr.IsNil() && rr.CanAddr() {
			rr.Set(reflect.New(rr.Type().Elem()))
		}
		rr = rr.Elem()
	}

	rt := rr.Type()
	rv := rr

	switch rt.Kind() {
	// TODO maybe support Array and just fill data
	// case reflect.Array:
	case reflect.Slice:
		et := rt.Elem()
		if et.Kind() != reflect.Ptr {
			return errors.Newf("receiver must be slice of pointers but get: %v", et.Kind())
		}
		for et.Kind() == reflect.Ptr {
			et = et.Elem()
		}
		for i := 0; i < ds.Len(); i++ {
			data := reflect.New(et)
			err := ds.fillData(data.Elem(), et, i)
			if err != nil {
				return err
			}
			rv = reflect.Append(rv, data)
		}
		rr.Set(rv)
	default:
		return errors.Newf("receiver need to be slice or array but get %v", rt.Kind())
	}
	return nil
}

func (ds DataSet) fillData(data reflect.Value, dataType reflect.Type, idx int) error {
	rc := row.GetReceiverCandidate(dataType)
	for i := 0; i < len(ds); i++ {
		name := ds[i].Name()
		fidx, ok := rc.Name2FieldIndex(name)
		if !ok {
			// if target is not found, the behavior here is to ignore the column
			// `strict` mode could be added in the future to return error if any column missing
			continue
		}

		field := data.Field(fidx)
		fieldType := dataType.Field(fidx).Type

		if fieldType.Kind() == reflect.Ptr {
			isNull, err := ds[i].IsNull(idx)
			if err != nil {
				return err
			}
			if isNull {
				field.Set(reflect.Zero(fieldType))
				continue
			}
			val, err := ds[i].Get(idx)
			if err != nil {
				return err
			}
			converted, err := row.CoerceValue(fieldType.Elem(), val)
			if err != nil {
				return err
			}
			ptr := reflect.New(fieldType.Elem())
			ptr.Elem().Set(reflect.ValueOf(converted))
			field.Set(ptr)
		} else {
			val, err := ds[i].Get(idx)
			if err != nil {
				return err
			}
			converted, err := row.CoerceValue(fieldType, val)
			if err != nil {
				return err
			}
			field.Set(reflect.ValueOf(converted))
		}
	}
	return nil
}

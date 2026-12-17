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

package dql

import (
	"context"
	"fmt"
	"strings"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const (
	searchReduceOp       = "search_reduce"
	hybridSearchReduceOp = "hybrid_search_reduce"
	rerankOp             = "rerank"
	requeryOp            = "requery"
	organizeOp           = "organize"
	endOp                = "end"
)

// PipelineTrace collects diagnostic key-value entries during pipeline
// execution. All methods are nil-safe so callers never need nil checks.
// Only the host records results in graph order after all workers finish.
type PipelineTrace struct {
	entries []traceEntry
}

type traceEntry struct {
	key string
	val any
}

// newPipelineTrace returns a new trace when enabled, nil otherwise.
func newPipelineTrace(enabled bool) *PipelineTrace {
	if !enabled {
		return nil
	}
	return &PipelineTrace{}
}

// Set appends a key-value pair. No-op on nil receiver.
func (t *PipelineTrace) Set(key string, val any) {
	if t == nil {
		return
	}
	t.entries = append(t.entries, traceEntry{key, val})
}

// traceOutput reads only diagnostic outputs requested when tracing is on.
func (t *PipelineTrace) traceOutput(id dag.NodeID, value any) {
	if t == nil {
		return
	}
	if id == requeryOp {
		if batch, ok := value.(*frame.FieldBatch); ok {
			t.Set(requeryOp+".fields", len(batch.Fields))
			if len(batch.Fields) > 0 {
				t.Set(requeryOp+".rows", fieldDataLen(batch.Fields[0]))
			}
		}
		return
	}
	f, ok := value.(*frame.SearchFrame)
	if !ok {
		return
	}
	for i, d := range f.Results {
		var prefix string
		switch id {
		case searchReduceOp, hybridSearchReduceOp:
			prefix = fmt.Sprintf("%s[%d]", id, i)
		case rerankOp, endOp:
			prefix = string(id)
		case organizeOp, "organize_rank_data", "organize_result":
			fields := d.GetFieldsData()
			rows := 0
			if len(fields) > 0 {
				rows = fieldDataLen(fields[0])
			}
			t.Set(fmt.Sprintf(organizeOp+"[%d]", i), fmt.Sprintf("fields=%d rows=%d", len(fields), rows))
			continue
		default:
			return
		}
		topks := d.GetTopks()
		t.Set(prefix+".topks", topks)
		t.Set(prefix+".totalIDs", typeutil.GetSizeOfIDs(d.GetIds()))
		if id == rerankOp || id == endOp {
			t.Set(prefix+".fields", len(d.GetFieldsData()))
		}
		if groups := d.GetGroupByFieldValues(); len(groups) > 0 {
			gbv := groups[0]
			t.Set(prefix+".groupByRows", fieldDataLen(gbv))
			t.Set(prefix+".groupByCards", scalarGroupByCards(gbv.GetScalars(), topks, typeutil.GetFieldDataValidData(gbv)))
		}
	}
}

// LogIfEnabled outputs the collected trace as a single DEBUG log line.
func (t *PipelineTrace) LogIfEnabled(ctx context.Context, pipelineName string) {
	if t == nil {
		return
	}
	mlog.Debug(ctx, "PipelineTrace", mlog.String("pipeline", pipelineName), mlog.String("trace", t.String()))
}

// String formats all entries as a single log line.
func (t *PipelineTrace) String() string {
	if t == nil {
		return ""
	}
	var sb strings.Builder
	for i, e := range t.entries {
		if i > 0 {
			sb.WriteString(", ")
		}
		fmt.Fprintf(&sb, "%s=%v", e.key, e.val)
	}
	return sb.String()
}

// fieldDataLen returns the logical number of rows in a FieldData.
// For string-type nullable fields the data array may be compact (non-null values only),
// so we use len(ValidData) which always equals the logical row count.
func fieldDataLen(fd *schemapb.FieldData) int {
	if fd == nil {
		return 0
	}
	if vd := typeutil.GetFieldDataValidData(fd); len(vd) > 0 {
		return len(vd)
	}
	switch fd.GetField().(type) {
	case *schemapb.FieldData_Scalars:
		return scalarLen(fd.GetScalars())
	case *schemapb.FieldData_Vectors:
		return vectorLen(fd.GetVectors())
	}
	return 0
}

// scalarGroupByCards computes per-nq group cardinality (distinct count).
// validData is the nullable bitmap from FieldData; for compact-encoded types
// (StringData) it is used to correctly split compact data by NQ boundaries.
func scalarGroupByCards(s *schemapb.ScalarField, topks []int64, validData []bool) []int {
	if s == nil {
		return nil
	}
	switch d := s.GetData().(type) {
	case *schemapb.ScalarField_LongData:
		return perNqCardinality(d.LongData.GetData(), topks)
	case *schemapb.ScalarField_StringData:
		// StringData uses compact encoding: only non-null values are stored.
		// Use validData to correctly determine NQ boundaries.
		return perNqCardinalityCompact(d.StringData.GetData(), topks, validData)
	case *schemapb.ScalarField_IntData:
		return perNqCardinality(d.IntData.GetData(), topks)
	case *schemapb.ScalarField_BoolData:
		return perNqCardinality(d.BoolData.GetData(), topks)
	case *schemapb.ScalarField_FloatData:
		return perNqCardinality(d.FloatData.GetData(), topks)
	case *schemapb.ScalarField_DoubleData:
		return perNqCardinality(d.DoubleData.GetData(), topks)
	case *schemapb.ScalarField_TimestamptzData:
		return perNqCardinality(d.TimestamptzData.GetData(), topks)
	}
	return nil
}

// perNqCardinality splits vals by topks and returns per-nq distinct counts.
func perNqCardinality[T comparable](vals []T, topks []int64) []int {
	cards := make([]int, len(topks))
	offset := 0
	for i, k := range topks {
		end := offset + int(k)
		if end > len(vals) {
			end = len(vals)
		}
		cards[i] = countDistinct(vals[offset:end])
		offset = end
	}
	return cards
}

// perNqCardinalityCompact handles compact-encoded data (e.g. StringData where
// only non-null values are stored). It uses validData to map logical NQ
// boundaries (from topks) to the correct positions in the compact data array.
func perNqCardinalityCompact[T comparable](compact []T, topks []int64, validData []bool) []int {
	if len(validData) == 0 {
		return perNqCardinality(compact, topks)
	}
	cards := make([]int, len(topks))
	logicalOffset := 0
	compactIdx := 0
	for i, k := range topks {
		end := logicalOffset + int(k)
		if end > len(validData) {
			end = len(validData)
		}
		var nqVals []T
		hasNull := false
		for j := logicalOffset; j < end; j++ {
			if validData[j] && compactIdx < len(compact) {
				nqVals = append(nqVals, compact[compactIdx])
				compactIdx++
			} else {
				hasNull = true
			}
		}
		cards[i] = countDistinct(nqVals)
		if hasNull {
			cards[i]++
		}
		logicalOffset = end
	}
	return cards
}

// countDistinct returns the number of distinct values in a slice.
func countDistinct[T comparable](vals []T) int {
	if len(vals) == 0 {
		return 0
	}
	seen := make(map[T]struct{}, len(vals))
	for _, v := range vals {
		seen[v] = struct{}{}
	}
	return len(seen)
}

func scalarLen(s *schemapb.ScalarField) int {
	if s == nil {
		return 0
	}
	switch s.GetData().(type) {
	case *schemapb.ScalarField_LongData:
		return len(s.GetLongData().GetData())
	case *schemapb.ScalarField_StringData:
		return len(s.GetStringData().GetData())
	case *schemapb.ScalarField_IntData:
		return len(s.GetIntData().GetData())
	case *schemapb.ScalarField_BoolData:
		return len(s.GetBoolData().GetData())
	case *schemapb.ScalarField_FloatData:
		return len(s.GetFloatData().GetData())
	case *schemapb.ScalarField_DoubleData:
		return len(s.GetDoubleData().GetData())
	case *schemapb.ScalarField_TimestamptzData:
		return len(s.GetTimestamptzData().GetData())
	}
	return 0
}

func vectorLen(v *schemapb.VectorField) int {
	if v == nil || v.GetDim() == 0 {
		return 0
	}
	dim := int(v.GetDim())
	switch v.GetData().(type) {
	case *schemapb.VectorField_FloatVector:
		return len(v.GetFloatVector().GetData()) / dim
	case *schemapb.VectorField_BinaryVector:
		bytesPerVec := dim / 8
		if bytesPerVec == 0 {
			return 0
		}
		return len(v.GetBinaryVector()) / bytesPerVec
	case *schemapb.VectorField_Float16Vector:
		return len(v.GetFloat16Vector()) / (dim * 2)
	case *schemapb.VectorField_Bfloat16Vector:
		return len(v.GetBfloat16Vector()) / (dim * 2)
	case *schemapb.VectorField_Int8Vector:
		return len(v.GetInt8Vector()) / dim
	}
	return 0
}

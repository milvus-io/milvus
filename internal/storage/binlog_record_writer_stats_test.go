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

package storage

import (
	"strings"
	"testing"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storagecommon"
)

func TestPackedBinlogRecordWriterColumnStatsSlicedVarChar(t *testing.T) {
	const (
		intFieldID     = int64(100)
		varCharFieldID = int64(101)
		threshold      = 1024
	)
	fields := []*schemapb.FieldSchema{
		{FieldID: intFieldID, Name: "id", DataType: schemapb.DataType_Int64},
		{FieldID: varCharFieldID, Name: "text", DataType: schemapb.DataType_VarChar},
	}
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64},
		{Name: "text", Type: arrow.BinaryTypes.String},
	}, nil)

	ints := array.NewInt64Builder(memory.DefaultAllocator)
	defer ints.Release()
	ints.AppendValues([]int64{1, 2}, nil)
	scalar := ints.NewArray()
	defer scalar.Release()

	stringsBuilder := array.NewStringBuilder(memory.DefaultAllocator)
	defer stringsBuilder.Release()
	large := strings.Repeat("x", 4096)
	stringsBuilder.AppendValues([]string{large, "a", "bc", large}, nil)
	backing := stringsBuilder.NewArray()
	defer backing.Release()
	sliced := array.NewSlice(backing, 1, 3)
	defer sliced.Release()
	require.Positive(t, sliced.Data().Offset())

	stringsBuilder.AppendValues([]string{"a", "bc"}, nil)
	compact := stringsBuilder.NewArray()
	defer compact.Release()

	stringsBuilder.AppendValues([]string{large, large}, nil)
	wide := stringsBuilder.NewArray()
	defer wide.Release()

	pw := &packedBinlogRecordWriterBase{}
	statsFor := func(column arrow.Array) map[int64]storagecommon.ColumnStats {
		rec := NewSimpleArrowRecord(array.NewRecord(schema, []arrow.Array{scalar, column}, int64(scalar.Len())),
			map[FieldID]int{intFieldID: 0, varCharFieldID: 1})
		defer rec.Release()
		return pw.getColumnStatsFromRecord(rec, fields)
	}
	split := func(stats map[int64]storagecommon.ColumnStats) []storagecommon.ColumnGroup {
		return storagecommon.SplitColumns(fields, stats, storagecommon.NewAvgSizePolicy(threshold), storagecommon.NewRemanentShortPolicy(-1))
	}

	inflatedAvg := sliced.Data().SizeInBytes() / uint64(sliced.Len())
	require.Greater(t, inflatedAvg, uint64(threshold))
	stats := statsFor(sliced)
	require.Contains(t, stats, varCharFieldID)
	require.Less(t, stats[varCharFieldID].AvgSize, int64(threshold))
	require.Equal(t, statsFor(compact), stats)
	groups := split(stats)
	require.Len(t, groups, 1)
	require.Equal(t, []int64{intFieldID, varCharFieldID}, groups[0].Fields)

	stats[varCharFieldID] = storagecommon.ColumnStats{AvgSize: int64(inflatedAvg)}
	groups = split(stats)
	require.Len(t, groups, 2)
	require.Equal(t, []int64{intFieldID}, groups[0].Fields)
	require.Equal(t, []int64{varCharFieldID}, groups[1].Fields)

	stats = statsFor(wide)
	require.GreaterOrEqual(t, stats[varCharFieldID].AvgSize, int64(threshold))
	groups = split(stats)
	require.Len(t, groups, 2)
	require.Equal(t, []int64{intFieldID}, groups[0].Fields)
	require.Equal(t, []int64{varCharFieldID}, groups[1].Fields)
}

func TestPackedBinlogRecordWriterColumnStatsEmptyAndMissing(t *testing.T) {
	const (
		emptyFieldID   = int64(100)
		missingFieldID = int64(101)
	)
	fields := []*schemapb.FieldSchema{
		{FieldID: emptyFieldID, DataType: schemapb.DataType_Int64},
		{FieldID: missingFieldID, DataType: schemapb.DataType_VarChar},
	}
	builder := array.NewInt64Builder(memory.DefaultAllocator)
	defer builder.Release()
	rec := &compositeRecord{
		index: map[FieldID]int16{emptyFieldID: 0},
		recs:  []arrow.Array{builder.NewArray()},
	}
	defer rec.Release()

	require.Zero(t, rec.Column(emptyFieldID).Len())
	require.Nil(t, rec.Column(missingFieldID))
	require.Empty(t, (&packedBinlogRecordWriterBase{}).getColumnStatsFromRecord(rec, fields))
}

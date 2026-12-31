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
	"testing"

	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage/deltacodec"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
)

func TestMutationDeltaCompactArrayBatchSize(t *testing.T) {
	const budget = deltaWriteBufferSize / 4
	layout := deltacodec.Layout{PKType: schemapb.DataType_Int64}
	row := deltacodec.Row{Operation: deltacodec.Update, PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{10}}}}}
	for id := int64(101); id < 109; id++ {
		layout.Fields = append(layout.Fields, deltacodec.Field{ID: id, Type: schemapb.DataType_Array, Element: schemapb.DataType_Int64, ElementNullable: proto.Bool(true)})
		v := &schemapb.ScalarField{ValidData: make([]bool, 4096), Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: nil}}}
		row.Assignments = append(row.Assignments, &messagespb.UpdateAssignment{FieldId: id, Literal: &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_ArrayValue{ArrayValue: v}}})
	}
	rows := make([]deltacodec.Row, 200)
	for i := range rows {
		rows[i] = row
		rows[i].TimeTick = uint64(i + 1)
	}
	encoder, err := deltacodec.NewEncoder(layout, nil)
	require.NoError(t, err)
	var batches, peak, total int
	stats := &datapb.Binlog{}
	for begin := 0; begin < len(rows); {
		end := deltaBatchEnd(rows, begin, len(layout.Fields), budget, stats)
		require.Greater(t, end, begin)
		rec, err := encoder.Encode(rows[begin:end])
		require.NoError(t, err)
		var bytes int
		for i := range layout.Fields {
			bytes += rec.Column(i + 2).(*array.Struct).Field(0).(*array.List).ListValues().Data().Buffers()[1].Len()
		}
		rec.Release()
		peak = max(peak, bytes)
		total += bytes
		batches++
		begin = end
	}
	t.Logf("first batch %d rows, %d batches, peak Arrow INT64 values %d bytes, total %d", deltaBatchEnd(rows, 0, 8, budget, new(datapb.Binlog)), batches, peak, total)
	require.Equal(t, 50<<20, total)
	require.Equal(t, int64(len(rows)), stats.UpdateKeys)
	require.Equal(t, int64(len(rows))*row.MemorySize(), stats.MemorySize)
	require.LessOrEqual(t, peak, budget)
	require.Equal(t, 1, deltaBatchEnd(rows, 0, 8, 1, new(datapb.Binlog)))
	small := make([]deltacodec.Row, 300)
	limit := int(small[0].MemorySize()+12) * 2
	require.Equal(t, 2, deltaBatchEnd(small, 0, 1, limit, new(datapb.Binlog)))
	require.Equal(t, 1, deltaBatchEnd(small, 0, 2, limit, new(datapb.Binlog)))
	require.Equal(t, len(small), deltaBatchEnd(small, 2, 1, budget, new(datapb.Binlog)))
}

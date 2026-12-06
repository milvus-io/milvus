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

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
)

func TestClusterRecordSortPreservesSelectedRows(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, DataType: schemapb.DataType_Int64}}}
	original := mergeSortTestRec(t, map[FieldID][]int64{100: {30, 10, 20, 40}}, nil)
	defer original.Release()
	source, err := WithRecordVectorClusterData(original, &VectorClusterRecordData{FieldID: 101, GroupID: 9, Stats: VectorClusterStats{ClusterIDs: []int64{300, 100, 200, 400}, Distances: []float32{3, 1, 2, 4}}})
	require.NoError(t, err)
	var pks, ids []int64
	var distances []float32
	writer := &MockRecordWriter{writefn: func(record Record) error {
		data := GetRecordVectorClusterData(record)
		require.NotNil(t, data)
		require.Equal(t, int64(9), data.GroupID)
		pks = append(pks, record.Column(100).(*array.Int64).Int64Values()...)
		ids = append(ids, data.Stats.ClusterIDs...)
		distances = append(distances, data.Stats.Distances...)
		return nil
	}}
	// Small batches exercise Build() resets; filtered row 20 consumes its input
	// metadata but does not enter any output batch.
	count, _, err := Sort(25, schema, []RecordReader{&oneShotRecordReader{rec: source}}, writer, func(r Record, _, row int) bool { return r.Column(100).(*array.Int64).Value(row) != 20 }, []int64{100})
	require.NoError(t, err)
	require.Equal(t, 3, count)
	require.Equal(t, []int64{10, 30, 40}, pks)
	require.Equal(t, []int64{100, 300, 400}, ids)
	require.Equal(t, []float32{1, 3, 4}, distances)
}

func TestClusterRecordMergeSortPreservesIdentity(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, DataType: schemapb.DataType_Int64}}}
	var readers []RecordReader
	for _, keys := range [][]int64{{1, 3, 5}, {2, 4, 6}} {
		original := mergeSortTestRec(t, map[FieldID][]int64{100: keys}, nil)
		defer original.Release()
		ids := make([]int64, len(keys))
		for i, key := range keys {
			ids[i] = key * 100
		}
		record, err := WithRecordVectorClusterData(original, &VectorClusterRecordData{FieldID: 101, GroupID: 9, Stats: VectorClusterStats{ClusterIDs: ids, Distances: []float32{1, 2, 3}}})
		require.NoError(t, err)
		readers = append(readers, &oneShotRecordReader{rec: record})
	}
	var keys, ids []int64
	writer := &MockRecordWriter{writefn: func(record Record) error {
		keys = append(keys, record.Column(100).(*array.Int64).Int64Values()...)
		ids = append(ids, GetRecordVectorClusterData(record).Stats.ClusterIDs...)
		return nil
	}}
	rows, err := MergeSort(21, schema, readers, writer, func(r Record, _, row int) bool { return r.Column(100).(*array.Int64).Value(row) != 3 }, []int64{100})
	require.NoError(t, err)
	require.Equal(t, 5, rows)
	require.Equal(t, []int64{1, 2, 4, 5, 6}, keys)
	require.Equal(t, []int64{100, 200, 400, 500, 600}, ids)
}

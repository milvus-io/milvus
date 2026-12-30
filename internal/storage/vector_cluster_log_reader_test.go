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
	"context"
	"io"
	"math"
	"testing"

	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/util/clusterparquet"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type mclvBatchRecordReader struct {
	recs []Record
	pos  int
}

func (r *mclvBatchRecordReader) Next() (Record, error) {
	if r.pos >= len(r.recs) {
		return nil, io.EOF
	}
	rec := r.recs[r.pos]
	r.pos++
	return rec, nil
}

func (r *mclvBatchRecordReader) Close() error { return nil }

func TestWithVectorClusterLogReaderTwoChunkStreamEndToEnd(t *testing.T) {
	ctx := context.Background()
	const (
		fieldID = int64(101)
		groupID = int64(42)
	)

	chunk0Blob, err := clusterparquet.MarshalMCLVParquet(groupID, []int32{11, 12, 13})
	require.NoError(t, err)
	chunk1Blob, err := clusterparquet.MarshalMCLVParquet(groupID, []int32{21, 22, 23, 24})
	require.NoError(t, err)

	store := map[string][]byte{
		"mclv_chunk0.parquet": chunk0Blob,
		"mclv_chunk1.parquet": chunk1Blob,
	}
	downloader := func(_ context.Context, paths []string) ([][]byte, error) {
		out := make([][]byte, len(paths))
		for i, p := range paths {
			b, ok := store[p]
			if !ok {
				return nil, merr.WrapErrIoKeyNotFound(p)
			}
			out[i] = b
		}
		return out, nil
	}

	// Physical batches deliberately straddle the 3-row / 4-row MCLV chunk boundary: [2, 3, 2].
	batch0 := mergeSortTestRec(t, map[FieldID][]int64{100: {1, 2}}, nil)
	defer batch0.Release()
	batch1 := mergeSortTestRec(t, map[FieldID][]int64{100: {3, 4, 5}}, nil)
	defer batch1.Release()
	batch2 := mergeSortTestRec(t, map[FieldID][]int64{100: {6, 7}}, nil)
	defer batch2.Release()

	reader, err := WithVectorClusterLogReader(
		ctx,
		&mclvBatchRecordReader{recs: []Record{batch0, batch1, batch2}},
		fieldID,
		groupID,
		[]string{"mclv_chunk0.parquet", "mclv_chunk1.parquet"},
		[]int64{3, 4},
		WithDownloader(downloader),
	)
	require.NoError(t, err)

	var gotPKs []int64
	var gotCIDs []int32
	for {
		rec, err := reader.Next()
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
		cd := GetRecordVectorClusterData(rec)
		require.NotNil(t, cd)
		require.Equal(t, fieldID, cd.FieldID)
		require.Equal(t, groupID, cd.GroupID)
		gotPKs = append(gotPKs, rec.Column(100).(*array.Int64).Int64Values()...)
		gotCIDs = append(gotCIDs, cd.Stats.ClusterIDs...)
	}
	require.Equal(t, []int64{1, 2, 3, 4, 5, 6, 7}, gotPKs)
	require.Equal(t, []int32{11, 12, 13, 21, 22, 23, 24}, gotCIDs)
}

func TestWithVectorClusterLogReaderValidation(t *testing.T) {
	ctx := context.Background()
	base := &mclvBatchRecordReader{}

	// Unclustered passthrough.
	got, err := WithVectorClusterLogReader(ctx, base, 0, 0, nil, nil)
	require.NoError(t, err)
	require.Same(t, base, got)

	// Zero-row segment with empty MCLV list succeeds on empty stream (EOF) and fails on non-empty batch.
	emptyWrapped, err := WithVectorClusterLogReader(ctx, &mclvBatchRecordReader{}, 101, 7, nil, nil)
	require.NoError(t, err)
	_, err = emptyWrapped.Next()
	require.ErrorIs(t, err, io.EOF)

	nonEmptyBatch := mergeSortTestRec(t, map[FieldID][]int64{100: {1}}, nil)
	defer nonEmptyBatch.Release()
	missingMCLVReader, err := WithVectorClusterLogReader(ctx, &mclvBatchRecordReader{recs: []Record{nonEmptyBatch}}, 101, 7, nil, nil)
	require.NoError(t, err)
	_, err = missingMCLVReader.Next()
	require.ErrorIs(t, err, merr.ErrDataIntegrity)

	for _, tc := range []struct {
		name    string
		fieldID int64
		groupID int64
		paths   []string
		rows    []int64
	}{
		{name: "missing_field_id", fieldID: 0, groupID: 7, paths: []string{"a"}, rows: []int64{1}},
		{name: "missing_group_id", fieldID: 101, groupID: 0, paths: []string{"a"}, rows: []int64{1}},
		{name: "length_mismatch", fieldID: 101, groupID: 7, paths: []string{"a", "b"}, rows: []int64{5}},
		{name: "empty_path", fieldID: 101, groupID: 7, paths: []string{"a", ""}, rows: []int64{3, 4}},
		{name: "non_positive_rows", fieldID: 101, groupID: 7, paths: []string{"a", "b"}, rows: []int64{3, 0}},
		{name: "row_sum_overflow", fieldID: 101, groupID: 7, paths: []string{"a", "b"}, rows: []int64{math.MaxInt64, 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := WithVectorClusterLogReader(ctx, base, tc.fieldID, tc.groupID, tc.paths, tc.rows)
			require.ErrorIs(t, err, merr.ErrDataIntegrity)
		})
	}
}

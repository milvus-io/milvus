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

package reducestream

import (
	"fmt"
	"io"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestSplitSearchResultPreservesReadUsage(t *testing.T) {
	t.Run("empty", func(t *testing.T) {
		result := newSearchChunk(1, 3, nil)
		result.SearchReadUsage = &internalpb.QueryReadUsage{DataBytes: 0}
		var chunks []*internalpb.SearchResults
		err := SplitSearchResult(result, 1, func(chunk *internalpb.SearchResults) error {
			chunks = append(chunks, chunk)
			return nil
		})
		require.NoError(t, err)
		require.Len(t, chunks, 1)
		require.NotNil(t, chunks[0].GetSearchReadUsage())
		require.EqualValues(t, 0, chunks[0].GetSearchReadUsage().GetDataBytes())
	})

	t.Run("single_chunk", func(t *testing.T) {
		result := newSearchChunk(1, 2, []testHit{{id: 1, score: 0.9}, {id: 2, score: 0.8}})
		result.SearchReadUsage = &internalpb.QueryReadUsage{
			DataBytes:    128,
			ValidityBits: map[int64]uint64{101: 7},
		}
		var chunks []*internalpb.SearchResults
		err := SplitSearchResult(result, 1<<20, func(chunk *internalpb.SearchResults) error {
			chunks = append(chunks, chunk)
			return nil
		})
		require.NoError(t, err)
		require.Len(t, chunks, 1)
		require.True(t, proto.Equal(result.SearchReadUsage, chunks[0].GetSearchReadUsage()))
	})

	t.Run("multi_chunk_clones_only_onto_first", func(t *testing.T) {
		result := newSearchChunk(1, 3, []testHit{{id: 1, score: 0.9}, {id: 2, score: 0.8}, {id: 3, score: 0.7}})
		result.SearchReadUsage = &internalpb.QueryReadUsage{
			DataBytes:    256,
			ValidityBits: map[int64]uint64{101: 5, 102: 9},
		}
		var chunks []*internalpb.SearchResults
		err := SplitSearchResult(result, 1, func(chunk *internalpb.SearchResults) error {
			chunks = append(chunks, chunk)
			return nil
		})
		require.NoError(t, err)
		require.Len(t, chunks, 3)
		require.True(t, proto.Equal(result.SearchReadUsage, chunks[0].GetSearchReadUsage()))
		require.Nil(t, chunks[1].GetSearchReadUsage())
		require.Nil(t, chunks[2].GetSearchReadUsage())

		// Verify deep clone: mutating chunk 0 does not affect original result.
		chunks[0].SearchReadUsage.DataBytes = 999
		chunks[0].SearchReadUsage.ValidityBits[101] = 999
		require.EqualValues(t, 256, result.SearchReadUsage.GetDataBytes())
		require.EqualValues(t, 5, result.SearchReadUsage.GetValidityBits()[101])
	})
}

func TestOrderedReduceStreamSearchReadUsage(t *testing.T) {
	// Verify both small (chunkBytes=1) and large (chunkBytes=1<<20, where a child's
	// second chunk arrives while metadataEmitted is still false) produce identical,
	// exactly-once read usage across NewReduceStream, NewShardReduceStream, and
	// NewHybridGroupReduceStream.
	for _, kind := range []string{"reduce", "shard", "hybrid_group"} {
		for _, chunkBytes := range []int{1, 1 << 20} {
			t.Run(fmt.Sprintf("%s/bytes_%d", kind, chunkBytes), func(t *testing.T) {
				left0 := newSearchChunk(1, 3, []testHit{{id: 1, score: 0.9}})
				left0.SearchReadUsage = &internalpb.QueryReadUsage{DataBytes: 100, ValidityBits: map[int64]uint64{101: 3}}
				left1 := newSearchChunk(1, 3, []testHit{{id: 2, score: 0.7}})
				// Even if a subsequent chunk somehow carried usage, it must not be double-counted.
				left1.SearchReadUsage = &internalpb.QueryReadUsage{DataBytes: 9999}

				right0 := newSearchChunk(1, 3, []testHit{{id: 3, score: 0.8}})
				right0.SearchReadUsage = &internalpb.QueryReadUsage{DataBytes: 50, ValidityBits: map[int64]uint64{101: 5, 102: 4}}
				right1 := newSearchChunk(1, 3, []testHit{{id: 4, score: 0.6}})
				// Nil usage on subsequent chunk must not trigger a missing-usage error.
				right1.SearchReadUsage = nil

				children := []ReduceStream{
					&fakeReduceStream{recv: []fakeStreamRecv{{chunk: left0}, {chunk: left1}}},
					&fakeReduceStream{recv: []fakeStreamRecv{{chunk: right0}, {chunk: right1}}},
				}
				req := &internalpb.SearchRequest{Nq: 1, Topk: 3, MetricType: "IP", CollectSearchReadUsage: true}
				var (
					stream ReduceStream
					err    error
				)
				switch kind {
				case "reduce":
					stream, err = NewReduceStream(req, children, chunkBytes)
				case "shard":
					stream, err = NewShardReduceStream(req, children, chunkBytes)
				case "hybrid_group":
					stream, err = NewHybridGroupReduceStream(req, children, chunkBytes)
				}
				require.NoError(t, err)
				defer stream.Close()

				var chunks []*internalpb.SearchResults
				for {
					chunk, recvErr := stream.Recv()
					if recvErr == io.EOF {
						break
					}
					require.NoError(t, recvErr)
					chunks = append(chunks, chunk)
				}
				require.NotEmpty(t, chunks)
				want := &internalpb.QueryReadUsage{
					DataBytes:    150,
					ValidityBits: map[int64]uint64{101: 8, 102: 4},
				}
				require.True(t, proto.Equal(want, chunks[0].GetSearchReadUsage()))
				for _, later := range chunks[1:] {
					require.Nil(t, later.GetSearchReadUsage())
				}
			})
		}
	}
}

func TestOrderedReduceStreamSearchReadUsageTopK1EarlyStopIncludesAllShards(t *testing.T) {
	// Shard 0 wins topK=1 immediately, but ReceiveUntilReady must have ingested
	// shard 1 and shard 2's Chunk 0 usage before emitting output Chunk 0.
	c0 := newSearchChunk(1, 1, []testHit{{id: 1, score: 0.99}})
	c0.SearchReadUsage = &internalpb.QueryReadUsage{DataBytes: 11, ValidityBits: map[int64]uint64{10: 1}}
	c1 := newSearchChunk(1, 1, []testHit{{id: 2, score: 0.50}})
	c1.SearchReadUsage = &internalpb.QueryReadUsage{DataBytes: 22, ValidityBits: map[int64]uint64{10: 2}}
	c2 := newSearchChunk(1, 1, nil) // 0 hits on shard 2
	c2.SearchReadUsage = &internalpb.QueryReadUsage{DataBytes: 33, ValidityBits: map[int64]uint64{10: 3}}

	stream, err := NewReduceStream(&internalpb.SearchRequest{
		Nq: 1, Topk: 1, MetricType: "IP", CollectSearchReadUsage: true,
	}, []ReduceStream{
		&fakeReduceStream{recv: []fakeStreamRecv{{chunk: c0}}},
		&fakeReduceStream{recv: []fakeStreamRecv{{chunk: c1}}},
		&fakeReduceStream{recv: []fakeStreamRecv{{chunk: c2}}},
	}, 1)
	require.NoError(t, err)
	defer stream.Close()

	chunk, err := stream.Recv()
	require.NoError(t, err)
	require.Equal(t, []int64{1}, chunk.GetResultData().GetIds().GetIntId().GetData())
	require.True(t, proto.Equal(&internalpb.QueryReadUsage{
		DataBytes:    66,
		ValidityBits: map[int64]uint64{10: 6},
	}, chunk.GetSearchReadUsage()))
}

func TestOrderedReduceStreamSearchReadUsageEmptyAndZeroChildren(t *testing.T) {
	t.Run("zero_children_metered_emits_measured_zero", func(t *testing.T) {
		stream, err := NewShardReduceStream(&internalpb.SearchRequest{
			Nq: 2, Topk: 4, MetricType: "IP", CollectSearchReadUsage: true,
		}, nil, 64)
		require.NoError(t, err)
		defer stream.Close()

		chunk, err := stream.Recv()
		require.NoError(t, err)
		require.NotNil(t, chunk.GetSearchReadUsage())
		require.EqualValues(t, 0, chunk.GetSearchReadUsage().GetDataBytes())
		require.Empty(t, chunk.GetSearchReadUsage().GetValidityBits())
		require.Equal(t, []int64{0, 0}, chunk.GetResultData().GetTopks())

		_, err = stream.Recv()
		require.ErrorIs(t, err, io.EOF)
	})

	t.Run("zero_children_unmetered_returns_eof", func(t *testing.T) {
		stream, err := NewShardReduceStream(&internalpb.SearchRequest{
			Nq: 1, Topk: 4, MetricType: "IP", CollectSearchReadUsage: false,
		}, nil, 64)
		require.NoError(t, err)
		defer stream.Close()

		_, err = stream.Recv()
		require.ErrorIs(t, err, io.EOF)
	})

	t.Run("group_by_offset_exhausts_all_groups_still_emits_usage", func(t *testing.T) {
		chunk0 := newSearchChunk(1, 3, []testHit{{id: 1, score: 0.9}, {id: 2, score: 0.8}})
		chunk0.ResultData.GroupByFieldValues = []*schemapb.FieldData{{
			FieldId: 200,
			Type:    schemapb.DataType_Int64,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{10, 20}}}},
			},
		}}
		chunk0.SearchReadUsage = &internalpb.QueryReadUsage{DataBytes: 77, ValidityBits: map[int64]uint64{200: 2}}

		stream, err := NewReduceStream(&internalpb.SearchRequest{
			Nq:                     1,
			Topk:                   3,
			Offset:                 2, // Skips both groups (10, 20) -> 0 output hits.
			MetricType:             "IP",
			GroupByFieldIds:        []int64{200},
			GroupSize:              1,
			CollectSearchReadUsage: true,
		}, []ReduceStream{&fakeReduceStream{recv: []fakeStreamRecv{{chunk: chunk0}}}}, 64)
		require.NoError(t, err)
		defer stream.Close()

		out, err := stream.Recv()
		require.NoError(t, err)
		require.Equal(t, []int64{0}, out.GetResultData().GetTopks())
		require.True(t, proto.Equal(&internalpb.QueryReadUsage{
			DataBytes:    77,
			ValidityBits: map[int64]uint64{200: 2},
		}, out.GetSearchReadUsage()))

		_, err = stream.Recv()
		require.ErrorIs(t, err, io.EOF)
	})
}

func TestOrderedReduceStreamSearchReadUsageFailClosedAndStatusPriority(t *testing.T) {
	t.Run("missing_usage_on_one_child_fails_fast", func(t *testing.T) {
		good := newSearchChunk(1, 2, []testHit{{id: 1, score: 0.9}})
		good.SearchReadUsage = &internalpb.QueryReadUsage{DataBytes: 10}
		missing := newSearchChunk(1, 2, []testHit{{id: 2, score: 0.8}})
		missing.SearchReadUsage = nil

		stream, err := NewReduceStream(&internalpb.SearchRequest{
			Nq: 1, Topk: 2, MetricType: "IP", CollectSearchReadUsage: true,
		}, []ReduceStream{
			&fakeReduceStream{recv: []fakeStreamRecv{{chunk: good}}},
			&fakeReduceStream{recv: []fakeStreamRecv{{chunk: missing}}},
		}, 64)
		require.NoError(t, err)
		defer stream.Close()

		_, err = stream.Recv()
		require.Error(t, err)
		require.Contains(t, err.Error(), "query execution did not report read usage")
	})

	t.Run("zero_chunk_eof_child_fails_fast", func(t *testing.T) {
		good := newSearchChunk(1, 2, []testHit{{id: 1, score: 0.9}})
		good.SearchReadUsage = &internalpb.QueryReadUsage{DataBytes: 10}

		stream, err := NewReduceStream(&internalpb.SearchRequest{
			Nq: 1, Topk: 2, MetricType: "IP", CollectSearchReadUsage: true,
		}, []ReduceStream{
			&fakeReduceStream{recv: []fakeStreamRecv{{chunk: good}}},
			&fakeReduceStream{recv: nil}, // Immediate EOF without any chunk.
		}, 64)
		require.NoError(t, err)
		defer stream.Close()

		_, err = stream.Recv()
		require.Error(t, err)
		require.Contains(t, err.Error(), "query execution did not report read usage")
	})

	t.Run("failed_chunk_status_precedes_missing_read_usage", func(t *testing.T) {
		failed := &internalpb.SearchResults{
			Status:          merr.Status(merr.WrapErrSegmentNotLoaded(42)),
			SearchReadUsage: nil,
		}
		stream, err := NewReduceStream(&internalpb.SearchRequest{
			Nq: 1, Topk: 2, MetricType: "IP", CollectSearchReadUsage: true,
		}, []ReduceStream{
			&fakeReduceStream{recv: []fakeStreamRecv{{chunk: failed}}},
		}, 64)
		require.NoError(t, err)
		defer stream.Close()

		_, err = stream.Recv()
		require.ErrorIs(t, err, merr.ErrSegmentNotLoaded)
		require.NotContains(t, err.Error(), "query execution did not report read usage")
	})
}

func TestOrderedReduceStreamUnmeteredSkipsUsageTrackingState(t *testing.T) {
	c0 := newSearchChunk(1, 2, []testHit{{id: 1, score: 0.9}})
	c1 := newSearchChunk(1, 2, []testHit{{id: 2, score: 0.8}})
	stream, err := NewReduceStream(&internalpb.SearchRequest{
		Nq: 1, Topk: 2, MetricType: "IP", CollectSearchReadUsage: false,
	}, []ReduceStream{
		&fakeReduceStream{recv: []fakeStreamRecv{{chunk: c0}}},
		&fakeReduceStream{recv: []fakeStreamRecv{{chunk: c1}}},
	}, 1)
	require.NoError(t, err)
	defer stream.Close()

	ordered := stream.(*OrderedReduceStream)
	require.Nil(t, ordered.childMetadataSeen)
	require.Zero(t, ordered.unseenChildren)
	require.Nil(t, ordered.readUsage)

	var chunks []*internalpb.SearchResults
	for {
		chunk, err := stream.Recv()
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
		chunks = append(chunks, chunk)
	}
	require.NotEmpty(t, chunks)
	for _, chunk := range chunks {
		require.Nil(t, chunk.GetSearchReadUsage())
	}
	require.Nil(t, ordered.childMetadataSeen)
	require.Zero(t, ordered.unseenChildren)
	require.Nil(t, ordered.readUsage)
}

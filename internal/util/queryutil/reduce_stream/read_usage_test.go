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
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestSplitRetrieveResultClonesCostAggregationAndReadUsage(t *testing.T) {
	result := newQueryTestChunk([]int64{1, 2, 3}, []int64{10, 20, 30})
	result.CostAggregation = &internalpb.CostAggregation{
		ResponseTime:         15,
		ServiceTime:          7,
		TotalRelatedDataSize: 500,
		QueryReadUsage: &internalpb.QueryReadUsage{
			DataBytes:    120,
			ValidityBits: map[int64]uint64{101: 5},
		},
	}

	var chunks []*internalpb.RetrieveResults
	err := SplitRetrieveResult(result, 1, func(chunk *internalpb.RetrieveResults) error {
		chunks = append(chunks, chunk)
		return nil
	})
	require.NoError(t, err)
	require.Len(t, chunks, 3)
	require.True(t, proto.Equal(result.CostAggregation, chunks[0].GetCostAggregation()))
	require.Nil(t, chunks[1].GetCostAggregation())
	require.Nil(t, chunks[2].GetCostAggregation())

	// Verify deep clone: mutating chunk 0 does not mutate source result.
	chunks[0].CostAggregation.QueryReadUsage.DataBytes = 999
	chunks[0].CostAggregation.QueryReadUsage.ValidityBits[101] = 999
	require.EqualValues(t, 120, result.CostAggregation.QueryReadUsage.GetDataBytes())
	require.EqualValues(t, 5, result.CostAggregation.QueryReadUsage.GetValidityBits()[101])
}

func TestOrderedReduceStreamQueryReadUsageAndCostAggregation(t *testing.T) {
	// Test both small (1 byte) and large (1<<20, where a child's second chunk arrives
	// before metadataEmitted becomes true) chunk sizes, verifying QueryReadUsage is
	// summed across all children regardless of which child has larger ResponseTime.
	for _, chunkBytes := range []int{1, 1 << 20} {
		t.Run(fmt.Sprintf("bytes_%d", chunkBytes), func(t *testing.T) {
			left0 := newQueryTestChunk([]int64{1}, []int64{10})
			left0.CostAggregation = &internalpb.CostAggregation{
				ResponseTime:         10,
				ServiceTime:          4,
				TotalNQ:              1,
				TotalRelatedDataSize: 100,
				QueryReadUsage:       &internalpb.QueryReadUsage{DataBytes: 40, ValidityBits: map[int64]uint64{101: 3}},
			}
			left1 := newQueryTestChunk([]int64{3}, []int64{30})
			// Subsequent chunk carrying usage must never be double-counted.
			left1.CostAggregation = &internalpb.CostAggregation{
				QueryReadUsage: &internalpb.QueryReadUsage{DataBytes: 8888},
			}

			right0 := newQueryTestChunk([]int64{2}, []int64{20})
			right0.CostAggregation = &internalpb.CostAggregation{
				ResponseTime:         50, // Larger ResponseTime must NOT clobber left's QueryReadUsage.
				ServiceTime:          20,
				TotalNQ:              2,
				TotalRelatedDataSize: 250,
				QueryReadUsage:       &internalpb.QueryReadUsage{DataBytes: 60, ValidityBits: map[int64]uint64{101: 6, 102: 2}},
			}
			right1 := newQueryTestChunk([]int64{4}, []int64{40})
			right1.CostAggregation = nil

			stream, err := NewReduceStream(t.Context(), &internalpb.RetrieveRequest{
				Limit:                 4,
				CollectQueryReadUsage: true,
			}, nil, []ReduceStream{
				&queryTestStream{recv: []queryTestRecv{{chunk: left0}, {chunk: left1}}},
				&queryTestStream{recv: []queryTestRecv{{chunk: right0}, {chunk: right1}}},
			}, chunkBytes)
			require.NoError(t, err)
			defer stream.Close()

			var chunks []*internalpb.RetrieveResults
			for {
				chunk, recvErr := stream.Recv()
				if recvErr == io.EOF {
					break
				}
				require.NoError(t, recvErr)
				chunks = append(chunks, chunk)
			}
			require.NotEmpty(t, chunks)
			cost := chunks[0].GetCostAggregation()
			require.NotNil(t, cost)
			require.EqualValues(t, 50, cost.GetResponseTime())
			require.EqualValues(t, 20, cost.GetServiceTime())
			require.EqualValues(t, 2, cost.GetTotalNQ())
			require.EqualValues(t, 350, cost.GetTotalRelatedDataSize())
			require.True(t, proto.Equal(&internalpb.QueryReadUsage{
				DataBytes:    100,
				ValidityBits: map[int64]uint64{101: 9, 102: 2},
			}, cost.GetQueryReadUsage()))
			for _, later := range chunks[1:] {
				require.Nil(t, later.GetCostAggregation())
			}
		})
	}
}

func TestOrderedReduceStreamQueryReadUsageEarlyStopAndIterator(t *testing.T) {
	t.Run("limit_1_early_stop_includes_all_shards", func(t *testing.T) {
		c0 := newQueryTestChunk([]int64{1, 5}, []int64{10, 50})
		c0.CostAggregation = &internalpb.CostAggregation{QueryReadUsage: &internalpb.QueryReadUsage{DataBytes: 15}}
		c1 := newQueryTestChunk([]int64{2, 6}, []int64{20, 60})
		c1.CostAggregation = &internalpb.CostAggregation{QueryReadUsage: &internalpb.QueryReadUsage{DataBytes: 25}}
		c2 := newQueryTestChunk(nil, nil) // 0 rows
		c2.CostAggregation = &internalpb.CostAggregation{QueryReadUsage: &internalpb.QueryReadUsage{DataBytes: 35}}

		stream, err := NewReduceStream(t.Context(), &internalpb.RetrieveRequest{
			Limit:                 1,
			CollectQueryReadUsage: true,
		}, nil, []ReduceStream{
			&queryTestStream{recv: []queryTestRecv{{chunk: c0}}},
			&queryTestStream{recv: []queryTestRecv{{chunk: c1}}},
			&queryTestStream{recv: []queryTestRecv{{chunk: c2}}},
		}, 1)
		require.NoError(t, err)
		defer stream.Close()

		chunk, err := stream.Recv()
		require.NoError(t, err)
		require.Equal(t, []int64{1}, chunk.GetIds().GetIntId().GetData())
		require.EqualValues(t, 75, chunk.GetCostAggregation().GetQueryReadUsage().GetDataBytes())
	})

	t.Run("query_iterator_early_stop_with_zero_rows_preserves_usage", func(t *testing.T) {
		c0 := newQueryTestChunk([]int64{10, 20}, []int64{100, 200})
		c0.CostAggregation = &internalpb.CostAggregation{QueryReadUsage: &internalpb.QueryReadUsage{DataBytes: 30}}
		// Shard 1 returns 0 rows with HasMoreResult=true and drains -> ShouldStopWhenDrained triggers immediately.
		c1 := newQueryTestChunk(nil, nil)
		c1.HasMoreResult = true
		c1.CostAggregation = &internalpb.CostAggregation{QueryReadUsage: &internalpb.QueryReadUsage{DataBytes: 45}}

		stream, err := NewReduceStream(t.Context(), &internalpb.RetrieveRequest{
			Limit:                 10,
			IsIterator:            true,
			ReduceType:            int32(reduce.IReduceInOrderForBest),
			CollectQueryReadUsage: true,
		}, nil, []ReduceStream{
			&queryTestStream{recv: []queryTestRecv{{chunk: c0}}},
			&queryTestStream{recv: []queryTestRecv{{chunk: c1}}},
		}, 64)
		require.NoError(t, err)
		defer stream.Close()

		chunk, err := stream.Recv()
		require.NoError(t, err)
		require.Zero(t, typeutil.GetSizeOfIDs(chunk.GetIds()))
		require.EqualValues(t, 75, chunk.GetCostAggregation().GetQueryReadUsage().GetDataBytes())
		_, err = stream.Recv()
		require.ErrorIs(t, err, io.EOF)
	})
}

func TestOrderByAndUnOrderedReduceStreamQueryReadUsage(t *testing.T) {
	t.Run("order_by_multi_worker_and_zero_children", func(t *testing.T) {
		w0 := newQueryTestChunk([]int64{1, 3}, []int64{30, 10})
		w0.FieldsData = append(w0.FieldsData, makeTimestampField([]int64{100, 100}))
		w0.CostAggregation = &internalpb.CostAggregation{
			ResponseTime:   5,
			QueryReadUsage: &internalpb.QueryReadUsage{DataBytes: 21, ValidityBits: map[int64]uint64{101: 2}},
		}
		w1 := newQueryTestChunk([]int64{2}, []int64{20})
		w1.FieldsData = append(w1.FieldsData, makeTimestampField([]int64{100}))
		w1.CostAggregation = &internalpb.CostAggregation{
			ResponseTime:   25,
			QueryReadUsage: &internalpb.QueryReadUsage{DataBytes: 34, ValidityBits: map[int64]uint64{101: 3}},
		}
		req := &internalpb.RetrieveRequest{
			Limit:                 2,
			OrderByFields:         []*planpb.OrderByField{{FieldId: 101, Ascending: true}},
			CollectQueryReadUsage: true,
		}
		stream, err := NewShardReduceStream(t.Context(), req, nil, []ReduceStream{
			&queryTestStream{recv: []queryTestRecv{{chunk: w0}}},
			&queryTestStream{recv: []queryTestRecv{{chunk: w1}}},
		}, 1)
		require.NoError(t, err)
		defer stream.Close()

		var chunks []*internalpb.RetrieveResults
		for {
			c, recvErr := stream.Recv()
			if recvErr == io.EOF {
				break
			}
			require.NoError(t, recvErr)
			chunks = append(chunks, c)
		}
		require.Len(t, chunks, 2)
		require.True(t, proto.Equal(&internalpb.QueryReadUsage{
			DataBytes:    55,
			ValidityBits: map[int64]uint64{101: 5},
		}, chunks[0].GetCostAggregation().GetQueryReadUsage()))
		require.Nil(t, chunks[1].GetCostAggregation())

		// 0-child ORDER BY emits measured zero.
		emptyStream, err := NewShardReduceStream(t.Context(), req, nil, nil, 64)
		require.NoError(t, err)
		defer emptyStream.Close()
		emptyChunk, err := emptyStream.Recv()
		require.NoError(t, err)
		require.NotNil(t, emptyChunk.GetCostAggregation().GetQueryReadUsage())
		require.EqualValues(t, 0, emptyChunk.GetCostAggregation().GetQueryReadUsage().GetDataBytes())
	})

	t.Run("unordered_group_by_and_global_agg_and_zero_children", func(t *testing.T) {
		schema := &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "group", DataType: schemapb.DataType_Int64},
				{FieldID: 101, Name: "value", DataType: schemapb.DataType_Int64},
			},
		}
		aggs := []*planpb.Aggregate{{Op: planpb.AggregateOp_count, FieldId: 101}}
		c0 := newGroupQueryTestChunk([]int64{1}, []int64{2})
		c0.CostAggregation = &internalpb.CostAggregation{
			ResponseTime:         10,
			TotalRelatedDataSize: 10,
			QueryReadUsage:       &internalpb.QueryReadUsage{DataBytes: 44, ValidityBits: map[int64]uint64{101: 1}},
		}
		c1 := newGroupQueryTestChunk([]int64{2}, []int64{3})
		c1.CostAggregation = &internalpb.CostAggregation{
			ResponseTime:         50,
			TotalRelatedDataSize: 10,
			QueryReadUsage:       &internalpb.QueryReadUsage{DataBytes: 56, ValidityBits: map[int64]uint64{101: 1}},
		}
		req := &internalpb.RetrieveRequest{
			GroupByFieldIds:       []int64{100},
			Aggregates:            aggs,
			CollectQueryReadUsage: true,
		}
		stream, err := NewReduceStream(t.Context(), req, schema, []ReduceStream{
			&queryTestStream{recv: []queryTestRecv{{chunk: c0}}},
			&queryTestStream{recv: []queryTestRecv{{chunk: c1}}},
		}, 1)
		require.NoError(t, err)
		defer stream.Close()

		var chunks []*internalpb.RetrieveResults
		for {
			c, recvErr := stream.Recv()
			if recvErr == io.EOF {
				break
			}
			require.NoError(t, recvErr)
			chunks = append(chunks, c)
		}
		require.NotEmpty(t, chunks)
		require.EqualValues(t, 50, chunks[0].GetCostAggregation().GetResponseTime())
		require.EqualValues(t, 20, chunks[0].GetCostAggregation().GetTotalRelatedDataSize())
		require.True(t, proto.Equal(&internalpb.QueryReadUsage{
			DataBytes:    100,
			ValidityBits: map[int64]uint64{101: 2},
		}, chunks[0].GetCostAggregation().GetQueryReadUsage()))
		for _, later := range chunks[1:] {
			require.Nil(t, later.GetCostAggregation())
		}

		// 0-child GROUP BY emits measured zero.
		emptyStream, err := NewReduceStream(t.Context(), req, schema, nil, 64)
		require.NoError(t, err)
		defer emptyStream.Close()
		emptyChunk, err := emptyStream.Recv()
		require.NoError(t, err)
		require.NotNil(t, emptyChunk.GetCostAggregation().GetQueryReadUsage())
		require.EqualValues(t, 0, emptyChunk.GetCostAggregation().GetQueryReadUsage().GetDataBytes())
	})
}

func TestQueryReduceStreamReadUsageFailClosedAndStatusPriority(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "val", DataType: schemapb.DataType_Int64},
		},
	}

	t.Run("ordered_missing_usage_fails_fast", func(t *testing.T) {
		good := newQueryTestChunk([]int64{1}, []int64{10})
		good.CostAggregation = &internalpb.CostAggregation{QueryReadUsage: &internalpb.QueryReadUsage{DataBytes: 10}}
		missing := newQueryTestChunk([]int64{2}, []int64{20})
		missing.CostAggregation = &internalpb.CostAggregation{}

		stream, err := NewReduceStream(t.Context(), &internalpb.RetrieveRequest{
			Limit: 2, CollectQueryReadUsage: true,
		}, nil, []ReduceStream{
			&queryTestStream{recv: []queryTestRecv{{chunk: good}}},
			&queryTestStream{recv: []queryTestRecv{{chunk: missing}}},
		}, 64)
		require.NoError(t, err)
		defer stream.Close()

		_, err = stream.Recv()
		require.Error(t, err)
		require.Contains(t, err.Error(), "query execution did not report read usage")
	})

	t.Run("ordered_zero_chunk_eof_fails_fast", func(t *testing.T) {
		good := newQueryTestChunk([]int64{1}, []int64{10})
		good.CostAggregation = &internalpb.CostAggregation{QueryReadUsage: &internalpb.QueryReadUsage{DataBytes: 10}}

		stream, err := NewReduceStream(t.Context(), &internalpb.RetrieveRequest{
			Limit: 2, CollectQueryReadUsage: true,
		}, nil, []ReduceStream{
			&queryTestStream{recv: []queryTestRecv{{chunk: good}}},
			&queryTestStream{recv: nil},
		}, 64)
		require.NoError(t, err)
		defer stream.Close()

		_, err = stream.Recv()
		require.Error(t, err)
		require.Contains(t, err.Error(), "query execution did not report read usage")
	})

	t.Run("unordered_missing_usage_and_eof_fail_fast", func(t *testing.T) {
		req := &internalpb.RetrieveRequest{
			Aggregates:            []*planpb.Aggregate{{Op: planpb.AggregateOp_count}},
			CollectQueryReadUsage: true,
		}
		stream, err := NewReduceStream(t.Context(), req, schema, []ReduceStream{
			&queryTestStream{recv: []queryTestRecv{{chunk: &internalpb.RetrieveResults{Status: merr.Success()}}}},
		}, 64)
		require.NoError(t, err)
		defer stream.Close()
		_, err = stream.Recv()
		require.Error(t, err)
		require.Contains(t, err.Error(), "query execution did not report read usage")

		eofStream, err := NewReduceStream(t.Context(), req, schema, []ReduceStream{
			&queryTestStream{recv: nil},
		}, 64)
		require.NoError(t, err)
		defer eofStream.Close()
		_, err = eofStream.Recv()
		require.Error(t, err)
		require.Contains(t, err.Error(), "query execution did not report read usage")
	})

	t.Run("failed_chunk_status_precedes_missing_usage", func(t *testing.T) {
		failed := &internalpb.RetrieveResults{
			Status: merr.Status(merr.WrapErrSegmentNotLoaded(77)),
		}
		for _, tc := range []struct {
			name string
			req  *internalpb.RetrieveRequest
		}{
			{"ordered", &internalpb.RetrieveRequest{Limit: 2, CollectQueryReadUsage: true}},
			{"unordered", &internalpb.RetrieveRequest{Aggregates: []*planpb.Aggregate{{Op: planpb.AggregateOp_count}}, CollectQueryReadUsage: true}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				stream, err := NewReduceStream(t.Context(), tc.req, schema, []ReduceStream{
					&queryTestStream{recv: []queryTestRecv{{chunk: failed}}},
				}, 64)
				require.NoError(t, err)
				defer stream.Close()

				_, err = stream.Recv()
				require.ErrorIs(t, err, merr.ErrSegmentNotLoaded)
				require.NotContains(t, err.Error(), "query execution did not report read usage")
			})
		}
	})

	t.Run("zero_children_ordered_metered_vs_unmetered", func(t *testing.T) {
		metered, err := NewReduceStream(t.Context(), &internalpb.RetrieveRequest{
			Limit: 5, CollectQueryReadUsage: true,
		}, nil, nil, 64)
		require.NoError(t, err)
		defer metered.Close()
		c, err := metered.Recv()
		require.NoError(t, err)
		require.NotNil(t, c.GetCostAggregation().GetQueryReadUsage())
		require.EqualValues(t, 0, c.GetCostAggregation().GetQueryReadUsage().GetDataBytes())
		_, err = metered.Recv()
		require.ErrorIs(t, err, io.EOF)

		unmetered, err := NewReduceStream(t.Context(), &internalpb.RetrieveRequest{
			Limit: 5, CollectQueryReadUsage: false,
		}, nil, nil, 64)
		require.NoError(t, err)
		defer unmetered.Close()
		_, err = unmetered.Recv()
		require.ErrorIs(t, err, io.EOF)
	})
}

func TestQueryReduceStreamUnmeteredSkipsUsageTrackingState(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "group", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "value", DataType: schemapb.DataType_Int64},
		},
	}

	drain := func(t *testing.T, stream ReduceStream) []*internalpb.RetrieveResults {
		t.Helper()
		var out []*internalpb.RetrieveResults
		for {
			chunk, err := stream.Recv()
			if err == io.EOF {
				break
			}
			require.NoError(t, err)
			out = append(out, chunk)
		}
		return out
	}

	t.Run("ordered", func(t *testing.T) {
		c0 := newQueryTestChunk([]int64{1, 3}, []int64{10, 30})
		c1 := newQueryTestChunk([]int64{2, 4}, []int64{20, 40})
		stream, err := NewReduceStream(t.Context(), &internalpb.RetrieveRequest{
			Limit: 4, CollectQueryReadUsage: false,
		}, schema, []ReduceStream{
			&queryTestStream{recv: []queryTestRecv{{chunk: c0}}},
			&queryTestStream{recv: []queryTestRecv{{chunk: c1}}},
		}, 1)
		require.NoError(t, err)
		defer stream.Close()

		ordered := stream.(*OrderedReduceStream)
		require.Nil(t, ordered.childMetadataSeen)
		require.Zero(t, ordered.unseenChildren)
		require.Nil(t, ordered.readUsage)

		chunks := drain(t, stream)
		require.NotEmpty(t, chunks)
		for _, chunk := range chunks {
			require.Nil(t, chunk.GetCostAggregation().GetQueryReadUsage())
		}
		require.Nil(t, ordered.childMetadataSeen)
		require.Zero(t, ordered.unseenChildren)
		require.Nil(t, ordered.readUsage)
	})

	t.Run("unordered", func(t *testing.T) {
		c0 := newGroupQueryTestChunk([]int64{1}, []int64{2})
		c1 := newGroupQueryTestChunk([]int64{2}, []int64{3})
		stream, err := NewReduceStream(t.Context(), &internalpb.RetrieveRequest{
			GroupByFieldIds:       []int64{100},
			Aggregates:            []*planpb.Aggregate{{Op: planpb.AggregateOp_count, FieldId: 101}},
			CollectQueryReadUsage: false,
		}, schema, []ReduceStream{
			&queryTestStream{recv: []queryTestRecv{{chunk: c0}}},
			&queryTestStream{recv: []queryTestRecv{{chunk: c1}}},
		}, 1)
		require.NoError(t, err)
		defer stream.Close()

		unordered := stream.(*UnOrderedReduceStream)
		require.Nil(t, unordered.childMetadataSeen)
		require.Zero(t, unordered.unseenChildren)
		require.Nil(t, unordered.readUsage)

		chunks := drain(t, stream)
		require.NotEmpty(t, chunks)
		for _, chunk := range chunks {
			require.Nil(t, chunk.GetCostAggregation().GetQueryReadUsage())
		}
		require.Nil(t, unordered.childMetadataSeen)
		require.Zero(t, unordered.unseenChildren)
		require.Nil(t, unordered.readUsage)
	})
}

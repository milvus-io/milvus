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

package plan

import (
	"context"
	"io"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// Only the worker boundary is mocked. Physical nodes, stream consumption,
// projections, cost merging and the nested executor all run normally.
type scanRuntime struct{}

func (*scanRuntime) SearchBatch(context.Context, frame.CompiledSearchPlan) ([]*internalpb.SearchResults, []frame.ShardPlan, error) {
	panic("unexpected batch search")
}

func (*scanRuntime) QueryBatch(context.Context, frame.CompiledQueryPlan) ([]*internalpb.RetrieveResults, []frame.ShardPlan, error) {
	panic("unexpected batch query")
}

func (*scanRuntime) ScanRetained(context.Context, frame.RetainedScanRequest) (*frame.QueryBatch, error) {
	panic("unexpected retained scan")
}

func (*scanRuntime) SearchStream(context.Context, frame.CompiledSearchPlan, func(context.Context, *frame.SearchStreamBundle) (*frame.SearchFrame, error)) (*frame.SearchFrame, error) {
	panic("unexpected streaming search")
}

func (*scanRuntime) QueryStream(context.Context, frame.CompiledQueryPlan, func(context.Context, *frame.QueryStreamHandle) (*frame.QueryBatch, error)) (*frame.QueryBatch, error) {
	panic("unexpected streaming query")
}

type testStream[T any] struct{ chunks []T }

func (s *testStream[T]) Recv() (T, error) {
	if len(s.chunks) == 0 {
		var zero T
		return zero, io.EOF
	}
	chunk := s.chunks[0]
	s.chunks = s.chunks[1:]
	return chunk, nil
}
func (*testStream[T]) Close() error          { return nil }
func (*testStream[T]) Interrupt() (T, error) { panic("unexpected interrupt") }

func testEnv() LowerEnv {
	paramtable.Init()
	return LowerEnv{
		Binding:  &frame.ReadBinding{CollectionID: 42, ResolvedCollectionName: "items", ReadSchema: schema()},
		Executor: dag.NewExecutor(dag.ExecConfig{TraceEnabled: true, CostMerger: frame.StorageCostMerger, PoolCap: 1}),
		Scanner:  &scanRuntime{}, MaxOutputSize: 1 << 20, ReduceStreamChunkBytes: 1 << 14,
		BuildSearchPlan: func(_, _ bool, s *LogicalVectorScan) (frame.CompiledSearchPlan, error) {
			req := &internalpb.SearchRequest{Nq: 1, CollectionID: s.CollectionID, SchemaVersion: s.Schema.GetVersion(), FieldId: 102, MetricType: s.MetricType}
			for _, col := range s.ScanOutputCols {
				req.OutputFieldsId = append(req.OutputFieldsId, col.FieldID)
			}
			for range s.SubSearches {
				req.SubReqs = append(req.SubReqs, &internalpb.SubSearchRequest{Nq: 1, Topk: s.TopK, MetricType: s.MetricType, FieldId: 102})
			}
			return frame.CompiledSearchPlan{Request: req}, nil
		},
		BuildQueryPlan: func(s *LogicalScalarScan, _ []byte) (frame.CompiledQueryPlan, error) {
			limit := s.Limit
			if limit > 0 {
				limit += s.Offset
			}
			return frame.CompiledQueryPlan{Request: &internalpb.RetrieveRequest{CollectionID: s.CollectionID, Limit: limit, OutputFieldsId: s.OutputFieldIDs, GroupByFieldIds: s.GroupByFieldIDs, Aggregates: s.Aggregates, ReduceType: int32(reduce.IReduceNoOrder)}}, nil
		},
	}
}

func longs(fieldID int64, values ...int64) *schemapb.FieldData {
	return &schemapb.FieldData{
		FieldId: fieldID, FieldName: newCatalog(schema()).byID[fieldID].GetName(), Type: schemapb.DataType_Int64,
		Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: values}}}},
	}
}

func lower(t *testing.T, g *LogicalGraph, env LowerEnv) *LoweredGraph {
	t.Helper()
	optimized := optimize(t, g)
	before := optimized.Explain()
	result, err := Lower(optimized, env)
	require.NoError(t, err)
	require.Equal(t, before, optimized.Explain())
	require.Len(t, result.Outputs, len(g.Outputs))
	return result
}

func runGraph(t *testing.T, g *LogicalGraph, e LowerEnv) *dag.RunResult {
	t.Helper()
	out := lower(t, g, e)
	run, err := e.Executor.Run(t.Context(), out.Graph)
	require.NoError(t, err, out.Graph.Explain())
	return run
}

func event(t *testing.T, trace *dag.ExecutionTrace, id dag.NodeID) dag.NodeTraceEvent {
	t.Helper()
	var found []dag.NodeTraceEvent
	for _, e := range trace.Events {
		if e.NodeID == id {
			found = append(found, e)
		}
	}
	require.Len(t, found, 1, "expected one event for %s in %v", id, trace.Events)
	return found[0]
}

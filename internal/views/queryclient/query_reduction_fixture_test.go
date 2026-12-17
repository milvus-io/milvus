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

package queryclient

import (
	"context"

	"github.com/bytedance/mockey"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/agg"
	"github.com/milvus-io/milvus/internal/util/function/chain"
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/internal/util/reduce/orderby"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/internal/views/queryclient/nodes"
	"github.com/milvus-io/milvus/internal/views/queryclient/plan"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

// QueryPipeline uses the same logical and physical operators as Query. Only
// the transport boundary is replaced with the supplied shard results.
type QueryPipeline struct {
	physical       *plan.LoweredGraph
	schema         *schemapb.CollectionSchema
	outputFieldIDs []int64
}

func NewQueryPipeline(
	schema *schemapb.CollectionSchema,
	limit, offset int64,
	reduceType reduce.IReduceType,
	orderByFields []*orderby.OrderByField,
	groupByFieldIDs []int64,
	aggregates []*planpb.Aggregate,
	outputMap *agg.AggregationFieldMap,
	outputFieldIDs []int64,
	wire *frame.QueryWireSpec,
	postProcessPlan *chain.QueryPostProcessPlan,
) (*QueryPipeline, error) {
	scan := plan.LogicalScalarScan{
		Schema: schema, Limit: limit, Offset: offset, ReduceType: reduceType, Public: true,
		OrderByFields: orderByFields, GroupByFieldIDs: groupByFieldIDs, Aggregates: aggregates,
		OutputFieldIDs: outputFieldIDs,
	}
	if agg.HasPercentile(aggregates) {
		scan.Purpose = frame.QueryPercentile
	}
	if wire == nil {
		wire = &frame.QueryWireSpec{OutputFieldIDs: outputFieldIDs, Requery: true}
	}
	project := plan.LogicalProject{
		Schema: schema, HasWire: true, QueryWire: *wire, OutputFieldIDs: outputFieldIDs, OutputMap: outputMap,
	}
	logical, err := buildQueryGraph(&plan.LogicalBuilder{}, scan, project, postProcessPlan)
	if err != nil {
		return nil, err
	}
	physical, err := lowerPlan(logical, plan.LowerEnv{
		Binding: &frame.ReadBinding{ReadSchema: schema}, Scanner: &shardScanner{},
		BuildQueryPlan: func(*plan.LogicalScalarScan, []byte) (frame.CompiledQueryPlan, error) {
			return frame.CompiledQueryPlan{Request: &internalpb.RetrieveRequest{}}, nil
		},
	}, &frame.ExecutionReport{})
	if err != nil {
		return nil, err
	}
	return &QueryPipeline{physical: physical, schema: schema, outputFieldIDs: outputFieldIDs}, nil
}

func (p *QueryPipeline) Execute(ctx context.Context, results []*internalpb.RetrieveResults) (*milvuspb.QueryResults, error) {
	defer mockey.Mock((*shardScanner).QueryBatch).Return(results, nil, nil).Build().UnPatch()
	run, err := dag.NewExecutor(dag.ExecConfig{CostMerger: frame.StorageCostMerger}).Run(ctx, p.physical.Graph)
	if err != nil {
		return nil, err
	}
	result, err := queryResult(run, p.physical.Outputs[0])
	if err != nil {
		return nil, err
	}
	return result.Result, nil
}

func (p *QueryPipeline) queryResults(output *internalpb.RetrieveResults) (*milvuspb.QueryResults, error) {
	wire := nodes.QueryWireFinalizeNode{Wire: frame.QueryWireSpec{OutputFieldIDs: p.outputFieldIDs}}
	return wire.QueryResults(output, p.schema)
}

func scanFixtureSchema() *schemapb.CollectionSchema {
	return &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "val", DataType: schemapb.DataType_Int64},
			{FieldID: common.TimeStampField, Name: "timestamp", DataType: schemapb.DataType_Int64},
		},
	}
}

func makeTestIntIDs(ids []int64) *schemapb.IDs {
	return &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: ids}}}
}

func makeTestInt64Field(fieldID int64, name string, vals []int64) *schemapb.FieldData {
	return &schemapb.FieldData{
		FieldId:   fieldID,
		FieldName: name,
		Type:      schemapb.DataType_Int64,
		Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: vals}},
			},
		},
	}
}

func computedQueryInput(ids []int64) *internalpb.RetrieveResults {
	return &internalpb.RetrieveResults{
		Ids: makeTestIntIDs(ids), FieldsData: []*schemapb.FieldData{makeTestInt64Field(100, "pk", ids)},
		ComputedResults: []*schemapb.FieldData{makeTestInt64Field(0, "matches", ids)},
	}
}

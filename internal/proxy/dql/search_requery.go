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
	"strconv"

	"go.opentelemetry.io/otel/trace"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/internal/proxy/taskmodel"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/internal/views/queryclient/nodes"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/commonpbutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// requeryOperator adapts the pinned read to the proxy's internal QueryTask.
// It is kept outside the graph packages along with scheduler and cache types.
type requeryOperator struct {
	binding            *frame.ReadBinding
	readSchema         *schemaInfo
	outputFieldNames   []string
	timestamp          uint64
	notReturnAllMeta   bool
	partitionNames     []string
	primaryFieldSchema *schemapb.FieldSchema
	node               taskmodel.TaskNode
}

// requeryOutputFields is shared by Phase 1 dependency validation and field refill.
// These internal dependencies do not change the final user output projection.
func (t *SearchTask) requeryOutputFields() ([]string, error) {
	outputFieldNames := typeutil.NewSet(t.translatedOutputFields...)
	if len(t.GetSubReqs()) > 0 && t.rerankMeta != nil {
		outputFieldNames.Insert(t.rerankMeta.GetInputFieldNames()...)
	}
	// Union order_by field names with output fields for requery
	// Use OutputFieldName which is the proper name for requery:
	// - For dynamic fields: the original key (e.g., "age") so QueryNode extracts only that subfield
	// - For regular fields: the field name
	// - For regular JSON fields: the base field name (whole JSON, extracted on proxy)
	for _, orderByField := range t.orderByFields {
		outputFieldNames.Insert(orderByField.OutputFieldName)
	}
	if t.highlighter != nil {
		for _, id := range t.highlighter.FieldIDs() {
			field, err := t.schema.SchemaHelper.GetFieldFromID(id)
			if err != nil {
				return nil, merr.Wrapf(err, "cannot resolve planned highlight field %d", id)
			}
			outputFieldNames.Insert(field.GetName())
		}
		outputFieldNames.Insert(t.highlighter.DynamicFieldNames()...)
	}
	return outputFieldNames.Collect(), nil
}

func newRequeryOperator(t *SearchTask, binding *frame.ReadBinding) (*requeryOperator, error) {
	pkField, err := t.schema.GetPkField()
	if err != nil {
		return nil, err
	}
	outputFieldNames, err := t.requeryOutputFields()
	if err != nil {
		return nil, err
	}
	return &requeryOperator{
		binding:            binding,
		readSchema:         t.schema,
		outputFieldNames:   outputFieldNames,
		timestamp:          t.GetBase().GetTimestamp(),
		primaryFieldSchema: pkField,
		notReturnAllMeta:   t.request.GetNotReturnAllMeta(),
		partitionNames:     t.request.GetPartitionNames(),
		node:               t.node,
	}, nil
}

// read adapts the host query runner to the retained-read contract. It owns
// the pinned schema and plans. The DAG context carries cancellation, the
// request-level usage meter and the current node span.
func (op *requeryOperator) read(ctx context.Context, ids *schemapb.IDs, fields []string) (*frame.FieldBatch, segcore.StorageCost, error) {
	result, cost, err := op.requery(ctx, trace.SpanFromContext(ctx), ids, fields)
	if err != nil {
		return nil, segcore.StorageCost{}, err
	}
	return &frame.FieldBatch{Source: frame.FieldsFromRetainedRead, Fields: result.GetFieldsData()}, cost, nil
}

func (op *requeryOperator) requery(ctx context.Context, span trace.Span, ids *schemapb.IDs, outputFields []string) (*milvuspb.QueryResults, segcore.StorageCost, error) {
	var queryParams []*commonpb.KeyValuePair
	if op.binding.CollectionID > 0 {
		queryParams = []*commonpb.KeyValuePair{{Key: CollectionID, Value: strconv.FormatInt(op.binding.CollectionID, 10)}}
	}
	queryReq := &milvuspb.QueryRequest{
		Base: &commonpb.MsgBase{
			MsgType:   commonpb.MsgType_Retrieve,
			Timestamp: op.timestamp,
		},
		DbName:                op.binding.DBName,
		CollectionName:        op.binding.ResolvedCollectionName,
		QueryParams:           queryParams,
		ConsistencyLevel:      op.binding.ConsistencyLevel,
		NotReturnAllMeta:      op.notReturnAllMeta,
		Expr:                  "",
		OutputFields:          outputFields,
		PartitionNames:        op.partitionNames,
		UseDefaultConsistency: false,
		GuaranteeTimestamp:    op.binding.GuaranteeTimestamp,
	}
	plan := planparserv2.CreateRequeryPlan(op.primaryFieldSchema, ids)
	qt := &QueryTask{
		viewQueryClient: viewQueryClientFromNode(op.node),
		queryViewPlans:  op.binding.RetainedPlans,
		baseTask: baseTask{
			MetaCache: op.node.GetMetaCache(),
		},
		ctx:       ctx,
		Condition: NewTaskCondition(ctx),
		RetrieveRequest: &internalpb.RetrieveRequest{
			Base: commonpbutil.NewMsgBase(
				commonpbutil.WithMsgType(commonpb.MsgType_Retrieve),
				commonpbutil.WithSourceID(paramtable.GetNodeID()),
				// Keep the search timestamp (QueryTask.SetTs does not overwrite it) so
				// the requery derives the same guarantee and TTL cutoffs as the search.
				commonpbutil.WithTimeStamp(op.timestamp),
			),
			ReqID:            paramtable.GetNodeID(),
			PartitionIDs:     op.binding.PartitionIDs, // use search partitionIDs
			ConsistencyLevel: op.binding.ConsistencyLevel,
			QueryLabel:       metrics.ReQueryLabel,
		},
		request:      queryReq,
		plan:         plan,
		reQuery:      true,
		node:         op.node,
		internalTask: true,
		ids:          ids,
	}
	qt.BindReadSchema(op.binding.CollectionID, op.readSchema)
	queryRunner, ok := op.node.(taskmodel.QueryRunner)
	if !ok {
		return nil, segcore.StorageCost{}, merr.WrapErrServiceInternalMsg("host node does not implement QueryRunner")
	}
	queryResult, storageCost, err := queryRunner.ExecuteQuery(ctx, qt, span)
	if err != nil {
		return nil, segcore.StorageCost{}, err
	}

	if err := merr.Error(queryResult.GetStatus()); err != nil {
		return nil, segcore.StorageCost{}, err
	}
	return queryResult, storageCost, nil
}

// PickFieldData is also used by SearchByIDs in the Proxy host.
func PickFieldData(ids *schemapb.IDs, pkOffset map[any]int, fields []*schemapb.FieldData, schema *schemapb.CollectionSchema, collectionID int64) ([]*schemapb.FieldData, error) {
	return nodes.PickFieldData(ids, pkOffset, fields, schema, collectionID)
}

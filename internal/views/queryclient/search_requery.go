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

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/internal/util/querymeter"
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/internal/views/queryclient/nodes"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// FieldFetchPlan lists all columns needed after ANN reduction. The selected
// shards and schema belong to the winning scan, not the compiler.
type FieldFetchPlan struct {
	OutputFields []string
	read         frame.RequeryFunc
}

func (t *searchCompiler) requeryOutputFields() ([]string, error) {
	outputFieldNames := typeutil.NewSet(t.translatedOutputFields...)
	if len(t.GetSubReqs()) > 0 && t.rerankMeta != nil {
		outputFieldNames.Insert(t.rerankMeta.GetInputFieldNames()...)
	}
	// Union order_by field names with output fields for requery
	// Use OutputFieldName which is the proper name for requery:
	// - For dynamic fields: the original key (e.g., "age") so QueryNode extracts only that subfield
	// - For regular fields: the field name
	// - For regular JSON fields: the base field name (whole JSON, extracted during sorting)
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

func (t *searchCompiler) fieldFetchPlan() (*FieldFetchPlan, error) {
	fields, err := t.requeryOutputFields()
	if err != nil {
		return nil, err
	}
	return &FieldFetchPlan{OutputFields: fields, read: t.fetchFields}, nil
}

// fetchFields issues a raw read directly against the selected view, never
// resolving the collection again. Its delta is merged once by the search DAG.
func (t *searchCompiler) fetchFields(ctx context.Context, meta frame.ExecutionMeta, ids *schemapb.IDs, fields []string) (*frame.FieldBatch, segcore.StorageCost, error) {
	var zero segcore.StorageCost
	if meta.Plans == nil || meta.Binding == nil {
		return nil, zero, merr.WrapErrServiceInternalMsg("missing retained search plans")
	}
	b := meta.Binding
	pk := t.schema.PkField
	if err := validateIDsType(pk, ids); err != nil {
		return nil, zero, err
	}
	req := &QueryRequest{
		ReadRequest: ReadRequest{
			DBName: b.DBName, CollectionName: b.ResolvedCollectionName,
			Time: TimeSpec{Retained: &meta}, OutputFields: fields, Timezone: t.resolvedTimezoneStr, CollectReadUsage: t.request.CollectReadUsage,
			Wire: WireOptions{Raw: true, NotReturnAllMeta: t.request.Wire.NotReturnAllMeta},
		},
		Purpose: QueryRead, IDs: ids, Limit: typeutil.Unlimited, Username: t.request.Username, IgnoreGrowing: t.request.IgnoreGrowing,
	}
	plan := planparserv2.CreateRequeryPlan(pk, ids)
	plan.GetQuery().Limit = req.Limit
	var projection QueryProjection
	if err := projection.Prepare(req, t.schema, plan); err != nil {
		return nil, zero, err
	}
	retrieve, err := req.retrieveRequest(ctx, b, t.schema, plan, plan.OutputFieldIds, reduce.IReduceNoOrder)
	if err != nil {
		return nil, zero, err
	}
	batch, err := t.client.scanner.ScanRetained(ctx, frame.RetainedScanRequest{
		Binding: b, Plans: meta.Plans, Req: retrieve, Purpose: frame.QueryRetained,
	})
	if err != nil {
		return nil, zero, err
	}
	r, err := nodes.ReduceRetainedRequery(ctx, batch, frame.QueryWireSpec{
		WireSpec:       frame.WireSpec{Timezone: req.Timezone},
		OutputFieldIDs: FilterSystemFields(retrieve.OutputFieldsId), OutputFields: projection.OutputFields,
		CollectionName: req.CollectionName, PrimaryFieldName: pk.GetName(),
	})
	if err != nil {
		return nil, zero, err
	}
	if err = addSearchRead(ctx, r); err != nil {
		return nil, zero, err
	}
	return &frame.FieldBatch{Source: frame.FieldsFromRetainedRead, Fields: r.Result.GetFieldsData()}, r.ScanCost, nil
}

func addSearchRead(ctx context.Context, r *frame.QueryResponse) error {
	if usage := querymeter.SearchUsageFromContext(ctx); usage != nil && r.ReadUsage != nil {
		return usage.AddRead(r.ReadUsage)
	}
	return nil
}

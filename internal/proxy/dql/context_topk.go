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
	"slices"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type contextTopKKey struct{}

// WithContextTopK is internal only. Workers negotiate support via the dedicated RPC. No public query parameter sets it.
func WithContextTopK(ctx context.Context, spec *planpb.ContextTopK) context.Context {
	return context.WithValue(ctx, contextTopKKey{}, spec)
}

func (t *QueryTask) bindContextTopK(spec *planpb.ContextTopK) error {
	ts, _ := t.TraceCtx().Value(querySnapshotKey{}).(uint64)
	q := t.plan.GetQuery()
	if ts == 0 || spec == nil || q == nil || q.GetIsCount() || len(q.GetOrderByFields()) != 0 || len(q.GetAggregates()) != 0 || len(q.GetGroupByFieldIds()) != 0 || t.queryParams.offset != 0 || t.queryParams.isIterator || t.queryParams.calcDistance != nil {
		return merr.WrapErrParameterInvalidMsg("invalid context candidate query")
	}
	ids := append(slices.Clone(spec.GroupFieldIds), spec.SequenceFieldId, spec.PkFieldId)
	for i, id := range ids {
		f, err := t.schema.SchemaHelper.GetFieldFromID(id)
		if err != nil {
			return err
		}
		if !slices.Contains(t.OutputFieldsId, id) || f.GetDataType() != schemapb.DataType_Int64 || f.GetNullable() || f.GetIsPrimaryKey() != (i == len(ids)-1) {
			return merr.WrapErrParameterInvalidMsg("invalid context key field")
		}
	}
	// Only the parsed, authorized expression may determine visibility.
	native := proto.Clone(spec).(*planpb.ContextTopK)
	native.Predicates = q.Predicates
	t.plan.Node = &planpb.PlanNode_ContextTopk{ContextTopk: native}
	t.plan.OutputFieldIds = ids
	t.OutputFieldsId = ids
	return nil
}

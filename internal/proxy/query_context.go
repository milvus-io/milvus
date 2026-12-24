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

package proxy

import (
	"context"
	"strings"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/internal/util/queryutil/neighbors"
	"github.com/milvus-io/milvus/internal/util/schemautil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func (node *Proxy) QueryContext(ctx context.Context, req *milvuspb.QueryContextRequest) (*milvuspb.QueryContextResults, error) {
	result, err := node.queryContext(ctx, req)
	if err != nil {
		if errors.Is(err, neighbors.ErrInvalid) || errors.Is(err, neighbors.ErrLimit) {
			err = merr.WrapErrParameterInvalidMsg("%s", err)
		}
		return &milvuspb.QueryContextResults{Status: merr.Status(err)}, nil
	}
	return result, nil
}

func (node *Proxy) queryContext(ctx context.Context, req *milvuspb.QueryContextRequest) (*milvuspb.QueryContextResults, error) {
	if err := merr.CheckHealthy(node.GetStateCode()); err != nil {
		return nil, err
	}
	if req.GetCollectionName() == "" {
		return nil, merr.WrapErrParameterInvalidMsg("collection_name is required")
	}
	db := req.DbName
	if db == "" {
		db = GetCurDBNameFromContextOrDefault(ctx)
	}
	r := node.neighborReader()
	// Also authorize direct callers and empty input before consulting metadata.
	ctx, err := r.authorize(ctx, &milvuspb.QueryRequest{DbName: db, CollectionName: req.CollectionName, PartitionNames: req.PartitionNames})
	if err != nil {
		return nil, err
	}
	info, err := node.GetMetaCache().GetCollectionInfo(ctx, db, req.CollectionName, 0)
	if err != nil {
		return nil, err
	}
	plan, err := contextPlan(req, info.Schema)
	if err != nil {
		return nil, err
	}
	plan.db = db
	// Pin the identity used for schema validation, including across alias changes.
	plan.collectionID = info.CollID
	if plan.collectionID <= 0 {
		return nil, neighbors.ErrInvalid
	}
	if ids := req.AnchorIds.GetIntId(); ids != nil {
		return contextResponse(ctx, r, plan, req.AnchorIds, ids.Data)
	}
	return contextResponse(ctx, r, plan, req.AnchorIds, req.AnchorIds.GetStrId().Data)
}

func contextPlan(req *milvuspb.QueryContextRequest, schema *schemautil.SchemaInfo) (neighborPlan, error) {
	var p neighborPlan
	if req.ConsistencyLevel == nil || req.GetConsistencyLevel() != commonpb.ConsistencyLevel_Strong {
		return p, merr.WrapErrParameterInvalidMsg("query context requires explicit Strong consistency")
	}
	scope := strings.TrimSpace(req.ScopeFilter)
	if (scope == "") == (!req.AllowUnfiltered) {
		return p, merr.WrapErrParameterInvalidMsg("provide a scope_filter or explicitly allow an unfiltered read")
	}
	if len(req.PartitionBy) == 0 || len(req.OrderBy) < 2 || len(req.OutputFields) == 0 {
		return p, merr.WrapErrParameterInvalidMsg("partition_by, order_by with a final primary key, and output_fields are required")
	}
	pk := schema.PkField
	intIDs := pk.GetDataType() == schemapb.DataType_Int64 && req.AnchorIds.GetIntId() != nil
	stringIDs := pk.GetDataType() == schemapb.DataType_VarChar && req.AnchorIds.GetStrId() != nil
	if !intIDs && !stringIDs {
		return p, merr.WrapErrParameterInvalidMsg("anchor_ids must match the primary key type")
	}
	n := len(req.AnchorIds.GetIntId().GetData()) + len(req.AnchorIds.GetStrId().GetData())
	p = neighborPlan{
		schema:     schema.SchemaHelper,
		collection: req.CollectionName, partitions: req.PartitionNames, primary: pk.Name, partitionBy: req.PartitionBy, scope: scope, bindings: req.ExprTemplateValues, output: req.OutputFields, before: int(req.Before), after: int(req.After), maxScan: 8192,
		limits: neighbors.Limits{MaxAnchors: neighbors.MaxAnchors, MaxPerSide: neighbors.MaxPerSide, MaxOccurrences: neighbors.MaxOccurrences, MaxCandidates: neighbors.MaxOccurrences, MaxBytes: 4 << 20},
	}
	if err := p.limits.CheckRequest(n, p.before, p.after); err != nil {
		return p, err
	}
	seen := make(map[string]bool)
	for i, key := range req.OrderBy {
		if key.GetField() == "" {
			return p, neighbors.ErrInvalid
		}
		if i == len(req.OrderBy)-1 {
			if key.Field != pk.Name || key.Descending {
				return p, merr.WrapErrParameterInvalidMsg("order_by must end with the ascending primary key")
			}
			break
		}
		if key.Field == pk.Name || seen[key.Field] {
			return p, merr.WrapErrParameterInvalidMsg("duplicate order key %q", key.Field)
		}
		seen[key.Field] = true
		p.order = append(p.order, neighborOrder{key.Field, key.Descending})
	}
	for _, name := range req.PartitionBy {
		if seen[name] || name == pk.Name {
			return p, merr.WrapErrParameterInvalidMsg("duplicate or overlapping partition key %q", name)
		}
		seen[name] = true
	}
	for name := range seen {
		field, err := schema.SchemaHelper.GetUserFieldFromName(name)
		if err != nil || field.Nullable || (field.DataType != schemapb.DataType_Int64 && field.DataType != schemapb.DataType_VarChar) {
			return p, merr.WrapErrParameterInvalidMsg("expected a non-null Int64 or VarChar key %q", name)
		}
	}
	outputs := make(map[string]bool)
	for _, name := range p.output {
		field, err := schema.SchemaHelper.GetUserFieldFromName(name)
		if err != nil || outputs[name] || field.GetIsDynamic() {
			return p, merr.WrapErrParameterInvalidMsg("invalid or repeated output field %q", name)
		}
		outputs[name] = true
	}
	for name, v := range p.bindings {
		if v == nil || v.Val == nil || name == "neighborIDs" || strings.HasPrefix(name, "neighbor_") || scope == "" {
			return p, merr.WrapErrParameterInvalidMsg("invalid or reserved scope binding %q", name)
		}
	}
	if scope != "" {
		if _, err := planparserv2.CreateRetrievePlan(schema.SchemaHelper, scope, p.bindings); err != nil {
			return p, merr.WrapErrParameterInvalidMsg("invalid scope_filter: %s", err)
		}
	}
	return p, nil
}

func contextResponse[ID int64 | string](ctx context.Context, r neighborReader, p neighborPlan, anchors *schemapb.IDs, ids []ID) (*milvuspb.QueryContextResults, error) {
	out := &milvuspb.QueryContextResults{Status: merr.Success(), AnchorIds: anchors}
	if len(ids) == 0 {
		return out, ctx.Err()
	}
	offsets := func(indices []int) []uint32 {
		v := make([]uint32, len(indices))
		for i, j := range indices {
			v[i] = uint32(j)
		}
		return v
	}
	batch, err := readNeighbors(ctx, r, p, ids)
	if err != nil {
		return nil, err
	}
	out.FieldsData = batch.projection.FieldsData
	out.SessionTs = batch.projection.SessionTs
	out.Windows = make([]*milvuspb.ContextWindow, len(batch.Slots))
	for i, slot := range batch.Slots {
		out.Windows[i] = &milvuspb.ContextWindow{Found: slot.Found, Before: offsets(slot.Before), After: offsets(slot.After)}
	}
	if proto.Size(out) > p.limits.MaxBytes {
		return nil, neighbors.ErrLimit
	}
	return out, nil
}

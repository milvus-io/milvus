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
	"slices"
	"strings"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/agg"
	"github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/internal/util/function/chain"
	"github.com/milvus-io/milvus/internal/util/schemautil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// QueryProjection is compiled once per read schema. A scan may need fields
// in addition to the columns requested by the caller (PK, timestamp, vectors).
type QueryProjection struct {
	Fields        []string
	OutputFields  []string
	DynamicFields []string
	Aggregates    []agg.AggregateBase
	OutputMap     *agg.AggregationFieldMap
	PostProcess   *chain.QueryPostProcessPlan
}

// Prepare resolves the projection for both standalone reads and the remaining
// legacy Search requery. It updates only the attempt's private plan.
func (p *QueryProjection) Prepare(req *QueryRequest, schema *schemautil.SchemaInfo, plan *planpb.PlanNode) error {
	var err error
	p.Fields, p.OutputFields, p.DynamicFields, p.Aggregates, _, err = TranslateOutputFields(req.OutputFields, schema, false)
	if observe := req.Observer.OnProjection; observe != nil {
		observe(schema, p.DynamicFields, p.Fields, p.Aggregates)
	}
	if err != nil {
		return err
	}

	query := plan.GetQuery()
	query.Aggregates = agg.AggregatesToPB(p.Aggregates)
	query.GroupByFieldIds, err = translateGroupByFieldIds(req.GroupBy, schema.CollectionSchema)
	if err != nil {
		return err
	}
	if err := validateOrderByFieldsWithGroupBy(req.OrderBy, req.GroupBy, p.Aggregates); err != nil {
		return err
	}
	query.OrderByFields, err = TranslateOrderByFields(req.OrderBy, query.GroupByFieldIds, schema.CollectionSchema)
	if err != nil {
		return err
	}
	if agg.HasPercentile(query.Aggregates) {
		if err := p.preparePercentiles(query, req.Iterator != nil); err != nil {
			return err
		}
	}

	if len(query.GroupByFieldIds) > 0 || len(query.Aggregates) > 0 {
		plan.OutputFieldIds = []int64{}
		p.OutputMap, err = agg.NewAggregationFieldMap(req.OutputFields, req.GroupBy, p.Aggregates)
		if err != nil {
			return err
		}
	} else {
		ids, err := TranslateToOutputFieldIDs(p.Fields, schema.CollectionSchema)
		if err != nil {
			return err
		}
		plan.OutputFieldIds = append(ids, common.TimeStampField)
		plan.DynamicFields = p.DynamicFields
	}
	return p.PrepareFunctionChains(req, schema, plan)
}

func (p *QueryProjection) preparePercentiles(query *planpb.QueryPlanNode, isIterator bool) error {
	bucketOverrides := make(map[int64]uint32)
	for _, aggregate := range p.Aggregates {
		percentile, ok := aggregate.(*agg.PercentileAggregate)
		if !ok || percentile.Buckets == 0 {
			continue
		}
		if previous := bucketOverrides[percentile.FieldID()]; previous != 0 && previous != percentile.Buckets {
			return merr.WrapErrParameterInvalidMsg("percentile expressions on the same field must use the same bucket count (got %d and %d at %s)", previous, percentile.Buckets, percentile.OriginalName())
		}
		bucketOverrides[percentile.FieldID()] = percentile.Buckets
	}
	defaultBuckets := paramtable.Get().CommonCfg.PercentileBuckets.GetAsInt()
	for _, a := range query.Aggregates {
		if a.Op != planpb.AggregateOp_percentile {
			continue
		}
		buckets := bucketOverrides[a.GetFieldId()]
		if buckets == 0 {
			if defaultBuckets < 1 || defaultBuckets > planparserv2.MaxPercentileBuckets {
				return merr.WrapErrServiceInternalMsg("configured percentile bucket count must be between 1 and %d", planparserv2.MaxPercentileBuckets)
			}
			buckets = uint32(defaultBuckets)
		}
		a.Percentile = &planpb.PercentileScan{Buckets: buckets}
	}
	if query.GetPredicates().GetRandomSampleExpr() != nil && agg.HasExactPercentile(p.Aggregates) {
		return merr.WrapErrParameterInvalidMsg("random_sample is not supported with exact percentile")
	}

	if isIterator {
		return merr.WrapErrParameterInvalidMsg("percentile is not supported by Query iterator")
	}
	return nil
}

func (p *QueryProjection) hasCountStar() bool {
	for _, agg := range p.Aggregates {
		if agg.Name() == "count" && agg.FieldID() == 0 {
			return true
		}
	}
	return false
}

func (p *QueryProjection) postProcessProjection() chain.RetrieveProjection {
	return chain.RetrieveProjection{
		HasDynamic:    slices.Contains(p.Fields, common.MetaFieldName),
		DynamicFields: p.DynamicFields,
	}
}

// PrepareFunctionChains routes QueryScan to QueryNode and prepares
// PostProcess locally. QueryScan operator semantics remain owned by QueryNode.
// Neither the request nor the output projection is modified here.
func (p *QueryProjection) PrepareFunctionChains(req *QueryRequest, schema *schemautil.SchemaInfo, plan *planpb.PlanNode) error {
	if req.PostProcess == nil || len(req.PostProcess.FunctionChains) == 0 {
		return nil
	}
	query := plan.GetQuery()
	if query.GetIsCount() || len(query.GetAggregates()) > 0 || len(query.GetGroupByFieldIds()) > 0 ||
		len(query.GetOrderByFields()) > 0 || req.Iterator != nil || req.CalcDistance != nil {
		return merr.WrapErrParameterInvalidMsg("Query chains do not support count, aggregation, group-by, order-by, iterator or calc_distance")
	}
	chains := req.PostProcess.FunctionChains
	seen := make(map[schemapb.FunctionChainStage]struct{}, len(chains))
	exportingNames := make(map[string]struct{}, len(chains))
	exportedColumns := make(map[string]schemapb.FunctionChainStage)
	forwarded := make([]*schemapb.FunctionChain, 0, len(chains))
	var postProcessPlan *chain.QueryPostProcessPlan
	for i, pb := range chains {
		if pb == nil {
			return merr.WrapErrParameterInvalidMsg("query function chain[%d] is nil", i)
		}
		stage := pb.GetStage()
		if stage != schemapb.FunctionChainStage_FunctionChainStageQueryScan &&
			stage != schemapb.FunctionChainStage_FunctionChainStagePostProcess {
			return merr.WrapErrParameterInvalidMsg("function chain stage %s is not supported in Query", stage.String())
		}
		if _, exists := seen[stage]; exists {
			return merr.WrapErrParameterInvalidMsg("query function chain stage %s appears more than once", stage.String())
		}
		seen[stage] = struct{}{}
		if len(pb.GetOps()) == 0 {
			return merr.WrapErrParameterInvalidMsg("query function chain[%d] must contain at least one op", i)
		}
		if len(pb.GetOutputColumns()) > 0 {
			name := strings.TrimSpace(pb.GetName())
			if _, exists := exportingNames[name]; exists {
				return merr.WrapErrParameterInvalidMsg("duplicate exporting query function chain name %q", name)
			}
			exportingNames[name] = struct{}{}
			// Each stage validates its own exports. Cross-stage conflicts must
			// fail before execution, even when the result page is empty.
			for _, column := range pb.GetOutputColumns() {
				if prior, ok := exportedColumns[column]; ok && prior != stage {
					return merr.WrapErrParameterInvalidMsg("duplicate output column %q across QueryScan and PostProcess", column)
				}
				exportedColumns[column] = stage
			}
		}
		switch stage {
		case schemapb.FunctionChainStage_FunctionChainStageQueryScan:
			forwarded = append(forwarded, proto.Clone(pb).(*schemapb.FunctionChain))
		case schemapb.FunctionChainStage_FunctionChainStagePostProcess:
			var err error
			postProcessPlan, err = chain.PrepareQueryPostProcessChain(pb, schema.CollectionSchema, p.postProcessProjection())
			if err != nil {
				return merr.Wrapf(err, "query function chain[%d]", i)
			}
		}
	}
	plan.QuerynodeFunctionChains = forwarded
	p.PostProcess = postProcessPlan
	return nil
}

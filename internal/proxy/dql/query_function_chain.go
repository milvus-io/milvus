// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package dql

import (
	"slices"
	"strings"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/function/chain"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func (t *QueryTask) postProcessProjection() chain.RetrieveProjection {
	return chain.RetrieveProjection{
		HasDynamic:    slices.Contains(t.translatedOutputFields, common.MetaFieldName),
		DynamicFields: t.userDynamicFields,
	}
}

// prepareQueryFunctionChains routes QueryScan to QueryNode and prepares
// PostProcess locally. QueryScan operator semantics remain owned by QueryNode.
// Neither the request nor the output projection is modified here.
func (t *QueryTask) prepareQueryFunctionChains() error {
	if len(t.request.GetFunctionChains()) == 0 {
		return nil
	}
	if t.plan.GetQuery() == nil || t.schema == nil || t.queryParams == nil {
		return merr.WrapErrServiceInternalMsg("Query chain preparation requires a query plan, schema and query params")
	}
	query := t.plan.GetQuery()
	if query.GetIsCount() || len(query.GetAggregates()) > 0 || len(query.GetGroupByFieldIds()) > 0 ||
		len(query.GetOrderByFields()) > 0 || t.queryParams.isIterator || t.queryParams.calcDistance != nil {
		return merr.WrapErrParameterInvalidMsg("Query chains do not support count, aggregation, group-by, order-by, iterator or calc_distance")
	}
	chains := t.request.GetFunctionChains()
	if typeutil.IsExternalCollectionNoRawDataMode(t.schema.CollectionSchema) {
		if err := validateNoRawDataFunctionChains(chains, t.schema.CollectionSchema); err != nil {
			return err
		}
	}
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
			postProcessPlan, err = chain.PrepareQueryPostProcessChain(pb, t.schema.CollectionSchema, t.postProcessProjection())
			if err != nil {
				return merr.Wrapf(err, "query function chain[%d]", i)
			}
		}
	}
	t.plan.QuerynodeFunctionChains = forwarded
	t.postProcessPlan = postProcessPlan
	return nil
}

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
	"slices"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/internal/views/queryclient/plan"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Plan-only requests stop after compilation. No execution callbacks, TSO
// allocation, preflight query, or model initialization are needed.
func (request *SearchRequest) validateSearch(planOnly bool) error {
	if request.Time.hasRetainedPlans() {
		return merr.WrapErrServiceInternalMsg("search cannot consume retained query plans")
	}
	if planOnly {
		if len(request.SubRequests) > 0 {
			return merr.WrapErrParameterInvalidMsg("explain does not support hybrid search")
		}
		if ids := request.IDs; ids != nil && typeutil.GetSizeOfIDs(ids) > 0 {
			return merr.WrapErrParameterInvalidMsg("explain does not support search by primary key, pass query vectors instead")
		}
		if request.Highlight != nil && request.Highlight.Type == commonpb.HighlightType_Semantic {
			return merr.WrapErrParameterInvalidMsg("explain does not support semantic highlighting")
		}
	} else if len(request.SubRequests) > 0 && typeutil.GetSizeOfIDs(request.IDs) > 0 {
		return merr.WrapErrParameterInvalidMsg("search by IDs is not supported for hybrid search")
	}
	return nil
}

func (c *viewQueryClient) ExplainSearch(ctx context.Context, request *SearchRequest) (*planparserv2.PlanExplanation, error) {
	if err := request.validateSearch(true); err != nil {
		return nil, err
	}
	// A local timestamp supplies the collection TTL clock.
	req := *request
	req.Time.BeginTs = tsoutil.ComposeTS(time.Now().UnixMilli(), 0)
	req.Observer = SearchObserver{}
	b, err := c.resolveReadBinding(ctx, readSpec{ReadRequest: &req.ReadRequest, kind: searchRead}, nil)
	if err != nil {
		return nil, err
	}
	b, opt := b.forPlan(ctx)
	t, err := c.prepareSearch(ctx, b, &req)
	if err != nil {
		return nil, err
	}
	logical, err := t.logicalSearch(b, &plan.LowerEnv{})
	if err != nil {
		return nil, err
	}
	optimized, err := plan.Optimize(logical, opt)
	if err != nil {
		return nil, err
	}
	for _, node := range optimized.Nodes {
		if scan, ok := node.(*plan.LogicalVectorScan); ok {
			if err := t.encodePlans(scan.ScanOutputCols); err != nil {
				return nil, err
			}
			return t.explainPreparedPlan()
		}
	}
	return nil, merr.WrapErrServiceInternalMsg("missing vector scan in search plan")
}

func (t *searchCompiler) explainPreparedPlan() (*planparserv2.PlanExplanation, error) {
	plan := &planpb.PlanNode{}
	if err := proto.Unmarshal(t.SerializedExprPlan, plan); err != nil {
		return nil, merr.WrapErrServiceInternalErr(err, "decode the serialized search plan")
	}
	// The ordinary projection is collected from sets. Sort the decoded copy
	// for display. A requery plan carries the reranker's input order.
	if !t.needRequery {
		slices.Sort(plan.OutputFieldIds)
		slices.Sort(plan.DynamicFields)
	}
	// nil options: the caller supplied the template values, so nothing needs
	// redacting, and candidate indexes would need the index descriptions.
	return planparserv2.ExplainPlan(plan, t.schema.SchemaHelper, nil)
}

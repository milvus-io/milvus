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

package frontend

import (
	"slices"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func (t *SearchPlan) Explain() (*planparserv2.PlanExplanation, error) {
	plan := &planpb.PlanNode{}
	if err := proto.Unmarshal(t.SerializedExprPlan, plan); err != nil {
		return nil, merr.WrapErrServiceInternalErr(err, "decode the plan PreExecute serialized")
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

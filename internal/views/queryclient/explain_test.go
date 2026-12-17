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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

func TestExplainPreparedPlanFieldOrder(t *testing.T) {
	plan := &planpb.PlanNode{
		Node:           &planpb.PlanNode_VectorAnns{VectorAnns: &planpb.VectorANNS{}},
		OutputFieldIds: []int64{102, 101},
		DynamicFields:  []string{"year", "author"},
	}
	raw, err := proto.Marshal(plan)
	require.NoError(t, err)
	task := &searchCompiler{SearchRequest: &internalpb.SearchRequest{SerializedExprPlan: raw}, schema: &schemaInfo{}}
	out, err := task.explainPreparedPlan()
	require.NoError(t, err)
	assert.Equal(t, []planparserv2.FieldRef{{ID: 101}, {ID: 102}}, out.OutputFields)
	assert.Equal(t, []string{"author", "year"}, out.DynamicFields)

	task.needRequery = true
	out, err = task.explainPreparedPlan()
	require.NoError(t, err)
	assert.Equal(t, []planparserv2.FieldRef{{ID: 102}, {ID: 101}}, out.OutputFields)
}

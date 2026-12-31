// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package initcore

import (
	"testing"

	"github.com/milvus-io/milvus/internal/util/sessionutil/labels"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestLoadCPUCgroupPolicyRole(t *testing.T) {
	label := labels.NewServerLabel(typeutil.QueryNodeRole, labels.LabelStreamingNodeEmbeddedQueryNode)
	t.Setenv(label, "1")
	if useQueryNodeLoadCPUCgroupPolicy(typeutil.MixtureRole, true) {
		t.Fatal("embedded QueryNode should skip CPU cgroup policy")
	}
	t.Setenv(label, "")
	for _, tc := range []struct {
		role        string
		local, want bool
	}{
		{typeutil.StreamingNodeRole, true, false},
		{typeutil.StreamingNodeRole, false, false},
		{typeutil.MixtureRole, false, false},
		{typeutil.MixtureRole, true, true},
		{typeutil.QueryNodeRole, true, true},
		{typeutil.StandaloneRole, true, true},
	} {
		if got := useQueryNodeLoadCPUCgroupPolicy(tc.role, tc.local); got != tc.want {
			t.Errorf("role %s local QueryNode %v got %v, want %v", tc.role, tc.local, got, tc.want)
		}
	}
}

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

package planutil

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

func TestColumnPathIdentity(t *testing.T) {
	key := func(s string) *planpb.PathStep {
		return &planpb.PathStep{Selector: &planpb.PathStep_ObjectKey{ObjectKey: s}}
	}
	idx := func(n int64) *planpb.PathStep {
		return &planpb.PathStep{Selector: &planpb.PathStep_ArrayIndex{ArrayIndex: n}}
	}
	typed := func(steps ...*planpb.PathStep) *planpb.ColumnInfo {
		return &planpb.ColumnInfo{FieldId: 101, AccessPath: &planpb.AccessPath{Steps: steps}}
	}
	cols := []*planpb.ColumnInfo{
		{FieldId: 101, NestedPath: []string{"a", "1"}},
		typed(key("a"), key("1")), typed(key("a"), idx(1)),
		typed(key("a][b")), typed(key("a"), key("b")),
		typed(key("")), typed(idx(0)),
	}
	seen := map[string]bool{}
	for _, c := range cols {
		k := ColumnPathKey(c)
		require.False(t, seen[k])
		seen[k] = true
		require.True(t, HasNestedAccess(c))
		clone := CloneColumnInfo(c)
		require.Equal(t, k, ColumnPathKey(clone))
		if clone.AccessPath != nil {
			clone.AccessPath.Steps[0] = key("changed")
			require.Equal(t, k, ColumnPathKey(c))
		}
	}
	for _, c := range []*planpb.ColumnInfo{typed(key("a"), key("b")), typed(key("01")), typed(key("-1")), typed(key("+1"))} {
		_, ok := LegacyIndexPath(c)
		require.True(t, ok)
	}
	for _, c := range []*planpb.ColumnInfo{typed(key("0")), typed(key("999999999999999999999999")), typed(idx(0)), typed(key("")), typed(key("a"), key(""))} {
		_, ok := LegacyIndexPath(c)
		require.False(t, ok)
	}
}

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

package milvusclient

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/client/v3/entity"
	"github.com/milvus-io/milvus/client/v3/membership/valueset"
)

func TestNewValueSetBlob(t *testing.T) {
	ints, err := valueset.BuildSigned([]int64{-1, 0, 42})
	require.NoError(t, err)
	strs, err := valueset.BuildString([]string{"a", "b"})
	require.NoError(t, err)

	for _, tc := range []struct {
		members any
		want    []byte
	}{
		{[]int{42, -1, 0, 42}, ints},
		{[]int8{42, -1, 0}, ints},
		{[]int16{42, -1, 0}, ints},
		{[]int32{42, -1, 0}, ints},
		{[]int64{42, -1, 0}, ints},
		{[]string{"b", "a", "b"}, strs},
	} {
		blob, err := NewValueSetBlob(tc.members)
		require.NoError(t, err, "%T", tc.members)
		require.Equal(t, ValueSetBlob(tc.want), blob, "%T", tc.members)
	}

	for _, members := range []any{nil, []uint64{1}, []float64{1}, []bool{true}, []any{"a"}, "a", 1} {
		_, err := NewValueSetBlob(members)
		require.Error(t, err, "%T", members)
	}
}

func TestValueSetBlobTravelsAsBytes(t *testing.T) {
	blob, err := NewValueSetBlob([]string{"b", "a"})
	require.NoError(t, err)
	const filter = "membership_match(doc_id, {ids}, type=value_set)"

	search, err := NewSearchOption("chunks", 10, []entity.Vector{entity.FloatVector{1}}).
		WithFilter(filter).WithTemplateParam("ids", blob).Request()
	require.NoError(t, err)
	query, err := NewQueryOption("chunks").WithFilter(filter).WithTemplateParam("ids", blob).Request()
	require.NoError(t, err)
	del, err := NewDeleteOption("chunks").WithExpr(filter).WithTemplateParam("ids", blob).Request()
	require.NoError(t, err)

	for name, values := range map[string]map[string]*schemapb.TemplateValue{
		"search": search.GetExprTemplateValues(),
		"query":  query.GetExprTemplateValues(),
		"delete": del.GetExprTemplateValues(),
	} {
		require.Equal(t, []byte(blob), values["ids"].GetBytesVal(), name)
	}
}

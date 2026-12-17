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

package orderby

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestOrderByRebind(t *testing.T) {
	raw := []string{"  ", "points:desc:nulls_last", "id:ASC:nulls_first"}
	specs, err := ParseFieldSpecs(raw)
	require.NoError(t, err)
	require.Equal(t, []FieldSpec{{Name: "points", Descending: true}, {Name: "id", NullsFirst: true}}, specs)
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 101, Name: "points", DataType: schemapb.DataType_Float},
		{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
	}}
	first, err := ParseOrderByFields(raw, schema)
	require.NoError(t, err)
	for _, invalid := range []string{"points:up", "points:desc:nulls_top", "missing"} {
		_, err := ParseOrderByFields([]string{invalid}, schema)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
	}
	schema.Fields[0].FieldID = 102
	next, err := BindFieldSpecs(specs, schema)
	require.NoError(t, err)
	require.EqualValues(t, 101, first[0].FieldID)
	require.EqualValues(t, 102, next[0].FieldID)
	require.False(t, next[0].Ascending)
	require.False(t, next[0].NullsFirst)
	require.True(t, next[1].NullsFirst)
	schema.Fields[0].DataType = schemapb.DataType_JSON
	_, err = BindFieldSpecs(specs, schema)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
}

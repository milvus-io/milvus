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
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func pathTestSchema() *schemapb.CollectionSchema {
	return &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "meta", DataType: schemapb.DataType_JSON},
	}}
}

func metaColumn(path ...string) *planpb.ColumnInfo {
	return &planpb.ColumnInfo{FieldId: 101, DataType: schemapb.DataType_JSON, NestedPath: path}
}

func TestIndexUnquoted(t *testing.T) {
	for _, tc := range []struct {
		value, chars string
		want         int
	}{
		{"", ":", -1},
		{"a:b", ":", 1},
		{`m["a:b"]:desc`, ":", 8},
		{`m['a:b']:desc`, ":", 8},
		{`m["it's:"]:desc`, ":", 10},
		{`m["a\":"]:desc`, ":", 9},
		{`m["a\\"]:desc`, ":", 8},
		{`m["中:"]:desc`, ":", 9},
		{`m["("]`, "(", -1},
		{`a,b(c)`, "()", 3},
	} {
		got, err := IndexUnquoted(tc.value, tc.chars)
		require.NoError(t, err, tc.value)
		require.Equal(t, tc.want, got, tc.value)
	}
	for _, value := range []string{`m["a`, `m['a"]`, `m["a\"]`, `m["a\`} {
		_, err := IndexUnquoted(value, ":")
		require.ErrorIs(t, err, merr.ErrParameterInvalid, value)
	}
	// Later text cannot invalidate a separator that was already found.
	got, err := IndexUnquoted(`a:"`, ":")
	require.NoError(t, err)
	require.Equal(t, 1, got)
}

func TestParseOrderByFieldsWithPaths(t *testing.T) {
	var resolved []string
	resolve := func(name string) (*planpb.ColumnInfo, error) {
		resolved = append(resolved, name)
		switch name {
		case `meta["a:b"]`:
			return metaColumn("a:b"), nil
		case `meta["c"]`:
			return metaColumn("c"), nil
		case `meta["%d"]`:
			return nil, merr.WrapErrParameterInvalidMsg("bad path %s", name)
		default:
			return nil, nil
		}
	}

	fields, err := ParseOrderByFieldsWithPaths(
		[]string{` meta["a:b"] : desc `, "pk", `meta["c"]:asc:nulls_first`, `meta["c"]:desc:nulls_last`}, pathTestSchema(), resolve)
	require.NoError(t, err)
	require.Len(t, fields, 4)
	require.Equal(t, []string{`meta["a:b"]`, `meta["c"]`, `meta["c"]`}, resolved, "schema fields are not resolved as paths")

	seen := make(map[int64]struct{})
	for i, want := range []struct {
		source                *planpb.ColumnInfo
		ascending, nullsFirst bool
	}{
		{metaColumn("a:b"), false, true},
		{nil, true, false},
		{metaColumn("c"), true, true},
		{metaColumn("c"), false, false},
	} {
		require.Equal(t, want.ascending, fields[i].Ascending, i)
		require.Equal(t, want.nullsFirst, fields[i].NullsFirst, i)
		require.Equal(t, want.source.GetNestedPath(), fields[i].SourceColumn.GetNestedPath(), i)
		if want.source == nil {
			require.EqualValues(t, 100, fields[i].FieldID)
			continue
		}
		require.Equal(t, schemapb.DataType_VarChar, fields[i].DataType)
		require.LessOrEqual(t, fields[i].FieldID, common.OrderByPathFieldIDBase)
		require.NotContains(t, seen, fields[i].FieldID, "every path needs its own column")
		seen[fields[i].FieldID] = struct{}{}
	}

	for spec, message := range map[string]string{
		"meta":                           "sort by a path in it",
		"unknown":                        "does not exist in collection schema",
		":desc":                          "does not exist in collection schema",
		`meta["%d"]`:                     `bad path meta["%d"]`,
		`meta["c"]:up`:                   "invalid order direction",
		`meta["c"]:asc:nulls`:            "invalid null ordering",
		`meta["c"]:asc:nulls_first:more`: "too many ORDER BY options",
		`meta["c:asc`:                    "unclosed quote",
	} {
		_, err := ParseOrderByFieldsWithPaths([]string{spec}, pathTestSchema(), resolve)
		require.ErrorIs(t, err, merr.ErrParameterInvalid, spec)
		require.ErrorContains(t, err, message, spec)
	}

	// Without a resolver, as for grouped queries, a path is an unknown field.
	_, err = ParseOrderByFields([]string{`meta["c"]`}, pathTestSchema())
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
}

func TestConvertFromPlanOrderByPath(t *testing.T) {
	schema := pathTestSchema()
	id := common.OrderByPathFieldIDBase - 1
	fields, err := ConvertFromPlanOrderByFields([]*planpb.OrderByField{
		{FieldId: 100, Ascending: true},
		{FieldId: id, NullsFirst: true, JsonPath: metaColumn("a", "0")},
	}, schema)
	require.NoError(t, err)
	require.Len(t, fields, 2)
	require.Equal(t, "pk", fields[0].FieldName)
	require.Equal(t, schemapb.DataType_Int64, fields[0].DataType)
	require.Equal(t, id, fields[1].FieldID)
	require.Equal(t, `meta["a"]["0"]`, fields[1].FieldName)
	require.Equal(t, schemapb.DataType_VarChar, fields[1].DataType)
	require.False(t, fields[1].Ascending)
	require.True(t, fields[1].NullsFirst)

	for name, field := range map[string]*planpb.OrderByField{
		"schema field ID":  {FieldId: 101, JsonPath: metaColumn("a")},
		"unreserved ID":    {FieldId: -1, JsonPath: metaColumn("a")},
		"whole document":   {FieldId: id, JsonPath: metaColumn()},
		"not a JSON field": {FieldId: id, JsonPath: &planpb.ColumnInfo{FieldId: 100, NestedPath: []string{"a"}}},
	} {
		_, err := ConvertFromPlanOrderByFields([]*planpb.OrderByField{field}, schema)
		require.ErrorIs(t, err, merr.ErrServiceInternal, name)
	}

	// A node that does not know json_path sees only the reserved ID. It
	// must fail instead of sorting by something else.
	_, err = ConvertFromPlanOrderByFields([]*planpb.OrderByField{{FieldId: id}}, schema)
	require.Error(t, err)
	_, err = ConvertFromPlanOrderByFields([]*planpb.OrderByField{
		{FieldId: id, JsonPath: &planpb.ColumnInfo{FieldId: 999, NestedPath: []string{"a"}}},
	}, schema)
	require.ErrorContains(t, err, "999")
}

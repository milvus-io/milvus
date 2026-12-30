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

package planparserv2

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/planutil"
)

func TestTypedJSONPathParsing(t *testing.T) {
	schema := newTestSchemaHelper(t)
	visitor := NewParserVisitor(schema, &ParserVisitorArgs{typedJSONPaths: true})
	for _, tc := range []struct{ text, suffix string }{
		{`JSONField["a"][1]`, `["a"][1]`},
		{`JSONField["a"]["1"]`, `["a"]["1"]`},
		{`JSONField["a][b"]`, `["a][b"]`},
		{`JSONField[u8"a][b"][1]`, `["a][b"][1]`},
		{`JSONField["a\"b"]["\\"]["\u0061"]`, `["a\\\"b"]["\\\\"]["a"]`},
		{`JSONField[r"\u0061"][R'\"']`, `["\\u0061"]["\\\""]`},
		{`JSONField[u8"a"][U'b'][L"c"]`, `["a"]["b"]["c"]`},
		{`JSONField[9223372036854775807]`, `[9223372036854775807]`},
		{`dynamic_key[0]`, `["dynamic_key"][0]`},
	} {
		t.Run(tc.text, func(t *testing.T) {
			col, err := visitor.getColumnInfoFromJSONIdentifier(tc.text)
			require.NoError(t, err)
			require.Empty(t, col.GetNestedPath())
			require.Equal(t, tc.suffix, planutil.PathSuffix(col))
			data, err := proto.Marshal(col)
			require.NoError(t, err)
			decoded := &planpb.ColumnInfo{}
			require.NoError(t, proto.Unmarshal(data, decoded))
			require.True(t, proto.Equal(col, decoded))
		})
	}
	_, err := visitor.getColumnInfoFromJSONIdentifier(`JSONField[9223372036854775808]`)
	require.Error(t, err)
	array, err := visitor.getColumnInfoFromJSONIdentifier(`ArrayField[0]`)
	require.NoError(t, err)
	require.Nil(t, array.GetAccessPath())
	require.Equal(t, []string{"0"}, array.GetNestedPath())
}

func TestTypedJSONPathVisitorAndRewriter(t *testing.T) {
	schema := newTestSchemaHelper(t)
	args := &ParserVisitorArgs{typedJSONPaths: true}
	parse := func(s string) *planpb.Expr {
		e, err := parseExprInner(schema, s, nil, args)
		require.NoError(t, err, s)
		return e
	}
	a := parse(`JSONField["a"][1] == 10`)
	b := parse(`JSONField["a"]["1"] == 10`)
	require.False(t, CheckPredicatesIdentical(a, b))
	legacy, err := ParseExpr(schema, `JSONField["a"][1] == 10`, nil)
	require.NoError(t, err)
	require.False(t, CheckPredicatesIdentical(a, legacy))
	for _, text := range []string{
		`JSONField["a"][1] == 10 || JSONField["a"]["1"] == 20`,
		`JSONField["a"][1] > 1 && JSONField["a"]["1"] < 10`,
		`JSONField["a"] == 1 && JSONField["b"] == 2`,
	} {
		e := parse(text)
		require.NotNil(t, e.GetBinaryExpr(), text)
		require.False(t, CheckPredicatesIdentical(e.GetBinaryExpr().GetLeft(), e.GetBinaryExpr().GetRight()))
	}
	for _, text := range []string{
		`exists JSONField["a"][1]`,
		`JSONField["a"][1] is not null`,
		`JSONField["a"][1] is null`,
		`JSONField["a"][1] + 1 == 5`,
		`json_contains(JSONField["a"][1], 3)`,
		`JSONField["a"][1] in [1,2]`,
		`JSONField["a"][1] like "x%"`,
	} {
		e := parse(text)
		data, err := proto.Marshal(e)
		require.NoError(t, err)
		decoded := &planpb.Expr{}
		require.NoError(t, proto.Unmarshal(data, decoded))
		require.True(t, proto.Equal(e, decoded))
	}
	require.NotNil(t, parse(`exists JSONField["a"][1]`).GetExistsExpr().GetInfo().GetAccessPath())
	require.NotNil(t, parse(`JSONField["a"][1] is null`).GetUnaryExpr().GetChild().GetExistsExpr().GetInfo().GetAccessPath())
	require.Nil(t, parse(`JSONField is null`).GetNullExpr().GetColumnInfo().GetAccessPath())
	require.NotNil(t, parse(`dynamic_key == 1`).GetUnaryRangeExpr().GetColumnInfo().GetAccessPath())
	col := a.GetUnaryRangeExpr().GetColumnInfo()
	require.Error(t, checkBloomMatchField(col, "JSONField", "bloom_match"))
	for _, text := range []string{`JSONField[-1] == 1`, `JSONField[+1] == 1`, `JSONField[01] == 1`, `JSONField[""] == 1`} {
		_, err := parseExprInner(schema, text, nil, args)
		require.Error(t, err)
	}
	template := map[string]*schemapb.TemplateValue{"x": {Val: &schemapb.TemplateValue_Int64Val{Int64Val: 10}}}
	e, err := parseExprInner(schema, `JSONField["a"][1] == {x}`, template, args)
	require.NoError(t, err)
	require.True(t, CheckPredicatesIdentical(a, e))
}

func TestTypedJSONPathExplain(t *testing.T) {
	schema := newTestSchemaHelper(t)
	for _, text := range []string{`JSONField["a"][1] == 7`, `JSONField["a"]["1"] == 7`, `JSONField["a"]["b"] == 7`} {
		e, err := parseExprInner(schema, text, nil, &ParserVisitorArgs{typedJSONPaths: true})
		require.NoError(t, err)
		col := e.GetUnaryRangeExpr().GetColumnInfo()
		explain := &explainer{schema: schema, opts: ExplainOptions{FieldIndexes: map[int64][]IndexCandidate{
			col.GetFieldId(): {{Name: "json", NestedPath: nil}},
		}}}
		ref := explain.column(col)
		require.Equal(t, "JSONField"+planutil.PathSuffix(col), fieldLabel(*ref))
		_, safe := planutil.LegacyIndexPath(col)
		require.Equal(t, safe, len(ref.CandidateIndexes) != 0)
	}
}

func TestTypedJSONPathKeepsLegacyKeyDecoding(t *testing.T) {
	schema := newTestSchemaHelper(t)
	legacy := NewParserVisitor(schema, &ParserVisitorArgs{})
	typed := NewParserVisitor(schema, &ParserVisitorArgs{typedJSONPaths: true})
	for _, text := range []string{`JSONField["a\"b"]`, `JSONField["\\"]`, `JSONField["\u0061"]`, `JSONField[r"\u0061"]`} {
		old, err := legacy.getColumnInfoFromJSONIdentifier(text)
		require.NoError(t, err)
		current, err := typed.getColumnInfoFromJSONIdentifier(text)
		require.NoError(t, err)
		require.Equal(t, old.GetNestedPath()[0], current.GetAccessPath().GetSteps()[0].GetObjectKey())
	}
}

func TestTypedJSONPathRejectsInvalidSuffix(t *testing.T) {
	for _, suffix := range []string{"", "[01]", "[+1]", "[ 1]", "[1 ]", "[-1]", "[]", "[9223372036854775808]"} {
		t.Run(suffix, func(t *testing.T) {
			path, err := parseTypedJSONPath(suffix)
			require.Nil(t, path)
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
		})
	}
	for _, suffix := range []string{"[0]", "[1]", "[9223372036854775807]"} {
		path, err := parseTypedJSONPath(suffix)
		require.NoError(t, err)
		require.Len(t, path.Steps, 1)
	}
}

func TestTypedJSONPathDynamicMembershipName(t *testing.T) {
	schema := newTestSchemaHelper(t)
	visitor := NewParserVisitor(schema, &ParserVisitorArgs{typedJSONPaths: true})
	context := &fillExpressionContext{schema: schema}
	for _, text := range []string{`foo[0]`, `foo["bar"][0]`, `JSONField["foo"][0]`} {
		col, err := visitor.getColumnInfoFromJSONIdentifier(text)
		require.NoError(t, err)
		original := proto.Clone(col)
		require.Equal(t, text, context.membershipFieldName(col))
		require.True(t, proto.Equal(original, col))
	}
}

func TestTypedJSONPathExplainUnknownSelector(t *testing.T) {
	unknown := &planpb.PathStep{}
	unknown.ProtoReflect().SetUnknown([]byte{0x18, 0x01})
	for _, step := range []*planpb.PathStep{nil, {}, unknown} {
		col := &planpb.ColumnInfo{FieldId: 101, AccessPath: &planpb.AccessPath{Steps: []*planpb.PathStep{
			objectKeyStep("a"), step, objectKeyStep("b"),
		}}}
		e := &explainer{}
		ref := e.column(col)
		require.Equal(t, 1, e.unknown)
		require.Len(t, ref.AccessPath, 3)
		require.NotEmpty(t, ref.AccessPath[1].Unknown)
		require.Contains(t, fieldLabel(*ref), `["a"][<unknown: `)
		require.Contains(t, fieldLabel(*ref), `>]["b"]`)
		require.Empty(t, ref.CandidateIndexes)
	}
}

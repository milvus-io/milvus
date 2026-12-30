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
	"fmt"
	"math/rand"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	clientset "github.com/milvus-io/milvus/client/v3/membership/valueset"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/valueset"
)

func int64Set(t *testing.T, values ...int64) valueset.Set {
	b := valueset.NewInt64Builder(valueset.MaxBodyBytes)
	for _, value := range values {
		require.NoError(t, b.Add(value))
	}
	set, err := b.Finish()
	require.NoError(t, err)
	return set
}

func stringSet(t *testing.T, values ...string) valueset.Set {
	b := valueset.NewStringBuilder(valueset.MaxBodyBytes)
	for _, value := range values {
		require.NoError(t, b.Add(value))
	}
	set, err := b.Finish()
	require.NoError(t, err)
	return set
}

func parseWithValueSets(t *testing.T, expr string, valueSets map[string]valueset.Set) (*planpb.PlanNode, error) {
	return CreateRetrievePlanArgs(newTestSchemaHelper(t), expr, nil, &ParserVisitorArgs{ValueSets: valueSets})
}

func TestValueSet_ReplacesTerm(t *testing.T) {
	ints, strs := int64Set(t, 3, -1, 3), stringSet(t, "b", "a")
	valueSets := map[string]valueset.Set{"ints": ints, "strs": strs}
	for expr, set := range map[string]valueset.Set{
		"Int8Field in {ints}":    ints,
		"Int16Field in {ints}":   ints,
		"Int32Field in {ints}":   ints,
		"Int64Field in {ints}":   ints,
		"VarCharField in {strs}": strs,
	} {
		plan, err := parseWithValueSets(t, expr, valueSets)
		require.NoError(t, err, expr)
		got := plan.GetQuery().GetPredicates().GetValueSetExpr()
		require.NotNil(t, got, expr)
		require.Equal(t, set.Blob(), got.GetValueBlob())
		require.False(t, plan.GetQuery().GetPredicates().GetIsTemplate())
	}

	plan, err := parseWithValueSets(t, "VarCharField not in {strs} and Int64Field > 0", valueSets)
	require.NoError(t, err)
	left := plan.GetQuery().GetPredicates().GetBinaryExpr().GetLeft().GetUnaryExpr()
	require.Equal(t, planpb.UnaryExpr_Not, left.GetOp())
	require.NotNil(t, left.GetChild().GetValueSetExpr())

	require.True(t, PlanContainsMembershipFilter(plan), "the blob counts against the plan size budget")
	require.False(t, PlanContainsMembershipFilterUnsafeForDelete(plan), "the set is exact")
	text := redactedPlan{plan: plan}.String()
	require.NotContains(t, text, valueset.Magic)
	require.Contains(t, text, "bytes elided")
	require.Equal(t, strs.Blob(), left.GetChild().GetValueSetExpr().GetValueBlob(), "logging leaves the plan as it was")

	// An empty set fits every supported field and takes on its type.
	plan, err = parseWithValueSets(t, "VarCharField in {none}", map[string]valueset.Set{"none": int64Set(t)})
	require.NoError(t, err)
	require.Equal(t, stringSet(t).Blob(), plan.GetQuery().GetPredicates().GetValueSetExpr().GetValueBlob())
}

func TestValueSet_RejectsUnsupportedColumns(t *testing.T) {
	valueSets := map[string]valueset.Set{
		"ints": int64Set(t, 1), "strs": stringSet(t, "a"),
	}
	for _, expr := range []string{
		"VarCharField in {ints}",
		"Int64Field in {strs}",
		"DoubleField in {ints}",
		"BoolField in {ints}",
		`JSONField["k"] in {ints}`,
		"dynamic_key in {strs}",
		"ArrayField[0] in {ints}",
	} {
		_, err := parseWithValueSets(t, expr, valueSets)
		require.ErrorIs(t, err, merr.ErrParameterInvalid, expr)
	}
}

func TestValueSet_FitsIntegerAndVarCharColumnsOnly(t *testing.T) {
	fits := map[schemapb.DataType]valueset.ValueType{
		schemapb.DataType_Int8:    valueset.Int64,
		schemapb.DataType_Int16:   valueset.Int64,
		schemapb.DataType_Int32:   valueset.Int64,
		schemapb.DataType_Int64:   valueset.Int64,
		schemapb.DataType_VarChar: valueset.String,
	}
	for name, value := range schemapb.DataType_value {
		dataType := schemapb.DataType(value)
		for _, set := range []valueset.Set{int64Set(t, 1), stringSet(t, "a")} {
			err := fillValueSet(&planpb.Expr{}, &planpb.ColumnInfo{DataType: dataType}, set, nil)
			require.Equal(t, fits[dataType] == set.Type(), err == nil, "%s and %s values", name, set.Type())
		}
	}
}

// Registering a set that was never built is a bug of the server, not a mistake
// in the request.
func TestValueSet_RejectsUnbuiltServerSet(t *testing.T) {
	for _, field := range []string{"Int64Field", "VarCharField", "DoubleField"} {
		_, err := parseWithValueSets(t, field+" in {none}", map[string]valueset.Set{"none": {}})
		require.ErrorIs(t, err, merr.ErrServiceInternal, field)
		require.Equal(t, merr.SystemError, merr.GetErrorType(err), field)
	}
}

// A client controls only template values. The same bytes sent that way must not
// turn `in` into a value set; membership_match is the only way in for a client.
func TestValueSet_ClientBytesDoNotWorkWithIn(t *testing.T) {
	_, err := CreateRetrievePlanArgs(newTestSchemaHelper(t), "Int64Field in {ids}",
		idsTemplate(int64Set(t, 1).Blob()), &ParserVisitorArgs{})
	require.ErrorContains(t, err, "is not array")
}

func idsTemplate(blob []byte) map[string]*schemapb.TemplateValue {
	return map[string]*schemapb.TemplateValue{"ids": bytesTemplate(blob)}
}

func TestValueSet_MembershipMatch(t *testing.T) {
	ints, one, strs := int64Set(t, 3, -1).Blob(), int64Set(t, 7).Blob(), stringSet(t, "b", "a").Blob()
	noInts, noStrs := int64Set(t).Blob(), stringSet(t).Blob()
	for _, tc := range []struct {
		field      string
		blob, want []byte
	}{
		{"Int8Field", ints, ints},
		{"Int16Field", ints, ints},
		{"Int32Field", ints, ints},
		{"Int64Field", ints, ints},
		{"Int64Field", one, one},
		{"VarCharField", strs, strs},
		// An empty set fits every supported field and takes on its type.
		{"Int64Field", noInts, noInts},
		{"Int64Field", noStrs, noInts},
		{"VarCharField", noInts, noStrs},
		{"VarCharField", noStrs, noStrs},
	} {
		for _, option := range []string{"", ", type=value_set", ", TYPE=Value_Set"} {
			expr := fmt.Sprintf("membership_match(%s, {ids}%s)", tc.field, option)
			got, err := ParseExpr(newTestSchemaHelper(t), expr, idsTemplate(tc.blob))
			require.NoError(t, err, expr)
			require.Equal(t, tc.want, got.GetValueSetExpr().GetValueBlob(), expr)
			require.False(t, got.GetIsTemplate(), expr)

			got, err = ParseExpr(newTestSchemaHelper(t), "not "+expr+" and Int64Field > 0", idsTemplate(tc.blob))
			require.NoError(t, err, expr)
			not := got.GetBinaryExpr().GetLeft().GetUnaryExpr()
			require.Equal(t, planpb.UnaryExpr_Not, not.GetOp(), expr)
			require.Equal(t, tc.want, not.GetChild().GetValueSetExpr().GetValueBlob(), expr)
		}
	}
}

func TestValueSet_MembershipMatchRejects(t *testing.T) {
	ints, strs := int64Set(t, 3, -1).Blob(), stringSet(t, "secret", "tail").Blob()
	unsorted := slices.Clone(ints)
	copy(unsorted[valueset.HeaderSize:], ints[valueset.HeaderSize+8:])
	for _, tc := range []struct {
		expr string
		blob []byte
		want string
	}{
		{"membership_match(VarCharField, {ids}, type=value_set)", ints, "field VarCharField of type VarChar cannot be matched against a set of int64 values"},
		{"membership_match(Int64Field, {ids}, type=value_set)", strs, "field Int64Field of type Int64 cannot be matched against a set of string values"},
		{"membership_match(DoubleField, {ids}, type=value_set)", ints, "DoubleField"},
		{"membership_match(BoolField, {ids}, type=value_set)", int64Set(t).Blob(), "BoolField"},
		{`membership_match(JSONField["k"], {ids}, type=value_set)`, strs, `JSONField["k"]`},
		{"membership_match(dynamic_key, {ids}, type=value_set)", strs, "dynamic_key"},
		{"membership_match(ArrayField[0], {ids}, type=value_set)", ints, "ArrayField"},
		{"membership_match(Int64Field, {ids}, type=value_set)", unsorted, "not strictly ascending"},
		{"membership_match(VarCharField, {ids}, type=value_set)", strs[:len(strs)-1], "membership_match blob is invalid: value set declares a body"},
		{"membership_match(Int64Field, {ids}, type=roaring)", ints, "does not match filter blob format"},
		{"membership_match(Int64Field, {ids}, type=bloom)", ints, "does not match filter blob format"},
		{"membership_match(Int64Field, {ids}, type=valueset)", ints, "type must be one of bloom|roaring|value_set"},
	} {
		_, err := ParseExpr(newTestSchemaHelper(t), tc.expr, idsTemplate(tc.blob))
		require.ErrorContains(t, err, tc.want, tc.expr)
		require.NotContains(t, err.Error(), "secret", tc.expr)
		require.Equal(t, merr.InputError, merr.GetErrorType(err), tc.expr)
	}
}

func TestValueSet_MembershipMatchSizeLimits(t *testing.T) {
	paramtable.Init()
	config := &paramtable.Get().ProxyCfg
	blob := int64Set(t, 1, 2, 3).Blob()
	parse := func(expr string) error {
		_, err := ParseExpr(newTestSchemaHelper(t), expr, idsTemplate(blob))
		return err
	}
	const once = "membership_match(Int64Field, {ids})"

	paramtable.Get().Save(config.MaxMembershipFilterSize.Key, "24")
	defer paramtable.Get().Reset(config.MaxMembershipFilterSize.Key)
	require.NoError(t, parse(once), "the header does not count")
	paramtable.Get().Save(config.MaxMembershipFilterSize.Key, "23")
	require.ErrorIs(t, parse(once), merr.ErrParameterTooLarge)
	paramtable.Get().Reset(config.MaxMembershipFilterSize.Key)

	// Every use of the set counts against the budget of the request.
	paramtable.Get().Save(config.MaxMembershipFilterPlanSize.Key, "48")
	defer paramtable.Get().Reset(config.MaxMembershipFilterPlanSize.Key)
	require.NoError(t, parse(once+" or not "+once))
	require.ErrorIs(t, parse(once+" or not "+once+" or "+once), merr.ErrParameterTooLarge)

	// A search shares the budget with its boost filters.
	search := func() error {
		_, err := CreateSearchPlan(newTestSchemaHelper(t), once, "FloatVectorField", &planpb.QueryInfo{GroupByFieldId: -1}, idsTemplate(blob),
			&schemapb.FunctionScore{Functions: []*schemapb.FunctionSchema{{Params: []*commonpb.KeyValuePair{
				{Key: "reranker", Value: "boost"}, {Key: "filter", Value: once}, {Key: "weight", Value: "2"},
			}}}})
		return err
	}
	require.NoError(t, search())
	paramtable.Get().Save(config.MaxMembershipFilterPlanSize.Key, "47")
	require.ErrorIs(t, search(), merr.ErrParameterTooLarge)
}

// One request often carries the same set several times: in one expression, in
// hybrid sub-searches and in boost filters.
func TestValueSet_ChecksRepeatedTemplateOnce(t *testing.T) {
	args := &ParserVisitorArgs{MembershipBudget: NewMembershipPreflightBudget()}
	parse := func(blob []byte) ([]byte, error) {
		expr, err := parseExprInner(newTestSchemaHelper(t), "membership_match(Int64Field, {ids})", idsTemplate(blob), args)
		return expr.GetValueSetExpr().GetValueBlob(), err
	}
	first := int64Set(t, 1, 2, 3).Blob()
	got, err := parse(first)
	require.NoError(t, err)
	require.Same(t, &first[0], &got[0])
	got, err = parse(slices.Clone(first))
	require.NoError(t, err)
	require.Same(t, &first[0], &got[0], "the plan has the bytes that were checked before")

	// Other bytes under the same name are checked and used.
	other := int64Set(t, 4, 5, 6).Blob()
	got, err = parse(other)
	require.NoError(t, err)
	require.Same(t, &other[0], &got[0])
	malformed := slices.Clone(other)
	malformed[valueset.HeaderSize] = 7
	_, err = parse(malformed)
	require.ErrorContains(t, err, "not strictly ascending")
}

func TestValueSet_MembershipMatchInDelete(t *testing.T) {
	plan, err := CreateRetrievePlanArgs(newTestSchemaHelper(t), "membership_match(Int64Field, {ids}, type=value_set)",
		idsTemplate(int64Set(t, 1).Blob()), &ParserVisitorArgs{DisallowApproximateMembership: true})
	require.NoError(t, err)
	require.True(t, PlanContainsMembershipFilter(plan))
	require.False(t, PlanContainsMembershipFilterUnsafeForDelete(plan))
}

// The client module has its own encoder. Both must produce the same bytes.
func TestValueSet_ClientAndServerEncodeAlike(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	alphabet := []string{"a", "b", "\x00", "~", "\u0080", "é", "\u07ff", "\u0800", "\ud7ff", "\ue000", "\uffff", "\U00010000", "\U0001f600"}
	for i := 0; i < 500; i++ {
		ints, strs := make([]int64, rng.Intn(50)), make([]string, rng.Intn(50))
		for j := range ints {
			ints[j] = rng.Int63n(1<<rng.Intn(63)) - rng.Int63n(1<<rng.Intn(63))
		}
		for j := range strs {
			for n := rng.Intn(4); n > 0; n-- {
				strs[j] += alphabet[rng.Intn(len(alphabet))]
			}
		}
		blob, err := clientset.BuildSigned(ints)
		require.NoError(t, err)
		require.Equal(t, int64Set(t, ints...).Blob(), blob, ints)
		_, err = valueset.Parse(blob)
		require.NoError(t, err)

		blob, err = clientset.BuildString(strs)
		require.NoError(t, err)
		require.Equal(t, stringSet(t, strs...).Blob(), blob, strs)
		_, err = valueset.Parse(blob)
		require.NoError(t, err)
	}
}

func TestValueSet_HidesTemplateValueOfTheSameName(t *testing.T) {
	plan, err := CreateRetrievePlanArgs(newTestSchemaHelper(t), "Int64Field in {ints}", map[string]*schemapb.TemplateValue{
		"ints": {Val: &schemapb.TemplateValue_ArrayVal{ArrayVal: &schemapb.TemplateArrayValue{
			Data: &schemapb.TemplateArrayValue_LongData{LongData: &schemapb.LongArray{Data: []int64{77}}},
		}}},
	}, &ParserVisitorArgs{ValueSets: map[string]valueset.Set{"ints": int64Set(t, 1)}})
	require.NoError(t, err)
	require.NotNil(t, plan.GetQuery().GetPredicates().GetValueSetExpr())
}

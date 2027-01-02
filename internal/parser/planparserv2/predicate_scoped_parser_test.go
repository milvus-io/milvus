package planparserv2_test

import (
	"fmt"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	parser "github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/exprutil"
	pt "github.com/milvus-io/milvus/internal/parser/planparserv2/internal/predicatetest"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/normalization"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/translation"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestScopedParserBoundary(t *testing.T) {
	helper, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{StructArrayFields: []*schemapb.StructArrayFieldSchema{{
		FieldID: 102, Name: "items", Fields: []*schemapb.FieldSchema{{FieldID: 101, Name: "items[value]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64}},
	}}})
	require.NoError(t, err)
	for _, scope := range []string{"MATCH_ANY", "ELEMENT_FILTER"} {
		for _, body := range []struct{ input, expected string }{
			{`$[value] == 1 OR $[value] == 3`, `$[value] IN [1,3]`},
			{`$[value] > 10 AND $[value] > 20`, `$[value] > 20`},
		} {
			for _, legacyEnabled := range []bool{false, true} {
				for _, stage := range []string{"disabled", "accepted", "refused", "failed"} {
					t.Run(fmt.Sprintf("%s/%s/legacy=%t/%s", scope, body.input, legacyEnabled, stage), func(t *testing.T) {
						configure := pt.Switches(t)
						configure(legacyEnabled, false)
						wrap := func(body string) string { return scope + "(items, " + body + ")" }
						expected, err := parser.ParseExpr(helper, wrap(body.expected), nil)
						require.NoError(t, err)
						wantSource := pt.ParseRaw(t, helper, wrap(body.input))
						prefixCalls := 0
						var prefix, snapshot *planpb.Expr
						var original func(*planpb.Expr) *planpb.Expr
						capture := mockey.Mock(normalization.Normalize).Origin(&original).To(func(source *planpb.Expr) *planpb.Expr {
							prefixCalls++
							prefix = original(source)
							snapshot = proto.CloneOf(prefix)
							return prefix
						}).Build()
						t.Cleanup(func() { capture.UnPatch() })
						if stage == "refused" || stage == "failed" {
							injected := error(merr.ErrServiceUnimplemented)
							if stage == "failed" {
								injected = assert.AnError
							}
							fault := mockey.Mock((*translation.Translator).FromExpr).Return(nil, injected).Build()
							t.Cleanup(func() { fault.UnPatch() })
						}
						observation := observeParserAttempt(t)
						configure(legacyEnabled, stage != "disabled")
						served, err := parser.ParseExpr(helper, wrap(body.input), nil)
						require.NoError(t, err)
						require.Equal(t, 1, prefixCalls)
						require.NotNil(t, prefix)
						require.True(t, proto.Equal(wantSource, prefix), "scoped body merged before optimization: %v", prefix)
						require.True(t, proto.Equal(snapshot, prefix))
						if stage == "disabled" {
							require.Zero(t, observation.attempts)
						} else {
							require.Equal(t, 1, observation.attempts)
							require.Same(t, prefix, observation.source)
						}
						if stage == "accepted" {
							require.NoError(t, observation.err)
							require.Equal(t, 1, observation.validations)
							require.Same(t, observation.candidate, served)
							require.NotSame(t, prefix, served)
							require.True(t, proto.Equal(expected, served), "expected %s; got %s", expected, served)
						} else {
							require.Nil(t, observation.candidate)
							require.Same(t, prefix, served)
							require.False(t, proto.Equal(expected, served), "fallback must retain unmerged source")
							require.Zero(t, observation.validations)
							if stage == "refused" {
								require.ErrorIs(t, observation.err, merr.ErrServiceUnimplemented)
							}
							if stage == "failed" {
								require.ErrorIs(t, observation.err, assert.AnError)
							}
						}
					})
				}
			}
		}
	}
}

// Normalization alone must not merge element predicates in either wrapper.
func TestNormalizeScopedBodies(t *testing.T) {
	for _, scope := range []string{"match", "element_filter"} {
		for _, op := range []planpb.BinaryExpr_BinaryOp{planpb.BinaryExpr_LogicalAnd, planpb.BinaryExpr_LogicalOr} {
			t.Run(fmt.Sprintf("%s/%s", scope, op), func(t *testing.T) {
				column := &planpb.ColumnInfo{FieldId: 101, DataType: schemapb.DataType_Int64, IsElementLevel: true, Nullable: true}
				left, right := planpb.OpType_GreaterThan, planpb.OpType_LessThan
				if op == planpb.BinaryExpr_LogicalOr {
					left, right = planpb.OpType_Equal, planpb.OpType_Equal
				}
				body := exprutil.BuildBalancedBinary(op, []*planpb.Expr{
					scopedRange(column, left, &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: 1}}),
					scopedRange(column, right, &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: 4}}),
				})
				source := &planpb.Expr{Expr: &planpb.Expr_MatchExpr{MatchExpr: &planpb.MatchExpr{Predicate: body}}}
				if scope == "element_filter" {
					source = &planpb.Expr{Expr: &planpb.Expr_ElementFilterExpr{ElementFilterExpr: &planpb.ElementFilterExpr{ElementExpr: body}}}
				}

				result := normalization.Normalize(proto.CloneOf(source))
				require.True(t, proto.Equal(source, result))
			})
		}
	}
}

func scopedRange(col *planpb.ColumnInfo, op planpb.OpType, v *planpb.GenericValue) *planpb.Expr {
	return &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{
		ColumnInfo: col, Op: op, Value: v,
	}}}
}

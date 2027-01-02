package native

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/parser/planparserv2"
	builtin "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/orchestration"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestPredicateNativeElementFilter(t *testing.T) {
	fixture := newScopedArrayFixture(t)
	params := paramtable.Get()
	// Row 0 is empty, row 1 is a null parent, and rows 6 and 7 have both kinds of elements.
	nulls := map[int64][]int32{2: {0}, 6: {0}, 7: {0}}
	nonNulls := map[int64][]int32{3: {0, 1}, 4: {0, 1}, 5: {0, 1, 2, 3}, 6: {1}, 7: {1}, 8: {0, 1}, 9: {0}}
	for _, tc := range []struct {
		name, text string
		want       map[int64][]int32
		reduces    bool
	}{
		{"is null", `ELEMENT_FILTER(items, $[price] IS NULL)`, nulls, false},
		{"is not null", `ELEMENT_FILTER(items, $[price] IS NOT NULL)`, nonNulls, false},
		{"not is null", `ELEMENT_FILTER(items, NOT ($[price] IS NULL))`, nonNulls, true},
		{"not is not null", `ELEMENT_FILTER(items, NOT ($[price] IS NOT NULL))`, nulls, true},
		// The document MATCH admits rows 2, 6 and 7. Only 6 and 7 have a non-null element.
		{"null document match", `MATCH_ANY(items, $[price] IS NULL) AND ELEMENT_FILTER(items, NOT ($[price] IS NULL))`, map[int64][]int32{6: {1}, 7: {1}}, true},
		{"bounds", `ELEMENT_FILTER(items, $[price] > 10 AND $[price] > 20)`, map[int64][]int32{4: {0, 1}, 6: {1}}, true},
		{"membership", `ELEMENT_FILTER(items, $[price] == 1 OR $[price] == 3)`, map[int64][]int32{3: {0}, 7: {1}, 8: {0, 1}}, true},
		{"compact union", `ELEMENT_FILTER(items, (4 <= $[price] <= 6) OR (0 <= $[price] <= 3) OR (8 <= $[price] <= 9))`, map[int64][]int32{3: {0}, 5: {0, 1, 2}, 7: {1}, 8: {0, 1}}, true},
		{"inner not", `ELEMENT_FILTER(items, NOT ($[price] > 10 AND $[price] > 20))`, map[int64][]int32{3: {0, 1}, 5: {0, 1, 2, 3}, 7: {1}, 8: {0, 1}, 9: {0}}, true},
		{"document pass and fail", `pk > 3 AND pk > 4 AND ELEMENT_FILTER(items, $[price] > 10 AND $[price] > 20)`, map[int64][]int32{6: {1}}, true},
		{"document rejects all", `pk < 0 AND ELEMENT_FILTER(items, $[price] > 10 AND $[price] > 20)`, map[int64][]int32{}, true},
		// Row 3 matches the document condition at element 0, but selects element 1.
		{"independent MATCH", `MATCH_ANY(items, $[price] < 5) AND ELEMENT_FILTER(items, $[price] > 10 AND $[price] > 15)`, map[int64][]int32{3: {1}}, true},
		{"nullable contradiction", `ELEMENT_FILTER(items, $[price] > 10 AND $[price] < 5)`, map[int64][]int32{}, true},
		{"nullable equalities", `pk >= 6 AND ELEMENT_FILTER(items, $[price] == 1 AND $[price] == 3)`, map[int64][]int32{}, true},
		{"negated contradiction", `ELEMENT_FILTER(items, NOT ($[price] == 1 AND $[price] == 3))`, map[int64][]int32{3: {0, 1}, 4: {0, 1}, 5: {0, 1, 2, 3}, 6: {1}, 7: {1}, 8: {0, 1}, 9: {0}}, false},
		{"true body", `pk >= 6 AND ELEMENT_FILTER(items, TRUE)`, map[int64][]int32{6: {0, 1}, 7: {0, 1}, 8: {0, 1}, 9: {0}}, false},
		{"false body", `pk >= 6 AND ELEMENT_FILTER(items, FALSE)`, map[int64][]int32{}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			params.ProxyCfg.EnablePredicateOptimization.SwapTempValue("false")
			source, err := planparserv2.ParseExpr(fixture.helper, tc.text, nil)
			require.NoError(t, err)
			snapshot := proto.Clone(source)
			validations := 0
			candidate, err := builtin.Optimize(source, fixture.helper, func(expr *planpb.Expr) error {
				validations++
				plan, err := newNativePlan(fixture.collection, expr)
				if err == nil {
					plan.Delete()
				}
				return err
			})
			require.NoError(t, err)
			require.Equal(t, 1, validations)
			require.NotNil(t, candidate.GetElementFilterExpr())
			if tc.reduces {
				require.False(t, proto.Equal(source, candidate), "expected an actual reduction")
			}
			params.ProxyCfg.EnablePredicateOptimization.SwapTempValue("true")
			params.CommonCfg.EnabledOptimizeExpr.SwapTempValue("true")
			served, err := planparserv2.ParseExpr(fixture.helper, tc.text, nil)
			params.CommonCfg.EnabledOptimizeExpr.SwapTempValue("false")
			require.NoError(t, err)
			require.True(t, proto.Equal(candidate, served))
			require.True(t, proto.Equal(snapshot, source))
			for mode, segment := range fixture.segments {
				t.Run(mode, func(t *testing.T) {
					for stage, expr := range map[string]*planpb.Expr{"original": source, "typed": candidate, "served": served} {
						got, err := retrieveElementFilterRows(context.Background(), fixture.collection, segment, expr)
						require.NoError(t, err, stage)
						require.Equal(t, tc.want, got, stage)
					}
				})
			}
		})
	}
}

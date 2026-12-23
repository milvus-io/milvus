package planparserv2

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/orchestration"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestLegacyOmissionMatchCutover(t *testing.T) {
	params := paramtable.Get()
	legacy, builtin := &params.CommonCfg.EnabledOptimizeExpr, &params.ProxyCfg.EnablePredicateOptimization
	oldLegacy, oldBuiltin := legacy.GetValue(), builtin.GetValue()
	require.NoError(t, params.Save(legacy.Key, "false"))
	t.Cleanup(func() {
		require.NoError(t, params.Save(legacy.Key, oldLegacy))
		require.NoError(t, params.Save(builtin.Key, oldBuiltin))
	})
	schema := newTestSchema(false)
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)
	for _, mode := range []string{"any", "all", "least", "most", "exact"} {
		suffix := ""
		if mode == "least" || mode == "most" || mode == "exact" {
			suffix = ", threshold=2"
		}
		wrap := func(body string) string { return fmt.Sprintf("match_%s(struct_array, %s%s)", mode, body, suffix) }
		for _, tc := range []struct{ name, input, expected string }{
			{"bounds", "$[sub_int] > 10 AND $[sub_int] > 20", "$[sub_int] > 20"},
			{"IN", "$[sub_int] == 1 OR $[sub_int] == 3", "$[sub_int] IN [1,3]"},
			{"compact union", "(4 <= $[sub_int] <= 6) OR (0 <= $[sub_int] <= 3) OR (8 <= $[sub_int] <= 9)", "($[sub_int] >= 0 AND $[sub_int] <= 6) OR ($[sub_int] >= 8 AND $[sub_int] <= 9)"},
		} {
			t.Run(mode+"/"+tc.name, func(t *testing.T) {
				require.NoError(t, params.Save(builtin.Key, "false"))
				source, err := ParseExpr(helper, wrap(tc.input), nil)
				require.NoError(t, err)
				expected, err := ParseExpr(helper, wrap(tc.expected), nil)
				require.NoError(t, err)
				if tc.name == "compact union" {
					// Chained ranges carry scalar metadata; standalone comparisons carry Array metadata.
					// Reconstruction retains the source form rather than the separately parsed expected form.
					var preserveRangeDescriptor func(*planpb.Expr)
					preserveRangeDescriptor = func(expr *planpb.Expr) {
						if binary := expr.GetBinaryExpr(); binary != nil {
							preserveRangeDescriptor(binary.Left)
							preserveRangeDescriptor(binary.Right)
						} else {
							column := expr.GetUnaryRangeExpr().ColumnInfo
							column.DataType = column.ElementType
						}
					}
					preserveRangeDescriptor(expected.GetMatchExpr().Predicate)
				}
				snapshot := proto.Clone(source)
				validations := 0
				optimized, err := orchestration.Optimize(source, helper, func(expr *planpb.Expr) error { validations++; return validateElementFilterPlacement(expr) })
				require.NoError(t, err)
				require.Equal(t, 1, validations)
				require.True(t, proto.Equal(expected, optimized), "expected %s\ngot %s", expected, optimized)
				require.True(t, proto.Equal(snapshot, source))
				require.NoError(t, params.Save(builtin.Key, "true"))
				served, err := ParseExpr(helper, wrap(tc.input), nil)
				require.NoError(t, err)
				require.True(t, proto.Equal(expected, served), "expected %s\ngot %s", expected, served)
			})
		}
	}
}

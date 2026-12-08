package rewriter_test

import (
	"fmt"
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	parser "github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/rewriter"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestRewrite_IntegerDomain(t *testing.T) {
	domains := []struct {
		dataType schemapb.DataType
		min, max int64
	}{
		{schemapb.DataType_Int8, math.MinInt8, math.MaxInt8},
		{schemapb.DataType_Int16, math.MinInt16, math.MaxInt16},
		{schemapb.DataType_Int32, math.MinInt32, math.MaxInt32},
		{schemapb.DataType_Int64, math.MinInt64, math.MaxInt64},
	}
	for _, d := range domains {
		t.Run(d.dataType.String(), func(t *testing.T) {
			helper, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{
				Name: "integer_domain",
				Fields: []*schemapb.FieldSchema{
					{FieldID: 101, Name: "category", DataType: schemapb.DataType_Int64},
					{FieldID: 102, Name: "v", DataType: d.dataType},
					{FieldID: 103, Name: "nv", DataType: d.dataType, Nullable: true},
				},
			})
			require.NoError(t, err)
			var rows []oracleRow
			for _, category := range []int64{0, 1} {
				for _, value := range []int64{d.min, d.min + 1, 0, d.max - 1, d.max} {
					rows = append(rows, oracleRow{101: category, 102: value, 103: value})
				}
				rows = append(rows, oracleRow{101: category, 102: d.min, 103: nil})
			}

			const category = "category == 1"
			above := fmt.Sprintf("nv > %d", d.max)
			below := fmt.Sprintf("nv < %d", d.min)
			cases := []struct{ name, input, want string }{
				{"full domain", fmt.Sprintf("%s and (v >= %d and v <= %d)", category, d.min, d.max), category},
				{"above maximum", fmt.Sprintf("%s and v > %d", category, d.max), "false"},
				{"below minimum", fmt.Sprintf("%s and v < %d", category, d.min), "false"},
				{"nullable above maximum", above, above},
				{"nullable below minimum", below, below},
				{"nullable negated upper limit", "not (" + above + ")", "not (" + above + ")"},
				{"nullable negated lower limit", "not (" + below + ")", "not (" + below + ")"},
				{"nullable full domain", fmt.Sprintf("nv >= %d and nv <= %d", d.min, d.max), fmt.Sprintf("%d <= nv <= %d", d.min, d.max)},
				{"exclusive endpoints", fmt.Sprintf("v > %d and v < %d", d.min, d.max), fmt.Sprintf("%d < v < %d", d.min, d.max)},
			}
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					got, err := parser.ParseExpr(helper, tc.input, nil)
					require.NoError(t, err)
					if tc.want == "false" {
						require.True(t, rewriter.IsAlwaysFalseExpr(got), "got %v", got)
					} else {
						want := parseRaw(t, helper, tc.want)
						require.True(t, proto.Equal(want, got), "want %v, got %v", want, got)
					}
					requireSameThreeValued(t, parseRaw(t, helper, tc.input), got, rows, tc.name)
				})
			}
		})
	}
}

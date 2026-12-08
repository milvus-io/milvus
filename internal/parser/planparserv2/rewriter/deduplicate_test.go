package rewriter_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	parser "github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func buildSchemaHelperForDedupTest(t *testing.T) *typeutil.SchemaHelper {
	fields := []*schemapb.FieldSchema{
		{FieldID: 101, Name: "category", DataType: schemapb.DataType_Int64},
		{FieldID: 102, Name: "age", DataType: schemapb.DataType_Int64},
		{FieldID: 103, Name: "name", DataType: schemapb.DataType_VarChar},
	}
	schema := &schemapb.CollectionSchema{
		Name:   "dedup_test",
		Fields: fields,
	}
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)
	return helper
}

func TestRewrite_LogicalPredicates(t *testing.T) {
	helper := buildSchemaHelperForDedupTest(t)
	const category = "category == 1"
	repeat := func(predicate, op string, n int) string {
		return predicate + strings.Repeat(op+predicate, n-1)
	}
	cases := []struct{ name, input, want string }{
		{"repeated equality under AND", repeat(category, " and ", 128), category},
		{"repeated range", repeat("1 <= age <= 1000", " and ", 64), "1 <= age <= 1000"},
		{"repeated equality under OR", repeat(category, " or ", 3), category},
		{"mixed predicates", repeat("category == 1 and age > 10", " and ", 2), "age > 10 and category == 1"},
		{"source order", "(10 <= age <= 100) and category == 1", "(10 <= age <= 100) and category == 1"},
		{"literal true", category + " and true", category},
		{"repeated literal true", category + strings.Repeat(" and true", 128), category},
		{"repeated compound OR", repeat("(category == 1 and age <= 500)", " or ", 128), "age <= 500 and category == 1"},
		{"factor AND", repeat("(category == 1 and age < 100) or (category == 1 and name == 'alice')", " or ", 64), "(age < 100 or name == 'alice') and category == 1"},
		{"factor OR", repeat("(category == 1 or age < 100) and (category == 1 or name == 'alice')", " and ", 64), "(age < 100 and name == 'alice') or category == 1"},
	}
	var rows []oracleRow
	for _, category := range []int64{0, 1} {
		for _, age := range []int64{0, 1, 10, 11, 99, 100, 101, 500, 501, 1000, 1001} {
			for _, name := range []string{"alice", "bob"} {
				rows = append(rows, oracleRow{101: category, 102: age, 103: name})
			}
		}
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parser.ParseExpr(helper, tc.input, nil)
			require.NoError(t, err)
			want := parseRaw(t, helper, tc.want)
			require.True(t, proto.Equal(want, got), "want %v, got %v", want, got)
			requireSameThreeValued(t, parseRaw(t, helper, tc.input), got, rows, tc.name)
		})
	}
}

package planparserv2

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	parser "github.com/milvus-io/milvus/internal/parser/planparserv2/generated"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// parsePhraseMatch parses a phrase_match expression and returns the UnaryRangeExpr.
func parsePhraseMatch(t *testing.T, helper *typeutil.SchemaHelper, exprStr string) *planpb.UnaryRangeExpr {
	t.Helper()
	expr, err := ParseExpr(helper, exprStr, nil)
	require.NoError(t, err, exprStr)
	require.NotNil(t, expr, exprStr)
	ure := expr.GetUnaryRangeExpr()
	require.NotNil(t, ure, exprStr)
	return ure
}

// parseFuzzyMatch parses a text_match_fuzzy expression and returns the UnaryRangeExpr.
func parseFuzzyMatch(t *testing.T, helper *typeutil.SchemaHelper, exprStr string) *planpb.UnaryRangeExpr {
	t.Helper()
	expr, err := ParseExpr(helper, exprStr, nil)
	require.NoError(t, err, exprStr)
	require.NotNil(t, expr, exprStr)
	ure := expr.GetUnaryRangeExpr()
	require.NotNil(t, ure, exprStr)
	return ure
}

// =====================================================================
// Phrase match with prefix_last option
// =====================================================================

func TestExpr_PhraseMatch_PrefixLast(t *testing.T) {
	schema := newTestSchema(true)
	enableMatch(schema)
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)

	// prefix_last=true is accepted
	{
		expr := `phrase_match(VarCharField, "senior eng", prefix_last=true)`
		ure := parsePhraseMatch(t, helper, expr)
		assert.Equal(t, planpb.OpType_PhraseMatch, ure.GetOp())
		assert.Equal(t, "senior eng", ure.GetValue().GetStringVal())
		extra := ure.GetExtraValues()
		assert.Equal(t, 3, len(extra))
		assert.Equal(t, int64(0), extra[0].GetInt64Val()) // slop
		assert.Equal(t, true, extra[1].GetBoolVal())      // prefix_last
		assert.Equal(t, int64(0), extra[2].GetInt64Val()) // max_expansions default
	}

	// prefix_last=false (explicit)
	{
		expr := `phrase_match(VarCharField, "senior eng", prefix_last=false)`
		ure := parsePhraseMatch(t, helper, expr)
		extra := ure.GetExtraValues()
		assert.Equal(t, 3, len(extra))
		assert.Equal(t, int64(0), extra[0].GetInt64Val()) // slop
		assert.Equal(t, false, extra[1].GetBoolVal())     // prefix_last
		assert.Equal(t, int64(0), extra[2].GetInt64Val()) // max_expansions default
	}

	// prefix_last=true with slop and max_expansions
	{
		expr := `phrase_match(VarCharField, "senior eng", 1, prefix_last=true, max_expansions=50)`
		ure := parsePhraseMatch(t, helper, expr)
		extra := ure.GetExtraValues()
		assert.Equal(t, 3, len(extra))
		assert.Equal(t, int64(1), extra[0].GetInt64Val())  // slop
		assert.Equal(t, true, extra[1].GetBoolVal())       // prefix_last
		assert.Equal(t, int64(50), extra[2].GetInt64Val()) // max_expansions
	}

	// Case-insensitive option name
	{
		expr := `phrase_match(VarCharField, "senior eng", PREFIX_LAST=True)`
		ure := parsePhraseMatch(t, helper, expr)
		extra := ure.GetExtraValues()
		assert.Equal(t, 3, len(extra))
		assert.Equal(t, true, extra[1].GetBoolVal())
	}
}

// =====================================================================
// Phrase match legacy calls unchanged
// =====================================================================

func TestExpr_PhraseMatch_Legacy(t *testing.T) {
	schema := newTestSchema(true)
	enableMatch(schema)
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)

	// No slop, no options -> [slop=0]
	{
		expr := `phrase_match(VarCharField, "senior eng")`
		ure := parsePhraseMatch(t, helper, expr)
		extra := ure.GetExtraValues()
		assert.Equal(t, 1, len(extra))
		assert.Equal(t, int64(0), extra[0].GetInt64Val())
	}

	// With slop, no options -> [slop]
	{
		expr := `phrase_match(VarCharField, "senior eng", 1)`
		ure := parsePhraseMatch(t, helper, expr)
		extra := ure.GetExtraValues()
		assert.Equal(t, 1, len(extra))
		assert.Equal(t, int64(1), extra[0].GetInt64Val())
	}
}

// =====================================================================
// Phrase match validation: duplicate/unknown/wrong-type options
// =====================================================================

func TestExpr_PhraseMatch_InvalidOptions(t *testing.T) {
	schema := newTestSchema(true)
	enableMatch(schema)
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)

	invalid := []string{
		// Duplicate option
		`phrase_match(VarCharField, "senior eng", prefix_last=true, prefix_last=false)`,
		// Unknown option
		`phrase_match(VarCharField, "senior eng", typo=true)`,
		// Wrong type: prefix_last expects boolean, not integer
		`phrase_match(VarCharField, "senior eng", prefix_last=5)`,
		// Wrong type: prefix_last expects boolean, not string
		`phrase_match(VarCharField, "senior eng", prefix_last="true")`,
		// max_expansions must be positive
		`phrase_match(VarCharField, "senior eng", max_expansions=0)`,
		// max_expansions negative
		`phrase_match(VarCharField, "senior eng", max_expansions=-1)`,
		// max_expansions wrong type
		`phrase_match(VarCharField, "senior eng", max_expansions="50")`,
	}
	for _, exprStr := range invalid {
		_, err := ParseExpr(helper, exprStr, nil)
		assert.Error(t, err, exprStr)
	}
}

// =====================================================================
// Fuzzy match with AUTO distance option
// =====================================================================

func TestExpr_TextMatchFuzzy_AutoDistance(t *testing.T) {
	schema := newTestSchema(true)
	enableMatch(schema)
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)

	// max_edit_distance="AUTO"
	{
		expr := `text_match_fuzzy(VarCharField, "engineer", max_edit_distance="AUTO")`
		ure := parseFuzzyMatch(t, helper, expr)
		assert.Equal(t, planpb.OpType_TextMatchFuzzy, ure.GetOp())
		extra := ure.GetExtraValues()
		assert.Equal(t, 3, len(extra))
		assert.Equal(t, int64(-1), extra[0].GetInt64Val()) // max_edit_distance = -1 means AUTO
		assert.Equal(t, int64(0), extra[1].GetInt64Val())  // prefix_length default
		assert.Equal(t, int64(0), extra[2].GetInt64Val())  // max_expansions default
	}

	// max_edit_distance="AUTO" with prefix_length and max_expansions
	{
		expr := `text_match_fuzzy(VarCharField, "enginer", max_edit_distance="AUTO", prefix_length=1, max_expansions=50)`
		ure := parseFuzzyMatch(t, helper, expr)
		extra := ure.GetExtraValues()
		assert.Equal(t, 3, len(extra))
		assert.Equal(t, int64(-1), extra[0].GetInt64Val()) // max_edit_distance = AUTO
		assert.Equal(t, int64(1), extra[1].GetInt64Val())  // prefix_length
		assert.Equal(t, int64(50), extra[2].GetInt64Val()) // max_expansions
	}

	// Case-insensitive "AUTO"
	{
		expr := `text_match_fuzzy(VarCharField, "engineer", max_edit_distance="Auto")`
		ure := parseFuzzyMatch(t, helper, expr)
		extra := ure.GetExtraValues()
		assert.Equal(t, int64(-1), extra[0].GetInt64Val())
	}
}

// =====================================================================
// Fuzzy match legacy calls unchanged
// =====================================================================

func TestExpr_TextMatchFuzzy_Legacy(t *testing.T) {
	schema := newTestSchema(true)
	enableMatch(schema)
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)

	for _, v := range []int64{0, 1, 2} {
		expr := fmt.Sprintf(`text_match_fuzzy(VarCharField, "query", max_edit_distance=%d)`, v)
		ure := parseFuzzyMatch(t, helper, expr)
		assert.Equal(t, planpb.OpType_TextMatchFuzzy, ure.GetOp())
		extra := ure.GetExtraValues()
		assert.Equal(t, 1, len(extra)) // legacy: single extra value
		assert.Equal(t, v, extra[0].GetInt64Val())
	}
}

// =====================================================================
// Fuzzy match validation: duplicate/unknown/bad-distance options
// =====================================================================

func TestExpr_TextMatchFuzzy_InvalidOptions(t *testing.T) {
	schema := newTestSchema(true)
	enableMatch(schema)
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)

	invalid := []string{
		// Duplicate option
		`text_match_fuzzy(VarCharField, "enginer", max_edit_distance="AUTO", max_edit_distance=1)`,
		// Duplicate option
		`text_match_fuzzy(VarCharField, "enginer", prefix_length=1, prefix_length=2)`,
		// Unknown option
		`text_match_fuzzy(VarCharField, "enginer", typo="AUTO")`,
		// Unsupported distance string
		`text_match_fuzzy(VarCharField, "enginer", max_edit_distance="fuzzy")`,
		// max_edit_distance numeric outside [0,2]
		`text_match_fuzzy(VarCharField, "enginer", max_edit_distance=3)`,
		// max_edit_distance numeric outside [0,2]
		`text_match_fuzzy(VarCharField, "enginer", max_edit_distance=-1)`,
		// prefix_length must be non-negative
		`text_match_fuzzy(VarCharField, "enginer", max_edit_distance="AUTO", prefix_length=-1)`,
		// max_expansions must be positive
		`text_match_fuzzy(VarCharField, "enginer", max_edit_distance="AUTO", max_expansions=0)`,
		// max_expansions negative
		`text_match_fuzzy(VarCharField, "enginer", max_edit_distance="AUTO", max_expansions=-5)`,
		// Wrong type: prefix_length expects integer, not boolean
		`text_match_fuzzy(VarCharField, "enginer", max_edit_distance="AUTO", prefix_length=true)`,
		// Wrong type: max_expansions expects integer, not string
		`text_match_fuzzy(VarCharField, "enginer", max_edit_distance="AUTO", max_expansions="50")`,
	}
	for _, exprStr := range invalid {
		_, err := ParseExpr(helper, exprStr, nil)
		assert.Error(t, err, exprStr)
	}
}

// =====================================================================
// Soft keywords: fields named after options still work in scalar expressions
// =====================================================================

func TestExpr_TextMatchEnhancements_SoftKeywordFields(t *testing.T) {
	// Each option name is a soft keyword: a real column with that name must
	// still work in ordinary scalar filters.
	for _, name := range []string{
		"prefix_last", "PREFIX_LAST", "Prefix_Last",
		"prefix_length", "PREFIX_LENGTH",
		"max_edit_distance", "MAX_EDIT_DISTANCE",
		"max_expansions", "MAX_EXPANSIONS",
	} {
		t.Run(name, func(t *testing.T) {
			schema := newTestSchema(false)
			schema.Fields = append(schema.Fields, &schemapb.FieldSchema{
				FieldID: 9999, Name: name, DataType: schemapb.DataType_Int64,
			})
			helper, err := typeutil.CreateSchemaHelper(schema)
			require.NoError(t, err)

			expr := fmt.Sprintf(`%s > 1`, name)
			exprObj, err := ParseExpr(helper, expr, nil)
			assert.NoError(t, err, expr)
			require.NotNil(t, exprObj)
		})
	}

	// The option names also work as field names inside text match calls on
	// other fields (the fieldName soft-keyword list disambiguates).
	{
		schema := newTestSchema(true)
		// Add a VarChar field named "prefix_last" before enabling match.
		schema.Fields = append(schema.Fields, &schemapb.FieldSchema{
			FieldID: 9999, Name: "prefix_last", DataType: schemapb.DataType_VarChar, Nullable: true,
		})
		enableMatch(schema)
		helper, err := typeutil.CreateSchemaHelper(schema)
		require.NoError(t, err)

		expr := `text_match_fuzzy(prefix_last, "query", max_edit_distance=1)`
		ure := parseFuzzyMatch(t, helper, expr)
		assert.Equal(t, planpb.OpType_TextMatchFuzzy, ure.GetOp())
	}
}

// =====================================================================
// Grammar accepts all new option spellings
// =====================================================================

func TestExpr_TextMatchEnhancements_GrammarAccepts(t *testing.T) {
	schema := newTestSchema(true)
	enableMatch(schema)
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)

	valid := []string{
		// Phrase match: all valid option combinations
		`phrase_match(VarCharField, "senior eng", prefix_last=true)`,
		`phrase_match(VarCharField, "senior eng", prefix_last=false)`,
		`phrase_match(VarCharField, "senior eng", max_expansions=50)`,
		`phrase_match(VarCharField, "senior eng", prefix_last=true, max_expansions=50)`,
		`phrase_match(VarCharField, "senior eng", 1, prefix_last=true, max_expansions=50)`,
		// Fuzzy match: all valid option combinations
		`text_match_fuzzy(VarCharField, "enginer", max_edit_distance="AUTO")`,
		`text_match_fuzzy(VarCharField, "enginer", max_edit_distance="AUTO", prefix_length=1)`,
		`text_match_fuzzy(VarCharField, "enginer", max_edit_distance="AUTO", max_expansions=50)`,
		`text_match_fuzzy(VarCharField, "enginer", max_edit_distance="AUTO", prefix_length=1, max_expansions=50)`,
		`text_match_fuzzy(VarCharField, "enginer", max_edit_distance=2, prefix_length=1)`,
		`text_match_fuzzy(VarCharField, "enginer", max_edit_distance=2, max_expansions=50)`,
	}
	for _, exprStr := range valid {
		exprObj, err := ParseExpr(helper, exprStr, nil)
		assert.NoError(t, err, exprStr)
		assert.NotNil(t, exprObj, exprStr)
	}
}

// =====================================================================
// Verify the generated parser recognizes the new token names
// =====================================================================

func TestExpr_TextMatchEnhancements_TokenNames(t *testing.T) {
	// The generated parser must have the new token types defined.
	// This guards against the generated code going out of sync with Plan.g4.
	_ = parser.PlanParserPREFIX_LAST
	_ = parser.PlanParserPREFIX_LENGTH
	_ = parser.PlanParserMAX_EDIT_DISTANCE
	_ = parser.PlanParserMAX_EXPANSIONS

	// The new rule indices must exist.
	_ = parser.PlanParserRULE_phraseMatchOption
	_ = parser.PlanParserRULE_fuzzyOption
}

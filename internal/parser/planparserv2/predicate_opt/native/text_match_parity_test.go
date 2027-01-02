package native

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2"
	builtin "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/orchestration"
	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/segcorepb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Proves the typed pipeline preserves the text_match disjunction unmerged
// (space-joining would alter tokenization) and still executes natively.
func TestPredicateNativeTextMatchParity(t *testing.T) {
	paramtable.Init()
	initcore.InitExecExpressionFunctionFactory()
	require.NoError(t, initcore.InitLocalChunkManager(filepath.Join(paramtable.Get().LocalStorageCfg.Path.GetValue(), typeutil.QueryNodeRole)))
	require.NoError(t, initcore.InitMmapManager(paramtable.Get(), 1))
	require.NoError(t, initcore.InitTieredStorage(paramtable.Get()))
	params := paramtable.Get()
	serving, native := &params.ProxyCfg.EnablePredicateOptimization, &params.CommonCfg.EnabledOptimizeExpr
	servingBefore, nativeBefore := serving.GetValue(), native.GetValue()
	require.NoError(t, params.Save(serving.Key, "false"))
	require.NoError(t, params.Save(native.Key, "false"))
	t.Cleanup(func() {
		require.NoError(t, params.Save(serving.Key, servingBefore))
		require.NoError(t, params.Save(native.Key, nativeBefore))
	})
	schema := &schemapb.CollectionSchema{Name: "predicate_text_native", Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{
			FieldID: 101, Name: "doc", DataType: schemapb.DataType_VarChar, Nullable: true,
			TypeParams: []*commonpb.KeyValuePair{{Key: "max_length", Value: "64"}, {Key: "enable_match", Value: "True"}, {Key: "enable_analyzer", Value: "True"}},
		},
	}}
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)
	collection, err := segcore.CreateCCollection(&segcore.CreateCCollectionRequest{CollectionID: 901, Schema: schema})
	require.NoError(t, err)
	defer collection.Release()
	segment, err := segcore.CreateCSegment(&segcore.CreateCSegmentRequest{Collection: collection, SegmentID: 901, SegmentType: segcore.SegmentTypeGrowing})
	require.NoError(t, err)
	defer segment.Release()
	long := func(values ...int64) *schemapb.ScalarField {
		return &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: values}}}
	}
	doc := &schemapb.ScalarField{
		ValidData: []bool{true, true, true, true, true, true, true, false},
		Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: []string{
			"football basketball", "swimming", "football", "basketball tennis", "swimming football", "tennis", "", "",
		}}},
	}
	_, err = segment.Insert(context.Background(), &segcore.InsertRequest{
		RowIDs: []int64{0, 1, 2, 3, 4, 5, 6, 7}, Timestamps: []uint64{1, 1, 1, 1, 1, 1, 1, 1},
		Record: &segcorepb.InsertRecord{NumRows: 8, FieldsData: []*schemapb.FieldData{
			{FieldId: 100, Type: schemapb.DataType_Int64, Field: &schemapb.FieldData_Scalars{Scalars: long(0, 1, 2, 3, 4, 5, 6, 7)}},
			{FieldId: 101, Type: schemapb.DataType_VarChar, Field: &schemapb.FieldData_Scalars{Scalars: doc}},
		}},
	})
	require.NoError(t, err)
	// The growing text index is built asynchronously; wait for it to index all rows.
	time.Sleep(500 * time.Millisecond)
	validate := func(predicate *planpb.Expr) error {
		plan, err := newNativePlan(collection, predicate)
		if err == nil {
			plan.Delete()
		}
		return err
	}
	source, err := planparserv2.ParseExpr(helper, `text_match(doc, "football") or text_match(doc, "swimming")`, nil)
	require.NoError(t, err)
	before := proto.Clone(source)
	candidate, err := builtin.Optimize(source, helper, validate)
	require.NoError(t, err)
	require.NotNil(t, candidate)
	// The typed merge is removed; the disjunction stays as two text_match leaves.
	require.True(t, proto.Equal(source, candidate))
	require.True(t, proto.Equal(before, source))
	trueRows := []int64{0, 1, 2, 4}
	falseRows := []int64{3, 5, 6}
	for name, plan := range map[string]*planpb.Expr{"source": source, "candidate": candidate} {
		require.Equal(t, trueRows, retrieveNative(t, collection, segment, plan), "%s true", name)
		negated := &planpb.Expr{Expr: &planpb.Expr_UnaryExpr{UnaryExpr: &planpb.UnaryExpr{Op: planpb.UnaryExpr_Not, Child: plan}}}
		require.Equal(t, falseRows, retrieveNative(t, collection, segment, negated), "%s false", name)
	}
}

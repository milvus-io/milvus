package native

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/stretchr/testify/require"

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

func TestPredicateNativeElementPlacement(t *testing.T) {
	paramtable.Init()
	initcore.InitExecExpressionFunctionFactory()
	require.NoError(t, initcore.InitLocalChunkManager(filepath.Join(paramtable.Get().LocalStorageCfg.Path.GetValue(), typeutil.QueryNodeRole)))
	require.NoError(t, initcore.InitMmapManager(paramtable.Get(), 1))
	require.NoError(t, initcore.InitTieredStorage(paramtable.Get()))
	params := paramtable.Get()
	serving, native := &params.ProxyCfg.EnablePredicateOptimization, &params.CommonCfg.EnabledOptimizeExpr
	servingBefore, nativeBefore := serving.GetValue(), native.GetValue()
	require.NoError(t, params.Save(serving.Key, "false"))
	t.Cleanup(func() {
		require.NoError(t, params.Save(serving.Key, servingBefore))
		require.NoError(t, params.Save(native.Key, nativeBefore))
	})
	schema := &schemapb.CollectionSchema{
		Name:   "predicate_elements",
		Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}},
		StructArrayFields: []*schemapb.StructArrayFieldSchema{{FieldID: 102, Name: "items", Fields: []*schemapb.FieldSchema{
			{
				FieldID: 101, Name: "items[price]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64,
				TypeParams: []*commonpb.KeyValuePair{{Key: "max_capacity", Value: "100"}},
			},
		}}},
	}
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)
	collection, err := segcore.CreateCCollection(&segcore.CreateCCollectionRequest{CollectionID: 804, Schema: schema})
	require.NoError(t, err)
	defer collection.Release()
	segment, err := segcore.CreateCSegment(&segcore.CreateCSegmentRequest{Collection: collection, SegmentID: 804, SegmentType: segcore.SegmentTypeGrowing})
	require.NoError(t, err)
	defer segment.Release()
	long := func(v ...int64) *schemapb.ScalarField {
		return &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: v}}}
	}
	ctx := context.Background()
	_, err = segment.Insert(ctx, &segcore.InsertRequest{
		RowIDs: []int64{0, 1, 2}, Timestamps: []uint64{1, 1, 1},
		Record: &segcorepb.InsertRecord{NumRows: 3, FieldsData: []*schemapb.FieldData{
			{FieldId: 100, Type: schemapb.DataType_Int64, Field: &schemapb.FieldData_Scalars{Scalars: long(30, 10, 20)}},
			{FieldId: 101, Type: schemapb.DataType_Array, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_ArrayData{ArrayData: &schemapb.ArrayArray{
					ElementType: schemapb.DataType_Int64,
					Data:        []*schemapb.ScalarField{long(60, 10, 80), long(10, 60, 70, 80), long(10, 20)},
				}},
			}}},
		}},
	})
	require.NoError(t, err)
	validate := func(predicate *planpb.Expr) error {
		plan, err := newNativePlan(collection, predicate)
		if err == nil {
			plan.Delete()
		}
		return err
	}
	for _, nativeEnabled := range []bool{false, true} {
		require.NoError(t, params.Save(native.Key, fmt.Sprint(nativeEnabled)))
		_, err := planparserv2.ParseExpr(helper, "not element_filter(items, $[price] > 50)", nil)
		require.Error(t, err)
		for _, test := range []struct {
			text string
			want map[int64][]int32
		}{
			{"element_filter(items, $[price] > 50)", map[int64][]int32{0: {0, 2}, 1: {1, 2, 3}}},
			{"pk > 15 and element_filter(items, $[price] > 50)", map[int64][]int32{0: {0, 2}}},
		} {
			t.Run(fmt.Sprintf("%s/native=%t", test.text, nativeEnabled), func(t *testing.T) {
				source, err := planparserv2.ParseExpr(helper, test.text, nil)
				require.NoError(t, err)
				require.NotNil(t, source.GetElementFilterExpr())
				candidate, err := builtin.Optimize(source, helper, validate)
				require.NoError(t, err)
				require.NotNil(t, candidate)
				native, err := retrieveElementFilterRows(ctx, collection, segment, source)
				require.NoError(t, err)
				require.Equal(t, test.want, native)
				optimized, err := retrieveElementFilterRows(ctx, collection, segment, candidate)
				require.NoError(t, err)
				require.Equal(t, native, optimized)
			})
		}
	}
}

// retrieveElementFilterRows evaluates one element_filter plan against the shared
// segment and returns the per-row element offsets, so native and optimized plans
// can be compared for parity.
func retrieveElementFilterRows(ctx context.Context, collection *segcore.CCollection, segment segcore.CSegment, predicate *planpb.Expr) (map[int64][]int32, error) {
	plan, err := newNativePlan(collection, predicate)
	if err != nil {
		return nil, err
	}
	defer plan.Delete()
	if err := plan.EnableCandidateMode(); err != nil {
		return nil, err
	}
	result, err := segment.RetrieveAsArrow(ctx, plan)
	if err != nil {
		return nil, err
	}
	defer result.Release()
	header, record, err := result.GetResult()
	if err != nil {
		return nil, err
	}
	defer record.Release()
	if !header.ElementLevel {
		return nil, fmt.Errorf("expected element-level result")
	}
	offsets := record.Column(0).(*array.Int64)
	lists := record.Column(1).(*array.List)
	values := lists.ListValues().(*array.Int32)
	got := make(map[int64][]int32)
	for i := 0; i < int(record.NumRows()); i++ {
		start, end := lists.ValueOffsets(i)
		got[offsets.Value(i)] = append([]int32(nil), values.Int32Values()[start:end]...)
	}
	return got, nil
}

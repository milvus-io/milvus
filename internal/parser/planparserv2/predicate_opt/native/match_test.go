package native

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2"
	builtin "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/orchestration"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagecommon"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/segcorepb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type scopedArrayFixture struct {
	collection   *segcore.CCollection
	helper       *typeutil.SchemaHelper
	segments     map[string]segcore.CSegment
	values       [][]int64
	elementValid [][]bool
	rowValid     []bool
}

func newScopedArrayFixture(t *testing.T) scopedArrayFixture {
	t.Helper()
	paramtable.Init()
	params := paramtable.Get()
	root := nativeStorageRoot
	for _, setting := range []struct {
		item  *paramtable.ParamItem
		value string
	}{
		{&params.CommonCfg.StorageType, "local"},
		{&params.LocalStorageCfg.Path, root},
		{&params.ProxyCfg.EnablePredicateOptimization, "false"},
		{&params.CommonCfg.EnabledOptimizeExpr, "false"},
	} {
		old := setting.item.SwapTempValue(setting.value)
		t.Cleanup(func() { setting.item.SwapTempValue(old) })
	}
	initcore.InitExecExpressionFunctionFactory()
	require.NoError(t, initcore.InitLocalChunkManager(filepath.Join(root, typeutil.QueryNodeRole)))
	require.NoError(t, initcore.InitRemoteChunkManager(params))
	require.NoError(t, initcore.InitLocalArrowFileSystem(root))
	require.NoError(t, initcore.InitMmapManager(params, 1))
	require.NoError(t, initcore.InitTieredStorage(params))
	schema := &schemapb.CollectionSchema{Name: "predicate_match", Fields: []*schemapb.FieldSchema{
		{FieldID: 0, Name: "RowID", DataType: schemapb.DataType_Int64},
		{FieldID: 1, Name: "Timestamp", DataType: schemapb.DataType_Int64},
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
	}, StructArrayFields: []*schemapb.StructArrayFieldSchema{{FieldID: 102, Name: "items", Nullable: true, Fields: []*schemapb.FieldSchema{{
		FieldID: 101, Name: "items[price]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, Nullable: true, ElementNullable: true,
		TypeParams: []*commonpb.KeyValuePair{{Key: "max_capacity", Value: "100"}},
	}}}}}
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)
	collection, err := segcore.CreateCCollection(&segcore.CreateCCollectionRequest{CollectionID: 805, Schema: schema})
	require.NoError(t, err)
	t.Cleanup(collection.Release)
	// Invalid element slots deliberately contain a matching value to expose ignored validity.
	values := [][]int64{{}, {}, {25}, {3, 20}, {21, 22}, {0, 4, 8, 7}, {25, 25}, {25, 3}, {1, 3}, {20}}
	elementValid := [][]bool{{}, {}, {false}, {true, true}, {true, true}, {true, true, true, true}, {false, true}, {false, true}, {true, true}, {true}}
	rowValid := []bool{true, false, true, true, true, true, true, true, true, true}
	ids, timestamps := make([]int64, len(values)), make([]uint64, len(values))
	times := make([]int64, len(values))
	rows := make([]*schemapb.ScalarField, len(values))
	long := func(v []int64) *schemapb.ScalarField {
		return &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: v}}}
	}
	for i := range values {
		ids[i] = int64(i)
		timestamps[i] = 1
		times[i] = 1
		rows[i] = long(values[i])
		rows[i].ValidData = elementValid[i]
	}
	growing, err := segcore.CreateCSegment(&segcore.CreateCSegmentRequest{Collection: collection, SegmentID: 805, SegmentType: segcore.SegmentTypeGrowing})
	require.NoError(t, err)
	t.Cleanup(growing.Release)
	ctx := context.Background()
	_, err = growing.Insert(ctx, &segcore.InsertRequest{RowIDs: ids, Timestamps: timestamps, Record: &segcorepb.InsertRecord{NumRows: int64(len(rows)), FieldsData: []*schemapb.FieldData{
		{FieldId: 100, Type: schemapb.DataType_Int64, Field: &schemapb.FieldData_Scalars{Scalars: long(ids)}},
		{FieldId: 101, Type: schemapb.DataType_Array, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{ValidData: rowValid, Data: &schemapb.ScalarField_ArrayData{ArrayData: &schemapb.ArrayArray{ElementType: schemapb.DataType_Int64, Data: rows}}}}},
	}}})
	require.NoError(t, err)
	// V3 preserves both row and element validity; the V1 binlog writer rejects nullable elements.
	config := &indexpb.StorageConfig{StorageType: "local", RootPath: root}
	base := filepath.Join(root, "insert_log/805/1/806")
	arrowSchema := arrow.NewSchema([]arrow.Field{
		{Name: "0", Type: arrow.PrimitiveTypes.Int64},
		{Name: "1", Type: arrow.PrimitiveTypes.Int64},
		{Name: "100", Type: arrow.PrimitiveTypes.Int64},
		{Name: "101", Type: arrow.ListOf(arrow.PrimitiveTypes.Int64), Nullable: true},
	}, nil)
	writer, err := packed.NewFFIPackedWriter(base, arrowSchema, []storagecommon.ColumnGroup{{Columns: []int{0, 1, 2, 3}, GroupID: storagecommon.DefaultShortColumnGroupID}}, config, nil)
	require.NoError(t, err)
	builder := array.NewRecordBuilder(memory.DefaultAllocator, arrowSchema)
	defer builder.Release()
	builder.Field(0).(*array.Int64Builder).AppendValues(ids, nil)
	builder.Field(1).(*array.Int64Builder).AppendValues(times, nil)
	builder.Field(2).(*array.Int64Builder).AppendValues(ids, nil)
	lists := builder.Field(3).(*array.ListBuilder)
	elements := lists.ValueBuilder().(*array.Int64Builder)
	for i := range rows {
		lists.Append(rowValid[i])
		if rowValid[i] {
			elements.AppendValues(values[i], elementValid[i])
		}
	}
	record := builder.NewRecord()
	defer record.Release()
	require.NoError(t, writer.WriteRecordBatch(record))
	files, err := writer.Close()
	require.NoError(t, err)
	defer files.Destroy()
	manifest, err := packed.CommitManifestUpdates(packed.MarshalManifestPath(base, packed.ManifestEarliest), config, &packed.ManifestUpdates{NewFiles: files})
	require.NoError(t, err)
	sealed, err := segcore.CreateCSegment(&segcore.CreateCSegmentRequest{Collection: collection, SegmentID: 806, SegmentType: segcore.SegmentTypeSealed, LoadInfo: &querypb.SegmentLoadInfo{CollectionID: 805, PartitionID: 1, SegmentID: 806, NumOfRows: int64(len(rows)), ManifestPath: manifest, StorageVersion: storage.StorageV3}})
	require.NoError(t, err)
	t.Cleanup(sealed.Release)
	require.NoError(t, sealed.Load(ctx))

	return scopedArrayFixture{collection, helper, map[string]segcore.CSegment{"growing": growing, "sealed": sealed}, values, elementValid, rowValid}
}

func TestPredicateNativeMatch(t *testing.T) {
	fixture := newScopedArrayFixture(t)
	collection, helper := fixture.collection, fixture.helper
	values, elementValid, rowValid := fixture.values, fixture.elementValid, fixture.rowValid
	params := paramtable.Get()

	// The oracle counts definite-TRUE elements; null rows match neither result nor negation.
	type matchCase struct {
		name, text string
		matches    func(int) bool
		reduces    bool
	}
	// Comparisons can only hit valid elements. Null tests instead count
	// validity bits directly, never inspecting an invalid slot's payload.
	validOnly := func(truth func(int64) bool) func(int, int) bool {
		return func(row, index int) bool {
			return elementValid[row][index] && truth(values[row][index])
		}
	}
	isNull := func(row, index int) bool { return !elementValid[row][index] }
	isNotNull := func(row, index int) bool { return elementValid[row][index] }
	var cases []matchCase
	for _, body := range []struct {
		name, text string
		hit        func(int, int) bool
		reduces    bool
	}{
		{"bounds", "$[price] > 10 AND $[price] > 20", validOnly(func(v int64) bool { return v > 20 }), true},
		{"membership", "$[price] == 1 OR $[price] == 3", validOnly(func(v int64) bool { return v == 1 || v == 3 }), true},
		{"repeated membership", "$[price] IN [3, 1, 3]", validOnly(func(v int64) bool { return v == 1 || v == 3 }), false},
		{"compact union", "(4 <= $[price] <= 6) OR (0 <= $[price] <= 3) OR (8 <= $[price] <= 9)", validOnly(func(v int64) bool { return v >= 0 && v <= 6 || v >= 8 && v <= 9 }), true},
		{"inner not", "NOT ($[price] > 10 AND $[price] > 20)", validOnly(func(v int64) bool { return v <= 20 }), true},
		{"contradictory equalities", "$[price] == 1 AND $[price] == 3", validOnly(func(int64) bool { return false }), true},
		{"contradictory bounds", "$[price] > 10 AND $[price] < 5", validOnly(func(int64) bool { return false }), true},
		{"negated contradiction", "NOT ($[price] == 1 AND $[price] == 3)", validOnly(func(int64) bool { return true }), false},
		{"is null", "$[price] IS NULL", isNull, false},
		{"is not null", "$[price] IS NOT NULL", isNotNull, false},
		{"not is null", "NOT ($[price] IS NULL)", isNotNull, true},
		{"not is not null", "NOT ($[price] IS NOT NULL)", isNull, true},
	} {
		for _, mode := range []string{"any", "all", "least", "most", "exact"} {
			thresholds := []int{0}
			switch mode {
			case "least":
				thresholds = []int{1, 2, 5}
			case "most", "exact":
				thresholds = []int{0, 1, 2, 5}
			}
			for _, threshold := range thresholds {
				suffix := ""
				if mode != "any" && mode != "all" {
					suffix = fmt.Sprintf(", threshold=%d", threshold)
				}
				cases = append(cases, matchCase{name: fmt.Sprintf("%s/%s/%d", body.name, mode, threshold), text: fmt.Sprintf("match_%s(items, %s%s)", mode, body.text, suffix), reduces: body.reduces, matches: func(row int) bool {
					hits := 0
					for j := range elementValid[row] {
						if body.hit(row, j) {
							hits++
						}
					}
					switch mode {
					case "any":
						return hits > 0
					case "all":
						return hits == len(values[row])
					case "least":
						return hits >= threshold
					case "most":
						return hits <= threshold
					default:
						return hits == threshold
					}
				}})
			}
		}
	}
	cases = append(cases,
		matchCase{name: "sibling scopes", text: "MATCH_ANY(items, $[price] < 5) AND MATCH_ANY(items, $[price] > 10)", matches: func(row int) bool { return row == 3 }},
		matchCase{name: "true body", text: "MATCH_ALL(items, 1 == 1)", matches: func(int) bool { return true }},
		matchCase{name: "false body", text: "MATCH_EXACT(items, 1 == 2, threshold=0)", matches: func(int) bool { return true }},
	)
	for _, tc := range cases {
		cases = append(cases, matchCase{
			name: "outer not/" + tc.name, text: "NOT (" + tc.text + ")", reduces: tc.reduces,
			matches: func(row int) bool { return !tc.matches(row) },
		})
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			params.ProxyCfg.EnablePredicateOptimization.SwapTempValue("false")
			source, err := planparserv2.ParseExpr(helper, tc.text, nil)
			require.NoError(t, err)
			snapshot := proto.Clone(source)
			validations := 0
			candidate, err := builtin.Optimize(source, helper, func(expr *planpb.Expr) error {
				validations++
				plan, err := newNativePlan(collection, expr)
				if err == nil {
					plan.Delete()
				}
				return err
			})
			require.NoError(t, err)
			require.Equal(t, 1, validations)
			if tc.reduces {
				require.False(t, proto.Equal(source, candidate), "expected an actual reduction")
			}
			params.ProxyCfg.EnablePredicateOptimization.SwapTempValue("true")
			params.CommonCfg.EnabledOptimizeExpr.SwapTempValue("true")
			served, err := planparserv2.ParseExpr(helper, tc.text, nil)
			params.CommonCfg.EnabledOptimizeExpr.SwapTempValue("false")
			require.NoError(t, err)
			require.True(t, proto.Equal(candidate, served))
			require.True(t, proto.Equal(snapshot, source))
			var yes, no []int64
			for row := range values {
				if rowValid[row] {
					if tc.matches(row) {
						yes = append(yes, int64(row))
					} else {
						no = append(no, int64(row))
					}
				}
			}
			for name, segment := range fixture.segments {
				t.Run(name, func(t *testing.T) {
					for stage, expr := range map[string]*planpb.Expr{"original": source, "typed": candidate, "served": served} {
						require.Equal(t, yes, retrieveNative(t, collection, segment, expr), stage+" true")
						negated := &planpb.Expr{Expr: &planpb.Expr_UnaryExpr{UnaryExpr: &planpb.UnaryExpr{Op: planpb.UnaryExpr_Not, Child: expr}}}
						require.Equal(t, no, retrieveNative(t, collection, segment, negated), stage+" false")
					}
				})
			}
		})
	}
}

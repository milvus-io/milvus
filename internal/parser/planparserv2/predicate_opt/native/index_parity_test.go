package native

import (
	"context"
	"math"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks/util/mock_segcore"
	"github.com/milvus-io/milvus/internal/parser/planparserv2"
	builtin "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/orchestration"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/indexcgowrapper"
	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/segcorepb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestPredicateNativeScalarIndexParity(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	root := nativeStorageRoot
	settings := []*paramtable.ParamItem{
		&params.CommonCfg.StorageType, &params.LocalStorageCfg.Path,
		&params.ProxyCfg.EnablePredicateOptimization,
		&params.CommonCfg.EnabledOptimizeExpr,
	}
	values := []string{"local", root, "false", "false"}
	for i, setting := range settings {
		old := setting.SwapTempValue(values[i])
		t.Cleanup(func() { setting.SwapTempValue(old) })
	}
	initcore.InitExecExpressionFunctionFactory()
	require.NoError(t, initcore.InitLocalChunkManager(filepath.Join(root, typeutil.QueryNodeRole)))
	require.NoError(t, initcore.InitRemoteChunkManager(params))
	require.NoError(t, initcore.InitLocalArrowFileSystem(root))
	require.NoError(t, initcore.InitMmapManager(params, 1))
	require.NoError(t, initcore.InitTieredStorage(params))

	t.Run("int64", func(t *testing.T) {
		field := &storage.Int64FieldData{Data: []int64{math.MinInt64, 0, 1, 2, 9007199254740992, 9007199254740993, math.MaxInt64, 0}, Nullable: true, ValidData: []bool{true, true, true, true, true, true, true, false}}
		tests := []indexPredicate{
			{"negated equality", "not (x == 1)", []int64{0, 1, 3, 4, 5, 6}, []int64{2}, true},
			{"in_predicate", "x in [1] and x in [1, 2]", []int64{2}, []int64{0, 1, 3, 4, 5, 6}, true},
			{"nullable guard", "x is null or x > 1", []int64{3, 4, 5, 6, 7}, []int64{0, 1, 2}, false},
			{"large integers", "x > 9007199254740992 and x != 9223372036854775807", []int64{5}, []int64{0, 1, 2, 3, 4, 6}, false},
		}
		for i, indexType := range []string{"INVERTED", "BITMAP", "STL_SORT"} {
			t.Run(indexType, func(t *testing.T) {
				checkIndexedPredicates(t, 870+int64(i)*4, indexType, schemapb.DataType_Int64, field, tests)
			})
		}
	})
	t.Run("varchar", func(t *testing.T) {
		field := &storage.StringFieldData{
			Data: []string{"b", "a", "c", "", "b", "c", "a", ""}, DataType: schemapb.DataType_VarChar,
			Nullable: true, ValidData: []bool{true, true, true, true, true, true, true, false},
		}
		checkIndexedPredicates(t, 830, "INVERTED", schemapb.DataType_VarChar, field, []indexPredicate{
			{"repeated strings", `x in ["b", "a", "b"]`, []int64{0, 1, 4, 6}, []int64{2, 3, 5}, true},
		})
	})
	t.Run("bool", func(t *testing.T) {
		field := &storage.BoolFieldData{
			Data:     []bool{true, false, false, true, true, false, true, false},
			Nullable: true, ValidData: []bool{true, true, true, true, true, true, true, false},
		}
		checkIndexedPredicates(t, 840, "INVERTED", schemapb.DataType_Bool, field, []indexPredicate{
			{"repeated booleans", "x in [true, false, true]", []int64{0, 1, 2, 3, 4, 5, 6}, nil, true},
		})
	})
	t.Run("json", func(t *testing.T) {
		field := &storage.JSONFieldData{
			Data:     [][]byte{[]byte(`{"a":"v"}`), []byte(`{"a":"other"}`), []byte(`{}`), []byte(`{"a":null}`), []byte(`{"a":1}`), []byte(`{"a":[]}`), []byte(`{"a":false}`), nil},
			Nullable: true, ValidData: []bool{true, true, true, true, true, true, true, false},
		}
		checkIndexedPredicates(t, 820, "INVERTED", schemapb.DataType_JSON, field, []indexPredicate{
			{"repeated strings", `x["a"] in ["v", "a", "v"]`, []int64{0}, []int64{1}, true},
			{"singleton term", `x["a"] in ["v"]`, []int64{0}, []int64{1}, true},
			{"equality", `x["a"] == "v"`, []int64{0}, []int64{1}, false},
		})
	})
	t.Run("integer array", func(t *testing.T) {
		row := func(values ...int64) *schemapb.ScalarField {
			return &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: values}}}
		}
		field := &storage.ArrayFieldData{
			ElementType: schemapb.DataType_Int64, Nullable: true,
			ValidData: []bool{true, true, true, true, true, true, false, true},
			Data:      []*schemapb.ScalarField{row(1), row(), row(2), row(1, 2), row(0), row(), row(), row(3)},
		}
		checkIndexedPredicates(t, 860, "BITMAP", schemapb.DataType_Array, field, []indexPredicate{
			{"grouped contains", "array_contains(x, 1) or array_contains(x, 2)", []int64{0, 2, 3}, []int64{1, 4, 5, 7}, true},
		})
	})
	t.Run("float array", func(t *testing.T) {
		row := func(values ...float32) *schemapb.ScalarField {
			return &schemapb.ScalarField{Data: &schemapb.ScalarField_FloatData{FloatData: &schemapb.FloatArray{Data: values}}}
		}
		field := &storage.ArrayFieldData{
			ElementType: schemapb.DataType_Float, Nullable: true,
			ValidData: []bool{true, true, true, true, true, true, false, true},
			Data:      []*schemapb.ScalarField{row(1), row(), row(2), row(1, 2), row(0), row(), row(), row(3)},
		}
		checkIndexedPredicates(t, 850, "INVERTED", schemapb.DataType_Array, field, []indexPredicate{
			{"contains any", "array_contains_any(x, [1.0, 2.0, 1.0])", []int64{0, 2, 3}, []int64{1, 4, 5, 7}, false},
		})
	})
}

type indexPredicate struct {
	name, text          string
	trueRows, falseRows []int64
	requireRewrite      bool
}

func checkIndexedPredicates(t *testing.T, id int64, indexType string, kind schemapb.DataType, fieldData storage.FieldData, tests []indexPredicate) {
	t.Helper()
	schema := &schemapb.CollectionSchema{Name: "predicate_index", Fields: []*schemapb.FieldSchema{
		{FieldID: 0, Name: "RowID", DataType: schemapb.DataType_Int64},
		{FieldID: 1, Name: "Timestamp", DataType: schemapb.DataType_Int64},
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "x", DataType: kind, Nullable: true},
	}}
	if kind == schemapb.DataType_VarChar {
		schema.Fields[3].TypeParams = []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: "64"}}
	}
	if kind == schemapb.DataType_Array {
		schema.Fields[3].ElementType = fieldData.(*storage.ArrayFieldData).ElementType
		schema.Fields[3].TypeParams = []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "4"}}
	}
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)
	ctx := context.Background()
	root := nativeStorageRoot
	manager := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	data := &storage.InsertData{Data: map[int64]storage.FieldData{
		0:   &storage.Int64FieldData{Data: []int64{0, 1, 2, 3, 4, 5, 6, 7}},
		1:   &storage.Int64FieldData{Data: []int64{1, 1, 1, 1, 1, 1, 1, 1}},
		100: &storage.Int64FieldData{Data: []int64{0, 1, 2, 3, 4, 5, 6, 7}},
		101: fieldData,
	}}
	binlogs, _, err := mock_segcore.SaveBinLogWithData(ctx, id, 1, id, data, schema, manager)
	require.NoError(t, err)
	var fieldPath string
	// Omitting the scalar binlog makes the fallback column all NULL, so non-NULL matches require the index.
	var loadedBinlogs []*datapb.FieldBinlog
	for _, field := range binlogs {
		if field.GetFieldID() == 101 {
			require.Len(t, field.GetBinlogs(), 1)
			fieldPath = field.GetBinlogs()[0].GetLogPath()
		} else {
			loadedBinlogs = append(loadedBinlogs, field)
		}
	}
	require.NotEmpty(t, fieldPath)
	indexParams := []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: indexType}, {Key: common.LoadPriorityKey, Value: "HIGH"}}
	if kind == schemapb.DataType_JSON {
		indexParams = append(indexParams, &commonpb.KeyValuePair{Key: common.JSONPathKey, Value: "/a"}, &commonpb.KeyValuePair{Key: common.JSONCastTypeKey, Value: "VARCHAR"})
	}
	engine := segcore.GetIndexEngineInfo()
	index, err := indexcgowrapper.CreateIndex(ctx, &indexcgopb.BuildIndexInfo{
		BuildID: id, CollectionID: id, PartitionID: 1, SegmentID: id, NumRows: 8,
		CurrentIndexVersion: engine.CurrentIndexVersion, CurrentScalarIndexVersion: common.CurrentScalarIndexEngineVersion,
		FieldSchema: schema.Fields[3], InsertFiles: []string{fieldPath}, IndexParams: indexParams,
		StorageConfig: &indexcgopb.StorageConfig{StorageType: "local", RootPath: root},
	})
	require.NoError(t, err)
	defer index.Delete()
	stats, err := index.UpLoad()
	require.NoError(t, err)
	var indexPaths []string
	var indexSize int64
	for _, file := range stats.GetSerializedIndexInfos() {
		indexPaths = append(indexPaths, file.GetFileName())
		indexSize += file.GetFileSize()
	}
	require.NotEmpty(t, indexPaths)
	collection, err := segcore.CreateCCollection(&segcore.CreateCCollectionRequest{
		CollectionID: id, Schema: schema,
		IndexMeta: &segcorepb.CollectionIndexMeta{IndexMetas: []*segcorepb.FieldIndexMeta{{CollectionID: id, FieldID: 101, IndexParams: indexParams}}},
	})
	require.NoError(t, err)
	defer collection.Release()
	loadInfo := &querypb.SegmentLoadInfo{
		CollectionID: id, PartitionID: 1, SegmentID: id, NumOfRows: 8, BinlogPaths: loadedBinlogs,
		IndexInfos: []*querypb.FieldIndexInfo{{
			FieldID: 101, BuildID: id, IndexParams: indexParams,
			IndexFilePaths: indexPaths, IndexSize: indexSize, NumRows: 8,
			CurrentIndexVersion: engine.CurrentIndexVersion, CurrentScalarIndexVersion: common.CurrentScalarIndexEngineVersion,
		}},
	}
	segment, err := segcore.CreateCSegment(&segcore.CreateCSegmentRequest{
		Collection: collection, SegmentID: id, SegmentType: segcore.SegmentTypeSealed, LoadInfo: loadInfo,
	})
	require.NoError(t, err)
	defer segment.Release()
	require.NoError(t, segment.Load(ctx))

	// Run the same predicates on the original rows without an index, as well
	// as on the index-only segment and the all-NULL control below.
	rawInfo := proto.CloneOf(loadInfo)
	rawInfo.SegmentID = id + 2
	rawInfo.IndexInfos = nil
	rawInfo.BinlogPaths = binlogs
	raw, err := segcore.CreateCSegment(&segcore.CreateCSegmentRequest{
		Collection: collection, SegmentID: rawInfo.SegmentID, SegmentType: segcore.SegmentTypeSealed, LoadInfo: rawInfo,
	})
	require.NoError(t, err)
	defer raw.Release()
	require.NoError(t, raw.Load(ctx))

	controlInfo := proto.Clone(loadInfo).(*querypb.SegmentLoadInfo)
	controlInfo.SegmentID = id + 1
	controlInfo.IndexInfos = nil
	control, err := segcore.CreateCSegment(&segcore.CreateCSegmentRequest{
		Collection: collection, SegmentID: id + 1, SegmentType: segcore.SegmentTypeSealed, LoadInfo: controlInfo,
	})
	require.NoError(t, err)
	defer control.Release()
	require.NoError(t, control.Load(ctx))
	isNull, err := planparserv2.ParseExpr(helper, "x is null", nil)
	require.NoError(t, err)
	require.Equal(t, []int64{0, 1, 2, 3, 4, 5, 6, 7}, retrieveNative(t, collection, control, isNull))
	check := func(t *testing.T, test indexPredicate, indexed bool) {
		t.Helper()
		for _, polarity := range []struct {
			query string
			want  []int64
		}{{test.text, test.trueRows}, {"not (" + test.text + ")", test.falseRows}} {
			plans := indexPlans(t, collection, helper, polarity.query)
			if test.requireRewrite && polarity.query == test.text {
				require.False(t, proto.Equal(plans["disabled"], plans["enabled"]), polarity.query)
			}
			for name, plan := range plans {
				require.Equal(t, polarity.want, retrieveNative(t, collection, raw, plan), "%s raw: %s", name, polarity.query)
				if indexed {
					require.Equal(t, polarity.want, retrieveNative(t, collection, segment, plan), "%s index: %s", name, polarity.query)
				}
			}
		}
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) { check(t, test, true) })
	}
	if schema.Fields[3].ElementType == schemapb.DataType_Float {
		// An element index does not store positions. Empty arrays have no
		// first element and pass neither polarity, unlike containment.
		t.Run("subscript scan", func(t *testing.T) {
			check(t, indexPredicate{"subscript", "x[0] in [1.00000001, 2]", []int64{0, 2, 3}, []int64{4, 7}, true}, false)
		})
	}
}

func indexPlans(t *testing.T, collection *segcore.CCollection, helper *typeutil.SchemaHelper, query string) map[string]*planpb.Expr {
	t.Helper()
	source, err := planparserv2.ParseExpr(helper, query, nil)
	require.NoError(t, err)
	before := proto.Clone(source)
	candidate, err := builtin.Optimize(source, helper, func(predicate *planpb.Expr) error {
		plan, err := newNativePlan(collection, predicate)
		if err == nil {
			plan.Delete()
		}
		return err
	})
	require.NoError(t, err)
	require.NotNil(t, candidate)
	require.True(t, proto.Equal(before, source))
	serving := &paramtable.Get().ProxyCfg.EnablePredicateOptimization
	old := serving.SwapTempValue("true")
	defer serving.SwapTempValue(old)
	served, err := planparserv2.ParseExpr(helper, query, nil)
	require.NoError(t, err)
	require.True(t, proto.Equal(candidate, served), query)
	t.Logf("%s: changed=%t", query, !proto.Equal(source, served))
	return map[string]*planpb.Expr{"disabled": source, "enabled": served}
}

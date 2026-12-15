package loadresource

import (
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
)

func TestReopenColumnMatchesLoad(t *testing.T) {
	mapped := []*commonpb.KeyValuePair{{Key: common.MmapEnabledKey, Value: "true"}}
	heap := []*commonpb.KeyValuePair{{Key: common.MmapEnabledKey, Value: "false"}}
	schema := &schemapb.CollectionSchema{Properties: mapped, Fields: []*schemapb.FieldSchema{
		{FieldID: common.RowIDField, Name: "RowID", DataType: schemapb.DataType_Int64},
		{FieldID: common.TimeStampField, Name: "Timestamp", DataType: schemapb.DataType_Int64},
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "str", DataType: schemapb.DataType_VarChar, TypeParams: heap},
		{FieldID: 102, Name: "json", DataType: schemapb.DataType_JSON},
		{FieldID: 103, Name: "vec", DataType: schemapb.DataType_FloatVector, TypeParams: mapped},
		{FieldID: 104, Name: "arr", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int32},
		{FieldID: 105, Name: "bool", DataType: schemapb.DataType_Bool, Nullable: true},
		{FieldID: 106, Name: "sparse", DataType: schemapb.DataType_SparseFloatVector},
		{FieldID: 107, Name: "mapped", DataType: schemapb.DataType_Int32, TypeParams: mapped},
		{FieldID: 108, Name: "unchanged", DataType: schemapb.DataType_Int64},
	}}
	scalar := SegmentLoadingEstimateOptions{MmapScalarField: true}
	vector := SegmentLoadingEstimateOptions{MmapVectorField: true}
	interim := SegmentLoadingEstimateOptions{EnableInterimSegmentIndex: true, TempSegmentIndexFactor: 1.5}
	growing := interim
	growing.GrowingMmapEnabled = true
	for _, tc := range []struct {
		name         string
		fields       []int64
		options      SegmentLoadingEstimateOptions
		memory, disk uint64
	}{
		{"fixed collection mmap", []int64{100}, vector, 64, 0},
		{"field heap", []int64{101}, scalar, 128, 0},
		{"JSON", []int64{102}, vector, 128, 0},
		{"mapped JSON", []int64{102}, scalar, 0, 64},
		{"vector node option", []int64{103}, scalar, 64, 0},
		{"mapped vector", []int64{103}, vector, 0, 64},
		{"array", []int64{104}, vector, 64, 0},
		{"mapped bool", []int64{105}, scalar, 0, 64},
		{"sparse interim", []int64{106}, interim, 160, 0},
		{"growing mmap", []int64{106}, growing, 64, 0},
		{"field mmap", []int64{107}, vector, 0, 64},
		{"mixed", []int64{103, 101, 104, 105, 106}, scalar, 128, 0},
		{"system", []int64{common.RowIDField, common.TimeStampField}, scalar, 32, 64},
		{"timestamp mixed", []int64{common.TimeStampField, 101}, scalar, 160, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			check := func(info *querypb.SegmentLoadInfo, actions ReopenActions) {
				t.Helper()
				want, err := EstimateSegmentLoadingResource(t.Context(), schema, info, tc.options, nil)
				require.NoError(t, err)
				require.Equal(t, SegmentResourceUsage{MemoryBytes: tc.memory, DiskBytes: tc.disk}, want)
				// Only the reopen target contains the large reused group.
				if info.GetStorageVersion() == storage.StorageV2 {
					info.BinlogPaths = append(info.BinlogPaths, &datapb.FieldBinlog{FieldID: 108, Binlogs: []*datapb.Binlog{{MemorySize: 1 << 30}}})
				} else {
					stats := info.Stats.LoadResource
					stats.ColumnGroups = append(stats.ColumnGroups, &datapb.ColumnGroupStatistics{GroupId: 8, FieldIds: []int64{108}, MemorySize: 1 << 30})
				}
				got, reason, err := EstimateReopenResource(t.Context(), schema, info, actions, tc.options, nil)
				require.NoError(t, err)
				require.Empty(t, reason)
				require.Equal(t, want, got)
			}
			check(&querypb.SegmentLoadInfo{StorageVersion: storage.StorageV2, BinlogPaths: []*datapb.FieldBinlog{{
				FieldID: 20, ChildFields: tc.fields, Binlogs: []*datapb.Binlog{{EntriesNum: 3, MemorySize: 48}, {EntriesNum: 1, MemorySize: 16}},
			}}}, ReopenActions{Binlogs: []int64{20}})
			check(&querypb.SegmentLoadInfo{StorageVersion: storage.StorageV3, ManifestPath: "manifest", NumOfRows: 4, Stats: &datapb.Statistics{
				LoadResource: &datapb.LoadResourceStatistics{ColumnGroups: []*datapb.ColumnGroupStatistics{{GroupId: 45, FieldIds: tc.fields, MemorySize: 64}}},
			}}, ReopenActions{Groups: [][]int64{tc.fields, tc.fields}})
		})
	}
}

func TestReopenIndexMatchesLoad(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "vec", DataType: schemapb.DataType_FloatVector}}}
	index := &querypb.FieldIndexInfo{
		FieldID: 100, IndexID: 4, BuildID: 66, IndexVersion: 2, IndexSize: 200,
		IndexFilePaths: []string{"i"}, IndexParams: []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: "GPU_IVF_FLAT"}, {Key: common.MetricTypeKey, Value: "L2"},
		},
	}
	info := &querypb.SegmentLoadInfo{IndexInfos: []*querypb.FieldIndexInfo{index}, BinlogPaths: []*datapb.FieldBinlog{{
		FieldID: 100, Binlogs: []*datapb.Binlog{{MemorySize: 64}},
	}}}
	options := SegmentLoadingEstimateOptions{EnableInterimSegmentIndex: true, TempSegmentIndexFactor: 2}
	peak := IndexResourceUsage{MaxMemoryBytes: 500, MaxDiskBytes: 120}
	actions := ReopenActions{Indexes: []ReopenIndex{indexIdentity(index)}, Binlogs: []int64{100}}
	for _, hasRaw := range []bool{false, true} {
		peak.HasRawData = hasRaw
		mock := mockey.Mock(EstimateIndexLoadResourceWithRunner).Return(peak, nil).Build()
		want, err := EstimateSegmentLoadingResource(t.Context(), schema, info, options, nil)
		require.NoError(t, err)
		if hasRaw {
			// Load can skip raw data. A physical read explicitly in the plan still counts.
			require.Equal(t, uint64(500), want.MemoryBytes)
			want.MemoryBytes += 64
		}
		got, reason, err := EstimateReopenResource(t.Context(), schema, info, actions, options, nil)
		mock.UnPatch()
		require.NoError(t, err)
		require.Empty(t, reason)
		require.Equal(t, want, got)
	}
	// Reusing the artifact incurs neither an index peak nor an interim build.
	actions.Indexes = nil
	got, reason, err := EstimateReopenResource(t.Context(), schema, info, actions, options, nil)
	require.NoError(t, err)
	require.Empty(t, reason)
	require.Equal(t, SegmentResourceUsage{MemoryBytes: 64}, got)
}

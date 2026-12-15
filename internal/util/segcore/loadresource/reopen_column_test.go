package loadresource

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
)

// Load the selected physical group alone as the reference. Unchanged columns
// and repeated projections of the same group must not change the charge.
func TestReopenColumnLoadParity(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
		{FieldID: 101, Name: "str", DataType: schemapb.DataType_VarChar},
		{FieldID: 102, Name: "json", DataType: schemapb.DataType_JSON},
		{FieldID: 103, Name: "vec", DataType: schemapb.DataType_FloatVector},
		{FieldID: 104, Name: "array", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64},
		{FieldID: 105, Name: "active", DataType: schemapb.DataType_Bool, Nullable: true},
		{FieldID: 106, Name: "sparse", DataType: schemapb.DataType_SparseFloatVector},
		{FieldID: 107, Name: "override", DataType: schemapb.DataType_Int32, TypeParams: []*commonpb.KeyValuePair{{Key: common.MmapEnabledKey, Value: "true"}}},
		{FieldID: 108, Name: "reused", DataType: schemapb.DataType_Int64},
		{FieldID: common.TimeStampField, Name: "timestamp", DataType: schemapb.DataType_Int64},
	}, Properties: []*commonpb.KeyValuePair{{Key: common.MmapEnabledKey, Value: "true"}}}
	reused := &datapb.FieldBinlog{FieldID: 21, ChildFields: []int64{108}, Binlogs: []*datapb.Binlog{{EntriesNum: 8, MemorySize: 4096}}}
	for _, tc := range []struct {
		name       string
		fields     []int64
		heap, disk uint64
	}{
		{"fixed", []int64{100}, 64, 0},
		{"varchar", []int64{101}, 128, 0},
		{"json", []int64{102}, 128, 0},
		{"vector", []int64{103}, 64, 0},
		{"array", []int64{104}, 64, 0},
		{"bool", []int64{105}, 64, 0},
		{"sparse", []int64{106}, 64, 0},
		{"override", []int64{107}, 0, 64},
		{"mixed", []int64{107, 104, 101}, 128, 0},
		{"timestamp", []int64{common.TimeStampField, 100}, 128, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			group := &datapb.FieldBinlog{FieldID: 20, ChildFields: tc.fields, Binlogs: []*datapb.Binlog{{EntriesNum: 8, MemorySize: 64}}}
			info := func(manifest bool, logs ...*datapb.FieldBinlog) *querypb.SegmentLoadInfo {
				if manifest {
					return &querypb.SegmentLoadInfo{StorageVersion: storage.StorageV3, NumOfRows: 8, ManifestPath: "manifest", Stats: &datapb.Statistics{LoadResource: storage.BuildLoadResourceStatistics(logs)}}
				}
				return &querypb.SegmentLoadInfo{StorageVersion: storage.StorageV2, NumOfRows: 8, BinlogPaths: logs}
			}
			for _, manifest := range []bool{false, true} {
				actions := ReopenActions{Binlogs: []int64{20}}
				if manifest {
					actions = ReopenActions{Groups: [][]int64{tc.fields, tc.fields}}
				}
				for _, mmap := range []bool{false, true} {
					opts := SegmentLoadingEstimateOptions{MmapScalarField: mmap, MmapVectorField: mmap}
					full, err := EstimateSegmentLoadingResource(t.Context(), schema, info(manifest, group), opts, nil)
					require.NoError(t, err)
					if !mmap {
						require.Equal(t, SegmentResourceUsage{MemoryBytes: tc.heap, DiskBytes: tc.disk}, full)
					} else {
						want := SegmentResourceUsage{DiskBytes: 64}
						if tc.name == "timestamp" {
							want.MemoryBytes = 8 * 8
						}
						require.Equal(t, want, full)
					}
					incremental, reason, err := EstimateReopenResource(t.Context(), schema, info(manifest, group, reused), actions, opts, nil)
					require.NoError(t, err)
					require.Empty(t, reason)
					require.Equal(t, full, incremental, "manifest=%t mmap=%t", manifest, mmap)
				}
			}
		})
	}
}

func TestReopenUnsupportedColumnFallback(t *testing.T) {
	field := &schemapb.FieldSchema{FieldID: 100, Name: "items", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, ElementNullable: true}
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{field}}
	log := &datapb.FieldBinlog{FieldID: 20, ChildFields: []int64{100}, Binlogs: []*datapb.Binlog{{MemorySize: 64, EntriesNum: 8}}}
	info := &querypb.SegmentLoadInfo{StorageVersion: storage.StorageV2, BinlogPaths: []*datapb.FieldBinlog{log}}
	check := func() {
		t.Helper()
		got, reason, err := EstimateReopenResource(t.Context(), schema, info, ReopenActions{Binlogs: []int64{20}}, SegmentLoadingEstimateOptions{}, nil)
		require.NoError(t, err)
		require.NotEmpty(t, reason)
		require.Zero(t, got)
	}
	check() // Native list arrays retain the existing full fallback.
	log.ChildFields = []int64{common.TimeStampField}
	log.Binlogs[0].EntriesNum = 0
	check()
}

package loadresource

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
)

func TestReopenGroupPlacement(t *testing.T) {
	mmap := func(value string) []*commonpb.KeyValuePair {
		if value == "" {
			return nil
		}
		return []*commonpb.KeyValuePair{{Key: common.MmapEnabledKey, Value: value}}
	}
	for _, tc := range []struct {
		name              string
		collection, field string
		ids               []int64
		memory, disk      uint64
	}{
		{"collection scalar", "TrUe", "", []int64{100}, 100, 100},
		{"collection system", "true", "", []int64{common.TimeStampField}, 180, 100},
		{"collection vector", "false", "", []int64{101}, 200, 0},
		{"field disabled", "true", "false", []int64{100}, 200, 0},
		{"field enabled", "false", "true", []int64{100}, 100, 100},
		{"native spelling", "true", "1", []int64{100}, 200, 0},
		{"conflicting overrides", "true", "false", []int64{100, 101}, 200, 100},
		{"subset with vector default", "", "false", []int64{101, 100}, 200, 100},
		{"same collection policy", "true", "", []int64{100, 101}, 100, 100},
	} {
		t.Run(tc.name, func(t *testing.T) {
			schema := &schemapb.CollectionSchema{Properties: mmap(tc.collection), Fields: []*schemapb.FieldSchema{
				{FieldID: 100, DataType: schemapb.DataType_Int64, TypeParams: mmap(tc.field)},
				{FieldID: 101, DataType: schemapb.DataType_FloatVector},
			}}
			opts := SegmentLoadingEstimateOptions{MmapVectorField: true}
			info := &querypb.SegmentLoadInfo{StorageVersion: storage.StorageV2, NumOfRows: 10, BinlogPaths: []*datapb.FieldBinlog{{
				FieldID: 20, ChildFields: tc.ids, Binlogs: []*datapb.Binlog{{EntriesNum: 10, MemorySize: 100}},
			}}}
			check := func(actions ReopenActions) {
				t.Helper()
				usage, reason, err := EstimateReopenResource(t.Context(), schema, info, actions, opts, nil)
				require.NoError(t, err)
				require.Empty(t, reason)
				require.Equal(t, SegmentResourceUsage{MemoryBytes: tc.memory, DiskBytes: tc.disk}, usage)
			}
			check(ReopenActions{Binlogs: []int64{20}})
			info.Stats = &datapb.Statistics{LoadResource: storage.BuildLoadResourceStatistics(info.BinlogPaths)}
			info.StorageVersion, info.ManifestPath, info.BinlogPaths = storage.StorageV3, "manifest", nil
			check(ReopenActions{Groups: [][]int64{tc.ids, tc.ids}})
		})
	}
}

func TestReopenExpandedColumns(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, DataType: schemapb.DataType_Bool},
		{FieldID: 101, DataType: schemapb.DataType_Bool, Nullable: true},
		{FieldID: 102, DataType: schemapb.DataType_SparseFloatVector},
		reopenArrayField(schemapb.DataType_Int64, 1),
	}}
	schema.Fields[3].FieldID = 103
	opts := SegmentLoadingEstimateOptions{MmapVectorField: true}
	log := &datapb.Binlog{EntriesNum: 9}
	group := &datapb.FieldBinlog{Binlogs: []*datapb.Binlog{log}}
	check := func(fields []int64, size int64, memory, disk uint64) {
		t.Helper()
		log.MemorySize, group.ChildFields = size, fields
		var usage SegmentResourceUsage
		require.True(t, chargeReopenColumn(&usage, schema, group, opts))
		require.Equal(t, SegmentResourceUsage{MemoryBytes: memory, DiskBytes: disk}, usage)
	}
	check([]int64{100}, 2, 2+9, 0)
	opts.MmapScalarField = true
	check([]int64{100, 101}, 6, 6, 9+9+2)
	const sparseScratch = 16*9 + 8*10
	check([]int64{102}, 112, 112+sparseScratch, 112+4*10)
	opts.MmapScalarField = false
	check([]int64{101, 102}, 116, 116+sparseScratch+116+40+9+2, 116+40+9+2)
	const cache, target = 56*9 + 76 + 72, 77 + 72
	check([]int64{102, 103}, 200, 200+sparseScratch+cache+200+40+target, 200+40+target)
	log.EntriesNum = 0
	require.False(t, chargeReopenColumn(&SegmentResourceUsage{}, schema, group, opts))
	log.EntriesNum = math.MaxInt64
	require.False(t, chargeReopenColumn(&SegmentResourceUsage{}, schema, group, opts))
	group.ChildFields = []int64{102}
	require.False(t, chargeReopenColumn(&SegmentResourceUsage{}, schema, group, opts))
}

func TestReopenColumnExpansionOverflow(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, DataType: schemapb.DataType_Bool, Nullable: true},
	}}
	log := &datapb.Binlog{EntriesNum: math.MaxInt64, MemorySize: 16}
	group := &datapb.FieldBinlog{ChildFields: []int64{common.TimeStampField}, Binlogs: []*datapb.Binlog{log}}
	require.False(t, chargeReopenColumn(&SegmentResourceUsage{}, schema, group, SegmentLoadingEstimateOptions{}))

	group.ChildFields = []int64{100}
	log.EntriesNum = 9
	usage := SegmentResourceUsage{DiskBytes: math.MaxUint64 - 9}
	require.False(t, chargeReopenColumn(&usage, schema, group, SegmentLoadingEstimateOptions{MmapScalarField: true}))
}

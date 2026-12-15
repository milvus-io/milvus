package loadresource

import (
	"context"
	"math"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestReopenPhysicalReads(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: common.TimeStampField, Name: "Timestamp", DataType: schemapb.DataType_Int64},
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "name", DataType: schemapb.DataType_VarChar},
		{FieldID: 102, Name: "vec", DataType: schemapb.DataType_FloatVector},
	}}
	small := &datapb.FieldBinlog{FieldID: 20, ChildFields: []int64{100, 101}, Binlogs: []*datapb.Binlog{{MemorySize: 50}}}
	large := &datapb.FieldBinlog{FieldID: 102, Binlogs: []*datapb.Binlog{{MemorySize: 4096}}}
	log := &datapb.FieldBinlog{FieldID: 1, Binlogs: []*datapb.Binlog{{MemorySize: 32, EntriesNum: 4}}}
	info := &querypb.SegmentLoadInfo{StorageVersion: storage.StorageV2, NumOfRows: 4, BinlogPaths: []*datapb.FieldBinlog{small, large, log}}
	opts := SegmentLoadingEstimateOptions{MmapVectorField: true, DeltaDataExpansionFactor: 4}
	check := func(a ReopenActions, mem, disk uint64, fallback bool) {
		t.Helper()
		u, reason, err := EstimateReopenResource(t.Context(), schema, info, a, opts, nil)
		require.NoError(t, err)
		require.Equal(t, fallback, reason != "", reason)
		require.Equal(t, mem, u.MemoryBytes)
		require.Equal(t, disk, u.DiskBytes)
	}
	check(ReopenActions{}, 0, 0, false)
	check(ReopenActions{Fallback: "derived"}, 0, 0, true)
	opts.TieredEvictionEnabled = true
	check(ReopenActions{}, 0, 0, true)
	opts.TieredEvictionEnabled = false
	check(ReopenActions{Binlogs: []int64{1}}, 0, 0, true)
	check(ReopenActions{Groups: [][]int64{{1}}}, 0, 0, true)
	log.ChildFields = []int64{1}
	check(ReopenActions{Binlogs: []int64{20, 1}}, 164, 0, false)
	check(ReopenActions{Binlogs: []int64{102}}, 0, 4096, false)
	check(ReopenActions{Binlogs: []int64{100}}, 0, 0, true)
	large.Binlogs[0].MemorySize = 0
	check(ReopenActions{Binlogs: []int64{102}}, 0, 0, true)
	large.Binlogs[0].MemorySize = 4096
	info.BinlogPaths = append(info.BinlogPaths, small)
	check(ReopenActions{Binlogs: []int64{20}}, 0, 0, true)
	info.IsSorted = true
	info.Deltalogs = []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{EntriesNum: 1, MemorySize: 32, LogSize: 32}}}}
	check(ReopenActions{}, 128, 0, false)
	info.Deltalogs[0].Binlogs[0].MemorySize = 0
	check(ReopenActions{}, 0, 0, true)
	group := &datapb.ColumnGroupStatistics{GroupId: 73, FieldIds: []int64{101, 100}, MemorySize: 50}
	info = &querypb.SegmentLoadInfo{StorageVersion: storage.StorageV3, IsSorted: true, ManifestPath: "manifest", Stats: &datapb.Statistics{
		DeltaBinlogSize: 16, DeleteNumRows: 1, LoadResource: &datapb.LoadResourceStatistics{ColumnGroups: []*datapb.ColumnGroupStatistics{
			{GroupId: 0, FieldIds: []int64{102}, MemorySize: 4096}, group,
		}},
	}}
	check(ReopenActions{Groups: [][]int64{{100, 101}}}, 132, 0, false)
	// An eager read and multiple lazy projections share one group charge.
	check(ReopenActions{Groups: [][]int64{{100, 101}, {101, 100}, {100, 101}}}, 132, 0, false)
	check(ReopenActions{Groups: [][]int64{{102}, {100, 101}, {102}, {101, 100}}}, 132, 4096, false)
	require.Equal(t, []int64{101, 100}, group.FieldIds)
	check(ReopenActions{Groups: [][]int64{{100, 101}, {999}}}, 0, 0, true)
	check(ReopenActions{Groups: [][]int64{{100}}}, 0, 0, true)
	check(ReopenActions{Groups: [][]int64{{}}}, 0, 0, true)
	group.MemorySize = 0
	check(ReopenActions{Groups: [][]int64{{100, 101}}}, 0, 0, true)
	group.MemorySize = 50
	info.Stats.LoadResource.ColumnGroups[0] = &datapb.ColumnGroupStatistics{GroupId: 99, FieldIds: []int64{100, 101}, MemorySize: 70}
	check(ReopenActions{Groups: [][]int64{{101, 100}, {100, 101}}}, 0, 0, true)
	require.False(t, addPeak(&SegmentResourceUsage{MemoryBytes: math.MaxUint64}, 1, 0))
	group.FieldIds = []int64{888}
	check(ReopenActions{Groups: [][]int64{{888}}}, 0, 0, true)
	group.FieldIds = []int64{common.TimeStampField}
	check(ReopenActions{Groups: [][]int64{{common.TimeStampField}}}, 0, 0, true)
}

func TestReopenManifestWithRetainedBinlogs(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "value", DataType: schemapb.DataType_Int64},
	}}
	group := &datapb.ColumnGroupStatistics{GroupId: 7, FieldIds: []int64{101, 100}, MemorySize: 64}
	resource := &datapb.LoadResourceStatistics{ColumnGroups: []*datapb.ColumnGroupStatistics{group}}
	stats := &datapb.Statistics{LoadResource: resource, DeltaBinlogSize: 16, DeleteNumRows: 1}
	info := &querypb.SegmentLoadInfo{
		StorageVersion: storage.StorageV3, ManifestPath: "manifest", IsSorted: true, NumOfRows: 4, Stats: stats,
	}
	opts := SegmentLoadingEstimateOptions{}
	actions := ReopenActions{Groups: [][]int64{{100, 101}, {101, 100}}}
	check := func(a ReopenActions, want uint64, fallback bool) {
		t.Helper()
		usage, reason, err := EstimateReopenResource(t.Context(), schema, info, a, opts, nil)
		require.NoError(t, err)
		require.Equal(t, fallback, reason != "", reason)
		require.Equal(t, SegmentResourceUsage{MemoryBytes: want}, usage)
	}
	check(actions, 64+32, false)
	check(ReopenActions{}, 32, false) // L0 merge only.

	// Deliberately use different sizes to detect mixing the two sources.
	raw := &datapb.FieldBinlog{FieldID: 7, ChildFields: []int64{101, 100}, Binlogs: []*datapb.Binlog{{MemorySize: 4096}}}
	delta := &datapb.FieldBinlog{Binlogs: []*datapb.Binlog{{MemorySize: 512, EntriesNum: 32}}}
	info.BinlogPaths, info.Deltalogs = []*datapb.FieldBinlog{raw}, []*datapb.FieldBinlog{delta}
	check(actions, 64+32, false)
	check(ReopenActions{}, 32, false)
	check(ReopenActions{Binlogs: []int64{7}}, 0, true)
	require.Equal(t, []int64{101, 100}, raw.ChildFields)
	require.Equal(t, []int64{101, 100}, group.FieldIds)
	require.Equal(t, []int64{101, 100}, actions.Groups[1])
	logs, deltas := ResolveSegmentEstimateLogs(schema, info)
	require.Same(t, raw, logs[0])
	require.Same(t, delta, deltas[0])
	full, err := EstimateSegmentLoadingResource(t.Context(), schema, info, opts, nil)
	require.NoError(t, err)
	require.Equal(t, uint64(4096+2*512), full.MemoryBytes)

	group.MemorySize = 0
	check(actions, 0, true)
	group.MemorySize = 64
	resource.ColumnGroups = append(resource.ColumnGroups, &datapb.ColumnGroupStatistics{GroupId: 8, FieldIds: []int64{100, 101}, MemorySize: 32})
	check(actions, 0, true)
	resource.ColumnGroups = resource.ColumnGroups[:1]
	info.StorageVersion = storage.StorageV2
	check(actions, 0, true)
	info.StorageVersion = storage.StorageV3
	info.Stats = nil
	check(actions, 0, true)
	info.BinlogPaths = nil
	_, deltas = ResolveSegmentEstimateLogs(schema, info)
	require.Same(t, delta, deltas[0])
}

func TestReopenReplacementPeak(t *testing.T) {
	mockey.PatchConvey("only new builds are charged, with complete target context", t, func() {
		schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector}}}
		index := &querypb.FieldIndexInfo{FieldID: 101, IndexID: 4, BuildID: 66, IndexVersion: 2, IndexSize: 200, IndexFilePaths: []string{"i"}, IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "GPU_IVF_FLAT"}}}
		info := &querypb.SegmentLoadInfo{IndexInfos: []*querypb.FieldIndexInfo{{FieldID: 102, IndexID: 3}, index}}
		peak := IndexResourceUsage{MaxMemoryBytes: 500, MaxDiskBytes: 120}
		var failure error
		mockey.Mock(EstimateIndexLoadResourceWithRunner).To(func(_ context.Context, _ *schemapb.FieldSchema, target *querypb.SegmentLoadInfo, selected *querypb.FieldIndexInfo, _ Runner) (IndexResourceUsage, error) {
			require.Same(t, info, target)
			require.Same(t, index, selected)
			return peak, failure
		}).Build()
		actions := ReopenActions{Indexes: []ReopenIndex{{Field: 101, Index: 4, Build: 66, Version: 2}}}
		run := func() (SegmentResourceUsage, string, error) {
			return EstimateReopenResource(t.Context(), schema, info, actions, SegmentLoadingEstimateOptions{}, nil)
		}
		usage, reason, err := run()
		require.NoError(t, err)
		require.Empty(t, reason)
		require.Equal(t, SegmentResourceUsage{MemoryBytes: 500, DiskBytes: 120, FieldGPUMemoryBytes: []uint64{500}}, usage)
		schema.Fields = append(schema.Fields, &schemapb.FieldSchema{FieldID: 100, Name: "pk", IsPrimaryKey: true, DataType: schemapb.DataType_Int64})
		info.IsSorted = true
		info.StorageVersion = storage.StorageV3
		info.ManifestPath = "manifest"
		info.Stats = &datapb.Statistics{DeltaBinlogSize: 16, DeleteNumRows: 1, LoadResource: &datapb.LoadResourceStatistics{
			ColumnGroups: []*datapb.ColumnGroupStatistics{{FieldIds: []int64{101}, MemorySize: 50}},
		}}
		actions.Groups = [][]int64{{101}, {101}}
		usage, reason, err = run()
		require.NoError(t, err)
		require.Empty(t, reason)
		// The group contributes 50 bytes, the index 500, and delete replay 32.
		require.Equal(t, SegmentResourceUsage{MemoryBytes: 582, DiskBytes: 120, FieldGPUMemoryBytes: []uint64{500}}, usage)
		failure = merr.ErrServiceNotReady
		_, _, err = run()
		require.ErrorIs(t, err, failure)
		failure = nil
		peak = IndexResourceUsage{}
		_, reason, err = run()
		require.NoError(t, err)
		require.Equal(t, "missing index peak", reason)
		index.IndexSize = 0
		_, reason, err = run()
		require.NoError(t, err)
		require.Equal(t, "missing index size", reason)
		index.IndexSize = 200
		index.IndexVersion++
		_, reason, _ = run()
		require.NotEmpty(t, reason)
		index.IndexVersion--
		info.IndexInfos = append(info.IndexInfos, index)
		_, reason, _ = run()
		require.NotEmpty(t, reason)
	})
}

func TestReopenColumnFallbackAndLoadExtras(t *testing.T) {
	pk := &schemapb.FieldSchema{FieldID: 100, Name: "pk", IsPrimaryKey: true, DataType: schemapb.DataType_Int64}
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{pk, {FieldID: common.TimeStampField, Name: "Timestamp", DataType: schemapb.DataType_Int64}}}
	group := &datapb.FieldBinlog{FieldID: 20, ChildFields: []int64{100, 999, common.TimeStampField}, Binlogs: []*datapb.Binlog{{EntriesNum: 4, MemorySize: 64}}}
	info := &querypb.SegmentLoadInfo{
		StorageVersion: storage.StorageV2, IsSorted: true,
		BinlogPaths:      []*datapb.FieldBinlog{group},
		IndexInfos:       []*querypb.FieldIndexInfo{{FieldID: 999, IndexFilePaths: []string{"dropped"}}},
		Statslogs:        []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{MemorySize: 16}}}},
		Deltalogs:        []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{EntriesNum: 1, MemorySize: 16, LogSize: 16}}}},
		JsonKeyStatsLogs: map[int64]*datapb.JsonKeyStats{101: {MemorySize: 8}},
	}
	opts := SegmentLoadingEstimateOptions{JSONKeyStatsExpansionFactor: 2, DeltaDataExpansionFactor: 4}
	full := func(memory, disk uint64) {
		t.Helper()
		usage, err := EstimateSegmentLoadingResource(t.Context(), schema, info, opts, nil)
		require.NoError(t, err)
		require.Equal(t, SegmentResourceUsage{MemoryBytes: memory, DiskBytes: disk}, usage)
	}
	// Ordinary Load skips the dropped field, retaining stats, timestamp and delta costs.
	full(64+32+16+64+16, 0)
	opts.MmapJSONStats = true
	full(64+32+16+64, 16)
	opts.TieredEvictionEnabled = true
	full(32+16+64, 0)
	opts.TieredEvictionEnabled = false
	actions := ReopenActions{Binlogs: []int64{20}}
	check := func(want uint64, fallback bool) {
		t.Helper()
		usage, reason, err := EstimateReopenResource(t.Context(), schema, info, actions, opts, nil)
		require.NoError(t, err)
		require.Equal(t, fallback, reason != "")
		require.Equal(t, SegmentResourceUsage{MemoryBytes: want}, usage)
	}
	check(0, true)
	group.ChildFields = []int64{100, common.TimeStampField}
	check(64+32+64, false) // One replay, no second ordinary delta or reused stats.
	schema.Fields = append(schema.Fields, pk)
	check(0, true)
	_, err := EstimateSegmentLoadingResource(t.Context(), schema, info, opts, nil)
	require.Error(t, err)
}

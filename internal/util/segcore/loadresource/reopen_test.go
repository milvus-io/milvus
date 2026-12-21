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
		{FieldID: common.TimeStampField, Name: "timestamp", DataType: schemapb.DataType_Int64},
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
	large.FieldID = 888
	check(ReopenActions{Binlogs: []int64{888}}, 0, 0, true)
	large.FieldID = 102
	large.Binlogs[0].MemorySize = 0
	check(ReopenActions{Binlogs: []int64{102}}, 0, 0, true)
	large.Binlogs[0].MemorySize = 4096
	info.BinlogPaths = append(info.BinlogPaths, small)
	check(ReopenActions{Binlogs: []int64{20}}, 0, 0, true)
	info.Deltalogs = []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{MemorySize: 12, LogSize: 12}}}}
	check(ReopenActions{}, 0, 0, false)
	opts.EnableInterimSegmentIndex = true
	opts.TempSegmentIndexFactor = 1.5
	check(ReopenActions{Binlogs: []int64{102}}, 6144, 4096, false)
	opts.EnableInterimSegmentIndex = false
	group := &datapb.ColumnGroupStatistics{GroupId: 73, FieldIds: []int64{101, 100}, MemorySize: 50}
	info = &querypb.SegmentLoadInfo{StorageVersion: storage.StorageV3, ManifestPath: "manifest", Stats: &datapb.Statistics{
		DeltaBinlogSize: 12, LoadResource: &datapb.LoadResourceStatistics{ColumnGroups: []*datapb.ColumnGroupStatistics{
			{GroupId: 0, FieldIds: []int64{102}, MemorySize: 4096}, group,
		}},
	}}
	check(ReopenActions{Groups: [][]int64{{100, 101}}}, 100, 0, false)
	projections := [][]int64{{101, 100}}
	for range 20 {
		projections = append(projections, []int64{100, 101})
	}
	check(ReopenActions{Groups: projections}, 100, 0, false)
	check(ReopenActions{Groups: append(projections, []int64{102})}, 100, 4096, false)
	// Sort compaction retains insert logs until catalog recovery. Their
	// presence must not override manifest sizes or mutate either field list.
	cached := &datapb.FieldBinlog{FieldID: 73, ChildFields: []int64{101, 100}, Binlogs: []*datapb.Binlog{{MemorySize: 500}}}
	info.BinlogPaths = []*datapb.FieldBinlog{cached}
	check(ReopenActions{Groups: projections}, 100, 0, false)
	check(ReopenActions{}, 0, 0, false)
	explicit, deltas := ResolveSegmentEstimateLogs(schema, info)
	require.Same(t, cached, explicit[0])
	require.Empty(t, deltas)
	require.Equal(t, []int64{101, 100}, cached.GetChildFields())
	info.StorageVersion = storage.StorageV2
	check(ReopenActions{Groups: projections}, 0, 0, true)
	info.StorageVersion = storage.StorageV3
	resource := info.Stats.LoadResource
	info.Stats.LoadResource = nil
	check(ReopenActions{Groups: projections}, 0, 0, true)
	// Older pathless targets without resource stats retain their explicit
	// deltas in the ordinary Load fallback.
	legacy := &querypb.SegmentLoadInfo{StorageVersion: storage.StorageV3, ManifestPath: "manifest", Deltalogs: []*datapb.FieldBinlog{log}}
	_, deltas = ResolveSegmentEstimateLogs(schema, legacy)
	require.Same(t, log, deltas[0])
	info.Stats.LoadResource = resource
	require.Equal(t, []int64{101, 100}, group.GetFieldIds())
	check(ReopenActions{Groups: [][]int64{{100}}}, 0, 0, true)
	check(ReopenActions{Groups: [][]int64{{}}}, 0, 0, true)
	group.MemorySize = 0
	check(ReopenActions{Groups: [][]int64{{100, 101}}}, 0, 0, true)
	group.MemorySize = 50
	info.Stats.LoadResource.ColumnGroups[0] = &datapb.ColumnGroupStatistics{GroupId: 99, FieldIds: []int64{100, 101}, MemorySize: 70}
	check(ReopenActions{Groups: projections}, 0, 0, true)
	require.False(t, addPeak(&SegmentResourceUsage{MemoryBytes: math.MaxUint64}, 1, 0))
}

func TestReopenReplacementPeak(t *testing.T) {
	mockey.PatchConvey("only new builds are charged, with complete target context", t, func() {
		schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 101, DataType: schemapb.DataType_FloatVector}}}
		index := &querypb.FieldIndexInfo{FieldID: 101, IndexID: 4, BuildID: 66, IndexVersion: 2, IndexSize: 200, IndexFilePaths: []string{"i"}, IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "GPU_IVF_FLAT"}, {Key: common.MetricTypeKey, Value: "L2"}}}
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
		ordinary, err := EstimateSegmentLoadingResource(t.Context(), schema, info, SegmentLoadingEstimateOptions{}, nil)
		require.NoError(t, err)
		require.Equal(t, ordinary, usage)
		info.StorageVersion = storage.StorageV3
		info.ManifestPath = "manifest"
		info.Stats = &datapb.Statistics{DeltaBinlogSize: 12, LoadResource: &datapb.LoadResourceStatistics{
			ColumnGroups: []*datapb.ColumnGroupStatistics{{FieldIds: []int64{101}, MemorySize: 50}},
		}}
		actions.Groups = [][]int64{{101}, {101}}
		usage, reason, err = run()
		require.NoError(t, err)
		require.Empty(t, reason)
		// One group and the new index. In-place reopen keeps the existing deletes.
		require.Equal(t, SegmentResourceUsage{MemoryBytes: 550, DiskBytes: 120, FieldGPUMemoryBytes: []uint64{500}}, usage)
		// Compare the physical index and vector only. Ordinary Load also
		// reads deltas, whereas the 3.0 in-place reopen keeps its deletes.
		info.Stats.DeltaBinlogSize = 0
		ordinary, err = EstimateSegmentLoadingResource(t.Context(), schema, info, SegmentLoadingEstimateOptions{}, nil)
		require.NoError(t, err)
		require.Equal(t, ordinary, usage)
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

// The 3.0 reader also accepts storage version 1 as a legacy V1 alias.
// System columns, Boolean data and PKs are priced exactly as ordinary loads.
func TestReopenLegacyLoadParity(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: common.TimeStampField, Name: "timestamp", DataType: schemapb.DataType_Int64},
		{FieldID: common.RowIDField, Name: "row_id", DataType: schemapb.DataType_Int64},
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "active", DataType: schemapb.DataType_Bool, Nullable: true},
	}}
	info := &querypb.SegmentLoadInfo{NumOfRows: 64}
	var actions ReopenActions
	for _, field := range schema.GetFields() {
		size := int64(512)
		if field.GetDataType() == schemapb.DataType_Bool {
			size = 16
		}
		info.BinlogPaths = append(info.BinlogPaths, &datapb.FieldBinlog{
			FieldID: field.GetFieldID(), Binlogs: []*datapb.Binlog{{EntriesNum: 64, MemorySize: size}},
		})
		actions.Binlogs = append(actions.Binlogs, field.GetFieldID())
	}
	for _, version := range []int64{storage.StorageV1, 1} {
		info.StorageVersion = version
		for _, mmap := range []bool{true, false} {
			opts := SegmentLoadingEstimateOptions{MmapScalarField: mmap}
			full, err := EstimateSegmentLoadingResource(t.Context(), schema, info, opts, nil)
			require.NoError(t, err)
			incremental, reason, err := EstimateReopenResource(t.Context(), schema, info, actions, opts, nil)
			require.NoError(t, err)
			require.Empty(t, reason)
			require.Equal(t, full, incremental)
		}
	}
}

// A retained vector index suppresses the interim build without charging its
// peak. Reusing the existing delete state and stats also has no load cost.
func TestReopenRetainedResources(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "vector", DataType: schemapb.DataType_FloatVector},
	}}
	group := &datapb.FieldBinlog{FieldID: 100, Binlogs: []*datapb.Binlog{{MemorySize: 100}}}
	info := &querypb.SegmentLoadInfo{
		BinlogPaths:      []*datapb.FieldBinlog{group},
		IndexInfos:       []*querypb.FieldIndexInfo{{FieldID: 100, IndexFilePaths: []string{"existing"}}},
		Statslogs:        []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{MemorySize: 20}}}},
		Deltalogs:        []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{MemorySize: 40, LogSize: 40}}}},
		JsonKeyStatsLogs: map[int64]*datapb.JsonKeyStats{101: {MemorySize: 30}},
	}
	opts := SegmentLoadingEstimateOptions{EnableInterimSegmentIndex: true, TempSegmentIndexFactor: 1.5, DeltaDataExpansionFactor: 4, JSONKeyStatsExpansionFactor: 2}
	usage, reason, err := EstimateReopenResource(t.Context(), schema, info, ReopenActions{Binlogs: []int64{100}}, opts, nil)
	require.NoError(t, err)
	require.Empty(t, reason)
	require.Equal(t, SegmentResourceUsage{MemoryBytes: 100}, usage)

	// Removing the index makes the interim build part of both estimates.
	info.IndexInfos = nil
	usage, reason, err = EstimateReopenResource(t.Context(), schema, info, ReopenActions{Binlogs: []int64{100}}, opts, nil)
	require.NoError(t, err)
	require.Empty(t, reason)
	require.Equal(t, SegmentResourceUsage{MemoryBytes: 250}, usage)
	for _, mapped := range []bool{false, true} {
		opts.MmapJSONStats = mapped
		ordinary, err := EstimateSegmentLoadingResource(t.Context(), schema, info, opts, nil)
		require.NoError(t, err)
		require.Equal(t, usage.MemoryBytes+20+4*40+2*30, ordinary.MemoryBytes+ordinary.DiskBytes)
	}
}

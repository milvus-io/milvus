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
	check(ReopenActions{Binlogs: []int64{20, 1}}, 246, 0, false)
	check(ReopenActions{Binlogs: []int64{102}}, 4096, 4096, false)
	check(ReopenActions{Binlogs: []int64{100}}, 0, 0, true)
	large.Binlogs[0].MemorySize = 0
	check(ReopenActions{Binlogs: []int64{102}}, 0, 0, true)
	large.Binlogs[0].MemorySize = 4096
	info.BinlogPaths = append(info.BinlogPaths, small)
	check(ReopenActions{Binlogs: []int64{20}}, 0, 0, true)
	info.Deltalogs = []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{MemorySize: 12, LogSize: 12}}}}
	check(ReopenActions{}, 0, 0, false)
	opts.EnableInterimSegmentIndex = true
	check(ReopenActions{Binlogs: []int64{102}}, 0, 0, true)
	opts.EnableInterimSegmentIndex = false
	group := &datapb.ColumnGroupStatistics{GroupId: 73, FieldIds: []int64{101, 100}, MemorySize: 50}
	info = &querypb.SegmentLoadInfo{StorageVersion: storage.StorageV3, ManifestPath: "manifest", Stats: &datapb.Statistics{
		DeltaBinlogSize: 12, LoadResource: &datapb.LoadResourceStatistics{ColumnGroups: []*datapb.ColumnGroupStatistics{
			{GroupId: 0, FieldIds: []int64{102}, MemorySize: 4096}, group,
		}},
	}}
	check(ReopenActions{Groups: [][]int64{{100, 101}}}, 150, 0, false)
	projections := [][]int64{{101, 100}}
	for range 20 {
		projections = append(projections, []int64{100, 101})
	}
	check(ReopenActions{Groups: projections}, 150, 0, false)
	check(ReopenActions{Groups: append(projections, []int64{102})}, 4246, 4096, false)
	require.Equal(t, []int64{101, 100}, group.GetFieldIds())
	check(ReopenActions{Groups: [][]int64{{100}}}, 0, 0, true)
	check(ReopenActions{Groups: [][]int64{{}}}, 0, 0, true)
	group.MemorySize = 0
	check(ReopenActions{Groups: [][]int64{{100, 101}}}, 0, 0, true)
	group.MemorySize = 50
	info.Stats.LoadResource.ColumnGroups[0] = &datapb.ColumnGroupStatistics{GroupId: 99, FieldIds: []int64{100, 101}, MemorySize: 70}
	check(ReopenActions{Groups: projections}, 0, 0, true)
	require.False(t, addPeak(&SegmentResourceUsage{MemoryBytes: math.MaxUint64}, 1, 0))
	require.False(t, chargeReopenColumn(&SegmentResourceUsage{}, schema, &datapb.FieldBinlog{FieldID: 888, Binlogs: large.Binlogs}, opts))
	require.False(t, chargeReopenColumn(&SegmentResourceUsage{}, schema, &datapb.FieldBinlog{FieldID: 100, Binlogs: []*datapb.Binlog{{}}}, opts))
}

func TestReopenReplacementPeak(t *testing.T) {
	mockey.PatchConvey("only new builds are charged, with complete target context", t, func() {
		schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 101, DataType: schemapb.DataType_FloatVector}}}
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
		require.Equal(t, SegmentResourceUsage{MemoryBytes: 600, DiskBytes: 120, FieldGPUMemoryBytes: []uint64{500}}, usage)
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

func TestReopenSystemGroup(t *testing.T) {
	group := &datapb.ColumnGroupStatistics{FieldIds: []int64{common.RowIDField, common.TimeStampField}, MemorySize: 64}
	info := &querypb.SegmentLoadInfo{
		StorageVersion: storage.StorageV3, ManifestPath: "m", NumOfRows: 4,
		Stats: &datapb.Statistics{LoadResource: &datapb.LoadResourceStatistics{ColumnGroups: []*datapb.ColumnGroupStatistics{group}}},
	}
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, DataType: schemapb.DataType_FloatVector}}}
	check := func(opts SegmentLoadingEstimateOptions, mem, disk uint64) {
		t.Helper()
		usage, reason, err := EstimateReopenResource(t.Context(), schema, info, ReopenActions{Groups: [][]int64{group.FieldIds}}, opts, nil)
		require.NoError(t, err)
		require.Empty(t, reason)
		require.Equal(t, SegmentResourceUsage{MemoryBytes: mem, DiskBytes: disk}, usage)
	}
	check(SegmentLoadingEstimateOptions{MmapVectorField: true}, 160, 0)
	check(SegmentLoadingEstimateOptions{MmapScalarField: true}, 96, 64)
	group.FieldIds = append(group.FieldIds, 100)
	check(SegmentLoadingEstimateOptions{MmapVectorField: true}, 160, 64)
	check(SegmentLoadingEstimateOptions{MmapScalarField: true}, 160, 64)
}

func TestReopenV1SystemFieldsStayInMemory(t *testing.T) {
	logs := []*datapb.FieldBinlog{
		{FieldID: common.RowIDField, Binlogs: []*datapb.Binlog{{EntriesNum: 4, MemorySize: 32}}},
		{FieldID: common.TimeStampField, Binlogs: []*datapb.Binlog{{EntriesNum: 4, MemorySize: 32}}},
		{FieldID: 100, Binlogs: []*datapb.Binlog{{EntriesNum: 4, MemorySize: 32}}},
	}
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, DataType: schemapb.DataType_Int64}}}
	opts := SegmentLoadingEstimateOptions{MmapScalarField: true}
	schema.Properties = []*commonpb.KeyValuePair{{Key: common.MmapEnabledKey, Value: "true"}}
	for _, version := range []int64{storage.StorageV1, 1} {
		info := &querypb.SegmentLoadInfo{StorageVersion: version, BinlogPaths: logs}
		actions := ReopenActions{Binlogs: []int64{common.TimeStampField, common.RowIDField, 100}}
		usage, reason, err := EstimateReopenResource(t.Context(), schema, info, actions, opts, nil)
		require.NoError(t, err)
		require.Empty(t, reason)
		// Two heap system fields, extra timestamps, and one mapped user column.
		require.Equal(t, SegmentResourceUsage{MemoryBytes: 192, DiskBytes: 32}, usage)
	}
}

func TestReopenV1Columns(t *testing.T) {
	field := &schemapb.FieldSchema{FieldID: 100, DataType: schemapb.DataType_Bool, Nullable: true}
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{field}}
	b := &datapb.Binlog{EntriesNum: 8 << 20, MemorySize: 2 << 20}
	log := &datapb.FieldBinlog{FieldID: 100, Binlogs: []*datapb.Binlog{b}}
	info := &querypb.SegmentLoadInfo{StorageVersion: storage.StorageV1, BinlogPaths: []*datapb.FieldBinlog{log}}
	opts := SegmentLoadingEstimateOptions{}
	run := func() (SegmentResourceUsage, string, error) {
		return EstimateReopenResource(t.Context(), schema, info, ReopenActions{Binlogs: []int64{100}}, opts, nil)
	}
	check := func(mem, disk uint64) {
		t.Helper()
		usage, reason, err := run()
		require.NoError(t, err)
		require.Empty(t, reason)
		require.Equal(t, SegmentResourceUsage{MemoryBytes: mem, DiskBytes: disk}, usage)
	}
	check(11<<20, 0)
	info.StorageVersion = 1 // persisted V1 alias
	opts.MmapScalarField = true
	check(2<<20, 9<<20)
	b.EntriesNum, b.MemorySize = 9, 4
	check(4, 11)
	field.Nullable = false
	b.MemorySize = 2
	check(2, 9)
	b.MemorySize = 16
	check(16, 9)
	b.EntriesNum = 0
	_, reason, err := run()
	require.NoError(t, err)
	require.Equal(t, "unknown binlog", reason)

	field.DataType, field.IsPrimaryKey = schemapb.DataType_Int64, true
	b.EntriesNum, b.MemorySize = 10, 80
	info.StorageVersion = storage.StorageV1
	check(80+320, 80)
	info.IsSorted = true
	check(80+160, 80)
	opts.MmapScalarField = false
	field.DataType = schemapb.DataType_VarChar
	check(240, 0)
	info.IsSorted = false
	check(240+80+480, 0)
	log.Binlogs = append(log.Binlogs, &datapb.Binlog{EntriesNum: 2, MemorySize: 10})
	check(800+40+96, 0)
	info.StorageVersion = storage.StorageV2
	check(270, 0)
	info.StorageVersion = storage.StorageV1
	field.IsPrimaryKey = false
	check(270, 0)
	field.IsPrimaryKey = true
	require.False(t, chargeV1PK(&SegmentResourceUsage{MemoryBytes: math.MaxUint64}, field, b, false))
	b.EntriesNum = 0
	_, reason, err = run()
	require.NoError(t, err)
	require.Equal(t, "missing V1 row count", reason)
	b.EntriesNum = math.MaxInt64
	_, _, err = run()
	require.Error(t, err)
}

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
	check(ReopenActions{Groups: [][]int64{{100, 101}}}, 246, 0, false)
	// An eager read and multiple lazy projections share one group charge.
	check(ReopenActions{Groups: [][]int64{{100, 101}, {101, 100}, {100, 101}}}, 246, 0, false)
	check(ReopenActions{Groups: [][]int64{{102}, {100, 101}, {102}, {101, 100}}}, 4342, 4096, false)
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
	require.False(t, chargeReopenColumn(&SegmentResourceUsage{}, schema, &datapb.FieldBinlog{FieldID: 888, Binlogs: large.Binlogs}, opts))
	require.False(t, chargeReopenColumn(&SegmentResourceUsage{}, schema, &datapb.FieldBinlog{FieldID: 100, Binlogs: []*datapb.Binlog{{}}}, opts))
}

func TestReopenSystemColumnMmap(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, DataType: schemapb.DataType_Int64},
		{FieldID: 101, DataType: schemapb.DataType_FloatVector},
	}}
	for _, tc := range []struct {
		name           string
		fields         []int64
		scalar, vector bool
		memory, disk   uint64
	}{
		{"row ID mapped", []int64{common.RowIDField}, true, false, 64, 64},
		{"timestamp mapped", []int64{common.TimeStampField}, true, false, 96, 64},
		{"system mapped", []int64{common.RowIDField, common.TimeStampField}, true, false, 96, 64},
		{"system heap", []int64{common.RowIDField, common.TimeStampField}, false, true, 160, 0},
		{"mixed scalar", []int64{common.RowIDField, 100}, true, false, 64, 64},
		{"mixed vector on heap", []int64{101, common.TimeStampField}, true, false, 160, 64},
		{"mixed vector mapped", []int64{common.TimeStampField, 101}, false, true, 160, 64},
	} {
		t.Run(tc.name, func(t *testing.T) {
			options := SegmentLoadingEstimateOptions{MmapScalarField: tc.scalar, MmapVectorField: tc.vector}
			v2 := &querypb.SegmentLoadInfo{StorageVersion: storage.StorageV2, BinlogPaths: []*datapb.FieldBinlog{{
				FieldID: 20, ChildFields: tc.fields, Binlogs: []*datapb.Binlog{{EntriesNum: 4, MemorySize: 64}},
			}}}
			v3 := &querypb.SegmentLoadInfo{StorageVersion: storage.StorageV3, ManifestPath: "manifest", NumOfRows: 4, Stats: &datapb.Statistics{
				LoadResource: &datapb.LoadResourceStatistics{ColumnGroups: []*datapb.ColumnGroupStatistics{{GroupId: 45, FieldIds: tc.fields, MemorySize: 64}}},
			}}
			check := func(info *querypb.SegmentLoadInfo, actions ReopenActions) {
				t.Helper()
				usage, reason, err := EstimateReopenResource(t.Context(), schema, info, actions, options, nil)
				require.NoError(t, err)
				require.Empty(t, reason)
				require.Equal(t, SegmentResourceUsage{MemoryBytes: tc.memory, DiskBytes: tc.disk}, usage)
			}
			check(v2, ReopenActions{Binlogs: []int64{20}})
			check(v3, ReopenActions{Groups: [][]int64{tc.fields, tc.fields}})
		})
	}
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
		schema.Fields = append(schema.Fields, &schemapb.FieldSchema{FieldID: 100, IsPrimaryKey: true, DataType: schemapb.DataType_Int64})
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
		// The group contributes 100 bytes, the index 500, and delete replay 96.
		require.Equal(t, SegmentResourceUsage{MemoryBytes: 696, DiskBytes: 120, FieldGPUMemoryBytes: []uint64{500}}, usage)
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

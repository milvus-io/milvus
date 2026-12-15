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
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestReopenDeleteReplay(t *testing.T) {
	pk := &schemapb.FieldSchema{FieldID: 100, DataType: schemapb.DataType_Int64, IsPrimaryKey: true}
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{pk}}
	base := &querypb.SegmentLoadInfo{NumOfRows: 1000000}
	info := &querypb.SegmentLoadInfo{StorageVersion: storage.StorageV2, IsSorted: true}
	opts := SegmentLoadingEstimateOptions{DeltaDataExpansionFactor: 4}
	actions := ReopenActions{ReplayBase: base}
	check := func(want uint64) {
		t.Helper()
		usage, reason, err := EstimateReopenResource(t.Context(), schema, info, actions, opts, nil)
		require.NoError(t, err)
		require.Empty(t, reason)
		require.Equal(t, SegmentResourceUsage{MemoryBytes: want}, usage)
	}
	check(0) // No cold PK build without replay.
	info.Deltalogs = []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{
		{EntriesNum: 2, MemorySize: 32}, {EntriesNum: 3, MemorySize: 48},
	}}}
	check(2*80 + 24000000) // One cold build on the unsorted physical base.
	actions.LastDeltaTimestamp = 10
	info.Deltalogs[0].Binlogs[0].TimestampTo = 9
	check(2*48 + 24000000) // Legacy binlogs without timestamps are read.
	info.Deltalogs[0].Binlogs[1].TimestampTo = 9
	check(0) // Nothing to replay or pin.
	info.Deltalogs[0].Binlogs[1].TimestampTo = 10
	check(2*48 + 24000000)
	base.IsSorted = true
	check(2 * 48)
	stats := &datapb.Statistics{DeleteNumRows: 5000000, DeltaBinlogSize: 80000000, LoadResource: &datapb.LoadResourceStatistics{}}
	info = &querypb.SegmentLoadInfo{StorageVersion: storage.StorageV3, ManifestPath: "manifest", Stats: stats}
	check(160000000)
	base.IsSorted = false
	check(184000000)
	stats.DeleteNumRows, stats.DeltaBinlogSize = 0, 0
	check(0)

	pk.DataType = schemapb.DataType_VarChar
	pk.TypeParams = []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: "4096"}}
	base.IsSorted = true
	stats.DeleteNumRows, stats.DeltaBinlogSize = 10, 130
	check(2 * 130)
	stats.DeltaBinlogSize = 40120
	check(2 * 40120)
	base.IsSorted = false
	stats.LoadResource.ColumnGroups = []*datapb.ColumnGroupStatistics{{FieldIds: []int64{100, 101}, MemorySize: 30000000}}
	check(2*40120 + 64000000 + 30000000)
	pk.TypeParams[0].Value = "16"
	check(2*40120 + 64000000 + 16000000)
	pk.AutoID = true
	check(2*40120 + 64000000 + 30000000)
	pk.AutoID = false
	pk.TypeParams = nil
	check(2*40120 + 64000000 + 30000000)
	pk.TypeParams = []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: "4096"}}

	// Backfilled deltas use the ordinary expansion factor. Cold PK strings still need a bound.
	log := &datapb.Binlog{EntriesNum: 2, MemorySize: 12, LogSize: 12}
	info = &querypb.SegmentLoadInfo{
		StorageVersion: storage.StorageV2,
		Deltalogs:      []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{log}}},
		BinlogPaths: []*datapb.FieldBinlog{
			{FieldID: 101}, {FieldID: 100, Binlogs: []*datapb.Binlog{{MemorySize: 32, LogSize: 32}}},
		},
	}
	check(4*12 + 64000000 + 4096000000)
}

func TestReopenDeleteFallbackAndOverflow(t *testing.T) {
	pk := &schemapb.FieldSchema{FieldID: 100, DataType: schemapb.DataType_Int64, IsPrimaryKey: true}
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{pk}}
	info := &querypb.SegmentLoadInfo{StorageVersion: storage.StorageV3, ManifestPath: "manifest"}
	opts := SegmentLoadingEstimateOptions{}
	check := func(overflow bool) {
		t.Helper()
		usage, reason, err := EstimateReopenResource(t.Context(), schema, info, ReopenActions{}, opts, nil)
		require.Zero(t, usage)
		if overflow {
			require.ErrorIs(t, err, merr.ErrServiceInternal)
		} else {
			require.NoError(t, err)
			require.NotEmpty(t, reason)
		}
	}
	check(false)
	info.Stats = &datapb.Statistics{DeleteNumRows: 1, LoadResource: &datapb.LoadResourceStatistics{}}
	check(false)
	info.Stats.DeleteNumRows, info.Stats.DeltaBinlogSize = 0, 16
	check(false)
	log := &datapb.Binlog{EntriesNum: 1, MemorySize: 16}
	info = &querypb.SegmentLoadInfo{StorageVersion: storage.StorageV2, Deltalogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{log}}}}
	check(false) // Missing physical row count.
	info.NumOfRows = math.MaxInt64
	check(true)
	info.NumOfRows = 100
	log.EntriesNum = 0
	check(false)
	log.EntriesNum = 1
	log.LogSize = log.MemorySize
	opts.DeltaDataExpansionFactor = math.MaxFloat64
	check(true)
	opts.DeltaDataExpansionFactor = 2
	pk.IsPrimaryKey = false
	check(false)
	pk.IsPrimaryKey, pk.DataType = true, schemapb.DataType_VarChar
	check(false)
	log.LogSize = 0
	check(false)
	log.MemorySize = math.MaxInt64
	check(true)
	log.MemorySize = 16
	pk.TypeParams = []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: "32"}}
	info.NumOfRows = math.MaxInt64
	check(true)
}

func TestReopenDeleteMatchesLoad(t *testing.T) {
	for _, dataType := range []schemapb.DataType{schemapb.DataType_Int64, schemapb.DataType_VarChar} {
		t.Run(dataType.String(), func(t *testing.T) {
			schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{
				FieldID: 100, Name: "pk", IsPrimaryKey: true, DataType: dataType,
			}}}
			opts := SegmentLoadingEstimateOptions{DeltaDataExpansionFactor: 1.5}
			check := func(info, subset *querypb.SegmentLoadInfo, watermark, expected uint64) {
				t.Helper()
				want, err := EstimateSegmentLoadingResource(t.Context(), schema, subset, opts, nil)
				require.NoError(t, err)
				require.Equal(t, SegmentResourceUsage{MemoryBytes: expected}, want)
				got, reason, err := EstimateReopenResource(t.Context(), schema, info, ReopenActions{LastDeltaTimestamp: watermark}, opts, nil)
				require.NoError(t, err)
				require.Empty(t, reason)
				require.Equal(t, want, got)
			}

			older := &datapb.Binlog{TimestampTo: 9, EntriesNum: 10, MemorySize: 201, LogSize: 101}
			equal := &datapb.Binlog{TimestampTo: 10, EntriesNum: 1, MemorySize: 21, LogSize: 21}
			legacy := &datapb.Binlog{EntriesNum: 1, MemorySize: 23, LogSize: 23}
			other := &datapb.FieldBinlog{Binlogs: []*datapb.Binlog{{TimestampTo: 11, EntriesNum: 1, MemorySize: 25, LogSize: 25}}}
			explicit := func(logs ...*datapb.Binlog) *querypb.SegmentLoadInfo {
				return &querypb.SegmentLoadInfo{
					StorageVersion: storage.StorageV2, IsSorted: true,
					Deltalogs: []*datapb.FieldBinlog{{Binlogs: logs}, other},
				}
			}
			info := explicit(older, equal, legacy)
			// One non-backfilled log makes the entire first field use 2x.
			check(info, info, 0, 245*2+37)
			// Filtering changes the field totals. Apply 1.5x and truncate
			// separately for each field, never per log or across fields.
			check(info, explicit(equal, legacy), 10, 66+37)
			check(info, explicit(legacy), 11, 34+37)
			check(info, info, 0, 245*2+37) // Filtering did not mutate the target.
			opts.DeltaDataExpansionFactor = 3.25
			check(info, explicit(equal, legacy), 10, 143+81)

			manifest := &querypb.SegmentLoadInfo{
				StorageVersion: storage.StorageV3, IsSorted: true, ManifestPath: "manifest",
				Stats: &datapb.Statistics{DeleteNumRows: 5000, DeltaBinlogSize: 80000, LoadResource: &datapb.LoadResourceStatistics{}},
			}
			check(manifest, manifest, 11, 160000)
		})
	}
}

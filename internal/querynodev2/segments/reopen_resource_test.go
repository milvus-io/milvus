package segments

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/querynodev2/segments/state"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/util/segcore/loadresource"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/hardware"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestReopenAdmissionAndCleanup(t *testing.T) {
	paramtable.Init()
	const mib = uint64(1 << 20)
	for _, tc := range []struct {
		name string
		peak uint64
		want error
	}{
		{"small replacement", mib, nil},
		{"selected raw fits", 4 * mib, nil},
		{"selected raw exceeds limit", 10 * mib, merr.ErrSegmentRequestResourceFailed},
		{"equal size large replacement", 10 * mib, merr.ErrSegmentRequestResourceFailed},
		{"no-op", 0, nil},
		{"delete replay fits", 3200000, nil},
		{"delete replay limit", 10000000, merr.ErrSegmentRequestResourceFailed},
		{"L0 merge before recovery", 32, nil},
		{"L0 merge after recovery", 32, nil},
		{"already applied deletes", 0, nil},
		{"short PK in large group", 50000*(48+16+16) + 2*16, nil},
		{"cold PK limit", 0, merr.ErrSegmentRequestResourceFailed},
		{"unknown plan", mib, merr.ErrSegmentRequestResourceFailed},
		{"legacy index size", 0, merr.ErrSegmentRequestResourceFailed},
		{"planning failure", 0, merr.ErrServiceInternal},
		{"execution failure", mib, merr.ErrServiceNotReady},
		{"delta failure", mib, merr.ErrServiceUnavailable},
		{"cancel before planning", 0, context.Canceled},
		{"cancel after planning", mib, context.Canceled},
		{"metadata limit", 0, merr.ErrServiceMemoryLimitExceeded},
		{"index estimation failure", mib, merr.ErrServiceInternal},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &paramtable.Get().QueryNodeCfg
			for item, value := range map[*paramtable.ParamItem]string{&cfg.TieredEvictionEnabled: "false", &cfg.OverloadedMemoryThresholdPercentage: "90", &cfg.DiskCapacityLimit: "1"} {
				old, err := paramtable.GetBaseTable().Load(item.Key)
				require.NoError(t, paramtable.Get().Save(item.Key, value))
				t.Cleanup(func() {
					if err != nil {
						require.NoError(t, paramtable.Get().Reset(item.Key))
					} else {
						require.NoError(t, paramtable.Get().Save(item.Key, old))
					}
				})
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "pk", IsPrimaryKey: true, DataType: schemapb.DataType_Int64}}}
			if tc.name == "short PK in large group" {
				schema.Fields[0].DataType = schemapb.DataType_VarChar
				schema.Fields[0].TypeParams = []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: "16"}}
				schema.Fields = append(schema.Fields, &schemapb.FieldSchema{FieldID: 101, Name: "sibling", DataType: schemapb.DataType_VarChar})
			}
			collection := NewCollectionWithoutSegcoreForTest(1, schema)
			collection.loadFields = typeutil.NewSet[int64](100)
			info := &querypb.SegmentLoadInfo{
				SegmentID: 10, CollectionID: 1, NumOfRows: 10,
				BinlogPaths: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{MemorySize: 20 * int64(mib)}}}},
				IndexInfos:  []*querypb.FieldIndexInfo{{FieldID: 100, IndexID: 1, BuildID: 2, IndexVersion: 3, IndexSize: int64(tc.peak), IndexFilePaths: []string{"index"}}},
			}
			raw := tc.name == "selected raw fits" || tc.name == "selected raw exceeds limit"
			if raw {
				info.BinlogPaths[0].Binlogs[0].MemorySize = int64(tc.peak)
				info.IndexInfos = nil
			}
			replay := tc.name == "delete replay fits" || tc.name == "delete replay limit"
			manifestReplay := tc.name == "L0 merge before recovery" || tc.name == "L0 merge after recovery"
			switch tc.name {
			case "L0 merge before recovery", "L0 merge after recovery":
				info.StorageVersion, info.ManifestPath = storage.StorageV3, "manifest"
				info.IsSorted, info.IndexInfos = true, nil
				info.Stats = &datapb.Statistics{DeleteNumRows: 1, DeltaBinlogSize: 16, LoadResource: &datapb.LoadResourceStatistics{
					ColumnGroups: []*datapb.ColumnGroupStatistics{{FieldIds: []int64{100}, MemorySize: 20 * int64(mib)}},
				}}
				if tc.name == "L0 merge after recovery" {
					info.BinlogPaths = nil
				}
			case "delete replay fits", "delete replay limit":
				// 100k INT64 deletes previously reserved 9.6 MB, over the
				// threshold. The same Load and Reopen work needs 3.2 MB.
				info.IsSorted = true
				info.IndexInfos, info.BinlogPaths = nil, nil
				info.Deltalogs = []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{EntriesNum: int64(tc.peak / 32), MemorySize: int64(tc.peak / 2)}}}}
			case "short PK in large group":
				info.NumOfRows = 50000
				info.IndexInfos = nil
				info.BinlogPaths[0].FieldID = 9
				info.BinlogPaths[0].ChildFields = []int64{100, 101}
				info.Deltalogs = []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{EntriesNum: 1, MemorySize: 16}}}}
			case "cold PK limit", "already applied deletes":
				info.NumOfRows = 1000000
				info.Deltalogs = []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{TimestampTo: 10, EntriesNum: 1, MemorySize: 16}}}}
			}
			original := proto.Clone(info)
			local := &LocalSegment{lastDeltaTimestamp: atomic.NewUint64(10), baseSegment: baseSegment{loadInfo: atomic.NewPointer(info)}, ptrLock: state.NewLoadStateLock(state.LoadStateDataLoaded)}
			if tc.name == "already applied deletes" {
				local.lastDeltaTimestamp.Store(11)
			}
			source := &sealedReadState{parent: local, native: &reopenTestNative{}, loadInfoBytes: 1024}
			fork := &reopenTestNative{}
			initial := LoadResource{MemorySize: mib, DiskSize: 100}
			loader := &segmentLoader{duf: &diskUsageFetcher{usage: atomic.NewInt64(0), err: atomic.NewError(nil)}, committedResource: initial}
			used := 82 * mib
			if tc.name == "metadata limit" {
				used = 100 * mib
			}
			if tc.name == "cancel before planning" {
				cancel()
			}
			pins, released, deltas := 0, 0, 0
			defer mockey.Mock(hardware.GetMemoryCount).Return(100 * mib).Build().UnPatch()
			defer mockey.Mock(hardware.GetUsedMemoryCount).Return(used).Build().UnPatch()
			defer mockey.Mock(segcore.PinSealedReadState).To(func(s segcore.CSegment) (segcore.CSegment, error) {
				require.Same(t, source.native, s)
				require.Greater(t, loader.committedResource.MemorySize, initial.MemorySize)
				pins++
				return fork, nil
			}).Build().UnPatch()
			defer mockey.Mock((*reopenTestNative).Release).To(func(*reopenTestNative) { released++ }).Build().UnPatch()
			defer mockey.Mock(loadresource.EstimateIndexLoadResourceWithRunner).To(func(context.Context, *schemapb.FieldSchema, *querypb.SegmentLoadInfo, *querypb.FieldIndexInfo, loadresource.Runner) (loadresource.IndexResourceUsage, error) {
				if tc.name == "index estimation failure" {
					return loadresource.IndexResourceUsage{}, tc.want
				}
				return loadresource.IndexResourceUsage{MaxMemoryBytes: tc.peak}, nil
			}).Build().UnPatch()
			defer mockey.Mock((*segmentLoader).LoadDeltaLogsWithoutResource).To(func(_ *segmentLoader, _ context.Context, s Segment, prepared *querypb.SegmentLoadInfo) error {
				require.Same(t, local, s)
				require.NotSame(t, info, prepared)
				require.Equal(t, initial.MemorySize+reopenMetadataBytes(info, schema)+2*source.loadInfoBytes+tc.peak, loader.committedResource.MemorySize)
				deltas++
				if tc.name == "delta failure" {
					return tc.want
				}
				return nil
			}).Build().UnPatch()
			defer mockey.Mock((*reopenTestNative).Reopen).To(func(s *reopenTestNative, _ context.Context, req *segcore.ReopenRequest) error {
				require.Same(t, fork, s)
				if tc.name == "planning failure" {
					return tc.want
				}
				actions := loadresource.ReopenActions{Indexes: []loadresource.ReopenIndex{{Field: 100, Index: 1, Build: 2, Version: 3}}}
				if raw {
					actions = loadresource.ReopenActions{Binlogs: []int64{100}}
				}
				if manifestReplay {
					require.Len(t, req.LoadInfo.GetBinlogPaths(), len(info.GetBinlogPaths()))
					for i, log := range info.GetBinlogPaths() {
						require.True(t, proto.Equal(log, req.LoadInfo.GetBinlogPaths()[i]))
					}
				}
				if replay || manifestReplay || tc.name == "no-op" || tc.name == "cold PK limit" || tc.name == "already applied deletes" || tc.name == "short PK in large group" {
					actions = loadresource.ReopenActions{}
				}
				if tc.name == "unknown plan" {
					actions.Fallback = "unknown"
				}
				if tc.name == "cancel after planning" {
					cancel()
				}
				if err := req.Admit(actions); err != nil {
					return err
				}
				require.Equal(t, 1, deltas)
				if tc.name == "execution failure" {
					return tc.want
				}
				return nil
			}).Build().UnPatch()
			count := func(outcome string) uint64 {
				observer := metrics.QueryStageDuration.WithLabelValues("queryNode", "segment_load", "reserve", outcome)
				var sample dto.Metric
				require.NoError(t, observer.(prometheus.Metric).Write(&sample))
				return sample.GetHistogram().GetSampleCount()
			}
			success, failures := count("success"), count("error")
			read, err := loader.PrepareReopen(ctx, local, source, info, collection)
			require.ErrorIs(t, err, tc.want)
			switch tc.name {
			case "metadata limit":
				require.Equal(t, failures+1, count("error"))
				require.Equal(t, success, count("success"))
			case "delete replay limit", "cold PK limit", "equal size large replacement", "selected raw exceeds limit":
				require.Equal(t, failures+1, count("error"))
				require.Equal(t, success+1, count("success"))
				require.Zero(t, deltas)
			case "small replacement", "no-op", "selected raw fits", "delete replay fits", "short PK in large group", "L0 merge before recovery", "L0 merge after recovery":
				require.Equal(t, success+2, count("success"))
				require.Equal(t, failures, count("error"))
			}
			if err == nil {
				require.NotNil(t, read)
				read.ReleaseReadState()
			} else {
				require.Nil(t, read)
			}
			require.Equal(t, pins, released)
			require.Equal(t, initial, loader.committedResource)
			require.True(t, proto.Equal(original, info))
			if raw || replay {
				reservation, err := loader.ReserveLoadResourceWithSchema(ctx, schema, info)
				require.ErrorIs(t, err, tc.want)
				if err == nil {
					require.Equal(t, initial.MemorySize+tc.peak, loader.committedResource.MemorySize)
					reservation.Release()
				}
				require.Equal(t, initial, loader.committedResource)
			}
			if tc.name == "small replacement" || manifestReplay {
				_, err = loader.ReserveLoadResourceWithSchema(ctx, schema, info)
				require.ErrorIs(t, err, merr.ErrSegmentRequestResourceFailed)
				require.Equal(t, initial, loader.committedResource)
			}
		})
	}
}

type reopenTestNative struct{ segcore.CSegment }

func (*reopenTestNative) Release()                                             { panic("unpatched") }
func (*reopenTestNative) Reopen(context.Context, *segcore.ReopenRequest) error { panic("unpatched") }

func TestReopenFallbackPreservesFullEstimate(t *testing.T) {
	paramtable.Init()
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}}}
	loader := &segmentLoader{}
	info := &querypb.SegmentLoadInfo{SegmentID: 1, Statslogs: []*datapb.FieldBinlog{
		{FieldID: 100, Binlogs: []*datapb.Binlog{{MemorySize: 4096}}},
	}}
	usage, err := loader.reopenUsage(t.Context(), schema, info, loadresource.ReopenActions{Fallback: "unsupported"})
	require.NoError(t, err)
	require.Equal(t, uint64(4096), usage.MemorySize)
	require.Zero(t, usage.DiskSize)

	// An admitted no-op must never invoke the full estimator.
	defer mockey.Mock((*segmentLoader).estimateSegmentLoadingResourceUsageWithSchema).Return(nil, uint64(0), merr.ErrServiceInternal).Build().UnPatch()
	usage, err = loader.reopenUsage(t.Context(), schema, info, loadresource.ReopenActions{})
	require.NoError(t, err)
	require.Zero(t, usage.MemorySize)
	_, err = loader.reopenUsage(t.Context(), schema, info, loadresource.ReopenActions{Fallback: "unsupported"})
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = loader.reopenUsage(ctx, schema, info, loadresource.ReopenActions{})
	require.ErrorIs(t, err, context.Canceled)
}

func TestReopenEstimateCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	// The pool pre-handler fires after submission, before the worker closure.
	pool := conc.NewPool[any](1, conc.WithPreHandler(cancel))
	defer pool.Release()
	defer mockey.Mock(GetDynamicPool).Return(pool).Build().UnPatch()
	calls := 0
	fn := func() error {
		calls++
		return merr.ErrServiceUnavailable
	}
	require.ErrorIs(t, runReopenEstimate(ctx, fn), context.Canceled)
	require.ErrorIs(t, runReopenEstimate(ctx, fn), context.Canceled)
	require.Zero(t, calls)
	require.ErrorIs(t, runReopenEstimate(t.Context(), fn), merr.ErrServiceUnavailable)
	require.Equal(t, 1, calls)
}

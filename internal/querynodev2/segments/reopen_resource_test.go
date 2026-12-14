package segments

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/querynodev2/segments/state"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/util/segcore/loadresource"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/hardware"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestReopenAdmissionAndCleanup(t *testing.T) {
	paramtable.Init()
	const mib = uint64(1 << 20)
	for _, tc := range []struct {
		name, mode string
		peak       uint64
		want       error
	}{
		{"small replacement", "incremental", mib, nil},
		{"equal size large replacement", "incremental", 10 * mib, merr.ErrSegmentRequestResourceFailed},
		{"no-op", "incremental", 0, nil},
		{"comparison reserves full", "compare", mib, merr.ErrSegmentRequestResourceFailed},
		{"unknown plan", "incremental", mib, merr.ErrSegmentRequestResourceFailed},
		{"planning failure", "incremental", 0, merr.ErrServiceInternal},
		{"execution failure", "incremental", mib, merr.ErrServiceNotReady},
		{"delta failure", "incremental", mib, merr.ErrServiceUnavailable},
		{"cancel before planning", "incremental", 0, context.Canceled},
		{"cancel after planning", "incremental", mib, context.Canceled},
		{"metadata limit", "incremental", 0, merr.ErrServiceMemoryLimitExceeded},
		{"index estimation failure", "incremental", mib, merr.ErrServiceInternal},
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
			collection := NewCollectionWithoutSegcoreForTest(1, schema)
			collection.loadFields = typeutil.NewSet[int64](100)
			info := &querypb.SegmentLoadInfo{
				SegmentID: 10, CollectionID: 1, NumOfRows: 10,
				BinlogPaths: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{MemorySize: 20 * int64(mib)}}}},
				IndexInfos:  []*querypb.FieldIndexInfo{{FieldID: 100, IndexID: 1, BuildID: 2, IndexVersion: 3, IndexSize: int64(tc.peak), IndexFilePaths: []string{"index"}}},
			}
			original := proto.Clone(info)
			local := &LocalSegment{baseSegment: baseSegment{loadInfo: atomic.NewPointer(info)}, ptrLock: state.NewLoadStateLock(state.LoadStateDataLoaded)}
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
				if tc.name == "no-op" {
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
			read, err := loader.PrepareReopen(ctx, local, source, info, collection, tc.mode)
			require.ErrorIs(t, err, tc.want)
			if err == nil {
				require.NotNil(t, read)
				read.ReleaseReadState()
			} else {
				require.Nil(t, read)
			}
			require.Equal(t, pins, released)
			require.Equal(t, initial, loader.committedResource)
			require.True(t, proto.Equal(original, info))
			if tc.name == "small replacement" {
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

func TestReopenMissingManifestDeltaBudget(t *testing.T) {
	manifest := &packed.LoadManifest{}
	defer mockey.Mock(packed.LoadManifestFromContext).Return(manifest).Build().UnPatch()
	defer mockey.Mock((*packed.LoadManifest).DeltaPaths).Return([]string{"delta"}).Build().UnPatch()
	info := &querypb.SegmentLoadInfo{ManifestPath: "manifest", SegmentID: 1}
	loader := &segmentLoader{}
	for _, stats := range []*datapb.Statistics{nil, {DeltaBinlogSize: 1}, {LoadResource: &datapb.LoadResourceStatistics{}}} {
		info.Stats = stats
		_, err := loader.reopenUsage(t.Context(), &schemapb.CollectionSchema{}, info, loadresource.ReopenActions{}, "incremental", 1, 0)
		require.ErrorIs(t, err, merr.ErrServiceNotReady)
	}
}

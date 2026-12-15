package segments

import (
	"context"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks/util/mock_segcore"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/util/segcore/loadresource"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/hardware"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestReopenBatchAdmission(t *testing.T) {
	paramtable.Init()
	initcore.InitExecExpressionFunctionFactory()
	initcore.InitLocalChunkManager(t.TempDir())
	require.NoError(t, initcore.InitMmapManager(paramtable.Get(), 1))
	require.NoError(t, initcore.InitTieredStorage(paramtable.Get()))
	schema := mock_segcore.GenTestCollectionSchema("batch", schemapb.DataType_Int64, false)
	collection, err := NewCollection(1000, schema, mock_segcore.GenTestIndexMeta(1000, schema),
		&querypb.LoadMetaInfo{CollectionID: 1000, PartitionIDs: []int64{10}, SchemaBarrierTs: 100, LoadType: querypb.LoadType_LoadCollection})
	require.NoError(t, err)
	defer DeleteCollection(collection)
	native := collection.GetCCollection()
	t.Run("initial token belongs to one collection generation", func(t *testing.T) {
		ctx := t.Context()
		loader := &segmentLoader{manager: NewManager()}
		info := &querypb.SegmentLoadInfo{CollectionID: 1000, SegmentID: 1, NumOfRows: 1}
		expectOriginalPath := func() {
			t.Helper()
			handled, err := loader.tryPlannedReopen(ctx, []*querypb.SegmentLoadInfo{info})
			require.NoError(t, err)
			require.False(t, handled)
		}
		expectOriginalPath() // no collection
		collections := loader.manager.Collection.(*collectionManager).collections
		collections[1000] = collection
		local := newReopenTestSegment(schema, info)
		local.collection = collection
		core, err := segcore.CreateCSegment(&segcore.CreateCSegmentRequest{Collection: native, SegmentID: 1, SegmentType: segcore.SegmentTypeSealed, LoadInfo: info})
		require.NoError(t, err)
		defer core.Release()
		local.csegment = core
		loader.manager.Segment.(*segmentManager).globalSegments.Put(ctx, SegmentTypeSealed, local)
		info.ManifestPath = "missing-stats"
		expectOriginalPath()
		info.ManifestPath = ""

		next := typeutil.Clone(schema)
		// An invalid schema cannot establish a collection or a planning baseline.
		next.Name = "\xff"
		_, err = NewCollection(1000, next, nil, nil)
		require.Error(t, err)
		_, err = core.(segcore.ReopenPlanner).PlanReopen(ctx, &segcore.ReopenRequest{LoadInfo: info, Schema: next})
		require.Error(t, err)
		next.Name = schema.Name
		next.Version = 100
		meta := &querypb.LoadMetaInfo{CollectionID: 1000, LoadFields: []int64{100}, IndexInfoVersion: 1}
		replacement, err := NewCollection(1000, next, mock_segcore.GenTestIndexMeta(1000, next), meta)
		require.NoError(t, err)
		defer DeleteCollection(replacement)
		collections[1000] = replacement
		require.Equal(t, collection.initialSegcoreVersion, replacement.initialSegcoreVersion)
		expectOriginalPath() // same ID and token, different collection

		update, applied, err := replacement.applySchemaUpdate(next, 100, 101)
		require.NoError(t, err)
		require.True(t, applied)
		require.Greater(t, update.segcoreSchemaVersion, replacement.initialSegcoreVersion)
		require.Equal(t, uint64(100), replacement.initialSegcoreVersion)
	})
	t.Run("sorted V3 delete update fits before and after catalog recovery", func(t *testing.T) {
		ctx := t.Context()
		loader := &segmentLoader{
			manager: NewManager(), duf: NewDiskUsageFetcher(ctx),
			committedResourceNotifier: syncutil.NewVersionedNotifier(),
		}
		loader.manager.Collection.(*collectionManager).collections[1000] = collection
		before := &querypb.SegmentLoadInfo{CollectionID: 1000, SegmentID: 1, NumOfRows: 50000, IsSorted: true, StorageVersion: storage.StorageV3}
		local := newReopenTestSegment(schema, before)
		local.collection = collection
		core, err := segcore.CreateCSegment(&segcore.CreateCSegmentRequest{Collection: native, SegmentID: 1, SegmentType: segcore.SegmentTypeSealed, LoadInfo: before})
		require.NoError(t, err)
		defer core.Release()
		local.csegment = core
		loader.manager.Segment.(*segmentManager).globalSegments.Put(ctx, SegmentTypeSealed, local)

		// Only the manifest version changes. The native diff needs no column reads.
		plan := mockey.Mock(mockey.GetMethod(core, "PlanReopen")).To(func(_ context.Context, req *segcore.ReopenRequest) (*segcore.ReopenPlan, error) {
			require.Equal(t, "updated", req.LoadInfo.GetManifestPath())
			return &segcore.ReopenPlan{}, nil
		}).Build()
		defer plan.UnPatch()
		execute := mockey.Mock((*segcore.ReopenPlan).Execute).Return(nil).Build()
		defer execute.UnPatch()
		defer mockey.Mock((*segcore.ReopenPlan).Release).Return().Build().UnPatch()
		defer mockey.Mock((*LocalSegment).syncFieldJSONStatsFromLoadInfo).Return().Build().UnPatch()
		const total = 100 << 20
		limit := uint64(total * paramtable.Get().QueryNodeCfg.OverloadedMemoryThresholdPercentage.GetAsFloat())
		defer mockey.Mock(hardware.GetMemoryCount).Return(uint64(total)).Build().UnPatch()
		defer mockey.Mock(hardware.GetUsedMemoryCount).Return(limit - (2 << 20)).Build().UnPatch()

		info := typeutil.Clone(before)
		info.ManifestPath = "updated"
		info.BinlogPaths = []*datapb.FieldBinlog{{FieldID: 10, ChildFields: []int64{100}, Binlogs: []*datapb.Binlog{{EntriesNum: 50000, MemorySize: 31 << 19}}}}
		info.Stats = &datapb.Statistics{LoadResource: storage.BuildLoadResourceStatistics(info.BinlogPaths), DeltaBinlogSize: 16, DeleteNumRows: 1, DeltaBinlogCount: 1}
		for range 2 {
			_, err := loader.requestResource(ctx, info)
			require.ErrorIs(t, err, merr.ErrSegmentRequestResourceFailed)
			handled, err := loader.tryPlannedReopen(ctx, []*querypb.SegmentLoadInfo{info})
			require.NoError(t, err)
			require.True(t, handled)
			require.Zero(t, loader.committedResource)
			info.BinlogPaths = nil
		}
		require.Equal(t, 2, execute.Times())
	})
	key := paramtable.Get().QueryNodeCfg.ReopenResourceEstimateMode.Key
	defer paramtable.Get().Reset(key)
	for _, tt := range []struct {
		name, mode string
		failAt     int
		fallback   bool
	}{
		{"incremental", "incremental", 0, false},
		{"metadata_rejected", "incremental", 1, false},
		{"manifest_rejected", "incremental", 3, false},
		{"execution_rejected", "incremental", 2, false},
		{"estimate_error", "incremental", 0, false},
		{"overflow", "incremental", 0, false},
		{"cancel_planning", "incremental", 0, false},
		{"cancel_estimate", "incremental", 0, false},
		{"cancel_after_plan", "incremental", 0, false},
		{"cancel_execution", "incremental", 0, false},
		{"stale_collection", "incremental", 0, false},
		{"unsupported", "incremental", 0, true},
		{"fallback", "incremental", 0, true},
		{"full", "full", 0, false},
		{"removed_mode_uses_full", "compare", 0, false},
		{"invalid", "unknown", 0, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			require.NoError(t, paramtable.Get().Save(key, tt.mode))
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			manager := NewManager()
			manager.Collection.(*collectionManager).collections[1000] = collection
			loader := &segmentLoader{manager: manager, loadingSegments: typeutil.NewConcurrentMap[int64, *loadResult]()}
			var infos []*querypb.SegmentLoadInfo
			var locals []*LocalSegment
			for id := int64(1); id <= 2; id++ {
				before := &querypb.SegmentLoadInfo{CollectionID: 1000, SegmentID: id, NumOfRows: 1, PartitionID: 10}
				// The unchanged source paths must never be opened by a metadata-only reopen.
				for _, field := range schema.GetFields() {
					before.BinlogPaths = append(before.BinlogPaths, &datapb.FieldBinlog{
						FieldID: field.GetFieldID(),
						Binlogs: []*datapb.Binlog{{LogPath: "unchanged", EntriesNum: 1, MemorySize: 8}},
					})
				}
				local := newReopenTestSegment(schema, before)
				local.collection = collection
				core, err := segcore.CreateCSegment(&segcore.CreateCSegmentRequest{Collection: native, SegmentID: id, SegmentType: segcore.SegmentTypeSealed, LoadInfo: before})
				require.NoError(t, err)
				defer core.Release()
				local.csegment = core
				if tt.name == "unsupported" && id == 2 {
					local.csegment = &reopenTestCore{core}
				}
				manager.Segment.(*segmentManager).globalSegments.Put(ctx, SegmentTypeSealed, local)
				locals = append(locals, local)
				infos = append(infos, &querypb.SegmentLoadInfo{CollectionID: 1000, SegmentID: id, NumOfRows: 1, PartitionID: 10, BinlogPaths: before.BinlogPaths, DataVersion: 7})
			}
			stats := mockey.Mock((*LocalSegment).syncFieldJSONStatsFromLoadInfo).Return().Build()
			defer stats.UnPatch()
			planned := tt.mode == "incremental"
			estimate := mockey.Mock(loadresource.EstimateReopenResource).To(func(_ context.Context, _ *schemapb.CollectionSchema, info *querypb.SegmentLoadInfo, actions loadresource.ReopenActions, _ loadresource.SegmentLoadingEstimateOptions, runner loadresource.Runner) (loadresource.SegmentResourceUsage, string, error) {
				require.Empty(t, actions.Fallback, "first reopen uses the collection creation version")
				switch tt.name {
				case "cancel_estimate":
					cancel()
					err := runner(func() error { return merr.ErrServiceNotReady })
					return loadresource.SegmentResourceUsage{}, "", err
				case "estimate_error":
					return loadresource.SegmentResourceUsage{}, "", merr.ErrServiceNotReady
				case "overflow":
					return loadresource.SegmentResourceUsage{MemoryBytes: 1<<63 - 1}, "", nil
				}
				if tt.fallback && info.GetSegmentID() == 2 {
					return loadresource.SegmentResourceUsage{}, "ambiguous", nil
				}
				return loadresource.SegmentResourceUsage{MemoryBytes: 41, DiskBytes: 15, FieldGPUMemoryBytes: []uint64{11}}, "", runner(func() error { return nil })
			}).Build()
			defer estimate.UnPatch()
			full := mockey.Mock(loadresource.EstimateSegmentLoadingResource).Return(loadresource.SegmentResourceUsage{MemoryBytes: 500, DiskBytes: 250}, nil).Build()
			defer full.UnPatch()
			var requests, refunds int
			reservation := mockey.Mock((*segmentLoader).reserveEstimatedResource).To(func(_ *segmentLoader, _ context.Context, _ *mlog.Logger, usage *ResourceUsage, _ uint64, count int) (requestResourceResult, error) {
				requests++
				if tt.name == "manifest_rejected" && requests > 1 {
					require.Equal(t, 1, count)
					require.Equal(t, ResourceUsage{MemorySize: 4096}, *usage)
					require.Zero(t, refunds)
				} else {
					require.Equal(t, 2, count)
				}
				for _, local := range locals {
					require.Zero(t, local.LoadInfo().GetDataVersion())
				}
				switch {
				case planned && requests == 1:
					plannedCount := uint64(2)
					if tt.name == "unsupported" {
						plannedCount = 1
					}
					require.Greater(t, usage.MemorySize, plannedCount<<20)
					require.Less(t, usage.MemorySize, (plannedCount+1)<<20)
				case tt.name == "manifest_rejected":
					require.Equal(t, requests-2, estimate.Times())
				case tt.fallback:
					require.Equal(t, ResourceUsage{MemorySize: 541, DiskSize: 265, FieldGpuMemorySize: []uint64{11}}, *usage)
				case tt.mode == "incremental":
					require.Equal(t, ResourceUsage{MemorySize: 82, DiskSize: 30, FieldGpuMemorySize: []uint64{11, 11}}, *usage)
				default:
					require.Equal(t, uint64(1000), usage.MemorySize)
				}
				if tt.name == "cancel_planning" || (requests == 2 && tt.name == "cancel_execution") {
					cancel()
				}
				if tt.name == "stale_collection" && requests == 2 {
					manager.Collection.(*collectionManager).collections[1000] = NewCollectionWithoutSegcoreForTest(1000, schema)
				}
				if requests == tt.failAt {
					return requestResourceResult{}, merr.ErrServiceNotReady
				}
				return requestResourceResult{}, nil
			}).Build()
			defer reservation.UnPatch()
			refund := mockey.Mock((*segmentLoader).freeRequestResource).To(func(*segmentLoader, requestResourceResult) { refunds++ }).Build()
			defer refund.UnPatch()
			if tt.name == "manifest_rejected" {
				plan := mockey.Mock(mockey.GetMethod(locals[0].csegment, "PlanReopen")).To(func(context.Context, *segcore.ReopenRequest) (*segcore.ReopenPlan, error) {
					return &segcore.ReopenPlan{Actions: loadresource.ReopenActions{ManifestBytes: reopenMetadataFloor + 4096}}, nil
				}).Build()
				defer plan.UnPatch()
				release := mockey.Mock((*segcore.ReopenPlan).Release).Return().Build()
				defer release.UnPatch()
				require.ErrorIs(t, loader.ReopenSegments(ctx, infos), merr.ErrServiceNotReady)
				require.Equal(t, 2, release.Times())
				require.Equal(t, 3, requests)
				require.Equal(t, 2, refunds)
				require.Equal(t, 1, estimate.Times())
				return
			}
			if tt.name == "cancel_after_plan" {
				request, stop := context.WithTimeout(ctx, 2*time.Minute)
				defer stop()
				ctx = request
				plan := mockey.Mock(mockey.GetMethod(locals[0].csegment, "PlanReopen")).To(func(got context.Context, _ *segcore.ReopenRequest) (*segcore.ReopenPlan, error) {
					want, _ := request.Deadline()
					deadline, ok := got.Deadline()
					require.True(t, ok)
					require.Equal(t, want, deadline)
					cancel()
					return &segcore.ReopenPlan{}, nil
				}).Build()
				defer plan.UnPatch()
				release := mockey.Mock((*segcore.ReopenPlan).Release).Return().Build()
				defer release.UnPatch()
				require.ErrorIs(t, loader.ReopenSegments(ctx, infos), context.Canceled)
				require.Equal(t, 1, release.Times())
				require.Equal(t, 1, requests)
				require.Equal(t, requests, refunds)
				require.Zero(t, estimate.Times())
				return
			}
			err := loader.ReopenSegments(ctx, infos)
			switch tt.name {
			case "cancel_planning", "cancel_estimate", "cancel_execution":
				require.ErrorIs(t, err, context.Canceled)
			case "overflow":
				require.ErrorIs(t, err, merr.ErrServiceInternal)
			case "stale_collection", "estimate_error", "metadata_rejected", "execution_rejected":
				require.ErrorIs(t, err, merr.ErrServiceNotReady)
			default:
				require.NoError(t, err)
			}
			if err != nil {
				if tt.failAt != 0 {
					require.Equal(t, tt.failAt-1, refunds)
				} else {
					require.Equal(t, requests, refunds)
				}
				for _, local := range locals {
					require.Zero(t, local.LoadInfo().GetDataVersion())
				}
				return
			}

			require.Equal(t, requests, refunds)
			if planned {
				require.Equal(t, 2, requests)
				if tt.fallback {
					require.Equal(t, 1, full.Times())
				} else {
					require.Zero(t, full.Times())
				}
			} else {
				require.Equal(t, 1, requests)
				require.Equal(t, len(infos), full.Times())
				require.Zero(t, estimate.Times())
			}
			for _, local := range locals {
				require.EqualValues(t, 7, local.LoadInfo().GetDataVersion())
			}
		})
	}
}

// Compare execution reservations with the same 50 bytes of headroom.
// A reopen's separate metadata reservation is outside the column estimate.
func TestReopenHighWatermark(t *testing.T) {
	ctx := t.Context()
	loader := newResourceTestLoader(t, false, &ResourceUsage{MemorySize: 400})
	initial := LoadResource{MemorySize: 750}
	loader.committedResource = initial
	logger := mlog.With(mlog.FieldSegmentID(1))
	field := &schemapb.FieldSchema{FieldID: 100, Name: "value"}
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{field}}
	log := &datapb.Binlog{EntriesNum: 4}
	info := &querypb.SegmentLoadInfo{BinlogPaths: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{log}}}}
	for _, tc := range []struct {
		kind       schemapb.DataType
		size       int64
		mmap, fits bool
	}{
		{schemapb.DataType_Int64, 50, false, true},
		{schemapb.DataType_Int64, 51, false, false},
		{schemapb.DataType_VarChar, 25, false, true},
		{schemapb.DataType_VarChar, 26, false, false},
		{schemapb.DataType_VarChar, 400, true, true},
		{schemapb.DataType_FloatVector, 400, true, true},
	} {
		field.DataType, log.MemorySize = tc.kind, tc.size
		options := loadresource.SegmentLoadingEstimateOptions{MmapScalarField: tc.mmap, MmapVectorField: tc.mmap}
		full, err := loadresource.EstimateSegmentLoadingResource(ctx, schema, info, options, nil)
		require.NoError(t, err)
		incremental, reason, err := loadresource.EstimateReopenResource(ctx, schema, info, loadresource.ReopenActions{Binlogs: []int64{100}}, options, nil)
		require.NoError(t, err)
		require.Empty(t, reason)
		require.Equal(t, full, incremental)
		for _, cost := range []loadresource.SegmentResourceUsage{full, incremental} {
			usage := &ResourceUsage{MemorySize: cost.MemoryBytes, DiskSize: cost.DiskBytes}
			reservation, err := loader.reserveEstimatedResource(ctx, logger, usage, usage.MemorySize, 1)
			if tc.fits {
				require.NoError(t, err)
				require.Equal(t, initial.MemorySize+cost.MemoryBytes, loader.committedResource.MemorySize)
				require.Equal(t, cost.DiskBytes, loader.committedResource.DiskSize)
				loader.freeRequestResource(reservation)
			} else {
				require.ErrorIs(t, err, merr.ErrSegmentRequestResourceFailed)
			}
			require.Equal(t, initial, loader.committedResource)
		}
	}
	_, err := loader.requestResource(ctx, &querypb.SegmentLoadInfo{SegmentID: 1})
	require.ErrorIs(t, err, merr.ErrSegmentRequestResourceFailed)
	require.Equal(t, initial, loader.committedResource)
}

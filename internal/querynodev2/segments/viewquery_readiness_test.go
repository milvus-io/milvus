package segments

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/querynodev2/segments/state"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/util/segcore/loadresource"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestQueryViewRequiresMaterializedFunctionOutputs(t *testing.T) {
	for _, kind := range []schemapb.DataType{schemapb.DataType_SparseFloatVector, schemapb.DataType_BinaryVector} {
		t.Run(kind.String(), func(t *testing.T) {
			collection := NewCollectionWithoutSegcoreForTest(1, &schemapb.CollectionSchema{Version: 2, Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "derived", DataType: kind, IsFunctionOutput: true},
				{FieldID: 102, Name: "nullable", DataType: schemapb.DataType_Int64, Nullable: true},
			}})
			collection.loadFields = typeutil.NewSet[int64](100, 101, 102)
			native := &readinessNativeSegment{}
			physical := &LocalSegment{
				baseSegment:  baseSegment{loadInfo: atomic.NewPointer(&querypb.SegmentLoadInfo{SegmentID: 10})},
				fieldIndexes: typeutil.NewConcurrentMap[int64, *IndexedFieldInfo](),
				ptrLock:      state.NewLoadStateLock(state.LoadStateDataLoaded),
				csegment:     native,
			}
			defer mockey.Mock(segcore.PinSealedReadState).Return(segcore.CSegment(native), nil).Build().UnPatch()

			check := func(want error) {
				t.Helper()
				info := &querypb.SegmentLoadInfo{SegmentID: 10}
				for _, index := range physical.GetIndex(101) {
					info.IndexInfos = append(info.IndexInfos, index.IndexInfo)
				}
				require.ErrorIs(t, physical.ValidateQueryViewFields(collection), want)
				initial, err := physical.PinInitialReadState(t.Context(), info, collection)
				require.ErrorIs(t, err, want)
				if initial != nil {
					initial.ReleaseReadState()
				}
				read, err := prepareReadStateForTest(t.Context(), physical, nil, info, collection)
				require.ErrorIs(t, err, want)
				if read != nil {
					read.ReleaseReadState()
				}
			}
			check(merr.ErrServiceNotReady)
			native.hasFieldData = true
			check(nil)
			native.hasFieldData = false

			// Legacy catalog-backed empty completions still enter the Go index map.
			index := &querypb.FieldIndexInfo{IndexID: 5, BuildID: 30, FieldID: 101, EnableIndex: true}
			physical.fieldIndexes.Insert(index.IndexID, &IndexedFieldInfo{IndexInfo: index, IsLoaded: true, FieldBinlog: &datapb.FieldBinlog{FieldID: index.FieldID}})
			check(merr.ErrServiceNotReady)
			index.IndexFilePaths = []string{"index.bin"}
			check(nil)
			index.EnableIndex = false
			check(merr.ErrServiceNotReady)
			collection.loadFields.Remove(101)
			check(nil)
		})
	}
}

type readinessNativeSegment struct {
	segcore.CSegment
	hasFieldData bool
	onRelease    func()
}

func (s *readinessNativeSegment) HasFieldData(fieldID int64) bool {
	return fieldID == 101 && s.hasFieldData
}

func (*readinessNativeSegment) Reopen(context.Context, *segcore.ReopenRequest) error { return nil }
func (s *readinessNativeSegment) Release() {
	if s.onRelease != nil {
		s.onRelease()
	}
}

func TestLoaderPrepareReadStateAdmissionAndCleanup(t *testing.T) {
	for _, tc := range []struct {
		name    string
		initial bool
		outcome string
	}{
		{"reopen", false, "success"},
		{"reopen_zero", false, "zero"},
		{"reopen_execute_error", false, "execute_error"},
		{"initial", true, "success"},
		{"initial_zero", true, "zero"},
		{"initial_rejected", true, "rejected"},
		{"initial_pk_error", true, "pk_error"},
		{"initial_delta_error", true, "delta_error"},
		{"initial_execute_error", true, "execute_error"},
		{"initial_canceled", true, "canceled"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			outcome := tc.outcome
			loader := newResourceTestLoader(t, false)
			collection := NewCollectionWithoutSegcoreForTest(1, &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			}})
			collection.loadFields = typeutil.NewSet[int64](100)
			collection.fieldHints = []int64{100}
			native := &readinessNativeSegment{}
			local := &LocalSegment{
				lastDeltaTimestamp: atomic.NewUint64(20),
				baseSegment:        baseSegment{loadInfo: atomic.NewPointer(&querypb.SegmentLoadInfo{SegmentID: 10})},
				fieldIndexes:       typeutil.NewConcurrentMap[int64, *IndexedFieldInfo](),
				ptrLock:            state.NewLoadStateLock(state.LoadStateDataLoaded),
				csegment:           native,
			}
			plan := &segcore.SegmentLoadPlan{SegmentLoadEstimate: segcore.SegmentLoadEstimate{NativeLoading: loadresource.SegmentResourceUsage{MemoryBytes: 10}}}
			if outcome == "zero" {
				plan.NativeLoading.MemoryBytes = 0
			}
			if outcome == "rejected" {
				plan.NativeLoading.MemoryBytes = 1000
			}
			want := plan.NativeLoading.MemoryBytes
			level := datapb.SegmentLevel_L1
			var loadPK func(bool) error
			var pkCalls, wantPK, wantDelta int
			if tc.initial {
				level = datapb.SegmentLevel_L0
				want += 2*7 + 2*3 // PK stats and historical deletes.
				if outcome != "rejected" {
					wantPK = 1
					if outcome != "pk_error" {
						wantDelta = 1
					}
				}
				loadPK = func(lazy bool) error {
					pkCalls++
					require.False(t, lazy)
					require.Equal(t, want, loader.pacer.ledger.reserved().MemorySize)
					if outcome == "pk_error" {
						return context.Canceled
					}
					return nil
				}
			}
			defer mockey.Mock(segcore.PinSealedReadState).Return(segcore.CSegment(native), nil).Build().UnPatch()
			defer mockey.Mock(segcore.PrepareReadStateLoadPlan).To(func(_ context.Context, source segcore.CSegment, req *segcore.ReopenRequest) (*segcore.SegmentLoadPlan, error) {
				require.Same(t, native, source)
				require.Equal(t, []int64{100}, req.LoadFields)
				require.Equal(t, []int64{100}, req.FieldHints)
				return plan, nil
			}).Build().UnPatch()
			delta := mockey.Mock((*segmentLoader).loadDeltalogs).To(func(_ *segmentLoader, _ context.Context, s Segment, info *querypb.SegmentLoadInfo, watermark uint64) error {
				require.Equal(t, 1, pkCalls)
				require.EqualValues(t, 20, watermark)
				require.Same(t, local, s)
				require.Equal(t, want, loader.pacer.ledger.reserved().MemorySize)
				if outcome == "delta_error" {
					return context.Canceled
				}
				return nil
			}).Build()
			defer delta.UnPatch()
			executed := false
			defer mockey.Mock((*segcore.SegmentLoadPlan).Execute).To(func(actual *segcore.SegmentLoadPlan, _ context.Context) error {
				executed = true
				require.Same(t, plan, actual)
				require.Equal(t, wantDelta, delta.Times())
				require.Equal(t, want, loader.pacer.ledger.reserved().MemorySize)
				if want == 0 {
					require.Zero(t, loader.pacer.ledger.active)
				}
				switch outcome {
				case "execute_error":
					return merr.WrapErrServiceNotReadyMsg("test execution")
				case "canceled":
					return context.Canceled
				default:
					return nil
				}
			}).Build().UnPatch()
			released := false
			native.onRelease = func() {
				released = true
				if outcome != "success" && outcome != "zero" && outcome != "rejected" {
					require.Equal(t, want, loader.pacer.ledger.reserved().MemorySize, "destroy private state before releasing admission")
				}
			}
			prepareParams := mockey.Mock(prepareIndexLoadParams).Return(nil).Build()
			defer prepareParams.UnPatch()
			info, err := PrepareSegmentLoadInfo(&querypb.SegmentLoadInfo{
				SegmentID: 10, Level: level,
				Statslogs: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{MemorySize: 7}}}},
				Deltalogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{TimestampTo: 21, MemorySize: 3}}}},
			}, collection.Schema())
			require.NoError(t, err)
			read, err := loader.PrepareReadState(t.Context(), local, nil, info, collection, loadPK)
			require.Equal(t, 1, prepareParams.Times())
			require.Equal(t, wantPK, pkCalls)
			require.Equal(t, wantDelta, delta.Times())
			require.Equal(t, outcome != "rejected" && outcome != "delta_error" && outcome != "pk_error", executed)
			require.Zero(t, loader.pacer.ledger.reserved().MemorySize)
			if outcome == "success" || outcome == "zero" {
				require.NoError(t, err)
				require.False(t, released)
				read.ReleaseReadState()
			} else {
				require.Error(t, err)
				require.Nil(t, read)
			}
			require.True(t, released)
		})
	}
}

func TestLoaderInitialPlanFailureRetainsAdmissionForCleanup(t *testing.T) {
	loader := newResourceTestLoader(t, false)
	info := &querypb.SegmentLoadInfo{CollectionID: 1, SegmentID: 10}
	collection := NewCollectionWithoutSegcoreForTest(1, &schemapb.CollectionSchema{})
	local := &LocalSegment{
		baseSegment: baseSegment{collection: collection, segmentType: SegmentTypeSealed, loadInfo: atomic.NewPointer(info)},
		ptrLock:     state.NewLoadStateLock(state.LoadStateOnlyMeta),
		csegment:    &readinessNativeSegment{},
	}
	plan := &segcore.SegmentLoadPlan{SegmentLoadEstimate: segcore.SegmentLoadEstimate{NativeLoading: loadresource.SegmentResourceUsage{MemoryBytes: 10}}}
	defer mockey.Mock(segcore.PrepareSegmentLoadPlan).Return(plan, nil).Build().UnPatch()
	defer mockey.Mock((*segmentLoader).loadSealedSegment).To(func(_ *segmentLoader, _ context.Context, _ *querypb.SegmentLoadInfo, target *LocalSegment, actual *segcore.SegmentLoadPlan) error {
		require.Same(t, local, target)
		require.Same(t, plan, actual)
		require.EqualValues(t, 10, loader.pacer.ledger.reserved().MemorySize)
		return context.Canceled
	}).Build().UnPatch()
	cleanup := mockey.Mock((*LocalSegment).ReleaseSegmentData).Return().Build()
	defer cleanup.UnPatch()
	admission, err := loader.LoadSegment(t.Context(), local, info, nil)
	require.Equal(t, 1, cleanup.Times())
	require.ErrorIs(t, err, context.Canceled)
	require.NotNil(t, admission)
	require.EqualValues(t, 10, loader.pacer.ledger.reserved().MemorySize)
	admission.Release()
	require.Zero(t, loader.pacer.ledger.reserved())
}

func TestLoaderInitialPlanReleasesAdmissionOnPKPanic(t *testing.T) {
	loader := newResourceTestLoader(t, false)
	info := &querypb.SegmentLoadInfo{
		CollectionID: 1, SegmentID: 10,
		Deltalogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{MemorySize: 3}}}},
	}
	collection := NewCollectionWithoutSegcoreForTest(1, &schemapb.CollectionSchema{})
	local := &LocalSegment{
		baseSegment: baseSegment{collection: collection, segmentType: SegmentTypeSealed, loadInfo: atomic.NewPointer(info)},
		ptrLock:     state.NewLoadStateLock(state.LoadStateOnlyMeta),
		csegment:    &readinessNativeSegment{},
	}
	plan := &segcore.SegmentLoadPlan{SegmentLoadEstimate: segcore.SegmentLoadEstimate{NativeLoading: loadresource.SegmentResourceUsage{MemoryBytes: 10}}}
	defer mockey.Mock(segcore.PrepareSegmentLoadPlan).Return(plan, nil).Build().UnPatch()
	timing := &PhysicalLoadTiming{}
	ctx := WithPhysicalLoadTiming(t.Context(), timing)
	require.PanicsWithValue(t, "start PK", func() {
		_, _ = loader.LoadSegment(ctx, local, info, func(bool) {
			require.EqualValues(t, 16, loader.pacer.ledger.reserved().MemorySize)
			panic("start PK")
		})
	})
	require.Zero(t, loader.pacer.ledger.reserved())
	require.Positive(t, timing.ReserveResource)
	guard, err := local.StartLoadData()
	require.NoError(t, err)
	require.NotNil(t, guard)
	guard.Done(context.Canceled)
}

func TestLoaderInitialPlanClaimsLoadBeforePrepare(t *testing.T) {
	loader := newResourceTestLoader(t, false)
	info := &querypb.SegmentLoadInfo{CollectionID: 1, SegmentID: 10}
	collection := NewCollectionWithoutSegcoreForTest(1, &schemapb.CollectionSchema{})
	local := &LocalSegment{
		baseSegment: baseSegment{collection: collection, segmentType: SegmentTypeSealed, loadInfo: atomic.NewPointer(info)},
		ptrLock:     state.NewLoadStateLock(state.LoadStateOnlyMeta),
		csegment:    &readinessNativeSegment{},
	}
	prepare := mockey.Mock(segcore.PrepareSegmentLoadPlan).To(func(context.Context, segcore.CSegment) (*segcore.SegmentLoadPlan, error) {
		_, err := local.StartLoadData()
		require.Error(t, err)
		return nil, context.Canceled
	}).Build()
	defer prepare.UnPatch()
	_, err := loader.LoadSegment(t.Context(), local, info, nil)
	require.ErrorIs(t, err, context.Canceled)
	guard, err := local.StartLoadData()
	require.NoError(t, err)
	require.NotNil(t, guard)
	guard.Done(nil)
	admission, err := loader.LoadSegment(t.Context(), local, info, nil)
	require.NoError(t, err)
	require.Nil(t, admission)
	require.Equal(t, 1, prepare.Times())
}

func TestLoaderSingleAdmission(t *testing.T) {
	loader := newResourceTestLoader(t, true)
	var reserved, released []LoadResource
	defer mockey.Mock(tryReserveLoadingResource).To(func(r LoadResource) bool {
		reserved = append(reserved, r)
		return true
	}).Build().UnPatch()
	defer mockey.Mock(releaseLoadingResource).To(func(r LoadResource) {
		released = append(released, r)
	}).Build().UnPatch()
	info := &querypb.SegmentLoadInfo{
		Statslogs: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{MemorySize: 7}}}},
		Deltalogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{MemorySize: 3}}}},
	}
	plan := &segcore.SegmentLoadPlan{SegmentLoadEstimate: segcore.SegmentLoadEstimate{NativeLoading: loadresource.SegmentResourceUsage{MemoryBytes: 10, DiskBytes: 1}}}
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, IsPrimaryKey: true}}}
	for _, mode := range []pkLoadMode{eagerPK, lazyPK, skipPK, reusePK} {
		a, err := loader.admitNativePlan(t.Context(), schema, info, plan, mode)
		require.NoError(t, err)
		require.Equal(t, 1, loader.pacer.ledger.active)
		a.Release()
		require.Zero(t, loader.pacer.ledger.reserved())
	}
	zero := &segcore.SegmentLoadPlan{}
	a, err := loader.admitNativePlan(t.Context(), nil, &querypb.SegmentLoadInfo{}, zero, reusePK)
	require.NoError(t, err)
	require.Nil(t, a)
	require.Equal(t, []LoadResource{{MemorySize: 30, DiskSize: 1}, {MemorySize: 16, DiskSize: 1}, {MemorySize: 16, DiskSize: 1}, {MemorySize: 10, DiskSize: 1}}, reserved)
	zero.DeltaDataExpansionFactor = 5
	info.Deltalogs[0].Binlogs = []*datapb.Binlog{{LogSize: 4}}
	a, err = loader.admitNativePlan(t.Context(), schema, info, zero, reusePK)
	require.NoError(t, err)
	require.Nil(t, a)
	require.Len(t, reserved, 4)
	info.Deltalogs[0].Binlogs = append(info.Deltalogs[0].Binlogs, &datapb.Binlog{MemorySize: 3, LogSize: 1})
	a, err = loader.admitNativePlan(t.Context(), schema, info, zero, skipPK)
	require.NoError(t, err)
	require.NotNil(t, a)
	require.EqualValues(t, 26, loader.pacer.ledger.reserved().MemorySize)
	a.Release()
	require.Equal(t, reserved, released)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = loader.admitNativePlan(ctx, nil, info, zero, reusePK)
	require.ErrorIs(t, err, context.Canceled)
}

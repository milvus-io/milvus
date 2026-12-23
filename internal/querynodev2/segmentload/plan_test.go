// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package segmentload

import (
	"context"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/querynodev2/segmentload/scheduler"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/util/segcore/loadresource"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func newPhysicalTestSegment(t *testing.T, schema *schemapb.CollectionSchema, info *querypb.SegmentLoadInfo) *segments.LocalSegment {
	t.Helper()
	paramtable.Init()
	info.InsertChannel = "by-dev-rootcoord-dml_0_1v0"
	collection := segments.NewCollectionWithoutSegcoreForTest(info.GetCollectionID(), schema)
	defer mockey.Mock((*segments.Collection).CreateCSegment).Return(&preparedReadTestCore{}, nil).Build().UnPatch()
	segment, err := segments.NewSegment(t.Context(), collection, segments.NewSegmentManager(), segments.SegmentTypeSealed, 0, info)
	require.NoError(t, err)
	t.Cleanup(func() { assertPreparedSegmentUnpinned(t, segment) })
	return segment
}

func newLoadedTestSegment(t *testing.T, schema *schemapb.CollectionSchema, info *querypb.SegmentLoadInfo) *segments.LocalSegment {
	t.Helper()
	segment := newPhysicalTestSegment(t, schema, info)
	guard, err := segment.StartLoadData()
	require.NoError(t, err)
	guard.Done(nil)
	return segment
}

func TestPreparedPhysicalLoadAdmissionOwnsSummary(t *testing.T) {
	loader := newResourceTestLoader(t, false)
	info := &querypb.SegmentLoadInfo{CollectionID: 1, SegmentID: 2}
	segment := newPhysicalTestSegment(t, &schemapb.CollectionSchema{}, info)

	plan := &segcore.SegmentLoadPlan{}
	plan.NativeLoading = loadresource.SegmentResourceUsage{MemoryBytes: 100, DiskBytes: 10}
	defer mockey.Mock(segcore.PrepareSegmentLoadPlan).Return(plan, nil).Build().UnPatch()
	extras := mockey.Mock(loadresource.EstimateAncillaryLoadingResource).Return(loadresource.SegmentResourceUsage{MemoryBytes: 25}).Build()
	defer extras.UnPatch()
	prepared, err := loader.PrepareBase(context.Background(), segment, info)
	require.NoError(t, err)
	require.Same(t, info, prepared.info)
	require.Zero(t, loader.pacer.ledger.reserved(), "preparation must not reserve resources")
	plan.NativeLoading.MemoryBytes = 999
	admission, _, err := prepared.Admit(context.Background())
	require.NoError(t, err)
	require.Equal(t, 1, extras.Times())
	require.Equal(t, LoadResource{MemorySize: 125, DiskSize: 10}, loader.pacer.ledger.reserved())
	copied := prepared
	prepared.Close()
	copied.Close()
	_, retry, err := copied.Admit(t.Context())
	require.Error(t, err)
	require.False(t, retry)
	require.EqualValues(t, 125, loader.pacer.ledger.reserved().MemorySize, "caller owns admission independently of the plan")
	admission.Release()
	require.Zero(t, loader.pacer.ledger.reserved())
}

func TestPreparedPhysicalLoadPrepareFailureUnpins(t *testing.T) {
	loader := newResourceTestLoader(t, false)
	info := &querypb.SegmentLoadInfo{CollectionID: 1, SegmentID: 2}
	segment := newPhysicalTestSegment(t, &schemapb.CollectionSchema{}, info)

	injected := merr.WrapErrServiceUnavailableMsg("prepare failed")
	defer mockey.Mock(segcore.PrepareSegmentLoadPlan).Return(nil, injected).Build().UnPatch()
	prepared, err := loader.PrepareBase(context.Background(), segment, info)
	require.Zero(t, prepared)
	require.ErrorIs(t, err, injected)
}

type preparedReadTestCore struct {
	segcore.CSegment
	releases  int
	onRelease func()
}

func (*preparedReadTestCore) RawPointer() segcore.CSegmentInterface { return nil }
func (s *preparedReadTestCore) Release() {
	s.releases++
	if s.onRelease != nil {
		s.onRelease()
	}
}

func assertPreparedSegmentUnpinned(t *testing.T, segment *segments.LocalSegment) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		segment.Release(context.Background())
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("prepared operation leaked the parent segment pin")
	}
}

func TestPreparedPhysicalAdmissionReplansAfterExecutorGrowth(t *testing.T) {
	loader := newResourceTestLoader(t, false)
	prepared := &Plan{native: newTestNativeLoad(t), loader: loader, usage: &loadEstimate{MemorySize: 1}}
	defer mockey.Mock(segcore.SegmentLoadEstimate.ScratchEstimateStale).Return(true).Build().UnPatch()
	first := initcore.BeginLoadScratchUpdate()
	second := initcore.BeginLoadScratchUpdate()
	first()
	admission, retry, err := prepared.Admit(t.Context())
	second()
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
	require.True(t, retry, "back off while another config update is draining workers")
	require.Nil(t, admission)
	admission, retry, err = prepared.Admit(t.Context())
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
	var stale *scheduler.StaleEstimateError
	require.ErrorAs(t, err, &stale)
	require.Equal(t, merr.SystemError, merr.GetErrorType(err))
	require.False(t, retry, "the manager must prepare a new plan")
	require.Nil(t, admission)
	require.Zero(t, loader.pacer.ledger)
	require.Zero(t, loader.pacer.inflight.bytes)
}

func TestSharedLimitChangeRetriesSamePlan(t *testing.T) {
	for name, old := range map[string]uint64{"rollback": 20, "discard refusal": 1000} {
		t.Run(name, func(t *testing.T) {
			loader := newResourceTestLoader(t, false)
			p := &Plan{native: newTestNativeLoad(t), loader: loader, usage: profileUsage(10, 1000)}
			p.usage.InflightBytes = 10
			samples := 0
			defer mockey.Mock(loadresource.GetSharedLoadOverheadLimit).To(func() (LoadResource, error) {
				samples++
				if samples == 1 {
					initcore.BeginLoadScratchUpdate()()
					return LoadResource{MemorySize: old}, nil
				}
				return LoadResource{MemorySize: 80}, nil
			}).Build().UnPatch()

			endUpdate := initcore.BeginLoadScratchUpdate()
			admission, retry, err := p.Admit(t.Context())
			endUpdate()
			require.Nil(t, admission)
			require.True(t, retry)
			require.ErrorIs(t, err, merr.ErrServiceNotReady)
			require.Zero(t, samples)

			admission, retry, err = p.Admit(t.Context())
			require.Nil(t, admission)
			require.True(t, retry)
			require.ErrorIs(t, err, merr.ErrServiceNotReady)
			require.Zero(t, loader.pacer.ledger)
			require.Zero(t, loader.pacer.inflight)

			admission, _, err = p.Admit(t.Context())
			require.NoError(t, err)
			require.EqualValues(t, 90, loader.pacer.ledger.reserved().MemorySize)
			admission.Release()
		})
	}
}

func TestPreparedPhysicalAdmissionReleasesStaleReservation(t *testing.T) {
	loader := newResourceTestLoader(t, false)
	prepared := &Plan{native: newTestNativeLoad(t), loader: loader, usage: &loadEstimate{MemorySize: 1, InflightBytes: 1}}
	defer mockey.Mock(segcore.SegmentLoadEstimate.ScratchEstimateStale).To(func(segcore.SegmentLoadEstimate) bool {
		return loader.pacer.ledger.reserved().MemorySize != 0
	}).Build().UnPatch()
	admission, retry, err := prepared.Admit(t.Context())
	var stale *scheduler.StaleEstimateError
	require.ErrorAs(t, err, &stale)
	var rollback *admissionRollback
	require.ErrorAs(t, err, &rollback)
	require.True(t, rollback.InflightAfterRollback().CheckBytes)
	require.Zero(t, rollback.InflightAfterRollback().UsedBytes)
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
	require.False(t, retry)
	require.Nil(t, admission)
	require.Zero(t, loader.pacer.ledger)
	require.Zero(t, loader.pacer.inflight)
}

func TestScratchChangeDuringRefusal(t *testing.T) {
	for _, tc := range []struct {
		name  string
		cause error
		stale bool
	}{
		{"standalone", merr.WrapErrSegmentRequestResourceFailed("Memory"), true},
		{"memory", merr.ErrServiceMemoryLimitExceeded, true},
		{"disk", merr.ErrServiceDiskLimitExceeded, true},
		{"canceled", context.Canceled, false},
		{"sampling failure", merr.ErrServiceInternal, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := &Plan{native: newTestNativeLoad(t), loader: newResourceTestLoader(t, false), usage: &loadEstimate{MemorySize: 1}}
			hint := scheduler.InflightHint{CheckBytes: true, UsedBytes: 7}
			checks := 0
			defer mockey.Mock(segcore.SegmentLoadEstimate.ScratchEstimateStale).To(func(segcore.SegmentLoadEstimate) bool {
				checks++
				return checks > 1
			}).Build().UnPatch()
			defer mockey.Mock((*Loader).admitUsage).Return(nil, false, withRollback(tc.cause, hint)).Build().UnPatch()
			admission, retry, err := p.Admit(t.Context())
			require.Nil(t, admission)
			require.False(t, retry)
			var rollback *admissionRollback
			require.ErrorAs(t, err, &rollback)
			require.Equal(t, hint, rollback.InflightAfterRollback())
			if tc.stale {
				var stale *scheduler.StaleEstimateError
				require.ErrorAs(t, err, &stale)
			} else {
				require.ErrorIs(t, err, tc.cause)
			}
		})
	}
}

func TestPreparedPhysicalAdmissionCapacityRetryPreservesPlan(t *testing.T) {
	loader := newResourceTestLoader(t, false)
	prepared := &Plan{native: newTestNativeLoad(t), loader: loader, usage: &loadEstimate{MemorySize: 1}, info: &querypb.SegmentLoadInfo{SegmentID: 1}}
	capacityErr := merr.WrapErrSegmentRequestResourceFailed("memory")
	defer mockey.Mock((*Loader).admitUsage).Return(nil, true, capacityErr).Build().UnPatch()
	for i := 0; i < 2; i++ {
		admission, retry, err := prepared.Admit(context.Background())
		require.Nil(t, admission)
		require.True(t, retry)
		require.ErrorIs(t, err, capacityErr)
		require.True(t, prepared.native.Prepared())
	}
}

func TestPreparedInflightSummarySeparatesReadAndInitial(t *testing.T) {
	info := &querypb.SegmentLoadInfo{
		Statslogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{MemorySize: 100}}}},
		Deltalogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{MemorySize: 20, LogSize: 10}}}},
	}
	plan := segcore.SegmentLoadEstimate{NativeLoading: loadresource.SegmentResourceUsage{InflightBytes: 50, MemoryBytes: 1000}}
	for _, tc := range []struct {
		mode         pkLoadMode
		weight, peak uint64
	}{
		{skipPK, 70, 1140}, {reusePK, 50, 1000},
	} {
		info.Deltalogs[0].Binlogs[0].TimestampTo = 100
		usage, err := estimatePhysicalLoad(t.Context(), &schemapb.CollectionSchema{}, info, plan, tc.mode)
		require.NoError(t, err)
		require.Equal(t, tc.weight, usage.InflightBytes)
		require.Equal(t, tc.peak, usage.MemorySize)
	}
}

func TestPreparedPhysicalLoadPanicReleasesOwnership(t *testing.T) {
	for _, stage := range []string{"plan", "estimate"} {
		t.Run(stage, func(t *testing.T) {
			info := &querypb.SegmentLoadInfo{CollectionID: 1, SegmentID: 2}
			segment := newPhysicalTestSegment(t, &schemapb.CollectionSchema{}, info)

			plan := &segcore.SegmentLoadPlan{}
			closed := 0
			defer mockey.Mock((*segcore.SegmentLoadPlan).Close).To(func(*segcore.SegmentLoadPlan) { closed++ }).Build().UnPatch()
			defer mockey.Mock(segcore.PrepareSegmentLoadPlan).To(func(context.Context, segcore.CSegment) (*segcore.SegmentLoadPlan, error) {
				if stage == "plan" {
					panic("plan panic")
				}
				return plan, nil
			}).Build().UnPatch()
			defer mockey.Mock(estimatePhysicalLoad).To(func(context.Context, *schemapb.CollectionSchema, *querypb.SegmentLoadInfo, segcore.SegmentLoadEstimate, pkLoadMode) (*loadEstimate, error) {
				panic("estimate panic")
			}).Build().UnPatch()
			require.PanicsWithValue(t, stage+" panic", func() { _, _ = (&Loader{}).PrepareBase(context.Background(), segment, info) })
			if stage == "estimate" {
				require.Equal(t, 1, closed)
			} else {
				require.Zero(t, closed)
			}
		})
	}
}

func TestPreparedPhysicalReadPanicReleasesOwnership(t *testing.T) {
	for _, stage := range []string{"fork", "plan", "estimate"} {
		t.Run(stage, func(t *testing.T) {
			info := &querypb.SegmentLoadInfo{CollectionID: 1, SegmentID: 2}
			segment := newLoadedTestSegment(t, &schemapb.CollectionSchema{}, info)
			native := &preparedReadTestCore{}
			plan := &segcore.SegmentLoadPlan{}
			closed := 0
			defer mockey.Mock((*segcore.SegmentLoadPlan).Close).To(func(*segcore.SegmentLoadPlan) { closed++ }).Build().UnPatch()
			defer mockey.Mock(segcore.PinSealedReadState).To(func(segcore.CSegment) (segcore.CSegment, error) {
				if stage == "fork" {
					panic("fork panic")
				}
				return native, nil
			}).Build().UnPatch()
			defer mockey.Mock(segcore.PrepareReadStateLoadPlan).To(func(context.Context, segcore.CSegment, *segcore.ReopenRequest) (*segcore.SegmentLoadPlan, error) {
				if stage == "plan" {
					panic("plan panic")
				}
				return plan, nil
			}).Build().UnPatch()
			defer mockey.Mock(estimatePhysicalLoad).To(func(context.Context, *schemapb.CollectionSchema, *querypb.SegmentLoadInfo, segcore.SegmentLoadEstimate, pkLoadMode) (*loadEstimate, error) {
				panic("estimate panic")
			}).Build().UnPatch()
			require.PanicsWithValue(t, stage+" panic", func() {
				_, _ = (&Loader{}).PrepareRead(context.Background(), segment, nil, info, segment.GetCollection())
			})
			if stage == "fork" {
				require.Zero(t, native.releases)
			} else {
				require.Equal(t, 1, native.releases)
			}
			if stage == "estimate" {
				require.Equal(t, 1, closed)
			} else {
				require.Zero(t, closed)
			}
		})
	}
}

func TestPreparedInflightOnlyAdmission(t *testing.T) {
	loader := newResourceTestLoader(t, false)
	setInflightRatio(t, "0.1")
	first, err := admitInflight(t.Context(), loader, 60)
	require.NoError(t, err)
	defer first.admission.Release()
	schema := &schemapb.CollectionSchema{}
	info := &querypb.SegmentLoadInfo{SegmentID: 2}
	plan := segcore.SegmentLoadEstimate{}
	usage, err := estimatePhysicalLoad(t.Context(), schema, info, plan, reusePK)
	require.NoError(t, err)
	require.Nil(t, usage)
	// Tiered eviction can filter the entire RSS estimate while the build
	// still consumes scheduling capacity.
	plan.NativeLoading = loadresource.PreparedNativeLoadingResource(LoadResource{}, LoadResource{}, 0, 41, LoadResource{}, 0, loadresource.SegmentLoadingEstimateOptions{TieredEvictionEnabled: true})
	usage, err = estimatePhysicalLoad(t.Context(), schema, info, plan, reusePK)
	require.NoError(t, err)
	require.NotNil(t, usage)
	require.Zero(t, usage.MemorySize)
	p := &Plan{native: newTestNativeLoad(t), loader: loader, info: info, usage: usage}
	admission, retry, err := p.Admit(t.Context())
	require.Error(t, err)
	require.True(t, retry)
	require.Nil(t, admission)
	require.EqualValues(t, 60, loader.pacer.inflight.bytes)
}

func newTestNativeLoad(t *testing.T) *segments.NativeLoad {
	t.Helper()
	info := &querypb.SegmentLoadInfo{CollectionID: 1, SegmentID: 2}
	segment := newPhysicalTestSegment(t, &schemapb.CollectionSchema{}, info)
	defer mockey.Mock(segcore.PrepareSegmentLoadPlan).Return(&segcore.SegmentLoadPlan{}, nil).Build().UnPatch()
	native, err := segment.PrepareInitialLoad(t.Context(), info)
	require.NoError(t, err)
	t.Cleanup(native.Close)
	return native
}

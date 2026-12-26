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
	"math"
	"sync"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"

	"github.com/milvus-io/milvus/internal/querynodev2/segmentload/scheduler"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/util/segcore/loadresource"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/hardware"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func mockSharedLimit(t *testing.T, memory uint64) *LoadResource {
	t.Helper()
	limit := &LoadResource{MemorySize: memory}
	patch := mockey.Mock(loadresource.GetSharedLoadOverheadLimit).To(func() (LoadResource, error) {
		return *limit, nil
	}).Build()
	t.Cleanup(func() { patch.UnPatch() })
	return limit
}

func profileUsage(private, shared uint64) *loadEstimate {
	return &loadEstimate{MemorySize: private, SharedOverhead: LoadResource{MemorySize: shared}}
}

func TestSegmentLoadPacerSharedAdmissionAndRelease(t *testing.T) {
	for _, first := range []int{0, 1} {
		t.Run(string(rune('0'+first)), func(t *testing.T) {
			loader := newResourceTestLoader(t, false)
			mockSharedLimit(t, 500)
			var admissions []*loadAdmission
			for i := 0; i < 2; i++ {
				usage := profileUsage(110, 400)
				usage.DiskSize = 10
				result, _, err := loader.pacer.admit(context.Background(), loader.duf, int64(i+1), usage)
				require.NoError(t, err)
				admissions = append(admissions, result)
				// Admission owns a copy; changing/freeing a plan must not change accounting.
				usage.SharedOverhead.MemorySize = 0
			}
			require.Equal(t, LoadResource{MemorySize: 720, DiskSize: 20}, loader.pacer.ledger.reserved())
			usage := profileUsage(210, 400)
			_, _, err := loader.pacer.admit(context.Background(), loader.duf, 3, usage)
			require.ErrorIs(t, err, merr.ErrSegmentRequestResourceFailed)
			require.Equal(t, 2, loader.pacer.inflight.count)
			require.Equal(t, LoadResource{MemorySize: 720, DiskSize: 20}, loader.pacer.ledger.reserved())
			admissions[first].Release()
			admissions[first].Release()
			require.Equal(t, LoadResource{MemorySize: 510, DiskSize: 10}, loader.pacer.ledger.reserved())
			admissions[1-first].Release()
			require.Zero(t, loader.pacer.ledger.reserved())
			require.Zero(t, loader.pacer.inflight.count)
			require.Zero(t, loader.pacer.ledger.limits)
		})
	}
}

func TestSegmentLoadPacerLargestTaskReleaseAndLegacyCosts(t *testing.T) {
	loader := newResourceTestLoader(t, false)
	admit := func(usage *loadEstimate) *loadAdmission {
		result, _, err := loader.pacer.admit(context.Background(), loader.duf, 1, usage)
		require.NoError(t, err)
		return result
	}
	legacy := admit(&loadEstimate{MemorySize: 30, DiskSize: 5})
	mockSharedLimit(t, 300)
	a := admit(profileUsage(10, 200))
	b := admit(profileUsage(10, 500))
	require.EqualValues(t, 350, loader.pacer.ledger.reserved().MemorySize)
	b.Release()
	require.EqualValues(t, 240, loader.pacer.ledger.reserved().MemorySize)
	legacy.Release()
	require.Equal(t, LoadResource{MemorySize: 210}, loader.pacer.ledger.reserved())
	var workers sync.WaitGroup
	for i := 0; i < 8; i++ {
		workers.Add(1)
		go func() { defer workers.Done(); a.Release() }()
	}
	workers.Wait()
	require.Zero(t, loader.pacer.ledger.reserved())
}

func TestSegmentLoadPacerRetainsLargerLimitsUntilIdle(t *testing.T) {
	loader := newResourceTestLoader(t, false)
	limit := mockSharedLimit(t, 200)
	usage := profileUsage(10, 1000)
	a, _, err := loader.pacer.admit(context.Background(), loader.duf, 1, usage)
	require.NoError(t, err)
	limit.MemorySize = 400
	b, _, err := loader.pacer.admit(context.Background(), loader.duf, 2, usage)
	require.NoError(t, err)
	require.EqualValues(t, 420, loader.pacer.ledger.reserved().MemorySize)
	b.Release()
	require.EqualValues(t, 410, loader.pacer.ledger.reserved().MemorySize)
	a.Release()
	require.Zero(t, loader.pacer.ledger.reserved())
	require.Zero(t, loader.pacer.ledger.limits)
}

func TestSharedCapsResetWhenTheirLastUserLeaves(t *testing.T) {
	loader := newResourceTestLoader(t, false)
	limit := mockSharedLimit(t, 500)
	limit.DiskSize = 30
	admit := func(usage *loadEstimate) *loadAdmission {
		a, _, err := loader.pacer.admit(t.Context(), loader.duf, 1, usage)
		require.NoError(t, err)
		return a
	}
	fixed := admit(profileUsage(10, 0))
	disk := admit(&loadEstimate{SharedOverhead: LoadResource{DiskSize: 50}})
	require.Equal(t, LoadResource{DiskSize: 30}, loader.pacer.ledger.limits)
	first := admit(profileUsage(10, 600))
	limit.MemorySize, limit.DiskSize = 80, 5
	first.Release()
	require.Equal(t, LoadResource{DiskSize: 30}, loader.pacer.ledger.limits)
	next := admit(profileUsage(10, 600))
	require.Equal(t, LoadResource{MemorySize: 100, DiskSize: 30}, loader.pacer.ledger.reserved())
	disk.Release()
	require.Equal(t, LoadResource{MemorySize: 80}, loader.pacer.ledger.limits)
	next.Release()
	require.Zero(t, loader.pacer.ledger.limits)
	fixed.Release()
	require.Zero(t, loader.pacer.ledger)
}

func TestSegmentLoadPacerCapsMemoryAndDisk(t *testing.T) {
	loader := newResourceTestLoader(t, false)
	limit := mockSharedLimit(t, 500)
	limit.DiskSize = 25
	usage := profileUsage(200, 800)
	usage.DiskSize = 50
	usage.SharedOverhead.DiskSize = 40
	result, _, err := loader.pacer.admit(context.Background(), loader.duf, 1, usage)
	require.NoError(t, err)
	require.EqualValues(t, 700, loader.pacer.ledger.reserved().MemorySize)
	require.EqualValues(t, 75, loader.pacer.ledger.reserved().DiskSize)
	require.Equal(t, result.record.resource, loader.pacer.ledger.reserved())
	result.Release()
	require.Zero(t, loader.pacer.ledger.reserved())
	require.Zero(t, loader.pacer.inflight.count)
}

func TestSegmentLoadPacerNativePlanIntegration(t *testing.T) {
	loader := newResourceTestLoader(t, false)
	mockSharedLimit(t, 500)
	plan := segcore.SegmentLoadEstimate{
		SharedOverhead: LoadResource{MemorySize: 400},
		NativeLoading:  loadresource.SegmentResourceUsage{MemoryBytes: 110},
	}
	a, err := loader.admitTestPlan(context.Background(), nil, &querypb.SegmentLoadInfo{SegmentID: 1}, plan, skipPK)
	require.NoError(t, err)
	b, err := loader.admitTestPlan(context.Background(), nil, &querypb.SegmentLoadInfo{SegmentID: 2}, plan, skipPK)
	require.NoError(t, err)
	require.EqualValues(t, 720, loader.pacer.ledger.reserved().MemorySize)
	plan.SharedOverhead = LoadResource{}
	a.Release()
	require.EqualValues(t, 510, loader.pacer.ledger.reserved().MemorySize)
	b.Release()
	require.Zero(t, loader.pacer.ledger.reserved())
}

func TestSegmentLoadPacerConcurrentSharedAdmissions(t *testing.T) {
	loader := newResourceTestLoader(t, false)
	mockSharedLimit(t, 500)
	results := make(chan *loadAdmission, 8)
	failures := make(chan error, 8)
	var workers sync.WaitGroup
	for i := 0; i < 8; i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			usage := profileUsage(100, 400)
			result, _, err := loader.pacer.admit(context.Background(), loader.duf, 1, usage)
			if err != nil {
				failures <- err
				return
			}
			results <- result
		}()
	}
	workers.Wait()
	close(results)
	close(failures)
	require.Len(t, results, 3)
	require.Len(t, failures, 5)
	for err := range failures {
		require.ErrorIs(t, err, merr.ErrSegmentRequestResourceFailed)
	}
	require.EqualValues(t, 800, loader.pacer.ledger.reserved().MemorySize)
	for result := range results {
		workers.Add(1)
		go func(admission *loadAdmission) { defer workers.Done(); admission.Release() }(result)
	}
	workers.Wait()
	require.Zero(t, loader.pacer.ledger.reserved())
	require.Zero(t, loader.pacer.inflight.count)
}

func TestSegmentLoadPacerRejectsDemandOverflow(t *testing.T) {
	loader := newResourceTestLoader(t, false)
	mockSharedLimit(t, 100)
	usage := profileUsage(1, ^uint64(0))
	info := &querypb.SegmentLoadInfo{SegmentID: 1}
	a, _, err := loader.pacer.admit(context.Background(), loader.duf, info.GetSegmentID(), usage)
	require.NoError(t, err)
	before := loader.pacer.ledger
	_, _, err = loader.pacer.admit(context.Background(), loader.duf, info.GetSegmentID(), usage)
	require.ErrorIs(t, err, merr.ErrSegmentRequestResourceFailed)
	require.Equal(t, before, loader.pacer.ledger)
	a.Release()
	require.Zero(t, loader.pacer.ledger)
}

func TestSegmentLoadPacerCacheRollback(t *testing.T) {
	for _, stage := range []string{"already canceled", "canceled during reserve", "canceled during sampling", "panic during sampling"} {
		t.Run(stage, func(t *testing.T) {
			loader := newResourceTestLoader(t, true)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if stage == "already canceled" {
				cancel()
			}
			reserves, releases := 0, 0
			defer mockey.Mock(loadresource.TryReserve).To(func(context.Context, LoadResource) (bool, error) {
				reserves++
				if stage == "canceled during reserve" {
					cancel()
				}
				return true, nil
			}).Build().UnPatch()
			defer mockey.Mock(loadresource.Release).To(func(resource LoadResource) {
				require.Equal(t, LoadResource{MemorySize: 40}, resource)
				releases++
			}).Build().UnPatch()
			defer mockey.Mock((*diskUsageFetcher).GetDiskUsage).To(func(*diskUsageFetcher) (int64, error) {
				switch stage {
				case "panic during sampling":
					panic("disk sampling failed")
				case "canceled during sampling":
					cancel()
				default:
					t.Fatal("unexpected disk sampling after cancellation")
				}
				return 0, nil
			}).Build().UnPatch()
			admit := func() {
				a, _, err := loader.pacer.admit(ctx, loader.duf, 1, profileUsage(40, 0))
				require.ErrorIs(t, err, context.Canceled)
				require.Nil(t, a)
			}
			if stage == "panic during sampling" {
				require.PanicsWithValue(t, "disk sampling failed", admit)
			} else {
				admit()
			}
			if stage == "already canceled" {
				require.Zero(t, reserves)
			} else {
				require.Equal(t, 1, reserves)
			}
			require.Equal(t, reserves, releases)
			require.Zero(t, loader.pacer.ledger)
			require.Zero(t, loader.pacer.ledger.reserved())
		})
	}
}

func TestSegmentLoadPacerRejectsMissingMemorySampleWithReservation(t *testing.T) {
	reserved := LoadResource{MemorySize: 10}
	_, err := checkLoadingResource(t.Context(), mlog.With(), profileUsage(10, 0), 1000, LoadResource{}, reserved, loadThresholds(1000, paramtable.Get().QueryNodeCfg.DiskCapacityLimit.GetAsUint64(), false), LoadResource{MemorySize: 20})
	require.ErrorContains(t, err, "get memory failed")
}

func TestSegmentLoadPacerAdmissionRetryClassification(t *testing.T) {
	for _, reason := range []string{"memory_limit", "disk_limit", "memory_pressure", "gpu_limit", "zero_memory", "zero_used_memory_with_reservations", "gpu_error", "disk_error", "negative_disk", "overflow", "canceled"} {
		t.Run(reason, func(t *testing.T) {
			paramtable.InitWithBaseTable(paramtable.NewBaseTable(paramtable.SkipRemote(true), paramtable.SkipEnv(true), paramtable.Files([]string{})))
			params := paramtable.Get()
			require.NoError(t, params.Save(params.QueryNodeCfg.TieredEvictionEnabled.Key, "false"))
			require.NoError(t, params.Save(params.QueryNodeCfg.OverloadedMemoryThresholdPercentage.Key, "90"))
			totalMem := uint64(1000)
			usedMem := uint64(100)
			usage := &loadEstimate{MemorySize: 10}
			loader := &Loader{duf: &diskUsageFetcher{usage: atomic.NewInt64(0), err: atomic.NewError(nil)}}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var gpuErr error
			retry := false
			switch reason {
			case "memory_limit":
				usage.MemorySize = 1000
			case "memory_pressure":
				usage.MemorySize = 850
				retry = true
			case "disk_limit":
				usedMem = totalMem
				usage.DiskSize = params.QueryNodeCfg.DiskCapacityLimit.GetAsUint64()
			case "gpu_limit":
				usage.FieldGpuMemorySize = []uint64{100}
			case "zero_memory":
				totalMem = 0
			case "zero_used_memory_with_reservations":
				usedMem = 0
				loader.pacer.ledger = loadLedger{total: loadDemand{fixed: LoadResource{MemorySize: 20}}}
			case "gpu_error":
				usage.FieldGpuMemorySize = []uint64{10}
				gpuErr = merr.WrapErrParameterInvalidMsg("GPU sampling failed")
			case "disk_error":
				loader.duf.err.Store(merr.WrapErrServiceInternalMsg("disk sampling failed"))
			case "negative_disk":
				loader.duf.usage.Store(-1)

			case "overflow":
				usage.MemorySize = math.MaxUint64
			case "canceled":
				cancel()
			}
			defer mockey.Mock(hardware.GetMemoryCountWithStatus).Return(totalMem, totalMem != 0).Build().UnPatch()
			defer mockey.Mock(hardware.GetUsedMemoryCount).Return(usedMem).Build().UnPatch()
			defer mockey.Mock(hardware.GetAllGPUMemoryInfo).Return([]hardware.GPUMemoryInfo{{TotalMemory: 100, FreeMemory: 100}}, gpuErr).Build().UnPatch()
			outcome := "error"
			if retry {
				outcome = "not_ready"
			} else if reason == "canceled" {
				outcome = "canceled"
			}
			samples := func() uint64 {
				observer := metrics.QueryStageDuration.WithLabelValues("queryNode", "segment_load", "reserve", outcome)
				var sample dto.Metric
				require.NoError(t, observer.(prometheus.Metric).Write(&sample))
				return sample.GetHistogram().GetSampleCount()
			}
			before := samples()
			result, retryable, err := loader.admitUsage(ctx, &querypb.SegmentLoadInfo{SegmentID: 1}, usage)
			require.Equal(t, before+1, samples())
			require.Error(t, err)
			require.Equal(t, retry, retryable)
			require.Nil(t, result)
			if reason == "zero_used_memory_with_reservations" {
				require.Equal(t, LoadResource{MemorySize: 20}, loader.pacer.ledger.reserved())
			} else {
				require.Zero(t, loader.pacer.inflight.count)
				require.Zero(t, loader.pacer.ledger.reserved())
			}
			if gpuErr != nil {
				require.ErrorIs(t, err, gpuErr)
				require.Equal(t, merr.SystemError, merr.GetErrorType(err))
			}
			if reason == "zero_memory" || reason == "zero_used_memory_with_reservations" {
				require.ErrorIs(t, err, merr.ErrServiceInternal)
			}
			if reason == "canceled" {
				require.ErrorIs(t, err, context.Canceled)
			}
		})
	}
}

func TestSegmentLoadPacerCacheAdmissionClassificationAndRollback(t *testing.T) {
	for _, reason := range []string{"refused", "exception", "canceled_after_success", "canceled_after_refusal", "gpu_limit_after_success", "disk_error_after_success"} {
		t.Run(reason, func(t *testing.T) {
			usage := &loadEstimate{MemorySize: 10}
			loader := newResourceTestLoader(t, true)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			cacheErr := merr.WrapErrServiceInternalMsg("cache threw an exception")
			released := 0
			defer mockey.Mock(loadresource.Release).To(func(LoadResource) { released++ }).Build().UnPatch()
			defer mockey.Mock(loadresource.TryReserve).To(func(_ context.Context, _ LoadResource) (bool, error) {
				switch reason {
				case "refused":
					return false, nil
				case "exception":
					return false, cacheErr
				case "canceled_after_success":
					cancel()
					return true, nil
				case "canceled_after_refusal":
					cancel()
					return false, nil
				case "gpu_limit_after_success":
					usage.FieldGpuMemorySize = []uint64{100}
				case "disk_error_after_success":
					loader.duf.err.Store(merr.WrapErrServiceInternalMsg("disk unavailable"))
				}
				return true, nil
			}).Build().UnPatch()
			result, retryable, err := loader.pacer.admit(ctx, loader.duf, 1, usage)
			require.Error(t, err)
			require.Equal(t, reason == "refused", retryable)
			if reason == "canceled_after_success" || reason == "gpu_limit_after_success" || reason == "disk_error_after_success" {
				require.Equal(t, 1, released)
			} else {
				require.Zero(t, released)
			}
			if reason == "exception" {
				require.ErrorIs(t, err, cacheErr)
			}
			require.Nil(t, result)
			require.Zero(t, loader.pacer.inflight.count)
			require.Zero(t, loader.pacer.ledger.reserved())
		})
	}
}

func TestSegmentLoadPacerGPUAdmissionSourceClassification(t *testing.T) {
	for _, reason := range []string{"empty", "invalid_capacity", "overflow", "busy", "partial"} {
		t.Run(reason, func(t *testing.T) {
			infos := []hardware.GPUMemoryInfo{{TotalMemory: 100, FreeMemory: 50}}
			demand := uint64(10)
			switch reason {
			case "empty":
				infos = nil
			case "invalid_capacity":
				infos[0].FreeMemory = 101
			case "partial":
				infos = append([]hardware.GPUMemoryInfo{{}}, infos...)
			case "busy":
				demand = 60
			case "overflow":
				demand = math.MaxUint64
			}
			defer mockey.Mock(hardware.GetAllGPUMemoryInfo).Return(infos, nil).Build().UnPatch()
			if reason == "partial" {
				retry, err := checkSegmentGpuMemSize([]uint64{60, 60}, 1)
				require.Error(t, err)
				require.True(t, retry)
			}
			if reason == "busy" {
				for _, fields := range [][]uint64{{60, 100}, {60, 60}, {60, 40}} {
					retry, err := checkSegmentGpuMemSize(fields, 1)
					require.Error(t, err)
					require.False(t, retry)
				}
			}
			retry, err := checkSegmentGpuMemSize([]uint64{demand}, 1)
			require.Equal(t, reason == "partial", err == nil)
			require.Equal(t, reason == "busy", retry)
		})
	}
}

func TestSegmentLoadPacerCPUAdmissionSkipsGPUProbe(t *testing.T) {
	defer mockey.Mock(hardware.GetAllGPUMemoryInfo).To(func() ([]hardware.GPUMemoryInfo, error) {
		t.Error("CPU-only admission must not probe GPU memory")
		return nil, merr.WrapErrServiceInternalMsg("unrelated GPU sampling failed")
	}).Build().UnPatch()
	retry, err := checkSegmentGpuMemSize(nil, 1)
	require.NoError(t, err)
	require.False(t, retry)
}

func TestGPUFieldPackingRefusal(t *testing.T) {
	cards := []hardware.GPUMemoryInfo{{TotalMemory: 10, FreeMemory: 10}, {TotalMemory: 10, FreeMemory: 10}}
	defer mockey.Mock(hardware.GetAllGPUMemoryInfo).Return(cards, nil).Build().UnPatch()
	retry, err := checkSegmentGpuMemSize([]uint64{6, 6, 6}, 1)
	require.ErrorIs(t, err, merr.ErrSegmentRequestResourceFailed)
	require.False(t, retry, "three indivisible fields cannot fit on two empty GPUs")

	// The greedy order fails, but putting 4+4 on one GPU and 6 on the other works.
	fields := []uint64{4, 4, 6}
	retry, err = checkSegmentGpuMemSize(fields, 1)
	require.ErrorIs(t, err, merr.ErrSegmentRequestResourceFailed)
	require.True(t, retry)
	require.Equal(t, []uint64{4, 4, 6}, fields)
}

func TestImpossibleGPUPlanDoesNotDrainActiveLoads(t *testing.T) {
	for _, name := range []string{"tiered", "non-tiered", "tiered-limit-change"} {
		t.Run(name, func(t *testing.T) {
			loader := newResourceTestLoader(t, name != "non-tiered")
			setInflightRatio(t, "0.1")
			defer mockey.Mock(loadresource.TryReserve).To(func(context.Context, LoadResource) (bool, error) {
				params := paramtable.Get()
				return true, params.Save(params.QueryNodeCfg.LoadMaxInflightRatio.Key, "0.1")
			}).Build().UnPatch()
			defer mockey.Mock(loadresource.Release).To(func(LoadResource) {}).Build().UnPatch()
			active, err := admitInflight(t.Context(), loader, 40)
			require.NoError(t, err)
			defer active.admission.Release()
			if name == "tiered-limit-change" {
				setInflightRatio(t, "0")
			}
			usage := &loadEstimate{InflightBytes: 600, FieldGpuMemorySize: []uint64{100}}
			_, retry, err := loader.pacer.admit(t.Context(), loader.duf, 1, usage)
			require.ErrorIs(t, err, merr.ErrSegmentRequestResourceFailed)
			require.False(t, retry)
			require.EqualValues(t, 40, loader.pacer.inflight.bytes)
		})
	}
}

func TestGPUPlacementFailureDoesNotRequestExclusiveAdmission(t *testing.T) {
	paramtable.InitWithBaseTable(paramtable.NewBaseTable(paramtable.SkipRemote(true), paramtable.SkipEnv(true), paramtable.Files([]string{})))
	setInflightRatio(t, "0.1")
	require.NoError(t, paramtable.Get().Save(paramtable.Get().QueryNodeCfg.TieredEvictionEnabled.Key, "false"))
	loader := &Loader{duf: &diskUsageFetcher{usage: atomic.NewInt64(0), err: atomic.NewError(nil)}}
	defer mockey.Mock(hardware.GetMemoryCountWithStatus).Return(uint64(1000), true).Build().UnPatch()
	defer mockey.Mock(hardware.GetUsedMemoryCount).Return(uint64(100)).Build().UnPatch()
	active, err := admitInflight(t.Context(), loader, 40)
	require.NoError(t, err)
	defer active.admission.Release()
	cards := []hardware.GPUMemoryInfo{{TotalMemory: 100, FreeMemory: 100}, {TotalMemory: 100, FreeMemory: 100}}
	defer mockey.Mock(hardware.GetAllGPUMemoryInfo).To(func() ([]hardware.GPUMemoryInfo, error) {
		require.True(t, loader.pacer.mu.TryLock())
		loader.pacer.mu.Unlock()
		return cards, nil
	}).Build().UnPatch()
	// Both large fields need their own GPU, leaving no room for the third.
	// The necessary capacity bounds alone do not detect this combination.
	u := &loadEstimate{InflightBytes: 600, FieldGpuMemorySize: []uint64{70, 70, 40}}
	_, retry, err := loader.pacer.admit(t.Context(), loader.duf, 1, u)
	require.ErrorIs(t, err, merr.ErrSegmentRequestResourceFailed)
	require.True(t, retry)
	var oversized *oversizedLoadError
	require.NotErrorAs(t, err, &oversized)
	// An in-budget byte waiter can also pause dispatch. It must pass placement first.
	u.InflightBytes = 90
	_, retry, err = loader.pacer.admit(t.Context(), loader.duf, 1, u)
	require.ErrorIs(t, err, merr.ErrSegmentRequestResourceFailed)
	require.True(t, retry)
	var limited *inflightLoadError
	require.NotErrorAs(t, err, &limited)
	u.FieldGpuMemorySize = []uint64{70, 70}
	_, retry, err = loader.pacer.admit(t.Context(), loader.duf, 1, u)
	require.ErrorAs(t, err, &limited)
	require.True(t, retry && limited.ByteLimited())
	require.True(t, limited.CanRetryAfter(scheduler.InflightHint{CheckBytes: true, UsedBytes: 10}))
	require.False(t, limited.CanRetryAfter(scheduler.InflightHint{CheckBytes: true, UsedBytes: 11}))
	u.InflightBytes = 600
	_, retry, err = loader.pacer.admit(t.Context(), loader.duf, 1, u)
	require.True(t, retry)
	require.ErrorAs(t, err, &oversized)
}

func TestOversizedGPUPlanCanRequestDrainWhileSlotIsBusy(t *testing.T) {
	for name, tiered := range map[string]bool{"tiered": true, "non-tiered": false} {
		t.Run(name, func(t *testing.T) {
			loader := newResourceTestLoader(t, tiered)
			setInflightRatio(t, "0.8") // 800 bytes
			defer mockey.Mock(loadresource.TryReserve).Return(true, nil).Build().UnPatch()
			defer mockey.Mock(loadresource.Release).To(func(LoadResource) {}).Build().UnPatch()
			active, err := testAdmit(t.Context(), loader, &loadEstimate{FieldGpuMemorySize: []uint64{1}})
			require.NoError(t, err)
			defer active.admission.Release()
			plan := &Plan{native: newTestNativeLoad(t), loader: loader, usage: &loadEstimate{
				InflightBytes: 600, FieldGpuMemorySize: []uint64{10},
			}}
			// A lower live limit can turn a cached GPU waiter into an oversized plan.
			_, retry, err := plan.Admit(t.Context())
			var wait *inflightLoadError
			require.ErrorAs(t, err, &wait)
			require.True(t, retry && wait.waitForGPU)
			setInflightRatio(t, "0.1")
			// Placement pressure must not drain unrelated loads or consume a physical retry.
			gpu := mockey.Mock((*loadEstimate).checkGPU).Return(true, merr.WrapErrSegmentRequestResourceFailed("GPU")).Build()
			_, retry, err = plan.Admit(t.Context())
			gpu.UnPatch()
			require.ErrorAs(t, err, &wait)
			require.True(t, retry && wait.waitForGPU)

			var oversized *oversizedLoadError
			for range 2 {
				_, retry, err = plan.Admit(t.Context())
				require.True(t, retry)
				require.ErrorAs(t, err, &oversized)
			}
			require.Equal(t, 1, loader.pacer.inflight.count)
			active.admission.Release()
			select {
			case <-oversized.AdmissionIdle():
			default:
				t.Fatal("releasing the GPU slot did not wake the oversized load")
			}
			// The drain grants a turn, not a reservation. Placement can still fail.
			defer mockey.Mock((*loadEstimate).checkGPU).Return(false, merr.WrapErrSegmentRequestResourceFailed("GPU")).Build().UnPatch()
			_, retry, err = plan.Admit(t.Context())
			require.ErrorIs(t, err, merr.ErrSegmentRequestResourceFailed)
			require.False(t, retry)
			require.Zero(t, loader.pacer.inflight)
		})
	}
}

func TestGPUWaiterNeedsRoomForItsBytes(t *testing.T) {
	loader := newResourceTestLoader(t, false)
	setInflightRatio(t, "0.1") // 100 bytes
	gpu := &loadEstimate{InflightBytes: 80, FieldGpuMemorySize: []uint64{1}}
	first, err := testAdmit(t.Context(), loader, gpu)
	require.NoError(t, err)
	_, err = testAdmit(t.Context(), loader, gpu)
	var waiter *inflightLoadError
	require.ErrorAs(t, err, &waiter)
	require.True(t, waiter.CanRetryAfter(first.admission.Release()))

	// A higher-priority CPU plan runs first, leaving only 60 bytes.
	cpu, err := admitInflight(t.Context(), loader, 40)
	require.NoError(t, err)
	require.False(t, waiter.CanRetryAfter(cpu.admission.InflightAtAdmission()))
	require.True(t, waiter.CanRetryAfter(cpu.admission.Release()))
}

func TestConcurrentGPUAdmissionsWithStaleSample(t *testing.T) {
	for name, tiered := range map[string]bool{"tiered": true, "non-tiered": false} {
		t.Run(name, func(t *testing.T) {
			loader := newResourceTestLoader(t, tiered)
			setInflightRatio(t, "0")
			defer mockey.Mock(loadresource.TryReserve).Return(true, nil).Build().UnPatch()
			defer mockey.Mock(loadresource.Release).To(func(LoadResource) {}).Build().UnPatch()
			// Both requests see an empty device until the first worker actually allocates.
			gpu := &loadEstimate{FieldGpuMemorySize: []uint64{60}}
			first, err := testAdmit(t.Context(), loader, gpu)
			require.NoError(t, err)
			second, err := testAdmit(t.Context(), loader, gpu)
			require.ErrorIs(t, err, merr.ErrSegmentRequestResourceFailed)
			require.True(t, second.RetryAdmission)
			var limited *inflightLoadError
			require.ErrorAs(t, err, &limited)
			cpu, err := admitInflight(t.Context(), loader, 10)
			require.NoError(t, err)
			require.False(t, limited.CanRetryAfter(cpu.admission.InflightAtAdmission()))
			require.True(t, limited.CanRetryAfter(first.admission.Release()))
			next, err := testAdmit(t.Context(), loader, gpu)
			require.NoError(t, err)
			require.False(t, limited.CanRetryAfter(cpu.admission.Release()))
			require.Zero(t, first.admission.Release(), "a duplicate release cannot wake a second waiter")
			_, err = testAdmit(t.Context(), loader, gpu)
			require.ErrorAs(t, err, &limited)
			next.admission.Release()
			require.Zero(t, loader.pacer.inflight)
			require.Zero(t, loader.pacer.ledger)
		})
	}
}

func TestBusyGPUAdmissionSkipsResourceSampling(t *testing.T) {
	loader := newResourceTestLoader(t, false)
	first, err := testAdmit(t.Context(), loader, &loadEstimate{FieldGpuMemorySize: []uint64{60}})
	require.NoError(t, err)
	defer first.admission.Release()
	limit := mockey.Mock(loadresource.GetSharedLoadOverheadLimit).Return(LoadResource{}, nil).Build()
	defer limit.UnPatch()
	plan := &Plan{native: newTestNativeLoad(t), loader: loader, usage: profileUsage(1, 1)}
	plan.usage.FieldGpuMemorySize = []uint64{1}
	tooLarge := &loadEstimate{MemorySize: 1001, FieldGpuMemorySize: []uint64{1}}
	_, retry, err := loader.pacer.admit(t.Context(), loader.duf, 1, tooLarge)
	require.ErrorIs(t, err, merr.ErrSegmentRequestResourceFailed)
	require.False(t, retry, "reject impossible plans even when the GPU is busy")
	for range 3 {
		_, retry, err := plan.Admit(t.Context())
		var busy *inflightLoadError
		require.ErrorAs(t, err, &busy)
		require.True(t, retry && busy.waitForGPU)
	}
	require.Equal(t, 1, limit.Times(), "only the first attempt samples limits")
	first.admission.Release()
	admission, _, err := plan.Admit(t.Context())
	require.NoError(t, err)
	admission.Release()
	require.Equal(t, 2, limit.Times())
}

func TestFailedCacheReservationReturnsGPUCapacity(t *testing.T) {
	loader := newResourceTestLoader(t, true)
	gpu := &loadEstimate{FieldGpuMemorySize: []uint64{60}}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	defer mockey.Mock(loadresource.TryReserve).To(func(context.Context, LoadResource) (bool, error) {
		cancel()
		return true, nil
	}).Build().UnPatch()
	defer mockey.Mock(loadresource.Release).To(func(LoadResource) {}).Build().UnPatch()
	_, err := testAdmit(ctx, loader, gpu)
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, loader.pacer.inflight)
	next, err := testAdmit(t.Context(), loader, gpu)
	require.NoError(t, err)
	next.admission.Release()
}

func setInflightRatio(t *testing.T, value string) {
	t.Helper()
	params := paramtable.Get()
	require.NoError(t, params.Save(params.QueryNodeCfg.LoadMaxInflightRatio.Key, value))
	t.Cleanup(func() { require.NoError(t, params.Reset(params.QueryNodeCfg.LoadMaxInflightRatio.Key)) })
}

type requestResourceResult struct {
	admission      *loadAdmission
	RetryAdmission bool
}

func testAdmit(ctx context.Context, loader *Loader, usage *loadEstimate) (requestResourceResult, error) {
	a, retry, err := loader.pacer.admit(ctx, loader.duf, 1, usage)
	return requestResourceResult{a, retry}, err
}

func admitInflight(ctx context.Context, loader *Loader, bytes uint64) (requestResourceResult, error) {
	return testAdmit(ctx, loader, &loadEstimate{MemorySize: 10, InflightBytes: bytes})
}

func TestSegmentLoadPacerInflightLimitAndOversize(t *testing.T) {
	loader := newResourceTestLoader(t, false)
	setInflightRatio(t, "0.1")
	zero, err := admitInflight(context.Background(), loader, 0)
	require.NoError(t, err)
	rejected, err := admitInflight(context.Background(), loader, 101)
	require.Error(t, err)
	require.True(t, rejected.RetryAdmission)
	zero.admission.Release()
	large, err := admitInflight(context.Background(), loader, 101)
	require.NoError(t, err)
	require.EqualValues(t, 101, loader.pacer.inflight.bytes)
	rejected, err = admitInflight(context.Background(), loader, 0)
	require.Error(t, err)
	require.True(t, rejected.RetryAdmission)
	large.admission.Release()
	large.admission.Release()
	require.Zero(t, loader.pacer.inflight.bytes)
	first, err := admitInflight(context.Background(), loader, 60)
	require.NoError(t, err)
	_, err = admitInflight(context.Background(), loader, 41)
	require.Error(t, err)
	second, err := admitInflight(context.Background(), loader, 40)
	require.NoError(t, err)
	first.admission.Release()
	require.EqualValues(t, 40, loader.pacer.inflight.bytes)
	second.admission.Release()
}

func TestSegmentLoadPacerInflightRatioAboveOne(t *testing.T) {
	loader := newResourceTestLoader(t, false)
	setInflightRatio(t, "2.0")
	first, err := admitInflight(t.Context(), loader, 1500)
	require.NoError(t, err)
	defer first.admission.Release()
	_, err = admitInflight(t.Context(), loader, 501)
	require.Error(t, err)
	second, err := admitInflight(t.Context(), loader, 500)
	require.NoError(t, err)
	second.admission.Release()
	require.Equal(t, uint64(math.MaxUint64), inflightLimit(1000, math.MaxFloat64))
}

func TestInflightFallbackSkipsCapacityRecheck(t *testing.T) {
	paramtable.Init()
	cfg := paramtable.Get()
	mode := cfg.QueryNodeCfg.LoadDynamicInflightMode.Key
	tiered := cfg.QueryNodeCfg.TieredEvictionEnabled.Key
	setInflightRatio(t, "1")
	t.Cleanup(func() {
		require.NoError(t, cfg.Reset(mode))
		require.NoError(t, cfg.Reset(tiered))
	})
	require.NoError(t, cfg.Save(mode, "enforce"))
	sample := mockey.Mock(hardware.GetMemoryCountWithStatus).Return(uint64(1<<30), false).Build()
	defer sample.UnPatch()
	for _, enabled := range []string{"false", "true"} {
		require.NoError(t, cfg.Save(tiered, enabled))
		loader := &Loader{duf: &diskUsageFetcher{usage: atomic.NewInt64(0), err: atomic.NewError(nil)}}
		p := &loader.pacer
		p.inflight.count = 1
		p.window = inflightWindow{mode: "enforce", capacity: 128 << 20, ceiling: 128 << 20, target: 48 << 20, sampledAt: time.Now()}
		before := sample.Times()
		_, err := admitInflight(t.Context(), loader, 64<<20)
		var oversized *oversizedLoadError
		require.ErrorAs(t, err, &oversized)
		require.Equal(t, before+1, sample.Times(), "one lookup per admission check")
		require.True(t, oversized.StillOversized())
		require.Equal(t, before+2, sample.Times(), "one lookup per drain check")
		require.EqualValues(t, 128<<20, p.window.ceiling)
		require.EqualValues(t, 48<<20, p.window.target)
	}
}

func TestSegmentLoadPacerExplicitStaticLimit(t *testing.T) {
	loader := newResourceTestLoader(t, false)
	require.Equal(t, "disabled", dynamicInflightMode())
	setInflightRatio(t, "0.6") // The test loader has 1,000 bytes of memory.
	first, err := admitInflight(t.Context(), loader, 600)
	require.NoError(t, err)
	defer first.admission.Release()
	blocked, err := admitInflight(t.Context(), loader, 1)
	require.ErrorIs(t, err, errInflightLimit)
	require.True(t, blocked.RetryAdmission)
	setInflightRatio(t, "0")
	second, err := admitInflight(t.Context(), loader, 1)
	require.NoError(t, err)
	second.admission.Release()
}

func TestSegmentLoadPacerDefaultInflightAndOverflowRecovery(t *testing.T) {
	loader := newResourceTestLoader(t, false)
	require.Zero(t, inflightRatio())
	first, err := admitInflight(context.Background(), loader, math.MaxUint64)
	require.NoError(t, err)
	second, err := admitInflight(context.Background(), loader, 10)
	require.NoError(t, err)
	require.EqualValues(t, 1, loader.pacer.inflight.carry)
	setInflightRatio(t, "1")
	_, err = admitInflight(context.Background(), loader, 0)
	require.Error(t, err)
	first.admission.Release()
	require.EqualValues(t, 10, loader.pacer.inflight.bytes)
	second.admission.Release()
	require.Zero(t, loader.pacer.inflight.bytes)
}

func TestSegmentLoadPacerProvisionalAdmissionBlocksConcurrentCacheWait(t *testing.T) {
	loader := newResourceTestLoader(t, true)
	setInflightRatio(t, "0.1")
	entered, resume := make(chan struct{}), make(chan struct{})
	defer mockey.Mock(loadresource.TryReserve).To(func(context.Context, LoadResource) (bool, error) {
		close(entered)
		<-resume
		return true, nil
	}).Build().UnPatch()
	var released atomic.Int32
	defer mockey.Mock(loadresource.Release).To(func(LoadResource) { released.Inc() }).Build().UnPatch()
	resultCh := make(chan requestResourceResult, 1)
	errCh := make(chan error, 1)
	go func() {
		result, err := admitInflight(context.Background(), loader, 60)
		resultCh <- result
		errCh <- err
	}()
	<-entered
	loader.pacer.mu.Lock()
	require.Equal(t, 1, loader.pacer.inflight.count)
	require.EqualValues(t, 60, loader.pacer.inflight.bytes)
	loader.pacer.mu.Unlock()
	rejected, err := admitInflight(context.Background(), loader, 41)
	require.Error(t, err)
	require.True(t, rejected.RetryAdmission)
	close(resume)
	require.NoError(t, <-errCh)
	result := (<-resultCh)
	result.admission.Release()
	require.EqualValues(t, 1, released.Load())
	require.Empty(t, loader.pacer.inflight.count)
	require.Zero(t, loader.pacer.inflight.bytes)
}

func TestProvisionalRollbackReportsOverlappingRelease(t *testing.T) {
	for _, canceled := range []bool{false, true} {
		t.Run(map[bool]string{false: "refused", true: "canceled"}[canceled], func(t *testing.T) {
			loader := newResourceTestLoader(t, true)
			setInflightRatio(t, "0.1") // 100 bytes
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var active *loadAdmission
			defer mockey.Mock(loadresource.Release).To(func(LoadResource) {}).Build().UnPatch()
			defer mockey.Mock(loadresource.TryReserve).To(func(context.Context, LoadResource) (bool, error) {
				if active == nil {
					return true, nil
				}
				require.EqualValues(t, 40, active.Release().UsedBytes)
				if canceled {
					cancel()
				}
				return false, nil
			}).Build().UnPatch()
			first, err := admitInflight(ctx, loader, 60)
			require.NoError(t, err)
			active = first.admission
			_, err = admitInflight(ctx, loader, 70)
			var waiter *inflightLoadError
			require.ErrorAs(t, err, &waiter)
			result, err := admitInflight(ctx, loader, 40)
			require.Equal(t, !canceled, result.RetryAdmission)
			if canceled {
				require.ErrorIs(t, err, context.Canceled)
			} else {
				require.ErrorIs(t, err, merr.ErrSegmentRequestResourceFailed)
			}
			var rollback interface{ InflightAfterRollback() scheduler.InflightHint }
			require.ErrorAs(t, err, &rollback)
			require.True(t, waiter.CanRetryAfter(rollback.InflightAfterRollback()))
			require.Zero(t, loader.pacer.inflight)
		})
	}
}

func TestSegmentLoadPacerProvisionalRollback(t *testing.T) {
	for _, reason := range []string{"false", "error", "cancel", "shrink"} {
		t.Run(reason, func(t *testing.T) {
			loader := newResourceTestLoader(t, true)
			setInflightRatio(t, "0.1")
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var releases int
			defer mockey.Mock(loadresource.Release).To(func(LoadResource) { releases++ }).Build().UnPatch()
			calls := 0
			defer mockey.Mock(loadresource.TryReserve).To(func(context.Context, LoadResource) (bool, error) {
				calls++
				if calls == 1 {
					return true, nil
				}
				switch reason {
				case "false":
					return false, nil
				case "error":
					return false, merr.WrapErrServiceInternalMsg("cache error")
				case "cancel":
					cancel()
				case "shrink":
					require.NoError(t, paramtable.Get().Save(paramtable.Get().QueryNodeCfg.LoadMaxInflightRatio.Key, "0.05"))
				}
				return true, nil
			}).Build().UnPatch()
			first, err := admitInflight(context.Background(), loader, 40)
			require.NoError(t, err)
			result, err := admitInflight(ctx, loader, 40)
			require.Error(t, err)
			require.Equal(t, reason == "false" || reason == "shrink", result.RetryAdmission)
			var rollback *admissionRollback
			require.NotErrorAs(t, err, &rollback, "no other load finished during the cache request")
			require.Nil(t, result.admission)
			require.Equal(t, 1, loader.pacer.inflight.count)
			require.EqualValues(t, 40, loader.pacer.inflight.bytes)
			require.EqualValues(t, 10, loader.pacer.ledger.reserved().MemorySize)
			if reason == "cancel" || reason == "shrink" {
				require.Equal(t, 1, releases)
			} else {
				require.Zero(t, releases)
			}
			first.admission.Release()
			require.Zero(t, loader.pacer.inflight.bytes)
		})
	}
}

func TestSegmentLoadPacerTieredEvictionBeforeRSSCheck(t *testing.T) {
	paramtable.InitWithBaseTable(paramtable.NewBaseTable(paramtable.SkipRemote(true), paramtable.SkipEnv(true), paramtable.Files([]string{})))
	params := paramtable.Get()
	require.NoError(t, params.Save(params.QueryNodeCfg.TieredEvictionEnabled.Key, "true"))
	loader := &Loader{duf: &diskUsageFetcher{usage: atomic.NewInt64(0), err: atomic.NewError(nil)}}
	used := uint64(1000)
	defer mockey.Mock(hardware.GetUsedMemoryCount).To(func() uint64 { return used }).Build().UnPatch()
	defer mockey.Mock(hardware.GetMemoryCountWithStatus).Return(uint64(1000), true).Build().UnPatch()
	defer mockey.Mock(loadresource.TryReserve).To(func(context.Context, LoadResource) (bool, error) { used = 100; return true, nil }).Build().UnPatch()
	defer mockey.Mock(loadresource.Release).To(func(LoadResource) {}).Build().UnPatch()
	result, err := admitInflight(context.Background(), loader, 10)
	require.NoError(t, err)
	result.admission.Release()
}

func TestSegmentLoadPacerProvisionalNonlinearRollback(t *testing.T) {
	loader := newResourceTestLoader(t, true)
	setInflightRatio(t, "0.1")
	limit := mockSharedLimit(t, 100)
	firstUsage := profileUsage(10, 400)
	firstUsage.InflightBytes = 40
	calls := 0
	defer mockey.Mock(loadresource.Release).To(func(LoadResource) {}).Build().UnPatch()
	defer mockey.Mock(loadresource.TryReserve).To(func(context.Context, LoadResource) (bool, error) {
		calls++
		if calls == 1 {
			return true, nil
		}
		loader.pacer.mu.Lock()
		require.EqualValues(t, 110, loader.pacer.ledger.reserved().MemorySize)
		require.EqualValues(t, 100, loader.pacer.ledger.limits.MemorySize)
		require.EqualValues(t, 80, loader.pacer.inflight.bytes)
		loader.pacer.mu.Unlock()
		return false, nil
	}).Build().UnPatch()
	first, err := testAdmit(context.Background(), loader, firstUsage)
	require.NoError(t, err)
	limit.MemorySize = 400
	secondUsage := profileUsage(10, 400)
	secondUsage.InflightBytes = 40
	_, err = testAdmit(context.Background(), loader, secondUsage)
	require.Error(t, err)
	require.EqualValues(t, 110, loader.pacer.ledger.reserved().MemorySize)
	require.EqualValues(t, 100, loader.pacer.ledger.limits.MemorySize)
	firstUsage.InflightBytes = 1
	require.EqualValues(t, 40, loader.pacer.inflight.bytes)
	first.admission.Release()
	require.Zero(t, loader.pacer.inflight.bytes)
	require.Zero(t, loader.pacer.ledger.limits)
}

func TestSegmentLoadPacerRSSSamplingSerializesWithRelease(t *testing.T) {
	paramtable.InitWithBaseTable(paramtable.NewBaseTable(paramtable.SkipRemote(true), paramtable.SkipEnv(true), paramtable.Files([]string{})))
	params := paramtable.Get()
	require.NoError(t, params.Save(params.QueryNodeCfg.TieredEvictionEnabled.Key, "false"))
	require.NoError(t, params.Save(params.QueryNodeCfg.OverloadedMemoryThresholdPercentage.Key, "90"))
	loader := &Loader{duf: &diskUsageFetcher{usage: atomic.NewInt64(0), err: atomic.NewError(nil)}}
	sampling, resume := make(chan struct{}), make(chan struct{})
	var block atomic.Bool
	defer mockey.Mock(hardware.GetUsedMemoryCount).To(func() uint64 {
		if block.Load() {
			close(sampling)
			<-resume
		}
		return 100
	}).Build().UnPatch()
	defer mockey.Mock(hardware.GetMemoryCountWithStatus).Return(uint64(1000), true).Build().UnPatch()
	first, err := testAdmit(context.Background(), loader, &loadEstimate{MemorySize: 700})
	require.NoError(t, err)
	block.Store(true)
	resultCh := make(chan requestResourceResult, 1)
	errCh := make(chan error, 1)
	go func() {
		result, err := testAdmit(context.Background(), loader, &loadEstimate{MemorySize: 100})
		resultCh <- result
		errCh <- err
	}()
	<-sampling
	releaseStarted, releaseDone := make(chan struct{}), make(chan struct{})
	go func() { close(releaseStarted); first.admission.Release(); close(releaseDone) }()
	<-releaseStarted
	select {
	case <-releaseDone:
		t.Error("release removed reservation while RSS sampling was in progress")
	case <-time.After(20 * time.Millisecond):
	}
	close(resume)
	require.NoError(t, <-errCh)
	second := <-resultCh
	<-releaseDone
	require.EqualValues(t, 100, loader.pacer.ledger.reserved().MemorySize)
	second.admission.Release()
	require.Zero(t, loader.pacer.ledger.reserved())
}

func TestSegmentLoadPacerPanicBeforeHandoffRollsBack(t *testing.T) {
	loader := newResourceTestLoader(t, true)
	defer mockey.Mock(loadresource.TryReserve).Return(true, nil).Build().UnPatch()
	released := 0
	defer mockey.Mock(loadresource.Release).To(func(LoadResource) { released++ }).Build().UnPatch()
	defer mockey.Mock(mlog.Debug).To(func(context.Context, string, ...mlog.Field) { panic("logging after admission was assigned") }).Build().UnPatch()
	require.Panics(t, func() { _, _ = admitInflight(context.Background(), loader, 10) })
	require.Equal(t, 1, released)
	require.Empty(t, loader.pacer.inflight.count)
	require.Zero(t, loader.pacer.ledger.reserved())
	require.Zero(t, loader.pacer.inflight.bytes)
	require.Zero(t, loader.pacer.ledger.limits)
}

func TestSegmentLoadPacerRechecksCapacityAfterCacheWait(t *testing.T) {
	paramtable.InitWithBaseTable(paramtable.NewBaseTable(paramtable.SkipRemote(true), paramtable.SkipEnv(true), paramtable.Files([]string{})))
	params := paramtable.Get()
	require.NoError(t, params.Save(params.QueryNodeCfg.TieredEvictionEnabled.Key, "true"))
	setInflightRatio(t, "0.2")
	loader := &Loader{duf: &diskUsageFetcher{usage: atomic.NewInt64(0), err: atomic.NewError(nil)}}
	capacity := uint64(1000)
	defer mockey.Mock(hardware.GetMemoryCountWithStatus).To(func() (uint64, bool) { return capacity, true }).Build().UnPatch()
	defer mockey.Mock(hardware.GetUsedMemoryCount).Return(uint64(100)).Build().UnPatch()
	calls, released := 0, 0
	defer mockey.Mock(loadresource.TryReserve).To(func(context.Context, LoadResource) (bool, error) {
		calls++
		if calls == 2 {
			capacity = 500
		}
		return true, nil
	}).Build().UnPatch()
	defer mockey.Mock(loadresource.Release).To(func(LoadResource) { released++ }).Build().UnPatch()
	first, err := admitInflight(t.Context(), loader, 80)
	require.NoError(t, err)
	defer first.admission.Release()
	second, err := admitInflight(t.Context(), loader, 80)
	require.Error(t, err)
	require.True(t, second.RetryAdmission)
	require.Equal(t, 2, calls)
	require.Equal(t, 1, released)
	require.EqualValues(t, 80, loader.pacer.inflight.bytes)
}

func TestPacerRechecksDiskThresholdAtAdmission(t *testing.T) {
	loader := newResourceTestLoader(t, false)
	params := paramtable.Get()
	key := params.QueryNodeCfg.DiskCapacityLimit.Key
	require.NoError(t, params.Save(key, "100"))
	defer mockey.Mock((*diskUsageFetcher).GetDiskUsage).To(func(*diskUsageFetcher) (int64, error) {
		return 50 << 30, params.Save(key, "60")
	}).Build().UnPatch()
	admission, retry, err := loader.pacer.admit(t.Context(), loader.duf, 1, &loadEstimate{DiskSize: 20 << 30})
	require.ErrorIs(t, err, merr.ErrSegmentRequestResourceFailed)
	require.True(t, retry)
	require.Nil(t, admission)
	require.Zero(t, loader.pacer.ledger)
	require.Zero(t, loader.pacer.inflight)
}

func TestOversizedRefusalNotifiesOnlyWhenIdle(t *testing.T) {
	loader := newResourceTestLoader(t, false)
	setInflightRatio(t, "0.1")
	a, err := admitInflight(t.Context(), loader, 40)
	require.NoError(t, err)
	b, err := admitInflight(t.Context(), loader, 30)
	require.NoError(t, err)
	require.Equal(t, scheduler.InflightHint{CheckBytes: true, UsedBytes: 40, CheckGPU: true}, a.admission.InflightAtAdmission())
	require.EqualValues(t, 70, b.admission.InflightAtAdmission().UsedBytes)
	_, err = admitInflight(t.Context(), loader, 50)
	require.ErrorIs(t, err, merr.ErrSegmentRequestResourceFailed)
	var limited *inflightLoadError
	require.ErrorAs(t, err, &limited)
	require.False(t, limited.CanRetryAfter(scheduler.InflightHint{CheckGPU: true}))
	require.True(t, limited.CanRetryAfter(scheduler.InflightHint{CheckBytes: true, UsedBytes: 50}))
	require.False(t, limited.CanRetryAfter(scheduler.InflightHint{CheckBytes: true, UsedBytes: 51}))

	var oversized *oversizedLoadError
	require.NotErrorAs(t, err, &oversized)
	_, err = admitInflight(t.Context(), loader, 101)
	require.ErrorIs(t, err, merr.ErrSegmentRequestResourceFailed)
	require.ErrorAs(t, err, &oversized)
	require.Equal(t, scheduler.InflightHint{CheckBytes: true, UsedBytes: 30, CheckGPU: true}, a.admission.Release())
	require.Zero(t, a.admission.Release())
	select {
	case <-oversized.AdmissionIdle():
		t.Fatal("still busy")
	default:
	}
	b.admission.Release()
	select {
	case <-oversized.AdmissionIdle():
	default:
		t.Fatal("missed idle notification")
	}
	require.Zero(t, loader.pacer.inflight)
}

func TestStandalonePeakRefusedBeforeDraining(t *testing.T) {
	loader := newResourceTestLoader(t, false)
	mockSharedLimit(t, 400)
	setInflightRatio(t, "0.1")
	active, err := admitInflight(t.Context(), loader, 40)
	require.NoError(t, err)
	defer active.admission.Release()
	usage := profileUsage(700, 500)
	usage.InflightBytes = 700
	_, retry, err := loader.pacer.admit(t.Context(), loader.duf, 1, usage)
	require.ErrorIs(t, err, merr.ErrSegmentRequestResourceFailed)
	require.False(t, retry)
	require.EqualValues(t, 40, loader.pacer.inflight.bytes)
	// The process itself always needs positive memory in addition to the peak.
	usage = &loadEstimate{MemorySize: 900, InflightBytes: 600}
	_, retry, err = loader.pacer.admit(t.Context(), loader.duf, 1, usage)
	require.ErrorIs(t, err, merr.ErrSegmentRequestResourceFailed)
	require.False(t, retry)
}

func TestDisabledThrottleSamplesCapacityOnlyAfterCacheWait(t *testing.T) {
	paramtable.InitWithBaseTable(paramtable.NewBaseTable(paramtable.SkipRemote(true), paramtable.SkipEnv(true), paramtable.Files([]string{})))
	require.NoError(t, paramtable.Get().Save(paramtable.Get().QueryNodeCfg.TieredEvictionEnabled.Key, "true"))
	setInflightRatio(t, "0")
	loader := &Loader{duf: &diskUsageFetcher{usage: atomic.NewInt64(0), err: atomic.NewError(nil)}}
	samples := 0
	defer mockey.Mock(hardware.GetMemoryCountWithStatus).To(func() (uint64, bool) { samples++; return 1000, true }).Build().UnPatch()
	defer mockey.Mock(hardware.GetUsedMemoryCount).Return(uint64(100)).Build().UnPatch()
	defer mockey.Mock(loadresource.TryReserve).Return(true, nil).Build().UnPatch()
	defer mockey.Mock(loadresource.Release).To(func(LoadResource) {}).Build().UnPatch()
	result, err := admitInflight(t.Context(), loader, 80)
	require.NoError(t, err)
	defer result.admission.Release()
	require.Equal(t, 1, samples)
	require.EqualValues(t, 80, loader.pacer.inflight.bytes)
}

func TestTieredImpossiblePeakDoesNotDrainActiveLoads(t *testing.T) {
	loader := newResourceTestLoader(t, true)
	setInflightRatio(t, "0.1")
	defer mockey.Mock(loadresource.TryReserve).Return(true, nil).Build().UnPatch()
	defer mockey.Mock(loadresource.Release).To(func(LoadResource) {}).Build().UnPatch()
	active, err := admitInflight(t.Context(), loader, 40)
	require.NoError(t, err)
	defer active.admission.Release()
	for _, ratio := range []string{"0.1", "0"} {
		setInflightRatio(t, ratio)
		_, retry, err := loader.pacer.admit(t.Context(), loader.duf, 1, &loadEstimate{MemorySize: 1001, InflightBytes: 600})
		require.ErrorIs(t, err, merr.ErrSegmentRequestResourceFailed)
		require.False(t, retry)
		require.EqualValues(t, 40, loader.pacer.inflight.bytes)
		usage := &loadEstimate{DiskSize: (1 << 30) + 1, InflightBytes: 600}
		_, retry, err = loader.pacer.admit(t.Context(), loader.duf, 1, usage)
		require.ErrorIs(t, err, merr.ErrSegmentRequestResourceFailed)
		require.False(t, retry)
		require.EqualValues(t, 40, loader.pacer.inflight.bytes)
	}
}

func TestTieredDiskCapacityShrinksDuringReservation(t *testing.T) {
	loader := newResourceTestLoader(t, true)
	setInflightRatio(t, "0.1")
	params := paramtable.Get()
	key := params.QueryNodeCfg.DiskCapacityLimit.Key
	require.NoError(t, params.Save(key, "2"))
	defer mockey.Mock(loadresource.TryReserve).To(func(context.Context, LoadResource) (bool, error) {
		return true, params.Save(key, "1")
	}).Build().UnPatch()
	released := 0
	defer mockey.Mock(loadresource.Release).To(func(LoadResource) { released++ }).Build().UnPatch()
	_, retry, err := loader.pacer.admit(t.Context(), loader.duf, 1, &loadEstimate{DiskSize: 2 << 30, InflightBytes: 60})
	require.ErrorIs(t, err, merr.ErrSegmentRequestResourceFailed)
	require.False(t, retry)
	require.Equal(t, 1, released)
	require.Zero(t, loader.pacer.inflight)
	require.Zero(t, loader.pacer.ledger)
}

func TestInflightRefusalUsesUpdatedWindow(t *testing.T) {
	e := inflightLoadError{weight: 60, maxOtherBytes: 40}
	hint := scheduler.InflightHint{CheckBytes: true, UsedBytes: 50}
	require.False(t, e.CanRetryAfter(hint))
	hint.LimitBytes = 110
	require.True(t, e.CanRetryAfter(hint))
	hint.LimitBytes = 59
	require.False(t, e.CanRetryAfter(hint))
	e.waitForGPU = true
	hint.LimitBytes = 110
	require.False(t, e.CanRetryAfter(hint))
	hint.CheckGPU = true
	require.True(t, e.CanRetryAfter(hint))
	hint.LimitBytes = 40
	hint.UsedBytes = 0
	require.True(t, e.CanRetryAfter(hint), "recheck an idle-only load after a shrink")
}

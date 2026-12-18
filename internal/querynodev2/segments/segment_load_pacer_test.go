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

package segments

import (
	"context"
	"sync"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/util/segcore/loadresource"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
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

func profileUsage(private, shared uint64) *ResourceUsage {
	return &ResourceUsage{MemorySize: private, SharedOverhead: LoadResource{MemorySize: shared}}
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
				result, err := loader.pacer.Admit(context.Background(), loader.duf, int64(i+1), usage)
				require.NoError(t, err)
				admissions = append(admissions, result)
				// Admission owns a copy; changing/freeing a plan must not change accounting.
				usage.SharedOverhead.MemorySize = 0
			}
			require.Equal(t, LoadResource{MemorySize: 720, DiskSize: 20}, loader.pacer.ledger.reserved())
			usage := profileUsage(210, 400)
			_, err := loader.pacer.Admit(context.Background(), loader.duf, 3, usage)
			require.ErrorIs(t, err, merr.ErrSegmentRequestResourceFailed)
			require.Equal(t, 2, loader.pacer.ledger.active)
			require.Equal(t, LoadResource{MemorySize: 720, DiskSize: 20}, loader.pacer.ledger.reserved())
			admissions[first].Release(true)
			admissions[first].Release(true)
			require.Equal(t, LoadResource{MemorySize: 510, DiskSize: 10}, loader.pacer.ledger.reserved())
			admissions[1-first].Release(true)
			require.Zero(t, loader.pacer.ledger.reserved())
			require.Empty(t, loader.pacer.ledger.active)
			require.Zero(t, loader.pacer.ledger.limits)
		})
	}
}

func TestSegmentLoadPacerLargestTaskReleaseAndLegacyCosts(t *testing.T) {
	loader := newResourceTestLoader(t, false)
	admit := func(usage *ResourceUsage) *loadAdmission {
		result, err := loader.pacer.Admit(context.Background(), loader.duf, 1, usage)
		require.NoError(t, err)
		return result
	}
	legacy := admit(&ResourceUsage{MemorySize: 30, DiskSize: 5})
	mockSharedLimit(t, 300)
	a := admit(profileUsage(10, 200))
	b := admit(profileUsage(10, 500))
	require.EqualValues(t, 350, loader.pacer.ledger.reserved().MemorySize)
	b.Release(true)
	require.EqualValues(t, 240, loader.pacer.ledger.reserved().MemorySize)
	legacy.Release(true)
	require.Equal(t, LoadResource{MemorySize: 210}, loader.pacer.ledger.reserved())
	var workers sync.WaitGroup
	for i := 0; i < 8; i++ {
		workers.Add(1)
		go func() { defer workers.Done(); a.Release(true) }()
	}
	workers.Wait()
	require.Zero(t, loader.pacer.ledger.reserved())
}

func TestSegmentLoadPacerRetainsLargerLimitsUntilIdle(t *testing.T) {
	loader := newResourceTestLoader(t, false)
	limit := mockSharedLimit(t, 200)
	usage := profileUsage(10, 1000)
	a, err := loader.pacer.Admit(context.Background(), loader.duf, 1, usage)
	require.NoError(t, err)
	limit.MemorySize = 400
	b, err := loader.pacer.Admit(context.Background(), loader.duf, 2, usage)
	require.NoError(t, err)
	require.EqualValues(t, 420, loader.pacer.ledger.reserved().MemorySize)
	b.Release(true)
	require.EqualValues(t, 410, loader.pacer.ledger.reserved().MemorySize)
	a.Release(true)
	require.Zero(t, loader.pacer.ledger.reserved())
	require.Zero(t, loader.pacer.ledger.limits)
}

func TestSegmentLoadPacerCapsMemoryAndDisk(t *testing.T) {
	loader := newResourceTestLoader(t, false)
	limit := mockSharedLimit(t, 500)
	limit.DiskSize = 25
	usage := profileUsage(200, 800)
	usage.DiskSize = 50
	usage.SharedOverhead.DiskSize = 40
	result, err := loader.pacer.Admit(context.Background(), loader.duf, 1, usage)
	require.NoError(t, err)
	require.EqualValues(t, 700, loader.pacer.ledger.reserved().MemorySize)
	require.EqualValues(t, 75, loader.pacer.ledger.reserved().DiskSize)
	require.Equal(t, result.record.resource, loader.pacer.ledger.reserved())
	second, err := loader.pacer.Admit(context.Background(), loader.duf, 2, &ResourceUsage{
		DiskSize: 50, SharedOverhead: LoadResource{DiskSize: 40},
	})
	require.NoError(t, err)
	require.EqualValues(t, 125, loader.pacer.ledger.reserved().DiskSize)
	result.Release(true)
	require.EqualValues(t, 75, loader.pacer.ledger.reserved().DiskSize)
	require.EqualValues(t, 50, loader.pacer.pendingDiskReservationBytes)
	second.Release(true)
	require.Zero(t, loader.pacer.ledger.reserved())
	require.EqualValues(t, 125, loader.pacer.pendingDiskReservationBytes)
	require.Empty(t, loader.pacer.ledger.active)
}

func TestSegmentLoadPacerNativePlanIntegration(t *testing.T) {
	loader := newResourceTestLoader(t, false)
	mockSharedLimit(t, 500)
	plan := &segcore.SegmentLoadPlan{
		SharedOverhead: LoadResource{MemorySize: 400},
		NativeLoading:  loadresource.SegmentResourceUsage{MemoryBytes: 110},
	}
	a, err := loader.admitNativePlan(context.Background(), nil, &querypb.SegmentLoadInfo{SegmentID: 1}, plan, skipPK, 0)
	require.NoError(t, err)
	b, err := loader.admitNativePlan(context.Background(), nil, &querypb.SegmentLoadInfo{SegmentID: 2}, plan, skipPK, 0)
	require.NoError(t, err)
	require.EqualValues(t, 720, loader.pacer.ledger.reserved().MemorySize)
	plan.SharedOverhead = LoadResource{}
	a.Release(true)
	require.EqualValues(t, 510, loader.pacer.ledger.reserved().MemorySize)
	b.Release(true)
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
			result, err := loader.pacer.Admit(context.Background(), loader.duf, 1, usage)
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
		go func(admission *loadAdmission) { defer workers.Done(); admission.Release(true) }(result)
	}
	workers.Wait()
	require.Zero(t, loader.pacer.ledger.reserved())
	require.Empty(t, loader.pacer.ledger.active)
}

func TestSegmentLoadPacerRejectsDemandOverflow(t *testing.T) {
	loader := newResourceTestLoader(t, false)
	mockSharedLimit(t, 100)
	usage := profileUsage(1, ^uint64(0))
	info := &querypb.SegmentLoadInfo{SegmentID: 1}
	a, err := loader.pacer.Admit(context.Background(), loader.duf, info.GetSegmentID(), usage)
	require.NoError(t, err)
	before := loader.pacer.ledger
	_, err = loader.pacer.Admit(context.Background(), loader.duf, info.GetSegmentID(), usage)
	require.ErrorIs(t, err, merr.ErrSegmentRequestResourceFailed)
	require.Equal(t, before, loader.pacer.ledger)
	a.Release(true)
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
			defer mockey.Mock(tryReserveLoadingResource).To(func(LoadResource) bool {
				reserves++
				if stage == "canceled during reserve" {
					cancel()
				}
				return true
			}).Build().UnPatch()
			defer mockey.Mock(releaseLoadingResource).To(func(resource LoadResource) {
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
				a, err := loader.pacer.Admit(ctx, loader.duf, 1, profileUsage(40, 0))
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
	err := checkLoadingResource(t.Context(), mlog.With(), profileUsage(10, 0), 1000, LoadResource{}, reserved, false, LoadResource{MemorySize: 20})
	require.ErrorContains(t, err, "get memory failed")
}

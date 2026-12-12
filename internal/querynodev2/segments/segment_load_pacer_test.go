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

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/util/segcore/loadresource"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func profileUsage(profile loadresource.LoadResourceEstimate, extra uint64) *ResourceUsage {
	peak := loadresource.AggregateLoadResources([]loadresource.LoadResourceEstimate{profile})
	return &ResourceUsage{
		MemorySize: peak.MemoryBytes + extra, DiskSize: peak.DiskBytes,
		NativeProfiles: []loadresource.LoadResourceEstimate{profile},
	}
}

func TestSegmentLoadPacerSharedAdmissionAndRelease(t *testing.T) {
	for _, first := range []int{0, 1} {
		t.Run(string(rune('0'+first)), func(t *testing.T) {
			loader := newResourceTestLoader(t, false, &ResourceUsage{})
			profile := loadresource.LoadResourceEstimate{
				MemoryBase: 100, DiskBase: 10,
				ReadBytes: 400, ReadTaskBytes: 400, Workers: 4, Budget: 500,
			}
			var admissions []*loadAdmission
			for i := 0; i < 2; i++ {
				usage := profileUsage(profile, 10)
				result, err := loader.admitEstimatedLoad(context.Background(), usage, usage.MemorySize, &querypb.SegmentLoadInfo{SegmentID: int64(i + 1)})
				require.NoError(t, err)
				admissions = append(admissions, result.admission)
				// Admission owns a copy; changing/freeing a plan must not change accounting.
				usage.NativeProfiles[0].ReadBytes = 0
			}
			require.Equal(t, LoadResource{MemorySize: 720, DiskSize: 20}, loader.pacer.reserved)
			profile.MemoryBase = 200
			usage := profileUsage(profile, 10)
			_, err := loader.admitEstimatedLoad(context.Background(), usage, usage.MemorySize, &querypb.SegmentLoadInfo{SegmentID: 3})
			require.ErrorIs(t, err, merr.ErrSegmentRequestResourceFailed)
			require.Equal(t, 2, loader.pacer.ledger.active)
			require.Equal(t, LoadResource{MemorySize: 720, DiskSize: 20}, loader.pacer.reserved)
			admissions[first].Release()
			admissions[first].Release()
			require.Equal(t, LoadResource{MemorySize: 510, DiskSize: 10}, loader.pacer.reserved)
			admissions[1-first].Release()
			require.Zero(t, loader.pacer.reserved)
			require.Empty(t, loader.pacer.ledger.active)
			require.False(t, loader.pacer.ledger.hasLimits)
		})
	}
}

func TestSegmentLoadPacerLargestTaskReleaseAndLegacyCosts(t *testing.T) {
	loader := newResourceTestLoader(t, false, &ResourceUsage{})
	admit := func(usage *ResourceUsage) *loadAdmission {
		result, err := loader.admitEstimatedLoad(context.Background(), usage, usage.MemorySize, &querypb.SegmentLoadInfo{SegmentID: 1})
		require.NoError(t, err)
		return result.admission
	}
	legacy := admit(&ResourceUsage{MemorySize: 30, DiskSize: 5})
	small := loadresource.LoadResourceEstimate{MemoryBase: 10, ReadBytes: 200, ReadTaskBytes: 200, Workers: 2, Budget: 300}
	a := admit(profileUsage(small, 0))
	large := small
	large.ReadBytes, large.ReadTaskBytes = 500, 500
	b := admit(profileUsage(large, 0))
	require.EqualValues(t, 350, loader.pacer.reserved.MemorySize)
	b.Release()
	require.EqualValues(t, 240, loader.pacer.reserved.MemorySize)
	legacy.Release()
	require.Equal(t, LoadResource{MemorySize: 210}, loader.pacer.reserved)
	var workers sync.WaitGroup
	for i := 0; i < 8; i++ {
		workers.Add(1)
		go func() { defer workers.Done(); a.Release() }()
	}
	workers.Wait()
	require.Zero(t, loader.pacer.reserved)
}

func TestSegmentLoadPacerRetainsLargerLimitsUntilIdle(t *testing.T) {
	loader := newResourceTestLoader(t, false, &ResourceUsage{})
	profile := loadresource.LoadResourceEstimate{MemoryBase: 10, ReadBytes: 1000, ReadTaskBytes: 100, Workers: 2, Budget: 200}
	usage := profileUsage(profile, 0)
	a, err := loader.admitEstimatedLoad(context.Background(), usage, usage.MemorySize, &querypb.SegmentLoadInfo{SegmentID: 1})
	require.NoError(t, err)
	profile.Workers, profile.Budget = 4, 400
	usage = profileUsage(profile, 0)
	b, err := loader.admitEstimatedLoad(context.Background(), usage, usage.MemorySize, &querypb.SegmentLoadInfo{SegmentID: 2})
	require.NoError(t, err)
	require.EqualValues(t, 420, loader.pacer.reserved.MemorySize)
	b.admission.Release()
	require.EqualValues(t, 410, loader.pacer.reserved.MemorySize)
	a.admission.Release()
	require.Zero(t, loader.pacer.reserved)
	require.False(t, loader.pacer.ledger.hasLimits)
}

func TestSegmentLoadPacerBatchProfilesAndMismatch(t *testing.T) {
	loader := newResourceTestLoader(t, false, &ResourceUsage{})
	profile := loadresource.LoadResourceEstimate{MemoryBase: 100, ReadBytes: 400, ReadTaskBytes: 400, Workers: 4, Budget: 500}
	usage := profileUsage(profile, 0)
	usage.MemorySize *= 2
	usage.NativeProfiles = append(usage.NativeProfiles, profile)
	result, err := loader.admitEstimatedLoad(context.Background(), usage, usage.MemorySize, &querypb.SegmentLoadInfo{SegmentID: 1}, &querypb.SegmentLoadInfo{SegmentID: 2})
	require.NoError(t, err)
	require.EqualValues(t, 700, loader.pacer.reserved.MemorySize)
	result.admission.Release()
	usage.MemorySize = 1
	_, err = loader.admitEstimatedLoad(context.Background(), usage, usage.MemorySize, &querypb.SegmentLoadInfo{SegmentID: 1})
	require.Error(t, err)
	require.Zero(t, loader.pacer.reserved)
	require.Empty(t, loader.pacer.ledger.active)
}

func TestSegmentLoadPacerNativePlanIntegration(t *testing.T) {
	loader := newResourceTestLoader(t, false, &ResourceUsage{})
	profile := loadresource.LoadResourceEstimate{MemoryBase: 100, ReadBytes: 400, ReadTaskBytes: 400, Workers: 4, Budget: 500}
	plan := &segcore.SegmentLoadPlan{
		NativeCostsReserved: true, ResourceEstimate: profile,
		NativeLoading: loadresource.SegmentResourceUsage{MemoryBytes: 510},
	}
	a, err := loader.admitNativePlan(context.Background(), nil, &querypb.SegmentLoadInfo{SegmentID: 1}, plan)
	require.NoError(t, err)
	b, err := loader.admitNativePlan(context.Background(), nil, &querypb.SegmentLoadInfo{SegmentID: 2}, plan)
	require.NoError(t, err)
	require.EqualValues(t, 720, loader.pacer.reserved.MemorySize)
	plan.ResourceEstimate = loadresource.LoadResourceEstimate{}
	a.admission.Release()
	require.EqualValues(t, 510, loader.pacer.reserved.MemorySize)
	b.admission.Release()
	require.Zero(t, loader.pacer.reserved)
}

func TestSegmentLoadPacerConcurrentSharedAdmissions(t *testing.T) {
	loader := newResourceTestLoader(t, false, &ResourceUsage{})
	profile := loadresource.LoadResourceEstimate{MemoryBase: 100, ReadBytes: 400, ReadTaskBytes: 400, Workers: 4, Budget: 500}
	results := make(chan requestResourceResult, 8)
	failures := make(chan error, 8)
	var workers sync.WaitGroup
	for i := 0; i < 8; i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			usage := profileUsage(profile, 0)
			result, err := loader.admitEstimatedLoad(context.Background(), usage, usage.MemorySize, &querypb.SegmentLoadInfo{SegmentID: 1})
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
	require.EqualValues(t, 800, loader.pacer.reserved.MemorySize)
	for result := range results {
		workers.Add(1)
		go func(admission *loadAdmission) { defer workers.Done(); admission.Release() }(result.admission)
	}
	workers.Wait()
	require.Zero(t, loader.pacer.reserved)
	require.Empty(t, loader.pacer.ledger.active)
}

func TestSegmentLoadPacerReadEstimate(t *testing.T) {
	const mib = 1 << 20
	ledger := loadLedger{total: loadDemand{read: 100 * mib}}
	ledger.retainLimits(loadresource.LoadResourceEstimate{Workers: 2, ReadTaskBytes: 100 * mib})
	require.EqualValues(t, 64*mib, ledger.peak().MemorySize)
	ledger.limits.Budget = 48 * mib
	require.EqualValues(t, 48*mib, ledger.peak().MemorySize)
	ledger.total.read = 5 * mib
	require.EqualValues(t, 5*mib, ledger.peak().MemorySize)
}

func TestSegmentLoadPacerOffsetAndWriterRelease(t *testing.T) {
	loader := newResourceTestLoader(t, false, &ResourceUsage{})
	admit := func(profile loadresource.LoadResourceEstimate) *loadAdmission {
		usage := profileUsage(profile, 5)
		result, err := loader.admitEstimatedLoad(context.Background(), usage, usage.MemorySize, &querypb.SegmentLoadInfo{SegmentID: 1})
		require.NoError(t, err)
		return result.admission
	}
	profile := loadresource.LoadResourceEstimate{
		Workers: 3, ChunkWorkers: 2, SyncWorkers: 1, AsyncWriterWorkers: 3, WriterBuffer: 10,
		OffsetBytes: 100, OffsetTaskBytes: 20, SyncWriterTasks: 2,
	}
	a := admit(profile)
	require.EqualValues(t, 5+40+10, loader.pacer.reserved.MemorySize)
	profile.OffsetTaskBytes = 30
	profile.SyncWriterTasks, profile.AsyncWriterTasks = 0, 4
	b := admit(profile)
	require.EqualValues(t, 10+60+30, loader.pacer.reserved.MemorySize)
	b.Release()
	// Retain the largest offset allowance until idle, but remove the async writers.
	require.EqualValues(t, 5+60+10, loader.pacer.reserved.MemorySize)
	a.Release()
	require.Zero(t, loader.pacer.ledger)
}

func TestSegmentLoadPacerRejectsDemandOverflow(t *testing.T) {
	loader := newResourceTestLoader(t, false, &ResourceUsage{})
	profile := loadresource.LoadResourceEstimate{
		MemoryBase: 1, ReadBytes: ^uint64(0), ReadTaskBytes: 100, Workers: 1, Budget: 100,
	}
	usage := profileUsage(profile, 0)
	info := &querypb.SegmentLoadInfo{SegmentID: 1}
	a, err := loader.admitEstimatedLoad(context.Background(), usage, usage.MemorySize, info)
	require.NoError(t, err)
	before := loader.pacer.ledger
	_, err = loader.admitEstimatedLoad(context.Background(), usage, usage.MemorySize, info)
	require.ErrorIs(t, err, merr.ErrSegmentRequestResourceFailed)
	require.Equal(t, before, loader.pacer.ledger)
	a.admission.Release()
	usage.NativeProfiles = append(usage.NativeProfiles, profile)
	usage.MemorySize *= 2
	_, err = loader.admitEstimatedLoad(context.Background(), usage, usage.MemorySize, info, info)
	require.ErrorIs(t, err, merr.ErrSegmentRequestResourceFailed)
	require.Zero(t, loader.pacer.ledger)
}

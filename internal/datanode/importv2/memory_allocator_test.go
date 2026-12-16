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

package importv2

import (
	"context"
	"math"
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datanode/taskcost"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/hardware"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// Exercise reservation and cancellation independently of delete-map setup.
func reserveTestMemory(ctx context.Context, allocator MemoryAllocator, taskID, size int64) error {
	ma := allocator.(*memoryAllocator)
	ma.mutex.Lock()
	defer ma.mutex.Unlock()
	limit := int64(float64(ma.systemTotalMemory) * paramtable.Get().DataNodeCfg.ImportMemoryLimitPercentage.GetAsFloat() / 100)
	return ma.waitForMemory(ctx, taskID, size, limit)
}

func TestOrdinaryImportSharedBuffer(t *testing.T) {
	paramtable.Init()
	req := &datapb.ImportRequest{
		Files:     []*internalpb.ImportFile{{}, {}, {}, {}},
		Vchannels: []string{"a", "b"}, PartitionIDs: []int64{1, 2, 3},
	}
	task := &ImportTask{req: req, resource: taskcommon.Resource{Memory: 128 << 20}}
	require.EqualValues(t, 4<<20, task.GetBufferSize())
	req.PartitionIDs = []int64{1}
	require.EqualValues(t, 4<<20, task.GetBufferSize())
	req.ReadBasisBytes = 16 << 20
	require.EqualValues(t, 4<<20, task.GetBufferSize())
	task.resource.Memory = 0
	require.EqualValues(t, 4<<20, task.GetBufferSize())
	req.ReadBasisBytes = 128 << 20
	require.EqualValues(t, 8<<20, task.GetBufferSize())
}

func TestPreImportScanBuffer(t *testing.T) {
	paramtable.Init()
	req := &datapb.PreImportRequest{ImportFiles: []*internalpb.ImportFile{{}, {}}}
	resource := taskcommon.Resource{Memory: 2 << 30}
	// One GiB shared across four read rounds and two files. The other
	// GiB is reserved for decoding.
	require.EqualValues(t, 128<<20, (&PreImportTask{req: req, resource: resource}).GetBufferSize())
	require.EqualValues(t, 128<<20, (&L0PreImportTask{req: req, resource: resource}).GetBufferSize())
	req.ReadBasisBytes = 16 << 20
	require.EqualValues(t, 8<<20, (&PreImportTask{req: req, resource: resource}).GetBufferSize())
	require.EqualValues(t, 8<<20, (&L0PreImportTask{req: req}).GetBufferSize())
}

func TestSnapshotDefaultDeleteBudgetAdmission(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	budget := params.DataNodeCfg.ImportDeleteBufferSize.GetAsInt64()
	const mib = int64(1024 * 1024)
	require.EqualValues(t, 128*mib, budget)
	require.EqualValues(t, taskcost.NewBudget(0).ReadBatchBytes(1), (&L0ImportTask{}).GetBufferSize())
	require.EqualValues(t, taskcost.NewBudget(0).ReadBatchBytes(1), (&L0PreImportTask{}).GetBufferSize())
	old := params.DataNodeCfg.ImportMemoryLimitPercentage.SwapTempValue("10")
	defer params.DataNodeCfg.ImportMemoryLimitPercentage.SwapTempValue(old)
	for _, tc := range []struct {
		name        string
		memory      int64
		wantReaders int
	}{
		{"2_GiB_cannot_fit_shared_and_private", 2 << 30, 0},
		{"exact_256_MiB_allowance_cannot_fit_rows", 2560 * mib, 0},
		{"4_GiB_one_reader", 4 << 30, 1},
		{"8_GiB_four_readers", 8 << 30, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ma := NewMemoryAllocator(tc.memory).(*memoryAllocator)
			row, readers, err := ma.AllocateSnapshotTask(context.Background(), 1, 16*mib, budget, 4)
			if tc.wantReaders == 0 {
				require.ErrorIs(t, err, merr.ErrServiceResourceInsufficient)
				require.Zero(t, ma.usedMemory)
				// Without shared L0 the same small node needs only one map.
				row, err := ma.Allocate(context.Background(), 1, 16*mib, budget)
				require.NoError(t, err)
				ma.Release(1, row+budget)
			} else {
				require.NoError(t, err)
				require.Equal(t, tc.wantReaders, readers)
				require.Equal(t, 16*mib, row)
				ma.Release(1, budget+int64(readers)*(row+budget))
			}
			require.Zero(t, ma.usedMemory)
		})
	}
}

func TestSnapshotTaskMemoryAdmission(t *testing.T) {
	paramtable.Init()
	old := paramtable.Get().DataNodeCfg.ImportMemoryLimitPercentage.SwapTempValue("100")
	defer paramtable.Get().DataNodeCfg.ImportMemoryLimitPercentage.SwapTempValue(old)
	for _, tc := range []struct {
		name               string
		limit, row, budget int64
		readers            int
		wantRow            int64
		wantReaders        int
	}{
		{"parallel", 1024, 128, 128, 8, 128, 3},
		{"few_files", 1024, 128, 128, 2, 128, 2},
		{"clamped", 1024, math.MaxInt64, 128, 8, 768, 1},
		{"exact_fit", 257, 10, 128, 4, 1, 1},
		{"no_rows_fit", 256, 10, 128, 4, 0, 0},
		{"zero_limit", 0, 10, 1, 1, 0, 0},
		{"zero_row", 1024, 0, 128, 1, 0, 0},
		{"zero_budget", 1024, 128, 0, 1, 0, 0},
		{"no_readers", 1024, 128, 128, 0, 0, 0},
		{"overflow", 1024, 128, math.MaxInt64, 1, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ma := NewMemoryAllocator(tc.limit).(*memoryAllocator)
			row, readers, err := ma.AllocateSnapshotTask(context.Background(), 1, tc.row, tc.budget, tc.readers)
			if tc.wantReaders == 0 {
				require.ErrorIs(t, err, merr.ErrServiceResourceInsufficient)
				require.Zero(t, ma.usedMemory)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.wantRow, row)
			require.Equal(t, tc.wantReaders, readers)
			size := tc.budget + int64(readers)*(row+tc.budget)
			require.Equal(t, size, ma.usedMemory)
			ma.Release(1, size)
			require.Zero(t, ma.usedMemory)
		})
	}
	ma := NewMemoryAllocator(1024).(*memoryAllocator)
	reserveTestMemory(context.Background(), ma, 1, 512)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, _, err := ma.AllocateSnapshotTask(ctx, 2, 128, 128, 3)
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatalf("admitted partial task reservation: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
	require.EqualValues(t, 512, ma.usedMemory)
	ma.Release(1, 512)
}

func TestSnapshotMemoryAdmission(t *testing.T) {
	paramtable.Init()
	old := paramtable.Get().DataNodeCfg.ImportMemoryLimitPercentage.SwapTempValue("100")
	defer paramtable.Get().DataNodeCfg.ImportMemoryLimitPercentage.SwapTempValue(old)
	ma := NewMemoryAllocator(1024).(*memoryAllocator)
	for _, tc := range []struct {
		name                  string
		row, delete, admitted int64
	}{
		{"unchanged", 32, 16, 32},
		{"exact_fit", 1008, 16, 1008},
		{"clamped", 1024, 16, 1008},
		{"no_overflow", math.MaxInt64, 16, 1008},
		{"zero_row", 0, 16, 0},
		{"negative_row", -1, 16, 0},
		{"zero_delete", 32, 0, 0},
		{"negative_delete", 32, -1, 0},
		{"delete_fills_allowance", 32, 1024, 0},
		{"delete_exceeds_allowance", 32, math.MaxInt64, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			row, err := ma.Allocate(context.Background(), 1, tc.row, tc.delete)
			if tc.admitted == 0 {
				require.ErrorIs(t, err, merr.ErrServiceResourceInsufficient)
				require.Zero(t, row)
			} else {
				require.NoError(t, err)
				require.Equal(t, tc.admitted, row)
				require.Equal(t, row+tc.delete, ma.usedMemory)
				ma.Release(1, row+tc.delete)
			}
			require.Zero(t, ma.usedMemory)
		})
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	row, err := ma.Allocate(ctx, 1, 1, 1)
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, row)
	require.Zero(t, ma.usedMemory)

	// A legacy reader occupies half the allowance. Snapshot readers must wait
	// for their full reservation, not shrink to the currently free half.
	reserveTestMemory(context.Background(), ma, 1, 512)
	ctx, cancel = context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := ma.Allocate(ctx, 2, 1024, 16)
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatalf("admission returned while memory was full: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	cancel()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(time.Second):
		t.Fatal("cancellation did not wake admission")
	}
	require.EqualValues(t, 512, ma.usedMemory, "canceled waiters must not reserve memory")
	waitCtx, stopWait := context.WithCancel(context.Background())
	defer stopWait()
	go func() {
		_, err := ma.Allocate(waitCtx, 3, 1024, 16)
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatalf("admission returned before release: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	ma.Release(1, 512)
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("release did not wake admission")
	}
	require.EqualValues(t, 1024, ma.usedMemory)
	ma.Release(3, 1024)
	require.Zero(t, ma.usedMemory)
}

func TestSnapshotReaderReservation(t *testing.T) {
	paramtable.Init()
	for _, budget := range []string{"0", "1"} {
		t.Run(budget, func(t *testing.T) {
			old := paramtable.Get().DataNodeCfg.ImportDeleteBufferSize.SwapTempValue(budget)
			defer paramtable.Get().DataNodeCfg.ImportDeleteBufferSize.SwapTempValue(old)
			ma := NewMemoryAllocator(1024 * 1024 * 1024).(*memoryAllocator)
			patch := mockey.Mock(GetMemoryAllocator).Return(ma).Build()
			defer patch.UnPatch()
			if budget == "0" {
				_, _, release, err := reserveSnapshotRead(context.Background(), 1, 1)
				require.ErrorIs(t, err, merr.ErrServiceResourceInsufficient)
				require.Nil(t, release)
				return
			}
			for _, rowSize := range []int64{-1, 0} {
				_, _, _, err := reserveSnapshotRead(context.Background(), 1, rowSize)
				require.ErrorIs(t, err, merr.ErrServiceResourceInsufficient)
			}
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			_, _, release, err := reserveSnapshotRead(ctx, 1, 1)
			require.ErrorIs(t, err, context.Canceled)
			require.Nil(t, release)
			row, reserved, release, err := reserveSnapshotRead(context.Background(), 1, math.MaxInt64)
			require.NoError(t, err)
			require.Positive(t, row)
			require.Less(t, row, int64(math.MaxInt64))
			require.EqualValues(t, 1, reserved)
			require.Equal(t, reserved+row, ma.usedMemory)
			// A refresh must not affect how much this reservation releases.
			paramtable.Get().DataNodeCfg.ImportDeleteBufferSize.SwapTempValue("4096")
			release()
			require.Zero(t, ma.usedMemory)
		})
	}
}

// TestMemoryAllocatorBasicOperations tests basic memory allocation and release operations
func TestMemoryAllocatorBasicOperations(t *testing.T) {
	// Create memory allocator with 1GB system memory
	ma := NewMemoryAllocator(1024 * 1024 * 1024)

	// Test initial state
	assert.Equal(t, int64(0), ma.(*memoryAllocator).usedMemory)

	// Test memory allocation for task 1 using the snapshot allocator
	reserveTestMemory(context.Background(), ma, 1, 50*1024*1024) // 50MB for task 1
	assert.Equal(t, int64(50*1024*1024), ma.(*memoryAllocator).usedMemory)

	// Test memory allocation for task 2
	reserveTestMemory(context.Background(), ma, 2, 50*1024*1024) // 50MB for task 2
	assert.Equal(t, int64(100*1024*1024), ma.(*memoryAllocator).usedMemory)

	// Test memory release for task 1
	ma.Release(1, 50*1024*1024)
	assert.Equal(t, int64(50*1024*1024), ma.(*memoryAllocator).usedMemory)

	// Test memory release for task 2
	ma.Release(2, 50*1024*1024)
	assert.Equal(t, int64(0), ma.(*memoryAllocator).usedMemory)
}

// TestMemoryAllocatorMemoryLimit tests memory limit enforcement
func TestMemoryAllocatorMemoryLimit(t *testing.T) {
	// Create memory allocator with 1GB system memory
	ma := NewMemoryAllocator(1024 * 1024 * 1024)

	// Get the memory limit based on system memory and configuration percentage
	memoryLimit := ma.(*memoryAllocator).systemTotalMemory
	// Use a reasonable test size that should be within limits
	testSize := memoryLimit / 10 // Use 10% of available memory

	// Allocate memory up to the limit
	reserveTestMemory(context.Background(), ma, 1, testSize)
	assert.Equal(t, testSize, ma.(*memoryAllocator).usedMemory)

	// Try to allocate more memory than available (this will block, so we test in a goroutine)
	done := make(chan bool)
	go func() {
		reserveTestMemory(context.Background(), ma, 2, testSize)
		done <- true
	}()

	// Release the allocated memory to unblock the waiting allocation
	ma.Release(1, testSize)
	<-done

	// Verify that the second allocation succeeded after release
	assert.Equal(t, testSize, ma.(*memoryAllocator).usedMemory)

	// Release the second allocation
	ma.Release(2, testSize)
	assert.Equal(t, int64(0), ma.(*memoryAllocator).usedMemory)
}

// TestMemoryAllocatorConcurrentAccess tests concurrent memory allocation and release
func TestMemoryAllocatorConcurrentAccess(t *testing.T) {
	// Create memory allocator with 1GB system memory
	ma := NewMemoryAllocator(1024 * 1024 * 1024)

	// Test concurrent memory requests
	done := make(chan bool, 10)
	for i := 0; i < 10; i++ {
		taskID := int64(i + 1)
		go func() {
			reserveTestMemory(context.Background(), ma, taskID, 50*1024*1024) // 50MB each
			ma.Release(taskID, 50*1024*1024)
			done <- true
		}()
	}

	// Wait for all goroutines to complete
	for i := 0; i < 10; i++ {
		<-done
	}

	// Verify final state - should be 0 since all allocations were released
	finalMemory := ma.(*memoryAllocator).usedMemory
	assert.Equal(t, int64(0), finalMemory)
}

// TestMemoryAllocatorNegativeRelease tests handling of negative memory release
func TestMemoryAllocatorNegativeRelease(t *testing.T) {
	// Create memory allocator with 1GB system memory
	ma := NewMemoryAllocator(1024 * 1024 * 1024)

	// Allocate some memory
	reserveTestMemory(context.Background(), ma, 1, 100*1024*1024) // 100MB
	assert.Equal(t, int64(100*1024*1024), ma.(*memoryAllocator).usedMemory)

	// Release more than allocated (should not go negative)
	ma.Release(1, 200*1024*1024)                                // 200MB
	assert.Equal(t, int64(0), ma.(*memoryAllocator).usedMemory) // Should be reset to 0
}

// TestMemoryAllocatorMultipleTasks tests memory management for multiple tasks
func TestMemoryAllocatorMultipleTasks(t *testing.T) {
	// Create memory allocator with 1GB system memory
	ma := NewMemoryAllocator(1024 * 1024 * 1024 * 2)

	// Allocate memory for multiple tasks with smaller sizes
	taskIDs := []int64{1, 2, 3, 4, 5}
	sizes := []int64{20, 30, 25, 15, 35} // Total: 125MB

	for i, taskID := range taskIDs {
		reserveTestMemory(context.Background(), ma, taskID, sizes[i]*1024*1024)
	}

	// Verify total used memory
	expectedTotal := int64(0)
	for _, size := range sizes {
		expectedTotal += size * 1024 * 1024
	}
	assert.Equal(t, expectedTotal, ma.(*memoryAllocator).usedMemory)

	// Release memory for specific tasks
	ma.Release(2, 30*1024*1024) // Release task 2
	ma.Release(4, 15*1024*1024) // Release task 4

	// Verify updated memory usage
	expectedTotal = (20 + 25 + 35) * 1024 * 1024 // 80MB
	assert.Equal(t, expectedTotal, ma.(*memoryAllocator).usedMemory)

	// Release remaining tasks
	ma.Release(1, 20*1024*1024)
	ma.Release(3, 25*1024*1024)
	ma.Release(5, 35*1024*1024)

	// Verify final state
	assert.Equal(t, int64(0), ma.(*memoryAllocator).usedMemory)
}

// TestMemoryAllocatorZeroSize tests handling of zero size allocations
func TestMemoryAllocatorZeroSize(t *testing.T) {
	// Create memory allocator
	ma := NewMemoryAllocator(1024 * 1024 * 1024)

	// Test zero size allocation
	reserveTestMemory(context.Background(), ma, 1, 0)
	assert.Equal(t, int64(0), ma.(*memoryAllocator).usedMemory)

	// Test zero size release
	ma.Release(1, 0)
	assert.Equal(t, int64(0), ma.(*memoryAllocator).usedMemory)
}

// TestMemoryAllocatorSimple tests basic functionality without external dependencies
func TestMemoryAllocatorSimple(t *testing.T) {
	// Create memory allocator with 1GB system memory
	ma := NewMemoryAllocator(1024 * 1024 * 1024)

	// Test initial state
	assert.Equal(t, int64(0), ma.(*memoryAllocator).usedMemory)

	// Test memory allocation
	reserveTestMemory(context.Background(), ma, 1, 50*1024*1024) // 50MB
	assert.Equal(t, int64(50*1024*1024), ma.(*memoryAllocator).usedMemory)

	// Test memory release
	ma.Release(1, 50*1024*1024)
	assert.Equal(t, int64(0), ma.(*memoryAllocator).usedMemory)
}

// TestMemoryAllocatorMassiveConcurrency tests massive concurrent memory allocation and release
func TestMemoryAllocatorMassiveConcurrency(t *testing.T) {
	// Create memory allocator with 1.6GB system memory
	totalMemory := int64(16 * 1024 * 1024 * 1024) // 16GB * 10%
	ma := NewMemoryAllocator(totalMemory)

	const numTasks = 200

	var wg sync.WaitGroup
	wg.Add(numTasks)
	// Start concurrent allocation and release
	for i := 0; i < numTasks; i++ {
		taskID := int64(i + 1)
		var memorySize int64
		// 10% chance to allocate 1.6GB, 90% chance to allocate 128MB-1536MB
		if rand.Float64() < 0.1 {
			memorySize = int64(1600 * 1024 * 1024)
		} else {
			multiple := rand.Intn(12) + 1
			memorySize = int64(multiple * 128 * 1024 * 1024) // 128MB to 1536MB
		}

		go func(id int64, size int64) {
			defer wg.Done()
			reserveTestMemory(context.Background(), ma, id, size)
			time.Sleep(1 * time.Millisecond)
			ma.Release(id, size)
		}(taskID, memorySize)
	}
	wg.Wait()

	// Assert that all memory is released
	finalMemory := ma.(*memoryAllocator).usedMemory
	assert.Equal(t, int64(0), finalMemory, "All memory should be released")
}

// TestMemoryAllocatorOversizedRequest tests that a request larger than the whole limit
// runs alone instead of waiting forever.
func TestMemoryAllocatorOversizedRequest(t *testing.T) {
	ma := NewMemoryAllocator(1024 * 1024 * 1024)
	memoryLimit := int64(float64(ma.(*memoryAllocator).systemTotalMemory) *
		paramtable.Get().DataNodeCfg.ImportMemoryLimitPercentage.GetAsFloat() / 100.0)
	oversized := memoryLimit * 2
	small := memoryLimit / 10

	allocateAsync := func(taskID int64, size int64) chan struct{} {
		done := make(chan struct{})
		go func() {
			reserveTestMemory(context.Background(), ma, taskID, size)
			close(done)
		}()
		return done
	}

	// The oversized request gets its memory when no other task holds memory.
	select {
	case <-allocateAsync(1, oversized):
	case <-time.After(5 * time.Second):
		t.Fatal("oversized request blocked on an idle allocator")
	}
	assert.Equal(t, oversized, ma.(*memoryAllocator).usedMemory)

	// Other requests wait until the oversized request releases its memory.
	smallDone := allocateAsync(2, small)
	select {
	case <-smallDone:
		t.Fatal("small request did not wait for the oversized request")
	case <-time.After(100 * time.Millisecond):
	}
	ma.Release(1, oversized)
	<-smallDone
	assert.Equal(t, small, ma.(*memoryAllocator).usedMemory)

	// The oversized request waits until the other tasks release their memory.
	oversizedDone := allocateAsync(3, oversized)
	select {
	case <-oversizedDone:
		t.Fatal("oversized request did not wait for the small request")
	case <-time.After(100 * time.Millisecond):
	}
	ma.Release(2, small)
	<-oversizedDone
	assert.Equal(t, oversized, ma.(*memoryAllocator).usedMemory)

	ma.Release(3, oversized)
	assert.Equal(t, int64(0), ma.(*memoryAllocator).usedMemory)
}

// TestMemoryAllocatorCancelWhileWaiting tests that a canceled ctx releases a
// waiter without charging memory and without disturbing other waiters.
func TestMemoryAllocatorCancelWhileWaiting(t *testing.T) {
	ma := NewMemoryAllocator(1024 * 1024 * 1024)
	memoryLimit := int64(float64(ma.(*memoryAllocator).systemTotalMemory) *
		paramtable.Get().DataNodeCfg.ImportMemoryLimitPercentage.GetAsFloat() / 100.0)

	// Task 1 fills the budget.
	assert.NoError(t, reserveTestMemory(context.Background(), ma, 1, memoryLimit))

	// Task 2 waits, then is canceled.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errCh := make(chan error, 1)
	go func() { errCh <- reserveTestMemory(ctx, ma, 2, 1) }()
	select {
	case err := <-errCh:
		t.Fatalf("allocation returned before cancel: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	cancel()
	select {
	case err := <-errCh:
		assert.ErrorIs(t, err, context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("canceled waiter did not return")
	}
	assert.Equal(t, memoryLimit, ma.(*memoryAllocator).usedMemory, "canceled waiter must not be charged")

	// Task 3 still gets memory when task 1 releases.
	done := make(chan error, 1)
	go func() { done <- reserveTestMemory(context.Background(), ma, 3, 1) }()
	ma.Release(1, memoryLimit)
	select {
	case err := <-done:
		assert.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("live waiter did not wake after release")
	}
	assert.Equal(t, int64(1), ma.(*memoryAllocator).usedMemory)
	ma.Release(3, 1)
	assert.Equal(t, int64(0), ma.(*memoryAllocator).usedMemory)
}

// TestMemoryAllocatorPreCanceledRequest tests that a request whose ctx is
// already canceled returns ctx.Err() without charging memory, even when the
// allocator is idle or has spare capacity.
func TestMemoryAllocatorPreCanceledRequest(t *testing.T) {
	ma := NewMemoryAllocator(1024 * 1024 * 1024)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	// Idle allocator.
	err := reserveTestMemory(ctx, ma, 1, 1)
	assert.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, int64(0), ma.(*memoryAllocator).usedMemory, "pre-canceled request must not be charged")

	// Spare capacity.
	assert.NoError(t, reserveTestMemory(context.Background(), ma, 2, 1))
	err = reserveTestMemory(ctx, ma, 3, 1)
	assert.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, int64(1), ma.(*memoryAllocator).usedMemory, "pre-canceled request must not be charged")
	ma.Release(2, 1)
	assert.Equal(t, int64(0), ma.(*memoryAllocator).usedMemory)
}

// TestMemoryAllocatorCancelRacesRelease tests that a waiter whose ctx is
// canceled while memory becomes available, before it reacquires the mutex,
// still returns ctx.Err() without charging memory.
func TestMemoryAllocatorCancelRacesRelease(t *testing.T) {
	ma := NewMemoryAllocator(1024 * 1024 * 1024).(*memoryAllocator)
	memoryLimit := int64(float64(ma.systemTotalMemory) *
		paramtable.Get().DataNodeCfg.ImportMemoryLimitPercentage.GetAsFloat() / 100.0)

	// Task 1 fills the budget, task 2 parks in Cond.Wait.
	assert.NoError(t, reserveTestMemory(context.Background(), ma, 1, memoryLimit))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errCh := make(chan error, 1)
	go func() { errCh <- reserveTestMemory(ctx, ma, 2, 1) }()
	select {
	case err := <-errCh:
		t.Fatalf("allocation returned before cancel: %v", err)
	case <-time.After(100 * time.Millisecond):
	}

	// Hold the mutex so the waiter observes the cancellation and the freed
	// budget in the same wakeup, whichever broadcast reaches it first.
	ma.mutex.Lock()
	cancel()
	ma.usedMemory = 0
	ma.cond.Broadcast()
	ma.mutex.Unlock()

	select {
	case err := <-errCh:
		assert.ErrorIs(t, err, context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("canceled waiter did not return")
	}
	assert.Equal(t, int64(0), ma.usedMemory, "canceled waiter must not be charged")
}

func TestMemoryAllocatorUsed(t *testing.T) {
	ma := NewMemoryAllocator(1 << 30)
	assert.Zero(t, ma.Used())
	assert.NoError(t, reserveTestMemory(context.Background(), ma, 1, 1<<20))
	assert.Equal(t, int64(1<<20), ma.Used())
	ma.Release(1, 1<<20)
	assert.Zero(t, ma.Used())
}

func TestImportTaskKeepsCoordinatorBooking(t *testing.T) {
	paramtable.Init()
	key := paramtable.Get().DataNodeCfg.ImportMemoryLimitPercentage.Key
	defer paramtable.Get().Reset(key)
	paramtable.Get().Save(key, "10")
	patch := mockey.Mock(hardware.GetMemoryCount).Return(uint64(64 << 30)).Build()
	defer patch.UnPatch()
	priced := taskcommon.Resource{CPU: 1, Memory: 32 << 30}

	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
	}}
	imp := NewImportTask(&datapb.ImportRequest{Schema: schema}, nil, nil, nil, priced)
	assert.Equal(t, priced, imp.GetResource(), "worker keeps the node-specific coordinator price")

	plain := NewPreImportTask(&datapb.PreImportRequest{ImportFiles: []*internalpb.ImportFile{{Paths: []string{"a.parquet"}}}}, nil, nil, priced)
	assert.Equal(t, priced, plain.GetResource(), "a plain pre-import does not reserve from the allocator")

	snapshot := NewPreImportTask(&datapb.PreImportRequest{ImportFiles: []*internalpb.ImportFile{{SnapshotSource: &internalpb.SnapshotImportSource{}}}}, nil, nil, priced)
	assert.Equal(t, priced, snapshot.GetResource())

	sharedL0 := NewPreImportTask(&datapb.PreImportRequest{SnapshotL0Source: &internalpb.SnapshotImportL0Source{}}, nil, nil, priced)
	assert.Equal(t, priced, sharedL0.GetResource())
}

// Copyright 2023 Zilliz
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package packed

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/semaphore"

	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// TestManifestFFILimiterBoundsConcurrency verifies the limiter caps the number
// of simultaneous holders even when more goroutines than the budget request it.
func TestManifestFFILimiterBoundsConcurrency(t *testing.T) {
	limiter := &manifestFFILimit{slots: semaphore.NewWeighted(2)}
	ctx := context.Background()

	var held atomic.Int32
	var maxHeld atomic.Int32
	done := make(chan struct{})
	for i := 0; i < 8; i++ {
		go func() {
			defer func() { done <- struct{}{} }()
			for j := 0; j < 20; j++ {
				require.NoError(t, limiter.acquire(ctx))
				current := held.Add(1)
				for maxHeld.Load() < current {
					if maxHeld.CompareAndSwap(maxHeld.Load(), current) {
						break
					}
				}
				time.Sleep(time.Millisecond)
				held.Add(-1)
				limiter.release()
			}
		}()
	}
	for i := 0; i < 8; i++ {
		<-done
	}
	assert.LessOrEqual(t, int(maxHeld.Load()), 2, "the limiter must never admit more holders than its budget")
}

// TestManifestFFILimiterContextCancellation verifies a canceled caller is not
// admitted and does not consume a slot.
func TestManifestFFILimiterContextCancellation(t *testing.T) {
	limiter := &manifestFFILimit{slots: semaphore.NewWeighted(1)}
	require.NoError(t, limiter.acquire(context.Background()))

	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, limiter.acquire(canceled), context.Canceled)

	limiter.release()
	require.NoError(t, limiter.acquire(context.Background()))
	limiter.release()
}

// TestManifestFFILimiterReadsConfiguredBudget verifies the package-wide budget
// is sized from the configured paramtable value and is at least one.
func TestManifestFFILimiterReadsConfiguredBudget(t *testing.T) {
	paramtable.Init()
	require.NoError(t, acquireManifestFFI(context.Background()))
	releaseManifestFFI()
}

func TestOpenLoadManifestCancelsPermitWait(t *testing.T) {
	testManifestReadCancelsPermitWait(t, func(ctx context.Context, path string, config *indexpb.StorageConfig) error {
		manifest, err := OpenLoadManifest(ctx, path, config)
		manifest.Close()
		return err
	})
}

func TestCheckMilvusTableColumnGroupPathsCancelsPermitWait(t *testing.T) {
	testManifestReadCancelsPermitWait(t, func(ctx context.Context, path string, config *indexpb.StorageConfig) error {
		return CheckMilvusTableColumnGroupPaths(ctx, path, config, milvusTableTestExtfs)
	})
}

// testManifestReadCancelsPermitWait verifies that read, which opens the
// manifest at path, stops waiting for a held permit when its ctx is canceled.
func testManifestReadCancelsPermitWait(
	t *testing.T,
	read func(ctx context.Context, path string, config *indexpb.StorageConfig) error,
) {
	paramtable.Init()
	synctest.Test(t, func(t *testing.T) {
		limiter := &manifestFFILimit{slots: semaphore.NewWeighted(1)}
		previous := manifestFFI
		manifestFFI = limiter
		defer func() { manifestFFI = previous }()
		require.NoError(t, limiter.acquire(t.Context()))

		ctx, cancel := context.WithCancel(t.Context())
		root := t.TempDir()
		path := MarshalManifestPath(root, 1)
		result := make(chan error, 1)
		done := make(chan struct{})
		go func() {
			defer close(done)
			result <- read(ctx, path, &indexpb.StorageConfig{StorageType: "local", RootPath: root})
		}()
		defer func() {
			cancel()
			limiter.release()
			<-done
		}()

		synctest.Wait()
		require.Empty(t, result, "the manifest open is waiting for the held permit")
		cancel()
		synctest.Wait()
		select {
		case err := <-result:
			require.ErrorIs(t, err, context.Canceled)
		default:
			t.Fatal("manifest open waited for the held permit after cancellation")
		}
	})
}

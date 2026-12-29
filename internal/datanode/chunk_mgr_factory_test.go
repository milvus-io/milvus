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

package datanode

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v2/objectstorage"
	"github.com/milvus-io/milvus/pkg/v2/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v2/util/paramtable"
)

func testBaseStorageConfig() *indexpb.StorageConfig {
	return &indexpb.StorageConfig{
		StorageType:       "remote",
		RootPath:          "files",
		Address:           "s3.example.com:443",
		AccessKeyID:       "AKIA_SECRET_KEY_ID_12345",
		SecretAccessKey:   "SUPER_SECRET_ACCESS_KEY_98765",
		UseSSL:            true,
		SslCACert:         "/etc/ssl/certs/custom-ca.pem",
		BucketName:        "milvus-bucket",
		UseIAM:            false,
		CloudProvider:     "aws",
		IAMEndpoint:       "https://sts.example.com",
		UseVirtualHost:    true,
		RequestTimeoutMs:  30000,
		Region:            "us-west-2",
		GcpCredentialJSON: `{"type":"service_account","project_id":"demo-proj","private_key":"SECRET_PEM"}`,
		SslTlsMinVersion:  "1.2",
	}
}

func newStubChunkManager(root string) storage.ChunkManager {
	return storage.NewLocalChunkManager(objectstorage.RootPath(root))
}

func TestChunkMgrFactoryCacheHit(t *testing.T) {
	var calls atomic.Int32
	factory := newChunkMgrFactory(16, func(_ context.Context, cfg *indexpb.StorageConfig) (storage.ChunkManager, error) {
		n := calls.Add(1)
		return newStubChunkManager(fmt.Sprintf("%s-%d", cfg.GetRootPath(), n)), nil
	})

	cfg1 := testBaseStorageConfig()
	cfg2 := proto.Clone(cfg1).(*indexpb.StorageConfig)

	cm1, err := factory.NewChunkManager(context.Background(), cfg1)
	require.NoError(t, err)
	cm2, err := factory.NewChunkManager(context.Background(), cfg2)
	require.NoError(t, err)

	require.Same(t, cm1, cm2)
	require.Equal(t, int32(1), calls.Load())

	// Nil config should not panic and should behave consistently with zero values.
	cmNil1, err := factory.NewChunkManager(context.Background(), nil)
	require.NoError(t, err)
	cmNil2, err := factory.NewChunkManager(context.Background(), &indexpb.StorageConfig{})
	require.NoError(t, err)
	require.Same(t, cmNil1, cmNil2)
	require.Equal(t, int32(2), calls.Load())
}

func TestChunkMgrFactoryCacheKeyAllFieldsDistinct(t *testing.T) {
	base := testBaseStorageConfig()
	baseKey := cacheKey(base)

	// Key must be a 64-character hex SHA-256 digest and never leak raw secrets.
	require.Len(t, baseKey, 64)
	require.NotContains(t, baseKey, base.GetAccessKeyID())
	require.NotContains(t, baseKey, base.GetSecretAccessKey())
	require.NotContains(t, baseKey, base.GetGcpCredentialJSON())
	require.NotContains(t, baseKey, "SECRET")

	mutations := []struct {
		name   string
		mutate func(c *indexpb.StorageConfig)
	}{
		{"StorageType", func(c *indexpb.StorageConfig) { c.StorageType = "local" }},
		{"RootPath", func(c *indexpb.StorageConfig) { c.RootPath = "files-v2" }},
		{"Address", func(c *indexpb.StorageConfig) { c.Address = "s3.other.com:443" }},
		{"AccessKeyID", func(c *indexpb.StorageConfig) { c.AccessKeyID = "AKIA_ROTATED_KEY_ID" }},
		{"SecretAccessKey", func(c *indexpb.StorageConfig) { c.SecretAccessKey = "ROTATED_SECRET_KEY" }},
		{"UseSSL", func(c *indexpb.StorageConfig) { c.UseSSL = !c.UseSSL }},
		{"SslCACert", func(c *indexpb.StorageConfig) { c.SslCACert = "/etc/ssl/certs/other-ca.pem" }},
		{"BucketName", func(c *indexpb.StorageConfig) { c.BucketName = "milvus-bucket-2" }},
		{"UseIAM", func(c *indexpb.StorageConfig) { c.UseIAM = !c.UseIAM }},
		{"CloudProvider", func(c *indexpb.StorageConfig) { c.CloudProvider = "gcp" }},
		{"IAMEndpoint", func(c *indexpb.StorageConfig) { c.IAMEndpoint = "https://sts.other.com" }},
		{"UseVirtualHost", func(c *indexpb.StorageConfig) { c.UseVirtualHost = !c.UseVirtualHost }},
		{"RequestTimeoutMs", func(c *indexpb.StorageConfig) { c.RequestTimeoutMs = 60000 }},
		{"Region", func(c *indexpb.StorageConfig) { c.Region = "ap-southeast-1" }},
		{"GcpCredentialJSON", func(c *indexpb.StorageConfig) {
			c.GcpCredentialJSON = `{"type":"service_account","project_id":"other-proj","private_key":"OTHER_PEM"}`
		}},
		{"SslTlsMinVersion", func(c *indexpb.StorageConfig) { c.SslTlsMinVersion = "1.3" }},
	}

	var calls atomic.Int32
	factory := newChunkMgrFactory(len(mutations)+4, func(_ context.Context, cfg *indexpb.StorageConfig) (storage.ChunkManager, error) {
		n := calls.Add(1)
		return newStubChunkManager(fmt.Sprintf("cm-%d-%s", n, cfg.GetBucketName())), nil
	})

	baseCM, err := factory.NewChunkManager(context.Background(), base)
	require.NoError(t, err)
	require.Equal(t, int32(1), calls.Load())

	seenKeys := map[string]string{baseKey: "base"}
	for _, tc := range mutations {
		t.Run(tc.name, func(t *testing.T) {
			cfg := proto.Clone(base).(*indexpb.StorageConfig)
			tc.mutate(cfg)

			k := cacheKey(cfg)
			require.NotEqual(t, baseKey, k, "mutating %s must change cacheKey", tc.name)
			if prev, exists := seenKeys[k]; exists {
				t.Fatalf("cacheKey collision between %s and %s", prev, tc.name)
			}
			seenKeys[k] = tc.name

			before := calls.Load()
			cm, err := factory.NewChunkManager(context.Background(), cfg)
			require.NoError(t, err)
			require.NotSame(t, baseCM, cm, "mutating %s must produce a distinct ChunkManager", tc.name)
			require.Equal(t, before+1, calls.Load())
		})
	}

	// Length-prefixed hashing prevents boundary/delimiter collisions.
	cfgA := &indexpb.StorageConfig{StorageType: "a/b", RootPath: "c"}
	cfgB := &indexpb.StorageConfig{StorageType: "a", RootPath: "b/c"}
	require.NotEqual(t, cacheKey(cfgA), cacheKey(cfgB))
}

func TestChunkMgrFactoryDoesNotCacheErrors(t *testing.T) {
	wantErr := errors.New("transient STS error")
	var calls atomic.Int32
	factory := newChunkMgrFactory(16, func(_ context.Context, cfg *indexpb.StorageConfig) (storage.ChunkManager, error) {
		if calls.Add(1) == 1 {
			return nil, wantErr
		}
		return newStubChunkManager(cfg.GetRootPath()), nil
	})

	cfg := testBaseStorageConfig()

	cm, err := factory.NewChunkManager(context.Background(), cfg)
	require.ErrorIs(t, err, wantErr)
	require.Nil(t, cm)
	require.Equal(t, int32(1), calls.Load())

	cm2, err := factory.NewChunkManager(context.Background(), cfg)
	require.NoError(t, err)
	require.NotNil(t, cm2)
	require.Equal(t, int32(2), calls.Load())

	cm3, err := factory.NewChunkManager(context.Background(), cfg)
	require.NoError(t, err)
	require.Same(t, cm2, cm3)
	require.Equal(t, int32(2), calls.Load())
}

func TestChunkMgrFactoryConcurrentSingleFlight(t *testing.T) {
	const numGoroutines = 64

	started := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int32

	factory := newChunkMgrFactory(16, func(_ context.Context, cfg *indexpb.StorageConfig) (storage.ChunkManager, error) {
		if calls.Add(1) == 1 {
			close(started)
		}
		<-release
		return newStubChunkManager(cfg.GetRootPath()), nil
	})

	cfg := testBaseStorageConfig()
	results := make([]storage.ChunkManager, numGoroutines)
	errs := make([]error, numGoroutines)

	var wg sync.WaitGroup
	wg.Add(numGoroutines)
	for i := range numGoroutines {
		go func(idx int) {
			defer wg.Done()
			results[idx], errs[idx] = factory.NewChunkManager(context.Background(), cfg)
		}(i)
	}

	<-started
	// Give other goroutines a chance to join the in-flight creation.
	time.Sleep(10 * time.Millisecond)
	close(release)
	wg.Wait()

	require.Equal(t, int32(1), calls.Load())
	for i := range numGoroutines {
		require.NoError(t, errs[i])
		require.Same(t, results[0], results[i])
	}
}

func TestChunkMgrFactoryConcurrentDistinctKeysDoNotBlockEachOther(t *testing.T) {
	keyAStarted := make(chan struct{})
	releaseA := make(chan struct{})

	factory := newChunkMgrFactory(16, func(_ context.Context, cfg *indexpb.StorageConfig) (storage.ChunkManager, error) {
		if cfg.GetBucketName() == "bucket-a" {
			close(keyAStarted)
			<-releaseA
		}
		return newStubChunkManager(cfg.GetBucketName()), nil
	})

	cfgA := &indexpb.StorageConfig{StorageType: "remote", BucketName: "bucket-a"}
	cfgB := &indexpb.StorageConfig{StorageType: "remote", BucketName: "bucket-b"}

	errA := make(chan error, 1)
	go func() {
		_, err := factory.NewChunkManager(context.Background(), cfgA)
		errA <- err
	}()

	<-keyAStarted

	cmB, err := factory.NewChunkManager(context.Background(), cfgB)
	require.NoError(t, err)
	require.Equal(t, "bucket-b", cmB.RootPath())

	close(releaseA)
	require.NoError(t, <-errA)
}

func TestChunkMgrFactoryCallerCancelDoesNotPoisonOtherWaiter(t *testing.T) {
	entered := make(chan context.Context, 1)
	release := make(chan struct{})
	var calls atomic.Int32

	factory := newChunkMgrFactory(16, func(ctx context.Context, cfg *indexpb.StorageConfig) (storage.ChunkManager, error) {
		calls.Add(1)
		entered <- ctx
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-release:
			return newStubChunkManager(cfg.GetBucketName()), nil
		}
	})

	cfgA := &indexpb.StorageConfig{StorageType: "remote", BucketName: "shared-bucket"}
	cfgB := proto.Clone(cfgA).(*indexpb.StorageConfig)

	ctxA, cancelA := context.WithCancel(context.Background())
	defer cancelA()

	errA := make(chan error, 1)
	go func() {
		_, err := factory.NewChunkManager(ctxA, cfgA)
		errA <- err
	}()

	createCtx := <-entered

	type result struct {
		cm  storage.ChunkManager
		err error
	}
	resB := make(chan result, 1)
	go func() {
		cm, err := factory.NewChunkManager(context.Background(), cfgB)
		resB <- result{cm: cm, err: err}
	}()

	// Wait until caller B has joined the in-flight creation.
	key := cacheKey(cfgA)
	require.Eventually(t, func() bool {
		factory.mu.Lock()
		defer factory.mu.Unlock()
		f := factory.inflight[key]
		return f != nil && f.waiters == 2
	}, time.Second, time.Millisecond)

	// Canceling caller A must return immediately for A without canceling createCtx or poisoning B.
	cancelA()
	require.ErrorIs(t, <-errA, context.Canceled)
	require.NoError(t, createCtx.Err())

	// Mutating caller A's config after cancellation must not race with in-flight creation.
	cfgA.BucketName = "mutated-after-cancel"

	close(release)
	gotB := <-resB
	require.NoError(t, gotB.err)
	require.NotNil(t, gotB.cm)
	require.Equal(t, "shared-bucket", gotB.cm.RootPath())
	require.NoError(t, createCtx.Err(), "successful cached client's creation context must remain uncanceled")
	require.Equal(t, int32(1), calls.Load())

	// Subsequent caller hits the cache.
	cmC, err := factory.NewChunkManager(context.Background(), cfgB)
	require.NoError(t, err)
	require.Same(t, gotB.cm, cmC)
	require.Equal(t, int32(1), calls.Load())
}

func TestChunkMgrFactoryAllWaitersCancelCancelsCreation(t *testing.T) {
	entered := make(chan context.Context, 1)
	var calls atomic.Int32

	factory := newChunkMgrFactory(16, func(ctx context.Context, cfg *indexpb.StorageConfig) (storage.ChunkManager, error) {
		n := calls.Add(1)
		if n == 1 {
			entered <- ctx
			<-ctx.Done()
			return nil, ctx.Err()
		}
		return newStubChunkManager(cfg.GetBucketName()), nil
	})

	cfg := &indexpb.StorageConfig{StorageType: "remote", BucketName: "cancel-all-bucket"}

	// Pre-canceled context must fail fast without invoking createFn.
	preCanceled, cancelPre := context.WithCancel(context.Background())
	cancelPre()
	cm, err := factory.NewChunkManager(preCanceled, cfg)
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, cm)
	require.Equal(t, int32(0), calls.Load())

	// Single waiter cancels while creation is in flight -> createCtx is canceled and nothing is cached.
	ctxA, cancelA := context.WithCancel(context.Background())
	errA := make(chan error, 1)
	go func() {
		_, err := factory.NewChunkManager(ctxA, cfg)
		errA <- err
	}()

	createCtx := <-entered
	cancelA()
	require.ErrorIs(t, <-errA, context.Canceled)
	require.Eventually(t, func() bool {
		return errors.Is(createCtx.Err(), context.Canceled)
	}, time.Second, time.Millisecond)

	// Subsequent call retries cleanly and succeeds.
	cm2, err := factory.NewChunkManager(context.Background(), cfg)
	require.NoError(t, err)
	require.NotNil(t, cm2)
	require.Equal(t, int32(2), calls.Load())
}

func TestChunkMgrFactoryLRUEviction(t *testing.T) {
	var calls atomic.Int32
	factory := newChunkMgrFactory(3, func(_ context.Context, cfg *indexpb.StorageConfig) (storage.ChunkManager, error) {
		n := calls.Add(1)
		return newStubChunkManager(fmt.Sprintf("%s-%d", cfg.GetBucketName(), n)), nil
	})

	cfgFor := func(name string) *indexpb.StorageConfig {
		return &indexpb.StorageConfig{StorageType: "remote", BucketName: name}
	}

	cmA, err := factory.NewChunkManager(context.Background(), cfgFor("a"))
	require.NoError(t, err)
	cmB, err := factory.NewChunkManager(context.Background(), cfgFor("b"))
	require.NoError(t, err)
	cmC, err := factory.NewChunkManager(context.Background(), cfgFor("c"))
	require.NoError(t, err)
	require.Equal(t, int32(3), calls.Load())

	// Touch "a" so "b" becomes least recently used.
	cmA2, err := factory.NewChunkManager(context.Background(), cfgFor("a"))
	require.NoError(t, err)
	require.Same(t, cmA, cmA2)
	require.Equal(t, int32(3), calls.Load())

	// Adding "d" evicts "b"; "a", "c", "d" remain cached.
	cmD, err := factory.NewChunkManager(context.Background(), cfgFor("d"))
	require.NoError(t, err)
	require.Equal(t, int32(4), calls.Load())

	cmA3, err := factory.NewChunkManager(context.Background(), cfgFor("a"))
	require.NoError(t, err)
	require.Same(t, cmA, cmA3)

	cmC2, err := factory.NewChunkManager(context.Background(), cfgFor("c"))
	require.NoError(t, err)
	require.Same(t, cmC, cmC2)

	cmD2, err := factory.NewChunkManager(context.Background(), cfgFor("d"))
	require.NoError(t, err)
	require.Same(t, cmD, cmD2)
	require.Equal(t, int32(4), calls.Load())

	// "b" was evicted and must be recreated.
	cmB2, err := factory.NewChunkManager(context.Background(), cfgFor("b"))
	require.NoError(t, err)
	require.NotSame(t, cmB, cmB2)
	require.Equal(t, int32(5), calls.Load())
}

func TestChunkMgrFactoryPanicCleansUpInflight(t *testing.T) {
	var calls atomic.Int32
	factory := newChunkMgrFactory(16, func(_ context.Context, cfg *indexpb.StorageConfig) (storage.ChunkManager, error) {
		if calls.Add(1) == 1 {
			panic("boom")
		}
		return newStubChunkManager(cfg.GetBucketName()), nil
	})

	cfg := &indexpb.StorageConfig{StorageType: "remote", BucketName: "panic-bucket"}
	require.PanicsWithValue(t, "boom", func() {
		_, _ = factory.NewChunkManager(context.Background(), cfg)
	})

	cm, err := factory.NewChunkManager(context.Background(), cfg)
	require.NoError(t, err)
	require.NotNil(t, cm)
	require.Equal(t, int32(2), calls.Load())
}

func TestChunkMgrFactoryDefaultLocalEndToEnd(t *testing.T) {
	factory := NewChunkMgrFactory()
	dir1 := t.TempDir()
	dir2 := t.TempDir()

	cfg1 := &indexpb.StorageConfig{StorageType: "local", RootPath: dir1}
	cfg2 := &indexpb.StorageConfig{StorageType: "local", RootPath: dir2}

	cm1a, err := factory.NewChunkManager(context.Background(), cfg1)
	require.NoError(t, err)
	cm1b, err := factory.NewChunkManager(context.Background(), cfg1)
	require.NoError(t, err)
	require.Same(t, cm1a, cm1b)
	require.Equal(t, dir1, cm1a.RootPath())

	cm2, err := factory.NewChunkManager(context.Background(), cfg2)
	require.NoError(t, err)
	require.NotSame(t, cm1a, cm2)
	require.Equal(t, dir2, cm2.RootPath())
}

func TestChunkMgrFactoryCACertContentRotation(t *testing.T) {
	caPath := filepath.Join(t.TempDir(), "ca.pem")
	cfg := &indexpb.StorageConfig{
		StorageType: "remote",
		BucketName:  "tls-bucket",
		UseSSL:      true,
		SslCACert:   caPath,
	}

	var calls atomic.Int32
	factory := newChunkMgrFactory(16, func(_ context.Context, c *indexpb.StorageConfig) (storage.ChunkManager, error) {
		n := calls.Add(1)
		return newStubChunkManager(fmt.Sprintf("%s-%d", c.GetBucketName(), n)), nil
	})

	// Missing CA file key must differ from a later-created CA file at the same path.
	missingKey := cacheKey(cfg)

	certV1 := []byte("-----BEGIN CERTIFICATE-----\nCERT_V1\n-----END CERTIFICATE-----\n")
	require.NoError(t, os.WriteFile(caPath, certV1, 0o600))
	require.NotEqual(t, missingKey, cacheKey(cfg))

	cm1, err := factory.NewChunkManager(context.Background(), cfg)
	require.NoError(t, err)
	cm1Again, err := factory.NewChunkManager(context.Background(), cfg)
	require.NoError(t, err)
	require.Same(t, cm1, cm1Again)
	require.Equal(t, int32(1), calls.Load())

	// Same path, same file length, same-second overwrite must produce a new cache key and instance.
	certV2 := []byte("-----BEGIN CERTIFICATE-----\nCERT_V2\n-----END CERTIFICATE-----\n")
	require.Len(t, certV2, len(certV1))
	require.NoError(t, os.WriteFile(caPath, certV2, 0o600))

	cm2, err := factory.NewChunkManager(context.Background(), cfg)
	require.NoError(t, err)
	require.NotSame(t, cm1, cm2)
	require.Equal(t, int32(2), calls.Load())

	cm2Again, err := factory.NewChunkManager(context.Background(), cfg)
	require.NoError(t, err)
	require.Same(t, cm2, cm2Again)
	require.Equal(t, int32(2), calls.Load())

	// When UseSSL is false, SslCACert file edits do not affect cache key.
	plainCfg := &indexpb.StorageConfig{
		StorageType: "remote",
		BucketName:  "tls-bucket",
		UseSSL:      false,
		SslCACert:   caPath,
	}
	plainCM1, err := factory.NewChunkManager(context.Background(), plainCfg)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(caPath, certV1, 0o600))
	plainCM2, err := factory.NewChunkManager(context.Background(), plainCfg)
	require.NoError(t, err)
	require.Same(t, plainCM1, plainCM2)
	require.Equal(t, int32(3), calls.Load())
}

func TestChunkMgrFactoryReadRetryAttemptsRefresh(t *testing.T) {
	retryKey := paramtable.Get().CommonCfg.StorageReadRetryAttempts.Key
	t.Cleanup(func() {
		paramtable.Get().Reset(retryKey)
	})
	require.NoError(t, paramtable.Get().Save(retryKey, "10"))

	var calls atomic.Int32
	factory := newChunkMgrFactory(16, func(_ context.Context, c *indexpb.StorageConfig) (storage.ChunkManager, error) {
		n := calls.Add(1)
		return newStubChunkManager(fmt.Sprintf("%s-%d", c.GetBucketName(), n)), nil
	})

	cfg := testBaseStorageConfig()

	cm1, err := factory.NewChunkManager(context.Background(), cfg)
	require.NoError(t, err)
	cm1Again, err := factory.NewChunkManager(context.Background(), cfg)
	require.NoError(t, err)
	require.Same(t, cm1, cm1Again)
	require.Equal(t, int32(1), calls.Load())

	require.NoError(t, paramtable.Get().Save(retryKey, "25"))

	cm2, err := factory.NewChunkManager(context.Background(), cfg)
	require.NoError(t, err)
	require.NotSame(t, cm1, cm2)
	require.Equal(t, int32(2), calls.Load())

	cm2Again, err := factory.NewChunkManager(context.Background(), cfg)
	require.NoError(t, err)
	require.Same(t, cm2, cm2Again)
	require.Equal(t, int32(2), calls.Load())

	// Restoring the previous value hits the still-cached entry.
	require.NoError(t, paramtable.Get().Save(retryKey, "10"))
	cm1Restored, err := factory.NewChunkManager(context.Background(), cfg)
	require.NoError(t, err)
	require.Same(t, cm1, cm1Restored)
	require.Equal(t, int32(2), calls.Load())
}

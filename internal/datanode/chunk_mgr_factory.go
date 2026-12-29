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
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"sync"

	"github.com/hashicorp/golang-lru/v2/simplelru"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v2/objectstorage"
	"github.com/milvus-io/milvus/pkg/v2/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v2/util/paramtable"
)

type StorageFactory interface {
	NewChunkManager(ctx context.Context, config *indexpb.StorageConfig) (storage.ChunkManager, error)
}

type chunkMgrCreateFunc func(ctx context.Context, config *indexpb.StorageConfig) (storage.ChunkManager, error)

type chunkMgrFlight struct {
	done     chan struct{}
	cm       storage.ChunkManager
	err      error
	panicVal any
	waiters  int
	finished bool
	canceled bool
	cancel   context.CancelFunc
}

type chunkMgrFactory struct {
	mu       sync.Mutex
	cached   *simplelru.LRU[string, storage.ChunkManager]
	inflight map[string]*chunkMgrFlight
	createFn chunkMgrCreateFunc
}

const defaultMaxCachedChunkManagers = 128

func NewChunkMgrFactory() *chunkMgrFactory {
	return newChunkMgrFactory(defaultMaxCachedChunkManagers, defaultCreateChunkManager)
}

func newChunkMgrFactory(maxSize int, createFn chunkMgrCreateFunc) *chunkMgrFactory {
	if maxSize <= 0 {
		maxSize = defaultMaxCachedChunkManagers
	}
	if createFn == nil {
		createFn = defaultCreateChunkManager
	}
	cached, _ := simplelru.NewLRU[string, storage.ChunkManager](maxSize, nil)
	return &chunkMgrFactory{
		cached:   cached,
		inflight: make(map[string]*chunkMgrFlight),
		createFn: createFn,
	}
}

func defaultCreateChunkManager(ctx context.Context, config *indexpb.StorageConfig) (storage.ChunkManager, error) {
	chunkManagerFactory := storage.NewChunkManagerFactory(config.GetStorageType(),
		objectstorage.RootPath(config.GetRootPath()),
		objectstorage.Address(config.GetAddress()),
		objectstorage.AccessKeyID(config.GetAccessKeyID()),
		objectstorage.SecretAccessKeyID(config.GetSecretAccessKey()),
		objectstorage.UseSSL(config.GetUseSSL()),
		objectstorage.SslCACert(config.GetSslCACert()),
		objectstorage.BucketName(config.GetBucketName()),
		objectstorage.UseIAM(config.GetUseIAM()),
		objectstorage.CloudProvider(config.GetCloudProvider()),
		objectstorage.IAMEndpoint(config.GetIAMEndpoint()),
		objectstorage.UseVirtualHost(config.GetUseVirtualHost()),
		objectstorage.RequestTimeout(config.GetRequestTimeoutMs()),
		objectstorage.Region(config.GetRegion()),
		objectstorage.CreateBucket(true),
		objectstorage.GcpCredentialJSON(config.GetGcpCredentialJSON()),
		objectstorage.SslTLSMinVersion(config.GetSslTlsMinVersion()),
	)
	return chunkManagerFactory.NewPersistentStorageChunkManager(ctx)
}

func (m *chunkMgrFactory) NewChunkManager(ctx context.Context, config *indexpb.StorageConfig) (storage.ChunkManager, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	key := cacheKey(config)

	m.mu.Lock()
	if cm, ok := m.cached.Get(key); ok {
		m.mu.Unlock()
		return cm, nil
	}

	f, joining := m.inflight[key]
	if joining {
		f.waiters++
		m.mu.Unlock()
	} else {
		// Detach caller cancellation so one waiter timing out or finishing
		// cannot abort other waiters or poison a cached client whose
		// credential provider (e.g. GCP OAuth2 TokenSource) retains ctx.
		// Cancel only if creation fails or every waiter leaves before completion.
		createCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
		f = &chunkMgrFlight{
			done:    make(chan struct{}),
			waiters: 1,
			cancel:  cancel,
		}
		m.inflight[key] = f
		m.mu.Unlock()

		var configCopy *indexpb.StorageConfig
		if config != nil {
			configCopy = proto.Clone(config).(*indexpb.StorageConfig)
		}

		go func() {
			var cm storage.ChunkManager
			var err error
			var recovered any
			func() {
				defer func() {
					if r := recover(); r != nil {
						recovered = r
					}
				}()
				cm, err = m.createFn(createCtx, configCopy)
			}()

			m.mu.Lock()
			f.finished = true
			if recovered != nil {
				f.panicVal = recovered
				f.canceled = true
			} else if err != nil {
				f.err = err
				f.canceled = true
			} else if f.canceled {
				f.err = context.Canceled
			} else {
				m.cached.Add(key, cm)
				f.cm = cm
			}
			if m.inflight[key] == f {
				delete(m.inflight, key)
			}
			shouldCancel := f.canceled
			close(f.done)
			m.mu.Unlock()

			if shouldCancel {
				cancel()
			}
		}()
	}

	select {
	case <-f.done:
		if f.panicVal != nil {
			panic(f.panicVal)
		}
		if f.err != nil {
			return nil, f.err
		}
		return f.cm, nil
	case <-ctx.Done():
		m.mu.Lock()
		f.waiters--
		shouldCancel := !f.finished && f.waiters == 0
		if shouldCancel {
			f.canceled = true
			if m.inflight[key] == f {
				delete(m.inflight, key)
			}
		}
		m.mu.Unlock()
		if shouldCancel {
			f.cancel()
		}
		return nil, ctx.Err()
	}
}

func cacheKey(config *indexpb.StorageConfig) string {
	h := sha256.New()
	var buf [8]byte
	writeString := func(s string) {
		binary.LittleEndian.PutUint64(buf[:], uint64(len(s)))
		_, _ = h.Write(buf[:])
		_, _ = h.Write([]byte(s))
	}
	writeBytes := func(b []byte) {
		binary.LittleEndian.PutUint64(buf[:], uint64(len(b)))
		_, _ = h.Write(buf[:])
		_, _ = h.Write(b)
	}
	writeBool := func(b bool) {
		if b {
			_, _ = h.Write([]byte{1})
		} else {
			_, _ = h.Write([]byte{0})
		}
	}
	writeInt64 := func(v int64) {
		binary.LittleEndian.PutUint64(buf[:], uint64(v))
		_, _ = h.Write(buf[:])
	}
	writeUint64 := func(v uint64) {
		binary.LittleEndian.PutUint64(buf[:], v)
		_, _ = h.Write(buf[:])
	}

	writeString(config.GetStorageType())
	writeString(config.GetRootPath())
	writeString(config.GetAddress())
	writeString(config.GetAccessKeyID())
	writeString(config.GetSecretAccessKey())
	writeBool(config.GetUseSSL())
	writeString(config.GetSslCACert())
	writeString(config.GetBucketName())
	writeBool(config.GetUseIAM())
	writeString(config.GetCloudProvider())
	writeString(config.GetIAMEndpoint())
	writeBool(config.GetUseVirtualHost())
	writeInt64(config.GetRequestTimeoutMs())
	writeString(config.GetRegion())
	writeString(config.GetGcpCredentialJSON())
	writeString(config.GetSslTlsMinVersion())

	// Include refreshable read retry count consumed by objectstorage.NewDefaultConfig.
	writeUint64(uint64(paramtable.Get().CommonCfg.StorageReadRetryAttempts.GetAsUint()))

	// Include CA file contents when custom TLS CA is enabled so in-place cert
	// rotations (e.g. Kubernetes Secret/ConfigMap symlink swaps) invalidate the cache.
	if config.GetUseSSL() && config.GetSslCACert() != "" {
		if caPEM, err := storage.ReadFile(config.GetSslCACert()); err == nil {
			writeBool(true)
			writeBytes(caPEM)
		} else {
			writeBool(false)
		}
	} else {
		writeBool(false)
	}

	return hex.EncodeToString(h.Sum(nil))
}

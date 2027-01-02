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

// Package pkindex is the primary key index of a streaming node. A Manager
// holds a PChannelIndexManager for each pchannel. A PChannelIndexManager keeps
// the member table of its vchannels, takes the writes and the TimeTicks of the
// observe of the WAL recovery, drives the handovers and keeps the LastAcked
// bound. Each vchannel is an Index, which owns the engine of the vchannel, its
// local SST store, and the write path decider on top of it
// (package internal/pkindex/dedup), and hands its tables over to object
// storage through a Committer.
package pkindex

import (
	"context"
	"sync"
	"time"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	pkroot "github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/pkindex/engine"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// defaultBackoffBase is the first wait after a failed handover.
const defaultBackoffBase = time.Second

// Params are the tunables of the primary key index of a streaming node.
type Params struct {
	// MemTableSize is the memtable size of the engine of one vchannel.
	MemTableSize uint64
	// ReuploadAfter is the age of an upload after which a retried commit
	// uploads the tables again.
	ReuploadAfter time.Duration
	// ActiveBytes starts a handover when the active generation holds this many bytes.
	ActiveBytes uint64
	// MaxActiveL0Files starts a handover when the active generation accumulates
	// this many L0 SST files. Zero or negative disables the trigger.
	MaxActiveL0Files int
	// TailBytes starts a handover when the WAL recovery tail reaches this size.
	TailBytes uint64
	// SoftWatermark is the WAL recovery tail size at which the WAL slows appends.
	SoftWatermark uint64
	// BackoffBase is the first wait after a failure.
	BackoffBase time.Duration
	// MaxBackoff is the longest wait after a failure.
	MaxBackoff time.Duration
	// StallTimeout is how long, by observed time, the index may hold the WAL
	// checkpoint back before the driver hands over the oldest dirty Index.
	StallTimeout time.Duration
	// ManifestRefreshInterval is how often the streaming node checks DataCoord
	// for newer (compacted) manifests of ready vchannels. Zero or negative disables it.
	ManifestRefreshInterval time.Duration
}

// ParamsFromConfig reads the params from paramtable. ReuploadAfter is half
// of the grace window of the garbage collection of the manifest service: the
// garbage collection removes an uploaded table that no manifest references
// after the grace window, so a retry that waits longer uploads again first.
func ParamsFromConfig() Params {
	cfg := &paramtable.Get().StreamingCfg
	grace := paramtable.Get().DataCoordCfg.PKIndexGCGrace.GetAsDuration(time.Second)
	return Params{
		MemTableSize:            nonNegativeUint64(cfg.PKIndexMemTableSize.GetAsSize()),
		ReuploadAfter:           grace / 2,
		ActiveBytes:             nonNegativeUint64(cfg.PKIndexHandoverActiveBytes.GetAsSize()),
		MaxActiveL0Files:        nonNegativeInt(cfg.PKIndexHandoverMaxActiveL0Files.GetAsInt()),
		TailBytes:               nonNegativeUint64(cfg.PKIndexHandoverTailBytes.GetAsSize()),
		SoftWatermark:           nonNegativeUint64(cfg.WALRecoveryTailSoftWatermark.GetAsSize()),
		BackoffBase:             defaultBackoffBase,
		MaxBackoff:              cfg.PKIndexHandoverMaxBackoff.GetAsDurationByParse(),
		StallTimeout:            paramtable.Get().DataNodeCfg.SyncPeriod.GetAsDuration(time.Second),
		ManifestRefreshInterval: cfg.PKIndexManifestRefreshInterval.GetAsDurationByParse(),
	}
}

func nonNegativeUint64(v int64) uint64 {
	if v < 0 {
		return 0
	}
	return uint64(v)
}

func nonNegativeInt(v int) int {
	if v < 0 {
		return 0
	}
	return v
}

// WALTailSnapshot is what the WAL recovery storage knows about its tail when
// it observes a persisted TimeTick. The observe passes it to
// ObserveTimeTick, so the index never calls the recovery storage back.
type WALTailSnapshot struct {
	// Bytes is the size of the WAL recovery tail.
	Bytes uint64
	// CompletedTimeTick is the time tick of the completed point of the ack
	// tracker: the WAL recovery checkpoint before the LastAcked of the
	// modules bounds it. The index holds the checkpoint back when its
	// LastAcked is below it.
	CompletedTimeTick uint64
}

// ManagerConfig configures a Manager.
type ManagerConfig struct {
	// Root is the local root directory of the primary key indexes.
	Root string
	// Shared are the node-level engine caches. The caller owns them.
	Shared *engine.SharedResources
	// AllocID allocates the IDs of new tables.
	AllocID func(ctx context.Context) (int64, error)
	// SyncIDAllocator, when not nil, drops the IDs that AllocID keeps in a
	// local batch. A handover calls it before it gives its tables new IDs
	// after ErrSSTReclaimed.
	SyncIDAllocator func()
	// Store moves tables between local disk and object storage.
	Store pkroot.Store
	// StorageRootPath is the root path of the object storage
	// (ChunkManager.RootPath()). The SST base path of a vchannel is under it.
	StorageRootPath string
	// Committer commits flushes to the manifest service. It must not be nil.
	Committer Committer
	// Sched runs the handovers of all pchannels of the node.
	Sched nodescheduler.Scheduler
	// Params returns the current params. The primary key index calls it on every
	// use, because some params are refreshable.
	Params func() Params
	// DownloadConcurrency bounds node-wide concurrent SST downloads across all
	// vchannels. Non-positive values default to clamp(4 * GOMAXPROCS, 8, 64).
	DownloadConcurrency int
}

// Manager owns the primary key indexes of one streaming node. It opens one
// PChannelIndexManager per pchannel.
//
// When created via NewManager, the Manager does not own ManagerConfig.Shared
// and the caller releases it after Close returns. When created via Open, the
// Manager owns its SharedResources and releases them in Close.
type Manager struct {
	cfg          ManagerConfig
	ownShared    bool
	downloadPool *downloadPool
	lifetime     *typeutil.Lifetime

	mu       sync.Mutex
	channels map[string]*PChannelIndexManager // by pchannel name

	cacheMetricsMu     sync.Mutex
	cacheMetricsClosed bool
	lastCacheHits      int64
	lastCacheMisses    int64
}

// NewManager creates a Manager. It panics when cfg.Committer is nil: an
// index that can not commit is never recovered, so a reopen of the WAL
// would lose the writes before its checkpoint.
func NewManager(cfg ManagerConfig) *Manager {
	if cfg.Committer == nil {
		panic("the primary key index manager needs a Committer")
	}
	var initialHits, initialMisses int64
	if cfg.Shared != nil {
		cs := cfg.Shared.CacheStats()
		initialHits = cs.Hits
		initialMisses = cs.Misses
	}
	return &Manager{
		cfg:             cfg,
		downloadPool:    newDownloadPool(cfg.DownloadConcurrency),
		lifetime:        typeutil.NewLifetime(),
		channels:        make(map[string]*PChannelIndexManager),
		lastCacheHits:   initialHits,
		lastCacheMisses: initialMisses,
	}
}

// VChannelState is the primary key index state of a vchannel as the vchannel
// module of the WAL recovery sees it now.
type VChannelState struct {
	EverWritten                streamingpb.VChannelWriteHistory
	PKIndex                    *streamingpb.PKIndexOfVChannel
	Schema                     *schemapb.CollectionSchema
	VChannelCheckpointTimeTick uint64
}

// PChannelConfig is what the WAL gives the primary key index of a pchannel.
type PChannelConfig struct {
	PChannel types.PChannelInfo
	// Seed is the initial lastObserved: the time tick of the global
	// checkpoint of the pchannel, where the WAL recovery starts to observe.
	Seed uint64
	// OnFatal marks the WAL unavailable. It must not block.
	OnFatal func(error)
	// VChannelState returns the primary key index state of a vchannel as the
	// vchannel module of the WAL recovery sees it now.
	VChannelState func(vchannel string) (VChannelState, bool)
}

// New creates the primary key index of a pchannel and registers it, so that
// Close closes it with the node. It does not start the handover driver.
//
// The owner, the WAL recovery, creates the indexes of the existing
// collections with CreateCollection, recovers them, and then calls Start.
// It closes the PChannelIndexManager when the WAL closes.
//
// After Close, New returns a closed PChannelIndexManager: CreateCollection on
// it fails.
func (m *Manager) New(cfg PChannelConfig) *PChannelIndexManager {
	c := newPChannelIndexManager(m, cfg)
	if !m.lifetime.Add(typeutil.LifetimeStateWorking) {
		c.Close()
		return c
	}
	defer m.lifetime.Done()
	m.mu.Lock()
	m.channels[cfg.PChannel.Name] = c
	m.mu.Unlock()
	return c
}

// forget removes a closed PChannelIndexManager from the Manager.
func (m *Manager) forget(c *PChannelIndexManager) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.channels[c.info.Name] == c {
		delete(m.channels, c.info.Name)
	}
}

// updateCacheMetrics publishes the node-level shared block cache hit/miss
// counter deltas and current byte usage.
func (m *Manager) updateCacheMetrics() {
	if m.cfg.Shared == nil {
		return
	}
	m.cacheMetricsMu.Lock()
	defer m.cacheMetricsMu.Unlock()
	if m.cacheMetricsClosed {
		return
	}
	cs := m.cfg.Shared.CacheStats()
	nodeID := paramtable.GetStringNodeID()
	if delta := cs.Hits - m.lastCacheHits; delta > 0 {
		metrics.StreamingNodePKIndexBlockCacheHitsTotal.WithLabelValues(nodeID).Add(float64(delta))
		m.lastCacheHits = cs.Hits
	}
	if delta := cs.Misses - m.lastCacheMisses; delta > 0 {
		metrics.StreamingNodePKIndexBlockCacheMissesTotal.WithLabelValues(nodeID).Add(float64(delta))
		m.lastCacheMisses = cs.Misses
	}
	metrics.StreamingNodePKIndexBlockCacheBytes.WithLabelValues(nodeID).Set(float64(cs.Bytes))
}

// closeCacheMetrics flushes final block cache hit/miss deltas, resets the
// cache bytes gauge when the Manager owns its SharedResources, and blocks any
// subsequent CacheStats reads before Shared.Release runs.
func (m *Manager) closeCacheMetrics() {
	m.cacheMetricsMu.Lock()
	defer m.cacheMetricsMu.Unlock()
	if m.cacheMetricsClosed {
		return
	}
	nodeID := paramtable.GetStringNodeID()
	if m.cfg.Shared != nil {
		cs := m.cfg.Shared.CacheStats()
		if delta := cs.Hits - m.lastCacheHits; delta > 0 {
			metrics.StreamingNodePKIndexBlockCacheHitsTotal.WithLabelValues(nodeID).Add(float64(delta))
			m.lastCacheHits = cs.Hits
		}
		if delta := cs.Misses - m.lastCacheMisses; delta > 0 {
			metrics.StreamingNodePKIndexBlockCacheMissesTotal.WithLabelValues(nodeID).Add(float64(delta))
			m.lastCacheMisses = cs.Misses
		}
	}
	if m.ownShared {
		metrics.StreamingNodePKIndexBlockCacheBytes.WithLabelValues(nodeID).Set(0)
	}
	m.cacheMetricsClosed = true
}

// Close closes every open PChannelIndexManager and releases the shared engine
// resources if the Manager owns them (created via Open).
func (m *Manager) Close() {
	m.lifetime.SetState(typeutil.LifetimeStateStopped)
	m.lifetime.Wait()

	m.mu.Lock()
	channels := make([]*PChannelIndexManager, 0, len(m.channels))
	for _, c := range m.channels {
		channels = append(channels, c)
	}
	m.mu.Unlock()
	for _, c := range channels {
		c.Close()
	}
	m.downloadPool.close()
	m.closeCacheMetrics()
	if m.ownShared && m.cfg.Shared != nil {
		m.cfg.Shared.Release()
	}
}

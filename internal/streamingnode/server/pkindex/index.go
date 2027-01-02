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

package pkindex

import (
	"context"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	pkroot "github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/pkindex/dedup"
	"github.com/milvus-io/milvus/internal/pkindex/engine"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// IndexSpec describes one primary key index on a vchannel.
type IndexSpec struct {
	VChannel       string
	CollectionID   int64
	IndexID        int64
	PKDataType     schemapb.DataType
	EnableTimeTick uint64
	TTLConfig      TTLConfig
}

// Index is the primary key index of one vchannel on a streaming node. It owns
// the engine, the write path decider on top of it, the local SST store, and
// the handover state of the vchannel.
type Index struct {
	ch             *PChannelIndexManager
	vchannel       string
	collectionID   int64
	indexID        int64
	pkDataType     schemapb.DataType
	enableTimeTick uint64
	ttlConfig      TTLConfig
	eng            *engine.Engine
	decider        dedup.Decider
	sstStore       *sstStore
	logger         *mlog.Logger

	// ctx is canceled when the Index closes.
	ctx      context.Context
	cancel   context.CancelFunc
	lifetime *typeutil.Lifetime

	// ready is closed when the committed table set of the vchannel is
	// installed, see MarkReady. Before that the writes wait for it.
	ready     chan struct{}
	readyOnce sync.Once

	lastCommitted atomic.Uint64
	// resetTT is the time tick of the latest TruncateCollection reset applied
	// to this Index, 0 when none.
	resetTT atomic.Uint64
	// dropDirtyTT is the highest DropPartition time tick observed on this
	// Index that has not yet been committed to the manifest, 0 when none.
	dropDirtyTT atomic.Uint64
	// dirtyFlag is set by every successful engine write and cleared right
	// before a handover rotates.
	dirtyFlag atomic.Bool
	// pending is the prepared handover that is not committed yet. Once stored,
	// a pendingHandover is treated as immutable; updates publish a new copy.
	pending atomic.Pointer[pendingHandover]
	// schedule holds the handover driver bookkeeping for this Index.
	schedule handoverSchedule

	// recoveredMu guards recovered, the manifest of the vchannel at the open,
	// set by setCommitted, installed by install, and cleared by Reset. Nil when
	// the vchannel had none.
	recoveredMu sync.Mutex
	recovered   *ManifestView

	// refreshMu guards refreshCancel and refreshCanceled without contending
	// with sstStore.mu (which is held across Engine.InstallCommitted).
	// refreshCancel cancels an in-flight periodic manifest refresh when Reset
	// or an urgent handover preempts it; refreshCanceled catches a preemption
	// that arrives after scheduleRefresh is claimed and before refreshCancel is
	// registered.
	refreshMu       sync.Mutex
	refreshCancel   context.CancelFunc
	refreshCanceled bool

	// failWrites, when set, makes every engine write of Apply fail with it.
	// Only the tests set it.
	failWrites atomic.Pointer[error]
	// onWrite, when set, runs before every engine write of Apply with the
	// batch. Only the tests set it.
	onWrite atomic.Pointer[func([]engine.Mutation)]
}

// openIndex opens the engine of a vchannel and builds the Index on top of it.
// The recovery of the pchannel marks it ready after the manifest lookup or the
// install.
//
// The engine directory of the vchannel may hold files from before this open:
// a crash, or a close that kept them. They are removed and the Index starts
// empty; the recovery replays the WAL from its checkpoint. The sst directory
// is kept: the install of the committed table set checks each file against the
// manifest and downloads what is missing or differs, so a restart does not
// download the tables it already has.
func openIndex(ctx context.Context, ch *PChannelIndexManager, spec IndexSpec) (*Index, error) {
	cfg := ch.m.cfg
	params := cfg.Params()
	dir := indexDir(cfg.Root, spec.VChannel, spec.IndexID)
	// engine.Destroy removes the engine dir, so the local SSTs live outside it.
	engineDir := filepath.Join(dir, "engine")
	sstDir := filepath.Join(dir, "sst")
	wiped, err := wipeLeftoverDirs(engineDir)
	if err != nil {
		return nil, err
	}
	if wiped {
		ch.logger.Info(ctx, "removed the local primary key index engine from before this open, the index starts empty",
			mlog.FieldVChannel(spec.VChannel), mlog.FieldIndexID(spec.IndexID))
	}
	eng, err := engine.Open(ctx, engine.Config{
		Dir:          engineDir,
		VChannel:     spec.VChannel,
		Shared:       cfg.Shared,
		AllocID:      cfg.AllocID,
		MemTableSize: params.MemTableSize,
	})
	if err != nil {
		return nil, err
	}
	idxCtx, cancel := context.WithCancel(ch.ctx)
	logger := ch.logger.With(
		mlog.FieldVChannel(spec.VChannel),
		mlog.FieldCollectionID(spec.CollectionID),
		mlog.FieldIndexID(spec.IndexID),
	)
	sstBasePath := pkroot.SSTBasePath(cfg.StorageRootPath, spec.CollectionID, spec.IndexID, spec.VChannel)
	idx := &Index{
		ch:             ch,
		vchannel:       spec.VChannel,
		collectionID:   spec.CollectionID,
		indexID:        spec.IndexID,
		pkDataType:     spec.PKDataType,
		enableTimeTick: spec.EnableTimeTick,
		ttlConfig:      spec.TTLConfig,
		eng:            eng,
		sstStore:       newSSTStore(sstDir, sstBasePath, cfg.Store, ch.m.downloadPool, logger),
		logger:         logger,
		ctx:            idxCtx,
		cancel:         cancel,
		lifetime:       typeutil.NewLifetime(),
		ready:          make(chan struct{}),
		schedule:       handoverSchedule{backoff: ch.newBackoff()},
	}
	// The decider only reads the engine; the observe of the WAL recovery writes
	// it through Apply.
	idx.decider = dedup.New(spec.VChannel, eng, dedup.Config{
		Ready:             idx.ready,
		InitialObservedTT: ch.ObservedTimeTick(),
		TTLMode:           spec.TTLConfig.Mode,
		TTLSeconds:        spec.TTLConfig.TTLSeconds,
	})
	idx.sstStore.setDecider(idx.decider)
	return idx, nil
}

// vchannelDir is the local directory holding all primary key indexes of a
// vchannel under root.
func vchannelDir(root, vchannel string) string {
	return filepath.Join(root, vchannel)
}

// indexDir is the local directory of one Index of a vchannel under root. It
// holds the engine directory and the sst directory.
func indexDir(root, vchannel string, indexID int64) string {
	return filepath.Join(vchannelDir(root, vchannel), strconv.FormatInt(indexID, 10))
}

// VChannel returns the vchannel of the Index.
func (idx *Index) VChannel() string { return idx.vchannel }

// CollectionID returns the collection of the Index.
func (idx *Index) CollectionID() int64 { return idx.collectionID }

// IndexID returns the index ID of the Index.
func (idx *Index) IndexID() int64 { return idx.indexID }

// PKDataType returns the primary key data type of the Index.
func (idx *Index) PKDataType() schemapb.DataType { return idx.pkDataType }

// EnableTimeTick returns the time tick of the CreateIndex that enabled the Index.
func (idx *Index) EnableTimeTick() uint64 { return idx.enableTimeTick }

// Decider returns the write path decider of the vchannel. The WAL interceptor
// decides every write through it.
func (idx *Index) Decider() dedup.Decider { return idx.decider }

// TTLFieldSpec returns the TIMESTAMPTZ ttl_field specification when the
// collection uses ttl_field mode, or nil otherwise.
func (idx *Index) TTLFieldSpec() *dedup.TTLFieldSpec {
	if idx.ttlConfig.Mode != dedup.TTLModeField {
		return nil
	}
	spec := idx.ttlConfig.FieldSpec
	return &spec
}

// ObserveDropPartition records a DropPartition marker at tt, marks the Index
// dirty so its next handover persists the marker, and publishes the updated
// dropped-partition set to Decider immediately.
func (idx *Index) ObserveDropPartition(_ context.Context, partitionID int64, tt uint64) (dirtied bool, err error) {
	idx.sstStore.mu.Lock()
	defer idx.sstStore.mu.Unlock()
	if tt <= idx.LastCommittedTimeTick() || tt < idx.enableTimeTick {
		return false, nil
	}
	if err := idx.closedOr(nil); err != nil {
		return false, err
	}
	idx.sstStore.addDroppedLocked(partitionID, tt)
	for {
		cur := idx.dropDirtyTT.Load()
		if tt <= cur || idx.dropDirtyTT.CompareAndSwap(cur, tt) {
			break
		}
	}
	dirtied = idx.markDirty()
	idx.sstStore.syncDeciderDroppedLocked()
	return dirtied, nil
}

// LastCommittedTimeTick returns the checkpoint of the last successful handover:
// all pkindex changes of messages with a time tick <= the returned value are
// committed.
func (idx *Index) LastCommittedTimeTick() uint64 { return idx.lastCommitted.Load() }

// Ready reports whether the committed table set of the vchannel is installed
// in the Index. Until then the writes of the vchannel wait for it (see
// dedup.Config.Ready) and the Index does not hand over.
func (idx *Index) Ready() bool {
	select {
	case <-idx.ready:
		return true
	default:
		return false
	}
}

// MarkReady marks the Index ready, once: its committed table set is installed.
// The recovery of the pchannel calls it for an Index of an existing
// collection: right after the lookup when the vchannel has no manifest, and
// after the install when it has one. The PChannelIndexManager calls it for a
// collection created after the recovery, whose vchannel can have no manifest.
// It does nothing after the Index closed.
func (idx *Index) MarkReady(ctx context.Context) {
	if !idx.lifetime.Add(typeutil.LifetimeStateWorking) {
		return
	}
	defer idx.lifetime.Done()
	first := false
	idx.readyOnce.Do(func() {
		first = true
		// Refresh dirty-heap membership before closing ready so no handover can
		// start (and clear dirtyFlag ahead of RotateGeneration) concurrently
		// with refreshDirty.
		idx.ch.refreshDirty(idx)
		close(idx.ready)
	})
	if !first {
		return
	}
	if idx.ch.wantsHandover() {
		idx.ch.signal()
	}
	idx.logger.Info(ctx, "primary key index ready")
}

// Close stops the Index: it waits for a running handover, then closes the
// engine. A later Decide fails, and an open WriteIntent ends on its own. It
// keeps the local files.
func (idx *Index) Close(ctx context.Context) {
	idx.lifetime.SetState(typeutil.LifetimeStateStopped)
	idx.cancel()
	idx.decider.Close()
	idx.lifetime.Wait()
	if err := idx.eng.Close(); err != nil {
		idx.logger.Warn(ctx, "failed to close primary key index engine", mlog.Err(err))
		return
	}
	idx.logger.Info(ctx, "primary key index closed")
}

// markDirty sets the dirty flag and reports whether it was clear before: the
// first write since the last rotate. The caller adds the Index to the
// LastAcked heap.
func (idx *Index) markDirty() bool {
	return idx.dirtyFlag.CompareAndSwap(false, true)
}

// dirty reports whether the Index has writes, a truncate reset, or a drop
// partition marker that are not committed: writes since the last rotate, frozen
// generations, a pending handover, an uncommitted reset, or an uncommitted drop.
func (idx *Index) dirty() bool {
	return idx.dirtyFlag.Load() ||
		idx.pending.Load() != nil ||
		len(idx.eng.FrozenGenerations()) > 0 ||
		idx.resetTT.Load() > idx.LastCommittedTimeTick() ||
		idx.dropDirtyTT.Load() > idx.LastCommittedTimeTick()
}

// hasPending reports whether a prepared handover waits for its commit.
func (idx *Index) hasPending() bool { return idx.pending.Load() != nil }

// activeBytes returns the bytes that the active generation of the engine holds,
// the size that triggers a handover.
func (idx *Index) activeBytes() uint64 { return idx.eng.Stats().ActiveBytes }

// activeL0Files returns the number of L0 SST files in the active generation of
// the engine.
func (idx *Index) activeL0Files() int { return idx.eng.Stats().ActiveL0Files }

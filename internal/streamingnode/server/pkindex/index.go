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
	"sync"
	"sync/atomic"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	pkroot "github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/pkindex/dedup"
	"github.com/milvus-io/milvus/internal/pkindex/engine"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Index is the primary key index of one vchannel on a streaming node. It owns
// the engine, the write path decider on top of it, the local SST store, and
// the handover state of the vchannel.
type Index struct {
	ch           *PChannelIndexManager
	vchannel     string
	collectionID int64
	pkDataType   schemapb.DataType
	eng          *engine.Engine
	decider      dedup.Decider
	sstStore     *sstStore
	logger       *mlog.Logger

	// ctx is canceled when the Index closes.
	ctx      context.Context
	cancel   context.CancelFunc
	lifetime *typeutil.Lifetime

	// ready is closed when the committed table set of the vchannel is
	// installed, see MarkReady. Before that the writes wait for it.
	ready     chan struct{}
	readyOnce sync.Once

	lastCommitted atomic.Uint64
	// dirtyFlag is set by every successful engine write and cleared right
	// before a handover rotates.
	dirtyFlag atomic.Bool
	// pending is the prepared handover that is not committed yet. Once stored,
	// a pendingHandover is treated as immutable; updates publish a new copy.
	pending atomic.Pointer[pendingHandover]
	// schedule holds the handover driver bookkeeping for this Index.
	schedule handoverSchedule

	// recoveredMu guards recovered, the manifest of the vchannel at the open,
	// set by setCommitted and installed by install. Nil when the vchannel had none.
	recoveredMu sync.Mutex
	recovered   *ManifestView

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
func openIndex(ctx context.Context, ch *PChannelIndexManager, vchannel string, collectionID int64, pkDataType schemapb.DataType) (*Index, error) {
	cfg := ch.m.cfg
	params := cfg.Params()
	dir := indexDir(cfg.Root, vchannel)
	// engine.Destroy removes the engine dir, so the local SSTs live outside it.
	engineDir := filepath.Join(dir, "engine")
	sstDir := filepath.Join(dir, "sst")
	wiped, err := wipeLeftoverDirs(engineDir)
	if err != nil {
		return nil, err
	}
	if wiped {
		ch.logger.Info(ctx, "removed the local primary key index engine from before this open, the index starts empty",
			mlog.FieldVChannel(vchannel))
	}
	eng, err := engine.Open(ctx, engine.Config{
		Dir:          engineDir,
		VChannel:     vchannel,
		Shared:       cfg.Shared,
		AllocID:      cfg.AllocID,
		MemTableSize: params.MemTableSize,
	})
	if err != nil {
		return nil, err
	}
	idxCtx, cancel := context.WithCancel(ch.ctx)
	logger := ch.logger.With(mlog.FieldVChannel(vchannel), mlog.FieldCollectionID(collectionID))
	sstBasePath := pkroot.SSTBasePath(cfg.StorageRootPath, collectionID, vchannel)
	idx := &Index{
		ch:           ch,
		vchannel:     vchannel,
		collectionID: collectionID,
		pkDataType:   pkDataType,
		eng:          eng,
		sstStore:     newSSTStore(sstDir, sstBasePath, cfg.Store, logger),
		logger:       logger,
		ctx:          idxCtx,
		cancel:       cancel,
		lifetime:     typeutil.NewLifetime(),
		ready:        make(chan struct{}),
		schedule:     handoverSchedule{backoff: ch.newBackoff()},
	}
	// The decider only reads the engine; the observe of the WAL recovery writes
	// it through Apply.
	idx.decider = dedup.New(vchannel, eng, dedup.Config{Ready: idx.ready})
	return idx, nil
}

// indexDir is the local directory of the Index of a vchannel under root. It
// holds the engine directory and the sst directory.
func indexDir(root, vchannel string) string {
	return filepath.Join(root, vchannel)
}

// VChannel returns the vchannel of the Index.
func (idx *Index) VChannel() string { return idx.vchannel }

// CollectionID returns the collection of the Index.
func (idx *Index) CollectionID() int64 { return idx.collectionID }

// Decider returns the write path decider of the vchannel. The WAL interceptor
// decides every write through it.
func (idx *Index) Decider() dedup.Decider { return idx.decider }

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

// dirty reports whether the Index has writes that are not committed: writes
// since the last rotate, frozen generations, or a pending handover.
func (idx *Index) dirty() bool {
	return idx.dirtyFlag.Load() || idx.pending.Load() != nil || len(idx.eng.FrozenGenerations()) > 0
}

// hasPending reports whether a prepared handover waits for its commit.
func (idx *Index) hasPending() bool { return idx.pending.Load() != nil }

// activeBytes returns the bytes that the active generation of the engine holds,
// the size that triggers a handover.
func (idx *Index) activeBytes() uint64 { return idx.eng.Stats().ActiveBytes }

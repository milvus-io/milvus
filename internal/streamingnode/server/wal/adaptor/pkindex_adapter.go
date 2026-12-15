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

package adaptor

import (
	"context"
	"slices"
	"sync"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	snpkindex "github.com/milvus-io/milvus/internal/streamingnode/server/pkindex"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type droppedPKIndex struct {
	all     bool
	indexID int64
}

// pendingEnableWaitError signals that a PRIMARY_KEY CreateIndex on vchannel is
// waiting for the WAL observe loop to decide. The write-path Acquire turns it
// into *redo.WaitRequiredError so the write waits outside the WAL lock.
type pendingEnableWaitError struct {
	ch       *snpkindex.PChannelIndexManager
	vchannel string
	tt       uint64
}

func (e *pendingEnableWaitError) Error() string {
	return "primary key index enable is pending observe on vchannel " + e.vchannel
}

func (e *pendingEnableWaitError) Wait(ctx context.Context) error {
	return e.ch.WaitObserved(ctx, e.vchannel, e.tt)
}

// pkIndexWALAdapter bridges RecoverySnapshot.PKIndex (owned by RecoveryStorage)
// to the write-path interceptors without exposing the full Recovery or
// PChannelIndexManager to the interceptors package.
type pkIndexWALAdapter struct {
	rec     *snpkindex.Recovery
	onFatal func(error)

	mu      sync.Mutex
	pending map[string]uint64         // vchannel -> CreateIndex time tick awaiting observe
	dropped map[string]droppedPKIndex // vchannel -> index dropped on append awaiting observe detach
}

func newPKIndexWALAdapter(rec *snpkindex.Recovery, onFatal func(error)) *pkIndexWALAdapter {
	return &pkIndexWALAdapter{
		rec:     rec,
		onFatal: onFatal,
		pending: make(map[string]uint64),
		dropped: make(map[string]droppedPKIndex),
	}
}

// Lookup implements interceptors.PKIndexLookup.
func (a *pkIndexWALAdapter) Lookup(vchannel string) (interceptors.PKIndexTarget, bool, error) {
	ch := a.rec.Manager()
	// Read LastObserved before IndexOf so an observe position strictly past a
	// pending CreateIndex always comes with any Index that observe opened at it.
	lastObserved := ch.LastObserved()
	idx, err := ch.IndexOf(vchannel)
	if err != nil {
		return interceptors.PKIndexTarget{}, false, err
	}

	a.mu.Lock()
	if idx != nil {
		if drop, isDropped := a.dropped[vchannel]; isDropped && (drop.all || drop.indexID == idx.IndexID()) {
			// The append path saw DropIndex/DropCollection for this index, but
			// observe has not detached it yet. Treat it as absent and still
			// check pending below in case a newer CreateIndex is in flight.
			idx = nil
		} else {
			delete(a.pending, vchannel)
			delete(a.dropped, vchannel)
			a.mu.Unlock()
			return interceptors.PKIndexTarget{Decider: idx.Decider(), PKDataType: idx.PKDataType()}, true, nil
		}
	} else {
		delete(a.dropped, vchannel)
	}

	pendingTT, hasPending := a.pending[vchannel]
	if !hasPending {
		a.mu.Unlock()
		return interceptors.PKIndexTarget{}, false, nil
	}
	if lastObserved > pendingTT {
		delete(a.pending, vchannel)
		a.mu.Unlock()
		return interceptors.PKIndexTarget{}, false, nil
	}
	a.mu.Unlock()
	return interceptors.PKIndexTarget{}, false, &pendingEnableWaitError{
		ch:       ch,
		vchannel: vchannel,
		tt:       pendingTT,
	}
}

// BeforeCreateIndex reads the current vchannel write history before appending
// a PRIMARY_KEY CreateIndex message.
func (a *pkIndexWALAdapter) BeforeCreateIndex(vchannel string) streamingpb.VChannelWriteHistory {
	state, ok := a.rec.Manager().VChannelState(vchannel)
	if !ok {
		return streamingpb.VChannelWriteHistory_VCHANNEL_WRITE_HISTORY_UNKNOWN
	}
	return state.EverWritten
}

// OnCreateIndexAppended opens the primary key index immediately when the
// vchannel was never written and no earlier dropped index is still attached.
// Otherwise it marks the vchannel pending at tt so writes wait for observe.
func (a *pkIndexWALAdapter) OnCreateIndexAppended(
	ctx context.Context,
	vchannel string,
	collectionID, indexID int64,
	pkDataType schemapb.DataType,
	tt uint64,
	everWritten streamingpb.VChannelWriteHistory,
) {
	if everWritten != streamingpb.VChannelWriteHistory_VCHANNEL_WRITE_HISTORY_NEVER || pkDataType == schemapb.DataType_None {
		a.OnCreateIndexPending(vchannel, tt)
		return
	}
	ch := a.rec.Manager()
	// If a previously dropped index on this vchannel has not been detached by
	// observe yet, let observe detach it and open the new index.
	if existing, err := ch.IndexOf(vchannel); err == nil && existing != nil && existing.IndexID() != indexID {
		a.OnCreateIndexPending(vchannel, tt)
		return
	}
	if _, _, err := ch.OpenIndex(ctx, snpkindex.IndexSpec{
		VChannel:       vchannel,
		CollectionID:   collectionID,
		IndexID:        indexID,
		PKDataType:     pkDataType,
		EnableTimeTick: tt,
	}); err != nil {
		mlog.Error(ctx, "failed to open primary key index on CreateIndex append, marking WAL unavailable",
			mlog.FieldVChannel(vchannel), mlog.FieldCollectionID(collectionID), mlog.FieldIndexID(indexID), mlog.Err(err))
		if a.onFatal != nil {
			a.onFatal(merr.Wrap(err, "open primary key index on CreateIndex"))
		}
		return
	}
	a.mu.Lock()
	delete(a.pending, vchannel)
	delete(a.dropped, vchannel)
	a.mu.Unlock()
}

// OnCreateIndexPending marks vchannel as waiting for observe to decide at tt.
func (a *pkIndexWALAdapter) OnCreateIndexPending(vchannel string, tt uint64) {
	a.mu.Lock()
	if tt > a.pending[vchannel] {
		a.pending[vchannel] = tt
	}
	a.mu.Unlock()
}

// OnDropIndexAppended stops writes on vchannel from using the dropped index
// until observe detaches it. An empty indexIDs slice matches any index
// (drop-all or DropCollection).
func (a *pkIndexWALAdapter) OnDropIndexAppended(vchannel string, indexIDs []int64) {
	idx, err := a.rec.Manager().IndexOf(vchannel)
	a.mu.Lock()
	defer a.mu.Unlock()
	if len(indexIDs) == 0 {
		delete(a.pending, vchannel)
		if err == nil && idx != nil {
			a.dropped[vchannel] = droppedPKIndex{all: true}
		}
		return
	}
	delete(a.pending, vchannel)
	if err == nil && idx != nil && slices.Contains(indexIDs, idx.IndexID()) {
		a.dropped[vchannel] = droppedPKIndex{indexID: idx.IndexID()}
	}
}

// ReportCorrupted marks vchannel for local directory wipe at Close and marks
// the WAL unavailable so the next open downloads clean SSTs from the manifest.
func (a *pkIndexWALAdapter) ReportCorrupted(vchannel string, err error) {
	a.rec.ReportCorrupted(vchannel, err)
}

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
	"os"
	"strconv"
	"sync"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	pkroot "github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/pkindex/engine"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// defaultManifestReadConcurrency is the number of parallel manifest body
// reads when RecoveryParam.ManifestReadConcurrency is at or below 0.
const defaultManifestReadConcurrency = 64

// manifestLookupBatch is the number of refs in one GetRecoveryManifests
// call. The tests lower it.
var manifestLookupBatch = MaxRecoveryManifests

// BackfillScanner is the minimal read-only ordered WAL scanner interface used
// by backfill prewarm (satisfied directly by wal.Scanner without creating an
// import cycle between server/pkindex and server/wal).
type BackfillScanner interface {
	Chan() <-chan message.ImmutableMessage
	Error() error
	Close() error
}

// RecoveryParam is what the WAL recovery gives the recovery of the primary key index.
type RecoveryParam struct {
	// PChannelConfig goes to Manager.New as it is.
	PChannelConfig
	// Metas are the vchannels of the pchannel from the catalog, by vchannel.
	Metas map[string]*streamingpb.VChannelMeta
	// Sched runs the install tasks. Nil means the scheduler of the Manager.
	Sched nodescheduler.Scheduler
	// ManifestReadConcurrency bounds the parallel manifest body reads. A
	// value at or below 0 means defaultManifestReadConcurrency (64).
	ManifestReadConcurrency int
	// Tail returns the WAL tail as the recovery storage sees it now. The
	// observe calls it at every persisted TimeTick, under the lock of the
	// storage, and passes the snapshot to the index, which evaluates its
	// handover triggers with it. Nil means an unknown tail, which never
	// starts a handover by size.
	Tail func() WALTailSnapshot
	// OpenBackfillScanner opens an independent read-only ordered WAL scanner
	// scoped to vchannel starting at startFrom (via roWALAdaptorImpl.Read).
	OpenBackfillScanner func(ctx context.Context, vchannel string, startFrom message.MessageID) (BackfillScanner, error)
	// ApplyActivateOutcome updates VChannelView metadata on ActivatePKIndex
	// and triggers recoveryStorageImpl.notifyPersist() when dirty changed.
	ApplyActivateOutcome func(vchannel string, indexID int64, activateTT uint64, activateNow, deferredSecondary bool, failReason string)
	// MarkBackfillActivated transitions VChannelView metadata from BACKFILLING
	// to ACTIVE once the promoted backfilled Index commits its first
	// post-activation handover covering activateTT (and WALCheckpoint), and
	// persists the updated VChannelMeta before releasing ActivatePKIndex ACK.
	MarkBackfillActivated func(vchannel string, indexID int64, activateTT uint64)
	// OnBackfillActivationAborted releases any pending ActivatePKIndex ACK hold
	// when DropIndex or DropCollection drops a promoted backfilled Index before
	// its first post-activation handover completes.
	OnBackfillActivationAborted func(vchannel string, indexID int64)
}

// target is one indexed vchannel during the recovery.
type target struct {
	idx        *Index
	pkFieldID  int64
	pkDataType schemapb.DataType
}

// Recovery is the primary key index module of the WAL recovery of one
// pchannel. The recovery feeds it every persisted WAL message with
// ObserveMessage, from the global checkpoint to the recovery barrier and
// then the live messages through the same call; it calls Run once at the
// barrier, and Close in every case. One goroutine calls Run and Close, Close
// last. Close is idempotent; Run after Close fails.
type Recovery struct {
	mgr                         *Manager
	m                           *PChannelIndexManager
	sched                       nodescheduler.Scheduler
	tail                        func() WALTailSnapshot
	onFatal                     func(error)
	openBackfillScanner         func(ctx context.Context, vchannel string, startFrom message.MessageID) (BackfillScanner, error)
	applyActivateOutcome        func(vchannel string, indexID int64, activateTT uint64, activateNow, deferredSecondary bool, failReason string)
	markBackfillActivated       func(vchannel string, indexID int64, activateTT uint64)
	onBackfillActivationAborted func(vchannel string, indexID int64)
	logger                      *mlog.Logger

	prewarmWG sync.WaitGroup

	mu       sync.Mutex
	targets  map[string]*target // by vchannel
	pending  []*Index           // the indexes with a manifest, installed at Run
	err      error              // the first error of the replay before Run
	finished bool
	// stopped is set by an observe error after Run: the WAL is closing, or
	// the error went to OnFatal. The observe applies nothing after it and
	// does not move the observed time tick, see fail.
	stopped bool
	closed  bool
	// lastLiveMsgTT tracks the highest TimeTick delivered to observe() so
	// backfill prewarm Phase 1 handoff never misses an already-delivered DML
	// before its enclosing TimeTick barrier.
	lastLiveMsgTT uint64
	// prewarms tracks active or failed backfill prewarm sessions by vchannel.
	prewarms map[string]*backfillPrewarmSession
	// lastActivateOutcome stores the per-vchannel ActivatePKIndex decision
	// consumed immediately by recoveryStorageImpl.broadcastAckExtraLocked.
	lastActivateOutcome map[string]activateOutcome
	// wipe holds the vchannels whose local data is not trusted after a
	// corruption error. Close removes their local directories, so the next
	// open starts from the manifest.
	wipe    map[string]struct{}
	handles map[string]nodescheduler.TaskHandle
}

// Recover creates the primary key index of the pchannel, opens the index of
// every indexed collection in metas and reads the manifests. The handover
// driver does not run until Run. An error leaves nothing open and makes the
// WAL open fail.
func Recover(ctx context.Context, mgr *Manager, p RecoveryParam) (*Recovery, error) {
	m := mgr.New(p.PChannelConfig)
	if m.ctx.Err() != nil {
		// A stopped Manager returns a closed PChannelIndexManager.
		return nil, errClosed("pchannel " + p.PChannel.Name)
	}
	r := &Recovery{
		mgr:                         mgr,
		m:                           m,
		sched:                       p.Sched,
		tail:                        p.Tail,
		onFatal:                     p.OnFatal,
		openBackfillScanner:         p.OpenBackfillScanner,
		applyActivateOutcome:        p.ApplyActivateOutcome,
		markBackfillActivated:       p.MarkBackfillActivated,
		onBackfillActivationAborted: p.OnBackfillActivationAborted,
		logger:                      mlog.With(mlog.FieldModule("pkindex-recovery"), mlog.FieldPChannel(p.PChannel.Name), mlog.Int64("term", p.PChannel.Term)),
		targets:                     make(map[string]*target),
		prewarms:                    make(map[string]*backfillPrewarmSession),
		lastActivateOutcome:         make(map[string]activateOutcome),
		wipe:                        make(map[string]struct{}),
		handles:                     make(map[string]nodescheduler.TaskHandle),
	}
	if r.sched == nil {
		r.sched = mgr.cfg.Sched
	}
	if r.tail == nil {
		r.tail = func() WALTailSnapshot { return WALTailSnapshot{} }
	}
	if r.onFatal == nil {
		r.onFatal = func(err error) {
			r.logger.Error(context.TODO(), "primary key index recovery failed, no handler marks the WAL unavailable", mlog.Err(err))
		}
	}
	m.onActivationDurable = r.markBackfillActivated
	for vchannel, meta := range p.Metas {
		if meta.GetState() != streamingpb.VChannelState_VCHANNEL_STATE_NORMAL || meta.GetCollectionInfo() == nil {
			continue
		}
		pk := meta.GetCollectionInfo().GetPkIndex()
		if pk == nil {
			continue
		}
		if pk.GetState() == streamingpb.PKIndexVChannelState_PK_INDEX_VCHANNEL_STATE_BACKFILLING {
			// BACKFILLING restores only the 0-RAM WAL truncation pin and
			// cut_message_id anchor; no Pebble engine is opened until
			// StartBackfillPrewarm is explicitly invoked.
			var cutMsgID message.MessageID
			if rawID := pk.GetCutMessageId(); rawID != nil {
				var err error
				cutMsgID, err = message.UnmarshalMessageID(rawID)
				if err != nil {
					r.Close(ctx)
					return nil, merr.Wrapf(err, "unmarshal cut_message_id for backfilling vchannel %s", vchannel)
				}
			}
			r.m.SetBackfillPin(vchannel, BackfillPin{
				CollectionID:     meta.GetCollectionInfo().GetCollectionId(),
				IndexID:          pk.GetIndexId(),
				CutTimeTick:      pk.GetCheckpointTimeTick(),
				CutMessageID:     cutMsgID,
				ActivateTimeTick: pk.GetActivateTimeTick(),
			})
			continue
		}
		schemas := meta.GetCollectionInfo().GetSchemas()
		if len(schemas) == 0 {
			continue
		}
		// The last schema of the vchannel names the primary key field.
		if err := r.openIndex(ctx, vchannel, meta.GetCollectionInfo().GetCollectionId(), pk, schemas[len(schemas)-1].GetSchema()); err != nil {
			r.Close(ctx)
			return nil, err
		}
	}
	if err := r.lookupManifests(ctx, mgr.cfg.Committer, p.ManifestReadConcurrency); err != nil {
		r.Close(ctx)
		return nil, err
	}
	return r, nil
}

// openIndex opens the primary key index described by pk on vchannel.
func (r *Recovery) openIndex(ctx context.Context, vchannel string, collectionID int64, pk *streamingpb.PKIndexOfVChannel, schema *schemapb.CollectionSchema) error {
	pkField := typeutil.GetField(schema, pk.GetFieldId())
	if pkField == nil {
		var err error
		pkField, err = typeutil.GetPrimaryFieldSchema(schema)
		if err != nil {
			return err
		}
	}
	dt := pkField.GetDataType()
	if dt != schemapb.DataType_Int64 && dt != schemapb.DataType_VarChar {
		return merr.WrapErrServiceInternalMsg("primary key of collection %d has the unsupported data type %s", collectionID, dt)
	}
	ezID, err := parseCollectionEzID(schema.GetProperties())
	if err != nil {
		return merr.Wrapf(err, "parse encryption zone of collection %d", collectionID)
	}
	idx, _, err := r.m.OpenIndex(ctx, IndexSpec{
		VChannel:         vchannel,
		CollectionID:     collectionID,
		IndexID:          pk.GetIndexId(),
		EzID:             ezID,
		PKDataType:       dt,
		EnableTimeTick:   pk.GetCheckpointTimeTick(),
		ActivateTimeTick: pk.GetActivateTimeTick(),
	})
	if err != nil {
		return errors.Wrapf(err, "open the primary key index %d of vchannel %s", pk.GetIndexId(), vchannel)
	}
	r.targets[vchannel] = &target{idx: idx, pkFieldID: pkField.GetFieldID(), pkDataType: dt}
	return nil
}

// parseCollectionEzID extracts the optional collection encryption zone ID from
// schema properties. It fails closed on malformed, non-positive, or duplicate
// cipher.ezID entries so an encrypted collection cannot silently downgrade to
// plaintext.
func parseCollectionEzID(properties []*commonpb.KeyValuePair) (int64, error) {
	var (
		ezID  int64
		found bool
	)
	for _, prop := range properties {
		if prop.GetKey() != common.EncryptionEzIDKey {
			continue
		}
		if found {
			return 0, merr.WrapErrParameterInvalidMsg("duplicate %s property in collection schema", common.EncryptionEzIDKey)
		}
		parsed, err := strconv.ParseInt(prop.GetValue(), 10, 64)
		if err != nil || parsed <= 0 {
			return 0, merr.WrapErrParameterInvalidMsg("invalid %s property value %q in collection schema", common.EncryptionEzIDKey, prop.GetValue())
		}
		ezID = parsed
		found = true
	}
	return ezID, nil
}

// lookupManifests reads the manifests of the indexed vchannels. A vchannel
// without a manifest is ready at once; one with a manifest gets its view and
// waits for the install.
//
// A fenced or rejected lookup ends the WAL open. Every other error is
// retried until ctx, the context of the WAL open, ends.
func (r *Recovery) lookupManifests(ctx context.Context, committer Committer, concurrency int) error {
	if concurrency <= 0 {
		concurrency = defaultManifestReadConcurrency
	}
	opts := r.retryOptions()

	refs := make([]VChannelRef, 0, len(r.targets))
	for vchannel, t := range r.targets {
		refs = append(refs, VChannelRef{CollectionID: t.idx.CollectionID(), IndexID: t.idx.IndexID(), VChannel: vchannel})
	}
	found := make(map[string]RecoveryManifest)
	for start := 0; start < len(refs); start += manifestLookupBatch {
		batch := refs[start:min(start+manifestLookupBatch, len(refs))]
		if err := retry.Do(ctx, func() error {
			answers, err := committer.GetRecoveryManifests(ctx, batch)
			if err != nil {
				return unrecoverableIfFatal(err)
			}
			if len(answers) != len(batch) {
				// A retry gets the same answer: the service broke its contract.
				return retry.Unrecoverable(errors.Wrapf(ErrRejected, "%d answers for %d refs", len(answers), len(batch)))
			}
			for i, a := range answers {
				if a.Err != nil {
					return unrecoverableIfFatal(a.Err)
				}
				if a.Found {
					found[batch[i].VChannel] = a
				}
			}
			return nil
		}, opts...); err != nil {
			return errors.Wrap(err, "look up the manifests of the primary key index")
		}
	}

	if err := r.readManifests(ctx, committer, found, concurrency, opts); err != nil {
		return err
	}
	for vchannel, t := range r.targets {
		if _, ok := found[vchannel]; ok {
			r.pending = append(r.pending, t.idx)
			continue
		}
		// No manifest: clean any orphan SST links left in sst/ by an
		// interrupted first handover before marking the Index ready.
		if err := t.idx.sstStore.reconcileDir(ctx, &ManifestView{}); err != nil {
			return errors.Wrapf(err, "reconcile the sst dir of vchannel %s", vchannel)
		}
		t.idx.MarkReady(ctx)
	}
	r.logger.Info(ctx, "primary key index manifests read", mlog.Int("vchannels", len(r.targets)), mlog.Int("withManifest", len(found)))
	return nil
}

// readManifests reads the bodies of the found manifests in parallel, at most
// concurrency at a time, and records each view in its Index. The first
// failed read cancels the other reads: the whole Recover fails. It returns a
// fatal error of any read before the error of a canceled sibling.
func (r *Recovery) readManifests(ctx context.Context, committer Committer, found map[string]RecoveryManifest, concurrency int, opts []retry.Option) error {
	readCtx, cancelReads := context.WithCancel(ctx)
	defer cancelReads()
	pool := conc.NewPool[struct{}](concurrency)
	defer pool.Release()
	futures := make([]*conc.Future[struct{}], 0, len(found))
	for vchannel, a := range found {
		t := r.targets[vchannel]
		bodyKey, version := a.BodyKey, a.Version
		futures = append(futures, pool.Submit(func() (struct{}, error) {
			var view ManifestView
			if err := retry.Do(readCtx, func() error {
				v, err := committer.ReadManifest(readCtx, bodyKey)
				if err != nil {
					return unrecoverableIfFatal(err)
				}
				if v.Version != version {
					// The body at a key never changes, so a retry reads the same version.
					return retry.Unrecoverable(errors.Wrapf(ErrRejected, "manifest body %s has version %d, the pointer says %d", bodyKey, v.Version, version))
				}
				view = v
				return nil
			}, opts...); err != nil {
				cancelReads()
				return struct{}{}, errors.Wrapf(err, "read the manifest of vchannel %s", vchannel)
			}
			t.idx.setCommitted(view)
			// A backfilled index that activated before its first post-activation
			// handover must mount R_base before WAL replay so single-partition
			// Deletes and partition-scoped Upserts in (T_cut, T_activate) can
			// verify PKEntry.PartitionID against R_base via eng.MultiGet.
			if actTT := t.idx.ActivateTimeTick(); actTT > 0 && view.CheckpointTimeTick < actTT {
				if err := retry.Do(readCtx, func() error {
					err := t.idx.installBaseForBackfill(readCtx, view)
					if errors.Is(err, pkroot.ErrCorrupted) {
						r.markWipe(vchannel)
					}
					if err != nil {
						return unrecoverableIfFatal(err)
					}
					return nil
				}, opts...); err != nil {
					cancelReads()
					return struct{}{}, errors.Wrapf(err, "install base manifest of backfilled vchannel %s", vchannel)
				}
			}
			return struct{}{}, nil
		}))
	}
	first := conc.BlockOnAll(futures...)
	if first == nil {
		return nil
	}
	for _, f := range futures {
		if err := f.Err(); err != nil && IsFatal(err) {
			return err
		}
	}
	return first
}

// retryOptions returns the retry options of the recovery: no attempt limit,
// a backoff from BackoffBase up to MaxBackoff.
func (r *Recovery) retryOptions() []retry.Option {
	p := r.mgr.cfg.Params()
	return []retry.Option{retry.AttemptAlways(), retry.Sleep(p.BackoffBase), retry.MaxSleepTime(p.MaxBackoff)}
}

// unrecoverableIfFatal stops the retry on an error that a retry cannot fix.
func unrecoverableIfFatal(err error) error {
	if err != nil && IsFatal(err) {
		return retry.Unrecoverable(err)
	}
	return err
}

// markWipe marks vchannel for local directory removal at Close so the next
// open starts cold from the manifest. It stays active while Close drains
// in-flight install tasks, until Close consumes and clears r.wipe.
func (r *Recovery) markWipe(vchannel string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.wipe == nil {
		return
	}
	r.wipe[vchannel] = struct{}{}
}

// ReportCorrupted records a write-path ErrCorrupted on vchannel so Close wipes
// its local directory and marks the WAL unavailable for a clean cold reopen.
func (r *Recovery) ReportCorrupted(vchannel string, err error) {
	r.markWipe(vchannel)
	wrapped := errors.Wrapf(err, "read primary key index of vchannel %s", vchannel)
	r.logger.Error(context.TODO(), "primary key index read corrupted, the WAL becomes unavailable",
		mlog.FieldVChannel(vchannel), mlog.Err(err))
	metrics.StreamingNodePKIndexFatalTotal.WithLabelValues(paramtable.GetStringNodeID(), errorClassCorrupted).Inc()
	r.onFatal(wrapped)
}

// WaitUntilAll tells every open Index's Decider to wait until observe reaches
// tt (for example, when a CDC secondary promotes to primary so native writes
// wait for previously appended replicated writes to be observed).
func (r *Recovery) WaitUntilAll(tt uint64) {
	for _, idx := range r.m.list() {
		idx.Decider().WaitUntil(tt)
	}
}

// Run marks the recovery barrier. It submits the install of every open
// index with a manifest and starts the handover driver; ObserveMessage keeps
// applying the messages after it. It returns the first error of the replay
// before it, which makes the WAL open fail, and an error marked
// pkroot.ErrUnavailable after Close. A second Run does nothing.
func (r *Recovery) Run(ctx context.Context) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return errClosed("pchannel " + r.m.info.Name)
	}
	if r.err != nil {
		return r.err
	}
	if r.finished {
		return nil
	}
	r.finished = true
	backoffOpt := nodescheduler.WithBackoff(installBackoffConfig(r.mgr.cfg.Params()))
	installs := 0
	for _, idx := range r.pending {
		if t, ok := r.targets[idx.VChannel()]; !ok || t.idx != idx {
			// The replay dropped the collection.
			continue
		}
		installs++
		r.handles[idx.VChannel()] = r.sched.Submit(&installTask{
			idx:      idx,
			markWipe: r.markWipe,
			onFatal:  r.onFatal,
			logger:   r.logger,
		}, backoffOpt)
	}
	r.pending = nil
	r.m.Start()
	r.logger.Info(ctx, "primary key index recovery done", mlog.Int("indexes", len(r.targets)), mlog.Int("installs", installs))
	return nil
}

// Close releases everything Recover opened: it cancels the install tasks,
// waits for them, and closes the index of the pchannel. It then removes the
// local directory of every vchannel that a corruption error marked, see wipe.
// A second Close does nothing.
func (r *Recovery) Close(ctx context.Context) {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return
	}
	r.closed = true
	handles := r.handles
	r.handles = nil
	prewarms := r.prewarms
	r.prewarms = nil
	r.mu.Unlock()
	for _, sess := range prewarms {
		sess.cancel()
	}
	r.prewarmWG.Wait()
	for _, h := range handles {
		h.Cancel()
	}
	for _, h := range handles {
		_ = h.Wait(ctx)
	}
	r.m.Close()

	// Read wipe after install tasks finish so a corruption reported while
	// stopping is not lost.
	r.mu.Lock()
	wipe := r.wipe
	r.wipe = nil
	r.mu.Unlock()
	for vchannel := range wipe {
		dir := vchannelDir(r.mgr.cfg.Root, vchannel)
		if err := os.RemoveAll(dir); err != nil {
			r.logger.Warn(ctx, "failed to remove the local primary key index after a corruption error", mlog.FieldVChannel(vchannel), mlog.String("dir", dir), mlog.Err(err))
			continue
		}
		r.logger.Info(ctx, "removed the local primary key index after a corruption error, the next open starts from the manifest", mlog.FieldVChannel(vchannel))
	}
}

// The classes of an observe error, see fail and the pkindex_fatal_total metric.
const (
	errorClassCorrupted   = "corrupted"
	errorClassIO          = "io"
	errorClassClosed      = "closed"
	errorClassCanceled    = "canceled"
	errorClassUnavailable = "unavailable"
	errorClassOther       = "other"
)

// errorClass classifies an observe error by the markers of the pkindex
// packages, the most specific first.
func errorClass(err error) string {
	switch {
	case errors.Is(err, pkroot.ErrCorrupted):
		return errorClassCorrupted
	case errors.Is(err, engine.ErrClosed):
		return errorClassClosed
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return errorClassCanceled
	case errors.Is(err, pkroot.ErrIO):
		return errorClassIO
	case errors.Is(err, pkroot.ErrUnavailable):
		return errorClassUnavailable
	default:
		return errorClassOther
	}
}

// LastAcked returns the LastAcked of the index of the pchannel, see
// PChannelIndexManager.LastAcked.
func (r *Recovery) LastAcked() uint64 { return r.m.LastAcked() }

// BlocksTruncate reports whether truncating the physical WAL at
// (cpTimeTick, cpMsgID) would discard records still required by an active
// backfill pin or a promoted backfilled Index awaiting its first handover.
func (r *Recovery) BlocksTruncate(cpTimeTick uint64, cpMsgID message.MessageID) bool {
	return r.m.BlocksTruncate(cpTimeTick, cpMsgID)
}

// Manager returns the index of the pchannel. The WAL recovery puts it in the
// recovery snapshot for the write path, which uses it and does not own it.
func (r *Recovery) Manager() *PChannelIndexManager { return r.m }

// SetOpenBackfillScanner installs or replaces the independent read-only WAL
// scanner opener used by StartBackfillPrewarm. Called when FrozenSnapshot.Recover
// applies WAL-open options to a pre-staged RecoveryStorage whose pkindex module
// was already initialized during Stage.
func (r *Recovery) SetOpenBackfillScanner(opener func(ctx context.Context, vchannel string, startFrom message.MessageID) (BackfillScanner, error)) {
	r.mu.Lock()
	r.openBackfillScanner = opener
	r.mu.Unlock()
}

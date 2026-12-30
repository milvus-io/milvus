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

package snapshot

import (
	"context"
	"fmt"
	"math"
	"path"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/errors"
	"golang.org/x/sync/singleflight"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/metastore"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	snapshotio "github.com/milvus-io/milvus/pkg/v3/snapshotio/format"
	"github.com/milvus-io/milvus/pkg/v3/util/lock"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// snapshotPayloadCatalog is the optional MetaKV capability implemented by
// kv/datacoord.Catalog. Legacy or mock catalogs that do not implement it
// automatically use the standard object-storage route.
type snapshotPayloadCatalog interface {
	ReplaceSnapshotCAS(ctx context.Context, legacy, retiring, pending, committed *datapb.SnapshotInfo, payload []byte) error
	LoadSnapshot(ctx context.Context, collectionID, snapshotID int64) (*datapb.SnapshotInfo, bool, error)
	SaveSnapshotIfNotExists(ctx context.Context, snapshot *datapb.SnapshotInfo) error
	SaveSnapshotWithPayload(ctx context.Context, snapshot *datapb.SnapshotInfo, payload []byte) error
	SaveSnapshotCAS(ctx context.Context, expected, updated *datapb.SnapshotInfo) error
	LoadSnapshotPayload(ctx context.Context, collectionID, snapshotID int64) ([]byte, bool, error)
	WalkSnapshotPayloads(ctx context.Context, after string, fn func(collectionID, snapshotID int64, value []byte) error) (string, error)
	SnapshotPayloadKeyBytes(collectionID, snapshotID int64) int
	DropSnapshotCAS(ctx context.Context, expected *datapb.SnapshotInfo) error
	DropSnapshotWithPayloadCAS(ctx context.Context, expected *datapb.SnapshotInfo) error
	DropSnapshotPayload(ctx context.Context, collectionID, snapshotID int64) error
}

const (
	materializeOpTimeout      = 10 * time.Minute
	metaKVReconcileTimeout    = 10 * time.Second
	maxMetaKVSnapshotTxnBytes = 1024 * 1024 // 1 MiB ceiling, safely below etcd's 1.5 MiB default max-request-bytes
	metaKVSnapshotTxnFraming  = 4 * 1024    // Conservative allowance for protobuf transaction and RPC framing.
)

var payloadWalkMinTimeout = 30 * time.Second

type snapshotKey struct {
	collectionID int64
	snapshotID   int64
}

// materializeGate coordinates concurrent S3 copy publication and DropSnapshot
// for a single MetaKV snapshot without holding the per-snapshot pinLock across
// S3 I/O. Lock ordering: DropSnapshot acquires pinLock -> gateMu (non-blocking)
// -> releases both -> waits on done. EnsureS3Location releases gateMu before
// acquiring the pin lock to persist intent, then releases it before S3 I/O.
type materializeGate struct {
	dropping bool
	cancel   context.CancelFunc
	done     chan struct{}
}

// hybridSnapshotStore routes snapshot persistence between MetaKV (for bounded
// small snapshots) and object storage so SnapshotMeta stays storage-agnostic.
// A MetaKV snapshot keeps MetaKV as its fixed authoritative backend for its
// entire lifetime; EnsureS3Location publishes a read-only S3 copy on demand.
type hybridSnapshotStore struct {
	catalog        metastore.GenericCatalog
	payloadCatalog snapshotPayloadCatalog
	cm             storage.ChunkManager
	reader         *snapshotstorage.SnapshotReader
	writer         *snapshotstorage.SnapshotWriter

	materializeGroup singleflight.Group
	scanned          atomic.Bool
	scanAfter        string // last payload key processed by the RefIndex loader

	orphanMu       sync.Mutex
	pendingOrphans []snapshotKey

	// SnapshotMeta holds this lock across save, adoption, drop and GC for one ID.
	opLocks *lock.KeyLock[int64]

	gateMu sync.Mutex
	gates  map[int64]*materializeGate

	budgetMu sync.Mutex
	charged  map[int64]int64
	used     int64

	refScanMu sync.Mutex
	refScans  map[int64]*objectRefScanProgress
}

// objectRefScanBatchSize bounds how many external Avro manifests are read per
// batch during RefIndex recovery so large snapshots retain verified progress
// across per-tick timeouts instead of restarting from manifest 0.
var objectRefScanBatchSize = 64

type objectRefScanProgress struct {
	mu           sync.Mutex
	location     string
	data         *snapshotstorage.SnapshotData
	hasInventory bool
	// After a deterministic failure keep only a hint, never the old owners.
	// A fresh metadata read decides whether the same batch still needs probing.
	probeStart       int
	probePaths       []string
	nextIdx          int
	batchSize        int
	owners           typeutil.UniqueSet
	avroSeen         typeutil.UniqueSet
	inlineSeen       typeutil.UniqueSet
	manifestBindings map[int64]string
}

func newHybridSnapshotStore(catalog metastore.GenericCatalog, cm storage.ChunkManager, reader *snapshotstorage.SnapshotReader, writer *snapshotstorage.SnapshotWriter) *hybridSnapshotStore {
	payloadCatalog, _ := catalog.(snapshotPayloadCatalog)
	return &hybridSnapshotStore{
		catalog:        catalog,
		payloadCatalog: payloadCatalog,
		cm:             cm,
		reader:         reader,
		writer:         writer,
		opLocks:        lock.NewKeyLock[int64](),
		gates:          make(map[int64]*materializeGate),
		charged:        make(map[int64]int64),
		refScans:       make(map[int64]*objectRefScanProgress),
	}
}

func (s *hybridSnapshotStore) clearRefScan(snapshotID int64) {
	if snapshotID <= 0 {
		return
	}
	s.refScanMu.Lock()
	delete(s.refScans, snapshotID)
	s.refScanMu.Unlock()
}

func (s *hybridSnapshotStore) clearRefScanIfLocation(snapshotID int64, location string) {
	if snapshotID <= 0 {
		return
	}
	s.refScanMu.Lock()
	if existing, ok := s.refScans[snapshotID]; ok && existing.location == location {
		delete(s.refScans, snapshotID)
	}
	s.refScanMu.Unlock()
}

func (s *hybridSnapshotStore) beginMaterializeGate(ctx context.Context, snapshotID int64) (context.Context, bool) {
	s.gateMu.Lock()
	defer s.gateMu.Unlock()
	gate, ok := s.gates[snapshotID]
	if !ok {
		gate = &materializeGate{}
		s.gates[snapshotID] = gate
	}
	if gate.dropping {
		return nil, false
	}
	opCtx, cancel := context.WithTimeout(ctx, materializeOpTimeout) //nolint:gosec // G118: ownership transfers to gate.cancel; endMaterializeGate invokes it.
	gate.cancel = cancel
	gate.done = make(chan struct{})
	return opCtx, true
}

func (s *hybridSnapshotStore) endMaterializeGate(snapshotID int64) {
	s.gateMu.Lock()
	defer s.gateMu.Unlock()
	gate, ok := s.gates[snapshotID]
	if !ok {
		return
	}
	if gate.done != nil {
		gate.cancel()
		close(gate.done)
		gate.cancel, gate.done = nil, nil
	}
	if !gate.dropping {
		delete(s.gates, snapshotID)
	}
}

// beginDropGate marks snapshotID as dropping so no new materialization can
// start. Non-blocking; safe to call while holding pinLock.
func (s *hybridSnapshotStore) beginDropGate(snapshotID int64) (context.CancelFunc, <-chan struct{}) {
	s.gateMu.Lock()
	defer s.gateMu.Unlock()
	gate, ok := s.gates[snapshotID]
	if !ok {
		gate = &materializeGate{}
		s.gates[snapshotID] = gate
	}
	gate.dropping = true
	return gate.cancel, gate.done
}

func (s *hybridSnapshotStore) finishDropGate(snapshotID int64, dropped bool) {
	s.gateMu.Lock()
	defer s.gateMu.Unlock()
	gate, ok := s.gates[snapshotID]
	if !ok {
		return
	}
	gate.dropping = dropped
	if gate.done == nil {
		delete(s.gates, snapshotID)
	}
}

// cancelAndCheckMaterializing installs a persistent drop gate for a DELETING
// snapshot so no new materialization can start while GC cleans S3 and MetaKV,
// cancels any in-flight writer, and reports whether that writer is still active.
// The gate is released by finishDropGate(snapshotID, true) once MetaKV deletion succeeds.
func (s *hybridSnapshotStore) cancelAndCheckMaterializing(snapshotID int64) bool {
	cancel, done := s.beginDropGate(snapshotID)
	if cancel != nil {
		cancel()
	}
	return done != nil
}

func (s *hybridSnapshotStore) restoreBudget(infos []*datapb.SnapshotInfo) {
	s.budgetMu.Lock()
	defer s.budgetMu.Unlock()
	for _, info := range infos {
		if info.GetStorageMode() != datapb.SnapshotStorageMode_SnapshotStorageModeMetaKV {
			continue
		}
		n := info.GetMetakvPayloadBytes()
		if n <= 0 {
			continue
		}
		if _, exists := s.charged[info.GetId()]; exists {
			continue
		}
		s.charged[info.GetId()] = n
		s.used += n
	}
}

func (s *hybridSnapshotStore) reserve(id, n int64) bool {
	s.budgetMu.Lock()
	defer s.budgetMu.Unlock()
	if n < 0 {
		return false
	}
	limit := paramtable.Get().DataCoordCfg.SnapshotSmallSnapshotMaxTotalBytes.GetAsInt64()
	if old, exists := s.charged[id]; exists {
		if n <= old {
			// Retain the larger pending reservation until the write or catalog
			// readback confirms which candidate actually committed.
			return true
		}
		delta := n - old
		if delta > math.MaxInt64-s.used || (limit > 0 && (s.used > limit || delta > limit-s.used)) {
			return false
		}
		s.used += delta
		s.charged[id] = n
		return true
	}
	if n > math.MaxInt64-s.used || (limit > 0 && (s.used > limit || n > limit-s.used)) {
		return false
	}
	s.charged[id] = n
	s.used += n
	return true
}

func (s *hybridSnapshotStore) release(id int64) {
	s.budgetMu.Lock()
	defer s.budgetMu.Unlock()
	if n, ok := s.charged[id]; ok {
		s.used -= n
		delete(s.charged, id)
	}
}

func (s *hybridSnapshotStore) setChargedExact(id, n int64) {
	if n < 0 {
		return
	}
	s.budgetMu.Lock()
	defer s.budgetMu.Unlock()
	if old, ok := s.charged[id]; ok {
		s.used -= old
	}
	if n == 0 {
		delete(s.charged, id)
		return
	}
	s.charged[id] = n
	s.used += n
}

// adoptCommittedFromCatalog checks whether snapshotID is already COMMITTED in
// the durable catalog (from an earlier timed-out attempt on the same stable
// snapshotID). When committed, it populates data.SegmentIDs/BuildIDs from the
// persisted snapshot content and calibrates MetaKV budget to the persisted byte
// count so retry callers never attach a different attempt's references or budget.
func (s *hybridSnapshotStore) adoptCommittedFromCatalog(
	ctx context.Context,
	collectionID, snapshotID int64,
	data *snapshotstorage.SnapshotData, replacement *snapshotReplacement,
) (persisted *datapb.SnapshotInfo, exists, adopted, refsLoaded bool, err error) {
	if s.payloadCatalog == nil || snapshotID <= 0 {
		return nil, false, false, false, nil
	}
	reconcileCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), metaKVReconcileTimeout)
	defer cancel()
	persisted, exists, readErr := s.payloadCatalog.LoadSnapshot(reconcileCtx, collectionID, snapshotID)
	if readErr != nil {
		return nil, false, false, false, readErr
	}
	if !exists || persisted.GetState() != datapb.SnapshotState_SnapshotStateCommitted {
		return persisted, exists, false, false, nil
	}
	if replacement != nil {
		old, found, err := s.payloadCatalog.LoadSnapshot(reconcileCtx, collectionID, replacement.legacy.GetId())
		if err != nil {
			return persisted, true, false, false, err
		}
		if !found || old.GetState() != datapb.SnapshotState_SnapshotStateDeleting || !persisted.GetReplicable() || persisted.GetName() != replacement.legacy.GetName() {
			return persisted, true, false, false, merr.WrapErrDataIntegrityMsg("snapshot %d did not supersede generation %d", snapshotID, replacement.legacy.GetId())
		}
		replacement.retiring = old
	}
	if persisted.GetStorageMode() == datapb.SnapshotStorageMode_SnapshotStorageModeMetaKV {
		refData, refErr := s.loadRefMetadata(reconcileCtx, persisted)
		if refErr != nil {
			return persisted, true, false, false, merr.Wrap(refErr, "failed to load reconciled snapshot payload")
		}
		data.GCReferences = refData.GCReferences
		data.SegmentIDs, data.BuildIDs, data.GCSegmentIDs, data.StorageManifests = refData.SegmentIDs, refData.BuildIDs, refData.GCSegmentIDs, refData.StorageManifests
		s.setChargedExact(snapshotID, persisted.GetMetakvPayloadBytes())
		return persisted, true, true, true, nil
	}
	refsLoaded = true
	if persisted.GetS3Location() != "" {
		refData, refErr := s.readObjectSnapshotReferences(reconcileCtx, persisted)
		if refErr != nil {
			// The snapshot is durably committed in catalog; if reading all
			// manifests exceeds the reconcile deadline or hits a transient S3
			// error, adopt it with an unloaded RefIndex (fail-closed collection
			// GC block) and let refIndexLoaderLoop recover precise refs.
			mlog.Warn(ctx, "failed to load reconciled object snapshot references, deferring to background RefIndex loader",
				mlog.FieldCollectionID(collectionID),
				mlog.Int64("snapshotID", snapshotID),
				mlog.Err(refErr))
			refsLoaded = false
		} else {
			data.GCReferences = refData.GCReferences
			data.SegmentIDs = refData.SegmentIDs
			data.BuildIDs = refData.BuildIDs
			data.StorageManifests = refData.StorageManifests
			data.GCSegmentIDs = refData.GCSegmentIDs
		}
	}
	s.release(snapshotID)
	return persisted, true, true, refsLoaded, nil
}

type snapshotReplacement struct {
	legacy, retiring *datapb.SnapshotInfo
}

// commit is the only point that may retire a previous generation. A failed
// object-store prepare must leave the old name and every pin intact.
func (s *hybridSnapshotStore) commit(ctx context.Context, pending, committed *datapb.SnapshotInfo, payload []byte, replacement *snapshotReplacement) error {
	if replacement != nil {
		if s.payloadCatalog == nil {
			return s.catalog.UpdateAtomic(ctx, metastore.SaveSnapshot(replacement.retiring), metastore.SaveSnapshot(committed))
		}
		return s.payloadCatalog.ReplaceSnapshotCAS(ctx, replacement.legacy, replacement.retiring, pending, committed, payload)
	}
	if pending == nil {
		return s.payloadCatalog.SaveSnapshotWithPayload(ctx, committed, payload)
	}
	if s.payloadCatalog != nil {
		return s.payloadCatalog.SaveSnapshotCAS(ctx, pending, committed)
	}
	return s.catalog.Update(ctx, metastore.SaveSnapshot(committed))
}

// Save persists the candidate and replaces its reference IDs when a prior
// commit won. An ambiguous error requires protection until the next retry.
// The caller holds opLocks through publication of the committed references.
func (s *hybridSnapshotStore) Save(ctx context.Context, data *snapshotstorage.SnapshotData, replacement *snapshotReplacement) (committed *datapb.SnapshotInfo, refsLoaded, ambiguous bool, err error) {
	ctx = snapshotstorage.WithInlineV3VerifyCache(ctx)
	cfg := &paramtable.Get().DataCoordCfg
	if s.payloadCatalog != nil && cfg.SnapshotEnableSmallSnapshotOptimize.GetAsBool() {
		maxBytes := cfg.SnapshotSmallSnapshotMaxBytes.GetAsInt64()
		if maxBytes > maxMetaKVSnapshotTxnBytes {
			maxBytes = maxMetaKVSnapshotTxnBytes
		}
		prepared := *data
		prepared.SnapshotInfo = cloneSnapshotInfo(data.SnapshotInfo)
		prepared.SnapshotInfo.State = datapb.SnapshotState_SnapshotStateCommitted

		payload, fits, err := s.writer.PrepareSnapshotPayload(ctx, &prepared, maxBytes)
		if err != nil {
			return nil, false, false, err
		}
		if fits {
			encoded, err := proto.Marshal(payload)
			if err != nil {
				return nil, false, false, merr.Wrap(err, "encode inline snapshot payload")
			}
			info := cloneSnapshotInfo(data.SnapshotInfo)
			info.State = datapb.SnapshotState_SnapshotStateCommitted
			info.StorageMode = datapb.SnapshotStorageMode_SnapshotStorageModeMetaKV
			info.MetakvPayloadBytes = int64(len(encoded))
			info.S3Materialized = false
			info.PendingStartTime = 0
			info.S3Location = ""

			keyBytes := s.payloadCatalog.SnapshotPayloadKeyBytes(info.GetCollectionId(), info.GetId())
			txnBytes := int64(proto.Size(info)) + int64(len(encoded)) + int64(keyBytes) + metaKVSnapshotTxnFraming
			if replacement != nil {
				// Count the legacy compare and put. SnapshotPayloadKeyBytes
				// conservatively includes one extra payload key.
				old := replacement.legacy
				txnBytes += int64(proto.Size(old) + proto.Size(replacement.retiring) + s.payloadCatalog.SnapshotPayloadKeyBytes(old.GetCollectionId(), old.GetId()))
			}
			if txnBytes <= maxMetaKVSnapshotTxnBytes && s.reserve(info.GetId(), int64(len(encoded))) {
				if err := s.commit(ctx, nil, info, encoded, replacement); err != nil {
					persisted, exists, adopted, loaded, recErr := s.adoptCommittedFromCatalog(ctx, info.GetCollectionId(), info.GetId(), data, replacement)
					if adopted {
						return persisted, loaded, false, nil
					}
					if recErr == nil && exists && persisted.GetState() == datapb.SnapshotState_SnapshotStatePending {
						// An earlier attempt already persisted an ObjectStorage PENDING
						// record for this snapshotID; release MetaKV budget and fall
						// through to complete the 2PC flow idempotently.
						s.release(info.GetId())
					} else {
						if recErr == nil && !exists && errors.Is(err, predicates.ErrNotMet) {
							s.release(info.GetId())
						} else {
							// Timeout, cancellation, or transport failures leave the
							// Raft proposal outcome unknown even if an immediate read
							// observed !exists; keep budget and GC/compaction protection
							// until a retry on the same snapshotID converges under CAS.
							ambiguous = true
						}
						if recErr != nil && exists {
							return nil, false, ambiguous, recErr
						}
						return nil, false, ambiguous, merr.Wrap(err, "failed to save small snapshot to MetaKV")
					}
				} else {
					s.setChargedExact(info.GetId(), int64(len(encoded)))
					return info, true, false, nil
				}
			}
		}
	}

	// Standard object-storage 2PC flow.
	info := data.SnapshotInfo
	info.State = datapb.SnapshotState_SnapshotStatePending
	info.StorageMode = datapb.SnapshotStorageMode_SnapshotStorageModeObjectStorage
	info.MetakvPayloadBytes = 0
	info.S3Materialized = false
	info.PendingStartTime = time.Now().UnixMilli()
	pendingRecord := cloneSnapshotInfo(info)

	// Phase 1 (Prepare): use KeyNotExist CAS when supported so a retry that fell
	// back from MetaKV to object storage can never overwrite a committed MetaKV
	// snapshot on the same snapshotID.
	var phase1Err error
	if s.payloadCatalog != nil {
		phase1Err = s.payloadCatalog.SaveSnapshotIfNotExists(ctx, info)
	} else {
		phase1Err = s.catalog.Update(ctx, metastore.SaveSnapshot(info))
	}
	if phase1Err != nil {
		persisted, exists, adopted, loaded, recErr := s.adoptCommittedFromCatalog(ctx, info.GetCollectionId(), info.GetId(), data, replacement)
		if adopted {
			return persisted, loaded, false, nil
		}
		if recErr != nil && exists {
			return nil, false, false, recErr
		}
		if recErr != nil || !exists || persisted.GetState() != datapb.SnapshotState_SnapshotStatePending {
			mlog.Error(ctx, "failed to save pending snapshot to catalog", mlog.Err(phase1Err))
			return nil, false, false, merr.Wrap(phase1Err, "failed to save pending snapshot to catalog")
		}
		// Fence a delayed Phase 2 before overwriting deterministic S3 keys.
		// Only one of the original commit and this refresh can match persisted.
		refreshed := cloneSnapshotInfo(persisted)
		refreshed.PendingStartTime = max(time.Now().UnixMilli(), persisted.GetPendingStartTime()+1)
		if err := s.payloadCatalog.SaveSnapshotCAS(ctx, persisted, refreshed); err != nil {
			if errors.Is(err, predicates.ErrNotMet) {
				winner, _, adopted, loaded, readErr := s.adoptCommittedFromCatalog(ctx, info.GetCollectionId(), info.GetId(), data, replacement)
				if readErr != nil {
					return nil, false, false, readErr
				}
				if adopted {
					return winner, loaded, false, nil
				}
			}
			return nil, false, false, merr.Wrap(err, "failed to refresh pending snapshot")
		}
		pendingRecord = refreshed
		data.SnapshotInfo = cloneSnapshotInfo(refreshed)
	}
	s.release(info.GetId())

	metadataFilePath, err := s.writer.Save(ctx, data)
	if err != nil {
		mlog.Error(ctx, "failed to save snapshot to S3, pending record left for GC cleanup", mlog.Err(err))
		return nil, false, false, merr.Wrap(err, "failed to save snapshot to S3")
	}
	committed = cloneSnapshotInfo(pendingRecord)
	committed.S3Location = metadataFilePath
	committed.State = datapb.SnapshotState_SnapshotStateCommitted

	// Phase 2 (Commit): use ValueEqual CAS from PENDING -> COMMITTED when
	// supported so a delayed commit can never resurrect a PENDING record that
	// GC has already transitioned to DELETING.
	phase2Err := s.commit(ctx, pendingRecord, committed, nil, replacement)
	if phase2Err != nil {
		persisted, exists, adopted, loaded, recErr := s.adoptCommittedFromCatalog(ctx, committed.GetCollectionId(), committed.GetId(), data, replacement)
		if adopted {
			return persisted, loaded, false, nil
		}
		ambiguous = recErr != nil || (exists && persisted.GetState() == datapb.SnapshotState_SnapshotStatePending && !errors.Is(phase2Err, predicates.ErrNotMet))
		if recErr != nil && exists {
			return nil, false, ambiguous, recErr
		}
		mlog.Error(ctx, "failed to update snapshot to committed state, pending record left for GC cleanup", mlog.Err(phase2Err))
		return nil, false, ambiguous, merr.Wrap(phase2Err, "failed to update snapshot to committed state")
	}
	return committed, true, false, nil
}

func decodeSnapshotPayload(info *datapb.SnapshotInfo, encoded []byte) (*datapb.SnapshotMetaKVPayload, error) {
	if info.GetMetakvPayloadBytes() > 0 && int64(len(encoded)) != info.GetMetakvPayloadBytes() {
		return nil, merr.WrapErrDataIntegrityMsg("inline snapshot payload size disagrees with catalog")
	}
	payload := &datapb.SnapshotMetaKVPayload{}
	if err := proto.Unmarshal(encoded, payload); err != nil {
		return nil, merr.WrapErrDataIntegrityMsg("invalid inline snapshot payload encoding")
	}
	if v := payload.GetFormatVersion(); v < int32(snapshotio.SelfDescribingManifestVersion) || v > int32(snapshotstorage.SnapshotFormatVersion) {
		return nil, merr.WrapErrDataIntegrityMsg("unsupported inline snapshot payload format")
	}
	return payload, nil
}

func (s *hybridSnapshotStore) loadPayload(ctx context.Context, info *datapb.SnapshotInfo) (*datapb.SnapshotMetaKVPayload, error) {
	if s.payloadCatalog == nil {
		return nil, merr.WrapErrServiceNotReadyMsg("snapshot MetaKV payload store is unavailable")
	}
	encoded, exists, err := s.payloadCatalog.LoadSnapshotPayload(ctx, info.GetCollectionId(), info.GetId())
	if err != nil {
		return nil, err
	}
	if !exists {
		return nil, merr.WrapErrDataIntegrityMsg("committed inline snapshot payload is missing for snapshot %d", info.GetId())
	}
	return decodeSnapshotPayload(info, encoded)
}

func snapshotPayloadReferences(info *datapb.SnapshotInfo, payload *datapb.SnapshotMetaKVPayload) (*snapshotstorage.SnapshotData, error) {
	metadata, err := snapshotio.ParseSnapshotMetadata(payload.GetMetadataJson())
	if err != nil {
		return nil, err
	}
	if metadata.GetFormatVersion() != payload.GetFormatVersion() {
		return nil, merr.WrapErrDataIntegrityMsg("inline snapshot metadata format version disagrees with payload")
	}
	if metadata.GetSnapshotInfo().GetId() != info.GetId() || metadata.GetSnapshotInfo().GetCollectionId() != info.GetCollectionId() {
		return nil, merr.WrapErrDataIntegrityMsg("inline snapshot content identity disagrees with catalog")
	}
	if !slices.Equal(metadata.GetSegmentIds(), payload.GetSegmentIds()) || !slices.Equal(metadata.GetBuildIds(), payload.GetBuildIds()) {
		return nil, merr.WrapErrDataIntegrityMsg("inline snapshot reference IDs disagree with metadata")
	}
	return &snapshotstorage.SnapshotData{SegmentIDs: payload.GetSegmentIds(), BuildIDs: payload.GetBuildIds(), StorageManifests: metadata.GetStoragev2ManifestList()}, nil
}

func (s *hybridSnapshotStore) readMetaKVPayload(
	ctx context.Context,
	info *datapb.SnapshotInfo,
	payload *datapb.SnapshotMetaKVPayload,
	includeSegments bool,
) (*snapshotstorage.SnapshotData, error) {
	data, err := s.reader.ReadSnapshotFromPayload(ctx, payload, includeSegments)
	if err != nil {
		return nil, err
	}
	if data.SnapshotInfo.GetId() != info.GetId() || data.SnapshotInfo.GetCollectionId() != info.GetCollectionId() {
		return nil, merr.WrapErrDataIntegrityMsg("inline snapshot content identity disagrees with catalog")
	}
	return data, nil
}

func (s *hybridSnapshotStore) Load(ctx context.Context, info *datapb.SnapshotInfo, includeSegments bool) (*snapshotstorage.SnapshotData, error) {
	if info == nil {
		return nil, merr.WrapErrDataIntegrityMsg("snapshot info cannot be nil")
	}
	if info.GetStorageMode() == datapb.SnapshotStorageMode_SnapshotStorageModeObjectStorage {
		return s.reader.ReadSnapshot(ctx, info.GetS3Location(), includeSegments)
	}
	payload, err := s.loadPayload(ctx, info)
	if err != nil {
		return nil, err
	}
	return s.readMetaKVPayload(ctx, info, payload, includeSegments)
}

func (s *hybridSnapshotStore) cleanupOrphanPayloads(ctx context.Context, timeout time.Duration, orphans []snapshotKey) []snapshotKey {
	var remaining []snapshotKey
	for _, orphan := range orphans {
		// A concurrent save may still be publishing this ID. Retry on the
		// next tick instead of blocking the RefIndex loader on storage I/O.
		if !s.opLocks.TryLock(orphan.snapshotID) {
			remaining = append(remaining, orphan)
			continue
		}
		cleanupCtx, cancel := context.WithTimeout(ctx, timeout)
		info, exists, err := s.payloadCatalog.LoadSnapshot(cleanupCtx, orphan.collectionID, orphan.snapshotID)
		if err == nil && (!exists || info.GetStorageMode() != datapb.SnapshotStorageMode_SnapshotStorageModeMetaKV) {
			err = s.payloadCatalog.DropSnapshotPayload(cleanupCtx, orphan.collectionID, orphan.snapshotID)
		}
		cancel()
		s.opLocks.Unlock(orphan.snapshotID)
		if err != nil {
			remaining = append(remaining, orphan)
			mlog.Warn(ctx, "failed to clean up orphan snapshot payload",
				mlog.Int64("collectionID", orphan.collectionID),
				mlog.Int64("snapshotID", orphan.snapshotID),
				mlog.Err(err))
		}
	}
	return remaining
}

func (s *hybridSnapshotStore) RetryPendingOrphanCleanup(ctx context.Context) {
	s.orphanMu.Lock()
	if len(s.pendingOrphans) == 0 {
		s.orphanMu.Unlock()
		return
	}
	orphans := s.pendingOrphans
	s.pendingOrphans = nil
	s.orphanMu.Unlock()

	timeout := paramtable.Get().DataCoordCfg.SnapshotRefIndexLoadTimeout.GetAsDurationByParse()
	if remaining := s.cleanupOrphanPayloads(ctx, timeout, orphans); len(remaining) > 0 {
		s.orphanMu.Lock()
		s.pendingOrphans = append(s.pendingOrphans, remaining...)
		s.orphanMu.Unlock()
	}
}

func (s *hybridSnapshotStore) LoadMetadataBatch(ctx context.Context, infos []*datapb.SnapshotInfo, isLive func(snapshotKey) bool, onEach func(snapshotID int64, data *snapshotstorage.SnapshotData, err error)) []*objectRefScanProgress {
	var scans []*objectRefScanProgress
	pendingMetaKV := make(map[snapshotKey]*datapb.SnapshotInfo)
	for _, info := range infos {
		if info.GetStorageMode() == datapb.SnapshotStorageMode_SnapshotStorageModeMetaKV {
			pendingMetaKV[snapshotKey{info.GetCollectionId(), info.GetId()}] = info
		}
	}

	timeout := paramtable.Get().DataCoordCfg.SnapshotRefIndexLoadTimeout.GetAsDurationByParse()
	var scanErr error
	walkTimedOut := false
	if s.payloadCatalog != nil && !s.scanned.Load() {
		walkTimeout := timeout
		if walkTimeout < payloadWalkMinTimeout {
			walkTimeout = payloadWalkMinTimeout
		}
		walkCtx, cancel := context.WithTimeout(ctx, walkTimeout)
		var orphans []snapshotKey
		s.scanAfter, scanErr = s.payloadCatalog.WalkSnapshotPayloads(walkCtx, s.scanAfter, func(collectionID, snapshotID int64, value []byte) error {
			key := snapshotKey{collectionID, snapshotID}
			info, ok := pendingMetaKV[key]
			if !ok {
				if !isLive(key) {
					orphans = append(orphans, key)
				}
				return nil
			}
			delete(pendingMetaKV, key)
			payload, err := decodeSnapshotPayload(info, value)
			var data *snapshotstorage.SnapshotData
			if err == nil {
				data, err = s.extractMetaKVReferences(walkCtx, info, payload)
			}
			onEach(info.GetId(), data, err)
			return nil
		})
		walkTimedOut = scanErr != nil && ctx.Err() == nil && (walkCtx.Err() != nil || errors.Is(scanErr, context.DeadlineExceeded))
		cancel()

		// Keep candidates from every completed page, including partial scans.
		// A subsequent loader tick resumes after scanAfter even if every live
		// RefIndex was already resolved by the per-key fallback.
		if scanErr == nil {
			orphans = s.cleanupOrphanPayloads(ctx, timeout, orphans)
		} else {
			mlog.Warn(ctx, "snapshot payload walk interrupted, will resume on next tick",
				mlog.Int("remaining", len(pendingMetaKV)), mlog.Err(scanErr))
		}
		if len(orphans) > 0 {
			s.orphanMu.Lock()
			s.pendingOrphans = append(s.pendingOrphans, orphans...)
			s.orphanMu.Unlock()
		}
		s.scanned.Store(scanErr == nil)
	}

	for _, info := range infos {
		if info.GetStorageMode() == datapb.SnapshotStorageMode_SnapshotStorageModeMetaKV {
			key := snapshotKey{info.GetCollectionId(), info.GetId()}
			if _, stillPending := pendingMetaKV[key]; !stillPending {
				continue
			}
			if scanErr != nil && !walkTimedOut {
				onEach(info.GetId(), nil, scanErr)
				continue
			}
		}
		readCtx, cancel := context.WithTimeout(ctx, timeout)
		if info.GetStorageMode() == datapb.SnapshotStorageMode_SnapshotStorageModeObjectStorage {
			data, scan, err := s.prepareObjectReferences(readCtx, info)
			cancel()
			if scan != nil {
				scans = append(scans, scan)
			} else {
				onEach(info.GetId(), data, err)
			}
			continue
		}
		data, err := s.loadRefMetadata(readCtx, info)
		cancel()
		onEach(info.GetId(), data, err)
	}
	return scans
}

func (s *hybridSnapshotStore) loadRefMetadata(ctx context.Context, info *datapb.SnapshotInfo) (*snapshotstorage.SnapshotData, error) {
	if info.GetStorageMode() == datapb.SnapshotStorageMode_SnapshotStorageModeObjectStorage {
		return s.readObjectSnapshotReferences(ctx, info)
	}
	payload, err := s.loadPayload(ctx, info)
	if err != nil {
		return nil, err
	}
	return s.extractMetaKVReferences(ctx, info, payload)
}

func (s *hybridSnapshotStore) readObjectSnapshotReferences(ctx context.Context, info *datapb.SnapshotInfo) (*snapshotstorage.SnapshotData, error) {
	data, scan, err := s.prepareObjectReferences(ctx, info)
	if scan == nil {
		return data, err
	}
	return s.scanObjectReferences(ctx, scan)
}

// Read the top-level inventory first. Legacy snapshots with external manifests
// are queued separately so their Avro reads cannot stall metadata publication.
func (s *hybridSnapshotStore) prepareObjectReferences(ctx context.Context, info *datapb.SnapshotInfo) (*snapshotstorage.SnapshotData, *objectRefScanProgress, error) {
	id, location := info.GetId(), info.GetS3Location()
	s.refScanMu.Lock()
	cached := s.refScans[id]
	s.refScanMu.Unlock()
	if cached != nil && cached.location == location && cached.data != nil && cached.data.SnapshotInfo.GetCollectionId() == info.GetCollectionId() {
		return nil, cached, nil
	}
	data, err := s.reader.ReadSnapshot(ctx, location, false)
	if err != nil {
		return nil, nil, err
	}
	if data.SnapshotInfo.GetId() != id || data.SnapshotInfo.GetCollectionId() != info.GetCollectionId() {
		return nil, nil, merr.WrapErrDataIntegrityMsg("object snapshot identity disagrees with catalog")
	}
	if data.Layout == datapb.SnapshotLayout_SnapshotLayoutSelfContained {
		full, err := s.reader.ReadSnapshot(ctx, location, true)
		if err != nil {
			return nil, nil, err
		}
		full, err = populateSnapshotGCReferences(full)
		return full, nil, err
	}
	progress, err := newObjectRefScanProgress(location, data)
	if err != nil {
		return nil, nil, err
	}
	if data.GCReferences != nil {
		s.clearRefScanIfMatch(id, cached)
		return data, nil, nil
	}
	if len(data.ManifestPaths) == 0 {
		s.clearRefScanIfMatch(id, cached)
		ready, err := s.scanObjectReferences(ctx, progress)
		return ready, nil, err
	}
	if cached != nil && cached.location == location && cached.data == nil {
		end := cached.probeStart + len(cached.probePaths)
		if end <= len(data.ManifestPaths) && slices.Equal(data.ManifestPaths[cached.probeStart:end], cached.probePaths) {
			progress.probeStart, progress.probePaths = cached.probeStart, cached.probePaths
		}
	}
	s.refScanMu.Lock()
	if s.refScans[id] == cached {
		s.refScans[id] = progress
	}
	s.refScanMu.Unlock()
	return nil, progress, nil
}

func (s *hybridSnapshotStore) scanObjectReferences(ctx context.Context, progress *objectRefScanProgress) (*snapshotstorage.SnapshotData, error) {
	snapshotID := progress.data.SnapshotInfo.GetId()
	progress.mu.Lock()
	defer progress.mu.Unlock()

	failIntegrity := func(err error) (*snapshotstorage.SnapshotData, error) {
		s.clearRefScanIfMatch(snapshotID, progress)
		return nil, err
	}

	manifestPaths := progress.data.ManifestPaths
	formatVersion := int(progress.data.ManifestFormatVersion)
	// Probe only a failed batch on repeated missing/corrupt objects. Once it
	// reads again, revalidate the entire inventory, including a repaired prefix.
	failBatch := func(start int, paths []string, err error) (*snapshotstorage.SnapshotData, error) {
		if start == 0 {
			return failIntegrity(err)
		}
		s.refScanMu.Lock()
		if s.refScans[snapshotID] == progress {
			s.refScans[snapshotID] = &objectRefScanProgress{location: progress.location, probeStart: start, probePaths: slices.Clone(paths)}
		}
		s.refScanMu.Unlock()
		return nil, err
	}
	madeProgress := false
	for progress.nextIdx < len(manifestPaths) {
		start, batchSize := progress.nextIdx, progress.batchSize
		if len(progress.probePaths) > 0 {
			start, batchSize = progress.probeStart, len(progress.probePaths)
		}
		end := min(start+batchSize, len(manifestPaths))
		paths := manifestPaths[start:end]
		segments, err := s.reader.ReadSegmentManifests(ctx, paths, formatVersion)
		if err != nil {
			if errors.Is(err, merr.ErrDataIntegrity) || errors.Is(err, merr.ErrIoKeyNotFound) {
				return failBatch(start, paths, err)
			}
			if !madeProgress && (errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded)) && batchSize > 1 {
				progress.batchSize = max(batchSize/2, 1)
				progress.probePaths = nil
			}
			if len(progress.probePaths) > 0 {
				// No prefix was verified during a probe. Refresh the metadata
				// on the next attempt even after a transient read failure.
				return failBatch(start, paths, err)
			}
			return nil, err
		}
		batchOwners := typeutil.NewUniqueSet()
		batchSeen := typeutil.NewUniqueSet()
		for i, segment := range segments {
			if segment == nil {
				return failBatch(start, paths, merr.WrapErrDataIntegrityMsg("snapshot manifest at index %d produced a nil segment", start+i))
			}
			segID := segment.GetSegmentId()
			if progress.inlineSeen.Contain(segID) {
				return failBatch(start, paths, merr.WrapErrDataIntegrityMsg("snapshot segment %d appears in both manifest_list and segment_meta", segID))
			}
			if progress.avroSeen.Contain(segID) || batchSeen.Contain(segID) {
				err := merr.WrapErrDataIntegrityMsg("snapshot segment IDs do not match manifests: duplicate manifest for segment %d", segID)
				if batchSeen.Contain(segID) {
					return failBatch(start, paths, err)
				}
				// A cross-batch duplicate can be repaired in the earlier batch.
				return failIntegrity(err)
			}
			if manifestPath, ok := progress.manifestBindings[segID]; ok {
				segment.ManifestPath = manifestPath
			}
			if err := snapshotio.CheckSegmentSnapshotPaths(segment, snapshotio.ValidateSnapshotPathReference, snapshotio.ValidateSnapshotPathReference); err != nil {
				return failBatch(start, paths, err)
			}
			if err := collectSegmentDeltalogOwners(segment, batchOwners); err != nil {
				return failBatch(start, paths, err)
			}
			batchSeen.Insert(segID)
		}
		if len(progress.probePaths) > 0 {
			progress.probePaths = nil
			continue
		}
		progress.owners.Insert(batchOwners.Collect()...)
		progress.avroSeen.Insert(batchSeen.Collect()...)
		progress.nextIdx = end
		madeProgress = true
	}

	for segID := range progress.manifestBindings {
		if !progress.avroSeen.Contain(segID) {
			return failIntegrity(merr.WrapErrDataIntegrityMsg("storage manifest mapping references unknown segment %d", segID))
		}
	}
	if err := validateScannedSegmentIDs(progress.data.SegmentIDs, progress.avroSeen, progress.inlineSeen); err != nil {
		return failIntegrity(err)
	}

	result := *progress.data
	result.GCSegmentIDs = progress.owners.Collect()
	s.clearRefScanIfMatch(snapshotID, progress)
	return &result, nil
}

func (s *hybridSnapshotStore) clearRefScanIfMatch(snapshotID int64, progress *objectRefScanProgress) {
	if snapshotID <= 0 {
		return
	}
	s.refScanMu.Lock()
	if s.refScans[snapshotID] == progress {
		delete(s.refScans, snapshotID)
	}
	s.refScanMu.Unlock()
}

func newObjectRefScanProgress(location string, data *snapshotstorage.SnapshotData) (*objectRefScanProgress, error) {
	progress := &objectRefScanProgress{
		location:         location,
		data:             data,
		batchSize:        max(objectRefScanBatchSize, 1),
		owners:           typeutil.NewUniqueSet(data.SegmentIDs...),
		avroSeen:         typeutil.NewUniqueSet(),
		inlineSeen:       typeutil.NewUniqueSet(),
		manifestBindings: make(map[int64]string),
	}
	if len(progress.owners) != len(data.SegmentIDs) {
		return nil, merr.WrapErrDataIntegrityMsg("duplicate snapshot segment IDs")
	}
	for _, id := range data.SegmentIDs {
		if id <= 0 {
			return nil, merr.WrapErrDataIntegrityMsg("invalid snapshot segment ID %d", id)
		}
	}
	seenMappings := typeutil.NewUniqueSet()
	channels := data.Collection.GetVirtualChannelNames()
	for idx, mapping := range data.StorageManifests {
		if mapping == nil {
			return nil, merr.WrapErrDataIntegrityMsg("storage manifest mapping at index %d cannot be nil", idx)
		}
		segID := mapping.GetSegmentId()
		if strings.TrimSpace(mapping.GetManifest()) == "" {
			return nil, merr.WrapErrDataIntegrityMsg("storage manifest mapping for segment %d cannot be empty", segID)
		}
		if segID <= 0 || (data.GCReferences != nil || len(data.SegmentIDs) > 0) && !progress.owners.Contain(segID) {
			return nil, merr.WrapErrDataIntegrityMsg("storage manifest mapping references unknown segment %d", segID)
		}
		if seenMappings.Contain(segID) {
			return nil, merr.WrapErrDataIntegrityMsg("duplicate storage manifest mapping for segment %d", segID)
		}
		seenMappings.Insert(segID)
		if mapping.GetSegmentMeta() != nil {
			inlineSeg, err := snapshotio.ReconstructInlineV3Segment(mapping, channels)
			if err != nil {
				return nil, err
			}
			if err := snapshotio.CheckSegmentSnapshotPaths(inlineSeg, snapshotio.ValidateSnapshotPathReference, snapshotio.ValidateSnapshotPathReference); err != nil {
				return nil, err
			}
			if err := collectSegmentDeltalogOwners(inlineSeg, progress.owners); err != nil {
				return nil, err
			}
			progress.inlineSeen.Insert(segID)
			continue
		}
		progress.manifestBindings[segID] = mapping.GetManifest()
	}
	// A complete top-level inventory can release build and LOB GC even
	// while legacy deltalog owners still require Avro reads.
	progress.hasInventory = data.Layout == datapb.SnapshotLayout_SnapshotLayoutReferenced && progress.matchesInventory()
	if data.GCReferences != nil {
		if !progress.hasInventory {
			return nil, merr.WrapErrDataIntegrityMsg("incomplete snapshot GC inventory")
		}
		for _, id := range data.GCReferences.GetExtraSegmentIds() {
			if id <= 0 || progress.owners.Contain(id) {
				return nil, merr.WrapErrDataIntegrityMsg("invalid extra snapshot GC owner %d", id)
			}
			progress.owners.Insert(id)
		}
		data.GCSegmentIDs = progress.owners.Collect()
	}
	return progress, nil
}

func (p *objectRefScanProgress) matchesInventory() bool {
	if len(p.data.SegmentIDs) != len(p.data.ManifestPaths)+len(p.inlineSeen) {
		return false
	}
	remaining := typeutil.NewUniqueSet(p.data.SegmentIDs...)
	remaining.Remove(p.inlineSeen.Collect()...)
	for _, file := range p.data.ManifestPaths {
		name := path.Base(file)
		id, ok := parsePositiveInt64(strings.TrimSuffix(name, ".avro"))
		if !ok || name != snapshotio.GetSegmentManifestPath("", id) || !remaining.Contain(id) {
			return false
		}
		remaining.Remove(id)
	}
	return len(remaining) == 0
}

func validateScannedSegmentIDs(expected []int64, avroSeen, inlineSeen typeutil.UniqueSet) error {
	expectedSet := make(map[int64]struct{}, len(expected))
	for _, segmentID := range expected {
		if _, ok := expectedSet[segmentID]; ok {
			return merr.WrapErrDataIntegrityMsg("snapshot segment IDs contain duplicate segment %d", segmentID)
		}
		expectedSet[segmentID] = struct{}{}
	}
	if len(expected) == 0 {
		return nil
	}
	for _, segmentID := range expected {
		if !avroSeen.Contain(segmentID) && !inlineSeen.Contain(segmentID) {
			return merr.WrapErrDataIntegrityMsg("snapshot segment IDs do not match manifests: missing segment %d", segmentID)
		}
	}
	for segmentID := range avroSeen {
		if _, ok := expectedSet[segmentID]; !ok {
			return merr.WrapErrDataIntegrityMsg("snapshot segment IDs do not match manifests: unexpected segment %d", segmentID)
		}
	}
	for segmentID := range inlineSeen {
		if _, ok := expectedSet[segmentID]; !ok {
			return merr.WrapErrDataIntegrityMsg("snapshot segment IDs do not match manifests: unexpected segment %d", segmentID)
		}
	}
	return nil
}

func (s *hybridSnapshotStore) extractMetaKVReferences(
	ctx context.Context,
	info *datapb.SnapshotInfo,
	payload *datapb.SnapshotMetaKVPayload,
) (*snapshotstorage.SnapshotData, error) {
	data, err := s.readMetaKVPayload(ctx, info, payload, false)
	if err != nil {
		return nil, err
	}
	if data.GCReferences != nil && data.Layout == datapb.SnapshotLayout_SnapshotLayoutReferenced {
		_, err := newObjectRefScanProgress("", data)
		return data, err
	}
	full, err := s.readMetaKVPayload(ctx, info, payload, true)
	if err != nil {
		return nil, err
	}
	return populateSnapshotGCReferences(full)
}

func collectSegmentDeltalogOwners(segment *datapb.SegmentDescription, owners typeutil.UniqueSet) error {
	owners.Insert(segment.GetSegmentId())
	hasV3Manifest := segment.GetStorageVersion() >= storage.StorageV3 && segment.GetManifestPath() != ""
	for _, field := range segment.GetDeltalogs() {
		for _, log := range field.GetBinlogs() {
			if log.GetLogPath() == "" && hasV3Manifest {
				// V3 segments retain pathless L0 deltalog summary placeholders whose
				// files are owned by the segment's own manifest (already in owners).
				continue
			}
			owner, ok := parseDeltalogOwnerSegmentID(log.GetLogPath())
			if !ok {
				return merr.WrapErrDataIntegrityMsg("cannot determine snapshot deltalog owner")
			}
			owners.Insert(owner)
		}
	}
	return nil
}

func populateSnapshotGCReferences(data *snapshotstorage.SnapshotData) (*snapshotstorage.SnapshotData, error) {
	owners := typeutil.NewUniqueSet(data.SegmentIDs...)
	for _, segment := range data.Segments {
		if err := collectSegmentDeltalogOwners(segment, owners); err != nil {
			return nil, err
		}
	}
	data.GCSegmentIDs = owners.Collect()
	return data, nil
}

func parsePositiveInt64(raw string) (int64, bool) {
	v, err := strconv.ParseInt(raw, 10, 64)
	return v, err == nil && v > 0
}

func parseDeltalogPartitionID(raw string) bool {
	v, err := strconv.ParseInt(raw, 10, 64)
	return err == nil && (v > 0 || v == common.AllPartitionsID)
}

// parseDeltalogOwnerSegmentID extracts the owning segment ID from either:
//   - legacy/V2: .../delta_log/{collectionID}/{partitionID}/{segmentID}/{logID}
//   - V3:        .../insert_log/{collectionID}/{partitionID}/{segmentID}/_delta/{fileName}
//
// Partition ID may be positive or common.AllPartitionsID (-1) for cross-partition L0 deltalogs.
func parseDeltalogOwnerSegmentID(logPath string) (int64, bool) {
	parts := strings.Split(logPath, "/")
	n := len(parts)
	if n < 5 || parts[n-1] == "" {
		return 0, false
	}
	if parts[n-2] == "_delta" {
		if n < 6 || parts[n-6] != common.SegmentInsertLogPath {
			return 0, false
		}
		if _, ok := parsePositiveInt64(parts[n-5]); !ok {
			return 0, false
		}
		if !parseDeltalogPartitionID(parts[n-4]) {
			return 0, false
		}
		return parsePositiveInt64(parts[n-3])
	}
	if parts[n-5] != common.SegmentDeltaLogPath {
		return 0, false
	}
	if _, ok := parsePositiveInt64(parts[n-4]); !ok {
		return 0, false
	}
	if !parseDeltalogPartitionID(parts[n-3]) {
		return 0, false
	}
	if _, ok := parsePositiveInt64(parts[n-1]); !ok {
		return 0, false
	}
	return parsePositiveInt64(parts[n-2])
}

// EnsureS3Location publishes a read-only S3 copy of a MetaKV snapshot at its
// deterministic object-storage path without changing its authoritative MetaKV
// storage mode or deleting its MetaKV payload.
func (s *hybridSnapshotStore) EnsureS3Location(
	ctx, lifecycle context.Context,
	info *datapb.SnapshotInfo,
	prepare func(context.Context, int64) (*datapb.SnapshotInfo, bool, error),
) (string, error) {
	if info == nil {
		return "", merr.WrapErrDataIntegrityMsg("snapshot info cannot be nil")
	}
	if info.GetStorageMode() == datapb.SnapshotStorageMode_SnapshotStorageModeObjectStorage {
		if info.GetS3Location() == "" {
			return "", merr.WrapErrDataIntegrityMsg("object snapshot has no S3 location")
		}
		return info.GetS3Location(), nil
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if s.payloadCatalog == nil {
		return "", merr.WrapErrServiceNotReadyMsg("snapshot MetaKV payload store is unavailable")
	}

	key := strconv.FormatInt(info.GetId(), 10)
	ch := s.materializeGroup.DoChan(key, func() (any, error) {
		opCtx, ok := s.beginMaterializeGate(lifecycle, info.GetId())
		if !ok {
			return "", merr.WrapErrSnapshotNotFound(fmt.Sprint(info.GetId()), "snapshot is being dropped")
		}
		defer s.endMaterializeGate(info.GetId())
		current, alreadyMaterialized, err := prepare(opCtx, info.GetId())
		if err != nil {
			return "", err
		}
		if current.GetStorageMode() == datapb.SnapshotStorageMode_SnapshotStorageModeObjectStorage {
			return current.GetS3Location(), nil
		}
		return s.materializeOnce(opCtx, current, alreadyMaterialized)
	})
	select {
	case res := <-ch:
		if res.Err != nil {
			return "", res.Err
		}
		return res.Val.(string), nil
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

func (s *hybridSnapshotStore) materializeOnce(opCtx context.Context, current *datapb.SnapshotInfo, alreadyMaterialized bool) (string, error) {
	if err := opCtx.Err(); err != nil {
		return "", err
	}

	// Step 2: Check deterministic metadata.json fast path or publish immutable
	// payload verbatim to S3. Manifests are written before metadata.json, so
	// metadata.json existence proves the materialized copy is complete.
	_, metadataPath := snapshotstorage.GetSnapshotPaths(s.cm.RootPath(), current.GetCollectionId(), current.GetId())
	if alreadyMaterialized {
		if exist, err := s.cm.Exist(opCtx, metadataPath); err == nil && exist {
			return metadataPath, nil
		}
	}
	payload, err := s.loadPayload(opCtx, current)
	if err != nil {
		return "", err
	}
	if _, err := snapshotPayloadReferences(current, payload); err != nil {
		return "", err
	}
	return s.writer.PublishSnapshotPayload(opCtx, payload)
}

// dropUnmaterializedMetaKV attempts an atomic zero-S3 MetaKV drop for an
// unmaterialized snapshot and reconciles ambiguous backend errors. Caller holds
// the per-snapshot pinLock. Returns (deleted=true) if both MetaKV records are
// gone, or the durable record if it needs to be reconciled in memory.
func (s *hybridSnapshotStore) dropUnmaterializedMetaKV(ctx context.Context, current *datapb.SnapshotInfo) (bool, *datapb.SnapshotInfo, error) {
	if s.payloadCatalog == nil {
		return false, nil, nil
	}
	err := s.payloadCatalog.DropSnapshotWithPayloadCAS(ctx, current)
	if err == nil {
		return true, nil, nil
	}
	reconcileCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), metaKVReconcileTimeout)
	persisted, infoExists, infoErr := s.payloadCatalog.LoadSnapshot(reconcileCtx, current.GetCollectionId(), current.GetId())
	_, payloadExists, payloadErr := s.payloadCatalog.LoadSnapshotPayload(reconcileCtx, current.GetCollectionId(), current.GetId())
	cancel()
	if infoErr == nil && payloadErr == nil && !infoExists && !payloadExists {
		// Ambiguous delete actually committed on backend.
		return true, nil, nil
	}
	if infoErr == nil && payloadErr == nil && !infoExists && payloadExists {
		// Info record is already absent while an orphan payload remains; clean up
		// the payload directly instead of looping on ValueEqual(infoKey) CAS.
		dropCtx, dropCancel := context.WithTimeout(context.WithoutCancel(ctx), metaKVReconcileTimeout)
		dropErr := s.payloadCatalog.DropSnapshotPayload(dropCtx, current.GetCollectionId(), current.GetId())
		dropCancel()
		if dropErr == nil {
			return true, nil, nil
		}
		mlog.Error(ctx, "failed to drop orphan inline snapshot payload from MetaKV", mlog.Err(dropErr))
		return false, nil, dropErr
	}
	if infoErr == nil && infoExists && persisted.GetState() == datapb.SnapshotState_SnapshotStateDeleting {
		// Already marked Deleting in catalog; proceed directly to eviction and cleanup
		// instead of caching a Deleting record back into SnapshotID2Info.
		return false, persisted, nil
	}
	mlog.Error(ctx, "failed to drop inline snapshot from MetaKV", mlog.Err(err))
	if infoErr == nil && infoExists {
		return false, persisted, err
	}
	return false, nil, err
}

// deleteRecords compares the exact record that authorized S3 cleanup.
func (s *hybridSnapshotStore) deleteRecords(ctx context.Context, info *datapb.SnapshotInfo) error {
	collectionID, snapshotID := info.GetCollectionId(), info.GetId()
	s.clearRefScan(snapshotID)
	if s.payloadCatalog == nil {
		return s.catalog.Update(ctx, metastore.DropSnapshot(collectionID, snapshotID))
	}
	if info.GetStorageMode() != datapb.SnapshotStorageMode_SnapshotStorageModeMetaKV {
		return s.payloadCatalog.DropSnapshotCAS(ctx, info)
	}
	if err := s.payloadCatalog.DropSnapshotWithPayloadCAS(ctx, info); err != nil {
		reconcileCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), metaKVReconcileTimeout)
		defer cancel()
		_, infoExists, infoErr := s.payloadCatalog.LoadSnapshot(reconcileCtx, collectionID, snapshotID)
		_, payloadExists, payloadErr := s.payloadCatalog.LoadSnapshotPayload(reconcileCtx, collectionID, snapshotID)
		if infoErr != nil || payloadErr != nil || infoExists || payloadExists {
			return err
		}
	}
	s.release(snapshotID)
	return nil
}

// Delete removes snapshot metadata from MetaKV or object storage.
// Unmaterialized MetaKV snapshots perform zero S3 operations.
func (s *hybridSnapshotStore) Delete(ctx context.Context, info *datapb.SnapshotInfo) error {
	if info.GetStorageMode() == datapb.SnapshotStorageMode_SnapshotStorageModeMetaKV {
		if info.GetS3Materialized() {
			manifestDir, metadataPath := snapshotstorage.GetSnapshotPaths(s.cm.RootPath(), info.GetCollectionId(), info.GetId())
			if err := s.cm.RemoveWithPrefix(ctx, manifestDir+"/"); err != nil && !errors.Is(err, merr.ErrIoKeyNotFound) {
				mlog.Warn(ctx, "failed to clean up materialized snapshot manifests, will be retried by GC",
					mlog.Int64("snapshotID", info.GetId()), mlog.Err(err))
				return err
			}
			if err := s.cm.Remove(ctx, metadataPath); err != nil && !errors.Is(err, merr.ErrIoKeyNotFound) {
				mlog.Warn(ctx, "failed to clean up materialized snapshot metadata, will be retried by GC",
					mlog.Int64("snapshotID", info.GetId()), mlog.Err(err))
				return err
			}
		}
		return s.deleteRecords(ctx, info)
	}

	if err := s.writer.Drop(ctx, info.GetS3Location()); err != nil {
		mlog.Warn(ctx, "S3 delete failed, will be cleaned by GC",
			mlog.Int64("snapshotID", info.GetId()), mlog.Err(err))
		return err
	}
	if err := s.deleteRecords(ctx, info); err != nil {
		mlog.Warn(ctx, "failed to drop snapshot from catalog after S3 cleanup",
			mlog.Int64("snapshotID", info.GetId()), mlog.Err(err))
		return err
	}
	return nil
}

// claimCleanup verifies the scan result under opLocks. A pending snapshot
// must first win the same CAS that a delayed Phase 2 commit would need.
func (s *hybridSnapshotStore) claimCleanup(ctx context.Context, snap *datapb.SnapshotInfo, pendingTimeout time.Duration) (*datapb.SnapshotInfo, error) {
	if s.payloadCatalog == nil {
		return snap, nil
	}
	current, exists, err := s.payloadCatalog.LoadSnapshot(ctx, snap.GetCollectionId(), snap.GetId())
	if err != nil {
		return nil, err
	}
	if !exists || !proto.Equal(current, snap) {
		return nil, nil
	}
	if current.GetState() == datapb.SnapshotState_SnapshotStateDeleting {
		return current, nil
	}
	if current.GetState() != datapb.SnapshotState_SnapshotStatePending ||
		time.Now().UnixMilli()-current.GetPendingStartTime() < pendingTimeout.Milliseconds() {
		return nil, nil
	}
	deleting := cloneSnapshotInfo(current)
	deleting.State = datapb.SnapshotState_SnapshotStateDeleting
	if err := s.payloadCatalog.SaveSnapshotCAS(ctx, current, deleting); err != nil {
		if errors.Is(err, predicates.ErrNotMet) {
			return nil, nil
		}
		return nil, err
	}
	return deleting, nil
}

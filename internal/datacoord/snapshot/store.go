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
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/errors"
	"golang.org/x/sync/singleflight"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/metastore"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	snapshotio "github.com/milvus-io/milvus/pkg/v3/snapshotio/format"
	"github.com/milvus-io/milvus/pkg/v3/util/lock"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// snapshotPayloadCatalog is the optional MetaKV capability implemented by
// kv/datacoord.Catalog. Legacy or mock catalogs that do not implement it
// automatically use the standard object-storage route.
type snapshotPayloadCatalog interface {
	LoadSnapshot(ctx context.Context, collectionID, snapshotID int64) (*datapb.SnapshotInfo, bool, error)
	SaveSnapshotIfNotExists(ctx context.Context, snapshot *datapb.SnapshotInfo) error
	SaveSnapshotWithPayload(ctx context.Context, snapshot *datapb.SnapshotInfo, payload []byte) error
	SaveSnapshotCAS(ctx context.Context, expected, updated *datapb.SnapshotInfo) error
	LoadSnapshotPayload(ctx context.Context, collectionID, snapshotID int64) ([]byte, bool, error)
	WalkSnapshotPayloads(ctx context.Context, fn func(collectionID, snapshotID int64, value []byte) error) error
	DropSnapshotCAS(ctx context.Context, expected *datapb.SnapshotInfo) error
	DropSnapshotWithPayloadCAS(ctx context.Context, expected *datapb.SnapshotInfo) error
	DropSnapshotWithPayload(ctx context.Context, collectionID, snapshotID int64) error
	DropSnapshotPayload(ctx context.Context, collectionID, snapshotID int64) error
}

const (
	materializeOpTimeout      = 10 * time.Minute
	metaKVReconcileTimeout    = 10 * time.Second
	maxMetaKVSnapshotTxnBytes = 1024 * 1024 // 1 MiB ceiling, safely below etcd's 1.5 MiB default max-request-bytes
	metaKVSnapshotTxnOverhead = 256
)

var payloadWalkMinTimeout = 30 * time.Second

type snapshotKey struct {
	collectionID int64
	snapshotID   int64
}

// materializeGate coordinates concurrent S3 copy publication and DropSnapshot
// for a single MetaKV snapshot without holding the per-snapshot pinLock across
// S3 I/O. Lock ordering: DropSnapshot acquires pinLock -> gateMu (non-blocking)
// -> releases both -> waits on done; materializeOnce acquires/releases gateMu,
// then acquires/releases pinLock (short CAS only), then runs S3 I/O lock-free.
type materializeGate struct {
	active   bool
	dropping bool
	cancel   context.CancelFunc
	done     chan struct{}
}

// pendingSnapshotProtection keeps GC and compaction protection alive across
// retries of an ambiguous save on the same snapshotID without mutating
// SnapshotMeta or introducing background state-machine races.
type pendingSnapshotProtection struct {
	compactionExpireTime uint64
	segmentIDs           []int64
	buildIDs             []int64
}

// hybridSnapshotStore routes snapshot persistence between MetaKV (for bounded
// small snapshots) and object storage so SnapshotMeta stays storage-agnostic.
// A MetaKV snapshot keeps MetaKV as its fixed authoritative backend for its
// entire lifetime; EnsureS3Location publishes a read-only S3 copy on demand.
type hybridSnapshotStore struct {
	sm             *SnapshotMeta
	catalog        metastore.DataCoordCatalog
	payloadCatalog snapshotPayloadCatalog
	cm             storage.ChunkManager
	reader         *snapshotstorage.SnapshotReader
	writer         *snapshotstorage.SnapshotWriter

	materializeGroup singleflight.Group
	scanned          atomic.Bool

	orphanMu       sync.Mutex
	pendingOrphans []snapshotKey

	// opLocks serializes physical lifecycle mutations (Save vs GC PENDING cleanup)
	// sharing the same pre-allocated snapshotID so stale PENDING GC cannot delete
	// a snapshot concurrently resumed and committed by WAL replay.
	opLocks *lock.KeyLock[int64]

	gateMu sync.Mutex
	gates  map[int64]*materializeGate

	pendingProtMu      sync.Mutex
	pendingProtections map[int64]pendingSnapshotProtection

	budgetMu sync.Mutex
	charged  map[int64]int64
	used     int64
}

func newHybridSnapshotStore(sm *SnapshotMeta, catalog metastore.DataCoordCatalog, cm storage.ChunkManager, reader *snapshotstorage.SnapshotReader, writer *snapshotstorage.SnapshotWriter) *hybridSnapshotStore {
	payloadCatalog, _ := catalog.(snapshotPayloadCatalog)
	return &hybridSnapshotStore{
		sm:                 sm,
		catalog:            catalog,
		payloadCatalog:     payloadCatalog,
		cm:                 cm,
		reader:             reader,
		writer:             writer,
		opLocks:            lock.NewKeyLock[int64](),
		gates:              make(map[int64]*materializeGate),
		pendingProtections: make(map[int64]pendingSnapshotProtection),
		charged:            make(map[int64]int64),
	}
}

func (s *hybridSnapshotStore) lifecycleCtx() context.Context {
	if s.sm != nil && s.sm.loaderCtx != nil {
		return s.sm.loaderCtx
	}
	return context.Background()
}

func (s *hybridSnapshotStore) beginMaterializeGate(snapshotID int64) (context.Context, bool) {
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
	opCtx, cancel := context.WithTimeout(s.lifecycleCtx(), materializeOpTimeout) //nolint:gosec // G118: ownership transfers to gate.cancel; endMaterializeGate/cancelMaterialize invokes it.
	gate.active = true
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
	if gate.cancel != nil {
		gate.cancel()
		gate.cancel = nil
	}
	if gate.done != nil {
		close(gate.done)
		gate.done = nil
	}
	gate.active = false
	if !gate.dropping {
		delete(s.gates, snapshotID)
	}
}

// beginDropGate marks snapshotID as dropping so no new materialization can
// start. Non-blocking; safe to call while holding pinLock.
func (s *hybridSnapshotStore) beginDropGate(snapshotID int64) (bool, context.CancelFunc, <-chan struct{}) {
	s.gateMu.Lock()
	defer s.gateMu.Unlock()
	gate, ok := s.gates[snapshotID]
	if !ok {
		gate = &materializeGate{}
		s.gates[snapshotID] = gate
	}
	gate.dropping = true
	return gate.active, gate.cancel, gate.done
}

func (s *hybridSnapshotStore) finishDropGate(snapshotID int64, dropped bool) {
	s.gateMu.Lock()
	defer s.gateMu.Unlock()
	gate, ok := s.gates[snapshotID]
	if !ok {
		return
	}
	if dropped {
		if !gate.active {
			delete(s.gates, snapshotID)
		}
		return
	}
	gate.dropping = false
	if !gate.active {
		delete(s.gates, snapshotID)
	}
}

// cancelAndCheckMaterializing installs a persistent drop gate for a DELETING
// snapshot so no new materialization can start while GC cleans S3 and MetaKV,
// cancels any in-flight writer, and reports whether that writer is still active.
// The gate is released by finishDropGate(snapshotID, true) once MetaKV deletion succeeds.
func (s *hybridSnapshotStore) cancelAndCheckMaterializing(snapshotID int64) bool {
	active, cancel, _ := s.beginDropGate(snapshotID)
	if active && cancel != nil {
		cancel()
	}
	return active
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

func (s *hybridSnapshotStore) recordPendingProtection(snapshotID int64, compactionExpireTime uint64, segmentIDs, buildIDs []int64) {
	s.pendingProtMu.Lock()
	existing := s.pendingProtections[snapshotID]
	merged := pendingSnapshotProtection{
		compactionExpireTime: max(existing.compactionExpireTime, compactionExpireTime),
		segmentIDs:           unionInt64Slice(existing.segmentIDs, segmentIDs),
		buildIDs:             unionInt64Slice(existing.buildIDs, buildIDs),
	}
	s.pendingProtections[snapshotID] = merged
	s.pendingProtMu.Unlock()
	if s.sm != nil {
		s.sm.RegisterPendingProtection(merged.compactionExpireTime, merged.segmentIDs, merged.buildIDs)
	}
}

func unionInt64Slice(a, b []int64) []int64 {
	if len(a) == 0 {
		return append([]int64(nil), b...)
	}
	if len(b) == 0 {
		return append([]int64(nil), a...)
	}
	seen := make(map[int64]struct{}, len(a)+len(b))
	out := make([]int64, 0, len(a)+len(b))
	for _, v := range a {
		if _, ok := seen[v]; !ok {
			seen[v] = struct{}{}
			out = append(out, v)
		}
	}
	for _, v := range b {
		if _, ok := seen[v]; !ok {
			seen[v] = struct{}{}
			out = append(out, v)
		}
	}
	return out
}

func (s *hybridSnapshotStore) clearPendingProtection(snapshotID int64) bool {
	s.pendingProtMu.Lock()
	_, existed := s.pendingProtections[snapshotID]
	delete(s.pendingProtections, snapshotID)
	s.pendingProtMu.Unlock()
	return existed
}

func (s *hybridSnapshotStore) pendingProtectionEntries() []pendingSnapshotProtection {
	s.pendingProtMu.Lock()
	defer s.pendingProtMu.Unlock()
	if len(s.pendingProtections) == 0 {
		return nil
	}
	entries := make([]pendingSnapshotProtection, 0, len(s.pendingProtections))
	for _, entry := range s.pendingProtections {
		entries = append(entries, entry)
	}
	return entries
}

// adoptCommittedFromCatalog checks whether snapshotID is already COMMITTED in
// the durable catalog (from an earlier timed-out attempt on the same stable
// snapshotID). When committed, it populates data.SegmentIDs/BuildIDs from the
// persisted snapshot content and calibrates MetaKV budget to the persisted byte
// count so retry callers never attach a different attempt's references or budget.
func (s *hybridSnapshotStore) adoptCommittedFromCatalog(
	ctx context.Context,
	collectionID, snapshotID int64,
	data *snapshotstorage.SnapshotData,
) (persisted *datapb.SnapshotInfo, exists bool, adopted bool, clearedPending bool, err error) {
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
	if persisted.GetStorageMode() == datapb.SnapshotStorageMode_SnapshotStorageModeMetaKV {
		payload, payloadErr := s.loadPayload(reconcileCtx, persisted)
		if payloadErr != nil {
			return persisted, true, false, false, merr.Wrap(payloadErr, "failed to load reconciled snapshot payload")
		}
		if idErr := verifySnapshotPayloadIdentity(persisted, payload); idErr != nil {
			return persisted, true, false, false, idErr
		}
		data.SegmentIDs = payload.GetSegmentIds()
		data.BuildIDs = payload.GetBuildIds()
		s.setChargedExact(snapshotID, persisted.GetMetakvPayloadBytes())
	} else {
		if persisted.GetS3Location() != "" {
			refData, refErr := s.reader.ReadSnapshot(reconcileCtx, persisted.GetS3Location(), false)
			if refErr != nil {
				return persisted, true, false, false, merr.Wrap(refErr, "failed to load reconciled object snapshot metadata")
			}
			data.SegmentIDs = refData.SegmentIDs
			data.BuildIDs = refData.BuildIDs
		}
		s.release(snapshotID)
	}
	return persisted, true, true, s.clearPendingProtection(snapshotID), nil
}

func (s *hybridSnapshotStore) Save(ctx context.Context, data *snapshotstorage.SnapshotData) (*datapb.SnapshotInfo, bool, error) {
	if data == nil || data.SnapshotInfo == nil {
		return nil, false, merr.WrapErrServiceInternalMsg("snapshot data has no identity")
	}
	snapshotID := data.SnapshotInfo.GetId()
	s.opLocks.Lock(snapshotID)
	defer s.opLocks.Unlock(snapshotID)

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
			return nil, false, err
		}
		if fits {
			encoded, err := proto.Marshal(payload)
			if err != nil {
				return nil, false, merr.Wrap(err, "encode inline snapshot payload")
			}
			info := cloneSnapshotInfo(data.SnapshotInfo)
			info.State = datapb.SnapshotState_SnapshotStateCommitted
			info.StorageMode = datapb.SnapshotStorageMode_SnapshotStorageModeMetaKV
			info.MetakvPayloadBytes = int64(len(encoded))
			info.S3Materialized = false
			info.PendingStartTime = 0
			info.S3Location = ""

			txnBytes := int64(proto.Size(info)) + int64(len(encoded)) + metaKVSnapshotTxnOverhead
			if txnBytes <= maxMetaKVSnapshotTxnBytes && s.reserve(info.GetId(), int64(len(encoded))) {
				if err := s.payloadCatalog.SaveSnapshotWithPayload(ctx, info, encoded); err != nil {
					persisted, exists, adopted, clearedPending, recErr := s.adoptCommittedFromCatalog(ctx, info.GetCollectionId(), info.GetId(), data)
					if adopted {
						return persisted, clearedPending, nil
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
							s.recordPendingProtection(info.GetId(), info.GetCompactionExpireTime(), data.SegmentIDs, data.BuildIDs)
						}
						if recErr != nil && exists {
							return nil, false, recErr
						}
						return nil, false, merr.Wrap(err, "failed to save small snapshot to MetaKV")
					}
				} else {
					s.setChargedExact(info.GetId(), int64(len(encoded)))
					return info, s.clearPendingProtection(info.GetId()), nil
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
		phase1Err = s.catalog.SaveSnapshot(ctx, info)
	}
	if phase1Err != nil {
		persisted, exists, adopted, clearedPending, recErr := s.adoptCommittedFromCatalog(ctx, info.GetCollectionId(), info.GetId(), data)
		if adopted {
			return persisted, clearedPending, nil
		}
		if recErr != nil && exists {
			return nil, false, recErr
		}
		// If Phase 1 already persisted PENDING on a prior attempt for the same
		// snapshotID, continue idempotently into S3 write + Phase 2 CAS using
		// the exact persisted PENDING record.
		if recErr != nil || !exists || persisted.GetState() != datapb.SnapshotState_SnapshotStatePending {
			mlog.Error(ctx, "failed to save pending snapshot to catalog", mlog.Err(phase1Err))
			return nil, false, merr.Wrap(phase1Err, "failed to save pending snapshot to catalog")
		}
		pendingRecord = persisted
	}
	s.release(info.GetId())

	metadataFilePath, err := s.writer.Save(ctx, data)
	if err != nil {
		mlog.Error(ctx, "failed to save snapshot to S3, pending record left for GC cleanup", mlog.Err(err))
		return nil, false, merr.Wrap(err, "failed to save snapshot to S3")
	}
	committed := cloneSnapshotInfo(pendingRecord)
	committed.S3Location = metadataFilePath
	committed.State = datapb.SnapshotState_SnapshotStateCommitted

	// Phase 2 (Commit): use ValueEqual CAS from PENDING -> COMMITTED when
	// supported so a delayed commit can never resurrect a PENDING record that
	// GC has already transitioned to DELETING.
	var phase2Err error
	if s.payloadCatalog != nil {
		phase2Err = s.payloadCatalog.SaveSnapshotCAS(ctx, pendingRecord, committed)
	} else {
		phase2Err = s.catalog.SaveSnapshot(ctx, committed)
	}
	if phase2Err != nil {
		persisted, exists, adopted, clearedPending, recErr := s.adoptCommittedFromCatalog(ctx, committed.GetCollectionId(), committed.GetId(), data)
		if adopted {
			return persisted, clearedPending, nil
		}
		if recErr != nil || (exists && persisted.GetState() == datapb.SnapshotState_SnapshotStatePending && !errors.Is(phase2Err, predicates.ErrNotMet)) {
			s.recordPendingProtection(committed.GetId(), committed.GetCompactionExpireTime(), data.SegmentIDs, data.BuildIDs)
		}
		if recErr != nil && exists {
			return nil, false, recErr
		}
		mlog.Error(ctx, "failed to update snapshot to committed state, pending record left for GC cleanup", mlog.Err(phase2Err))
		return nil, false, merr.Wrap(phase2Err, "failed to update snapshot to committed state")
	}
	return committed, s.clearPendingProtection(committed.GetId()), nil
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

func verifySnapshotPayloadIdentity(info *datapb.SnapshotInfo, payload *datapb.SnapshotMetaKVPayload) error {
	metadata, err := snapshotio.ParseSnapshotMetadata(payload.GetMetadataJson())
	if err != nil {
		return err
	}
	if metadata.GetFormatVersion() != payload.GetFormatVersion() {
		return merr.WrapErrDataIntegrityMsg("inline snapshot metadata format version disagrees with payload")
	}
	if metadata.GetSnapshotInfo().GetId() != info.GetId() || metadata.GetSnapshotInfo().GetCollectionId() != info.GetCollectionId() {
		return merr.WrapErrDataIntegrityMsg("inline snapshot content identity disagrees with catalog")
	}
	if !slices.Equal(metadata.GetSegmentIds(), payload.GetSegmentIds()) || !slices.Equal(metadata.GetBuildIds(), payload.GetBuildIds()) {
		return merr.WrapErrDataIntegrityMsg("inline snapshot reference IDs disagree with metadata")
	}
	return nil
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
	data, err := s.reader.ReadSnapshotFromPayload(ctx, payload, includeSegments)
	if err != nil {
		return nil, err
	}
	if data.SnapshotInfo.GetId() != info.GetId() || data.SnapshotInfo.GetCollectionId() != info.GetCollectionId() {
		return nil, merr.WrapErrDataIntegrityMsg("inline snapshot content identity disagrees with catalog")
	}
	return data, nil
}

func (s *hybridSnapshotStore) cleanupOrphanPayloads(ctx context.Context, timeout time.Duration, orphans []snapshotKey) []snapshotKey {
	if s.payloadCatalog == nil || len(orphans) == 0 {
		return nil
	}
	var remaining []snapshotKey
	for _, orphan := range orphans {
		// Use a fresh bounded context per orphan so a slow prefix walk never
		// starves orphan verification or deletion.
		cleanupCtx, cleanupCancel := context.WithTimeout(ctx, timeout)
		// Re-verify against durable catalog so a concurrently created MetaKV
		// snapshot not yet inserted into SnapshotID2Info is never deleted.
		persisted, exists, readErr := s.payloadCatalog.LoadSnapshot(cleanupCtx, orphan.collectionID, orphan.snapshotID)
		if readErr != nil {
			cleanupCancel()
			remaining = append(remaining, orphan)
			mlog.Warn(ctx, "failed to verify orphan snapshot payload against catalog",
				mlog.Int64("collectionID", orphan.collectionID),
				mlog.Int64("snapshotID", orphan.snapshotID),
				mlog.Err(readErr))
			continue
		}
		if exists && persisted.GetStorageMode() == datapb.SnapshotStorageMode_SnapshotStorageModeMetaKV {
			cleanupCancel()
			continue
		}
		if err := s.payloadCatalog.DropSnapshotPayload(cleanupCtx, orphan.collectionID, orphan.snapshotID); err != nil {
			cleanupCancel()
			remaining = append(remaining, orphan)
			mlog.Warn(ctx, "failed to clean up orphan snapshot payload",
				mlog.Int64("collectionID", orphan.collectionID),
				mlog.Int64("snapshotID", orphan.snapshotID),
				mlog.Err(err))
			continue
		}
		cleanupCancel()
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

func (s *hybridSnapshotStore) LoadMetadataBatch(ctx context.Context, infos []*datapb.SnapshotInfo, onEach func(snapshotID int64, data *snapshotstorage.SnapshotData, err error)) {
	pendingMetaKV := make(map[snapshotKey]*datapb.SnapshotInfo)
	for _, info := range infos {
		if info.GetStorageMode() == datapb.SnapshotStorageMode_SnapshotStorageModeMetaKV {
			pendingMetaKV[snapshotKey{info.GetCollectionId(), info.GetId()}] = info
		}
	}

	timeout := paramtable.Get().DataCoordCfg.SnapshotRefIndexLoadTimeout.GetAsDurationByParse()
	var scanErr error
	walkTimedOut := false
	if len(pendingMetaKV) > 0 && s.payloadCatalog != nil && !s.scanned.Load() {
		walkTimeout := timeout
		if walkTimeout < payloadWalkMinTimeout {
			walkTimeout = payloadWalkMinTimeout
		}
		walkCtx, cancel := context.WithTimeout(ctx, walkTimeout)
		var orphans []snapshotKey
		scanErr = s.payloadCatalog.WalkSnapshotPayloads(walkCtx, func(collectionID, snapshotID int64, value []byte) error {
			key := snapshotKey{collectionID, snapshotID}
			info, ok := pendingMetaKV[key]
			if !ok {
				if s.sm != nil {
					if cached, exists := s.sm.SnapshotID2Info.Get(snapshotID); !exists || cached.GetStorageMode() == datapb.SnapshotStorageMode_SnapshotStorageModeObjectStorage {
						orphans = append(orphans, key)
					}
				}
				return nil
			}
			delete(pendingMetaKV, key)
			payload, err := decodeSnapshotPayload(info, value)
			if err == nil {
				err = verifySnapshotPayloadIdentity(info, payload)
			}
			var data *snapshotstorage.SnapshotData
			if err == nil {
				data = &snapshotstorage.SnapshotData{
					SegmentIDs: payload.GetSegmentIds(),
					BuildIDs:   payload.GetBuildIds(),
				}
			}
			onEach(info.GetId(), data, err)
			return walkCtx.Err()
		})
		walkTimedOut = scanErr != nil && walkCtx.Err() != nil && ctx.Err() == nil
		cancel()

		if scanErr == nil {
			if remaining := s.cleanupOrphanPayloads(ctx, timeout, orphans); len(remaining) > 0 {
				s.orphanMu.Lock()
				s.pendingOrphans = append(s.pendingOrphans, remaining...)
				s.orphanMu.Unlock()
			}
			s.scanned.Store(true)
		} else if walkTimedOut {
			// Full-prefix walk hit its deadline at scale. Enqueue any orphan
			// candidates already discovered before timeout, disable further prefix
			// restarts from key 0, and fall through to per-key reads for remaining snapshots.
			if len(orphans) > 0 {
				s.orphanMu.Lock()
				s.pendingOrphans = append(s.pendingOrphans, orphans...)
				s.orphanMu.Unlock()
			}
			s.scanned.Store(true)
			mlog.Warn(ctx, "MetaKV snapshot payload prefix walk timed out; falling back to per-key loading for remaining snapshots",
				mlog.Int("remaining", len(pendingMetaKV)),
				mlog.Int("queuedOrphans", len(orphans)),
				mlog.Err(scanErr))
		}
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
		data, err := s.loadRefMetadata(readCtx, info)
		cancel()
		onEach(info.GetId(), data, err)
	}
}

func (s *hybridSnapshotStore) loadRefMetadata(ctx context.Context, info *datapb.SnapshotInfo) (*snapshotstorage.SnapshotData, error) {
	if info.GetStorageMode() == datapb.SnapshotStorageMode_SnapshotStorageModeObjectStorage {
		return s.reader.ReadSnapshot(ctx, info.GetS3Location(), false)
	}
	payload, err := s.loadPayload(ctx, info)
	if err != nil {
		return nil, err
	}
	if err := verifySnapshotPayloadIdentity(info, payload); err != nil {
		return nil, err
	}
	return &snapshotstorage.SnapshotData{
		SegmentIDs: payload.GetSegmentIds(),
		BuildIDs:   payload.GetBuildIds(),
	}, nil
}

// EnsureS3Location publishes a read-only S3 copy of a MetaKV snapshot at its
// deterministic object-storage path without changing its authoritative MetaKV
// storage mode or deleting its MetaKV payload.
func (s *hybridSnapshotStore) EnsureS3Location(ctx context.Context, info *datapb.SnapshotInfo) (string, error) {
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
		return s.materializeOnce(info.GetCollectionId(), info.GetId())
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

func (s *hybridSnapshotStore) materializeOnce(collectionID, snapshotID int64) (string, error) {
	opCtx, ok := s.beginMaterializeGate(snapshotID)
	if !ok {
		return "", merr.WrapErrSnapshotNotFound(fmt.Sprint(snapshotID), "snapshot is being dropped")
	}
	defer s.endMaterializeGate(snapshotID)

	// Step 1: Under a short per-snapshot lock (no S3 I/O), record S3Materialized = true
	// via CAS before writing any S3 objects so DropSnapshot/GC always clean them up.
	s.sm.ensurePinMaps()
	lock := s.sm.getPinLock(snapshotID)
	lock.Lock()

	s.sm.pinMu.RLock()
	current, exists := s.sm.SnapshotID2Info.Get(snapshotID)
	s.sm.pinMu.RUnlock()
	if !exists || current.GetState() == datapb.SnapshotState_SnapshotStateDeleting {
		lock.Unlock()
		return "", merr.WrapErrSnapshotNotFound(fmt.Sprint(snapshotID), "snapshot not found")
	}
	if current.GetStorageMode() == datapb.SnapshotStorageMode_SnapshotStorageModeObjectStorage && current.GetS3Location() != "" {
		loc := current.GetS3Location()
		lock.Unlock()
		return loc, nil
	}
	alreadyMaterialized := current.GetS3Materialized()
	if !alreadyMaterialized {
		marked := cloneSnapshotInfo(current)
		marked.S3Materialized = true
		persisted, stillExists, err := s.sm.saveSnapshotInfoLocked(opCtx, current, marked)
		if err != nil {
			lock.Unlock()
			return "", merr.Wrap(err, "failed to persist snapshot S3 materialization intent")
		}
		if !stillExists || persisted.GetState() == datapb.SnapshotState_SnapshotStateDeleting {
			lock.Unlock()
			return "", merr.WrapErrSnapshotNotFound(fmt.Sprint(snapshotID), "snapshot not found")
		}
		current = persisted
	}
	// Release pinLock before any S3 I/O so Pin/Unpin/GC are never blocked by S3 latency.
	lock.Unlock()

	if err := opCtx.Err(); err != nil {
		return "", err
	}

	// Step 2: Check deterministic metadata.json fast path or publish immutable
	// payload verbatim to S3. Manifests are written before metadata.json, so
	// metadata.json existence proves the materialized copy is complete.
	_, metadataPath := snapshotstorage.GetSnapshotPaths(s.cm.RootPath(), collectionID, snapshotID)
	if alreadyMaterialized {
		if exist, err := s.cm.Exist(opCtx, metadataPath); err == nil && exist {
			return metadataPath, nil
		}
	}
	payload, err := s.loadPayload(opCtx, current)
	if err != nil {
		return "", err
	}
	if err := verifySnapshotPayloadIdentity(current, payload); err != nil {
		return "", err
	}
	return s.writer.PublishSnapshotPayload(opCtx, payload)
}

// dropUnmaterializedMetaKV attempts an atomic zero-S3 MetaKV drop for an
// unmaterialized snapshot and reconciles ambiguous backend errors. Caller holds
// the per-snapshot pinLock. Returns (deleted=true) if both MetaKV records are
// gone, or (persistedDeleting!=nil) if the catalog record is already Deleting.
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
	if infoErr == nil && infoExists {
		s.sm.pinMu.Lock()
		s.sm.swapSnapshotInfoLocked(current, persisted)
		s.sm.pinMu.Unlock()
	}
	mlog.Error(ctx, "failed to drop inline snapshot from MetaKV", mlog.Err(err))
	return false, nil, err
}

func (s *hybridSnapshotStore) deleteMetaKVRecords(ctx context.Context, collectionID, snapshotID int64) error {
	if s.payloadCatalog == nil {
		return s.catalog.DropSnapshot(ctx, collectionID, snapshotID)
	}
	if err := s.payloadCatalog.DropSnapshotWithPayload(ctx, collectionID, snapshotID); err != nil {
		reconcileCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), metaKVReconcileTimeout)
		defer cancel()
		_, infoExists, infoErr := s.payloadCatalog.LoadSnapshot(reconcileCtx, collectionID, snapshotID)
		_, payloadExists, payloadErr := s.payloadCatalog.LoadSnapshotPayload(reconcileCtx, collectionID, snapshotID)
		if infoErr == nil && payloadErr == nil && !infoExists && !payloadExists {
			s.release(snapshotID)
			s.finishDropGate(snapshotID, true)
			return nil
		}
		return err
	}
	s.release(snapshotID)
	s.finishDropGate(snapshotID, true)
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
		return s.deleteMetaKVRecords(ctx, info.GetCollectionId(), info.GetId())
	}

	if err := s.writer.Drop(ctx, info.GetS3Location()); err != nil {
		mlog.Warn(ctx, "S3 delete failed, will be cleaned by GC",
			mlog.Int64("snapshotID", info.GetId()), mlog.Err(err))
		return err
	}
	if err := s.catalog.DropSnapshot(ctx, info.GetCollectionId(), info.GetId()); err != nil {
		mlog.Warn(ctx, "failed to drop snapshot from catalog after S3 cleanup",
			mlog.Int64("snapshotID", info.GetId()), mlog.Err(err))
		return err
	}
	return nil
}

// tryCleanupPendingSnapshot serializes stale PENDING GC against concurrent
// WAL replays on the same pre-allocated snapshotID. It re-reads the catalog
// inside opLocks before deleting any S3 object so a snapshot committed after
// GetPendingSnapshots listed it can never be deleted.
func (s *hybridSnapshotStore) tryCleanupPendingSnapshot(
	ctx context.Context,
	snap *datapb.SnapshotInfo,
	pendingTimeout time.Duration,
	deleteS3 func(context.Context) error,
) (bool, error) {
	if snap == nil {
		return false, nil
	}
	snapshotID := snap.GetId()
	collectionID := snap.GetCollectionId()
	s.opLocks.Lock(snapshotID)
	defer s.opLocks.Unlock(snapshotID)

	var deleting *datapb.SnapshotInfo
	if s.payloadCatalog != nil {
		current, exists, err := s.payloadCatalog.LoadSnapshot(ctx, collectionID, snapshotID)
		if err != nil {
			if !errors.Is(err, merr.ErrServiceNotReady) {
				return false, err
			}
		} else {
			if !exists || current.GetState() != datapb.SnapshotState_SnapshotStatePending {
				return false, nil
			}
			if time.Now().UnixMilli()-current.GetPendingStartTime() < pendingTimeout.Milliseconds() {
				return false, nil
			}
			// Claim deletion ownership in catalog BEFORE deleting any S3 object.
			// Both Save Phase 2 (PENDING -> COMMITTED) and GC (PENDING -> DELETING)
			// compete via ValueEqual CAS on the same PENDING record, so a delayed
			// commit and GC can never both succeed or delete a committed snapshot.
			deleting = cloneSnapshotInfo(current)
			deleting.State = datapb.SnapshotState_SnapshotStateDeleting
			if err := s.payloadCatalog.SaveSnapshotCAS(ctx, current, deleting); err != nil {
				if errors.Is(err, predicates.ErrNotMet) {
					return false, nil
				}
				return false, err
			}
			if s.clearPendingProtection(snapshotID) && s.sm != nil {
				s.sm.RebuildAllSegmentProtection()
			}
		}
	}
	if deleteS3 != nil {
		if err := deleteS3(ctx); err != nil {
			return false, err
		}
	}
	if deleting != nil {
		if err := s.payloadCatalog.DropSnapshotCAS(ctx, deleting); err != nil {
			return false, err
		}
	} else if err := s.catalog.DropSnapshot(ctx, collectionID, snapshotID); err != nil {
		return false, err
	}
	return true, nil
}

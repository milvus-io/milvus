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

package meta

import (
	"cmp"
	"context"
	"slices"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/util/lock"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// OpenDeltaBatchSnapshot is an immutable point-in-time read of a scope's open and sealed delta ledger.
type OpenDeltaBatchSnapshot struct {
	ClusterStatsVersion int64
	OpenFileCount       int
	OpenChangedRows     int64
	OpenGroupDeltas     map[int64]int64
	OpenNullDeltas      map[int64]int64
	HasSealed           bool
	SealedVersion       int64
	MinInflightVer      int64
}

type clusterPartitionDropKey struct {
	CollectionID int64
	PartitionID  int64
}

type scopeDeltaState struct {
	ledger           *clusteringpb.ClusterDeltaLedgerProto
	persisted        bool
	dirty            bool
	activeEpoch      uint64
	seenChangeGroups map[int64]struct{}
	inflight         map[int64]int64 // taskID/planID -> base snapshot_version (> 0)
}

// ClusterDeltaLedger implements the pure inline Etcd-persisted double-buffer delta ledger
// (clusteringpb.ClusterDeltaLedgerProto) and unified InflightTracker:
//   - Lock hierarchy: segmentManifestLocks -> DataView state.mu -> segmentLocks -> groupMu -> commitLocks[scope] -> mu.
//   - Inside commitLocks[scope], never acquires DataView, segment, or group locks.
//   - Zero S3 rolling manifest I/O: all delta_log_ids are stored inline as packed int64s.
//   - Guarantees single-EtcdTxn atomic commit alongside DataView and conditional CAS clear on Refresh publish.
type ClusterDeltaLedger struct {
	commitLocks         *lock.KeyLock[ClusterScopeKey]
	mu                  sync.Mutex
	nextEpoch           uint64
	scopes              map[ClusterScopeKey]*scopeDeltaState
	activeLocks         map[ClusterScopeKey]int
	collectionDropEpoch map[int64]uint64
	partitionDropEpoch  map[clusterPartitionDropKey]uint64
	scopeDropEpoch      map[ClusterScopeKey]uint64
}

func NewClusterDeltaLedger() *ClusterDeltaLedger {
	return &ClusterDeltaLedger{
		commitLocks:         lock.NewKeyLock[ClusterScopeKey](),
		scopes:              make(map[ClusterScopeKey]*scopeDeltaState),
		activeLocks:         make(map[ClusterScopeKey]int),
		collectionDropEpoch: make(map[int64]uint64),
		partitionDropEpoch:  make(map[clusterPartitionDropKey]uint64),
		scopeDropEpoch:      make(map[ClusterScopeKey]uint64),
	}
}

func compareClusterScopeKey(a, b ClusterScopeKey) int {
	if c := cmp.Compare(a.CollectionID, b.CollectionID); c != 0 {
		return c
	}
	if c := cmp.Compare(a.PartitionID, b.PartitionID); c != 0 {
		return c
	}
	if c := cmp.Compare(a.Channel, b.Channel); c != 0 {
		return c
	}
	return cmp.Compare(a.FieldID, b.FieldID)
}

func (l *ClusterDeltaLedger) dropEpochForKeyLocked(key ClusterScopeKey) uint64 {
	ep := l.collectionDropEpoch[key.CollectionID]
	if pEp := l.partitionDropEpoch[clusterPartitionDropKey{CollectionID: key.CollectionID, PartitionID: key.PartitionID}]; pEp > ep {
		ep = pEp
	}
	if sEp := l.scopeDropEpoch[key]; sEp > ep {
		ep = sEp
	}
	return ep
}

func (l *ClusterDeltaLedger) isScopeDroppedLocked(key ClusterScopeKey, st *scopeDeltaState) bool {
	dropEp := l.dropEpochForKeyLocked(key)
	if dropEp == 0 {
		return false
	}
	if st == nil {
		return true
	}
	return st.activeEpoch < dropEp
}

// LockScope acquires the per-scope serialization lock for Etcd + in-memory ledger mutations.
func (l *ClusterDeltaLedger) LockScope(scope *clusteringpb.ClusterScope) func() {
	if l == nil || scope == nil {
		return func() {}
	}
	key := MakeClusterScopeKey(scope)
	l.mu.Lock()
	if l.activeLocks == nil {
		l.activeLocks = make(map[ClusterScopeKey]int)
	}
	l.activeLocks[key]++
	l.mu.Unlock()

	l.commitLocks.Lock(key)
	return func() {
		l.commitLocks.Unlock(key)
		l.mu.Lock()
		if cnt := l.activeLocks[key]; cnt <= 1 {
			delete(l.activeLocks, key)
		} else {
			l.activeLocks[key] = cnt - 1
		}
		l.mu.Unlock()
	}
}

func (l *ClusterDeltaLedger) getOrCreateLocked(key ClusterScopeKey, initVer int64) *scopeDeltaState {
	st := l.scopes[key]
	if st == nil {
		if initVer <= 0 {
			initVer = 1
		}
		st = &scopeDeltaState{
			ledger: &clusteringpb.ClusterDeltaLedgerProto{
				ClusterStatsVersion: initVer,
				OpenGroupDeltas:     make(map[int64]int64),
				OpenNullDeltas:      make(map[int64]int64),
			},
			seenChangeGroups: make(map[int64]struct{}),
			inflight:         make(map[int64]int64),
		}
		l.scopes[key] = st
	}
	ensureLedgerMaps(st.ledger)
	return st
}

func ensureLedgerMaps(p *clusteringpb.ClusterDeltaLedgerProto) {
	if p == nil {
		return
	}
	if p.OpenGroupDeltas == nil {
		p.OpenGroupDeltas = make(map[int64]int64)
	}
	if p.OpenNullDeltas == nil {
		p.OpenNullDeltas = make(map[int64]int64)
	}
	if p.SealedBatch != nil {
		if p.SealedBatch.SealedGroupDeltas == nil {
			p.SealedBatch.SealedGroupDeltas = make(map[int64]int64)
		}
		if p.SealedBatch.SealedNullDeltas == nil {
			p.SealedBatch.SealedNullDeltas = make(map[int64]int64)
		}
	}
}

func cloneLedgerProto(p *clusteringpb.ClusterDeltaLedgerProto) *clusteringpb.ClusterDeltaLedgerProto {
	if p == nil {
		return nil
	}
	cp := proto.Clone(p).(*clusteringpb.ClusterDeltaLedgerProto)
	ensureLedgerMaps(cp)
	return cp
}

func (l *ClusterDeltaLedger) updateMetricsLocked() {
	var maxOpenFiles int
	var maxOpenChangedRows int64
	var minInflightVer int64
	for _, st := range l.scopes {
		if st == nil {
			continue
		}
		for _, ver := range st.inflight {
			if ver > 0 && (minInflightVer == 0 || ver < minInflightVer) {
				minInflightVer = ver
			}
		}
		if st.ledger != nil {
			files := len(st.ledger.GetOpenDeltaLogIds())
			if files > maxOpenFiles {
				maxOpenFiles = files
			}
			if st.ledger.GetOpenChangedRows() > maxOpenChangedRows {
				maxOpenChangedRows = st.ledger.GetOpenChangedRows()
			}
		}
	}
	metrics.ClusterOpenBatchDeltaFiles.WithLabelValues().Set(float64(maxOpenFiles))
	metrics.ClusterOpenBatchChangedRows.WithLabelValues().Set(float64(maxOpenChangedRows))
	metrics.ClusterInflightMinVersion.WithLabelValues().Set(float64(minInflightVer))
}

// LoadPersisted populates in-memory state from persisted Etcd ClusterDeltaLedgerEntry records during NewMeta startup.
func (l *ClusterDeltaLedger) LoadPersisted(entries []metastore.ClusterDeltaLedgerEntry) {
	if l == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, entry := range entries {
		if entry.Scope == nil || entry.Ledger == nil {
			continue
		}
		key := MakeClusterScopeKey(entry.Scope)
		st := l.getOrCreateLocked(key, entry.Ledger.GetClusterStatsVersion())
		st.ledger = cloneLedgerProto(entry.Ledger)
		if st.ledger.ClusterStatsVersion <= 0 {
			st.ledger.ClusterStatsVersion = 1
		}
		st.persisted = true
		st.dirty = false
		l.nextEpoch++
		st.activeEpoch = l.nextEpoch
	}
	l.updateMetricsLocked()
}

// SyncScopeFromPersisted reconciles in-memory scope state with the authoritative persisted
// ClusterDeltaLedgerProto read from Etcd after an ambiguous or conflicting CAS write.
// Caller MUST hold LockScope(scope).
func (l *ClusterDeltaLedger) SyncScopeFromPersisted(
	scope *clusteringpb.ClusterScope,
	persisted *clusteringpb.ClusterDeltaLedgerProto,
	exists bool,
) {
	if l == nil || scope == nil {
		return
	}
	key := MakeClusterScopeKey(scope)
	l.mu.Lock()
	defer l.mu.Unlock()
	if !exists || persisted == nil {
		l.nextEpoch++
		l.scopeDropEpoch[key] = l.nextEpoch
		delete(l.scopes, key)
		l.updateMetricsLocked()
		return
	}
	st := l.getOrCreateLocked(key, persisted.GetClusterStatsVersion())
	st.ledger = cloneLedgerProto(persisted)
	if st.ledger.ClusterStatsVersion <= 0 {
		st.ledger.ClusterStatsVersion = 1
	}
	st.persisted = true
	st.dirty = false
	l.nextEpoch++
	st.activeEpoch = l.nextEpoch
	l.updateMetricsLocked()
}

type persistedClusterDeltaLedgerReader interface {
	GetClusterDeltaLedger(context.Context, *clusteringpb.ClusterScope) (*clusteringpb.ClusterDeltaLedgerProto, bool, error)
}

// MarkScopeDirtyLocked marks in-memory scope state untrusted until reconciled from durable storage.
// Caller MUST hold LockScope(scope).
func (l *ClusterDeltaLedger) MarkScopeDirtyLocked(scope *clusteringpb.ClusterScope) {
	if l == nil || scope == nil {
		return
	}
	key := MakeClusterScopeKey(scope)
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.isScopeDroppedLocked(key, l.scopes[key]) {
		return
	}
	st := l.getOrCreateLocked(key, 1)
	st.dirty = true
}

// IsScopeDirty reports whether scope is marked dirty pending reconciliation from durable storage.
func (l *ClusterDeltaLedger) IsScopeDirty(scope *clusteringpb.ClusterScope) bool {
	if l == nil || scope == nil {
		return false
	}
	key := MakeClusterScopeKey(scope)
	l.mu.Lock()
	defer l.mu.Unlock()
	st := l.scopes[key]
	return st != nil && st.dirty
}

// ReconcileScopeFromCatalogLocked reloads the authoritative ClusterDeltaLedgerProto from catalog
// after an ambiguous or failed Catalog.Update while the caller STILL holds LockScope(scope).
// If the reload itself fails, the scope remains marked dirty so subsequent writes refuse to build
// on untrusted stale memory until reconciliation succeeds.
func (l *ClusterDeltaLedger) ReconcileScopeFromCatalogLocked(
	ctx context.Context,
	catalog metastore.DataCoordCatalog,
	scope *clusteringpb.ClusterScope,
) error {
	if l == nil || scope == nil || isNilInterface(catalog) {
		return nil
	}
	getter, ok := catalog.(persistedClusterDeltaLedgerReader)
	if !ok {
		return nil
	}

	key := MakeClusterScopeKey(scope)
	l.mu.Lock()
	wasPersisted := false
	if st := l.scopes[key]; st != nil {
		wasPersisted = st.persisted
		st.dirty = true
	} else if !l.isScopeDroppedLocked(key, nil) {
		st = l.getOrCreateLocked(key, 1)
		st.dirty = true
	}
	l.mu.Unlock()

	readCtx := ctx
	if readCtx == nil || readCtx.Err() != nil {
		var cancel context.CancelFunc
		readCtx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
	}
	persisted, exists, err := getter.GetClusterDeltaLedger(readCtx, scope)
	if err != nil {
		return err
	}
	if exists && persisted != nil {
		l.SyncScopeFromPersisted(scope, persisted, true)
		return nil
	}
	if wasPersisted {
		l.SyncScopeFromPersisted(scope, nil, false)
		return nil
	}
	l.mu.Lock()
	if st := l.scopes[key]; st != nil {
		st.dirty = false
	}
	l.mu.Unlock()
	return nil
}

// EnsureScopeSyncedLocked reconciles scope from catalog if a previous write left it dirty.
// Caller MUST hold LockScope(scope).
func (l *ClusterDeltaLedger) EnsureScopeSyncedLocked(
	ctx context.Context,
	catalog metastore.DataCoordCatalog,
	scope *clusteringpb.ClusterScope,
) error {
	if !l.IsScopeDirty(scope) {
		return nil
	}
	if isNilInterface(catalog) {
		return merr.WrapErrServiceUnavailableMsg("cluster delta ledger scope is dirty and catalog is unavailable")
	}
	if _, ok := catalog.(persistedClusterDeltaLedgerReader); !ok {
		return merr.WrapErrServiceUnavailableMsg("cluster delta ledger scope is dirty and catalog cannot read persisted ledger")
	}
	return l.ReconcileScopeFromCatalogLocked(ctx, catalog, scope)
}

// ActiveFieldIDForPartition returns the single active clustering field ID tracked in memory for
// (collectionID, partitionID, channel), or 0 if none / ambiguous. Safe to call under any lock.
func (l *ClusterDeltaLedger) ActiveFieldIDForPartition(collectionID, partitionID int64, channel string) int64 {
	if l == nil || collectionID <= 0 || partitionID <= 0 || channel == "" {
		return 0
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	var fieldID int64
	for k, st := range l.scopes {
		if k.CollectionID != collectionID || k.PartitionID != partitionID || k.Channel != channel {
			continue
		}
		if l.isScopeDroppedLocked(k, st) {
			continue
		}
		if fieldID != 0 && fieldID != k.FieldID {
			return 0
		}
		fieldID = k.FieldID
	}
	return fieldID
}

// RegisterInflight registers an in-flight cluster-affecting task (L1/L2 Shuffle, L2 Mix/ForceMerge, L2 Sort, L2 BumpSchema)
// pinned to baseSnapshotVer (> 0). Must be called before dispatching the task (and re-seeded on recovery).
func (l *ClusterDeltaLedger) RegisterInflight(scope *clusteringpb.ClusterScope, taskID int64, baseSnapshotVer int64) {
	if l == nil || scope == nil || taskID <= 0 || baseSnapshotVer <= 0 {
		return
	}
	key := MakeClusterScopeKey(scope)
	l.mu.Lock()
	defer l.mu.Unlock()
	st := l.getOrCreateLocked(key, baseSnapshotVer)
	if prev, exists := st.inflight[taskID]; !exists || baseSnapshotVer < prev {
		st.inflight[taskID] = baseSnapshotVer
	}
	l.updateMetricsLocked()
}

// UnregisterInflight removes taskID from the scope's in-flight tracker.
// On commit paths, callers MUST apply open_batch accounting BEFORE calling UnregisterInflight ("先入账后销号").
func (l *ClusterDeltaLedger) UnregisterInflight(scope *clusteringpb.ClusterScope, taskID int64) {
	if l == nil || scope == nil || taskID <= 0 {
		return
	}
	key := MakeClusterScopeKey(scope)
	l.mu.Lock()
	defer l.mu.Unlock()
	if st := l.scopes[key]; st != nil {
		delete(st.inflight, taskID)
		l.updateMetricsLocked()
	}
}

// UnregisterTaskEverywhere removes taskID across all scopes (useful when a CompactionTask cleans up without scope).
func (l *ClusterDeltaLedger) UnregisterTaskEverywhere(taskID int64) {
	if l == nil || taskID <= 0 {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	changed := false
	for _, st := range l.scopes {
		if st != nil {
			if _, ok := st.inflight[taskID]; ok {
				delete(st.inflight, taskID)
				changed = true
			}
		}
	}
	if changed {
		l.updateMetricsLocked()
	}
}

// MinInflightVersion returns min(inflight[scope]) when non-empty, or currentSnapVer when empty.
// Never returns 0 when currentSnapVer > 0, preventing physical group/centroid GC starvation.
func (l *ClusterDeltaLedger) MinInflightVersion(scope *clusteringpb.ClusterScope, currentSnapVer int64) int64 {
	if currentSnapVer <= 0 {
		currentSnapVer = 1
	}
	if l == nil || scope == nil {
		return currentSnapVer
	}
	key := MakeClusterScopeKey(scope)
	l.mu.Lock()
	defer l.mu.Unlock()
	return minInflightVersionLocked(l.scopes[key], currentSnapVer)
}

func minInflightVersionLocked(st *scopeDeltaState, currentSnapVer int64) int64 {
	if currentSnapVer <= 0 {
		currentSnapVer = 1
	}
	if st == nil || len(st.inflight) == 0 {
		return currentSnapVer
	}
	var minVer int64
	for _, v := range st.inflight {
		if v > 0 && (minVer == 0 || v < minVer) {
			minVer = v
		}
	}
	if minVer <= 0 {
		return currentSnapVer
	}
	return minVer
}

// PrepareInitAction builds the atomic conditional SaveClusterDeltaLedgerCAS action for ClusterStatsInit (V=1) publication.
// Always initializes a fresh empty ClusterDeltaLedgerProto at version (never inheriting stale SealedBatch or Open* state).
// Caller MUST hold LockScope(scope) across PrepareInitAction -> Catalog.Update -> applyFn().
func (l *ClusterDeltaLedger) PrepareInitAction(scope *clusteringpb.ClusterScope, version int64) (metastore.UpdateAction, func()) {
	if version <= 0 {
		version = 1
	}
	if l == nil || scope == nil {
		return metastore.UpdateAction{}, func() {}
	}
	key := MakeClusterScopeKey(scope)
	l.mu.Lock()
	st := l.scopes[key]
	var expectedOld *clusteringpb.ClusterDeltaLedgerProto
	if st != nil && st.persisted && !l.isScopeDroppedLocked(key, st) {
		expectedOld = cloneLedgerProto(st.ledger)
	}
	l.mu.Unlock()

	next := &clusteringpb.ClusterDeltaLedgerProto{
		ClusterStatsVersion: version,
		OpenGroupDeltas:     make(map[int64]int64),
		OpenNullDeltas:      make(map[int64]int64),
	}

	action := metastore.SaveClusterDeltaLedgerCAS(scope, expectedOld, next)
	applyFn := func() {
		l.mu.Lock()
		defer l.mu.Unlock()
		cur := l.getOrCreateLocked(key, version)
		cur.ledger = cloneLedgerProto(next)
		cur.persisted = true
		cur.dirty = false
		clear(cur.seenChangeGroups)
		l.nextEpoch++
		cur.activeEpoch = l.nextEpoch
		l.updateMetricsLocked()
	}
	return action, applyFn
}

// InitScope initializes cluster_stats_version in memory (convenience helper for unit tests without Catalog).
func (l *ClusterDeltaLedger) InitScope(scope *clusteringpb.ClusterScope, currentVer int64) {
	if l == nil || scope == nil {
		return
	}
	if currentVer <= 0 {
		currentVer = 1
	}
	key := MakeClusterScopeKey(scope)
	l.mu.Lock()
	defer l.mu.Unlock()
	st := l.scopes[key]
	if st == nil || l.isScopeDroppedLocked(key, st) {
		delete(l.scopes, key)
		st = l.getOrCreateLocked(key, currentVer)
	} else if currentVer > st.ledger.ClusterStatsVersion {
		st.ledger.ClusterStatsVersion = currentVer
	}
	l.nextEpoch++
	st.activeEpoch = l.nextEpoch
	l.updateMetricsLocked()
}

// HasDeltaLogID reports whether deltaLogID is already recorded in open_delta_log_ids or sealed_batch.delta_log_ids.
func (l *ClusterDeltaLedger) HasDeltaLogID(scope *clusteringpb.ClusterScope, deltaLogID int64) bool {
	if l == nil || scope == nil || deltaLogID <= 0 {
		return false
	}
	key := MakeClusterScopeKey(scope)
	l.mu.Lock()
	defer l.mu.Unlock()
	st := l.scopes[key]
	if st == nil || st.ledger == nil {
		return false
	}
	if slices.Contains(st.ledger.GetOpenDeltaLogIds(), deltaLogID) {
		return true
	}
	if sb := st.ledger.GetSealedBatch(); sb != nil && slices.Contains(sb.GetDeltaLogIds(), deltaLogID) {
		return true
	}
	return false
}

// PrepareCommit folds one pure inline ClusterDeltaCommit into open_batch with zero object-storage I/O.
// When baseSnapshotVer < activeSnapshotVer (or activeSnapshotVer <= 0, e.g. post-Truncate stale compaction),
// PrepareCommit returns (_, false, noop) to silently discard stale deltas while letting segment metadata commit proceed.
// Caller MUST hold LockScope(scope) across PrepareCommit -> Catalog.Update -> applyFn().
func (l *ClusterDeltaLedger) PrepareCommit(
	scope *clusteringpb.ClusterScope,
	activeSnapshotVer int64,
	changeGroupID int64,
	commit *model.ClusterDeltaCommit,
) (metastore.UpdateAction, bool, func()) {
	noop := func() {}
	if l == nil || commit == nil {
		return metastore.UpdateAction{}, false, noop
	}
	if scope == nil {
		scope = commit.Scope
	}
	if scope == nil {
		return metastore.UpdateAction{}, false, noop
	}
	if activeSnapshotVer <= 0 || commit.BaseSnapshotVersion <= 0 || commit.BaseSnapshotVersion < activeSnapshotVer {
		return metastore.UpdateAction{}, false, noop
	}
	deltaLogIDs := commit.AllDeltaLogIDs()
	if len(deltaLogIDs) == 0 && len(commit.GroupRowDeltas) == 0 && len(commit.NullRowDeltas) == 0 && commit.ChangedRows <= 0 {
		return metastore.UpdateAction{}, false, noop
	}

	key := MakeClusterScopeKey(scope)
	initVer := max(activeSnapshotVer, commit.BaseSnapshotVersion)
	l.mu.Lock()
	if l.isScopeDroppedLocked(key, l.scopes[key]) {
		l.mu.Unlock()
		return metastore.UpdateAction{}, false, noop
	}
	st := l.getOrCreateLocked(key, initVer)
	if changeGroupID > 0 {
		if _, dup := st.seenChangeGroups[changeGroupID]; dup {
			l.mu.Unlock()
			return metastore.UpdateAction{}, false, noop
		}
	}
	var newLogIDs []int64
	for _, logID := range deltaLogIDs {
		if slices.Contains(st.ledger.GetOpenDeltaLogIds(), logID) ||
			(st.ledger.GetSealedBatch() != nil && slices.Contains(st.ledger.GetSealedBatch().GetDeltaLogIds(), logID)) {
			continue
		}
		newLogIDs = append(newLogIDs, logID)
	}
	if len(deltaLogIDs) > 0 && len(newLogIDs) == 0 {
		l.mu.Unlock()
		return metastore.UpdateAction{}, false, noop
	}
	next := cloneLedgerProto(st.ledger)
	l.mu.Unlock()

	if len(newLogIDs) > 0 {
		next.OpenDeltaLogIds = append(next.OpenDeltaLogIds, newLogIDs...)
	}
	if commit.ChangedRows > 0 {
		next.OpenChangedRows += commit.ChangedRows
	}
	foldSignedDeltaMap(next.OpenGroupDeltas, commit.GroupRowDeltas)
	foldSignedDeltaMap(next.OpenNullDeltas, commit.NullRowDeltas)

	action := metastore.SaveClusterDeltaLedger(scope, next)
	applyFn := func() {
		l.mu.Lock()
		defer l.mu.Unlock()
		if l.isScopeDroppedLocked(key, l.scopes[key]) {
			return
		}
		cur := l.getOrCreateLocked(key, initVer)
		cur.ledger = cloneLedgerProto(next)
		cur.persisted = true
		cur.dirty = false
		if changeGroupID > 0 {
			if len(cur.seenChangeGroups) > 8192 {
				clear(cur.seenChangeGroups)
			}
			cur.seenChangeGroups[changeGroupID] = struct{}{}
		}
		l.updateMetricsLocked()
	}
	return action, true, applyFn
}

// RecordCommit applies a ClusterDeltaCommit directly in memory (convenience helper for unit tests without Catalog).
func (l *ClusterDeltaLedger) RecordCommit(changeGroupID int64, activeSnapshotVer int64, commit *model.ClusterDeltaCommit) bool {
	if l == nil || commit == nil || commit.Scope == nil {
		return false
	}
	unlock := l.LockScope(commit.Scope)
	defer unlock()
	_, ok, applyFn := l.PrepareCommit(commit.Scope, activeSnapshotVer, changeGroupID, commit)
	if !ok {
		return false
	}
	applyFn()
	return true
}

func foldSignedDeltaMap(dst, src map[int64]int64) {
	for gid, delta := range src {
		if gid <= 0 || delta == 0 {
			continue
		}
		v := dst[gid] + delta
		if v == 0 {
			delete(dst, gid)
		} else {
			dst[gid] = v
		}
	}
}

// PeekOpenBatch returns an immutable snapshot of open_batch and sealed_batch state for Refresh trigger checks.
func (l *ClusterDeltaLedger) PeekOpenBatch(scope *clusteringpb.ClusterScope, currentSnapVer int64) OpenDeltaBatchSnapshot {
	if l == nil || scope == nil {
		return OpenDeltaBatchSnapshot{
			ClusterStatsVersion: max(currentSnapVer, 1),
			MinInflightVer:      max(currentSnapVer, 1),
		}
	}
	key := MakeClusterScopeKey(scope)
	l.mu.Lock()
	defer l.mu.Unlock()
	st := l.scopes[key]
	if st == nil || st.ledger == nil {
		return OpenDeltaBatchSnapshot{
			ClusterStatsVersion: max(currentSnapVer, 1),
			MinInflightVer:      minInflightVersionLocked(st, currentSnapVer),
		}
	}
	groupDeltas := make(map[int64]int64, len(st.ledger.GetOpenGroupDeltas()))
	for k, v := range st.ledger.GetOpenGroupDeltas() {
		groupDeltas[k] = v
	}
	nullDeltas := make(map[int64]int64, len(st.ledger.GetOpenNullDeltas()))
	for k, v := range st.ledger.GetOpenNullDeltas() {
		nullDeltas[k] = v
	}
	snap := OpenDeltaBatchSnapshot{
		ClusterStatsVersion: st.ledger.GetClusterStatsVersion(),
		OpenFileCount:       len(st.ledger.GetOpenDeltaLogIds()),
		OpenChangedRows:     st.ledger.GetOpenChangedRows(),
		OpenGroupDeltas:     groupDeltas,
		OpenNullDeltas:      nullDeltas,
		MinInflightVer:      minInflightVersionLocked(st, currentSnapVer),
	}
	if sb := st.ledger.GetSealedBatch(); sb != nil {
		snap.HasSealed = true
		snap.SealedVersion = sb.GetClusterStatsVersion()
	}
	return snap
}

// GetSealedBatch returns a deep copy of the scope's frozen SealedDeltaBatchProto (or nil if none).
func (l *ClusterDeltaLedger) GetSealedBatch(scope *clusteringpb.ClusterScope) *clusteringpb.SealedDeltaBatchProto {
	if l == nil || scope == nil {
		return nil
	}
	key := MakeClusterScopeKey(scope)
	l.mu.Lock()
	defer l.mu.Unlock()
	st := l.scopes[key]
	if st == nil || st.ledger == nil || st.ledger.GetSealedBatch() == nil {
		return nil
	}
	return proto.Clone(st.ledger.GetSealedBatch()).(*clusteringpb.SealedDeltaBatchProto)
}

// SealForRefresh atomically freezes open_batch into sealed_batch for currentSnapVer, advances
// cluster_stats_version = currentSnapVer + 1 on the fresh open bucket, and persists the updated
// ClusterDeltaLedgerProto to Etcd (when catalog != nil). If sealed_batch for currentSnapVer already
// exists (e.g. Refresh retry after crash), returns that exact frozen sealed_batch idempotently
// without overwriting its frozen min_inflight_version. A stale request after publication returns (nil, nil).
func (l *ClusterDeltaLedger) SealForRefresh(
	ctx context.Context,
	catalog metastore.DataCoordCatalog,
	scope *clusteringpb.ClusterScope,
	currentSnapVer int64,
) (*clusteringpb.SealedDeltaBatchProto, error) {
	if l == nil || scope == nil || currentSnapVer <= 0 {
		return nil, nil
	}
	unlock := l.LockScope(scope)
	defer unlock()

	if err := l.EnsureScopeSyncedLocked(ctx, catalog, scope); err != nil {
		return nil, err
	}

	key := MakeClusterScopeKey(scope)
	cutoverStart := time.Now()
	l.mu.Lock()
	if l.isScopeDroppedLocked(key, l.scopes[key]) {
		l.mu.Unlock()
		return nil, nil
	}
	st := l.getOrCreateLocked(key, currentSnapVer)
	if sb := st.ledger.GetSealedBatch(); sb != nil {
		if sb.GetClusterStatsVersion() == currentSnapVer {
			out := proto.Clone(sb).(*clusteringpb.SealedDeltaBatchProto)
			l.mu.Unlock()
			return out, nil
		}
		if sb.GetClusterStatsVersion() > currentSnapVer {
			l.mu.Unlock()
			return nil, nil
		}
	}

	if st.ledger.GetClusterStatsVersion() > currentSnapVer {
		l.mu.Unlock()
		return nil, nil
	}

	var expectedOld *clusteringpb.ClusterDeltaLedgerProto
	if st.persisted {
		expectedOld = cloneLedgerProto(st.ledger)
	}

	minInflight := minInflightVersionLocked(st, currentSnapVer)
	if minInflight > currentSnapVer {
		minInflight = currentSnapVer
	}
	next := cloneLedgerProto(st.ledger)
	sealed := next.GetSealedBatch()
	if sealed == nil {
		sealed = &clusteringpb.SealedDeltaBatchProto{
			ClusterStatsVersion: currentSnapVer,
			MinInflightVersion:  minInflight,
			SealedGroupDeltas:   make(map[int64]int64, len(next.GetOpenGroupDeltas())),
			SealedNullDeltas:    make(map[int64]int64, len(next.GetOpenNullDeltas())),
		}
	} else {
		sealed.ClusterStatsVersion = currentSnapVer
		if sealed.MinInflightVersion <= 0 || minInflight < sealed.MinInflightVersion {
			sealed.MinInflightVersion = minInflight
		}
		if sealed.SealedGroupDeltas == nil {
			sealed.SealedGroupDeltas = make(map[int64]int64)
		}
		if sealed.SealedNullDeltas == nil {
			sealed.SealedNullDeltas = make(map[int64]int64)
		}
	}
	sealed.DeltaLogIds = append(sealed.DeltaLogIds, next.GetOpenDeltaLogIds()...)
	foldSignedDeltaMap(sealed.SealedGroupDeltas, next.GetOpenGroupDeltas())
	foldSignedDeltaMap(sealed.SealedNullDeltas, next.GetOpenNullDeltas())

	next.SealedBatch = sealed
	next.ClusterStatsVersion = currentSnapVer + 1
	next.OpenDeltaLogIds = nil
	next.OpenChangedRows = 0
	next.OpenGroupDeltas = make(map[int64]int64)
	next.OpenNullDeltas = make(map[int64]int64)
	l.mu.Unlock()

	cutoverUs := time.Since(cutoverStart).Microseconds()
	metrics.ClusterRefreshCutoverLockDurationUs.WithLabelValues().Observe(float64(cutoverUs))

	if catalog != nil {
		if err := catalog.Update(ctx, metastore.SaveClusterDeltaLedgerCAS(scope, expectedOld, next)); err != nil {
			if recErr := l.ReconcileScopeFromCatalogLocked(ctx, catalog, scope); recErr == nil {
				l.mu.Lock()
				cur := l.scopes[key]
				if cur == nil || l.isScopeDroppedLocked(key, cur) {
					l.mu.Unlock()
					return nil, nil
				}
				if sb := cur.ledger.GetSealedBatch(); sb != nil {
					if sb.GetClusterStatsVersion() == currentSnapVer {
						out := proto.Clone(sb).(*clusteringpb.SealedDeltaBatchProto)
						l.mu.Unlock()
						return out, nil
					}
					if sb.GetClusterStatsVersion() > currentSnapVer {
						l.mu.Unlock()
						return nil, nil
					}
				}
				if cur.ledger.GetClusterStatsVersion() > currentSnapVer {
					l.mu.Unlock()
					return nil, nil
				}
				l.mu.Unlock()
			}
			return nil, err
		}
	}

	l.mu.Lock()
	if l.isScopeDroppedLocked(key, l.scopes[key]) {
		l.mu.Unlock()
		return nil, nil
	}
	cur := l.getOrCreateLocked(key, currentSnapVer+1)
	cur.ledger = cloneLedgerProto(next)
	if catalog != nil {
		cur.persisted = true
	}
	cur.dirty = false
	l.updateMetricsLocked()
	out := proto.Clone(cur.ledger.GetSealedBatch()).(*clusteringpb.SealedDeltaBatchProto)
	l.mu.Unlock()
	return out, nil
}

// PreparePublishRefreshAction builds a conditional SaveClusterDeltaLedgerCAS(scope, expectedOld, next)
// action (requiring sealed_batch.cluster_stats_version == consumedVer, clearing sealed_batch = nil,
// advancing cluster_stats_version = publishedVer while preserving concurrent open_* fields!).
// Caller MUST hold LockScope(scope) across PreparePublishRefreshAction -> Catalog.Update -> applyFn().
func (l *ClusterDeltaLedger) PreparePublishRefreshAction(
	scope *clusteringpb.ClusterScope,
	publishedVer int64,
	consumedVer int64,
) (metastore.UpdateAction, []int64, func(), error) {
	if l == nil || scope == nil {
		return metastore.UpdateAction{}, nil, nil, merr.WrapErrParameterInvalidMsg("nil cluster delta ledger or scope")
	}
	if publishedVer <= 0 || consumedVer <= 0 || publishedVer <= consumedVer {
		return metastore.UpdateAction{}, nil, nil, merr.WrapErrParameterInvalidMsg(
			"invalid refresh publish versions (published=%d, consumed=%d)", publishedVer, consumedVer)
	}
	key := MakeClusterScopeKey(scope)
	l.mu.Lock()
	st := l.scopes[key]
	if st == nil || st.ledger == nil {
		l.mu.Unlock()
		return metastore.UpdateAction{}, nil, nil, merr.WrapErrDataIntegrityMsg(
			"cluster delta ledger missing for scope on refresh publish V=%d", publishedVer)
	}
	sb := st.ledger.GetSealedBatch()
	if sb == nil || sb.GetClusterStatsVersion() != consumedVer {
		var actualVer int64
		if sb != nil {
			actualVer = sb.GetClusterStatsVersion()
		}
		l.mu.Unlock()
		return metastore.UpdateAction{}, nil, nil, merr.WrapErrDataIntegrityMsg(
			"cluster delta ledger sealed batch version mismatch: expected %d, got %d", consumedVer, actualVer)
	}
	expectedOld := cloneLedgerProto(st.ledger)
	next := cloneLedgerProto(st.ledger)
	reclaimIDs := append([]int64(nil), sb.GetDeltaLogIds()...)
	next.SealedBatch = nil
	next.ClusterStatsVersion = publishedVer
	l.mu.Unlock()

	action := metastore.SaveClusterDeltaLedgerCAS(scope, expectedOld, next)
	applyFn := func() {
		l.mu.Lock()
		defer l.mu.Unlock()
		cur := l.getOrCreateLocked(key, publishedVer)
		cur.ledger = cloneLedgerProto(next)
		cur.persisted = true
		cur.dirty = false
		if len(cur.seenChangeGroups) > 8192 {
			clear(cur.seenChangeGroups)
		}
		l.updateMetricsLocked()
	}
	return action, reclaimIDs, applyFn, nil
}

// OnSnapshotPublished clears sealed_batch in memory (convenience helper for unit tests without Catalog).
func (l *ClusterDeltaLedger) OnSnapshotPublished(scope *clusteringpb.ClusterScope, publishedVer int64, consumedVer int64) []int64 {
	if l == nil || scope == nil {
		return nil
	}
	unlock := l.LockScope(scope)
	defer unlock()
	_, ids, applyFn, err := l.PreparePublishRefreshAction(scope, publishedVer, consumedVer)
	if err != nil {
		return nil
	}
	applyFn()
	return ids
}

// ProtectedDeltaLogIDs returns all delta_log_ids currently pinned by open_batch or sealed_batch across all scopes.
func (l *ClusterDeltaLedger) ProtectedDeltaLogIDs() map[int64]struct{} {
	logIDs := make(map[int64]struct{})
	if l == nil {
		return logIDs
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, st := range l.scopes {
		if st == nil || st.ledger == nil {
			continue
		}
		for _, id := range st.ledger.GetOpenDeltaLogIds() {
			logIDs[id] = struct{}{}
		}
		if sb := st.ledger.GetSealedBatch(); sb != nil {
			for _, id := range sb.GetDeltaLogIds() {
				logIDs[id] = struct{}{}
			}
		}
	}
	return logIDs
}

// DropScope clears all in-memory ledger state for one scope, serialized against LockScope.
func (l *ClusterDeltaLedger) DropScope(scope *clusteringpb.ClusterScope) {
	if l == nil || scope == nil {
		return
	}
	key := MakeClusterScopeKey(scope)
	l.commitLocks.Lock(key)
	defer l.commitLocks.Unlock(key)

	l.mu.Lock()
	defer l.mu.Unlock()
	l.nextEpoch++
	l.scopeDropEpoch[key] = l.nextEpoch
	delete(l.scopes, key)
	l.updateMetricsLocked()
}

// DropCollection clears all in-memory ledger state for collectionID (serialized against per-scope
// commitLocks so any in-flight SealForRefresh/PrepareCommit drains before returning) and returns dropped scopes.
func (l *ClusterDeltaLedger) DropCollection(collectionID int64) []*clusteringpb.ClusterScope {
	dropped, _ := l.DropCollectionWithCatalog(context.Background(), nil, collectionID)
	return dropped
}

// DropCollectionWithCatalog atomically advances the collection drop epoch, acquires sorted per-scope
// commitLocks across all tracked and actively-locked scopes of collectionID, deletes durable Etcd ledger keys
// under those locks (when catalog != nil), and clears in-memory state only after the durable delete succeeds.
func (l *ClusterDeltaLedger) DropCollectionWithCatalog(
	ctx context.Context,
	catalog metastore.DataCoordCatalog,
	collectionID int64,
) ([]*clusteringpb.ClusterScope, error) {
	if l == nil || collectionID <= 0 {
		return nil, nil
	}
	l.mu.Lock()
	l.nextEpoch++
	l.collectionDropEpoch[collectionID] = l.nextEpoch
	keySet := make(map[ClusterScopeKey]struct{})
	for k := range l.scopes {
		if k.CollectionID == collectionID {
			keySet[k] = struct{}{}
		}
	}
	for k, cnt := range l.activeLocks {
		if cnt > 0 && k.CollectionID == collectionID {
			keySet[k] = struct{}{}
		}
	}
	keys := make([]ClusterScopeKey, 0, len(keySet))
	for k := range keySet {
		keys = append(keys, k)
	}
	l.mu.Unlock()

	slices.SortFunc(keys, compareClusterScopeKey)
	for _, k := range keys {
		l.commitLocks.Lock(k)
	}
	defer func() {
		for i := len(keys) - 1; i >= 0; i-- {
			l.commitLocks.Unlock(keys[i])
		}
	}()

	if !isNilInterface(catalog) {
		if err := catalog.Update(ctx, metastore.DeleteCollectionClusterDeltaLedgers(collectionID)); err != nil {
			return nil, err
		}
	}

	l.mu.Lock()
	defer l.mu.Unlock()
	l.nextEpoch++
	l.collectionDropEpoch[collectionID] = l.nextEpoch
	var dropped []*clusteringpb.ClusterScope
	for k := range l.scopes {
		if k.CollectionID == collectionID {
			dropped = append(dropped, k.ToProto())
			delete(l.scopes, k)
		}
	}
	for k := range l.scopeDropEpoch {
		if k.CollectionID == collectionID {
			delete(l.scopeDropEpoch, k)
		}
	}
	for pk := range l.partitionDropEpoch {
		if pk.CollectionID == collectionID {
			delete(l.partitionDropEpoch, pk)
		}
	}
	if len(dropped) > 0 {
		l.updateMetricsLocked()
	}
	return dropped, nil
}

// DropPartitions clears all in-memory ledger state for partitionIDs in collectionID (serialized
// against per-scope commitLocks) and returns dropped scopes.
func (l *ClusterDeltaLedger) DropPartitions(collectionID int64, partitionIDs ...int64) []*clusteringpb.ClusterScope {
	dropped, _ := l.DropPartitionsWithCatalog(context.Background(), nil, collectionID, partitionIDs...)
	return dropped
}

// DropPartitionsWithCatalog atomically advances the partition drop epochs, acquires sorted per-scope
// commitLocks across all tracked and actively-locked scopes of partitionIDs, deletes durable Etcd ledger keys
// under those locks (when catalog != nil), and clears in-memory state only after the durable delete succeeds.
func (l *ClusterDeltaLedger) DropPartitionsWithCatalog(
	ctx context.Context,
	catalog metastore.DataCoordCatalog,
	collectionID int64,
	partitionIDs ...int64,
) ([]*clusteringpb.ClusterScope, error) {
	if l == nil || collectionID <= 0 || len(partitionIDs) == 0 {
		return nil, nil
	}
	partSet := make(map[int64]struct{}, len(partitionIDs))
	for _, pid := range partitionIDs {
		partSet[pid] = struct{}{}
	}

	l.mu.Lock()
	l.nextEpoch++
	ep := l.nextEpoch
	for pid := range partSet {
		l.partitionDropEpoch[clusterPartitionDropKey{CollectionID: collectionID, PartitionID: pid}] = ep
	}
	keySet := make(map[ClusterScopeKey]struct{})
	for k := range l.scopes {
		if k.CollectionID == collectionID {
			if _, ok := partSet[k.PartitionID]; ok {
				keySet[k] = struct{}{}
			}
		}
	}
	for k, cnt := range l.activeLocks {
		if cnt > 0 && k.CollectionID == collectionID {
			if _, ok := partSet[k.PartitionID]; ok {
				keySet[k] = struct{}{}
			}
		}
	}
	keys := make([]ClusterScopeKey, 0, len(keySet))
	for k := range keySet {
		keys = append(keys, k)
	}
	l.mu.Unlock()

	slices.SortFunc(keys, compareClusterScopeKey)
	for _, k := range keys {
		l.commitLocks.Lock(k)
	}
	defer func() {
		for i := len(keys) - 1; i >= 0; i-- {
			l.commitLocks.Unlock(keys[i])
		}
	}()

	if !isNilInterface(catalog) {
		actions := make([]metastore.UpdateAction, 0, len(partitionIDs))
		for _, pid := range partitionIDs {
			actions = append(actions, metastore.DeletePartitionClusterDeltaLedgers(collectionID, pid))
		}
		if err := catalog.Update(ctx, actions...); err != nil {
			return nil, err
		}
	}

	l.mu.Lock()
	defer l.mu.Unlock()
	l.nextEpoch++
	ep = l.nextEpoch
	for pid := range partSet {
		l.partitionDropEpoch[clusterPartitionDropKey{CollectionID: collectionID, PartitionID: pid}] = ep
	}
	var dropped []*clusteringpb.ClusterScope
	for k := range l.scopes {
		if k.CollectionID == collectionID {
			if _, ok := partSet[k.PartitionID]; ok {
				dropped = append(dropped, k.ToProto())
				delete(l.scopes, k)
			}
		}
	}
	if len(dropped) > 0 {
		l.updateMetricsLocked()
	}
	return dropped, nil
}

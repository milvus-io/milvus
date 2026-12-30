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
	HasSealed           bool
	SealedVersion       int64
}

type clusterPartitionDropKey struct {
	CollectionID int64
	PartitionID  int64
}

type scopeDeltaState struct {
	ledger           *clusteringpb.ClusterDeltaLedgerProto
	persisted        bool
	activeEpoch      uint64
	seenChangeGroups map[int64]struct{}
}

// ClusterDeltaLedger implements the pure inline Etcd-persisted double-buffer delta ledger
// (clusteringpb.ClusterDeltaLedgerProto):
//   - Lock hierarchy: segmentManifestLocks -> DataView state.mu -> segmentLocks -> groupMu -> commitLocks[scope] -> mu.
//   - Inside commitLocks[scope], never acquires DataView, segment, CompactionTaskMeta, or group locks.
//   - Zero S3 rolling manifest I/O: all delta_log_ids are stored inline as packed int64s.
//   - Guarantees single-EtcdTxn atomic commit alongside DataView and SegmentChangeGroup.
type ClusterDeltaLedger struct {
	commitLocks         *lock.KeyLock[ClusterScopeKey]
	mu                  sync.Mutex
	nextEpoch           uint64
	scopes              map[ClusterScopeKey]*scopeDeltaState
	activeLocks         map[ClusterScopeKey]int
	droppingCollections map[int64]int
	droppingPartitions  map[clusterPartitionDropKey]int
	collectionDropEpoch map[int64]uint64
	partitionDropEpoch  map[clusterPartitionDropKey]uint64
	scopeDropEpoch      map[ClusterScopeKey]uint64
}

func NewClusterDeltaLedger() *ClusterDeltaLedger {
	return &ClusterDeltaLedger{
		commitLocks:         lock.NewKeyLock[ClusterScopeKey](),
		scopes:              make(map[ClusterScopeKey]*scopeDeltaState),
		activeLocks:         make(map[ClusterScopeKey]int),
		droppingCollections: make(map[int64]int),
		droppingPartitions:  make(map[clusterPartitionDropKey]int),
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

func (l *ClusterDeltaLedger) isScopeDroppingLocked(key ClusterScopeKey) bool {
	if l.droppingCollections[key.CollectionID] > 0 {
		return true
	}
	if l.droppingPartitions[clusterPartitionDropKey{CollectionID: key.CollectionID, PartitionID: key.PartitionID}] > 0 {
		return true
	}
	return false
}

func (l *ClusterDeltaLedger) isScopeDroppedByEpochLocked(key ClusterScopeKey, st *scopeDeltaState) bool {
	dropEp := l.dropEpochForKeyLocked(key)
	if dropEp == 0 {
		return false
	}
	if st == nil {
		return true
	}
	return st.activeEpoch < dropEp
}

func (l *ClusterDeltaLedger) isScopeDroppedLocked(key ClusterScopeKey, st *scopeDeltaState) bool {
	return l.isScopeDroppingLocked(key) || l.isScopeDroppedByEpochLocked(key, st)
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
	if initVer <= 0 {
		initVer = 1
	}
	st := l.scopes[key]
	if st == nil {
		st = &scopeDeltaState{
			ledger:           &clusteringpb.ClusterDeltaLedgerProto{ClusterStatsVersion: initVer, OpenGroupDeltas: make(map[int64]int64)},
			seenChangeGroups: make(map[int64]struct{}),
		}
		l.scopes[key] = st
	} else if st.ledger == nil {
		st.ledger = &clusteringpb.ClusterDeltaLedgerProto{ClusterStatsVersion: initVer, OpenGroupDeltas: make(map[int64]int64)}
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
	if p.SealedBatch != nil {
		if p.SealedBatch.SealedGroupDeltas == nil {
			p.SealedBatch.SealedGroupDeltas = make(map[int64]int64)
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
	for _, st := range l.scopes {
		if st == nil || st.ledger == nil {
			continue
		}
		files := len(st.ledger.GetOpenDeltaLogIds())
		if files > maxOpenFiles {
			maxOpenFiles = files
		}
		if st.ledger.GetOpenChangedRows() > maxOpenChangedRows {
			maxOpenChangedRows = st.ledger.GetOpenChangedRows()
		}
	}
	metrics.ClusterOpenBatchDeltaFiles.WithLabelValues().Set(float64(maxOpenFiles))
	metrics.ClusterOpenBatchChangedRows.WithLabelValues().Set(float64(maxOpenChangedRows))
}

// LoadPersisted populates in-memory state from persisted Etcd ClusterDeltaLedgerRecord entries during NewMeta startup.
func (l *ClusterDeltaLedger) LoadPersisted(records []*metastore.ClusterDeltaLedgerRecord) {
	if l == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, rec := range records {
		if rec == nil || rec.Scope == nil || rec.Ledger == nil {
			continue
		}
		key := MakeClusterScopeKey(rec.Scope)
		st := l.getOrCreateLocked(key, rec.Ledger.GetClusterStatsVersion())
		st.ledger = cloneLedgerProto(rec.Ledger)
		if st.ledger.ClusterStatsVersion <= 0 {
			st.ledger.ClusterStatsVersion = 1
		}
		st.persisted = true
		l.nextEpoch++
		st.activeEpoch = l.nextEpoch
	}
	l.updateMetricsLocked()
}

func normalizePositiveIDs(ids []int64) []int64 {
	var clean []int64
	for _, id := range ids {
		if id > 0 {
			clean = append(clean, id)
		}
	}
	if len(clean) == 0 {
		return nil
	}
	slices.Sort(clean)
	return slices.Compact(clean)
}

// PrepareInitAction builds the idempotent SaveClusterDeltaLedger action for ClusterStatsInit (V=1) publication.
// Always initializes a fresh empty ClusterDeltaLedgerProto at version (never inheriting stale SealedBatch or Open* state).
// Caller MUST hold DataView state.mu -> groupMu -> LockScope(scope) across PrepareInitAction -> UpdateAtomic -> applyFn().
func (l *ClusterDeltaLedger) PrepareInitAction(scope *clusteringpb.ClusterScope, version int64) (metastore.UpdateAction, func(), error) {
	if version <= 0 {
		version = 1
	}
	if l == nil || scope == nil {
		return metastore.UpdateAction{}, func() {}, merr.WrapErrParameterInvalidMsg("nil cluster delta ledger or scope")
	}
	key := MakeClusterScopeKey(scope)
	l.mu.Lock()
	if l.isScopeDroppingLocked(key) {
		l.mu.Unlock()
		return metastore.UpdateAction{}, func() {}, merr.WrapErrDataIntegrityMsg("cluster scope is concurrently dropping during Init publish")
	}
	l.mu.Unlock()

	next := &clusteringpb.ClusterDeltaLedgerProto{
		ClusterStatsVersion: version,
		OpenGroupDeltas:     make(map[int64]int64),
	}

	action := metastore.SaveClusterDeltaLedger(scope, next)
	applyFn := func() {
		l.mu.Lock()
		defer l.mu.Unlock()
		cur := l.getOrCreateLocked(key, version)
		cur.ledger = cloneLedgerProto(next)
		cur.persisted = true
		clear(cur.seenChangeGroups)
		l.nextEpoch++
		cur.activeEpoch = l.nextEpoch
		l.updateMetricsLocked()
	}
	return action, applyFn, nil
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
	if l.isScopeDroppingLocked(key) {
		return
	}
	st := l.scopes[key]
	if st == nil || l.isScopeDroppedLocked(key, st) {
		if st != nil {
			st.ledger = nil
			clear(st.seenChangeGroups)
		}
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

// PrepareCommit folds one pure inline ClusterChangeState delta payload into open_batch with zero object-storage I/O.
// When baseSnapshotVer < activeSnapshotVer (or activeSnapshotVer <= 0, e.g. post-Truncate stale compaction),
// PrepareCommit returns (_, false, noop) to silently discard stale deltas while letting segment metadata commit proceed.
// Caller MUST hold LockScope(scope) across PrepareCommit -> Catalog.UpdateAtomic -> applyFn().
func (l *ClusterDeltaLedger) PrepareCommit(
	scope *clusteringpb.ClusterScope, activeSnapshotVer, changeGroupID int64, commit *model.ClusterChangeState,
) (metastore.UpdateAction, bool, func()) {
	noop := func() {}
	if l == nil || commit == nil {
		return metastore.UpdateAction{}, false, noop
	}
	if scope == nil {
		scope = commit.Scope()
	}
	baseVer := commit.EffectiveBaseVersion()
	if scope == nil || activeSnapshotVer <= 0 || baseVer <= 0 || baseVer < activeSnapshotVer {
		return metastore.UpdateAction{}, false, noop
	}
	var deltaLogIDs []int64
	if commit.DeltaLogID > 0 {
		deltaLogIDs = []int64{commit.DeltaLogID}
	}
	if len(deltaLogIDs) == 0 && len(commit.GroupRowDeltas) == 0 && commit.ChangedRows <= 0 {
		return metastore.UpdateAction{}, false, noop
	}

	key := MakeClusterScopeKey(scope)
	initVer := max(activeSnapshotVer, baseVer)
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

	action := metastore.SaveClusterDeltaLedger(scope, next)
	applyFn := func() {
		l.mu.Lock()
		defer l.mu.Unlock()
		if l.isScopeDroppedByEpochLocked(key, l.scopes[key]) {
			return
		}
		cur := l.getOrCreateLocked(key, initVer)
		cur.ledger = cloneLedgerProto(next)
		cur.persisted = true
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

// RecordCommit applies a ClusterChangeState delta payload directly in memory (convenience helper for unit tests without Catalog).
func (l *ClusterDeltaLedger) RecordCommit(changeGroupID, activeSnapshotVer int64, commit *model.ClusterChangeState) bool {
	if l == nil || commit == nil || commit.Scope() == nil {
		return false
	}
	scope := commit.Scope()
	unlock := l.LockScope(scope)
	defer unlock()
	_, ok, applyFn := l.PrepareCommit(scope, activeSnapshotVer, changeGroupID, commit)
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
		return OpenDeltaBatchSnapshot{ClusterStatsVersion: max(currentSnapVer, 1)}
	}
	key := MakeClusterScopeKey(scope)
	l.mu.Lock()
	defer l.mu.Unlock()
	st := l.scopes[key]
	if st == nil || st.ledger == nil {
		return OpenDeltaBatchSnapshot{ClusterStatsVersion: max(currentSnapVer, 1)}
	}
	groupDeltas := make(map[int64]int64, len(st.ledger.GetOpenGroupDeltas()))
	for k, v := range st.ledger.GetOpenGroupDeltas() {
		groupDeltas[k] = v
	}
	snap := OpenDeltaBatchSnapshot{
		ClusterStatsVersion: st.ledger.GetClusterStatsVersion(),
		OpenFileCount:       len(st.ledger.GetOpenDeltaLogIds()),
		OpenChangedRows:     st.ledger.GetOpenChangedRows(),
		OpenGroupDeltas:     groupDeltas,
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

// SealForRefresh atomically freezes open_batch into sealed_batch for currentSnapVer using the
// lock-externally pulled minInflightVer, advances cluster_stats_version = currentSnapVer + 1 on
// the fresh open bucket, and persists the updated ClusterDeltaLedgerProto to Etcd (when catalog != nil).
// If sealed_batch for currentSnapVer already exists (e.g. Refresh retry after crash), returns that
// exact frozen sealed_batch idempotently without overwriting its frozen min_inflight_version.
func (l *ClusterDeltaLedger) SealForRefresh(
	ctx context.Context,
	catalog metastore.GenericCatalog,
	scope *clusteringpb.ClusterScope,
	currentSnapVer int64,
	minInflightVer int64,
) (*clusteringpb.SealedDeltaBatchProto, error) {
	if l == nil || scope == nil || currentSnapVer <= 0 {
		return nil, nil
	}
	if minInflightVer <= 0 || minInflightVer > currentSnapVer {
		minInflightVer = currentSnapVer
	}
	unlock := l.LockScope(scope)
	defer unlock()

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
		l.mu.Unlock()
		return nil, nil
	}

	if st.ledger.GetClusterStatsVersion() != currentSnapVer {
		l.mu.Unlock()
		return nil, nil
	}
	capturedDropEp := l.dropEpochForKeyLocked(key)
	capturedActiveEp := st.activeEpoch

	next := cloneLedgerProto(st.ledger)
	sealed := &clusteringpb.SealedDeltaBatchProto{
		ClusterStatsVersion: currentSnapVer,
		MinInflightVersion:  minInflightVer,
		SealedGroupDeltas:   make(map[int64]int64, len(next.GetOpenGroupDeltas())),
	}
	sealed.DeltaLogIds = append(sealed.DeltaLogIds, next.GetOpenDeltaLogIds()...)
	foldSignedDeltaMap(sealed.SealedGroupDeltas, next.GetOpenGroupDeltas())
	next.SealedBatch = sealed
	next.ClusterStatsVersion = currentSnapVer + 1
	next.OpenDeltaLogIds = nil
	next.OpenChangedRows = 0
	next.OpenGroupDeltas = make(map[int64]int64)
	l.mu.Unlock()

	cutoverUs := time.Since(cutoverStart).Microseconds()
	metrics.ClusterRefreshCutoverLockDurationUs.WithLabelValues().Observe(float64(cutoverUs))
	metrics.ClusterInflightMinVersion.WithLabelValues().Set(float64(minInflightVer))

	if catalog != nil {
		if ctx == nil {
			ctx = context.Background()
		}
		actions := []metastore.UpdateAction{metastore.SaveClusterDeltaLedger(scope, next)}
		if err := retryUntilDone(ctx, func() error {
			return catalog.UpdateAtomic(ctx, actions...)
		}); err != nil {
			return nil, err
		}
	}

	l.mu.Lock()
	cur := l.scopes[key]
	if cur == nil || l.isScopeDroppedByEpochLocked(key, cur) ||
		l.dropEpochForKeyLocked(key) != capturedDropEp || cur.activeEpoch != capturedActiveEp {
		l.mu.Unlock()
		return nil, nil
	}
	cur.ledger = cloneLedgerProto(next)
	if catalog != nil {
		cur.persisted = true
	}
	l.updateMetricsLocked()
	out := proto.Clone(cur.ledger.GetSealedBatch()).(*clusteringpb.SealedDeltaBatchProto)
	l.mu.Unlock()
	return out, nil
}

// PreparePublishRefreshAction builds an idempotent SaveClusterDeltaLedger(scope, next) action
// under LockScope(scope) (verifying in memory that scope is live and sealed_batch.cluster_stats_version == consumedVer,
// clearing sealed_batch = nil, and advancing cluster_stats_version = publishedVer while preserving concurrent open_* fields).
// Caller MUST hold DataView state.mu -> groupMu -> LockScope(scope) across PreparePublishRefreshAction -> UpdateAtomic -> applyFn().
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
	if st == nil || st.ledger == nil || l.isScopeDroppedLocked(key, st) {
		l.mu.Unlock()
		return metastore.UpdateAction{}, nil, nil, merr.WrapErrDataIntegrityMsg(
			"cluster delta ledger missing for scope on refresh publish V=%d", publishedVer)
	}
	sb := st.ledger.GetSealedBatch()
	if sb == nil && st.ledger.GetClusterStatsVersion() == publishedVer {
		// Idempotent replay of an already-applied refresh ledger action while READY group replays.
		cp := cloneLedgerProto(st.ledger)
		l.mu.Unlock()
		return metastore.SaveClusterDeltaLedger(scope, cp), nil, func() {}, nil
	}
	if sb == nil || sb.GetClusterStatsVersion() != consumedVer {
		var actualVer int64
		if sb != nil {
			actualVer = sb.GetClusterStatsVersion()
		}
		l.mu.Unlock()
		return metastore.UpdateAction{}, nil, nil, merr.WrapErrDataIntegrityMsg(
			"cluster delta ledger sealed batch version mismatch: expected %d, got %d", consumedVer, actualVer)
	}
	next := cloneLedgerProto(st.ledger)
	reclaimIDs := append([]int64(nil), sb.GetDeltaLogIds()...)
	next.SealedBatch = nil
	next.ClusterStatsVersion = publishedVer
	l.mu.Unlock()

	action := metastore.SaveClusterDeltaLedger(scope, next)
	applyFn := func() {
		l.mu.Lock()
		defer l.mu.Unlock()
		if l.isScopeDroppedByEpochLocked(key, l.scopes[key]) {
			return
		}
		cur := l.getOrCreateLocked(key, publishedVer)
		cur.ledger = cloneLedgerProto(next)
		cur.persisted = true
		if len(cur.seenChangeGroups) > 8192 {
			clear(cur.seenChangeGroups)
		}
		l.updateMetricsLocked()
	}
	return action, reclaimIDs, applyFn, nil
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

func (l *ClusterDeltaLedger) dropScopesWithCatalog(
	ctx context.Context,
	catalog metastore.GenericCatalog,
	markDroppingLocked func(delta int),
	matchKey func(ClusterScopeKey) bool,
	deleteActions []metastore.UpdateAction,
	advanceEpochsLocked func(ep uint64),
) ([]*clusteringpb.ClusterScope, error) {
	l.mu.Lock()
	if markDroppingLocked != nil {
		markDroppingLocked(1)
	}
	keySet := make(map[ClusterScopeKey]struct{})
	for k := range l.scopes {
		if matchKey(k) {
			keySet[k] = struct{}{}
		}
	}
	for k, cnt := range l.activeLocks {
		if cnt > 0 && matchKey(k) {
			keySet[k] = struct{}{}
		}
	}
	keys := make([]ClusterScopeKey, 0, len(keySet))
	for k := range keySet {
		keys = append(keys, k)
	}
	l.mu.Unlock()

	committed := false
	defer func() {
		if !committed && markDroppingLocked != nil {
			l.mu.Lock()
			markDroppingLocked(-1)
			l.mu.Unlock()
		}
	}()

	slices.SortFunc(keys, compareClusterScopeKey)
	for _, k := range keys {
		l.commitLocks.Lock(k)
	}
	defer func() {
		for i := len(keys) - 1; i >= 0; i-- {
			l.commitLocks.Unlock(keys[i])
		}
	}()

	if catalog != nil && len(deleteActions) > 0 {
		if err := catalog.Update(ctx, deleteActions...); err != nil {
			return nil, err
		}
	}

	l.mu.Lock()
	defer l.mu.Unlock()
	committed = true
	if markDroppingLocked != nil {
		markDroppingLocked(-1)
	}
	l.nextEpoch++
	advanceEpochsLocked(l.nextEpoch)
	var dropped []*clusteringpb.ClusterScope
	for k := range l.scopes {
		if matchKey(k) {
			dropped = append(dropped, k.ToProto())
			delete(l.scopes, k)
		}
	}
	if len(dropped) > 0 {
		l.updateMetricsLocked()
	}
	return dropped, nil
}

// DropCollection clears all in-memory ledger state for collectionID (serialized against per-scope
// commitLocks) and returns dropped scopes.
func (l *ClusterDeltaLedger) DropCollection(collectionID int64) []*clusteringpb.ClusterScope {
	dropped, _ := l.DropCollectionWithCatalog(context.Background(), nil, collectionID)
	return dropped
}

// DropCollectionWithCatalog fences new scope creation via droppingCollections, acquires sorted per-scope
// commitLocks across all tracked and actively-locked scopes of collectionID, deletes durable Etcd ledger
// keys under lock, and advances collectionDropEpoch.
func (l *ClusterDeltaLedger) DropCollectionWithCatalog(ctx context.Context, catalog metastore.GenericCatalog, collectionID int64) ([]*clusteringpb.ClusterScope, error) {
	if l == nil || collectionID <= 0 {
		return nil, nil
	}
	return l.dropScopesWithCatalog(
		ctx,
		catalog,
		func(delta int) {
			if next := l.droppingCollections[collectionID] + delta; next <= 0 {
				delete(l.droppingCollections, collectionID)
			} else {
				l.droppingCollections[collectionID] = next
			}
		},
		func(k ClusterScopeKey) bool { return k.CollectionID == collectionID },
		[]metastore.UpdateAction{metastore.DeleteCollectionClusterDeltaLedgers(collectionID)},
		func(ep uint64) {
			l.collectionDropEpoch[collectionID] = ep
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
		},
	)
}

// DropPartitionsWithCatalog fences new scope creation via droppingPartitions, acquires sorted per-scope
// commitLocks across all tracked and actively-locked scopes of partitionIDs, deletes durable Etcd ledger
// keys under lock, and advances partitionDropEpoch.
func (l *ClusterDeltaLedger) DropPartitionsWithCatalog(ctx context.Context, catalog metastore.GenericCatalog, collectionID int64, partitionIDs ...int64) ([]*clusteringpb.ClusterScope, error) {
	if l == nil || collectionID <= 0 || len(partitionIDs) == 0 {
		return nil, nil
	}
	partSet := make(map[int64]struct{}, len(partitionIDs))
	actions := make([]metastore.UpdateAction, 0, len(partitionIDs))
	for _, pid := range partitionIDs {
		if pid <= 0 {
			return nil, merr.WrapErrServiceInternalMsg("invalid partitionID %d for DropPartitionsWithCatalog", pid)
		}
		if _, exists := partSet[pid]; !exists {
			partSet[pid] = struct{}{}
			actions = append(actions, metastore.DeletePartitionClusterDeltaLedgers(collectionID, pid))
		}
	}
	return l.dropScopesWithCatalog(
		ctx,
		catalog,
		func(delta int) {
			for pid := range partSet {
				pk := clusterPartitionDropKey{CollectionID: collectionID, PartitionID: pid}
				if next := l.droppingPartitions[pk] + delta; next <= 0 {
					delete(l.droppingPartitions, pk)
				} else {
					l.droppingPartitions[pk] = next
				}
			}
		},
		func(k ClusterScopeKey) bool {
			_, ok := partSet[k.PartitionID]
			return k.CollectionID == collectionID && ok
		},
		actions,
		func(ep uint64) {
			for pid := range partSet {
				l.partitionDropEpoch[clusterPartitionDropKey{CollectionID: collectionID, PartitionID: pid}] = ep
			}
		},
	)
}

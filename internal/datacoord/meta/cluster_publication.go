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
	"context"
	"slices"
	"time"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/clustering"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// ClusterScopeKey uniquely identifies one (collection, partition, channel, field) cluster scope in memory.
type ClusterScopeKey struct {
	CollectionID int64
	PartitionID  int64
	Channel      string
	FieldID      int64
}

func MakeClusterScopeKey(scope *clusteringpb.ClusterScope) ClusterScopeKey {
	if scope == nil {
		return ClusterScopeKey{}
	}
	return ClusterScopeKey{
		CollectionID: scope.GetCollectionId(),
		PartitionID:  scope.GetPartitionId(),
		Channel:      scope.GetChannel(),
		FieldID:      scope.GetFieldId(),
	}
}

func (k ClusterScopeKey) ToProto() *clusteringpb.ClusterScope {
	return &clusteringpb.ClusterScope{
		CollectionId: k.CollectionID,
		PartitionId:  k.PartitionID,
		Channel:      k.Channel,
		FieldId:      k.FieldID,
	}
}

func (m *Meta) UpdateClusterSpecialGroupID(scope *clusteringpb.ClusterScope, specialGroupID int64) {
	if m == nil || scope == nil {
		return
	}
	key := MakeClusterScopeKey(scope)
	m.specialGroupsMu.Lock()
	if m.specialGroups == nil {
		m.specialGroups = make(map[ClusterScopeKey]int64)
	}
	if specialGroupID <= 0 {
		delete(m.specialGroups, key)
	} else {
		m.specialGroups[key] = specialGroupID
	}
	m.specialGroupsMu.Unlock()
}

func (m *Meta) GetClusterSpecialGroupID(scope *clusteringpb.ClusterScope) int64 {
	if m == nil || scope == nil {
		return 0
	}
	key := MakeClusterScopeKey(scope)
	m.specialGroupsMu.RLock()
	defer m.specialGroupsMu.RUnlock()
	return m.specialGroups[key]
}

func (m *Meta) ClearClusterScopeState(scope *clusteringpb.ClusterScope) {
	if m == nil || scope == nil {
		return
	}
	key := MakeClusterScopeKey(scope)
	m.specialGroupsMu.Lock()
	delete(m.specialGroups, key)
	m.specialGroupsMu.Unlock()
}

func (m *Meta) ClearClusterCollectionState(collectionID int64) {
	if m == nil || collectionID <= 0 {
		return
	}
	m.specialGroupsMu.Lock()
	for k := range m.specialGroups {
		if k.CollectionID == collectionID {
			delete(m.specialGroups, k)
		}
	}
	m.specialGroupsMu.Unlock()
}

func (m *Meta) ClearClusterPartitionsState(collectionID int64, partitionIDs ...int64) {
	if m == nil || collectionID <= 0 || len(partitionIDs) == 0 {
		return
	}
	partSet := make(map[int64]struct{}, len(partitionIDs))
	for _, pid := range partitionIDs {
		partSet[pid] = struct{}{}
	}
	m.specialGroupsMu.Lock()
	for k := range m.specialGroups {
		if k.CollectionID == collectionID {
			if _, ok := partSet[k.PartitionID]; ok {
				delete(m.specialGroups, k)
			}
		}
	}
	m.specialGroupsMu.Unlock()
}

// ActiveClusterScopeFieldID returns the active clustering field ID tracked in memory for
// (collectionID, partitionID, channel), or 0 when unknown. Uses only leaf locks (safe under any lock).
func (m *Meta) ActiveClusterScopeFieldID(collectionID, partitionID int64, channel string) int64 {
	if m == nil || collectionID <= 0 || partitionID <= 0 || channel == "" {
		return 0
	}
	m.specialGroupsMu.RLock()
	var sgFieldID int64
	for k := range m.specialGroups {
		if k.CollectionID == collectionID && k.PartitionID == partitionID && k.Channel == channel {
			if sgFieldID != 0 && sgFieldID != k.FieldID {
				sgFieldID = 0
				break
			}
			sgFieldID = k.FieldID
		}
	}
	m.specialGroupsMu.RUnlock()
	if sgFieldID > 0 {
		return sgFieldID
	}
	return m.DeltaLedger().ActiveFieldIDForPartition(collectionID, partitionID, channel)
}

// ResolveScopeClusteringKeyField deterministically resolves the clustering key FieldSchema for an
// existing L2 segment or task scope across implicit and explicit clustering keys:
//  1. Segment vector_cluster_logs field ID (authoritative for normal vector L2 segments)
//  2. Active in-memory scope field ID (DeltaLedger / specialGroups, safe under any lock)
//  3. clustering.GetClusteringKeyField(schema) (respects active implicit-key runtime flags)
//  4. clustering.ResolveExistingClusteringKeyField(schema) (fallback when implicit toggle was turned off)
func (m *Meta) ResolveScopeClusteringKeyField(
	collectionID, partitionID int64,
	channel string,
	schema *schemapb.CollectionSchema,
	hintSegments ...*SegmentInfo,
) *schemapb.FieldSchema {
	if schema == nil && m != nil && collectionID > 0 {
		if coll := m.GetCollection(collectionID); coll != nil {
			schema = coll.Schema
		}
	}
	if schema == nil {
		return nil
	}
	for _, seg := range hintSegments {
		if seg == nil {
			continue
		}
		for _, fl := range seg.GetVectorClusterLogs() {
			if fl != nil && fl.GetFieldID() > 0 {
				if f := typeutil.GetFieldByID(schema, fl.GetFieldID()); f != nil {
					return f
				}
			}
		}
	}
	if m != nil {
		if fid := m.ActiveClusterScopeFieldID(collectionID, partitionID, channel); fid > 0 {
			if f := typeutil.GetFieldByID(schema, fid); f != nil {
				return f
			}
		}
	}
	if f := clustering.GetClusteringKeyField(schema); f != nil {
		return f
	}
	return clustering.ResolveExistingClusteringKeyField(schema)
}

const maxMetaClusterSnapshotCache = 256

// LoadClusterStatsSnapshot reads, unmarshals, and optionally binding-validates an immutable
// ClusterStatsSnapshot by path, sharing a bounded 256-entry path-keyed cache across
// ClusterIndexPolicy, clusterMaintenanceController, and compaction plan builders.
func (m *Meta) LoadClusterStatsSnapshot(
	ctx context.Context,
	path string,
	bindRef *clusteringpb.ClusterSnapshotRef,
) (*clusterutil.Snapshot, error) {
	if m == nil || path == "" {
		return nil, merr.WrapErrParameterInvalidMsg("empty cluster snapshot path")
	}
	m.clusterSnapshotCacheMu.Lock()
	if m.clusterSnapshotCache != nil {
		if cached, ok := m.clusterSnapshotCache[path]; ok && cached != nil {
			m.clusterSnapshotCacheMu.Unlock()
			if bindRef != nil {
				if err := clusterutil.ValidateSnapshotBinding(cached.Metadata(), bindRef); err != nil {
					return nil, err
				}
			}
			return cached, nil
		}
	}
	m.clusterSnapshotCacheMu.Unlock()

	if m.ChunkManager == nil {
		return nil, merr.WrapErrServiceNotReadyMsg("chunk manager unavailable for cluster snapshot %s", path)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	raw, err := m.ChunkManager.Read(ctx, path)
	if err != nil {
		return nil, err
	}
	snap, err := clusterutil.UnmarshalSnapshot(raw)
	if err != nil {
		return nil, err
	}
	if snap == nil || snap.Metadata() == nil {
		return nil, merr.WrapErrDataIntegrityMsg("nil cluster snapshot metadata at %s", path)
	}
	if bindRef != nil {
		if err := clusterutil.ValidateSnapshotBinding(snap.Metadata(), bindRef); err != nil {
			return nil, err
		}
	}

	m.clusterSnapshotCacheMu.Lock()
	if m.clusterSnapshotCache == nil {
		m.clusterSnapshotCache = make(map[string]*clusterutil.Snapshot)
	}
	if _, exists := m.clusterSnapshotCache[path]; !exists {
		if len(m.clusterSnapshotCache) >= maxMetaClusterSnapshotCache && len(m.clusterSnapshotCacheOrder) > 0 {
			evict := m.clusterSnapshotCacheOrder[0]
			m.clusterSnapshotCacheOrder = m.clusterSnapshotCacheOrder[1:]
			delete(m.clusterSnapshotCache, evict)
		}
		m.clusterSnapshotCache[path] = snap
		m.clusterSnapshotCacheOrder = append(m.clusterSnapshotCacheOrder, path)
	}
	m.clusterSnapshotCacheMu.Unlock()
	return snap, nil
}

type collectionClusterReconcileLocker interface {
	WithCollectionClusterReconcileLock(
		ctx context.Context,
		collectionID int64,
		fn func(syncPersistedSnapshot func(durableView *viewpb.DataViewOfCollection, expected, pub *clusteringpb.ClusterSnapshotRef)),
	)
}

// ReconcilePersistedClusterPublish inspects durable Etcd DataView and ClusterDeltaLedger state
// after an ambiguous or conflicting CAS write (e.g. predicates.ErrNotMet or lost RPC ack):
//   - Acquires DataView collection lock -> DeltaLedger.LockScope(scope) in strict global lock order
//     BEFORE reading durable DataView and ClusterDeltaLedger so concurrent PrepareCommit deltas can
//     never be rolled back by a stale pre-lock ledger read.
//   - alreadyLanded == true: returned ONLY when BOTH DataView and ClusterDeltaLedger reads succeed,
//     confirming `pub` landed in Etcd, and both in-memory DataViewManager and DeltaLedger are synced.
//   - conflicted == true: another writer or concurrent DDL Truncate/Drop won in Etcd; in-memory
//     DeltaLedger is synchronized/dropped so the caller can retire terminally without looping.
func (m *Meta) ReconcilePersistedClusterPublish(
	ctx context.Context,
	scope *clusteringpb.ClusterScope,
	expectedSnap *clusteringpb.ClusterSnapshotRef,
	pub *clusteringpb.ClusterSnapshotRef,
	updErr error,
) (alreadyLanded bool, conflicted bool) {
	isNotMet := errors.Is(updErr, predicates.ErrNotMet)
	if m == nil || scope == nil || pub == nil {
		return false, isNotMet
	}

	runUnderViewLock := func(body func(syncView func(*viewpb.DataViewOfCollection, *clusteringpb.ClusterSnapshotRef, *clusteringpb.ClusterSnapshotRef))) {
		if m.DataViewManager != nil {
			if locker, ok := m.DataViewManager.(collectionClusterReconcileLocker); ok {
				locker.WithCollectionClusterReconcileLock(ctx, scope.GetCollectionId(), body)
				return
			}
		}
		body(func(_ *viewpb.DataViewOfCollection, expected, next *clusteringpb.ClusterSnapshotRef) {
			if m.DataViewManager != nil {
				if _, dvCommit, dvAbort, prepErr := m.DataViewManager.PrepareClusterStatsSnapshot(ctx, expected, next); prepErr == nil {
					if dvCommit != nil {
						dvCommit()
					}
				} else if dvAbort != nil {
					dvAbort()
				}
			}
		})
	}

	runUnderViewLock(func(syncView func(*viewpb.DataViewOfCollection, *clusteringpb.ClusterSnapshotRef, *clusteringpb.ClusterSnapshotRef)) {
		unlockLedger := m.DeltaLedger().LockScope(scope)
		defer unlockLedger()

		readCtx := ctx
		if readCtx == nil || readCtx.Err() != nil {
			var cancel context.CancelFunc
			readCtx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
		}

		durableView, hasViewCatalog, viewErr := m.latestPersistedRecoveryDataView(readCtx, scope.GetCollectionId())
		var (
			persistedLedger *clusteringpb.ClusterDeltaLedgerProto
			ledgerExists    bool
			hasLedgerGetter bool
			ledgerErr       error
		)
		if !isNilInterface(m.Catalog) {
			if getter, ok := m.Catalog.(persistedClusterDeltaLedgerReader); ok {
				hasLedgerGetter = true
				persistedLedger, ledgerExists, ledgerErr = getter.GetClusterDeltaLedger(readCtx, scope)
			}
		}
		if hasLedgerGetter && ledgerErr != nil {
			m.DeltaLedger().MarkScopeDirtyLocked(scope)
		}
		if hasViewCatalog && viewErr != nil {
			m.DeltaLedger().MarkScopeDirtyLocked(scope)
			alreadyLanded, conflicted = false, false
			return
		}

		if hasViewCatalog && viewErr == nil {
			var persistedRef *clusteringpb.ClusterSnapshotRef
			if durableView != nil {
				if part := dataview.ClusterPartition(durableView, scope); part != nil {
					for _, ref := range part.GetClusterStats() {
						if proto.Equal(ref.GetScope(), scope) {
							persistedRef = ref
							break
						}
					}
				}
			}
			if proto.Equal(persistedRef, pub) {
				if hasLedgerGetter && ledgerErr != nil {
					// DataView landed, but durable ledger read failed: sync DataView memory now,
					// leave ledger dirty, and return (false, false) so caller retries without
					// deleting consumed delta files while in-memory SealedBatch is unsynced.
					syncView(durableView, expectedSnap, pub)
					alreadyLanded, conflicted = false, false
					return
				}
				syncView(durableView, expectedSnap, pub)
				if hasLedgerGetter {
					m.DeltaLedger().SyncScopeFromPersisted(scope, persistedLedger, ledgerExists)
				}
				alreadyLanded, conflicted = true, false
				return
			}
			if !proto.Equal(persistedRef, expectedSnap) {
				if hasLedgerGetter && ledgerErr == nil {
					m.DeltaLedger().SyncScopeFromPersisted(scope, persistedLedger, ledgerExists && persistedRef != nil)
				} else if !hasLedgerGetter && persistedRef == nil {
					m.DeltaLedger().SyncScopeFromPersisted(scope, nil, false)
				}
				alreadyLanded, conflicted = false, true
				return
			}
		}

		if hasLedgerGetter && ledgerErr == nil {
			if expectedSnap != nil && !ledgerExists {
				m.DeltaLedger().SyncScopeFromPersisted(scope, nil, false)
				alreadyLanded, conflicted = false, true
				return
			}
			if expectedSnap == nil && ledgerExists {
				m.DeltaLedger().SyncScopeFromPersisted(scope, persistedLedger, true)
				alreadyLanded, conflicted = false, true
				return
			}
			if ledgerExists && persistedLedger != nil {
				m.DeltaLedger().SyncScopeFromPersisted(scope, persistedLedger, true)
			}
		}

		if isNotMet {
			alreadyLanded, conflicted = false, true
			return
		}
		alreadyLanded, conflicted = false, false
	})

	return alreadyLanded, conflicted
}

// SegmentDeltalogRows returns the total logical deleted rows attached to seg via L0 deltalogs.
func SegmentDeltalogRows(seg *SegmentInfo) int64 {
	if seg == nil {
		return 0
	}
	var rows int64
	for _, fb := range seg.GetDeltalogs() {
		for _, bl := range fb.GetBinlogs() {
			rows += bl.GetEntriesNum()
		}
	}
	return rows
}

// ClusterScopeLive checks the coordinator's authoritative collection/partition/channel/field metadata.
func (m *Meta) ClusterScopeLive(scope *clusteringpb.ClusterScope) bool {
	if scope == nil || scope.GetCollectionId() <= 0 || scope.GetPartitionId() <= 0 || scope.GetChannel() == "" || scope.GetFieldId() <= 0 {
		return false
	}
	coll := m.GetCollection(scope.GetCollectionId())
	if !clusterPartitionLive(coll, scope) {
		return false
	}
	for _, field := range coll.Schema.GetFields() {
		if field.GetFieldID() == scope.GetFieldId() {
			return true
		}
	}
	return false
}

func sameClusterGroup(current, supplied *model.SegmentChangeGroup) bool {
	if current == nil || supplied == nil || !current.HasCluster() || !supplied.HasCluster() {
		return false
	}
	return current.GroupID == supplied.GroupID &&
		current.CollectionID == supplied.CollectionID &&
		current.PartitionID == supplied.PartitionID &&
		current.VChannel == supplied.VChannel &&
		current.Source == supplied.Source &&
		current.SourceJobID == supplied.SourceJobID &&
		proto.Equal(current.Cluster.Scope(), supplied.Cluster.Scope())
}

func matchesProducerClusterGroup(current, supplied *model.SegmentChangeGroup) bool {
	if current.HasCluster() != supplied.HasCluster() {
		return false
	}
	if !current.HasCluster() {
		return true
	}
	return sameClusterGroup(current, supplied) &&
		current.Cluster.BaseSnapshotVersion == supplied.Cluster.BaseSnapshotVersion &&
		proto.Equal(current.Cluster.ExpectedSnapshot, supplied.Cluster.ExpectedSnapshot) &&
		segmentIDSetEqual(current.SupersededSegmentIDs, supplied.SupersededSegmentIDs)
}

// clusterLedgerFloorFromView resolves the active snapshot floor version for PrepareCommit from a borrowed DataView:
//   - When view == nil (standalone unit tests without DataViewManager): returns 1.
//   - When view != nil and scope has no active ClusterSnapshotRef (e.g. post-Truncate cleared ClusterStats): returns 0
//     so PrepareCommit silently discards stale deltas while letting routine segment metadata commit proceed.
//   - When view != nil and baseSnapshotVer > activeRef.Version (or expectedAnalyzeVer mismatches activeRef's <analyze_version>,
//     e.g. stale pre-Truncate higher-version or old-incarnation task after re-init): returns 0 so PrepareCommit discards stale deltas.
//   - Otherwise (1 <= baseSnapshotVer <= activeRef.Version): returns 1 so Zero-Abort concurrent Shuffle/Mix commits fold cleanly.
func clusterLedgerFloorFromView(view *viewpb.DataViewOfCollection, scope *clusteringpb.ClusterScope, baseSnapshotVer int64) int64 {
	return clusterLedgerFloorFromViewWithAnalyze(view, scope, baseSnapshotVer, 0)
}

func clusterLedgerFloorFromViewWithAnalyze(
	view *viewpb.DataViewOfCollection,
	scope *clusteringpb.ClusterScope,
	baseSnapshotVer int64,
	expectedAnalyzeVer int64,
) int64 {
	if view == nil {
		return 1
	}
	if baseSnapshotVer <= 0 {
		return 0
	}
	part := dataview.ClusterPartition(view, scope)
	if part == nil {
		return 0
	}
	var activeRef *clusteringpb.ClusterSnapshotRef
	for _, ref := range part.GetClusterStats() {
		if proto.Equal(ref.GetScope(), scope) {
			activeRef = ref
			break
		}
	}
	if activeRef == nil || activeRef.GetVersion() <= 0 {
		return 0
	}
	if baseSnapshotVer > activeRef.GetVersion() {
		return 0
	}
	if expectedAnalyzeVer > 0 {
		if activeAnalyzeVer, ok := metautil.ParseClusterSnapshotRefAnalyzeVersion(activeRef); ok && activeAnalyzeVer > 0 && activeAnalyzeVer != expectedAnalyzeVer {
			return 0
		}
	}
	return 1
}

func (m *Meta) validateClusterCommitLocked(g *model.SegmentChangeGroup, view *viewpb.DataViewOfCollection, pack *UpdateSegmentPack, recovery bool) error {
	if recovery {
		return nil
	}
	if !g.HasCluster() || view == nil {
		return merr.WrapErrDataIntegrityMsg("cluster group %d lacks its prepared DataView", g.GroupID)
	}
	c := g.Cluster
	scope := c.Scope()
	if !m.ClusterScopeLive(scope) {
		return ErrSegmentChangeGroupCollectionDropped
	}
	part := dataview.ClusterPartition(view, scope)
	if part == nil {
		return merr.WrapErrDataIntegrityMsg("cluster group %d target partition is absent from commit marker", g.GroupID)
	}
	for _, id := range g.SupersededSegmentIDs {
		parent := m.Segments.GetSegment(id)
		if parent == nil || parent.GetState() == commonpb.SegmentState_Dropped {
			return merr.WrapErrDataIntegrityMsg("cluster shuffle group %d superseded source %d is no longer live", g.GroupID, id)
		}
	}
	var activeRef *clusteringpb.ClusterSnapshotRef
	for _, ref := range part.GetClusterStats() {
		if proto.Equal(ref.GetScope(), scope) {
			activeRef = ref
			break
		}
	}
	if activeRef == nil {
		return merr.WrapErrDataIntegrityMsg("cluster shuffle group %d scope has no active cluster snapshot in commit marker", g.GroupID)
	}
	if c.BaseSnapshotVersion > activeRef.GetVersion() {
		return merr.WrapErrDataIntegrityMsg(
			"cluster shuffle group %d base snapshot version %d exceeds active version %d",
			g.GroupID, c.BaseSnapshotVersion, activeRef.GetVersion())
	}
	if c.ExpectedSnapshot != nil {
		expAnalyze, expOK := metautil.ParseClusterSnapshotRefAnalyzeVersion(c.ExpectedSnapshot)
		curAnalyze, curOK := metautil.ParseClusterSnapshotRefAnalyzeVersion(activeRef)
		if expOK && curOK && expAnalyze > 0 && curAnalyze > 0 && expAnalyze != curAnalyze {
			return merr.WrapErrDataIntegrityMsg(
				"cluster shuffle group %d analyze_version %d superseded by active %d",
				g.GroupID, expAnalyze, curAnalyze)
		}
	}

	fieldID := scope.GetFieldId()
	isVector := false
	if coll := m.GetCollection(g.CollectionID); coll != nil {
		if field := typeutil.GetFieldByID(coll.Schema, fieldID); field != nil {
			isVector = clusterutil.IsVectorClusterDataType(field.GetDataType())
		}
	}
	specialGroupID := c.SpecialGroupID
	if specialGroupID <= 0 {
		specialGroupID = m.GetClusterSpecialGroupID(scope)
	}

	for _, id := range g.NewSegmentIDs {
		seg := pack.Segments[id]
		if seg == nil || seg.GetCollectionID() != g.CollectionID || seg.GetPartitionID() != g.PartitionID || seg.GetInsertChannel() != g.VChannel {
			return merr.WrapErrDataIntegrityMsg("cluster group %d has missing or foreign output %d", g.GroupID, id)
		}
		if isEmptySegmentChangeOutput(seg) {
			continue
		}
		if seg.GetClusterGroupId() <= 0 || seg.GetLevel() != datapb.SegmentLevel_L2 || seg.GetClusterSnapshotVersion() <= 0 {
			return merr.WrapErrDataIntegrityMsg("cluster output %d lacks complete L2 cluster metadata for field %d", id, fieldID)
		}
		if seg.GetStorageVersion() == storage.StorageV3 && seg.GetManifestPath() == "" {
			return merr.WrapErrDataIntegrityMsg("cluster output %d lacks its V3 manifest", id)
		}
		if seg.GetManifestPath() != "" {
			base, _, err := packed.UnmarshalManifestPath(seg.GetManifestPath())
			if err != nil || !SegmentBaseMatches(base, g.CollectionID, g.PartitionID, id) {
				return merr.WrapErrDataIntegrityMsg("invalid cluster output manifest for segment %d", id)
			}
			if len(seg.GetVectorClusterLogs()) > 0 {
				return merr.WrapErrDataIntegrityMsg("V3 cluster output %d must not carry catalog cluster_stats_logs", id)
			}
		} else if isVector {
			if specialGroupID > 0 && seg.GetClusterGroupId() == specialGroupID {
				if len(seg.GetVectorClusterLogs()) > 0 {
					return merr.WrapErrDataIntegrityMsg("special cluster group output %d must not carry vector_cluster_logs", id)
				}
				continue
			}
			if err := clusterutil.ValidateVectorClusterLogs(fieldID, seg.GetVectorClusterLogs(), seg.GetNumOfRows()); err != nil {
				return merr.WrapErrDataIntegrity(err, "cluster output %d lacks complete L2 row stats", id)
			}
			if m.ChunkManager != nil {
				for _, b := range seg.GetVectorClusterLogs()[0].GetBinlogs() {
					if b.GetLogPath() != "" && !metautil.MatchesVectorClusterLogPaths(m.ChunkManager.RootPath(), "", g.CollectionID, g.PartitionID, id, fieldID, []string{b.GetLogPath()}) {
						return merr.WrapErrDataIntegrityMsg("cluster output %d references foreign statistics", id)
					}
				}
			}
		}
	}
	return nil
}

// ProtectClusterPublicationSegments adds active cluster groups' outputs and superseded parents to GC protected IDs.
func (m *Meta) ProtectClusterPublicationSegments(protected map[int64]struct{}) {
	m.groupMu.RLock()
	defer m.groupMu.RUnlock()
	for _, g := range m.segmentChangeGroups {
		if !g.HasCluster() || g.IsTerminal() {
			continue
		}
		for _, id := range g.NewSegmentIDs {
			protected[id] = struct{}{}
		}
		for _, id := range g.InitialSegmentIDs {
			protected[id] = struct{}{}
		}
		for _, job := range g.SortJobs {
			if job.OutputSegmentID > 0 {
				protected[job.OutputSegmentID] = struct{}{}
			}
		}
		for _, id := range g.SupersededSegmentIDs {
			protected[id] = struct{}{}
		}
	}
}

func clusterPartitionLive(coll *CollectionInfo, scope *clusteringpb.ClusterScope) bool {
	return coll != nil && slices.Contains(coll.Partitions, scope.GetPartitionId()) && slices.Contains(coll.VChannelNames, scope.GetChannel())
}

func (m *Meta) unregisterGroupInflight(g *model.SegmentChangeGroup) {
	if m == nil || g == nil || g.SourceJobID <= 0 {
		return
	}
	if g.Cluster != nil && g.Cluster.Scope() != nil {
		m.DeltaLedger().UnregisterInflight(g.Cluster.Scope(), g.SourceJobID)
	}
	m.DeltaLedger().UnregisterTaskEverywhere(g.SourceJobID)
}

func (m *Meta) resolveGroupClusterLedgerFloor(ctx context.Context, dataView *viewpb.DataViewOfCollection, recovery bool, g *model.SegmentChangeGroup) (int64, error) {
	delta := g.ClusterDeltaCommit()
	if delta == nil || delta.Scope == nil {
		return 0, nil
	}
	scope := delta.Scope
	baseVer := delta.BaseSnapshotVersion
	expectedAnalyzeVer := g.Cluster.EffectiveAnalyzeVersion()
	if dataView != nil {
		return clusterLedgerFloorFromViewWithAnalyze(dataView, scope, baseVer, expectedAnalyzeVer), nil
	}
	if recovery {
		latest, hasViewCatalog, err := m.latestPersistedRecoveryDataView(ctx, g.CollectionID)
		if err != nil {
			return 0, err
		}
		if latest != nil {
			return clusterLedgerFloorFromViewWithAnalyze(latest, scope, baseVer, expectedAnalyzeVer), nil
		}
		if hasViewCatalog {
			return 0, nil
		}
		return 1, nil
	}
	if m.DataViewManager != nil {
		// PublishGroup returns ErrSegmentChangeGroupCollectionDropped before here if DataViews were dropped.
		return 0, nil
	}
	return 1, nil
}

func (m *Meta) latestPersistedRecoveryDataView(ctx context.Context, collectionID int64) (*viewpb.DataViewOfCollection, bool, error) {
	if isNilInterface(m.Catalog) {
		return nil, false, nil
	}
	catalog, ok := m.Catalog.(interface {
		ListClusterRecoveryDataViews(context.Context, int64) ([]*viewpb.DataViewOfCollection, error)
	})
	if !ok {
		return nil, false, nil
	}
	views, err := catalog.ListClusterRecoveryDataViews(ctx, collectionID)
	if err != nil {
		return nil, true, err
	}
	if len(views) == 0 {
		return nil, true, nil
	}
	var latest *viewpb.DataViewOfCollection
	for _, v := range views {
		if v == nil || v.GetDataVersion() == nil {
			continue
		}
		if latest == nil {
			latest = v
			continue
		}
		a, b := v.GetDataVersion(), latest.GetDataVersion()
		if a.GetStreamingVersion() > b.GetStreamingVersion() ||
			(a.GetStreamingVersion() == b.GetStreamingVersion() && a.GetCompactVersion() > b.GetCompactVersion()) {
			latest = v
		}
	}
	return latest, true, nil
}

func (m *Meta) recoveryGroupAlreadyInPersistedDataView(ctx context.Context, recovery bool, g *model.SegmentChangeGroup) (bool, error) {
	if !recovery || g == nil {
		return false, nil
	}
	latest, _, err := m.latestPersistedRecoveryDataView(ctx, g.CollectionID)
	if err != nil {
		return false, err
	}
	if latest == nil {
		return false, nil
	}
	present := make(map[int64]struct{})
	for _, shard := range latest.GetShards() {
		for _, part := range shard.GetPartitions() {
			for _, sid := range part.GetSegmentIds() {
				present[sid] = struct{}{}
			}
		}
	}
	checked := 0
	for _, id := range g.NewSegmentIDs {
		seg := m.Segments.GetSegment(id)
		if isEmptySegmentChangeOutput(seg) {
			continue
		}
		checked++
		if _, ok := present[id]; !ok {
			return false, nil
		}
	}
	for _, id := range g.SupersededSegmentIDs {
		if m.isL0SegmentLocked(id) || containsInt64(g.SupersededL0SegmentIDs, id) {
			continue
		}
		checked++
		if _, ok := present[id]; ok {
			return false, nil
		}
	}
	return checked > 0, nil
}

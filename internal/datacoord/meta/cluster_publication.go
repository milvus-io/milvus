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
	"maps"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/clustering"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// ClusterShuffleTaskVisitor scans non-terminal ClusterShuffleCompaction tasks from CompactionTaskMeta.
type ClusterShuffleTaskVisitor func(
	collectionID int64,
	visit func(planID int64, scope *clusteringpb.ClusterScope, routeRef *clusteringpb.ClusterSnapshotRef, targetGroupIDs, inputSegIDs []int64),
)

// clusterMetaState encapsulates all Cluster Index internal runtime state on Meta as a single value field.
type clusterMetaState struct {
	deltaMu            sync.Mutex
	deltaLedger        *ClusterDeltaLedger
	snapshotCacheMu    sync.Mutex
	snapshotCache      map[string]*clusterutil.Snapshot
	snapshotCacheOrder []string
	truncateFenceMu    sync.Mutex
	truncateFences     map[int64]*sync.RWMutex
	maintNotifier      atomic.Value // stores func(int64)
	shuffleTaskSource  atomic.Value // stores ClusterShuffleTaskVisitor
}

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

func (m *Meta) collectionTruncateFence(collectionID int64) *sync.RWMutex {
	m.cluster.truncateFenceMu.Lock()
	defer m.cluster.truncateFenceMu.Unlock()
	if m.cluster.truncateFences == nil {
		m.cluster.truncateFences = make(map[int64]*sync.RWMutex)
	}
	rw := m.cluster.truncateFences[collectionID]
	if rw == nil {
		rw = &sync.RWMutex{}
		m.cluster.truncateFences[collectionID] = rw
	}
	return rw
}

// RLockCollectionTruncate acquires a read fence against concurrent DropSegmentsByTime (TruncateCollection)
// cluster state teardown. Lock order: truncateFence -> DataView state.mu -> groupMu -> DeltaLedger.LockScope.
func (m *Meta) RLockCollectionTruncate(collectionID int64) func() {
	if m == nil || collectionID <= 0 {
		return func() {}
	}
	rw := m.collectionTruncateFence(collectionID)
	rw.RLock()
	return rw.RUnlock
}

// LockCollectionTruncate acquires the exclusive TruncateCollection fence for collectionID.
func (m *Meta) LockCollectionTruncate(collectionID int64) func() {
	if m == nil || collectionID <= 0 {
		return func() {}
	}
	rw := m.collectionTruncateFence(collectionID)
	rw.Lock()
	return rw.Unlock
}

// SetClusterShuffleTaskSource registers the lock-external CompactionTaskMeta reader used by stateless Pull.
func (m *Meta) SetClusterShuffleTaskSource(fn ClusterShuffleTaskVisitor) {
	if m == nil || fn == nil {
		return
	}
	m.cluster.shuffleTaskSource.Store(fn)
}

// ClusterScopeInflightSnapshot summarizes active ClusterShuffleCompaction tasks and staging groups on one scope.
type ClusterScopeInflightSnapshot struct {
	MinInflightVersion    int64
	ActiveL1PlanIDs       map[int64]struct{}
	HasActiveL2Shuffle    bool
	ActiveL2InputSegments map[int64]struct{}
}

// PullClusterScopeInflight performs a lock-external stateless scan across CompactionTaskMeta (Step 1)
// and Meta.segmentChangeGroups (Step 2, filtering out any task whose group already reached terminal state).
// Callers MUST NOT hold DataView state.mu, groupMu, or DeltaLedger.LockScope when invoking this method.
func (m *Meta) PullClusterScopeInflight(scope *clusteringpb.ClusterScope, currentSnapVer int64) ClusterScopeInflightSnapshot {
	if currentSnapVer <= 0 {
		currentSnapVer = 1
	}
	out := ClusterScopeInflightSnapshot{
		MinInflightVersion:    currentSnapVer,
		ActiveL1PlanIDs:       make(map[int64]struct{}),
		ActiveL2InputSegments: make(map[int64]struct{}),
	}
	if m == nil || scope == nil {
		return out
	}

	type pulledPlan struct {
		baseVer    int64
		targetGIDs []int64
		inputSegs  []int64
	}
	byPlan := make(map[int64]pulledPlan)

	// Step 1: CompactionTaskMeta.RLock() (released before acquiring groupMu.RLock()).
	if visitor, ok := m.cluster.shuffleTaskSource.Load().(ClusterShuffleTaskVisitor); ok && visitor != nil {
		visitor(scope.GetCollectionId(), func(planID int64, taskScope *clusteringpb.ClusterScope, routeRef *clusteringpb.ClusterSnapshotRef, targetGroupIDs, inputSegIDs []int64) {
			if planID <= 0 || !proto.Equal(taskScope, scope) {
				return
			}
			byPlan[planID] = pulledPlan{
				baseVer:    routeRef.GetVersion(),
				targetGIDs: normalizePositiveIDs(targetGroupIDs),
				inputSegs:  normalizePositiveIDs(inputSegIDs),
			}
		})
	}

	// Step 2: Meta.groupMu.RLock() (reconciles terminal groups and folds STAGED/READY shuffle groups).
	m.groupMu.RLock()
	for planID := range byPlan {
		if g := m.segmentChangeGroups[planID]; g != nil && g.IsTerminal() {
			delete(byPlan, planID)
		}
	}
	for _, g := range m.segmentChangeGroups {
		if !g.HasCluster() || g.IsTerminal() || !proto.Equal(g.Cluster.Scope(), scope) {
			continue
		}
		planID := g.SourceJobID
		if planID <= 0 {
			planID = g.GroupID
		}
		byPlan[planID] = pulledPlan{
			baseVer:    g.Cluster.EffectiveBaseVersion(),
			targetGIDs: normalizePositiveIDs(g.Cluster.RepairGroupIDs),
			inputSegs:  normalizePositiveIDs(g.SupersededSegmentIDs),
		}
	}
	m.groupMu.RUnlock()

	var minVer int64
	for planID, entry := range byPlan {
		if entry.baseVer > 0 && (minVer == 0 || entry.baseVer < minVer) {
			minVer = entry.baseVer
		}
		if len(entry.targetGIDs) == 0 {
			out.ActiveL1PlanIDs[planID] = struct{}{}
			continue
		}
		out.HasActiveL2Shuffle = true
		for _, segID := range entry.inputSegs {
			if segID > 0 {
				out.ActiveL2InputSegments[segID] = struct{}{}
			}
		}
	}
	if minVer > 0 && minVer < out.MinInflightVersion {
		out.MinInflightVersion = minVer
	}
	return out
}

// ResolveSnapshotSpecialGroupID derives the special null-group ID directly from a loaded ClusterStatsSnapshot.
func ResolveSnapshotSpecialGroupID(md *clusteringpb.ClusterStatsSnapshot) int64 {
	if md == nil {
		return 0
	}
	for _, gs := range md.GetGroups() {
		if gs != nil && gs.GetIsNullGroup() && gs.GetGroupId() > 0 {
			return gs.GetGroupId()
		}
	}
	return 0
}

// ResolveExplicitClusteringKeyField resolves the explicit IsClusteringKey field for collectionID,
// prioritizing the task-captured authorized schema (handling pending-ALTER PreparationSchema windows)
// before falling back to the live collection schema.
func (m *Meta) ResolveExplicitClusteringKeyField(collectionID int64, taskSchema *schemapb.CollectionSchema) *schemapb.FieldSchema {
	schema := taskSchema
	if schema == nil && m != nil && collectionID > 0 {
		if coll := m.GetCollection(collectionID); coll != nil {
			schema = coll.Schema
		}
	}
	return clustering.GetClusteringKeyField(schema)
}

const maxMetaClusterSnapshotCache = 256

// LoadClusterStatsSnapshot reads, unmarshals, and optionally binding-validates an immutable
// ClusterStatsSnapshot by path, sharing a bounded 256-entry path-keyed cache across
// ClusterIndexPolicy, clusterMaintenanceController, and compaction plan builders.
func (m *Meta) LoadClusterStatsSnapshot(ctx context.Context, path string, bindRef *clusteringpb.ClusterSnapshotRef) (*clusterutil.Snapshot, error) {
	if m == nil || path == "" {
		return nil, merr.WrapErrParameterInvalidMsg("empty cluster snapshot path")
	}
	m.cluster.snapshotCacheMu.Lock()
	if m.cluster.snapshotCache != nil {
		if cached, ok := m.cluster.snapshotCache[path]; ok && cached != nil {
			m.cluster.snapshotCacheMu.Unlock()
			if bindRef != nil {
				if err := clusterutil.ValidateSnapshotBinding(cached.Metadata(), bindRef); err != nil {
					return nil, err
				}
			}
			return cached, nil
		}
	}
	m.cluster.snapshotCacheMu.Unlock()

	if m.ChunkManager == nil {
		return nil, merr.WrapErrServiceNotReadyMsg("chunk manager unavailable for cluster snapshot %s", path)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	var raw []byte
	var err error
	for attempt := 0; attempt < 3; attempt++ {
		raw, err = m.ChunkManager.Read(ctx, path)
		if err == nil || errors.Is(err, merr.ErrIoKeyNotFound) || ctx.Err() != nil {
			break
		}
		if attempt < 2 {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(time.Duration(attempt+1) * 50 * time.Millisecond):
			}
		}
	}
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

	m.cluster.snapshotCacheMu.Lock()
	if m.cluster.snapshotCache == nil {
		m.cluster.snapshotCache = make(map[string]*clusterutil.Snapshot)
	}
	if _, exists := m.cluster.snapshotCache[path]; !exists {
		if len(m.cluster.snapshotCache) >= maxMetaClusterSnapshotCache && len(m.cluster.snapshotCacheOrder) > 0 {
			evict := m.cluster.snapshotCacheOrder[0]
			m.cluster.snapshotCacheOrder = m.cluster.snapshotCacheOrder[1:]
			delete(m.cluster.snapshotCache, evict)
		}
		m.cluster.snapshotCache[path] = snap
		m.cluster.snapshotCacheOrder = append(m.cluster.snapshotCacheOrder, path)
	}
	m.cluster.snapshotCacheMu.Unlock()
	return snap, nil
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

// HasAliveClusterSnapshotGroup reports whether scope currently has an uncommitted (STAGED/READY)
// ClusterStatsInit or ClusterStatsRefresh SegmentChangeGroup.
func (m *Meta) HasAliveClusterSnapshotGroup(scope *clusteringpb.ClusterScope) bool {
	if m == nil || scope == nil {
		return false
	}
	m.groupMu.RLock()
	defer m.groupMu.RUnlock()
	for _, g := range m.segmentChangeGroups {
		if g != nil && !g.IsTerminal() && g.IsClusterSnapshotPublish() && proto.Equal(g.Cluster.Scope(), scope) {
			return true
		}
	}
	return false
}

// StageClusterSnapshotGroup persists an empty-member READY SegmentChangeGroup for ClusterStatsInit
// or ClusterStatsRefresh idempotently while enforcing per-scope snapshot publication single-flight.
func (m *Meta) StageClusterSnapshotGroup(ctx context.Context, group *model.SegmentChangeGroup) (*model.SegmentChangeGroup, error) {
	if m == nil || group == nil || !group.IsClusterSnapshotPublish() {
		return nil, merr.WrapErrServiceInternalMsg("cannot stage invalid cluster snapshot publication group")
	}
	if err := group.Validate(); err != nil {
		return nil, err
	}
	scope := group.Cluster.Scope()
	m.groupMu.Lock()
	defer m.groupMu.Unlock()
	m.ensureSegmentChangeGroupStoreLocked()
	if existing := m.segmentChangeGroups[group.GroupID]; existing != nil {
		if !sameClusterGroup(existing, group) {
			return nil, merr.WrapErrDataIntegrityMsg("cluster snapshot group %d conflicts with existing record", group.GroupID)
		}
		return existing.Clone(), nil
	}
	for _, other := range m.segmentChangeGroups {
		if other != nil && !other.IsTerminal() && other.IsClusterSnapshotPublish() && proto.Equal(other.Cluster.Scope(), scope) {
			return nil, merr.WrapErrServiceUnavailableMsg(
				"cluster scope already has an active snapshot publication group %d", other.GroupID)
		}
	}
	if err := m.addSegmentChangeGroupLocked(ctx, group); err != nil {
		return nil, err
	}
	return m.segmentChangeGroups[group.GroupID].Clone(), nil
}

// AbortClusterSnapshotGroups transitions any uncommitted ClusterStatsInit / ClusterStatsRefresh
// SegmentChangeGroups matching collectionID (and optional partitionIDs) to ABORTED.
func (m *Meta) AbortClusterSnapshotGroups(ctx context.Context, collectionID int64, partitionIDs ...int64) {
	if m == nil || collectionID <= 0 {
		return
	}
	var partSet map[int64]struct{}
	if len(partitionIDs) > 0 {
		partSet = make(map[int64]struct{}, len(partitionIDs))
		for _, pid := range partitionIDs {
			partSet[pid] = struct{}{}
		}
	}
	var targets []*model.SegmentChangeGroup
	m.groupMu.RLock()
	for _, g := range m.segmentChangeGroups {
		if g == nil || g.IsTerminal() || !g.IsClusterSnapshotPublish() || g.CollectionID != collectionID {
			continue
		}
		if partSet != nil {
			if _, ok := partSet[g.PartitionID]; !ok {
				continue
			}
		}
		targets = append(targets, g.Clone())
	}
	m.groupMu.RUnlock()

	for _, g := range targets {
		_ = m.AbortProducerChange(ctx, g, "cluster snapshot group aborted by DDL")
	}
}

// ClusterInitInputsNotTruncated verifies that at least one input segment of Init is still healthy
// or has a healthy transitive compaction descendant in (targetCollID, targetPartID).
func (m *Meta) ClusterInitInputsNotTruncated(ctx context.Context, targetCollID, targetPartID int64, segIDs []int64) bool {
	if len(segIDs) == 0 {
		return true
	}
	const maxTransitiveDescendants = 4096
	matchesTargetScope := func(seg *SegmentInfo) bool {
		if !IsSegmentHealthy(seg) {
			return false
		}
		if targetCollID > 0 && seg.GetCollectionID() != targetCollID {
			return false
		}
		if targetPartID > 0 && seg.GetPartitionID() != targetPartID {
			return false
		}
		return true
	}

	visited := make(map[int64]struct{}, len(segIDs))
	queue := make([]int64, 0, len(segIDs))
	for _, segID := range segIDs {
		if segID <= 0 {
			continue
		}
		if _, seen := visited[segID]; seen {
			continue
		}
		if seg := m.GetHealthySegment(ctx, segID); matchesTargetScope(seg) {
			return true
		}
		visited[segID] = struct{}{}
		queue = append(queue, segID)
	}

	descendantsVisited := 0
	for len(queue) > 0 {
		curID := queue[0]
		queue = queue[1:]

		children, _ := m.GetCompactionTo(curID)
		for _, child := range children {
			if child == nil {
				continue
			}
			if matchesTargetScope(child) {
				return true
			}
			cid := child.GetID()
			if _, seen := visited[cid]; !seen && descendantsVisited < maxTransitiveDescendants {
				visited[cid] = struct{}{}
				descendantsVisited++
				queue = append(queue, cid)
			}
		}
	}
	return false
}

// DeleteConsumedClusterDeltaFiles removes consumed CompactionDelta Parquet files best-effort
// outside all metadata locks (orphan delta GC provides the 24h durable backstop).
func (m *Meta) DeleteConsumedClusterDeltaFiles(ctx context.Context, scope *clusteringpb.ClusterScope, deltaLogIDs []int64) {
	if m == nil || m.ChunkManager == nil || scope == nil || len(deltaLogIDs) == 0 {
		return
	}
	root := m.CompactionStorageRoot()
	seen := make(map[int64]struct{}, len(deltaLogIDs))
	paths := make([]string, 0, len(deltaLogIDs))
	for _, id := range deltaLogIDs {
		if id <= 0 {
			continue
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		paths = append(paths, metautil.BuildClusterDeltaPath(root, scope, id))
	}
	if len(paths) == 0 {
		return
	}
	metrics.ClusterRefreshAccumulatedFilesTotal.WithLabelValues().Add(float64(len(paths)))
	if err := m.ChunkManager.MultiRemove(ctx, paths); err != nil {
		mlog.Warn(ctx, "best-effort removal of consumed CompactionDelta Parquet files failed (orphan GC will retry)",
			mlog.Int("count", len(paths)), mlog.Err(err))
	} else {
		metrics.ClusterGCReclaimedObjectsTotal.WithLabelValues("delta").Add(float64(len(paths)))
	}
}

// StageClusterCompactionResult creates the post-hoc SegmentChangeGroup once
// after a ClusterShuffleCompaction worker succeeds.
func (m *Meta) StageClusterCompactionResult(ctx context.Context, t *datapb.CompactionTask, result *datapb.CompactionPlanResult) (*model.SegmentChangeGroup, error) {
	if result.GetPlanID() != t.GetPlanID() || result.GetState() != datapb.CompactionTaskState_completed {
		return nil, merr.WrapErrDataIntegrityMsg("invalid cluster worker result for plan %d", t.GetPlanID())
	}
	if t.GetType() != datapb.CompactionType_ClusterShuffleCompaction {
		return nil, merr.WrapErrDataIntegrityMsg("only ClusterShuffleCompaction stages cluster segment changes (got %s)", t.GetType())
	}
	routeSnap := t.GetRouteSnapshot()
	if routeSnap == nil || routeSnap.GetVersion() <= 0 {
		return nil, merr.WrapErrDataIntegrityMsg("cluster shuffle plan %d missing route snapshot version", t.GetPlanID())
	}
	routeSnap = proto.Clone(routeSnap).(*clusteringpb.ClusterSnapshotRef)

	var specialGroupID int64
	if m.ChunkManager != nil && routeSnap.GetPath() != "" {
		snap, rErr := m.LoadClusterStatsSnapshot(ctx, routeSnap.GetPath(), routeSnap)
		if rErr != nil {
			return nil, rErr
		}
		if snap != nil {
			specialGroupID = ResolveSnapshotSpecialGroupID(snap.Metadata())
		}
	}

	scope := &clusteringpb.ClusterScope{
		CollectionId: t.GetCollectionID(),
		PartitionId:  t.GetPartitionID(),
		Channel:      t.GetChannel(),
		FieldId:      t.GetClusteringKeyField().GetFieldID(),
	}
	cs := &model.ClusterChangeState{
		ClusterScope:        proto.Clone(scope).(*clusteringpb.ClusterScope),
		BaseSnapshotVersion: routeSnap.GetVersion(),
		ExpectedSnapshot:    routeSnap,
		SpecialGroupID:      specialGroupID,
		RepairGroupIDs:      normalizePositiveIDs(t.GetTargetClusterGroupIds()),
	}
	if delta := buildClusterDeltaState(scope, routeSnap.GetVersion(), result); delta != nil {
		cs.DeltaLogID = delta.DeltaLogID
		cs.GroupRowDeltas = delta.GroupRowDeltas
		cs.ChangedRows = delta.ChangedRows
	}

	g := &model.SegmentChangeGroup{
		GroupID:              t.GetPlanID(),
		SourceJobID:          t.GetPlanID(),
		Source:               model.SegmentChangeSourceClusterShuffle,
		CollectionID:         t.GetCollectionID(),
		PartitionID:          t.GetPartitionID(),
		VChannel:             t.GetChannel(),
		SupersededSegmentIDs: append([]int64(nil), t.GetInputSegments()...),
		Cluster:              cs,
	}
	// Check for an already-registered group BEFORE validating parent segment health,
	// because an idempotent replay after publication observes parents already Dropped.
	if existing := m.GetSegmentChangeGroup(ctx, 0, g.GroupID); existing != nil {
		incomingOutIDs := make([]int64, 0, len(result.GetSegments()))
		for _, seg := range result.GetSegments() {
			incomingOutIDs = append(incomingOutIDs, seg.GetSegmentID())
		}
		existingOutIDs := existing.InitialSegmentIDs
		if len(existingOutIDs) == 0 {
			existingOutIDs = existing.NewSegmentIDs
		}
		if existing.CollectionID != g.CollectionID ||
			existing.Source != g.Source ||
			existing.SourceJobID != g.SourceJobID ||
			existing.VChannel != g.VChannel ||
			!matchesProducerClusterGroup(existing, g) ||
			!segmentIDSetEqual(existingOutIDs, incomingOutIDs) {
			return nil, merr.WrapErrDataIntegrityMsg("producer %d conflicts with its registered group", g.SourceJobID)
		}
		return existing, nil
	}

	outputs, _, err := m.clusterCompactionOutputs(t, result)
	if err != nil {
		return nil, err
	}
	for _, out := range outputs {
		g.NewSegmentIDs = append(g.NewSegmentIDs, out.GetID())
		out.IsInvisible = true
	}
	staged, _, err := m.StageAdmittedChange(ctx, g, true, func(pack *UpdateSegmentPack) bool {
		for _, out := range outputs {
			pack.Segments[out.GetID()] = out.Clone()
			pack.Increments[out.GetID()] = metastore.BinlogsIncrement{Segment: out.SegmentInfo}
		}
		return true
	})
	if err != nil {
		return nil, err
	}
	for _, id := range t.GetInputSegments() {
		m.Segments.SetIsCompacting(id, true)
	}
	return staged, nil
}

func sameClusterDelta(a, b *model.ClusterChangeState) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.DeltaLogID == b.DeltaLogID &&
		a.ChangedRows == b.ChangedRows &&
		maps.Equal(a.GroupRowDeltas, b.GroupRowDeltas)
}

func sameClusterGroup(current, supplied *model.SegmentChangeGroup) bool {
	if current == nil || supplied == nil || current.Cluster == nil || supplied.Cluster == nil {
		return false
	}
	return current.GroupID == supplied.GroupID &&
		current.CollectionID == supplied.CollectionID &&
		current.PartitionID == supplied.PartitionID &&
		current.VChannel == supplied.VChannel &&
		current.Source == supplied.Source &&
		current.SourceJobID == supplied.SourceJobID &&
		proto.Equal(current.Cluster.Scope(), supplied.Cluster.Scope()) &&
		proto.Equal(current.Cluster.ExpectedSnapshot, supplied.Cluster.ExpectedSnapshot) &&
		proto.Equal(current.Cluster.PublishedSnapshot, supplied.Cluster.PublishedSnapshot)
}

func matchesProducerClusterGroup(current, supplied *model.SegmentChangeGroup) bool {
	if (current.Cluster != nil) != (supplied.Cluster != nil) ||
		current.HasCluster() != supplied.HasCluster() ||
		current.IsClusterSnapshotPublish() != supplied.IsClusterSnapshotPublish() {
		return false
	}
	if current.Cluster == nil {
		return true
	}
	curOut := current.InitialSegmentIDs
	if len(curOut) == 0 {
		curOut = current.NewSegmentIDs
	}
	supOut := supplied.InitialSegmentIDs
	if len(supOut) == 0 {
		supOut = supplied.NewSegmentIDs
	}
	if len(curOut) > 0 && len(supOut) > 0 && !segmentIDSetEqual(curOut, supOut) {
		return false
	}
	return sameClusterGroup(current, supplied) &&
		current.Cluster.BaseSnapshotVersion == supplied.Cluster.BaseSnapshotVersion &&
		sameClusterDelta(current.Cluster, supplied.Cluster) &&
		segmentIDSetEqual(current.SupersededSegmentIDs, supplied.SupersededSegmentIDs)
}

func findViewPartitionClusterStats(view *viewpb.DataViewOfCollection, scope *clusteringpb.ClusterScope) *viewpb.PartitionClusterStats {
	part := dataview.ClusterPartition(view, scope)
	if part == nil || scope == nil {
		return nil
	}
	for _, cs := range part.GetClusterStats() {
		if cs != nil && cs.GetFieldId() == scope.GetFieldId() {
			return cs
		}
	}
	return nil
}

// clusterLedgerFloorFromViewWithAnalyze resolves the active snapshot floor version for PrepareCommit from a borrowed DataView:
//   - When view == nil (standalone unit tests without DataViewManager): returns 1.
//   - When view != nil and scope has no active PartitionClusterStats (e.g. post-Truncate cleared ClusterStats): returns 0
//     so PrepareCommit silently discards stale deltas while letting routine segment metadata commit proceed.
//   - When view != nil and baseSnapshotVer > activeStats.Version (or expectedAnalyzeVer mismatches activeStats.AnalyzeVersion):
//     returns 0 so PrepareCommit discards stale deltas.
//   - Otherwise (1 <= baseSnapshotVer <= activeStats.Version): returns 1 so Zero-Abort concurrent Shuffle/Mix commits fold cleanly.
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
	activeStats := findViewPartitionClusterStats(view, scope)
	if activeStats == nil || activeStats.GetVersion() <= 0 {
		return 0
	}
	if baseSnapshotVer > activeStats.GetVersion() {
		return 0
	}
	if expectedAnalyzeVer > 0 && activeStats.GetAnalyzeVersion() > 0 && activeStats.GetAnalyzeVersion() != expectedAnalyzeVer {
		return 0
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
	activeStats := findViewPartitionClusterStats(view, scope)
	if activeStats == nil || activeStats.GetVersion() <= 0 {
		return merr.WrapErrDataIntegrityMsg("cluster shuffle group %d scope has no active cluster snapshot in commit marker", g.GroupID)
	}
	if c.BaseSnapshotVersion > activeStats.GetVersion() {
		return merr.WrapErrDataIntegrityMsg(
			"cluster shuffle group %d base snapshot version %d exceeds active version %d",
			g.GroupID, c.BaseSnapshotVersion, activeStats.GetVersion())
	}
	if c.ExpectedSnapshot != nil {
		expAnalyze, expOK := metautil.ParseClusterSnapshotRefAnalyzeVersion(c.ExpectedSnapshot)
		curAnalyze := activeStats.GetAnalyzeVersion()
		if expOK && expAnalyze > 0 && curAnalyze > 0 && expAnalyze != curAnalyze {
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

func (m *Meta) resolveGroupClusterLedgerFloor(ctx context.Context, dataView *viewpb.DataViewOfCollection, recovery bool, g *model.SegmentChangeGroup) (int64, error) {
	if g == nil || !g.HasClusterDelta() {
		return 0, nil
	}
	scope := g.Cluster.Scope()
	if scope == nil {
		return 0, nil
	}
	baseVer := g.Cluster.EffectiveBaseVersion()
	expectedAnalyzeVer := g.Cluster.EffectiveAnalyzeVersion()
	if dataView != nil {
		return clusterLedgerFloorFromViewWithAnalyze(dataView, scope, baseVer, expectedAnalyzeVer), nil
	}
	if recovery {
		if lister, ok := m.Catalog.(interface {
			ListClusterRecoveryDataViewsByCollection(context.Context, int64) ([]*viewpb.DataViewOfCollection, error)
		}); ok {
			views, err := lister.ListClusterRecoveryDataViewsByCollection(ctx, g.CollectionID)
			if err != nil {
				return 0, err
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
			if latest != nil {
				return clusterLedgerFloorFromViewWithAnalyze(latest, scope, baseVer, expectedAnalyzeVer), nil
			}
			return 0, nil
		}
		if _, hasRealCatalog := m.Catalog.(interface {
			ListAllClusterRecoveryDataViews(context.Context) ([]*viewpb.DataViewOfCollection, error)
		}); hasRealCatalog {
			views, err := metastore.ListValues[*viewpb.DataViewOfCollection](ctx, m.Catalog, metastore.DataViewType, []string{strconv.FormatInt(g.CollectionID, 10)})
			if err != nil {
				return 0, err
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
			if latest != nil {
				return clusterLedgerFloorFromViewWithAnalyze(latest, scope, baseVer, expectedAnalyzeVer), nil
			}
			return 0, nil
		}
		return 1, nil
	}
	if m.DataViewManager != nil {
		return 0, nil
	}
	return 1, nil
}

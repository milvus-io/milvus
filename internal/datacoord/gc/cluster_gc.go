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

package gc

import (
	"context"
	"strconv"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
)

type clusterReferences struct {
	paths         map[string]bool
	readablePaths map[string]bool
	deltaPaths    map[string]bool
	plans         map[int64]bool
	analyzes      map[int64]bool
}

func (r *clusterReferences) pin(ref *clusteringpb.ClusterSnapshotRef) {
	if ref != nil && ref.Path != "" {
		r.paths[ref.Path] = true
		r.readablePaths[ref.Path] = true
	}
}

func (r *clusterReferences) reserveOnly(ref *clusteringpb.ClusterSnapshotRef) {
	if ref != nil && ref.Path != "" {
		r.paths[ref.Path] = true
	}
}

type clusterViewCatalog interface {
	ListAllClusterRecoveryDataViews(context.Context) ([]*viewpb.DataViewOfCollection, error)
	ListClusterRecoveryQueryViews(context.Context) ([]*viewpb.QueryViewOfShard, error)
}

func (gc *GarbageCollector) clusterReferences(ctx context.Context, groups []*model.SegmentChangeGroup) (*clusterReferences, error) {
	r := &clusterReferences{
		paths:         make(map[string]bool),
		readablePaths: make(map[string]bool),
		deltaPaths:    make(map[string]bool),
		plans:         make(map[int64]bool),
		analyzes:      make(map[int64]bool),
	}
	if gc.Meta.DataViewManager != nil {
		registry, ok := gc.Meta.DataViewManager.(interface{ ReferencedClusterSnapshots() map[string]bool })
		if !ok {
			return nil, merr.WrapErrServiceNotReadyMsg("missing cluster DataView lease registry")
		}
		for k, v := range registry.ReferencedClusterSnapshots() {
			if v {
				r.paths[k] = true
				r.readablePaths[k] = true
			}
		}
		if deltaRegistry, ok := gc.Meta.DataViewManager.(interface{ ReferencedClusterDeltas() map[string]bool }); ok {
			for k, v := range deltaRegistry.ReferencedClusterDeltas() {
				if v {
					r.deltaPaths[k] = true
				}
			}
		}
	}

	catalog, ok := gc.Meta.Catalog.(clusterViewCatalog)
	if !ok {
		return nil, merr.WrapErrServiceNotReadyMsg("missing persistent cluster view registry")
	}
	for _, g := range groups {
		if !g.IsTerminal() && g.HasCluster() {
			r.plans[g.SourceJobID] = true
			r.pin(g.Cluster.ExpectedSnapshot)
			if g.Cluster.ProducedDelta != nil && g.Cluster.ProducedDelta.GetPath() != "" {
				r.deltaPaths[g.Cluster.ProducedDelta.GetPath()] = true
			}
			for _, dp := range g.Cluster.ConsumedDeltaPaths {
				if dp != "" {
					r.deltaPaths[dp] = true
				}
			}
			if g.Cluster.Finalized {
				r.pin(g.Cluster.PublishedSnapshot)
				r.reserveOnly(g.Cluster.CandidateSnapshot)
			} else {
				r.reserveOnly(g.Cluster.CandidateSnapshot)
				r.reserveOnly(g.Cluster.PublishedSnapshot)
			}
		}
	}
	views, err := catalog.ListAllClusterRecoveryDataViews(ctx)
	if err != nil {
		return nil, err
	}
	for _, v := range views {
		for _, shard := range v.GetShards() {
			for _, part := range shard.GetPartitions() {
				for _, ref := range part.GetClusterStats() {
					r.pin(ref)
				}
				for _, delta := range part.GetClusterDeltas() {
					if delta.GetPath() != "" {
						r.deltaPaths[delta.GetPath()] = true
					}
				}
			}
		}
	}
	// Remote QueryViews can survive collection drop or a restart before the
	// coordinator reacquires their DataView leases. The durable entry is removed
	// only after the registry has coordinated the drop with the nodes.
	queries, err := catalog.ListClusterRecoveryQueryViews(ctx)
	if err != nil {
		return nil, err
	}
	for _, q := range queries {
		for _, node := range q.GetQueryNode() {
			for _, part := range node.GetPartitions() {
				for _, ref := range part.GetClusterStats() {
					r.pin(ref)
				}
			}
		}
	}
	listedAnalyzes, err := gc.Meta.Catalog.List(ctx, metastore.AnalyzeTaskType, nil, metastore.ListOptions{})
	if err != nil {
		return nil, err
	}
	for _, v := range listedAnalyzes.Values {
		a := v.(*indexpb.AnalyzeTask)
		if !terminalClusterJob(a.GetState()) {
			r.pin(a.GetExpectedSnapshot())
		}
	}
	tasks, err := gc.Meta.Catalog.ListCompactionTask(ctx)
	if err != nil {
		return nil, err
	}
	for _, task := range tasks {
		if task.GetState() == datapb.CompactionTaskState_cleaned {
			continue
		}
		isCluster := task.GetType() == datapb.CompactionType_ClusteringCompaction && task.GetAnalyzeMode() != clusteringpb.AnalyzeMode_AnalyzeModeUnspecified
		isClusterSort := task.GetType() == datapb.CompactionType_SortCompaction && task.GetClusterOwnerPlanId() > 0
		isClusterMaintenance := task.GetType() == datapb.CompactionType_ClusterMaintenanceCompaction
		if !isCluster && !isClusterSort && !isClusterMaintenance {
			continue
		}
		r.plans[task.GetPlanID()] = true
		if task.GetClusterOwnerPlanId() > 0 {
			r.plans[task.GetClusterOwnerPlanId()] = true // a staged Sort can still be reading or uploading
		}
		if task.GetAnalyzeTaskID() > 0 {
			r.analyzes[task.GetAnalyzeTaskID()] = true
		}
		r.pin(task.GetMappingSnapshot())
		r.pin(task.GetExpectedSnapshot())
		for _, d := range task.GetClusterDeltas() {
			if d.GetPath() != "" {
				r.deltaPaths[d.GetPath()] = true
			}
		}
	}
	gc.clusterDependencyMu.Lock()
	for key := range gc.clusterDependencies {
		if !r.readablePaths[key] {
			delete(gc.clusterDependencies, key)
		}
	}
	gc.clusterDependencyMu.Unlock()
	return r, nil
}

func terminalClusterJob(state indexpb.JobState) bool {
	return state == indexpb.JobState_JobStateFinished || state == indexpb.JobState_JobStateFailed
}

func clusterOwnedCandidate(g *model.SegmentChangeGroup) *clusteringpb.ClusterSnapshotRef {
	if !g.HasCluster() {
		return nil
	}
	ref := g.Cluster.CandidateSnapshot
	if ref == nil {
		ref = g.Cluster.PublishedSnapshot
	}
	// A pure repair only names the predecessor. Its writer owns the private
	// attempt prefix and has no descriptor of its own.
	if proto.Equal(ref, g.Cluster.ExpectedSnapshot) {
		return nil
	}
	return ref
}

// A pinned committed head has no eligible object work.
func (gc *GarbageCollector) clusterReceiptsPinned(groups []*model.SegmentChangeGroup) bool {
	if len(groups) == 0 {
		return true
	}
	registry, ok := gc.Meta.DataViewManager.(interface{ ReferencedClusterSnapshots() map[string]bool })
	if !ok {
		return false
	}
	pinned := registry.ReferencedClusterSnapshots()
	var pinnedDeltas map[string]bool
	if deltaReg, ok := gc.Meta.DataViewManager.(interface{ ReferencedClusterDeltas() map[string]bool }); ok {
		pinnedDeltas = deltaReg.ReferencedClusterDeltas()
	}
	for _, g := range groups {
		if !g.HasCluster() || g.State != model.SegmentChangeStateCommitted || g.ClusterDropped() {
			return false
		}
		for _, dp := range g.Cluster.ConsumedDeltaPaths {
			if dp != "" && !pinnedDeltas[dp] {
				return false
			}
		}
		ref := clusterOwnedCandidate(g)
		if ref == nil {
			return false
		}
		if !pinned[ref.GetPath()] {
			return false
		}
	}
	return true
}

// RecycleClusterAttempts uses the durable writer ledger rather than listing
// the snapshot bucket. Unknown namespaces never become cleanup candidates.
func (gc *GarbageCollector) RecycleClusterAttempts(ctx context.Context, signal <-chan gcCmd) {
	groups := gc.Meta.ClusterGCReceipts()
	// Take the Analyze inventory before examining parent tasks. Admission persists
	// the parent before creating an AnalyzeTask, so a new child cannot be misclassified.
	var finished []*indexpb.AnalyzeTask
	if gc.Option.AnalyzeMeta != nil {
		for _, a := range gc.Option.AnalyzeMeta.GetAllTasks() {
			if a.Mode != clusteringpb.AnalyzeMode_AnalyzeModeUnspecified && terminalClusterJob(a.State) {
				finished = append(finished, a)
			}
		}
	}
	if len(finished) == 0 && gc.clusterReceiptsPinned(groups) {
		return
	}
	refs, err := gc.clusterReferences(ctx, groups)
	if err != nil {
		mlog.Warn(ctx, "failed to collect cluster snapshot references", mlog.Err(err))
		return
	}
	for _, a := range finished {
		if !refs.analyzes[a.TaskID] {
			scope := &clusteringpb.ClusterScope{CollectionId: a.CollectionID, PartitionId: a.PartitionID, FieldId: a.FieldID}
			if err := gc.Option.AnalyzeMeta.DropTerminalClusterTask(ctx, a.TaskID, a.Mode, scope); err != nil {
				mlog.Warn(ctx, "failed to retire global Analyze task", mlog.FieldTaskID(a.TaskID), mlog.Err(err))
			}
		}
	}
	planOwners := make(map[int64]int)
	prefixOwners := make(map[[2]int64]int)
	descriptorOwners := make(map[string]int)
	for _, g := range groups {
		if !g.HasCluster() {
			continue
		}
		planOwners[g.SourceJobID]++
		prefixOwners[[2]int64{g.SourceJobID, g.Cluster.Attempt}]++
		if ref := clusterOwnedCandidate(g); ref != nil {
			descriptorOwners[ref.Path]++
		}
	}
	for _, g := range groups {
		if ctx.Err() != nil {
			return
		}
		gc.ackSignal(signal)
		if !g.HasCluster() || !g.IsTerminal() || refs.plans[g.SourceJobID] || g.Cluster.Attempt <= 0 || g.SourceJobID <= 0 ||
			prefixOwners[[2]int64{g.SourceJobID, g.Cluster.Attempt}] != 1 || (gc.PausedCollection != nil && gc.IsPaused(g.CollectionID)) {
			continue
		}
		ref := clusterOwnedCandidate(g)
		if ref != nil && descriptorOwners[ref.Path] != 1 {
			continue
		}
		if err := gc.recycleClusterReceipt(ctx, g, ref, refs, planOwners[g.SourceJobID] == 1); err != nil {
			mlog.Warn(ctx, "failed to retire cluster artifacts", mlog.Int64("planID", g.SourceJobID), mlog.Int64("attempt", g.Cluster.Attempt), mlog.Err(err))
		}
	}
}

func (gc *GarbageCollector) recycleClusterReceipt(ctx context.Context, g *model.SegmentChangeGroup, ref *clusteringpb.ClusterSnapshotRef, refs *clusterReferences, solePlanOwner bool) error {
	cli := gc.Option.Cli
	prefix := metautil.ClusterAttemptPrefix(cli.RootPath(), g.SourceJobID, g.Cluster.Attempt)
	if ref != nil {
		scope, version, ok := metautil.ParseClusterStatsSnapshotPath(cli.RootPath(), ref.Path)
		if !ok || !proto.Equal(scope, ref.Scope) || version != ref.Version || scope.CollectionId != g.CollectionID || scope.PartitionId != g.PartitionID || scope.Channel != g.VChannel {
			return merr.WrapErrDataIntegrityMsg("invalid owned cluster descriptor for group %d", g.GroupID)
		}
	}
	if ref != nil && refs.paths[ref.Path] {
		// Even while a committed Maintenance snapshot remains live in DataView,
		// eagerly delete any consumed MCDP delta files once no DataView lease
		// or in-flight task references them.
		if g.State == model.SegmentChangeStateCommitted {
			for _, dp := range g.Cluster.ConsumedDeltaPaths {
				if dp != "" && !refs.deltaPaths[dp] {
					if _, _, _, ok := metautil.ParseClusterDeltaPath(cli.RootPath(), dp); ok {
						_ = cli.Remove(ctx, dp)
					}
				}
			}
		}
		return nil
	}
	needsQuarantine := g.ClusterDropped() && g.State != model.SegmentChangeStateCommitted && g.Cluster.GC&model.ClusterDropQuarantined == 0
	var sharedFiles map[string]bool
	if g.Cluster.GC&model.ClusterAttemptRemoved == 0 || needsQuarantine {
		var err error
		sharedFiles, err = gc.sharedClusterObjects(ctx, g, refs, prefix)
		if err != nil {
			return err
		}
	}
	cleanPlanDriftPartials := func() {
		if dp := g.Cluster.DriftPartialPath; dp != "" {
			if pID, _, ok := metautil.ParseClusterDriftPartialPath(cli.RootPath(), dp); ok && pID == g.SourceJobID {
				_ = cli.Remove(ctx, dp)
			}
		}
		if pd := g.Cluster.ProducedDelta; pd != nil && pd.GetPath() != "" && !refs.deltaPaths[pd.GetPath()] {
			if _, deltaID, _, ok := metautil.ParseClusterDeltaPath(cli.RootPath(), pd.GetPath()); ok && deltaID == g.SourceJobID {
				_ = cli.Remove(ctx, pd.GetPath())
			}
		}
		for _, dp := range g.Cluster.ConsumedDeltaPaths {
			if dp != "" && !refs.deltaPaths[dp] {
				if _, _, _, ok := metautil.ParseClusterDeltaPath(cli.RootPath(), dp); ok {
					_ = cli.Remove(ctx, dp)
				}
			}
		}
		if solePlanOwner {
			planPrefix := metautil.ClusterAttemptsPrefix(cli.RootPath()) + strconv.FormatInt(g.SourceJobID, 10) + "/"
			_ = cli.WalkWithPrefix(ctx, planPrefix, true, func(o *storage.ChunkObjectInfo) bool {
				if pID, _, ok := metautil.ParseClusterDriftPartialPath(cli.RootPath(), o.FilePath); ok && pID == g.SourceJobID {
					_ = cli.Remove(ctx, o.FilePath)
				}
				return ctx.Err() == nil
			})
		}
	}
	// Do not retire a committed DeltaAppend receipt while its produced delta is still unconsumed,
	// nor a committed Maintenance receipt while any consumed delta is still pinned by a live DataView lease.
	if g.State == model.SegmentChangeStateCommitted {
		if pd := g.Cluster.ProducedDelta; pd != nil && refs.deltaPaths[pd.GetPath()] {
			return nil
		}
		for _, dp := range g.Cluster.ConsumedDeltaPaths {
			if refs.deltaPaths[dp] {
				return nil
			}
		}
	}
	if len(sharedFiles) > 0 {
		// A live partial snapshot (e.g. count-file calibration) still references
		// centroids/head files under this attempt prefix. Retire our unreferenced
		// descriptor and any unshared attempt objects (like old cluster_counts or
		// drift_partial), keeping the receipt alive until those shared files retire.
		_ = cli.WalkWithPrefix(ctx, prefix, true, func(o *storage.ChunkObjectInfo) bool {
			if !sharedFiles[o.FilePath] {
				_ = cli.Remove(ctx, o.FilePath)
			}
			return ctx.Err() == nil
		})
		cleanPlanDriftPartials()
		if g.Cluster.GC&model.ClusterDescriptorRemoved == 0 {
			if ref != nil {
				if err := cli.Remove(ctx, ref.Path); err != nil {
					return err
				}
			}
			return gc.Meta.CheckpointClusterGC(ctx, g, model.ClusterDescriptorRemoved)
		}
		return nil
	}
	if g.ClusterDropped() && g.State != model.SegmentChangeStateCommitted {
		if needsQuarantine {
			if err := cli.RemoveWithPrefix(ctx, prefix); err != nil {
				return err
			}
			cleanPlanDriftPartials()
			return gc.Meta.CheckpointClusterGC(ctx, g, model.ClusterDropQuarantined)
		}
		if time.Since(time.UnixMilli(g.Cluster.GCQuarantinedAt)) < gc.Option.MissingTolerance {
			return nil
		}
	}
	if g.Cluster.GC&model.ClusterAttemptRemoved == 0 {
		if err := cli.RemoveWithPrefix(ctx, prefix); err != nil {
			return err
		}
		cleanPlanDriftPartials()
		if err := gc.Meta.CheckpointClusterGC(ctx, g, model.ClusterAttemptRemoved); err != nil {
			return err
		}
	}
	if g.Cluster.GC&model.ClusterDescriptorRemoved == 0 {
		if ref != nil {
			if err := cli.Remove(ctx, ref.Path); err != nil {
				return err
			}
		}
		if err := gc.Meta.CheckpointClusterGC(ctx, g, model.ClusterDescriptorRemoved); err != nil {
			return err
		}
	}
	return gc.Meta.DeleteRetiredClusterReceipt(ctx, g)
}

// Read live referenced descriptors once (cached in clusterDependencies) and
// protect any object they share with a retiring attempt (including centroids
// and head index files reused across partial manifest calibrations).
func (gc *GarbageCollector) sharedClusterObjects(ctx context.Context, g *model.SegmentChangeGroup, refs *clusterReferences, prefix string) (map[string]bool, error) {
	gc.clusterDependencyMu.Lock()
	defer gc.clusterDependencyMu.Unlock()
	var shared map[string]bool
	for key := range refs.readablePaths {
		scope, version, valid := metautil.ParseClusterStatsSnapshotPath(gc.Option.Cli.RootPath(), key)
		if !valid {
			mlog.Warn(ctx, "skipping invalid cluster snapshot path during GC", mlog.String("path", key))
			continue
		}
		// Partial snapshots can only reuse objects within their own scope.
		// Isolating by scope ensures a corrupted snapshot on another collection
		// or partition never blocks GC for unrelated scopes.
		if scope.CollectionId != g.CollectionID || scope.PartitionId != g.PartitionID || scope.Channel != g.VChannel {
			continue
		}
		files, ok := gc.clusterDependencies[key]
		if !ok {
			data, err := gc.Option.Cli.Read(ctx, key)
			if err != nil {
				return nil, err
			}
			s, err := clusterutil.UnmarshalSnapshot(data)
			if err != nil {
				mlog.Warn(ctx, "skipping corrupted cluster snapshot descriptor during GC", mlog.String("path", key), mlog.Err(err))
				continue
			}
			md := s.Metadata()
			if err := clusterutil.ValidateSnapshotBinding(md, &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: version, Path: key}); err != nil {
				mlog.Warn(ctx, "skipping mismatched cluster snapshot descriptor during GC", mlog.String("path", key), mlog.Err(err))
				continue
			}
			files = append([]string{md.GetCentroidsFile(), md.GetClusterCountFile()}, md.GetHeadIndexFiles()...)
			if gc.clusterDependencies == nil {
				gc.clusterDependencies = make(map[string][]string)
			}
			gc.clusterDependencies[key] = files
		}
		for _, file := range files {
			if strings.HasPrefix(file, prefix) {
				if shared == nil {
					shared = make(map[string]bool)
				}
				shared[file] = true
			}
		}
	}
	return shared, nil
}

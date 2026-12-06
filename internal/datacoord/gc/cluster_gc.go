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
	"strings"
	"time"

	"github.com/milvus-io/milvus/internal/metastore"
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

// clusterReferences separates readable live snapshot paths from reserved-only candidate directories:
//   - pin(): snapshot is already published/persisted; GC protects both the descriptor and its
//     referenced MCCN/MCCC/head objects (fail-closed if unreadable).
//   - reserveOnly(): in-flight CandidateSnapshot may be uploading centroids/counts/head objects
//     before writing its descriptor, so GC protects the entire candidate version directory prefix
//     without attempting to read the descriptor yet.
type clusterReferences struct {
	paths         map[string]bool
	readablePaths map[string]bool
	candidateDirs map[string]bool
	analyzes      map[int64]bool
}

func (r *clusterReferences) pin(ref *clusteringpb.ClusterSnapshotRef) {
	if ref != nil && ref.Path != "" {
		r.paths[ref.Path] = true
		r.readablePaths[ref.Path] = true
	}
}

func (r *clusterReferences) reserveOnly(root string, ref *clusteringpb.ClusterSnapshotRef) {
	if ref == nil {
		return
	}
	if ref.Path != "" {
		r.paths[ref.Path] = true
		if dir, ok := strings.CutSuffix(ref.Path, metautil.ClusterSnapshotFile); ok && strings.HasSuffix(dir, "/") {
			r.candidateDirs[dir] = true
		}
	}
	if scope := ref.GetScope(); scope != nil && scope.GetCollectionId() > 0 && scope.GetPartitionId() > 0 && scope.GetChannel() != "" && scope.GetFieldId() > 0 && ref.GetVersion() > 0 {
		dir := metautil.BuildClusterStatsSnapshotDir(root, scope.GetCollectionId(), scope.GetPartitionId(), scope.GetChannel(), scope.GetFieldId(), ref.GetVersion())
		r.candidateDirs[dir] = true
	}
}

func (r *clusterReferences) inCandidateDir(key string) bool {
	for dir := range r.candidateDirs {
		if strings.HasPrefix(key, dir) {
			return true
		}
	}
	return false
}

type clusterViewCatalog interface {
	ListAllClusterRecoveryDataViews(context.Context) ([]*viewpb.DataViewOfCollection, error)
	ListClusterRecoveryQueryViews(context.Context) ([]*viewpb.QueryViewOfShard, error)
}

func terminalClusterJob(state indexpb.JobState) bool {
	return state == indexpb.JobState_JobStateFinished || state == indexpb.JobState_JobStateFailed
}

// collectClusterReferences gathers every live snapshot descriptor and active
// producer ID from resident DataViews, persisted views, non-terminal
// SegmentChangeGroups, active AnalyzeTasks, and non-cleaned CompactionTasks.
func (gc *GarbageCollector) collectClusterReferences(ctx context.Context) (*clusterReferences, error) {
	root := gc.Option.Cli.RootPath()
	r := &clusterReferences{
		paths:         make(map[string]bool),
		readablePaths: make(map[string]bool),
		candidateDirs: make(map[string]bool),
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
	}

	catalog, ok := gc.Meta.Catalog.(clusterViewCatalog)
	if !ok {
		return nil, merr.WrapErrServiceNotReadyMsg("missing persistent cluster view registry")
	}
	for _, g := range gc.Meta.GetSegmentChangeGroupsByCollection(ctx, 0) {
		if !g.IsTerminal() && g.HasCluster() {
			r.pin(g.Cluster.ExpectedSnapshot)
			r.pin(g.Cluster.PublishedSnapshot)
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
			}
		}
	}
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
			r.analyzes[a.GetTaskID()] = true
			r.pin(a.GetExpectedSnapshot())
			r.reserveOnly(root, a.GetCandidateSnapshot())
			r.pin(a.GetPublishedSnapshot())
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
		if task.GetType() != datapb.CompactionType_ClusteringCompaction &&
			task.GetType() != datapb.CompactionType_ClusterShuffleCompaction {
			continue
		}
		if task.GetAnalyzeTaskID() > 0 {
			r.analyzes[task.GetAnalyzeTaskID()] = true
		}
		r.pin(task.GetExpectedSnapshot())
		r.reserveOnly(root, task.GetCandidateSnapshot())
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

// resolveProtectedClusterFiles reads each live snapshot descriptor (cached in
// clusterDependencies) and returns the union of object paths they depend on
// (centroids, cluster counts, head index files). Fail-closed: if any live
// descriptor cannot be read, returns an error so the sweep is skipped.
func (gc *GarbageCollector) resolveProtectedClusterFiles(ctx context.Context, refs *clusterReferences) (map[string]bool, error) {
	gc.clusterDependencyMu.Lock()
	defer gc.clusterDependencyMu.Unlock()
	protected := make(map[string]bool)
	for key := range refs.readablePaths {
		scope, version, valid := metautil.ParseClusterStatsSnapshotPath(gc.Option.Cli.RootPath(), key)
		if !valid {
			mlog.Warn(ctx, "skipping invalid cluster snapshot path during GC", mlog.String("path", key))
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
			if vec := md.GetVector(); vec != nil {
				files = append([]string{vec.GetCentroidsFile(), vec.GetClusterCountFile()}, vec.GetHeadIndexFiles()...)
			}
			if gc.clusterDependencies == nil {
				gc.clusterDependencies = make(map[string][]string)
			}
			gc.clusterDependencies[key] = files
		}
		for _, f := range files {
			if f != "" {
				protected[f] = true
			}
		}
	}
	return protected, nil
}

// RecycleClusterArtifacts performs a single-pass stateless mark-and-sweep over
// <root>/cluster_snapshot/ (covering both snapshot descriptors and their MCCN/MCCC/head
// artifacts), and retires finished cluster AnalyzeTasks that are no longer referenced
// by active compaction tasks.
func (gc *GarbageCollector) RecycleClusterArtifacts(ctx context.Context, signal <-chan gcCmd) {
	refs, err := gc.collectClusterReferences(ctx)
	if err != nil {
		mlog.Warn(ctx, "failed to collect cluster snapshot references", mlog.Err(err))
		return
	}
	if gc.Option.AnalyzeMeta != nil {
		for _, a := range gc.Option.AnalyzeMeta.GetAllTasks() {
			if a.Mode != clusteringpb.AnalyzeMode_AnalyzeModeUnspecified && terminalClusterJob(a.State) && !refs.analyzes[a.TaskID] {
				scope := &clusteringpb.ClusterScope{CollectionId: a.CollectionID, PartitionId: a.PartitionID, FieldId: a.FieldID}
				if err := gc.Option.AnalyzeMeta.DropTerminalClusterTask(ctx, a.TaskID, a.Mode, scope); err != nil {
					mlog.Warn(ctx, "failed to retire cluster Analyze task", mlog.FieldTaskID(a.TaskID), mlog.Err(err))
				}
			}
		}
	}
	protectedFiles, err := gc.resolveProtectedClusterFiles(ctx, refs)
	if err != nil {
		mlog.Warn(ctx, "aborting cluster artifact sweep: failed to resolve live snapshot dependencies", mlog.Err(err))
		return
	}

	cli := gc.Option.Cli
	root := cli.RootPath()
	// Sweep unreferenced descriptors and artifact objects under <root>/cluster_snapshot/
	// at per-file granularity so counts-only RefreshStats snapshots can safely reuse
	// centroids.bin and head/* from earlier version directories.
	snapshotPrefix := metautil.ClusterSnapshotsPrefix(root)
	_ = cli.WalkWithPrefix(ctx, snapshotPrefix, true, func(o *storage.ChunkObjectInfo) bool {
		if signal != nil {
			gc.ackSignal(signal)
		}
		if refs.paths[o.FilePath] || protectedFiles[o.FilePath] || refs.inCandidateDir(o.FilePath) ||
			o.ModifyTime.IsZero() || time.Since(o.ModifyTime) < gc.Option.MissingTolerance {
			return ctx.Err() == nil
		}
		if scope, _, _, ok := metautil.ParseClusterSnapshotObject(root, o.FilePath); ok &&
			gc.PausedCollection != nil && gc.IsPaused(scope.CollectionId) {
			return ctx.Err() == nil
		}
		if rmErr := cli.Remove(ctx, o.FilePath); rmErr != nil {
			mlog.Warn(ctx, "failed to remove unreferenced cluster snapshot object", mlog.String("key", o.FilePath), mlog.Err(rmErr))
		}
		return ctx.Err() == nil
	})
}

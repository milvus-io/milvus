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
	"cmp"
	"context"
	"slices"
	"strings"
	"time"

	"github.com/milvus-io/milvus/internal/datacoord/analyze"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

// clusterReferences separates readable live snapshot paths from reserved-only candidate directories:
//   - pin(): snapshot is already published/persisted; GC protects both the descriptor and its
//     referenced centroids, head and scalar sample objects (per-scope fail-closed if unreadable).
//   - reserveOnly(): in-flight CandidateSnapshot (Init AnalyzeTask or standalone clusterRefreshTask)
//     may be uploading centroids/head objects inside its immutable 7-level
//     <analyze_version>/<version>-<attemptUUID>/ directory before writing its descriptor, so GC
//     protects that exact attempt directory prefix without attempting to read the descriptor yet.
type clusterReferences struct {
	paths                map[string]bool
	readablePaths        map[string]bool
	candidateDirs        map[string]bool
	analyzes             map[int64]bool
	activeAnalyzeVersion map[meta.ClusterScopeKey]int64
	maxPublishedVersion  map[meta.ClusterScopeKey]int64
	livePublishedByVer   map[meta.ClusterScopeKey]map[int64]map[string]bool
}

func (r *clusterReferences) pin(ref *clusteringpb.ClusterSnapshotRef) {
	if ref != nil && ref.Path != "" {
		r.paths[ref.Path] = true
		r.readablePaths[ref.Path] = true
	}
}

func (r *clusterReferences) recordPublishedPath(scope *clusteringpb.ClusterScope, analyzeVer, ver int64, path string) {
	if scope == nil || analyzeVer <= 0 || ver <= 0 || path == "" {
		return
	}
	key := meta.MakeClusterScopeKey(scope)
	curAnalyze := r.activeAnalyzeVersion[key]
	if analyzeVer < curAnalyze {
		// Superseded analyze_version from a prior Init incarnation: if still referenced by an old
		// DataView lease, pin() already protects it directly, without letting it pollute the active
		// analyze_version's retention window.
		return
	}
	if analyzeVer > curAnalyze {
		r.activeAnalyzeVersion[key] = analyzeVer
		r.maxPublishedVersion[key] = ver
		r.livePublishedByVer[key] = map[int64]map[string]bool{
			ver: {path: true},
		}
		return
	}
	if ver > r.maxPublishedVersion[key] {
		r.maxPublishedVersion[key] = ver
	}
	if r.livePublishedByVer[key] == nil {
		r.livePublishedByVer[key] = make(map[int64]map[string]bool)
	}
	if r.livePublishedByVer[key][ver] == nil {
		r.livePublishedByVer[key][ver] = make(map[string]bool)
	}
	r.livePublishedByVer[key][ver][path] = true
}

func (r *clusterReferences) pinPublished(root string, ref *clusteringpb.ClusterSnapshotRef) {
	r.pin(ref)
	if ref != nil && ref.GetPath() != "" {
		if scope, analyzeVer, ver, ok := metautil.ParseClusterStatsSnapshotPath(root, ref.GetPath()); ok {
			r.recordPublishedPath(scope, analyzeVer, ver, ref.GetPath())
		}
	}
}

func (r *clusterReferences) reserveOnly(ref *clusteringpb.ClusterSnapshotRef) {
	if ref == nil || ref.Path == "" {
		return
	}
	r.paths[ref.Path] = true
	if dir, ok := metautil.ClusterSnapshotDirFromPath(ref.Path); ok {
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
}

func terminalClusterJob(state indexpb.JobState) bool {
	return state == indexpb.JobState_JobStateFinished || state == indexpb.JobState_JobStateFailed
}

// isUnexpiredAtSweepStart evaluates retention age relative to a fixed sweepStart timestamp captured
// BEFORE WalkWithPrefix. Objects with zero ModifyTime or ModifyTime >= sweepStart (clamped age <= 0,
// e.g. uploaded during a slow walk) are unconditionally treated as unexpired and never deleted.
func isUnexpiredAtSweepStart(sweepStart, modifyTime time.Time, tolerance time.Duration) bool {
	if modifyTime.IsZero() || !modifyTime.Before(sweepStart) {
		return true
	}
	return sweepStart.Sub(modifyTime) < tolerance
}

// collectClusterReferences gathers every live snapshot descriptor and active
// producer ID in strict producer-before-consumer order:
//
//	in-flight standalone clusterRefreshTasks (ActiveRefreshRefs)
//	-> CompactionTasks -> AnalyzeTasks (Init) -> non-terminal SegmentChangeGroups
//	-> persisted DataViews -> resident DataViewManager leases
//
// Scanning producers before consumers guarantees monotonicity against concurrent
// handoffs (e.g. Refresh/Init -> DataView or CompactionTask -> SegmentChangeGroup).
func (gc *GarbageCollector) collectClusterReferences(ctx context.Context) (*clusterReferences, error) {
	root := gc.Option.Cli.RootPath()
	r := &clusterReferences{
		paths:                make(map[string]bool),
		readablePaths:        make(map[string]bool),
		candidateDirs:        make(map[string]bool),
		analyzes:             make(map[int64]bool),
		activeAnalyzeVersion: make(map[meta.ClusterScopeKey]int64),
		maxPublishedVersion:  make(map[meta.ClusterScopeKey]int64),
		livePublishedByVer:   make(map[meta.ClusterScopeKey]map[int64]map[string]bool),
	}

	catalog, ok := gc.Meta.Catalog.(clusterViewCatalog)
	if !ok {
		return nil, merr.WrapErrServiceNotReadyMsg("missing persistent cluster DataView registry")
	}

	// 1. Producers: in-flight standalone clusterRefreshTasks, CompactionTasks, Init AnalyzeTasks, SegmentChangeGroups.
	if gc.Option.ActiveRefreshRefs != nil {
		expectedRefs, candidateRefs := gc.Option.ActiveRefreshRefs()
		for _, ref := range expectedRefs {
			r.pin(ref)
		}
		for _, ref := range candidateRefs {
			r.reserveOnly(ref)
		}
	}

	tasks, err := metastore.ListValues[*datapb.CompactionTask](ctx, gc.Meta.Catalog, metastore.CompactionTaskType, nil)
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
		r.pin(task.GetRouteSnapshot())
	}

	listedAnalyzes, err := gc.Meta.Catalog.List(ctx, metastore.AnalyzeTaskType, nil, metastore.ListOptions{})
	if err != nil {
		return nil, err
	}
	for _, v := range listedAnalyzes.Values {
		a := v.(*indexpb.AnalyzeTask)
		isClusterInit := analyze.IsClusterInitAnalyzeTask(a)
		if !terminalClusterJob(a.GetState()) || (isClusterInit && !a.GetReconciled()) {
			r.analyzes[a.GetTaskID()] = true
			r.reserveOnly(a.GetCandidateSnapshot())
			r.pin(a.GetPublishedSnapshot())
		}
	}
	if gc.Option.AnalyzeMeta != nil {
		for _, a := range gc.Option.AnalyzeMeta.GetAllTasks() {
			if a == nil {
				continue
			}
			isClusterInit := analyze.IsClusterInitAnalyzeTask(a)
			if !terminalClusterJob(a.GetState()) || (isClusterInit && !a.GetReconciled()) {
				r.analyzes[a.GetTaskID()] = true
				r.reserveOnly(a.GetCandidateSnapshot())
				r.pin(a.GetPublishedSnapshot())
			}
		}
	}

	for _, g := range gc.Meta.GetSegmentChangeGroupsByCollection(ctx, 0) {
		if !g.IsTerminal() && g.Cluster != nil {
			r.pin(g.Cluster.ExpectedSnapshot)
			r.pin(g.Cluster.PublishedSnapshot)
		}
	}

	// 2. Consumers: persisted DataViews and resident DataViewManager leases (including Refresh & QueryView leases).
	views, err := catalog.ListAllClusterRecoveryDataViews(ctx)
	if err != nil {
		return nil, err
	}
	for _, v := range views {
		collID := v.GetCollectionId()
		for _, shard := range v.GetShards() {
			ch := shard.GetVchannel()
			for _, part := range shard.GetPartitions() {
				partID := part.GetPartitionId()
				for _, cs := range part.GetClusterStats() {
					if cs == nil || len(cs.ProtoReflect().GetUnknown()) > 0 {
						return nil, merr.WrapErrDataIntegrityMsg(
							"corrupt or unrecognized PartitionClusterStats in collection %d partition %d channel %q",
							collID, partID, ch)
					}
					ref := dataview.PartitionStatsToSnapshotRef(root, collID, partID, ch, cs)
					if ref == nil {
						return nil, merr.WrapErrDataIntegrityMsg(
							"unparseable PartitionClusterStats in collection %d partition %d channel %q field %d",
							collID, partID, ch, cs.GetFieldId())
					}
					r.pinPublished(root, ref)
				}
			}
		}
	}

	if gc.Meta.DataViewManager != nil {
		registry, ok := gc.Meta.DataViewManager.(interface{ ReferencedClusterSnapshots(string) map[string]bool })
		if !ok {
			return nil, merr.WrapErrServiceNotReadyMsg("missing cluster DataView lease registry")
		}
		for k, v := range registry.ReferencedClusterSnapshots(root) {
			if v {
				scope, analyzeVer, ver, ok := metautil.ParseClusterStatsSnapshotPath(root, k)
				if !ok || ver <= 0 {
					return nil, merr.WrapErrDataIntegrityMsg("fail-closed GC: invalid referenced cluster snapshot path %q", k)
				}
				r.paths[k] = true
				r.readablePaths[k] = true
				r.recordPublishedPath(scope, analyzeVer, ver, k)
			}
		}
	}

	return r, nil
}

type depResolveKind int

const (
	depResolved depResolveKind = iota
	depReadError
	depCorruptDescriptor
)

// resolveSnapshotDependencies resolves the artifact dependencies (centroids.parquet,
// head and optional scalar sample files) for a single 7-level snapshot descriptor without holding clusterDependencyMu
// across object-storage Read calls.
func (gc *GarbageCollector) resolveSnapshotDependencies(
	ctx context.Context,
	key string,
	scope *clusteringpb.ClusterScope,
	version int64,
) ([]string, depResolveKind, error) {
	gc.clusterDependencyMu.Lock()
	files, ok := gc.clusterDependencies[key]
	gc.clusterDependencyMu.Unlock()
	if ok {
		return files, depResolved, nil
	}

	data, err := gc.Option.Cli.Read(ctx, key)
	if err != nil {
		return nil, depReadError, err
	}
	s, err := clusterutil.UnmarshalSnapshot(data)
	if err != nil {
		return nil, depCorruptDescriptor, err
	}
	md := s.Metadata()
	if err := clusterutil.ValidateSnapshotBinding(md, &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: version, Path: key}); err != nil {
		return nil, depCorruptDescriptor, err
	}
	if vec := md.GetVector(); vec != nil {
		if f := vec.GetCentroidsFile(); f != "" {
			files = append(files, f)
		}
		files = append(files, vec.GetHeadIndexFiles()...)
		if file := vec.GetScalarSampleFile(); file != "" {
			files = append(files, file)
		}
	}

	gc.clusterDependencyMu.Lock()
	if gc.clusterDependencies == nil {
		gc.clusterDependencies = make(map[string][]string)
	}
	gc.clusterDependencies[key] = files
	gc.clusterDependencyMu.Unlock()
	return files, depResolved, nil
}

// resolveProtectedClusterFiles reads each live snapshot descriptor (cached in
// clusterDependencies) and returns the union of object paths they depend on,
// plus the set of scopes that failed to resolve cleanly (strict per-scope fail-closed).
func (gc *GarbageCollector) resolveProtectedClusterFiles(ctx context.Context, refs *clusterReferences) (map[string]bool, map[meta.ClusterScopeKey]bool, error) {
	protected := make(map[string]bool)
	abortedScopes := make(map[meta.ClusterScopeKey]bool)
	root := gc.Option.Cli.RootPath()
	for key := range refs.readablePaths {
		scope, _, version, valid := metautil.ParseClusterStatsSnapshotPath(root, key)
		if !valid {
			return nil, nil, merr.WrapErrDataIntegrityMsg("fail-closed GC: invalid pinned cluster snapshot path %q", key)
		}
		scopeKey := meta.MakeClusterScopeKey(scope)
		files, kind, err := gc.resolveSnapshotDependencies(ctx, key, scope, version)
		if kind != depResolved {
			mlog.Error(ctx, "fail-closed GC: aborting scope sweep because live snapshot descriptor could not be resolved",
				mlog.String("path", key), mlog.Err(err))
			abortedScopes[scopeKey] = true
			continue
		}
		for _, f := range files {
			if f != "" {
				protected[f] = true
			}
		}
	}
	return protected, abortedScopes, nil
}

// RecycleClusterArtifacts performs a stateless fail-closed mark-and-sweep over
// <root>/cluster_snapshot/ (supporting 7-level <analyze_version>/<version>-<attemptUUID>/
// directories, retaining ClusterIndexSnapshotGCRetainVersions historical versions within
// the active <analyze_version>), retires reconciled terminal Init AnalyzeTasks, and sweeps
// orphan <delta_log_id>.parquet files under <root>/cluster_delta/.
func (gc *GarbageCollector) RecycleClusterArtifacts(ctx context.Context, signal <-chan gcCmd) {
	cli := gc.Option.Cli
	root := cli.RootPath()
	retainVersions := paramtable.Get().DataCoordCfg.ClusterIndexSnapshotGCRetainVersions.GetAsInt()
	retainDuration := paramtable.Get().DataCoordCfg.ClusterIndexSnapshotGCRetainDuration.GetAsDuration(time.Second)
	tolerance := gc.Option.MissingTolerance
	if retainDuration > tolerance {
		tolerance = retainDuration
	}

	// Walk-First: enumerate object storage with a fixed sweepStart timestamp BEFORE collecting
	// live references so any snapshot uploaded/published during a slow walk is guaranteed either
	// to have ModifyTime >= cutoff or to appear in the subsequent producer-before-consumer refs scan.
	sweepStart := time.Now()
	type scannedObj struct {
		info       *storage.ChunkObjectInfo
		scope      *clusteringpb.ClusterScope
		analyzeVer int64
		version    int64
		rel        string
		parsed     bool
	}
	var objects []scannedObj
	snapshotPrefix := metautil.ClusterSnapshotsPrefix(root)
	walkErr := cli.WalkWithPrefix(ctx, snapshotPrefix, true, func(o *storage.ChunkObjectInfo) bool {
		if signal != nil {
			gc.ackSignal(signal)
		}
		scope, analyzeVer, ver, _, rel, ok := metautil.ParseClusterSnapshotObjectAttempt(root, o.FilePath)
		objects = append(objects, scannedObj{
			info:       o,
			scope:      scope,
			analyzeVer: analyzeVer,
			version:    ver,
			rel:        rel,
			parsed:     ok,
		})
		return ctx.Err() == nil
	})
	if walkErr != nil || ctx.Err() != nil {
		mlog.Warn(ctx, "aborting cluster artifact sweep: prefix walk failed or canceled",
			mlog.String("prefix", snapshotPrefix), mlog.Err(walkErr))
		return
	}

	refs, err := gc.collectClusterReferences(ctx)
	if err != nil {
		mlog.Warn(ctx, "failed to collect cluster snapshot references", mlog.Err(err))
		return
	}
	if gc.Option.AnalyzeMeta != nil {
		manualRetain := gc.Option.DropTolerance
		if manualRetain <= 0 {
			manualRetain = paramtable.Get().DataCoordCfg.CompactionDropToleranceInSeconds.GetAsDuration(time.Second)
		}
		for _, a := range gc.Option.AnalyzeMeta.GetAllTasks() {
			if analyze.IsClusterInitAnalyzeTask(a) &&
				terminalClusterJob(a.GetState()) && a.GetReconciled() && !refs.analyzes[a.GetTaskID()] {
				if a.GetIsManual() && manualRetain > 0 && a.GetAnalyzeTime() > 0 {
					if isUnexpiredAtSweepStart(sweepStart, tsoutil.PhysicalTime(a.GetAnalyzeTime()), manualRetain) {
						continue
					}
				}
				scope := analyze.ResolveClusterTaskScope(a)
				if err := gc.Option.AnalyzeMeta.DropTerminalClusterTask(ctx, a.GetTaskID(), scope); err != nil {
					mlog.Warn(ctx, "failed to retire cluster Init Analyze task", mlog.FieldTaskID(a.GetTaskID()), mlog.Err(err))
				}
			}
		}
	}
	if len(objects) == 0 {
		gc.recycleOrphanClusterDeltas(ctx, signal, tolerance)
		return
	}
	protectedFiles, abortedScopes, err := gc.resolveProtectedClusterFiles(ctx, refs)
	if err != nil {
		mlog.Warn(ctx, "aborting cluster artifact sweep: failed to resolve live snapshot dependencies", mlog.Err(err))
		return
	}

	retainedDescriptorPaths := make(map[string]bool)
	keepCachedPaths := make(map[string]bool, len(refs.readablePaths))
	for p := range refs.readablePaths {
		keepCachedPaths[p] = true
	}

	type descCandidate struct {
		path    string
		version int64
		modTime time.Time
		files   []string
		isLive  bool
	}
	validByScope := make(map[meta.ClusterScopeKey][]descCandidate)
	for _, obj := range objects {
		if !obj.parsed || obj.rel != metautil.ClusterSnapshotFile {
			continue
		}
		path := obj.info.FilePath
		sKey := meta.MakeClusterScopeKey(obj.scope)
		activeAnalyzeVer := refs.activeAnalyzeVersion[sKey]
		inActiveAnalyze := activeAnalyzeVer > 0 && obj.analyzeVer == activeAnalyzeVer

		if refs.readablePaths[path] {
			if inActiveAnalyze {
				if maxPub := refs.maxPublishedVersion[sKey]; maxPub > 0 && obj.version <= maxPub {
					validByScope[sKey] = append(validByScope[sKey], descCandidate{
						path:    path,
						version: obj.version,
						modTime: obj.info.ModifyTime,
						isLive:  true,
					})
				}
			}
			continue
		}
		if refs.inCandidateDir(path) {
			continue
		}
		isUnexpired := isUnexpiredAtSweepStart(sweepStart, obj.info.ModifyTime, tolerance)
		maxPub := refs.maxPublishedVersion[sKey]
		isUnwonLiveSibling := inActiveAnalyze && len(refs.livePublishedByVer[sKey][obj.version]) > 0
		eligibleForVersionRetain := retainVersions > 0 && inActiveAnalyze && maxPub > 0 && obj.version <= maxPub && !isUnwonLiveSibling
		if !isUnexpired && !eligibleForVersionRetain {
			continue
		}
		if abortedScopes[sKey] {
			continue
		}
		files, kind, resolveErr := gc.resolveSnapshotDependencies(ctx, path, obj.scope, obj.version)
		switch kind {
		case depReadError:
			mlog.Error(ctx, "fail-closed GC: aborting scope sweep because retained/unexpired descriptor read failed",
				mlog.String("path", path), mlog.Err(resolveErr))
			abortedScopes[sKey] = true
		case depCorruptDescriptor:
			mlog.Warn(ctx, "ignoring corrupt unpinned cluster snapshot descriptor during retention scan",
				mlog.String("path", path), mlog.Err(resolveErr))
		case depResolved:
			keepCachedPaths[path] = true
			if isUnexpired {
				for _, f := range files {
					if f != "" {
						protectedFiles[f] = true
					}
				}
			}
			if eligibleForVersionRetain {
				validByScope[sKey] = append(validByScope[sKey], descCandidate{
					path:    path,
					version: obj.version,
					modTime: obj.info.ModifyTime,
					files:   files,
				})
			}
		}
	}

	if retainVersions > 0 {
		for sKey, cands := range validByScope {
			if abortedScopes[sKey] || len(cands) == 0 {
				continue
			}
			byVer := make(map[int64][]descCandidate)
			versions := make([]int64, 0, len(cands))
			for _, c := range cands {
				if _, exists := byVer[c.version]; !exists {
					versions = append(versions, c.version)
				}
				byVer[c.version] = append(byVer[c.version], c)
			}
			slices.Sort(versions)
			histVersions := make([]int64, 0, len(versions))
			for _, ver := range versions {
				hasLive := false
				for _, c := range byVer[ver] {
					if c.isLive {
						hasLive = true
						retainedDescriptorPaths[c.path] = true
					}
				}
				if !hasLive {
					histVersions = append(histVersions, ver)
				}
			}
			keepFrom := max(0, len(histVersions)-retainVersions)
			for _, ver := range histVersions[keepFrom:] {
				verCands := byVer[ver]
				slices.SortFunc(verCands, func(a, b descCandidate) int {
					if c := a.modTime.Compare(b.modTime); c != 0 {
						return c
					}
					return cmp.Compare(a.path, b.path)
				})
				chosen := verCands[len(verCands)-1]
				retainedDescriptorPaths[chosen.path] = true
				keepCachedPaths[chosen.path] = true
				for _, f := range chosen.files {
					if f != "" {
						protectedFiles[f] = true
					}
				}
			}
		}
	}

	for _, obj := range objects {
		if ctx.Err() != nil {
			break
		}
		if !obj.parsed {
			continue
		}
		o := obj.info
		if refs.paths[o.FilePath] || protectedFiles[o.FilePath] || retainedDescriptorPaths[o.FilePath] ||
			refs.inCandidateDir(o.FilePath) || isUnexpiredAtSweepStart(sweepStart, o.ModifyTime, tolerance) {
			continue
		}
		sKey := meta.MakeClusterScopeKey(obj.scope)
		if abortedScopes[sKey] {
			continue
		}
		if gc.PausedCollection != nil && gc.IsPaused(obj.scope.CollectionId) {
			continue
		}
		if rmErr := cli.Remove(ctx, o.FilePath); rmErr != nil {
			mlog.Warn(ctx, "failed to remove unreferenced cluster snapshot object", mlog.String("key", o.FilePath), mlog.Err(rmErr))
		} else {
			metrics.ClusterGCReclaimedObjectsTotal.WithLabelValues("snapshot").Inc()
		}
	}

	gc.clusterDependencyMu.Lock()
	for key := range gc.clusterDependencies {
		if !keepCachedPaths[key] {
			delete(gc.clusterDependencies, key)
		}
	}
	gc.clusterDependencyMu.Unlock()

	gc.recycleOrphanClusterDeltas(ctx, signal, tolerance)
}

// recycleOrphanClusterDeltas sweeps orphan <delta_log_id>.parquet files under <root>/cluster_delta/:
//   - Walks object storage FIRST to snapshot aged candidate (path, scope, logID) tuples, and ONLY
//     AFTER the walk completes collects protected delta log IDs in strict producer-before-consumer
//     order (active CompactionTasks -> non-terminal SegmentChangeGroups -> ClusterDeltaLedger).
//   - Enforces a >= 24h safety age on live scopes (or baseTolerance on dropped scopes) so in-flight
//     compaction uploads are never touched before SegmentChangeGroup / ledger registration.
func (gc *GarbageCollector) recycleOrphanClusterDeltas(ctx context.Context, signal <-chan gcCmd, baseTolerance time.Duration) {
	if gc == nil || gc.Meta == nil || gc.Option.Cli == nil || ctx.Err() != nil {
		return
	}
	cli := gc.Option.Cli
	root := cli.RootPath()

	liveTolerance := max(baseTolerance, 24*time.Hour)
	droppedTolerance := baseTolerance
	deltaPrefix := metautil.ClusterDeltasPrefix(root)
	deltaSweepStart := time.Now()

	type deltaCandidate struct {
		path       string
		scope      *clusteringpb.ClusterScope
		logID      int64
		modifyTime time.Time
	}
	var candidates []deltaCandidate
	walkErr := cli.WalkWithPrefix(ctx, deltaPrefix, true, func(o *storage.ChunkObjectInfo) bool {
		if signal != nil {
			gc.ackSignal(signal)
		}
		if o == nil || o.ModifyTime.IsZero() {
			return ctx.Err() == nil
		}
		scope, logID, isDelta := metautil.ParseClusterDeltaPath(root, o.FilePath)
		if !isDelta {
			return ctx.Err() == nil
		}
		if gc.PausedCollection != nil && gc.IsPaused(scope.GetCollectionId()) {
			return ctx.Err() == nil
		}
		tol := liveTolerance
		if !gc.Meta.ClusterScopeLive(scope) {
			tol = droppedTolerance
		}
		if !isUnexpiredAtSweepStart(deltaSweepStart, o.ModifyTime, tol) {
			candidates = append(candidates, deltaCandidate{
				path:       o.FilePath,
				scope:      scope,
				logID:      logID,
				modifyTime: o.ModifyTime,
			})
		}
		return ctx.Err() == nil
	})
	if walkErr != nil || ctx.Err() != nil {
		mlog.Warn(ctx, "aborting cluster_delta orphan sweep: prefix walk failed or canceled",
			mlog.String("prefix", deltaPrefix), mlog.Err(walkErr))
		return
	}
	if len(candidates) == 0 {
		return
	}

	// Collect protected delta_log_ids and active worker upload windows ONLY AFTER object listing
	// finishes, in strict producer-before-consumer order:
	//   active CompactionTasks -> non-terminal SegmentChangeGroups -> ClusterDeltaLedger
	// so any concurrent upload/handoff/commit during the walk is guaranteed to be observed.
	const activeCompactionClockSkewMargin = 10 * time.Minute
	type deltaPartitionKey struct {
		collectionID int64
		partitionID  int64
	}
	earliestPartCutoff := make(map[deltaPartitionKey]time.Time)
	earliestCollCutoff := make(map[int64]time.Time)
	if gc.Meta.Catalog != nil {
		compTasks, tErr := metastore.ListValues[*datapb.CompactionTask](ctx, gc.Meta.Catalog, metastore.CompactionTaskType, nil)
		if tErr != nil {
			mlog.Warn(ctx, "aborting cluster_delta orphan sweep: failed to list CompactionTasks", mlog.Err(tErr))
			return
		}
		for _, ct := range compTasks {
			if ct == nil {
				continue
			}
			switch ct.GetState() {
			case datapb.CompactionTaskState_completed,
				datapb.CompactionTaskState_failed,
				datapb.CompactionTaskState_timeout,
				datapb.CompactionTaskState_cleaned:
				continue
			}
			switch ct.GetType() {
			case datapb.CompactionType_Level0DeleteCompaction,
				datapb.CompactionType_RestoreLevel0DeleteCompaction:
				continue
			}
			collID := ct.GetCollectionID()
			partID := ct.GetPartitionID()
			if partID <= 0 && ct.GetRouteSnapshot().GetScope() != nil {
				partID = ct.GetRouteSnapshot().GetScope().GetPartitionId()
			}
			if partID <= 0 && gc.Meta.Segments != nil {
				for _, sid := range ct.GetInputSegments() {
					if seg := gc.Meta.Segments.GetSegment(sid); seg != nil && seg.GetPartitionID() > 0 {
						partID = seg.GetPartitionID()
						if collID <= 0 {
							collID = seg.GetCollectionID()
						}
						break
					}
				}
			}
			if collID <= 0 {
				continue
			}
			var cutoff time.Time
			if ct.GetStartTime() > 0 {
				cutoff = time.Unix(ct.GetStartTime(), 0).Add(-activeCompactionClockSkewMargin)
			}
			if partID > 0 {
				pk := deltaPartitionKey{collectionID: collID, partitionID: partID}
				if prev, exists := earliestPartCutoff[pk]; !exists || cutoff.Before(prev) {
					earliestPartCutoff[pk] = cutoff
				}
			} else {
				if prev, exists := earliestCollCutoff[collID]; !exists || cutoff.Before(prev) {
					earliestCollCutoff[collID] = cutoff
				}
			}
		}
	}

	protLogIDs := make(map[int64]struct{})
	for _, g := range gc.Meta.GetSegmentChangeGroupsByCollection(ctx, 0) {
		if g != nil && !g.IsTerminal() && g.HasClusterDelta() && g.Cluster.DeltaLogID > 0 {
			protLogIDs[g.Cluster.DeltaLogID] = struct{}{}
		}
	}
	for id := range gc.Meta.DeltaLedger().ProtectedDeltaLogIDs() {
		protLogIDs[id] = struct{}{}
	}

	for _, cand := range candidates {
		if ctx.Err() != nil {
			break
		}
		if _, pinned := protLogIDs[cand.logID]; pinned {
			continue
		}
		pk := deltaPartitionKey{
			collectionID: cand.scope.GetCollectionId(),
			partitionID:  cand.scope.GetPartitionId(),
		}
		if cutoff, active := earliestPartCutoff[pk]; active && (cutoff.IsZero() || !cand.modifyTime.Before(cutoff)) {
			continue
		}
		if cutoff, active := earliestCollCutoff[cand.scope.GetCollectionId()]; active && (cutoff.IsZero() || !cand.modifyTime.Before(cutoff)) {
			continue
		}
		if gc.PausedCollection != nil && gc.IsPaused(cand.scope.GetCollectionId()) {
			continue
		}
		if rmErr := cli.Remove(ctx, cand.path); rmErr != nil {
			mlog.Warn(ctx, "failed to remove orphan cluster_delta parquet", mlog.String("key", cand.path), mlog.Err(rmErr))
		} else {
			metrics.ClusterGCReclaimedObjectsTotal.WithLabelValues("delta").Inc()
		}
	}
}

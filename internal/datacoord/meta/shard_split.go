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
	"sort"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/lock"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func (m *Meta) SplitCatalog() (metastore.ShardSplitCatalog, bool) {
	sc, ok := m.Catalog.(metastore.ShardSplitCatalog)
	return sc, ok
}

func (m *Meta) requireSplitCatalog() (metastore.ShardSplitCatalog, error) {
	sc, ok := m.SplitCatalog()
	if !ok {
		return nil, merr.Wrap(merr.ErrServiceUnimplemented, "datacoord catalog does not support shard split")
	}
	return sc, nil
}

func (m *Meta) LockShardSplit(collection int64) func() {
	m.splitLocksOnce.Do(func() { m.splitLocks = lock.NewKeyLock[int64]() })
	m.splitLocks.Lock(collection)
	return func() { m.splitLocks.Unlock(collection) }
}

// ActiveShardSplits returns the published roots rebuilt by RecoverShardSplits.
func (m *Meta) ActiveShardSplits() []*datapb.ShardSplitTaskInfo {
	var tasks []*datapb.ShardSplitTaskInfo
	m.activeShardSplits.Range(func(_, value any) bool {
		tasks = append(tasks, proto.CloneOf(value.(*datapb.ShardSplitTaskInfo)))
		return true
	})
	return tasks
}

func (m *Meta) HasActiveOrHistoricalShardSplit(collectionID int64) bool {
	if _, ok := m.activeShardSplits.Load(collectionID); ok {
		return true
	}
	if _, ok := m.quarantinedShardSplits.Load(collectionID); ok {
		return true
	}
	if c := m.GetCollection(collectionID); c != nil && (c.ShardModulus > 0 || len(c.ShardInfos) > 0) {
		return true
	}
	return false
}

// IsSplitOrdinaryL0Blocked reports whether ordinary (non-split-drain) L0
// compaction on channel must be deferred for active split task active.
func IsSplitOrdinaryL0Blocked(active *datapb.ShardSplitTaskInfo, channel string) bool {
	if active == nil || active.GetState() < datapb.ShardSplitTaskState_ShardSplitSwitching {
		return false
	}
	if active.GetSourceVchannel() == channel {
		return true
	}
	return slices.Contains(active.GetTargetVchannels(), channel) &&
		active.GetState() < datapb.ShardSplitTaskState_ShardSplitRetiringSource
}

// IncomingShardSplitTarget validates segment allocation/flush split-target
// metadata under the collection lifecycle lock. Residual <= T_switch segments
// on source S may continue flushing through Draining until RetiringSource.
func (m *Meta) IncomingShardSplitTarget(ctx context.Context, collectionID int64, source, target string) (string, error) {
	task, err := m.ActiveShardSplit(ctx, collectionID)
	if err != nil {
		return "", err
	}
	if task.GetSourceVchannel() == source && slices.Contains(task.GetTargetVchannels(), target) {
		switch {
		case task.GetCollectionDropping():
			return "", merr.WrapErrCollectionNotFound(collectionID)
		case task.GetState() >= datapb.ShardSplitTaskState_ShardSplitRetiringSource:
			return "", merr.WrapErrDataIntegrityMsg("late source segment after drain completion of shard split %d", task.GetTaskId())
		default:
			return target, nil
		}
	}
	c, err := m.GetCollectionOrNotFound(collectionID)
	if err != nil {
		return "", err
	}
	for i, ch := range c.VChannelNames {
		if ch != source || len(c.ShardInfos) == 0 {
			continue
		}
		switch c.ShardInfos[i].GetState() {
		case etcdpb.ShardState_ShardRetired:
			return "", merr.WrapErrDataIntegrityMsg("new segment on retired split source %s", source)
		case etcdpb.ShardState_ShardFenced:
			if task == nil || task.GetState() >= datapb.ShardSplitTaskState_ShardSplitRetiringSource {
				return "", merr.WrapErrDataIntegrityMsg("new segment on retired split source %s", source)
			}
		case etcdpb.ShardState_ShardSplitSourcePreparing:
			// Local routing publication may precede replica task installation.
			if slices.Contains(c.VChannelNames, target) {
				return "", merr.WrapErrServiceNotReadyMsg("awaiting PrepareShardSplit acknowledgement on %s", source)
			}
		}
	}
	return "", nil
}

func (m *Meta) CheckShardSplitOperation(ctx context.Context, collection int64, op string) error {
	t, err := m.ActiveShardSplit(ctx, collection)
	if err != nil || t == nil {
		return err
	}
	if op == "DropCollection" {
		return nil
	}
	if !t.GetCollectionDropping() {
		switch op {
		case "CreatePartition", "CreateIndex", "DropIndex", "AlterIndex", "Import":
			if t.GetState() != datapb.ShardSplitTaskState_ShardSplitSwitching {
				return nil
			}
		}
	}
	return merr.WrapErrServiceNotReadyMsg("collection %d is splitting (task %d, %s): retry %s", collection, t.GetTaskId(), t.GetState(), op)
}

// BeginDroppedShardSplit preempts the split only after the ordinary Drop has
// reached its replayable WAL acknowledgement. A failed admission has no effect.
func (m *Meta) BeginDroppedShardSplit(ctx context.Context, collection int64) error {
	t, err := m.ActiveShardSplit(ctx, collection)
	if err != nil || t == nil || t.GetCollectionDropping() {
		return err
	}
	n := proto.CloneOf(t)
	n.CollectionDropping = true
	return m.SaveShardSplitTask(ctx, t, n)
}

func (m *Meta) ActiveShardSplit(ctx context.Context, collection int64) (*datapb.ShardSplitTaskInfo, error) {
	if _, quarantined := m.quarantinedShardSplits.Load(collection); quarantined {
		sc, err := m.requireSplitCatalog()
		if err != nil {
			return nil, err
		}
		persisted, err := m.reconcileActiveShardSplitLocked(ctx, sc, collection)
		if err != nil {
			return nil, err
		}
		m.quarantinedShardSplits.Delete(collection)
		if persisted == nil || persisted.GetState() == datapb.ShardSplitTaskState_ShardSplitDone {
			return nil, nil
		}
		return proto.CloneOf(persisted), nil
	}
	if value, ok := m.activeShardSplits.Load(collection); ok {
		return proto.CloneOf(value.(*datapb.ShardSplitTaskInfo)), nil
	}
	return nil, nil
}

func (m *Meta) GetShardSplitTask(ctx context.Context, collection, taskID int64) (*datapb.ShardSplitTaskInfo, error) {
	sc, ok := m.SplitCatalog()
	if !ok {
		return nil, nil
	}
	return sc.GetShardSplitTask(ctx, collection, taskID)
}

// RecoverShardSplits installs active split task roots before DataCoord starts
// serving or garbage collecting views.
func (m *Meta) RecoverShardSplits(ctx context.Context) error {
	sc, ok := m.SplitCatalog()
	if !ok {
		return nil
	}
	tasks, err := sc.ListShardSplitTasks(ctx)
	if err != nil {
		return err
	}
	for _, t := range tasks {
		if t.GetState() == datapb.ShardSplitTaskState_ShardSplitDone {
			continue
		}
		active, err := sc.ActiveShardSplit(ctx, t.GetCollectionId())
		if err != nil {
			return err
		}
		if !proto.Equal(active, t) {
			return merr.WrapErrDataIntegrityMsg("active split pointer differs from task %d", t.GetTaskId())
		}
		m.activeShardSplits.Store(t.GetCollectionId(), t)
	}
	return nil
}

func (m *Meta) ListShardSplitTasks(ctx context.Context) ([]*datapb.ShardSplitTaskInfo, error) {
	sc, ok := m.SplitCatalog()
	if !ok {
		return nil, nil
	}
	return sc.ListShardSplitTasks(ctx)
}

func (m *Meta) reconcileActiveShardSplitLocked(ctx context.Context, sc metastore.ShardSplitCatalog, collection int64) (*datapb.ShardSplitTaskInfo, error) {
	persisted, err := sc.ActiveShardSplit(ctx, collection)
	if err != nil {
		return nil, err
	}
	if persisted == nil || persisted.GetState() == datapb.ShardSplitTaskState_ShardSplitDone {
		m.activeShardSplits.Delete(collection)
		return persisted, nil
	}
	m.activeShardSplits.Store(collection, proto.CloneOf(persisted))
	return persisted, nil
}

func (m *Meta) reconcileAfterSaveErrorLocked(ctx context.Context, sc metastore.ShardSplitCatalog, collection int64) (*datapb.ShardSplitTaskInfo, error) {
	persisted, loadErr := m.reconcileActiveShardSplitLocked(ctx, sc, collection)
	if loadErr != nil {
		m.quarantinedShardSplits.Store(collection, struct{}{})
		return nil, loadErr
	}
	m.quarantinedShardSplits.Delete(collection)
	return persisted, nil
}

func (m *Meta) priorSplitTaskForTransitionLocked(ctx context.Context, sc metastore.ShardSplitCatalog, collection, taskID int64) (*datapb.ShardSplitTaskInfo, bool) {
	if val, ok := m.activeShardSplits.Load(collection); ok {
		return val.(*datapb.ShardSplitTaskInfo), true
	}
	if active, err := sc.ActiveShardSplit(ctx, collection); err == nil && active != nil {
		return active, true
	}
	if taskID != 0 {
		if existing, err := sc.GetShardSplitTask(ctx, collection, taskID); err == nil && existing != nil {
			return existing, false
		}
	}
	return nil, false
}

func (m *Meta) SaveShardSplitTask(ctx context.Context, old, next *datapb.ShardSplitTaskInfo) error {
	_, err := m.TrySaveShardSplitTask(ctx, old, next)
	return err
}

// saveSplitTaskLocked persists a CAS split-task transition (with optional atomic
// DataView update), reconciling memory state and quarantining on ambiguous I/O.
func (m *Meta) saveSplitTaskLocked(
	ctx context.Context,
	sc metastore.ShardSplitCatalog,
	old, next *datapb.ShardSplitTaskInfo,
	view *viewpb.DataViewOfCollection,
	commit func() error,
	quarantine func(),
	alreadyApplied bool,
) (bool, error) {
	collID := next.GetCollectionId()
	if err := sc.SaveShardSplitTask(ctx, old, next, view); err != nil {
		persisted, loadErr := m.reconcileAfterSaveErrorLocked(ctx, sc, collID)
		if view == nil {
			if loadErr == nil && ((next.GetState() == datapb.ShardSplitTaskState_ShardSplitDone && persisted == nil) || proto.Equal(persisted, next)) {
				return !alreadyApplied, nil
			}
			return false, err
		}
		if proto.Equal(old, next) {
			if !errors.Is(err, predicates.ErrNotMet) || loadErr != nil || proto.Equal(persisted, old) {
				quarantine()
			}
			return false, err
		}
		if errors.Is(err, predicates.ErrNotMet) && loadErr == nil {
			if persisted == nil || (persisted.GetTaskId() == old.GetTaskId() && persisted.GetState() >= next.GetState()) {
				quarantine()
				ref, syncErr := m.DataViewManager.Latest(ctx, collID)
				if ref != nil {
					ref.Deref()
				}
				return !alreadyApplied && syncErr == nil, syncErr
			}
			return false, err
		}
		quarantine()
		return false, err
	}
	m.quarantinedShardSplits.Delete(collID)
	if next.GetState() == datapb.ShardSplitTaskState_ShardSplitDone {
		m.activeShardSplits.Delete(collID)
	} else if !proto.Equal(old, next) {
		m.activeShardSplits.Store(collID, proto.CloneOf(next))
	}
	if commit != nil {
		if err := commit(); err != nil {
			return false, err
		}
	}
	return !alreadyApplied, nil
}

func (m *Meta) TrySaveShardSplitTask(ctx context.Context, old, next *datapb.ShardSplitTaskInfo) (bool, error) {
	sc, err := m.requireSplitCatalog()
	if err != nil {
		return false, err
	}
	collID := next.GetCollectionId()
	defer m.LockShardSplit(collID)()
	prev, hadActive := m.priorSplitTaskForTransitionLocked(ctx, sc, collID, next.GetTaskId())
	alreadyApplied := false
	if old == nil {
		alreadyApplied = prev != nil && prev.GetTaskId() == next.GetTaskId()
	} else if next.GetState() == datapb.ShardSplitTaskState_ShardSplitDone {
		alreadyApplied = !hadActive || prev.GetTaskId() != next.GetTaskId() || prev.GetState() == datapb.ShardSplitTaskState_ShardSplitDone
	} else {
		alreadyApplied = proto.Equal(prev, next) || (prev != nil && prev.GetTaskId() == next.GetTaskId() && prev.GetState() == next.GetState() && old.GetState() != next.GetState())
	}
	return m.saveSplitTaskLocked(ctx, sc, old, next, nil, nil, nil, alreadyApplied)
}

func refreshSplitSegmentManifestVersion(seg *SegmentInfo, storedVersion int64) (int64, error) {
	if seg.GetManifestPath() == "" {
		return storedVersion, nil
	}
	_, mv, err := packed.UnmarshalManifestPath(seg.GetManifestPath())
	if err != nil {
		return 0, merr.WrapErrStorage(err, "failed to parse Manifest path for Segment %d", seg.GetID())
	}
	if mv < 0 {
		return 0, merr.WrapErrDataIntegrityMsg("segment %d has negative manifest version %d", seg.GetID(), mv)
	}
	if mv > 0 && mv < storedVersion {
		return 0, merr.WrapErrDataIntegrityMsg("segment %d manifest version regressed from %d to %d", seg.GetID(), storedVersion, mv)
	}
	if mv > storedVersion {
		return mv, nil
	}
	return storedVersion, nil
}

// refreshShardSegmentsLocked refreshes manifest versions and transform starts
// for all segments published in sh, enforcing minStart and recomputing
// CompactedTransformStartAfterTimetick.
func refreshShardSegmentsLocked(sh *viewpb.DataViewOfShard, getSegment func(int64) *SegmentInfo, minStart uint64) error {
	a := sh.GetGrowingTransformStartAfterTimetick()
	hasMembers := false
	for _, p := range sh.GetPartitions() {
		versions := p.GetSegmentManifestVersions()
		starts := p.GetSegmentTransformStartAfterTimeticks()
		for i, id := range p.GetSegmentIds() {
			var seg *SegmentInfo
			if getSegment != nil {
				seg = getSegment(id)
			}
			if !IsSegmentHealthy(seg) {
				return merr.WrapErrServiceNotReadyMsg("published segment %d is awaiting replacement", id)
			}
			mv, err := refreshSplitSegmentManifestVersion(seg, versions[i])
			if err != nil {
				return err
			}
			versions[i] = mv
			starts[i] = max(starts[i], SegmentTransformStart(seg), minStart)
			if !hasMembers || starts[i] < a {
				a = starts[i]
			}
			hasMembers = true
		}
	}
	if ss := sh.GetSplitSource(); ss != nil && ss.GetGrowingStartAfterTimetick() > 0 {
		if !hasMembers || ss.GetGrowingStartAfterTimetick() < a {
			a = ss.GetGrowingStartAfterTimetick()
		}
	}
	sh.CompactedTransformStartAfterTimetick = a
	return nil
}

// prepareSplitMembership updates DataView shard membership for a shard split:
//
//   - Prewarm mode (switchTick == 0): retains source S unchanged and adds
//     growing-only standby targets T1/T2 with empty Partitions (0 sealed
//     segments) and SplitSource{ParentVchannel: S, GrowingStartAfterTimetick:
//     W_S, SwitchTimetick: 0}. QN receives zero RPCs during prewarm; SN alone
//     prewarms growing data.
//   - Switch mode (switchTick > 0): removes S from DataView and projects S's
//     target-pure sealed segments onto T1/T2 with SplitSource{ParentVchannel: S,
//     GrowingStartAfterTimetick: W_S, SwitchTimetick: switchTick} so QN adopts
//     S's columns/indexes zero-copy and SN drains S's tail through switchTick.
func prepareSplitMembership(view *viewpb.DataViewOfCollection, t *datapb.ShardSplitTaskInfo, getSegment func(int64) *SegmentInfo, switchTick, activateTick uint64) error {
	switching := switchTick > 0
	var source *viewpb.DataViewOfShard
	var keep []*viewpb.DataViewOfShard
	existingTargets := make(map[string]*viewpb.DataViewOfShard, len(t.GetTargetVchannels()))
	targetSet := make(map[string]struct{}, len(t.GetTargetVchannels()))
	for _, name := range t.GetTargetVchannels() {
		targetSet[name] = struct{}{}
	}
	for _, s := range view.GetShards() {
		if s.GetVchannel() == t.GetSourceVchannel() {
			source = s
			if switching {
				continue
			}
		}
		if _, ok := targetSet[s.GetVchannel()]; ok {
			if s.GetSplitSource() == nil || s.GetSplitSource().GetParentVchannel() != t.GetSourceVchannel() {
				return merr.WrapErrDataIntegrityMsg("split target %s is already an unrelated serving shard", s.GetVchannel())
			}
			existingTargets[s.GetVchannel()] = s
			continue
		}
		keep = append(keep, s)
	}
	if source == nil {
		// Idempotent replay after S was already switched out.
		if switching && len(existingTargets) == len(t.GetTargetVchannels()) {
			for _, name := range t.GetTargetVchannels() {
				sh := existingTargets[name]
				if sh.GetSplitSource().GetSwitchTimetick() == 0 {
					sh.SplitSource.SwitchTimetick = switchTick
				}
				if err := refreshShardSegmentsLocked(sh, getSegment, 0); err != nil {
					return err
				}
				keep = append(keep, sh)
			}
			view.Shards = keep
			sort.Slice(view.Shards, func(i, j int) bool { return view.Shards[i].GetVchannel() < view.Shards[j].GetVchannel() })
			return nil
		}
		return merr.WrapErrServiceNotReadyMsg("source %s missing from latest DataView", t.GetSourceVchannel())
	}

	sourceW := source.GetGrowingTransformStartAfterTimetick()
	targets := make(map[string]*viewpb.DataViewOfShard, len(t.GetTargetVchannels()))
	for _, name := range t.GetTargetVchannels() {
		growing := sourceW
		if switching {
			growing = max(activateTick, switchTick)
		}
		targets[name] = &viewpb.DataViewOfShard{
			Vchannel:                           name,
			GrowingTransformStartAfterTimetick: growing,
			SplitSource: &viewpb.SplitSource{
				ParentVchannel:            t.GetSourceVchannel(),
				GrowingStartAfterTimetick: sourceW,
				SwitchTimetick:            switchTick,
			},
		}
	}

	if switching {
		for _, p := range source.GetPartitions() {
			parts := map[string]*viewpb.DataViewOfPartition{}
			for i, id := range p.GetSegmentIds() {
				var seg *SegmentInfo
				if getSegment != nil {
					seg = getSegment(id)
				}
				if !IsSegmentHealthy(seg) {
					return merr.WrapErrServiceNotReadyMsg("published segment %d is awaiting replacement", id)
				}
				target := targets[seg.GetSplitTargetVchannel()]
				if target == nil {
					return merr.WrapErrServiceNotReadyMsg("published segment %d is not assigned to a split target", id)
				}
				dest := parts[target.GetVchannel()]
				if dest == nil {
					// Keep PartitionStatsVersion == 0: partition_stats S3 keys are
					// vchannel-scoped, so source S's stats object does not exist under T_i.
					dest = &viewpb.DataViewOfPartition{PartitionId: p.GetPartitionId()}
					parts[target.GetVchannel()] = dest
					target.Partitions = append(target.Partitions, dest)
				}
				dest.SegmentIds = append(dest.SegmentIds, id)
				dest.SegmentManifestVersions = append(dest.SegmentManifestVersions, p.GetSegmentManifestVersions()[i])
				dest.SegmentTransformStartAfterTimeticks = append(dest.SegmentTransformStartAfterTimeticks, p.GetSegmentTransformStartAfterTimeticks()[i])
			}
		}
	}
	for _, name := range t.GetTargetVchannels() {
		sh := targets[name]
		if err := refreshShardSegmentsLocked(sh, getSegment, 0); err != nil {
			return err
		}
		keep = append(keep, sh)
	}
	view.Shards = keep
	sort.Slice(view.Shards, func(i, j int) bool { return view.Shards[i].GetVchannel() < view.Shards[j].GetVchannel() })
	return nil
}

func (m *Meta) sourceSplitSegments(t *datapb.ShardSplitTaskInfo) (map[int64]*SegmentInfo, []int64) {
	byID := map[int64]*SegmentInfo{}
	var ids []int64
	for _, seg := range m.Segments.GetSegmentsBySelector(WithCollection(t.GetCollectionId()), WithChannel(t.GetSourceVchannel()), SegmentFilterFunc(IsSegmentHealthy)) {
		byID[seg.GetID()] = seg
		ids = append(ids, seg.GetID())
	}
	slices.Sort(ids)
	return byID, ids
}

// PublishShardSplitPrewarm publishes a growing-only standby DataView retaining
// source S alongside empty-partition targets T1/T2 carrying SplitSource with
// SwitchTimetick == 0.
func (m *Meta) PublishShardSplitPrewarm(ctx context.Context, t *datapb.ShardSplitTaskInfo) (qviews.DataVersion, error) {
	defer m.LockShardSplit(t.GetCollectionId())()
	base, next, commit, abort, quarantine, err := m.DataViewManager.BeginSplitViewUpdate(ctx, t.GetCollectionId())
	if err != nil {
		return qviews.DataVersion{}, err
	}
	defer abort()
	if err := prepareSplitMembership(next, t, m.Segments.GetSegment, 0, 0); err != nil {
		return qviews.DataVersion{}, err
	}
	version := next.DataVersion
	next.DataVersion = base.DataVersion
	if proto.Equal(base, next) {
		return qviews.FromProtoDataVersion(base.DataVersion), nil
	}
	sc, err := m.requireSplitCatalog()
	if err != nil {
		return qviews.DataVersion{}, err
	}
	next.DataVersion = version
	if _, err := m.saveSplitTaskLocked(ctx, sc, t, t, next, commit, quarantine, false); err != nil {
		return qviews.DataVersion{}, err
	}
	return qviews.FromProtoDataVersion(version), nil
}

// TrySwitchShardSplitView atomically transitions the task into Draining and
// publishes the post-switch DataView (removing S and marking T1/T2 live with
// SplitSource.SwitchTimetick = switchTick).
func (m *Meta) TrySwitchShardSplitView(ctx context.Context, t *datapb.ShardSplitTaskInfo, switchTick, activateTick uint64) (bool, error) {
	collID := t.GetCollectionId()
	defer m.LockShardSplit(collID)()
	sc, err := m.requireSplitCatalog()
	if err != nil {
		return false, err
	}
	prev, hadActive := m.priorSplitTaskForTransitionLocked(ctx, sc, collID, t.GetTaskId())
	alreadySwitched := !hadActive || prev == nil || prev.GetTaskId() != t.GetTaskId() || prev.GetState() >= datapb.ShardSplitTaskState_ShardSplitDraining
	_, next, commit, abort, quarantine, err := m.DataViewManager.BeginSplitViewUpdate(ctx, collID)
	if err != nil {
		return false, err
	}
	defer abort()
	if err := prepareSplitMembership(next, t, m.Segments.GetSegment, switchTick, activateTick); err != nil {
		return false, err
	}
	draining := proto.CloneOf(t)
	draining.State = datapb.ShardSplitTaskState_ShardSplitDraining
	draining.SwitchTimeTick = switchTick
	return m.saveSplitTaskLocked(ctx, sc, t, draining, next, commit, quarantine, alreadySwitched)
}

// ShardSplitViewSwitched reports whether the collection's latest DataView has
// already switched out source S and published all targets of t.
func (m *Meta) ShardSplitViewSwitched(ctx context.Context, t *datapb.ShardSplitTaskInfo) (bool, error) {
	ref, err := m.DataViewManager.Latest(ctx, t.GetCollectionId())
	if err != nil || ref == nil {
		return false, err
	}
	defer ref.Deref()
	foundTargets := 0
	for _, sh := range ref.DataView().GetShards() {
		if sh.GetVchannel() == t.GetSourceVchannel() {
			return false, nil
		}
		if slices.Contains(t.GetTargetVchannels(), sh.GetVchannel()) {
			foundTargets++
		}
	}
	return foundTargets == len(t.GetTargetVchannels()), nil
}

// ShardSplitSwitchReady verifies independent persisted proofs in StreamingNode
// recovery metadata that source S's residual WAL prefix <= SwitchTimeTick has
// finished final DataCoord L1 flush publication and L0 delete materialization
// (TransformMaterializedTimeTick >= SwitchTimeTick, gated on
// earlierSegmentsFlushed(SwitchTimeTick), and CheckpointTimeTick >= SwitchTimeTick).
func (m *Meta) ShardSplitSwitchReady(ctx context.Context, t *datapb.ShardSplitTaskInfo) (bool, error) {
	tick, channel := t.GetSwitchTimeTick(), t.GetSourceVchannel()
	cp := m.GetChannelCheckpoint(channel)
	if tick == 0 || funcutil.IsDroppedChannelCheckpoint(cp) {
		return false, nil
	}
	base, err := m.StreamingNodeCatalog.GetVChannelBase(ctx, funcutil.ToPhysicalChannel(channel), channel)
	if err != nil {
		return false, err
	}
	split := base.GetSplit()
	return split.GetSplitTaskId() == t.GetTaskId() &&
		split.GetSwitchTimeTick() == tick &&
		base.GetCheckpointTimeTick() >= tick &&
		base.GetTransformMaterializedTimeTick() >= tick, nil
}

// TryFinishShardSplitDrain rewrites remaining source segment ownership
// (InsertChannel: S -> T_i, SplitTargetVchannel: ""), clears SplitSource on
// T1/T2 in DataView with CompactedTransformStartAfterTimetick >= SwitchTimeTick,
// and advances the split task to RetiringSource.
func (m *Meta) TryFinishShardSplitDrain(ctx context.Context, t *datapb.ShardSplitTaskInfo) (bool, error) {
	collID := t.GetCollectionId()
	defer m.LockShardSplit(collID)()
	sc, err := m.requireSplitCatalog()
	if err != nil {
		return false, err
	}
	prev, hadActive := m.priorSplitTaskForTransitionLocked(ctx, sc, collID, t.GetTaskId())
	alreadyDrained := !hadActive || prev == nil || prev.GetTaskId() != t.GetTaskId() || prev.GetState() >= datapb.ShardSplitTaskState_ShardSplitRetiringSource
	_, ids := m.sourceSplitSegments(t)
	if len(ids) > 0 {
		unlock := m.LockSegments(ids...)
		var actions []metastore.UpdateAction
		var updatedSegs []*SegmentInfo
		for _, id := range ids {
			s := m.Segments.GetSegment(id)
			if IsSegmentHealthy(s) && s.GetInsertChannel() == t.GetSourceVchannel() {
				target := s.GetSplitTargetVchannel()
				if !slices.Contains(t.GetTargetVchannels(), target) {
					unlock()
					return false, merr.WrapErrDataIntegrityMsg("draining segment %d missing valid split target", id)
				}
				updated := s.Clone()
				updated.InsertChannel = target
				updated.SplitTargetVchannel = ""
				if updated.GetTransformStartAfterTimetick() < t.GetSwitchTimeTick() {
					updated.TransformStartAfterTimetick = t.GetSwitchTimeTick()
				}
				actions = append(actions, metastore.UpdateSegment(updated.SegmentInfo))
				updatedSegs = append(updatedSegs, updated)
			}
		}
		var updateErr error
		if len(actions) > 0 {
			updateErr = m.Catalog.Update(ctx, actions...)
			if updateErr == nil {
				m.Segments.PublishSegments(updatedSegs)
			}
		}
		unlock()
		if updateErr != nil {
			return false, updateErr
		}
	}

	_, next, commit, abort, quarantine, err := m.DataViewManager.BeginSplitViewUpdate(ctx, collID)
	if err != nil {
		return false, err
	}
	defer abort()
	switchTick := t.GetSwitchTimeTick()
	for _, sh := range next.GetShards() {
		if !slices.Contains(t.GetTargetVchannels(), sh.GetVchannel()) {
			continue
		}
		sh.SplitSource = nil
		if sh.GetGrowingTransformStartAfterTimetick() < switchTick {
			sh.GrowingTransformStartAfterTimetick = switchTick
		}
		if err := refreshShardSegmentsLocked(sh, m.Segments.GetSegment, switchTick); err != nil {
			return false, err
		}
	}
	retiring := proto.CloneOf(t)
	retiring.State = datapb.ShardSplitTaskState_ShardSplitRetiringSource
	return m.saveSplitTaskLocked(ctx, sc, t, retiring, next, commit, quarantine, alreadyDrained)
}

// TryDropUnbroadcastShardSplit removes a local Preparing task that was never
// broadcast to the WAL (e.g., after primary demotion or superseded by a new
// primary's committed PrepareShardSplit).
func (m *Meta) TryDropUnbroadcastShardSplit(ctx context.Context, t *datapb.ShardSplitTaskInfo) (bool, error) {
	if t == nil || t.GetState() != datapb.ShardSplitTaskState_ShardSplitPreparing {
		return false, nil
	}
	sc, err := m.requireSplitCatalog()
	if err != nil {
		return false, err
	}
	collID := t.GetCollectionId()
	defer m.LockShardSplit(collID)()
	prev, hadActive := m.priorSplitTaskForTransitionLocked(ctx, sc, collID, t.GetTaskId())
	existed := hadActive && prev != nil && prev.GetTaskId() == t.GetTaskId()
	if err := sc.DropShardSplitTask(ctx, t); err != nil {
		_, _ = m.reconcileAfterSaveErrorLocked(ctx, sc, collID)
		return false, err
	}
	m.activeShardSplits.Delete(collID)
	m.quarantinedShardSplits.Delete(collID)
	return existed, nil
}

// CompleteDroppedShardSplit removes the active split task after DropCollection
// has finished acknowledging on the WAL, returning the dropped active task ID
// (or 0 if no active task existed).
func (m *Meta) CompleteDroppedShardSplit(ctx context.Context, collection int64) (int64, error) {
	sc, ok := m.SplitCatalog()
	if !ok {
		m.activeShardSplits.Delete(collection)
		return 0, nil
	}
	defer m.LockShardSplit(collection)()
	t, err := sc.ActiveShardSplit(ctx, collection)
	if err != nil {
		return 0, err
	}
	var droppedTaskID int64
	if t != nil {
		droppedTaskID = t.GetTaskId()
		if err := sc.DropShardSplitTask(ctx, t); err != nil {
			return 0, err
		}
	}
	if err := sc.DropCollectionShardSplitTasks(ctx, collection); err != nil {
		return 0, err
	}
	m.activeShardSplits.Delete(collection)
	m.quarantinedShardSplits.Delete(collection)
	return droppedTaskID, nil
}

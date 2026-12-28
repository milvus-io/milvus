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
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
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

func (m *Meta) SaveShardSplitTask(ctx context.Context, old, next *datapb.ShardSplitTaskInfo) error {
	sc, err := m.requireSplitCatalog()
	if err != nil {
		return err
	}
	defer m.LockShardSplit(next.GetCollectionId())()
	if err := sc.SaveShardSplitTask(ctx, old, next, nil); err != nil {
		persisted, loadErr := m.reconcileActiveShardSplitLocked(ctx, sc, next.GetCollectionId())
		if loadErr != nil {
			m.quarantinedShardSplits.Store(next.GetCollectionId(), struct{}{})
			return err
		}
		m.quarantinedShardSplits.Delete(next.GetCollectionId())
		if (next.GetState() == datapb.ShardSplitTaskState_ShardSplitDone && persisted == nil) || proto.Equal(persisted, next) {
			return nil
		}
		return err
	}
	m.quarantinedShardSplits.Delete(next.GetCollectionId())
	if next.GetState() == datapb.ShardSplitTaskState_ShardSplitDone {
		m.activeShardSplits.Delete(next.GetCollectionId())
		return nil
	}
	m.activeShardSplits.Store(next.GetCollectionId(), proto.CloneOf(next))
	return nil
}

// prepareSplitMembership projects target-pure segments from source S onto
// targets T1/T2 in DataView.
//
//   - Prewarm mode (switchTick == 0): retains S as the serving shard and adds
//     standby targets T1/T2 carrying SplitSource{ParentVchannel: S,
//     GrowingStartAfterTimetick: W_S, SwitchTimetick: 0}.
//   - Switch mode (switchTick > 0): removes S from DataView and promotes T1/T2
//     to serving shards carrying SplitSource{ParentVchannel: S,
//     GrowingStartAfterTimetick: W_S, SwitchTimetick: switchTick} so QN/SN
//     continue reading S's residual tail through switchTick while Draining runs.
func prepareSplitMembership(view *viewpb.DataViewOfCollection, t *datapb.ShardSplitTaskInfo, segments map[int64]*SegmentInfo, switchTick, activateTick uint64) error {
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

	for _, p := range source.GetPartitions() {
		parts := map[string]*viewpb.DataViewOfPartition{}
		for i, id := range p.GetSegmentIds() {
			seg := segments[id]
			if seg == nil {
				return merr.WrapErrServiceNotReadyMsg("published source segment %d is awaiting replacement", id)
			}
			target := targets[seg.GetSplitTargetVchannel()]
			if target == nil {
				return merr.WrapErrServiceNotReadyMsg("published segment %d is not assigned to a split target", id)
			}
			dest := parts[target.GetVchannel()]
			if dest == nil {
				dest = &viewpb.DataViewOfPartition{PartitionId: p.GetPartitionId()}
				parts[target.GetVchannel()] = dest
				target.Partitions = append(target.Partitions, dest)
			}
			dest.SegmentIds = append(dest.SegmentIds, id)
			dest.SegmentManifestVersions = append(dest.SegmentManifestVersions, p.GetSegmentManifestVersions()[i])
			dest.SegmentTransformStartAfterTimeticks = append(dest.SegmentTransformStartAfterTimeticks, p.GetSegmentTransformStartAfterTimeticks()[i])
		}
	}
	for _, name := range t.GetTargetVchannels() {
		sh := targets[name]
		a := sh.GetGrowingTransformStartAfterTimetick()
		hasMembers := false
		for _, p := range sh.GetPartitions() {
			for _, start := range p.GetSegmentTransformStartAfterTimeticks() {
				if !hasMembers || start < a {
					a = start
				}
				hasMembers = true
			}
		}
		if sourceW > 0 && (!hasMembers || sourceW < a) {
			a = sourceW
		}
		sh.CompactedTransformStartAfterTimetick = a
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

// PublishShardSplitPrewarm publishes a standby DataView containing source S
// alongside prewarmed targets T1/T2 with SplitSource{ParentVchannel: S,
// GrowingStartAfterTimetick: W_S, SwitchTimetick: 0}.
func (m *Meta) PublishShardSplitPrewarm(ctx context.Context, t *datapb.ShardSplitTaskInfo) (qviews.DataVersion, error) {
	defer m.LockShardSplit(t.GetCollectionId())()
	base, next, commit, abort, quarantine, err := m.DataViewManager.BeginSplitViewUpdate(ctx, t.GetCollectionId())
	if err != nil {
		return qviews.DataVersion{}, err
	}
	defer abort()
	segments, _ := m.sourceSplitSegments(t)
	if err := prepareSplitMembership(next, t, segments, 0, 0); err != nil {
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
	if err = sc.SaveShardSplitTask(ctx, t, t, next); err != nil {
		persisted, loadErr := m.reconcileActiveShardSplitLocked(ctx, sc, t.GetCollectionId())
		if loadErr != nil {
			m.quarantinedShardSplits.Store(t.GetCollectionId(), struct{}{})
		} else {
			m.quarantinedShardSplits.Delete(t.GetCollectionId())
		}
		if !errors.Is(err, predicates.ErrNotMet) || loadErr != nil || proto.Equal(persisted, t) {
			quarantine()
		}
		return qviews.DataVersion{}, err
	}
	m.quarantinedShardSplits.Delete(t.GetCollectionId())
	return qviews.FromProtoDataVersion(version), commit()
}

// SwitchShardSplitView atomically transitions the task into Draining and
// publishes the post-switch DataView (removing S and marking T1/T2 live with
// SplitSource.SwitchTimetick = switchTick).
func (m *Meta) SwitchShardSplitView(ctx context.Context, t *datapb.ShardSplitTaskInfo, switchTick, activateTick uint64) error {
	defer m.LockShardSplit(t.GetCollectionId())()
	_, next, commit, abort, quarantine, err := m.DataViewManager.BeginSplitViewUpdate(ctx, t.GetCollectionId())
	if err != nil {
		return err
	}
	defer abort()
	segments, _ := m.sourceSplitSegments(t)
	if err := prepareSplitMembership(next, t, segments, switchTick, activateTick); err != nil {
		return err
	}
	sc, err := m.requireSplitCatalog()
	if err != nil {
		return err
	}
	draining := proto.CloneOf(t)
	draining.State = datapb.ShardSplitTaskState_ShardSplitDraining
	draining.SwitchTimeTick = switchTick
	if err := sc.SaveShardSplitTask(ctx, t, draining, next); err != nil {
		persisted, loadErr := m.reconcileActiveShardSplitLocked(ctx, sc, t.GetCollectionId())
		if loadErr != nil {
			m.quarantinedShardSplits.Store(t.GetCollectionId(), struct{}{})
		} else {
			m.quarantinedShardSplits.Delete(t.GetCollectionId())
		}
		if errors.Is(err, predicates.ErrNotMet) && loadErr == nil {
			if persisted == nil || (persisted.GetTaskId() == t.GetTaskId() && persisted.GetState() >= datapb.ShardSplitTaskState_ShardSplitDraining) {
				quarantine()
				ref, syncErr := m.DataViewManager.Latest(ctx, t.GetCollectionId())
				if ref != nil {
					ref.Deref()
				}
				return syncErr
			}
			return err
		}
		quarantine()
		return err
	}
	m.quarantinedShardSplits.Delete(t.GetCollectionId())
	m.activeShardSplits.Store(draining.GetCollectionId(), draining)
	return commit()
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

// AdvanceSplitSourceTransformStart locally advances TransformStartAfterTimetick
// to switchTick on source segments when TransformMaterializedTimeTick >= switchTick
// and zero live L0 segments remain on source S, avoiding an empty DataNode L0 job.
func (m *Meta) AdvanceSplitSourceTransformStart(ctx context.Context, t *datapb.ShardSplitTaskInfo) error {
	tick := t.GetSwitchTimeTick()
	if tick == 0 {
		return nil
	}
	_, ids := m.sourceSplitSegments(t)
	for _, id := range ids {
		unlock := m.LockSegments(id)
		s := m.Segments.GetSegment(id)
		var err error
		if IsSegmentHealthy(s) && s.GetLevel() != datapb.SegmentLevel_L0 && IsFlushState(s.GetState()) && s.GetTransformStartAfterTimetick() < tick {
			updated := s.Clone()
			updated.TransformStartAfterTimetick = tick
			err = m.Catalog.Update(ctx, metastore.UpdateSegment(updated.SegmentInfo))
			if err == nil {
				m.Segments.PublishSegments([]*SegmentInfo{updated})
			}
		}
		unlock()
		if err != nil {
			return err
		}
	}
	return nil
}

// FinishShardSplitDrain rewrites remaining source segment ownership
// (InsertChannel: S -> T_i, SplitTargetVchannel: ""), clears SplitSource on
// T1/T2 in DataView with CompactedTransformStartAfterTimetick >= SwitchTimeTick,
// and advances the split task to RetiringSource.
func (m *Meta) FinishShardSplitDrain(ctx context.Context, t *datapb.ShardSplitTaskInfo) error {
	defer m.LockShardSplit(t.GetCollectionId())()
	_, ids := m.sourceSplitSegments(t)
	for _, id := range ids {
		unlock := m.LockSegments(id)
		s := m.Segments.GetSegment(id)
		var err error
		if IsSegmentHealthy(s) && s.GetInsertChannel() == t.GetSourceVchannel() {
			target := s.GetSplitTargetVchannel()
			if !slices.Contains(t.GetTargetVchannels(), target) {
				unlock()
				return merr.WrapErrDataIntegrityMsg("draining segment %d missing valid split target", id)
			}
			updated := s.Clone()
			updated.InsertChannel = target
			updated.SplitTargetVchannel = ""
			if updated.GetTransformStartAfterTimetick() < t.GetSwitchTimeTick() {
				updated.TransformStartAfterTimetick = t.GetSwitchTimeTick()
			}
			err = m.Catalog.Update(ctx, metastore.UpdateSegment(updated.SegmentInfo))
			if err == nil {
				m.Segments.PublishSegments([]*SegmentInfo{updated})
			}
		}
		unlock()
		if err != nil {
			return err
		}
	}

	_, next, commit, abort, quarantine, err := m.DataViewManager.BeginSplitViewUpdate(ctx, t.GetCollectionId())
	if err != nil {
		return err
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
		a := sh.GetGrowingTransformStartAfterTimetick()
		hasMembers := false
		for _, p := range sh.GetPartitions() {
			starts := p.GetSegmentTransformStartAfterTimeticks()
			for i := range starts {
				if starts[i] < switchTick {
					starts[i] = switchTick
				}
				if !hasMembers || starts[i] < a {
					a = starts[i]
				}
				hasMembers = true
			}
		}
		sh.CompactedTransformStartAfterTimetick = a
	}
	sc, err := m.requireSplitCatalog()
	if err != nil {
		return err
	}
	retiring := proto.CloneOf(t)
	retiring.State = datapb.ShardSplitTaskState_ShardSplitRetiringSource
	if err := sc.SaveShardSplitTask(ctx, t, retiring, next); err != nil {
		persisted, loadErr := m.reconcileActiveShardSplitLocked(ctx, sc, t.GetCollectionId())
		if loadErr != nil {
			m.quarantinedShardSplits.Store(t.GetCollectionId(), struct{}{})
		} else {
			m.quarantinedShardSplits.Delete(t.GetCollectionId())
		}
		if errors.Is(err, predicates.ErrNotMet) && loadErr == nil {
			if persisted == nil || (persisted.GetTaskId() == t.GetTaskId() && persisted.GetState() >= datapb.ShardSplitTaskState_ShardSplitRetiringSource) {
				quarantine()
				ref, syncErr := m.DataViewManager.Latest(ctx, t.GetCollectionId())
				if ref != nil {
					ref.Deref()
				}
				return syncErr
			}
			return err
		}
		quarantine()
		return err
	}
	m.quarantinedShardSplits.Delete(t.GetCollectionId())
	m.activeShardSplits.Store(retiring.GetCollectionId(), retiring)
	return commit()
}

// DropUnbroadcastShardSplit removes a local Planning/Preparing task that was
// never broadcast to the WAL (e.g., after primary demotion or superseded by a
// new primary's committed PrepareShardSplit).
func (m *Meta) DropUnbroadcastShardSplit(ctx context.Context, t *datapb.ShardSplitTaskInfo) error {
	if t == nil || (t.GetState() != datapb.ShardSplitTaskState_ShardSplitPlanning && t.GetState() != datapb.ShardSplitTaskState_ShardSplitPreparing) {
		return nil
	}
	sc, err := m.requireSplitCatalog()
	if err != nil {
		return err
	}
	defer m.LockShardSplit(t.GetCollectionId())()
	if err := sc.DropShardSplitTask(ctx, t); err != nil {
		if _, loadErr := m.reconcileActiveShardSplitLocked(ctx, sc, t.GetCollectionId()); loadErr != nil {
			m.quarantinedShardSplits.Store(t.GetCollectionId(), struct{}{})
		}
		return err
	}
	m.activeShardSplits.Delete(t.GetCollectionId())
	m.quarantinedShardSplits.Delete(t.GetCollectionId())
	return nil
}

// CompleteDroppedShardSplit removes the active split task after DropCollection
// has finished acknowledging on the WAL.
func (m *Meta) CompleteDroppedShardSplit(ctx context.Context, collection int64) error {
	sc, ok := m.SplitCatalog()
	if !ok {
		m.activeShardSplits.Delete(collection)
		return nil
	}
	defer m.LockShardSplit(collection)()
	t, err := sc.ActiveShardSplit(ctx, collection)
	if err != nil {
		return err
	}
	if t != nil {
		if err := sc.DropShardSplitTask(ctx, t); err != nil {
			return err
		}
	}
	if err := sc.DropCollectionShardSplitTasks(ctx, collection); err != nil {
		return err
	}
	m.activeShardSplits.Delete(collection)
	m.quarantinedShardSplits.Delete(collection)
	return nil
}

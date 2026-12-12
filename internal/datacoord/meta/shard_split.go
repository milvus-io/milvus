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

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/lock"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func (m *Meta) LockShardSplit(collection int64) func() {
	m.splitLocksOnce.Do(func() { m.splitLocks = lock.NewKeyLock[int64]() })
	m.splitLocks.Lock(collection)
	return func() { m.splitLocks.Unlock(collection) }
}

func (m *Meta) ActiveShardSplit(ctx context.Context, collection int64) (*datapb.ShardSplitTaskInfo, error) {
	if value, ok := m.activeShardSplits.Load(collection); ok {
		return proto.CloneOf(value.(*datapb.ShardSplitTaskInfo)), nil
	}
	return nil, nil
}

// RecoverShardSplits installs the same active roots used by the WAL admission
// gate before DataCoord starts serving or garbage collecting views.
func (m *Meta) RecoverShardSplits(ctx context.Context) error {
	tasks, err := m.Catalog.ListShardSplitTasks(ctx)
	if err != nil {
		return err
	}
	for _, t := range tasks {
		switch t.State {
		case datapb.ShardSplitTaskState_ShardSplitDone, datapb.ShardSplitTaskState_ShardSplitAborted:
			if err := m.Catalog.DropAdoption(ctx, t); err != nil {
				return err
			}
		default:
			active, err := m.Catalog.ActiveShardSplit(ctx, t.GetCollectionId())
			if err != nil {
				return err
			}
			if !proto.Equal(active, t) {
				return merr.WrapErrDataIntegrityMsg("active split pointer differs from task %d", t.GetTaskId())
			}
			m.activeShardSplits.Store(t.GetCollectionId(), t)
		}
	}
	return nil
}

func (m *Meta) ListShardSplitTasks(ctx context.Context) ([]*datapb.ShardSplitTaskInfo, error) {
	return m.Catalog.ListShardSplitTasks(ctx)
}

func (m *Meta) SaveShardSplitTask(ctx context.Context, old, next *datapb.ShardSplitTaskInfo) error {
	defer m.LockShardSplit(next.GetCollectionId())()
	if err := m.Catalog.SaveShardSplitTask(ctx, old, next, nil); err != nil {
		return err
	}
	switch next.State {
	case datapb.ShardSplitTaskState_ShardSplitDone, datapb.ShardSplitTaskState_ShardSplitAborted:
		m.activeShardSplits.Delete(next.GetCollectionId())
		return m.Catalog.DropAdoption(ctx, next)
	}
	m.activeShardSplits.Store(next.GetCollectionId(), proto.CloneOf(next))
	return nil
}

func (m *Meta) RetainedShardSplitVersion(ctx context.Context, collection int64) (*viewpb.DataVersion, error) {
	t, err := m.ActiveShardSplit(ctx, collection)
	return t.GetSourceDataviewVersion(), err
}

// prepareSplitMembership copies the exact source base selected by QueryView.
// Preparing retains that base on S; adoption also verifies that the final
// manifest contains every live, tagged, sealed source segment exactly once.
func prepareSplitMembership(view *viewpb.DataViewOfCollection, t *datapb.ShardSplitTaskInfo, segments map[int64]*SegmentInfo, adopt bool) error {
	targets := make(map[string]*viewpb.DataViewOfShard, len(t.GetTargetVchannels()))
	for _, name := range t.GetTargetVchannels() {
		shard := &viewpb.DataViewOfShard{Vchannel: name, SplitPrewarm: !adopt}
		if adopt {
			shard.GrowingTransformStartAfterTimetick = t.GetFenceTimeTick()
			shard.CompactedTransformStartAfterTimetick = t.GetFenceTimeTick()
		}
		targets[name] = shard
	}
	var source *viewpb.DataViewOfShard
	var keep []*viewpb.DataViewOfShard
	for _, s := range view.GetShards() {
		if s.GetVchannel() == t.GetSourceVchannel() {
			source = s
			if adopt {
				continue
			}
		}
		if _, ok := targets[s.GetVchannel()]; ok {
			if !s.GetSplitPrewarm() {
				return merr.WrapErrDataIntegrityMsg("split target %s is already a serving shard", s.GetVchannel())
			}
			continue
		}
		keep = append(keep, s)
	}
	if source == nil {
		return merr.WrapErrServiceNotReadyMsg("source %s missing from latest DataView", t.GetSourceVchannel())
	}
	if adopt && (t.GetFenceTimeTick() == 0 || source.GetGrowingTransformStartAfterTimetick() < t.GetFenceTimeTick()) {
		return merr.WrapErrServiceNotReadyMsg("published source has not covered fence %d", t.GetFenceTimeTick())
	}
	moved := make(map[int64]struct{}, len(segments))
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
			if adopt && (seg.GetTransformStartAfterTimetick() < t.GetFenceTimeTick() || p.GetSegmentTransformStartAfterTimeticks()[i] < t.GetFenceTimeTick()) {
				return merr.WrapErrServiceNotReadyMsg("published segment %d has not folded through fence %d", id, t.GetFenceTimeTick())
			}
			dest := parts[target.GetVchannel()]
			if dest == nil {
				dest = &viewpb.DataViewOfPartition{PartitionId: p.GetPartitionId()}
				parts[target.GetVchannel()] = dest
				target.Partitions = append(target.Partitions, dest)
			}
			dest.SegmentIds = append(dest.SegmentIds, id)
			dest.SegmentManifestVersions = append(dest.SegmentManifestVersions, p.GetSegmentManifestVersions()[i])
			start := p.GetSegmentTransformStartAfterTimeticks()[i]
			if adopt {
				start = t.GetFenceTimeTick()
			}
			dest.SegmentTransformStartAfterTimeticks = append(dest.SegmentTransformStartAfterTimeticks, start)
			moved[id] = struct{}{}
		}
	}
	if adopt && len(moved) != len(segments) {
		return merr.WrapErrServiceNotReadyMsg("source has unpublished split segments")
	}
	for _, name := range t.GetTargetVchannels() {
		keep = append(keep, targets[name])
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

// InSplitPreflush identifies the locally sealed batch and older physical bases.
// A newly allocated growing segment can lack a start position until its first
// sync. The owner's sealed set distinguishes it from a member of this flush.
func InSplitPreflush(seg *SegmentInfo, through uint64, sealed typeutil.UniqueSet) bool {
	if sealed.Contain(seg.GetID()) {
		return true
	}
	if ts := SegmentEffectiveTs(seg.SegmentInfo); ts != 0 {
		return ts <= through
	}
	return seg.GetLevel() == datapb.SegmentLevel_L0 || IsFlushState(seg.GetState())
}

func (m *Meta) PublishShardSplitPrewarm(ctx context.Context, t *datapb.ShardSplitTaskInfo) (qviews.DataVersion, error) {
	return m.publishShardSplitPrewarm(ctx, t, nil)
}

func (m *Meta) PublishShardSplitPreflush(ctx context.Context, t *datapb.ShardSplitTaskInfo, sealed typeutil.UniqueSet) (qviews.DataVersion, error) {
	return m.publishShardSplitPrewarm(ctx, t, sealed)
}

func (m *Meta) publishShardSplitPrewarm(ctx context.Context, t *datapb.ShardSplitTaskInfo, sealed typeutil.UniqueSet) (qviews.DataVersion, error) {
	defer m.LockShardSplit(t.GetCollectionId())()
	base, next, commit, abort, err := m.DataViewManager.PrepareShardSplit(t.GetCollectionId())
	if err != nil {
		return qviews.DataVersion{}, err
	}
	defer abort()
	segments, _ := m.sourceSplitSegments(t)
	if err := prepareSplitMembership(next, t, segments, false); err != nil {
		return qviews.DataVersion{}, err
	}
	if sealed != nil {
		// The L0 result publishes the row cursor and target manifest through
		// normal segment-change reconciliation. A flushed segment in SegmentMeta
		// alone does not prove that QueryCoord can load that result.
		covered := typeutil.NewSet[int64]()
		for _, sh := range next.GetShards() {
			if !sh.GetSplitPrewarm() || !slices.Contains(t.GetTargetVchannels(), sh.GetVchannel()) {
				continue
			}
			for _, p := range sh.GetPartitions() {
				for i, id := range p.GetSegmentIds() {
					if p.GetSegmentTransformStartAfterTimeticks()[i] >= t.GetPreflushTimeTick() {
						covered.Insert(id)
					}
				}
			}
		}
		for id, seg := range segments {
			if InSplitPreflush(seg, t.GetPreflushTimeTick(), sealed) && (seg.GetLevel() == datapb.SegmentLevel_L0 || !covered.Contain(id)) {
				return qviews.DataVersion{}, merr.WrapErrServiceNotReadyMsg("split %d preflush %d awaits published segment %d", t.GetTaskId(), t.GetPreflushTimeTick(), id)
			}
		}
	}
	version := next.DataVersion
	next.DataVersion = base.DataVersion
	if proto.Equal(base, next) {
		return qviews.FromProtoDataVersion(base.DataVersion), nil
	}
	next.DataVersion = version
	if err = m.Catalog.SaveShardSplitTask(ctx, t, t, next); err != nil {
		return qviews.DataVersion{}, err
	}
	return qviews.FromProtoDataVersion(version), commit()
}

// ConfirmShardSplitCheckpoint accepts the source WAL owner's completed Fence.
// PrepareFlush also considers unpublished segments and pending imports, which
// can still pin W even after WAL materialization finished on this cluster.
func (m *Meta) ConfirmShardSplitCheckpoint(ctx context.Context, taskID int64, channel string, pos *msgpb.MsgPosition) error {
	collection := funcutil.GetCollectionIDFromVChannel(channel)
	defer m.LockShardSplit(collection)()
	t, err := m.ActiveShardSplit(ctx, collection)
	if err != nil || t.GetTaskId() != taskID || t.GetCollectionDropping() || t.GetState() > datapb.ShardSplitTaskState_ShardSplitFencing {
		return err
	}
	if t.GetSourceVchannel() != channel || pos.GetChannelName() != channel {
		return merr.WrapErrChannelMisrouted(channel)
	}
	if t.GetState() != datapb.ShardSplitTaskState_ShardSplitFencing || t.GetFenceTimeTick() == 0 || t.GetFenceTimeTick() != pos.GetTimestamp() {
		return merr.WrapErrServiceNotReadyMsg("split %d has not observed local fence %d", taskID, pos.GetTimestamp())
	}
	if err := m.UpdateChannelCheckpoint(ctx, channel, pos); err != nil {
		return err
	}
	view, commit, abort, err := m.DataViewManager.PrepareFlush(ctx, dataview.FlushDataViewEvent{
		CollectionID: collection, GrowingTransformStarts: map[string]uint64{channel: pos.GetTimestamp()},
	})
	if err != nil {
		return err
	}
	defer abort()
	for _, shard := range view.GetShards() {
		if shard.GetVchannel() == channel && shard.GetGrowingTransformStartAfterTimetick() >= pos.GetTimestamp() {
			if err := m.Catalog.Update(ctx, metastore.SaveDataView(view)); err != nil {
				return err
			}
			commit()
			return nil
		}
	}
	return merr.WrapErrServiceNotReadyMsg("source publication still pins split %d below its fence", taskID)
}

// ShardSplitFenceReady checks independent persisted proofs on this cluster.
// The source reporter writes an actual seek position after all L1 commits,
// while the Transform materializer owns the L0 watermark.
func (m *Meta) ShardSplitFenceReady(ctx context.Context, t *datapb.ShardSplitTaskInfo) (bool, error) {
	tick, channel := t.GetFenceTimeTick(), t.GetSourceVchannel()
	cp := m.GetChannelCheckpoint(channel)
	if tick == 0 || cp.GetTimestamp() < tick || funcutil.IsDroppedChannelCheckpoint(cp) {
		return false, nil
	}
	base, err := m.StreamingNodeCatalog.GetVChannelBase(ctx, funcutil.ToPhysicalChannel(channel), channel)
	if err != nil {
		return false, err
	}
	fence := base.GetSplit()
	return fence.GetSplitTaskId() == t.GetTaskId() && fence.GetFenceTimeTick() == tick && base.GetTransformMaterializedTimeTick() >= tick, nil
}

func (m *Meta) reconcilePendingShardSplitAdoption(ctx context.Context, t *datapb.ShardSplitTaskInfo, tx *dataview.ShardSplitAdoptionTx) (bool, error) {
	if !tx.Pending {
		return false, nil
	}
	persisted, err := m.Catalog.ActiveShardSplit(ctx, t.GetCollectionId())
	if err != nil {
		return false, err
	}
	if persisted == nil || persisted.GetTaskId() != t.GetTaskId() || persisted.GetState() < datapb.ShardSplitTaskState_ShardSplitActivating {
		tx.ClearPending()
		return false, nil
	}
	chunks, err := m.Catalog.ReadAdoption(ctx, persisted)
	if err != nil {
		return false, err
	}
	targetBySegment := make(map[int64]string)
	var ids []int64
	for _, chunk := range chunks {
		for target, list := range chunk.GetAdoptedSegmentIds() {
			for _, id := range list.GetValues() {
				targetBySegment[id] = target
				ids = append(ids, id)
			}
		}
	}
	slices.Sort(ids)
	locks := newSegmentLockSet(m.GetSegmentLocks())
	defer locks.release()
	lockSelection(locks, func() []int64 { return ids })
	var updates []*SegmentInfo
	for _, id := range ids {
		s := m.Segments.GetSegment(id)
		if s == nil {
			continue
		}
		target := targetBySegment[id]
		if s.GetInsertChannel() == target && s.GetSplitTargetVchannel() == "" {
			continue
		}
		updated := s.Clone()
		updated.InsertChannel = target
		updated.SplitTargetVchannel = ""
		updates = append(updates, updated)
	}
	err = tx.ReconcileView(ctx, persisted.GetTargetDataviewVersion(), func() {
		m.activeShardSplits.Store(persisted.GetCollectionId(), proto.CloneOf(persisted))
		if len(updates) > 0 {
			m.Segments.PublishSegments(updates)
		}
	})
	return err == nil, err
}

func (m *Meta) AdoptShardSplit(ctx context.Context, t *datapb.ShardSplitTaskInfo) error {
	defer m.LockShardSplit(t.GetCollectionId())()
	tx, err := m.DataViewManager.PrepareShardSplitAdoption(t.GetCollectionId())
	if err != nil {
		return err
	}
	defer tx.Abort()
	if reconciled, err := m.reconcilePendingShardSplitAdoption(ctx, t, tx); err != nil || reconciled {
		return err
	}
	ready, err := m.ShardSplitFenceReady(ctx, t)
	if err != nil {
		return err
	}
	if t.GetState() != datapb.ShardSplitTaskState_ShardSplitFencing || !ready {
		return merr.WrapErrServiceNotReadyMsg("source checkpoint has not covered split %d", t.GetTaskId())
	}
	base, next := tx.Base, tx.Next
	locks := newSegmentLockSet(m.GetSegmentLocks())
	defer locks.release()
	var segments map[int64]*SegmentInfo
	ids := lockSelection(locks, func() []int64 { var selected []int64; segments, selected = m.sourceSplitSegments(t); return selected })
	m.groupMu.RLock()
	defer m.groupMu.RUnlock()
	excluded := m.segmentChangeExclusionsLocked(t.GetCollectionId(), true)
	for _, id := range ids {
		s := segments[id]
		if s.IsCompacting || excluded.Contain(id) || s.GetIsImporting() || !IsFlushState(s.GetState()) || s.GetLevel() == datapb.SegmentLevel_L0 {
			return merr.WrapErrServiceNotReadyMsg("source segment %d still pending for split %d", id, t.GetTaskId())
		}
	}
	if err := prepareSplitMembership(next, t, segments, true); err != nil {
		return err
	}
	chunks, err := buildShardSplitAdoptionChunks(ids, segments)
	if err != nil {
		return err
	}
	var updates []*SegmentInfo
	for _, id := range ids {
		s := segments[id]
		target := s.GetSplitTargetVchannel()
		updated := s.Clone()
		updated.InsertChannel = target
		updated.SplitTargetVchannel = ""
		updates = append(updates, updated)
	}
	hash, err := m.Catalog.StageAdoption(ctx, t, chunks)
	if err != nil {
		return err
	}
	activating := proto.Clone(t).(*datapb.ShardSplitTaskInfo)
	activating.State = datapb.ShardSplitTaskState_ShardSplitActivating
	activating.AdoptManifestChecksum = hash
	activating.AdoptChunkCount = uint32(len(chunks))
	activating.SourceDataviewVersion = base.GetDataVersion()
	activating.TargetDataviewVersion = next.GetDataVersion()
	if err := m.Catalog.SaveShardSplitTask(ctx, t, activating, next); err != nil {
		// The catalog transaction may have committed before its response and
		// verification read failed. Quarantine concurrent DataView mutations
		// until a retry reloads etcd and reconciles memory with the true state.
		tx.MarkPending()
		return err
	}
	m.activeShardSplits.Store(activating.GetCollectionId(), activating)
	m.Segments.PublishSegments(updates)
	return tx.Commit()
}

// Both limits apply to each immutable page. The encoded manifest locator can
// be several times longer than its object key because it is itself JSON.
func buildShardSplitAdoptionChunks(ids []int64, segments map[int64]*SegmentInfo) ([]*datapb.ShardSplitAdoptChunk, error) {
	const maxSegmentsPerChunk = 256
	var chunks []*datapb.ShardSplitAdoptChunk
	for len(ids) > 0 {
		n := min(maxSegmentsPerChunk, len(ids))
		for {
			page := &datapb.ShardSplitAdoptChunk{
				ChunkIndex:        uint32(len(chunks)),
				AdoptedSegmentIds: make(map[string]*datapb.Int64List),
				SegmentBases:      make(map[int64]*datapb.ShardSplitSegmentBase, n),
			}
			for _, id := range ids[:n] {
				s := segments[id]
				target := s.GetSplitTargetVchannel()
				if page.AdoptedSegmentIds[target] == nil {
					page.AdoptedSegmentIds[target] = &datapb.Int64List{}
				}
				page.AdoptedSegmentIds[target].Values = append(page.AdoptedSegmentIds[target].Values, id)
				page.SegmentBases[id] = &datapb.ShardSplitSegmentBase{DataVersion: s.GetDataVersion(), ManifestPath: s.GetManifestPath()}
			}
			if proto.Size(page) <= metastore.DataCoordMetadataPageBytes {
				chunks = append(chunks, page)
				ids = ids[n:]
				break
			}
			if n == 1 {
				return nil, merr.Wrapf(merr.ErrServiceResourceInsufficient, "split adoption evidence for segment %d exceeds metadata page budget", ids[0])
			}
			n /= 2
		}
	}
	return chunks, nil
}

func (m *Meta) CleanShardSplitAdoption(ctx context.Context, t *datapb.ShardSplitTaskInfo) error {
	defer m.LockShardSplit(t.GetCollectionId())()
	chunks, err := m.Catalog.ReadAdoption(ctx, t)
	if err != nil {
		return err
	}
	for _, c := range chunks {
		for target, ids := range c.GetAdoptedSegmentIds() {
			for _, id := range ids.GetValues() {
				unlock := m.LockSegments(id)
				if s := m.Segments.GetSegment(id); s != nil {
					err = m.Catalog.PatchAdoptionSegment(ctx, t, id, s.GetPartitionID(), target, c.GetSegmentBases()[id])
				}
				unlock()
				if err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func (m *Meta) AbortShardSplit(ctx context.Context, t *datapb.ShardSplitTaskInfo) error {
	defer m.LockShardSplit(t.GetCollectionId())()
	current, err := m.ActiveShardSplit(ctx, t.GetCollectionId())
	if err != nil {
		return err
	}
	if !proto.Equal(current, t) || t.GetState() != datapb.ShardSplitTaskState_ShardSplitAborting {
		return merr.WrapErrServiceNotReadyMsg("split %d is not aborting", t.GetTaskId())
	}
	base, next, commit, abort, err := m.DataViewManager.PrepareShardSplit(t.GetCollectionId())
	if err != nil {
		return err
	}
	defer abort()
	_, ids := m.sourceSplitSegments(t)
	for _, id := range ids {
		unlock := m.LockSegments(id)
		s := m.Segments.GetSegment(id)
		if IsSegmentHealthy(s) && slices.Contains(t.GetTargetVchannels(), s.GetSplitTargetVchannel()) {
			updated := s.Clone()
			updated.SplitTargetVchannel = ""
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
	next.Shards = slices.DeleteFunc(next.Shards, func(s *viewpb.DataViewOfShard) bool {
		return s.GetSplitPrewarm() && slices.Contains(t.GetTargetVchannels(), s.GetVchannel())
	})
	if len(next.Shards) == len(base.Shards) {
		return nil
	}
	if err = m.Catalog.SaveShardSplitTask(ctx, t, t, next); err != nil {
		return err
	}
	return commit()
}

// CompleteDroppedShardSplit preserves the local WAL evidence for seed GC
// before Drop removes the active task and its target names.
func (m *Meta) CompleteDroppedShardSplit(ctx context.Context, collection int64, dropTicks map[string]uint64) error {
	defer m.LockShardSplit(collection)()
	t, err := m.Catalog.ActiveShardSplit(ctx, collection)
	if err != nil {
		return err
	}
	if err := m.Catalog.RecordDroppedShardSplitSeeds(ctx, collection, t, dropTicks); err != nil {
		return err
	}
	if t != nil {
		if err := m.Catalog.DropShardSplitTask(ctx, t); err != nil {
			return err
		}
	}
	m.activeShardSplits.Delete(collection)
	return nil
}

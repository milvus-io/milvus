package datacoord

import (
	"context"
	"maps"
	"slices"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Bound plans, delete descriptors and scheduler entries per target. Completion
// wakes the producer immediately, independent of compaction policy intervals.
const materializedViewWindow = 16

type materializedViewWork struct {
	bases   map[int64]materializedViewBase
	pending []int64
	active  map[int64]*materializedViewTask
	deletes map[string]map[int64][]*meta.SegmentInfo
}

func (j *materializedViewJob) loadWork(ctx context.Context, s *Server) error {
	w := &materializedViewWork{
		bases:   make(map[int64]materializedViewBase),
		active:  make(map[int64]*materializedViewTask),
		deletes: make(map[string]map[int64][]*meta.SegmentInfo),
	}
	var fresh []int64
	for _, shard := range j.record.Shards {
		ref := j.refs[qviews.FromProtoDataVersion(shard.DataVersion)]
		bases, err := s.pinnedMaterializedViewBases(ctx, j.source, j.target, ref, shard)
		if err != nil {
			return err
		}
		for _, b := range bases {
			if _, dup := w.bases[b.id]; dup || j.partitions[b.partition] == 0 {
				return merr.WrapErrDataIntegrityMsg("unexpected materialized view input %d in partition %d", b.id, b.partition)
			}
			w.bases[b.id] = b
			if u := j.units[b.id]; u == nil {
				fresh = append(fresh, b.id)
			} else if !u.Completed {
				w.pending = append(w.pending, b.id)
			}
		}
		channel := shard.SourceChannel
		byPartition := make(map[int64][]*meta.SegmentInfo)
		for _, l0 := range s.meta.CommittedL0ByChannel(j.source, channel) {
			if meta.SegmentEffectiveTs(l0.SegmentInfo) >= j.cuts[channel].tick {
				continue
			}
			p := l0.GetPartitionID()
			byPartition[p] = append(byPartition[p], l0)
		}
		w.deletes[channel] = byPartition
	}
	for id := range j.units {
		if _, ok := w.bases[id]; !ok {
			return merr.WrapErrDataIntegrityMsg("assignment outside pinned materialized view inputs %d", id)
		}
	}
	// Reattach outstanding assignments before admitting new work.
	w.pending = append(w.pending, fresh...)
	j.work = w
	return nil
}

func (j *materializedViewJob) start(s *Server) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.started || j.record.State == datapb.MaterializedViewBackfillJob_Prepared {
		return
	}
	j.started = true
	s.serverLoopWg.Add(1)
	go j.run(s)
}

func (j *materializedViewJob) run(s *Server) {
	defer s.serverLoopWg.Done()
	ctx := s.serverLoopCtx
	for ctx.Err() == nil {
		j.mu.Lock()
		err := j.step(ctx, s)
		j.mu.Unlock()
		var retry <-chan time.Time
		wake := j.wake
		if err != nil {
			mlog.Warn(ctx, "materialized view backfill waiting to retry", mlog.FieldCollectionID(j.target), mlog.Err(err))
			retry = time.After(time.Second)
			wake = nil
		}
		select {
		case <-j.done:
			return
		case <-ctx.Done():
		case <-wake:
		case <-retry:
		}
	}
	// Keep the durable node assignments. The next coordinator queries them.
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.work != nil {
		for _, t := range j.work.active {
			s.globalScheduler.RemoveTask(t.GetTaskID())
		}
	}
}

func (j *materializedViewJob) step(ctx context.Context, s *Server) error {
	select {
	case <-j.done:
		return nil
	default:
	}
	if j.record.State == datapb.MaterializedViewBackfillJob_Canceling {
		return j.cancel(ctx, s)
	}
	if j.drainPending {
		if err := j.drainExcluded(ctx, s); err != nil {
			return err
		}
	}
	if j.work == nil {
		if err := j.loadWork(ctx, s); err != nil {
			return err
		}
	}
	w := j.work
	failed := false
	for id, t := range w.active {
		state := t.GetTaskState()
		if state != taskcommon.Finished && state != taskcommon.Failed {
			continue
		}
		if state == taskcommon.Failed {
			if err := j.discard(ctx, s, []*datapb.MaterializedViewBackfillUnit{t.unit}); err != nil {
				return err
			}
			w.pending = append(w.pending, id)
			failed = true
		} else {
			s.globalScheduler.RemoveTask(t.GetTaskID())
			delete(w.active, id)
		}
	}
	if failed {
		return merr.WrapErrServiceNotReadyMsg("retrying failed materialized view assignments for %d", j.target)
	}
	for len(w.pending) != 0 && len(w.active) < materializedViewWindow {
		id := w.pending[0]
		base := w.bases[id]
		if !slices.Contains(j.record.ExcludedSourcePartitions, base.partition) {
			t, err := j.makeTask(ctx, s, base)
			if err != nil {
				return err
			}
			w.active[id] = t
			j.units[id] = t.unit
			s.globalScheduler.Enqueue(t)
		}
		w.pending = w.pending[1:]
	}
	if len(w.active) != 0 {
		return nil
	}
	return j.publish(ctx, s)
}

func (j *materializedViewJob) publish(ctx context.Context, s *Server) error {
	source, target := s.meta.GetCollection(j.source), s.meta.GetCollection(j.target)
	if !target.IsCreated() || target.SourceCollectionID != j.source || !source.IsCreated() {
		return merr.WrapErrServiceNotReadyMsg("materialized view generation %d is unavailable", j.target)
	}
	for src, dst := range j.partitions {
		if !slices.Contains(j.record.ExcludedSourcePartitions, src) && (!slices.Contains(source.Partitions, src) || !slices.Contains(target.Partitions, dst)) {
			return merr.WrapErrServiceNotReadyMsg("materialized view partition %d is unavailable", dst)
		}
	}
	var ids []int64
	for id, base := range j.work.bases {
		if slices.Contains(j.record.ExcludedSourcePartitions, base.partition) {
			continue
		}
		u := j.units[id]
		if !u.GetCompleted() {
			return merr.WrapErrDataIntegrityMsg("incomplete materialized view input %d", id)
		}
		if u.Empty {
			continue
		}
		seg := s.meta.GetSegment(ctx, u.SegmentId)
		cut := j.cuts[base.channel]
		if seg == nil || seg.GetPartitionID() != j.partitions[base.partition] || seg.GetInsertChannel() != cut.channel ||
			seg.GetTransformStartAfterTimetick() != cut.tick || seg.GetCommitTimestamp() != 0 {
			return merr.WrapErrDataIntegrityMsg("invalid staged materialized view output %d", u.SegmentId)
		}
		ids = append(ids, u.SegmentId)
	}
	slices.Sort(ids)
	if err := s.meta.PublishMaterializedView(ctx, j.target, ids); err != nil {
		return err
	}
	if err := s.catalog.Update(ctx, metastore.DropMaterializedViewBackfillRecords(j.target)...); err != nil {
		// The terminal marker is authoritative. Recovery retries cleanup.
		mlog.Warn(ctx, "materialized view record cleanup deferred", mlog.FieldCollectionID(j.target), mlog.Err(err))
	}
	j.finish(s, nil)
	for _, id := range ids {
		if err := s.postFlush(ctx, id); err != nil {
			mlog.Warn(ctx, "failed to notify materialized view flush", mlog.FieldSegmentID(id), mlog.Err(err))
		}
	}
	meta.NotifySegmentStatsBuild(ids...)
	return nil
}

func (j *materializedViewJob) finish(s *Server, err error) {
	j.releaseRefs()
	s.meta.MaterializedViews.Release(j.target)
	j.err = err
	// A successful Create may immediately issue Load. Clear its admission
	// gate before waking waiters. A canceled target stays gated until Drop.
	if err == nil {
		s.materializedViewJobs.Remove(j.target)
	}
	close(j.done)
	if err == nil {
		s.meta.RecomputeDataView(s.ctx, j.target)
	}
}

// RemoveTask drains local assignment and query callbacks before we consult
// the assignment or issue the remote drain. A lost Drop response keeps the
// source protected and is retried against the same plan.
func (j *materializedViewJob) drain(ctx context.Context, s *Server, u *datapb.MaterializedViewBackfillUnit) error {
	s.globalScheduler.RemoveTask(u.PlanId)
	if u.Completed || u.NodeId == 0 {
		return nil
	}
	if err := dropMaterializedViewTask(s.cluster2, u); err != nil {
		return err
	}
	if s.meta.GetSegment(ctx, u.SegmentId) != nil {
		return nil
	}
	// A chunked stage may have written just the binlog keys. After a restart
	// we can drain before loading work, so resolve the partition from the
	// pinned base and the original binding.
	base := s.meta.GetSegment(ctx, u.BaseId)
	if base == nil || base.GetCollectionID() != j.source || j.partitions[base.GetPartitionID()] == 0 {
		return merr.WrapErrDataIntegrityMsg("missing partition for materialized view input %d", u.BaseId)
	}
	return metastore.DropSegment(ctx, s.catalog, &datapb.SegmentInfo{CollectionID: j.target, PartitionID: j.partitions[base.GetPartitionID()], ID: u.SegmentId})
}

func (j *materializedViewJob) discard(ctx context.Context, s *Server, units []*datapb.MaterializedViewBackfillUnit) error {
	for _, u := range units {
		if err := j.drain(ctx, s, u); err != nil {
			return err
		}
	}
	// Only private outputs can be retired here. Bound segment locks and
	// catalog updates when a late drop invalidates a large number of units.
	for batch := range slices.Chunk(units, 64) {
		var ops []meta.UpdateOperator
		var deletes []metastore.UpdateAction
		for _, u := range batch {
			if seg := s.meta.GetSegment(ctx, u.SegmentId); seg != nil && seg.GetIsImporting() {
				if seg.GetCollectionID() != j.target {
					return merr.WrapErrDataIntegrityMsg("foreign materialized view output %d", u.SegmentId)
				}
				ops = append(ops, meta.UpdateIsImporting(u.SegmentId, false),
					meta.UpdateStatusOperator(u.SegmentId, commonpb.SegmentState_Dropped))
			}
			if j.record.State != datapb.MaterializedViewBackfillJob_Canceling {
				deletes = append(deletes, metastore.UpdateAction{Type: metastore.ActionDelete, Entry: u})
			}
		}
		if len(ops) > 0 {
			if _, err := s.meta.UpdateSegmentsInfoWithoutNotify(ctx, ops...); err != nil {
				return err
			}
		}
		if len(deletes) > 0 {
			if err := s.catalog.Update(ctx, deletes...); err != nil {
				return err
			}
		}
		for _, u := range batch {
			s.meta.MaterializedViews.Forget(j.target, u.SegmentId)
			delete(j.units, u.BaseId)
			if j.work != nil {
				delete(j.work.active, u.BaseId)
			}
		}
	}
	return nil
}

func (j *materializedViewJob) drainExcluded(ctx context.Context, s *Server) error {
	var units []*datapb.MaterializedViewBackfillUnit
	// This also works before the first descriptor scan, including a restart
	// between recording the exclusion and canceling assigned units.
	for _, shard := range j.record.Shards {
		ref := j.refs[qviews.FromProtoDataVersion(shard.DataVersion)]
		ch, err := dataview.CloneShard(ref, shard.SourceChannel)
		if err != nil {
			return err
		}
		for _, part := range ch.Partitions {
			if !slices.Contains(j.record.ExcludedSourcePartitions, part.PartitionId) {
				continue
			}
			for _, id := range part.SegmentIds {
				if u := j.units[id]; u != nil {
					units = append(units, u)
				}
			}
		}
	}
	if err := j.discard(ctx, s, units); err != nil {
		return err
	}
	j.drainPending = false
	return nil
}

func (s *Server) excludeMaterializedViewPartitions(ctx context.Context, source int64, partitions []int64) error {
	var err error
	s.materializedViewJobs.Range(func(_ int64, j *materializedViewJob) bool {
		if j.source != source {
			return true
		}
		j.mu.Lock()
		defer j.mu.Unlock()
		select {
		case <-j.done:
			return true
		default:
		}
		next := proto.CloneOf(j.record)
		for _, p := range partitions {
			if j.partitions[p] != 0 && !slices.Contains(next.ExcludedSourcePartitions, p) {
				next.ExcludedSourcePartitions = append(next.ExcludedSourcePartitions, p)
			}
		}
		if len(next.ExcludedSourcePartitions) != len(j.record.ExcludedSourcePartitions) {
			if err = s.saveMaterializedViewRecord(ctx, next); err != nil {
				return false
			}
			j.record = next
			j.drainPending = true
		}
		if !j.drainPending {
			return true
		}
		if err = j.drainExcluded(ctx, s); err != nil {
			return false
		}
		select {
		case j.wake <- struct{}{}:
		default:
		}
		return true
	})
	return err
}

func (s *Server) CancelMaterializedViewBackfill(ctx context.Context, target int64) error {
	if j, ok := s.materializedViewJobs.Get(target); ok {
		j.mu.Lock()
		defer j.mu.Unlock()
		select {
		case <-j.done:
		default:
			return j.cancel(ctx, s)
		}
	}
	return s.removeMaterializedViewJob(ctx, target)
}

func (s *Server) removeMaterializedViewJob(ctx context.Context, target int64) error {
	// A previous publication may have lost its cleanup response. Keep the
	// terminal marker until all subordinate records have been removed.
	if err := s.catalog.Update(ctx, metastore.DropMaterializedViewBackfillRecords(target)...); err != nil {
		return err
	}
	return s.catalog.Update(ctx, metastore.UpdateAction{Type: metastore.ActionDelete, Entry: &datapb.MaterializedViewBackfillJob{TargetId: target}})
}

func (j *materializedViewJob) cancel(ctx context.Context, s *Server) error {
	if j.record.State != datapb.MaterializedViewBackfillJob_Canceling {
		next := proto.CloneOf(j.record)
		next.State = datapb.MaterializedViewBackfillJob_Canceling
		if err := s.saveMaterializedViewRecord(ctx, next); err != nil {
			return err
		}
		j.record = next
		select {
		case j.wake <- struct{}{}:
		default:
		}
	}
	if err := j.discard(ctx, s, slices.Collect(maps.Values(j.units))); err != nil {
		return err
	}
	if err := s.removeMaterializedViewJob(ctx, j.target); err != nil {
		return err
	}
	j.finish(s, merr.WrapErrCollectionNotFound(j.target))
	return nil
}

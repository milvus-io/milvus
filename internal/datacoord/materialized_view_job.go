package datacoord

import (
	"context"
	"crypto/sha256"
	"strconv"
	"sync"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type materializedViewCut struct {
	channel string // target
	tick    uint64
}

// Each target generation owns its exact source versions from Prepare through
// publication or drain. The job lock serializes publication with partition and
// collection drops. Scheduler callbacks never acquire it.
type materializedViewJob struct {
	target, source int64
	cuts           map[string]materializedViewCut // source channel -> target cut
	partitions     map[int64]int64                // source ID -> target ID
	refs           map[qviews.DataVersion]qviews.DataViewRef

	mu           sync.Mutex
	record       *datapb.MaterializedViewBackfillJob
	units        map[int64]*datapb.MaterializedViewBackfillUnit // keyed by source base
	work         *materializedViewWork
	started      bool
	drainPending bool
	wake         chan struct{}
	done         chan struct{}
	err          error
}

func newMaterializedViewJob(record *datapb.MaterializedViewBackfillJob) (*materializedViewJob, error) {
	m := record.GetMaterializedView().GetMeta()
	source := m.GetSourceBinding().GetSourceCollectionId()
	target := record.GetTargetId()
	if target <= 0 || target != m.GetMaterializedViewId() || source <= 0 || target == source ||
		record.SourceSchema == nil || len(m.Shards) == 0 || len(m.Shards) != len(record.Shards) {
		return nil, merr.WrapErrDataIntegrityMsg("incomplete materialized view job %d", target)
	}
	switch record.State {
	case datapb.MaterializedViewBackfillJob_Prepared, datapb.MaterializedViewBackfillJob_Running, datapb.MaterializedViewBackfillJob_Canceling:
	default:
		return nil, merr.WrapErrDataIntegrityMsg("unknown materialized view backfill state %d", record.State)
	}
	j := &materializedViewJob{
		target:       target,
		source:       source,
		record:       record,
		drainPending: len(record.ExcludedSourcePartitions) > 0,
		partitions:   make(map[int64]int64),
		cuts:         make(map[string]materializedViewCut),
		refs:         make(map[qviews.DataVersion]qviews.DataViewRef),
		units:        make(map[int64]*datapb.MaterializedViewBackfillUnit),
		wake:         make(chan struct{}, 1),
		done:         make(chan struct{}),
	}
	for _, p := range m.GetPartitioning().GetInheritSource().GetPairs() {
		if p.GetSourcePartitionId() <= 0 || p.GetTargetPartitionId() <= 0 || j.partitions[p.SourcePartitionId] != 0 {
			return nil, merr.WrapErrDataIntegrityMsg("invalid partition binding for materialized view %d", target)
		}
		j.partitions[p.SourcePartitionId] = p.TargetPartitionId
	}
	for i, shard := range m.Shards {
		ch := funcutil.GetVirtualChannel(shard.PhysicalChannel, source, int(shard.Offset))
		ack := record.Shards[i]
		if ack.GetSourceChannel() != ch || ack.GetDataVersion() == nil ||
			len(ack.GetInputDigest()) != sha256.Size || shard.CreateTimetick == 0 || j.cuts[ch].tick != 0 {
			return nil, merr.WrapErrDataIntegrityMsg("invalid materialized view cut on %s", ch)
		}
		j.cuts[ch] = materializedViewCut{funcutil.GetVirtualChannel(shard.PhysicalChannel, target, int(shard.Offset)), shard.CreateTimetick}
	}
	return j, nil
}

func (j *materializedViewJob) installBounds(m *meta.Meta) {
	bounds := make(map[string]uint64, len(j.cuts))
	for _, cut := range j.cuts {
		bounds[cut.channel] = cut.tick
	}
	m.MaterializedViews.Begin(j.target, bounds)
}

func (j *materializedViewJob) releaseRefs() {
	for v, ref := range j.refs {
		ref.Deref()
		delete(j.refs, v)
	}
}

func (j *materializedViewJob) pin(ctx context.Context, manager qviews.DataViewRefProvider) error {
	for _, shard := range j.record.Shards {
		v := qviews.FromProtoDataVersion(shard.DataVersion)
		if j.refs[v] != nil {
			continue
		}
		ref, err := manager.Get(ctx, j.source, shard.DataVersion)
		if err != nil {
			j.releaseRefs()
			return err
		}
		if ref == nil {
			j.releaseRefs()
			return merr.WrapErrDataIntegrityMsg("missing DataVersion %s of source %d for materialized view %d", v.String(), j.source, j.target)
		}
		j.refs[v] = ref
	}
	return nil
}

func (s *Server) saveMaterializedViewRecord(ctx context.Context, record proto.Message) error {
	return s.catalog.Update(ctx, metastore.UpdateAction{Type: metastore.ActionUpdate, Entry: record})
}

// PrepareMaterializedViewBackfill runs under the Create DDL lock. The
// Broadcaster keeps its own pins until the callback returns successfully.
func (s *Server) PrepareMaterializedViewBackfill(ctx context.Context, info *etcdpb.MaterializedViewInfo, results map[string]*message.AppendResult) error {
	target := info.Meta.MaterializedViewId
	if s.materializedViewJobs.Contain(target) {
		return nil
	}
	// A crash after publication can replay AckAll. Keep its completion marker
	// for the lifetime of this target ID.
	saved, _, err := s.catalog.Get(ctx, metastore.MaterializedViewBackfillJobType, []string{strconv.FormatInt(target, 10)})
	if err != nil && !errors.Is(err, merr.ErrIoKeyNotFound) {
		return err
	}
	var record *datapb.MaterializedViewBackfillJob
	if saved != nil {
		// An uncertain Prepare write can outlive its response. Reuse the
		// original schema and cuts even if the source has since changed.
		record = saved.(*datapb.MaterializedViewBackfillJob)
		if record.State == datapb.MaterializedViewBackfillJob_Published {
			return nil
		}
	} else if record, err = s.materializedViewJobRecord(info, results); err != nil {
		return err
	}
	j, err := newMaterializedViewJob(record)
	if err != nil {
		return err
	}
	if err = j.pin(ctx, s.dataViewManager); err != nil {
		return err
	}
	if saved == nil {
		if err = s.saveMaterializedViewRecord(ctx, record); err != nil {
			j.releaseRefs()
			return err
		}
	}
	j.installBounds(s.meta)
	s.materializedViewJobs.Insert(target, j)
	return nil
}

func (s *Server) materializedViewJobRecord(info *etcdpb.MaterializedViewInfo, results map[string]*message.AppendResult) (*datapb.MaterializedViewBackfillJob, error) {
	target := info.Meta.MaterializedViewId
	source := info.Meta.SourceBinding.SourceCollectionId
	coll := s.meta.GetCollection(source)
	if !coll.IsCreated() || coll.Schema == nil {
		return nil, merr.WrapErrServiceNotReadyMsg("source collection %d is not ready", source)
	}
	record := &datapb.MaterializedViewBackfillJob{
		TargetId:         target,
		MaterializedView: proto.CloneOf(info),
		SourceSchema:     proto.CloneOf(coll.Schema),
	}
	if len(coll.Properties) > 0 {
		record.SourceSchema.Properties = common.CloneKeyValuePairs(coll.Properties)
	}
	for _, shard := range info.Meta.Shards {
		ch := funcutil.GetVirtualChannel(shard.PhysicalChannel, source, int(shard.Offset))
		r := results[ch]
		ack := &datapb.MaterializedViewBackfillShard{}
		if r == nil || r.TimeTick != shard.CreateTimetick || r.AckOnceMeta == nil ||
			r.AckOnceMeta.UnmarshalTo(ack) != nil || !proto.Equal(ack.DataVersion, r.AckDataVersion) {
			return nil, merr.WrapErrDataIntegrityMsg("missing materialized view ACK for %s", ch)
		}
		record.Shards = append(record.Shards, ack)
	}
	return record, nil
}

// StartMaterializedViewBackfill runs after the target catalog and DataView
// exist. No worker availability or query load is required to ACK creation.
func (s *Server) StartMaterializedViewBackfill(ctx context.Context, target int64) error {
	j, ok := s.materializedViewJobs.Get(target)
	if !ok {
		return nil // already published
	}
	j.mu.Lock()
	if j.record.State == datapb.MaterializedViewBackfillJob_Prepared {
		record := proto.CloneOf(j.record)
		record.State = datapb.MaterializedViewBackfillJob_Running
		if err := s.saveMaterializedViewRecord(ctx, record); err != nil {
			j.mu.Unlock()
			return err
		}
		j.record = record
	}
	j.mu.Unlock()
	j.start(s)
	return nil
}

func (s *Server) MaterializedViewPending(target int64) bool {
	// A canceled job continues to reject loads until the catalog drop.
	return s.materializedViewJobs.Contain(target) || s.meta.MaterializedViews.Pending(target)
}

func (s *Server) WaitMaterializedViewBackfill(ctx context.Context, target int64) error {
	j, ok := s.materializedViewJobs.Get(target)
	if !ok {
		// Published and legacy targets have no active job.
		if !s.meta.GetCollection(target).IsCreated() {
			return merr.WrapErrCollectionNotFound(target)
		}
		return nil
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-s.ctx.Done():
		return s.ctx.Err()
	case <-j.done:
		return j.err
	}
}

type recoveredMaterializedViews map[int64]*materializedViewJob

func (jobs recoveredMaterializedViews) restoreRefs(ctx context.Context, provider qviews.DataViewRefProvider) error {
	for _, j := range jobs {
		j.releaseRefs() // a previous manager recovery attempt may have failed
		if err := j.pin(ctx, provider); err != nil {
			return err
		}
	}
	return nil
}

// Restore output gates before the first SegmentMeta projection. Legacy
// descriptors may belong to a durable shard ACK whose AckAll has yet to run.
func recoverMaterializedViewJobs(ctx context.Context, m *meta.Meta) (recoveredMaterializedViews, error) {
	jobs := make(recoveredMaterializedViews)
	published, cleanup := make(map[int64]bool), make(map[int64]bool)
	for _, typ := range []*metastore.ModelType{
		metastore.MaterializedViewBackfillJobType,
		metastore.MaterializedViewBackfillInputType,
		metastore.MaterializedViewBackfillUnitType,
	} {
		opts := metastore.ListOptions{Limit: 128}
		for {
			page, err := m.Catalog.List(ctx, typ, nil, opts)
			if err != nil {
				return nil, err
			}
			for _, entry := range page.Values {
				id := entry.(interface{ GetTargetId() int64 }).GetTargetId()
				if published[id] {
					cleanup[id] = true
					continue
				}
				switch v := entry.(type) {
				case *datapb.MaterializedViewBackfillJob:
					if v.State == datapb.MaterializedViewBackfillJob_Published {
						published[id] = true
						continue
					}
					j, err := newMaterializedViewJob(v)
					if err != nil {
						return nil, err
					}
					j.installBounds(m)
					jobs[id] = j
				case *datapb.MaterializedViewBackfillInput:
					m.MaterializedViews.Hold(id, v.Base.GetSegmentID())
				case *datapb.MaterializedViewBackfillUnit:
					if err := jobs.restoreUnit(ctx, m, v); err != nil {
						return nil, err
					}
				}
			}
			if page.Next == "" {
				break
			}
			opts.After, opts.Revision = page.Next, page.Revision
		}
	}
	for id := range cleanup {
		if err := m.Catalog.Update(ctx, metastore.DropMaterializedViewBackfillRecords(id)...); err != nil {
			return nil, err
		}
	}
	return jobs, nil
}

func (jobs recoveredMaterializedViews) restoreUnit(ctx context.Context, m *meta.Meta, unit *datapb.MaterializedViewBackfillUnit) error {
	j := jobs[unit.TargetId]
	if j == nil || unit.PlanId <= 0 || unit.SegmentId != unit.PlanId+1 || unit.BaseId <= 0 || (!unit.Completed && unit.NodeId <= 0) {
		return merr.WrapErrDataIntegrityMsg("invalid backfill assignment for materialized view %d", unit.TargetId)
	}
	j.units[unit.BaseId] = unit
	m.MaterializedViews.Hold(j.target, unit.SegmentId)
	// Publication writes segment records before its final DataView txn.
	// Hide any interrupted batch until the durable marker commits.
	if seg := m.GetSegment(ctx, unit.SegmentId); seg != nil && meta.IsFlush(seg) {
		if seg.GetCollectionID() != j.target {
			return merr.WrapErrDataIntegrityMsg("foreign backfill segment %d", unit.SegmentId)
		}
		hidden := seg.Clone()
		hidden.IsImporting, hidden.IsInvisible = true, true
		m.Segments.SetSegment(unit.SegmentId, hidden)
	}
	return nil
}

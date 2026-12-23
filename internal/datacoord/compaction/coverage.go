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

package compaction

import (
	"context"
	"crypto/sha256"
	"slices"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/compaction/coverage"
	ctask "github.com/milvus-io/milvus/internal/datacoord/compaction/task"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func coverageEnabled() bool {
	cfg := &paramtable.Get().DataCoordCfg
	mode := cfg.NonExclusiveMode.GetValue()
	return (mode == "exclusive" || mode == "enabled") && cfg.SegmentChangeEnabled.GetAsBool()
}

func needsCoverage(job *datapb.CompactionTask, tasks *ctask.CompactionTaskMeta) bool {
	switch job.GetType() {
	case datapb.CompactionType_MixCompaction, datapb.CompactionType_Level0DeleteCompaction:
		return paramtable.Get().DataCoordCfg.NonExclusiveMode.GetValue() != "disabled" || tasks.HasReservations(job.GetChannel())
	}
	return false
}

type coverageSnapshot struct {
	materialized, frontier uint64
	files                  []coverage.File
	bases                  map[int64]map[int64]uint64 // partition -> selected segment -> cursor
}

func (c *Inspector) captureCoverage(ctx context.Context, collection int64, ch string) (*coverageSnapshot, error) {
	m, ok := c.meta.(*meta.Meta)
	if !ok || m.StreamingNodeCatalog == nil || m.DataViewManager == nil || c.compactionTaskMeta == nil || c.compactionTaskMeta.HasLegacyWriter(ch) {
		return nil, merr.WrapErrServiceNotReadyMsg("waiting for coverage metadata and legacy writers to drain")
	}
	// M must be observed before enumerating L0. It certifies registration,
	// including files held by another task which policy selection omits.
	base, err := m.StreamingNodeCatalog.GetVChannelBase(ctx, funcutil.ToPhysicalChannel(ch), ch)
	if err != nil {
		return nil, err
	}
	if base.GetTransformMaterializedTimeTick() == 0 || base.GetState() == streamingpb.VChannelState_VCHANNEL_STATE_DROPPED {
		return nil, merr.WrapErrServiceNotReadyMsg("missing materialization proof for %s", ch)
	}
	ref, err := m.DataViewManager.Latest(ctx, collection)
	if err != nil {
		return nil, err
	}
	if ref == nil {
		return nil, merr.WrapErrServiceNotReadyMsg("missing view for %s", ch)
	}
	defer ref.Deref()
	snap := &coverageSnapshot{materialized: base.GetTransformMaterializedTimeTick(), bases: make(map[int64]map[int64]uint64)}
	for _, shard := range ref.DataView().GetShards() {
		if shard.GetVchannel() != ch {
			continue
		}
		snap.frontier = shard.ReplayStart()
		for _, p := range shard.GetPartitions() {
			ids, starts := p.GetSegmentIds(), p.GetSegmentTransformStartAfterTimeticks()
			if len(ids) != len(starts) {
				return nil, merr.WrapErrDataIntegrityMsg("unaligned base coverage for %s", ch)
			}
			cursors := make(map[int64]uint64, len(ids))
			for i, id := range ids {
				s := m.GetHealthySegment(ctx, id)
				if s == nil || s.GetLevel() == datapb.SegmentLevel_L0 || s.GetIsImporting() || s.GetIsInvisible() || !meta.IsFlushed(s) || s.GetCollectionID() != collection || s.GetPartitionID() != p.GetPartitionId() || s.GetInsertChannel() != ch || starts[i] == 0 || starts[i] < snap.frontier || starts[i] != s.GetTransformStartAfterTimetick() {
					return nil, merr.WrapErrCompactionPlanConflict("base changed since projection")
				}
				cursors[id] = starts[i]
			}
			snap.bases[p.GetPartitionId()] = cursors
		}
	}
	if snap.frontier == 0 {
		return nil, merr.WrapErrServiceNotReadyMsg("missing replay frontier for %s", ch)
	}
	for _, s := range m.SelectSegments(ctx, meta.WithCollection(collection), meta.WithChannel(ch), meta.SegmentFilterFunc(func(s *meta.SegmentInfo) bool {
		return meta.IsSegmentHealthy(s) && s.GetLevel() == datapb.SegmentLevel_L0
	})) {
		f := coverage.File{ID: s.GetID(), Partition: s.GetPartitionID(), First: meta.SegmentEffectiveTs(s.SegmentInfo), Last: meta.SegmentEffectiveDmlTs(s.SegmentInfo)}
		if !meta.IsFlushed(s) || s.GetIsImporting() || s.GetIsInvisible() || f.First == 0 || f.Last < f.First || (s.GetManifestPath() == "" && len(s.GetDeltalogs()) == 0) {
			return nil, merr.WrapErrServiceNotReadyMsg("unknown L0 coverage for %d", s.GetID())
		}
		snap.files = append(snap.files, f)
	}
	return snap, nil
}

func minStart(starts map[int64]uint64) uint64 {
	var b uint64
	for _, v := range starts {
		if v == 0 {
			return 0
		}
		if b == 0 || v < b {
			b = v
		}
	}
	return b
}

func (s *coverageSnapshot) window(partition int64, after uint64) (coverage.Window, bool) {
	return coverage.Select(after, s.materialized, s.materialized, partition, common.AllPartitionsID, s.files)
}

// A wildcard trigger can feed several partitions. Scan one partition per
// attempt so partition-local files cannot leak to targets in another.
func (s *coverageSnapshot) freeze(job *datapb.CompactionTask) error {
	mix := job.GetType() == datapb.CompactionType_MixCompaction
	for partition, bases := range s.bases {
		if partition != job.GetPartitionID() && (mix || job.GetPartitionID() != common.AllPartitionsID) {
			continue
		}
		starts := make(map[int64]uint64)
		if mix {
			for _, id := range job.GetInputSegments() {
				starts[id] = bases[id]
			}
			if len(starts) != len(job.GetInputSegments()) {
				break
			}
		} else {
			for id, start := range bases {
				if start < s.materialized {
					starts[id] = start
				}
			}
		}
		w, ok := s.window(partition, minStart(starts))
		if !ok || (!mix && len(w.IDs) == 0) {
			continue
		}
		slices.Sort(w.IDs)
		if !mix {
			job.InputSegments = slices.Clone(w.IDs)
			job.PartitionID = partition
		}
		job.Coverage = &datapb.CompactionCoverage{AllowOverlap: overlapEnabled(), Starts: starts, Through: w.Through, L0Ids: w.IDs}
		raw, err := proto.MarshalOptions{Deterministic: true}.Marshal(job)
		if err != nil {
			return merr.Wrap(err, "encode compaction coverage")
		}
		digest := sha256.Sum256(raw)
		job.Coverage.Token = digest[:]
		return nil
	}
	return merr.WrapErrCompactionPlanConflict("no complete delete interval for compaction")
}

func (c *Inspector) planCoverage(ctx context.Context, task *datapb.CompactionTask) (*datapb.CompactionTask, error) {
	if !coverageEnabled() {
		return nil, merr.WrapErrServiceNotReadyMsg("coverage disabled or draining")
	}
	snap, err := c.captureCoverage(ctx, task.GetCollectionID(), task.GetChannel())
	if err != nil {
		return nil, err
	}
	job := proto.Clone(task).(*datapb.CompactionTask)
	if err := snap.freeze(job); err != nil {
		return nil, err
	}
	if job.GetType() == datapb.CompactionType_Level0DeleteCompaction {
		job.TotalRows = 0
		for _, id := range job.GetInputSegments() {
			f := c.meta.GetHealthySegment(ctx, id)
			if f == nil {
				return nil, merr.WrapErrSegmentNotFound(id)
			}
			job.TotalRows += f.GetNumOfRows()
		}
	}
	return job, nil
}

func (c *Inspector) saveWithReservation(ctx context.Context, job *datapb.CompactionTask) error {
	save := func() error { return c.compactionTaskMeta.SaveCompactionTask(ctx, job) }
	if job.GetCoverage() == nil || job.GetType() != datapb.CompactionType_MixCompaction {
		return save()
	}
	m, ok := c.meta.(*meta.Meta)
	if !ok {
		return merr.WrapErrServiceNotReadyMsg("missing compaction view manager")
	}
	return dataview.ReserveRewrite(m.DataViewManager, job.GetCollectionID(), job.GetChannel(), minStart(job.GetCoverage().GetStarts()), save)
}

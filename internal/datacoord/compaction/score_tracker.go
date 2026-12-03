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
	"math"
	"sync"
	"time"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/compaction/policy"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	globalTask "github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/datacoord/taskresource"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type scoreCacheEntry struct {
	scoreVer  int64
	ratioBits uint64
	score     float64
	done      bool
	prevScore float64
	hasPrev   bool
	inflight  bool
	probeGen  uint64
	doneCh    chan struct{}
}

// ClusterScoreTracker caches segment-level assignment quality sample scores
// purely in memory (O(1) per segmentID) and schedules ephemeral single-segment
// StatsSubJob_ClusterScore probes through DataCoord's GlobalScheduler.
// Segments assigned at or above the group's effective score version resolve to
// score=1.0 with zero RPCs, and background refreshes preserve prior scores
// while in flight so degraded groups are never starved by continuous drift.
type ClusterScoreTracker struct {
	alloc     allocator.Allocator
	mt        *meta.Meta
	handler   meta.Handler
	scheduler globalTask.GlobalScheduler

	mu        sync.Mutex
	cache     map[int64]*scoreCacheEntry
	lastSweep time.Time
}

var _ policy.ScoreTracker = (*ClusterScoreTracker)(nil)

func NewClusterScoreTracker(alloc allocator.Allocator, mt *meta.Meta, handler meta.Handler, scheduler globalTask.GlobalScheduler) *ClusterScoreTracker {
	return &ClusterScoreTracker{
		alloc:     alloc,
		mt:        mt,
		handler:   handler,
		scheduler: scheduler,
		cache:     make(map[int64]*scoreCacheEntry),
	}
}

func (t *ClusterScoreTracker) SegmentScore(ctx context.Context, seg *meta.SegmentInfo, ref *clusteringpb.ClusterSnapshotRef, md *clusteringpb.ClusterStatsSnapshot, sampleRatio float64) (float64, bool) {
	if seg == nil || seg.GetNumOfRows() <= 0 {
		return 1.0, true
	}
	targetVer := clusterutil.EffectiveGroupScoreVersion(md, seg.GetClusterGroupId())
	if targetVer <= 0 || targetVer > ref.GetVersion() {
		targetVer = ref.GetVersion()
	}
	if seg.GetClusterSnapshotVersion() >= targetVer && targetVer > 0 {
		return 1.0, true
	}
	if !(sampleRatio > 0 && sampleRatio <= 1) {
		return 0, false
	}
	segID := seg.GetID()
	ratioBits := math.Float64bits(sampleRatio)

	t.mu.Lock()
	if len(t.cache) > 64 && time.Since(t.lastSweep) > 30*time.Second {
		t.sweepRetiredLocked(ctx)
	}
	entry := t.cache[segID]
	if entry != nil {
		if entry.scoreVer == targetVer && entry.ratioBits == ratioBits {
			if entry.done {
				score := entry.score
				t.mu.Unlock()
				return score, true
			}
			if entry.inflight {
				prev, hasPrev := entry.prevScore, entry.hasPrev
				t.mu.Unlock()
				if hasPrev {
					return prev, true
				}
				return 0, false
			}
		} else if entry.inflight {
			prev, hasPrev := entry.prevScore, entry.hasPrev
			t.mu.Unlock()
			if hasPrev {
				return prev, true
			}
			return 0, false
		}
	}
	if t.scheduler == nil || t.alloc == nil || t.mt == nil {
		var prev float64
		var hasPrev bool
		if entry != nil && entry.hasPrev {
			prev, hasPrev = entry.prevScore, true
		}
		t.mu.Unlock()
		if hasPrev {
			return prev, true
		}
		return 0, false
	}

	var prevScore float64
	var hasPrev bool
	var nextGen uint64 = 1
	if entry != nil {
		nextGen = entry.probeGen + 1
		if entry.done {
			prevScore, hasPrev = entry.score, true
		} else if entry.hasPrev {
			prevScore, hasPrev = entry.prevScore, true
		}
	}
	t.cache[segID] = &scoreCacheEntry{
		scoreVer:  targetVer,
		ratioBits: ratioBits,
		prevScore: prevScore,
		hasPrev:   hasPrev,
		inflight:  true,
		probeGen:  nextGen,
		doneCh:    make(chan struct{}),
	}
	t.mu.Unlock()

	taskID, err := t.alloc.AllocID(ctx)
	if err != nil {
		t.clearInflight(segID, nextGen)
		if hasPrev {
			return prevScore, true
		}
		return 0, false
	}
	probe := &scoreProbeTask{
		tracker:        t,
		segmentID:      segID,
		probeGen:       nextGen,
		scoreVer:       targetVer,
		taskID:         taskID,
		snapshot:       proto.Clone(ref).(*clusteringpb.ClusterSnapshotRef),
		centroidsBytes: md.GetCentroidsFileSize(),
		sampleRatio:    sampleRatio,
		state:          indexpb.JobState_JobStateInit,
		times:          taskcommon.NewTimes(),
	}
	t.scheduler.Enqueue(probe)
	if hasPrev {
		return prevScore, true
	}
	return 0, false
}

// WaitPending blocks until currently in-flight score probe tasks complete or
// the bounded timeout/context expires.
func (t *ClusterScoreTracker) WaitPending(ctx context.Context, timeout time.Duration) {
	t.WaitPendingForSegments(ctx, nil, timeout)
}

// WaitPendingForSegments blocks until in-flight score probes for segmentIDs (or
// all segments when segmentIDs is nil) complete or timeout expires.
func (t *ClusterScoreTracker) WaitPendingForSegments(ctx context.Context, segmentIDs map[int64]struct{}, timeout time.Duration) {
	if t == nil || timeout <= 0 {
		return
	}
	t.mu.Lock()
	var waiters []<-chan struct{}
	if segmentIDs != nil {
		for segID := range segmentIDs {
			if entry := t.cache[segID]; entry != nil && entry.inflight && entry.doneCh != nil {
				waiters = append(waiters, entry.doneCh)
			}
		}
	} else {
		for _, entry := range t.cache {
			if entry.inflight && entry.doneCh != nil {
				waiters = append(waiters, entry.doneCh)
			}
		}
	}
	t.mu.Unlock()
	if len(waiters) == 0 {
		return
	}
	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	for _, ch := range waiters {
		select {
		case <-ch:
		case <-waitCtx.Done():
			return
		}
	}
}

func (t *ClusterScoreTracker) recordScore(segmentID int64, probeGen uint64, scoreVer int64, score float64) {
	t.mu.Lock()
	entry := t.cache[segmentID]
	if entry == nil || entry.probeGen != probeGen {
		t.mu.Unlock()
		return
	}
	if entry.doneCh != nil && entry.inflight {
		close(entry.doneCh)
	}
	entry.score = score
	entry.done = true
	entry.prevScore = score
	entry.hasPrev = true
	entry.inflight = false
	entry.doneCh = nil
	t.mu.Unlock()
	mlog.Info(context.Background(), "cluster segment score sampled",
		mlog.Int64("segmentID", segmentID),
		mlog.Int64("scoreVersion", scoreVer),
		mlog.Float64("score", score))
}

func (t *ClusterScoreTracker) clearInflight(segmentID int64, probeGen uint64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	entry := t.cache[segmentID]
	if entry == nil || entry.probeGen != probeGen || entry.done {
		return
	}
	if entry.doneCh != nil && entry.inflight {
		close(entry.doneCh)
	}
	if entry.hasPrev {
		entry.inflight = false
		entry.doneCh = nil
		return
	}
	delete(t.cache, segmentID)
}

func (t *ClusterScoreTracker) sweepRetiredLocked(ctx context.Context) {
	t.lastSweep = time.Now()
	if t.mt == nil {
		return
	}
	for segID, entry := range t.cache {
		if entry.inflight {
			continue
		}
		if t.mt.GetHealthySegment(ctx, segID) == nil {
			delete(t.cache, segID)
		}
	}
}

const maxScoreProbeAttempts = 3

type scoreProbeTask struct {
	tracker        *ClusterScoreTracker
	segmentID      int64
	probeGen       uint64
	scoreVer       int64
	taskID         int64
	snapshot       *clusteringpb.ClusterSnapshotRef
	centroidsBytes int64
	sampleRatio    float64

	mu       sync.Mutex
	state    indexpb.JobState
	version  int64
	attempts int
	nodeID   int64
	times    *taskcommon.Times
}

var _ globalTask.Task = (*scoreProbeTask)(nil)

func (p *scoreProbeTask) GetTaskID() int64             { return p.taskID }
func (p *scoreProbeTask) GetTaskType() taskcommon.Type { return taskcommon.Stats }
func (p *scoreProbeTask) GetTaskSlot() int64 {
	return max(Params.DataCoordCfg.StatsTaskSlotUsage.GetAsInt64(), 1)
}

func (p *scoreProbeTask) GetTaskState() taskcommon.State {
	p.mu.Lock()
	defer p.mu.Unlock()
	return taskcommon.State(p.state)
}

func (p *scoreProbeTask) GetTaskVersion() int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.version
}

func (p *scoreProbeTask) SetTaskTime(timeType taskcommon.TimeType, ts time.Time) {
	p.times.SetTaskTime(timeType, ts)
}

func (p *scoreProbeTask) GetTaskTime(timeType taskcommon.TimeType) time.Time {
	return timeType.GetTaskTime(p.times)
}

func (p *scoreProbeTask) GetTaskResource() taskcommon.Resource {
	seg := p.tracker.mt.GetHealthySegment(context.TODO(), p.segmentID)
	if seg == nil {
		return taskresource.Default()
	}
	var schema = (*meta.CollectionInfo)(nil)
	if coll := p.tracker.mt.GetCollection(seg.GetCollectionID()); coll != nil {
		schema = coll
	}
	var fieldSize int64
	if schema != nil && schema.Schema != nil {
		fieldSize = taskresource.EstimateFieldSize(seg, schema.Schema, p.snapshot.GetScope().GetFieldId())
	} else {
		fieldSize = taskresource.EstimateSegmentSize(seg, nil)
	}
	sampledBytes := int64(math.Ceil(float64(max(fieldSize, 0))*p.sampleRatio)) + max(p.centroidsBytes, 0)
	return taskresource.Stats(sampledBytes)
}

func (p *scoreProbeTask) failOrRetry(reason string) {
	p.mu.Lock()
	exhausted := p.attempts >= maxScoreProbeAttempts
	p.mu.Unlock()
	if exhausted {
		mlog.Warn(context.TODO(), "cluster score probe exhausted retry budget", mlog.FieldTaskID(p.taskID), mlog.FieldSegmentID(p.segmentID), mlog.String("reason", reason))
		p.tracker.clearInflight(p.segmentID, p.probeGen)
		p.setState(indexpb.JobState_JobStateFailed)
		return
	}
	p.setState(indexpb.JobState_JobStateInit)
}

func (p *scoreProbeTask) setState(state indexpb.JobState) {
	p.mu.Lock()
	p.state = state
	p.mu.Unlock()
}

func (p *scoreProbeTask) CreateTaskOnWorker(nodeID int64, cluster session.Cluster, resource taskcommon.Resource) {
	ctx, cancel := context.WithTimeout(context.Background(), Params.DataCoordCfg.RequestTimeoutSeconds.GetAsDuration(time.Second))
	defer cancel()

	p.mu.Lock()
	p.version++
	p.attempts++
	p.nodeID = nodeID
	ver := p.version
	p.mu.Unlock()

	seg := p.tracker.mt.GetHealthySegment(ctx, p.segmentID)
	if seg == nil || seg.GetNumOfRows() <= 0 || seg.GetClusterGroupId() <= 0 {
		p.tracker.clearInflight(p.segmentID, p.probeGen)
		p.setState(indexpb.JobState_JobStateNone)
		return
	}
	coll := p.tracker.mt.GetCollection(seg.GetCollectionID())
	if (coll == nil || coll.Schema == nil) && p.tracker.handler != nil {
		var err error
		coll, err = p.tracker.handler.GetCollection(ctx, seg.GetCollectionID())
		if err != nil {
			mlog.Warn(ctx, "failed to load collection schema for cluster score probe", mlog.FieldSegmentID(p.segmentID), mlog.Err(err))
			p.failOrRetry(err.Error())
			return
		}
	}
	if coll == nil || coll.Schema == nil {
		p.tracker.clearInflight(p.segmentID, p.probeGen)
		p.setState(indexpb.JobState_JobStateNone)
		return
	}

	req := &workerpb.CreateStatsRequest{
		ClusterID:        Params.CommonCfg.ClusterPrefix.GetValue(),
		TaskID:           p.taskID,
		CollectionID:     seg.GetCollectionID(),
		PartitionID:      seg.GetPartitionID(),
		InsertChannel:    seg.GetInsertChannel(),
		SegmentID:        seg.GetID(),
		InsertLogs:       seg.GetBinlogs(),
		DeltaLogs:        seg.GetDeltalogs(),
		StorageConfig:    meta.CreateStorageConfig(),
		Schema:           coll.Schema,
		SubJobType:       indexpb.StatsSubJob_ClusterScore,
		StartLogID:       0,
		EndLogID:         0,
		NumRows:          seg.GetNumOfRows(),
		StorageVersion:   seg.GetStorageVersion(),
		TaskVersion:      ver,
		TaskSlot:         p.GetTaskSlot(),
		ManifestPath:     seg.GetManifestPath(),
		ClusterSnapshot:  p.snapshot,
		ClusterGroupId:   seg.GetClusterGroupId(),
		ClusterStatsLogs: seg.GetClusterStatsLogs(),
		ScoreSampleRatio: p.sampleRatio,
	}
	if err := meta.WrapPluginContext(seg.GetCollectionID(), coll.Schema.GetProperties(), req); err != nil {
		mlog.Warn(ctx, "failed to wrap plugin context for cluster score probe", mlog.Err(err))
		p.failOrRetry(err.Error())
		return
	}
	if err := cluster.CreateStats(nodeID, req, resource); err != nil {
		if errors.Is(err, merr.ErrTaskDuplicate) {
			p.setState(indexpb.JobState_JobStateInProgress)
			return
		}
		mlog.Warn(ctx, "failed to create cluster score probe on worker", mlog.FieldTaskID(p.taskID), mlog.FieldSegmentID(p.segmentID), mlog.Err(err))
		p.failOrRetry(err.Error())
		return
	}
	p.setState(indexpb.JobState_JobStateInProgress)
}

func (p *scoreProbeTask) QueryTaskOnWorker(cluster session.Cluster) {
	ctx := context.TODO()
	p.mu.Lock()
	nodeID := p.nodeID
	p.mu.Unlock()

	if p.tracker.mt.GetHealthySegment(ctx, p.segmentID) == nil {
		p.DropTaskOnWorker(cluster)
		p.tracker.clearInflight(p.segmentID, p.probeGen)
		p.setState(indexpb.JobState_JobStateNone)
		return
	}
	resp, err := cluster.QueryStats(nodeID, &workerpb.QueryJobsRequest{
		ClusterID: Params.CommonCfg.ClusterPrefix.GetValue(),
		TaskIDs:   []int64{p.taskID},
	})
	if err != nil {
		p.DropTaskOnWorker(cluster)
		p.failOrRetry(err.Error())
		return
	}
	for _, res := range resp.GetResults() {
		if res.GetTaskID() != p.taskID {
			continue
		}
		switch res.GetState() {
		case indexpb.JobState_JobStateFinished:
			if res.GetScoreSampleRows() <= 0 || res.GetScoreHits() < 0 || res.GetScoreHits() > res.GetScoreSampleRows() {
				mlog.Warn(ctx, "cluster score probe returned invalid sample counts", mlog.FieldTaskID(p.taskID), mlog.FieldSegmentID(p.segmentID), mlog.Int64("sampleRows", res.GetScoreSampleRows()), mlog.Int64("hits", res.GetScoreHits()))
				p.tracker.clearInflight(p.segmentID, p.probeGen)
				p.DropTaskOnWorker(cluster)
				p.setState(indexpb.JobState_JobStateFailed)
				return
			}
			score := float64(res.GetScoreHits()) / float64(res.GetScoreSampleRows())
			p.tracker.recordScore(p.segmentID, p.probeGen, p.scoreVer, min(1.0, max(0.0, score)))
			p.DropTaskOnWorker(cluster)
			p.setState(indexpb.JobState_JobStateFinished)
			return
		case indexpb.JobState_JobStateFailed:
			p.DropTaskOnWorker(cluster)
			p.failOrRetry(res.GetFailReason())
			return
		case indexpb.JobState_JobStateNone:
			p.DropTaskOnWorker(cluster)
			p.failOrRetry("worker lost cluster score probe task")
			return
		}
	}
}

func (p *scoreProbeTask) DropTaskOnWorker(cluster session.Cluster) {
	p.mu.Lock()
	nodeID := p.nodeID
	p.mu.Unlock()
	if nodeID <= 0 {
		return
	}
	if err := cluster.DropStats(nodeID, p.taskID); err != nil && !errors.Is(err, merr.ErrNodeNotFound) {
		mlog.Warn(context.TODO(), "failed to drop finished cluster score probe on worker", mlog.FieldTaskID(p.taskID), mlog.Err(err))
	}
}

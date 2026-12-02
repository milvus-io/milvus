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

type npaCacheKey struct {
	segmentID     int64
	centroidsFile string
	ratioBits     uint64
}

type npaCacheEntry struct {
	score    float64
	done     bool
	inflight bool
	doneCh   chan struct{}
}

// ClusterNPATracker caches segment-level NPA sample scores purely in memory and
// schedules ephemeral single-segment StatsSubJob_ClusterNPA probes through
// DataCoord's GlobalScheduler. Segments assigned against the current centroids
// (ClusterSnapshotVersion >= centroid origin version) resolve to NPA=1.0 with
// zero RPCs, and count-only partial manifest updates preserve cached entries.
type ClusterNPATracker struct {
	alloc     allocator.Allocator
	mt        *meta.Meta
	handler   meta.Handler
	scheduler globalTask.GlobalScheduler

	mu        sync.Mutex
	cache     map[npaCacheKey]*npaCacheEntry
	lastSweep time.Time
}

var _ policy.NPATracker = (*ClusterNPATracker)(nil)

func NewClusterNPATracker(alloc allocator.Allocator, mt *meta.Meta, handler meta.Handler, scheduler globalTask.GlobalScheduler) *ClusterNPATracker {
	return &ClusterNPATracker{
		alloc:     alloc,
		mt:        mt,
		handler:   handler,
		scheduler: scheduler,
		cache:     make(map[npaCacheKey]*npaCacheEntry),
	}
}

func (t *ClusterNPATracker) SegmentNPA(ctx context.Context, seg *meta.SegmentInfo, ref *clusteringpb.ClusterSnapshotRef, md *clusteringpb.ClusterStatsSnapshot, sampleRatio float64) (float64, bool) {
	if seg == nil || seg.GetNumOfRows() <= 0 {
		return 1.0, true
	}
	originVer := clusterutil.EffectiveCentroidsVersion(md)
	if originVer <= 0 || originVer > ref.GetVersion() {
		originVer = ref.GetVersion()
	}
	if seg.GetClusterSnapshotVersion() >= originVer && originVer > 0 {
		return 1.0, true
	}
	if !(sampleRatio > 0 && sampleRatio <= 1) {
		return 0, false
	}
	key := npaCacheKey{
		segmentID:     seg.GetID(),
		centroidsFile: md.GetCentroidsFile(),
		ratioBits:     math.Float64bits(sampleRatio),
	}
	t.mu.Lock()
	if len(t.cache) > 64 && time.Since(t.lastSweep) > 30*time.Second {
		t.sweepRetiredLocked(ctx)
	}
	// Evict completed entries for this segment from older centroid files or ratios.
	for k, e := range t.cache {
		if k.segmentID == key.segmentID && k != key && !e.inflight {
			delete(t.cache, k)
		}
	}
	if entry, ok := t.cache[key]; ok {
		score, done, inflight := entry.score, entry.done, entry.inflight
		t.mu.Unlock()
		if done {
			return score, true
		}
		if inflight {
			return 0, false
		}
		t.mu.Lock()
	}
	if t.scheduler == nil || t.alloc == nil || t.mt == nil {
		t.mu.Unlock()
		return 0, false
	}
	t.cache[key] = &npaCacheEntry{inflight: true, doneCh: make(chan struct{})}
	t.mu.Unlock()

	taskID, err := t.alloc.AllocID(ctx)
	if err != nil {
		t.clearInflight(key)
		return 0, false
	}
	probe := &npaProbeTask{
		tracker:        t,
		key:            key,
		taskID:         taskID,
		segmentID:      seg.GetID(),
		snapshot:       proto.Clone(ref).(*clusteringpb.ClusterSnapshotRef),
		centroidsBytes: md.GetCentroidsFileSize(),
		sampleRatio:    sampleRatio,
		state:          indexpb.JobState_JobStateInit,
		times:          taskcommon.NewTimes(),
	}
	t.scheduler.Enqueue(probe)
	return 0, false
}

// WaitPending blocks until currently in-flight NPA probe tasks complete or the
// bounded timeout/context expires.
func (t *ClusterNPATracker) WaitPending(ctx context.Context, timeout time.Duration) {
	t.WaitPendingForSegments(ctx, nil, timeout)
}

// WaitPendingForSegments blocks until in-flight NPA probes for segmentIDs (or all
// segments when segmentIDs is nil) complete or timeout expires.
func (t *ClusterNPATracker) WaitPendingForSegments(ctx context.Context, segmentIDs map[int64]struct{}, timeout time.Duration) {
	if t == nil || timeout <= 0 {
		return
	}
	t.mu.Lock()
	var waiters []<-chan struct{}
	for k, entry := range t.cache {
		if segmentIDs != nil {
			if _, ok := segmentIDs[k.segmentID]; !ok {
				continue
			}
		}
		if entry.inflight && entry.doneCh != nil {
			waiters = append(waiters, entry.doneCh)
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

func (t *ClusterNPATracker) recordScore(key npaCacheKey, score float64) {
	t.mu.Lock()
	if prev, ok := t.cache[key]; ok && prev.doneCh != nil && !prev.done {
		close(prev.doneCh)
	}
	t.cache[key] = &npaCacheEntry{score: score, done: true}
	t.mu.Unlock()
	mlog.Info(context.Background(), "cluster segment NPA sampled",
		mlog.Int64("segmentID", key.segmentID),
		mlog.String("centroidsFile", key.centroidsFile),
		mlog.Float64("score", score))
}

func (t *ClusterNPATracker) clearInflight(key npaCacheKey) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if entry, ok := t.cache[key]; ok && !entry.done {
		if entry.doneCh != nil {
			close(entry.doneCh)
		}
		delete(t.cache, key)
	}
}

func (t *ClusterNPATracker) sweepRetiredLocked(ctx context.Context) {
	t.lastSweep = time.Now()
	if t.mt == nil {
		return
	}
	for k, entry := range t.cache {
		if entry.inflight {
			continue
		}
		if t.mt.GetHealthySegment(ctx, k.segmentID) == nil {
			delete(t.cache, k)
		}
	}
}

const maxNPAProbeAttempts = 3

type npaProbeTask struct {
	tracker        *ClusterNPATracker
	key            npaCacheKey
	taskID         int64
	segmentID      int64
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

var _ globalTask.Task = (*npaProbeTask)(nil)

func (p *npaProbeTask) GetTaskID() int64             { return p.taskID }
func (p *npaProbeTask) GetTaskType() taskcommon.Type { return taskcommon.Stats }
func (p *npaProbeTask) GetTaskSlot() int64 {
	return max(Params.DataCoordCfg.StatsTaskSlotUsage.GetAsInt64(), 1)
}

func (p *npaProbeTask) GetTaskState() taskcommon.State {
	p.mu.Lock()
	defer p.mu.Unlock()
	return taskcommon.State(p.state)
}

func (p *npaProbeTask) GetTaskVersion() int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.version
}

func (p *npaProbeTask) SetTaskTime(timeType taskcommon.TimeType, ts time.Time) {
	p.times.SetTaskTime(timeType, ts)
}

func (p *npaProbeTask) GetTaskTime(timeType taskcommon.TimeType) time.Time {
	return timeType.GetTaskTime(p.times)
}

func (p *npaProbeTask) GetTaskResource() taskcommon.Resource {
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

func (p *npaProbeTask) failOrRetry(reason string) {
	p.mu.Lock()
	exhausted := p.attempts >= maxNPAProbeAttempts
	p.mu.Unlock()
	if exhausted {
		mlog.Warn(context.TODO(), "NPA probe exhausted retry budget", mlog.FieldTaskID(p.taskID), mlog.FieldSegmentID(p.segmentID), mlog.String("reason", reason))
		p.tracker.clearInflight(p.key)
		p.setState(indexpb.JobState_JobStateFailed)
		return
	}
	p.setState(indexpb.JobState_JobStateInit)
}

func (p *npaProbeTask) setState(state indexpb.JobState) {
	p.mu.Lock()
	p.state = state
	p.mu.Unlock()
}

func (p *npaProbeTask) CreateTaskOnWorker(nodeID int64, cluster session.Cluster, resource taskcommon.Resource) {
	ctx, cancel := context.WithTimeout(context.Background(), Params.DataCoordCfg.RequestTimeoutSeconds.GetAsDuration(time.Second))
	defer cancel()

	seg := p.tracker.mt.GetHealthySegment(ctx, p.segmentID)
	if seg == nil || seg.GetNumOfRows() <= 0 || seg.GetClusterGroupId() <= 0 {
		p.tracker.clearInflight(p.key)
		p.setState(indexpb.JobState_JobStateNone)
		return
	}
	coll := p.tracker.mt.GetCollection(seg.GetCollectionID())
	if (coll == nil || coll.Schema == nil) && p.tracker.handler != nil {
		var err error
		coll, err = p.tracker.handler.GetCollection(ctx, seg.GetCollectionID())
		if err != nil {
			mlog.Warn(ctx, "failed to load collection schema for NPA probe", mlog.FieldSegmentID(p.segmentID), mlog.Err(err))
			return
		}
	}
	if coll == nil || coll.Schema == nil {
		p.tracker.clearInflight(p.key)
		p.setState(indexpb.JobState_JobStateNone)
		return
	}

	p.mu.Lock()
	p.version++
	p.attempts++
	p.nodeID = nodeID
	ver := p.version
	p.mu.Unlock()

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
		SubJobType:       indexpb.StatsSubJob_ClusterNPA,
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
		NpaSampleRatio:   p.sampleRatio,
	}
	if err := meta.WrapPluginContext(seg.GetCollectionID(), coll.Schema.GetProperties(), req); err != nil {
		mlog.Warn(ctx, "failed to wrap plugin context for NPA probe", mlog.Err(err))
		return
	}
	if err := cluster.CreateStats(nodeID, req, resource); err != nil {
		if errors.Is(err, merr.ErrTaskDuplicate) {
			p.setState(indexpb.JobState_JobStateInProgress)
			return
		}
		mlog.Warn(ctx, "failed to create NPA probe on worker", mlog.FieldTaskID(p.taskID), mlog.FieldSegmentID(p.segmentID), mlog.Err(err))
		p.failOrRetry(err.Error())
		return
	}
	p.setState(indexpb.JobState_JobStateInProgress)
}

func (p *npaProbeTask) QueryTaskOnWorker(cluster session.Cluster) {
	ctx := context.TODO()
	p.mu.Lock()
	nodeID := p.nodeID
	p.mu.Unlock()

	if p.tracker.mt.GetHealthySegment(ctx, p.segmentID) == nil {
		p.DropTaskOnWorker(cluster)
		p.tracker.clearInflight(p.key)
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
			if res.GetNpaSampleRows() <= 0 || res.GetNpaHits() < 0 || res.GetNpaHits() > res.GetNpaSampleRows() {
				mlog.Warn(ctx, "NPA probe returned invalid sample counts", mlog.FieldTaskID(p.taskID), mlog.FieldSegmentID(p.segmentID), mlog.Int64("sampleRows", res.GetNpaSampleRows()), mlog.Int64("hits", res.GetNpaHits()))
				p.tracker.clearInflight(p.key)
				p.DropTaskOnWorker(cluster)
				p.setState(indexpb.JobState_JobStateFailed)
				return
			}
			score := float64(res.GetNpaHits()) / float64(res.GetNpaSampleRows())
			p.tracker.recordScore(p.key, score)
			p.DropTaskOnWorker(cluster)
			p.setState(indexpb.JobState_JobStateFinished)
		case indexpb.JobState_JobStateFailed:
			mlog.Warn(ctx, "NPA probe failed on worker", mlog.FieldTaskID(p.taskID), mlog.FieldSegmentID(p.segmentID), mlog.String("reason", res.GetFailReason()))
			p.tracker.clearInflight(p.key)
			p.DropTaskOnWorker(cluster)
			p.setState(indexpb.JobState_JobStateFailed)
		case indexpb.JobState_JobStateRetry, indexpb.JobState_JobStateNone:
			p.DropTaskOnWorker(cluster)
			p.failOrRetry(res.GetFailReason())
		}
		return
	}
	p.failOrRetry("missing NPA probe result on worker")
}

func (p *npaProbeTask) DropTaskOnWorker(cluster session.Cluster) {
	p.mu.Lock()
	nodeID := p.nodeID
	p.mu.Unlock()
	if err := cluster.DropStats(nodeID, p.taskID); err != nil && !errors.Is(err, merr.ErrNodeNotFound) {
		mlog.Warn(context.TODO(), "failed to drop NPA probe on worker", mlog.FieldTaskID(p.taskID), mlog.Err(err))
	}
}

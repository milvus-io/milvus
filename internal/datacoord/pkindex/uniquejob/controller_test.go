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

package uniquejob

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	pkindexgc "github.com/milvus-io/milvus/internal/datacoord/pkindex/gc"
	"github.com/milvus-io/milvus/internal/datacoord/pkindex/manifest"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/pkindexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/replicateutil"
)

func init() {
	paramtable.Init()
}

// --- Test Fakes ---

type fakeAlloc struct {
	next atomic.Int64
}

func newFakeAlloc(start int64) *fakeAlloc {
	a := &fakeAlloc{}
	a.next.Store(start)
	return a
}

func (a *fakeAlloc) AllocID(_ context.Context) (int64, error) {
	return a.next.Add(1), nil
}

func (a *fakeAlloc) AllocN(_ context.Context, n int64) (int64, int64, error) {
	end := a.next.Add(n)
	return end - n + 1, end + 1, nil
}

type fakeDVRef struct {
	dv       *viewpb.DataViewOfCollection
	derefCnt *atomic.Int64
	active   *atomic.Int64
	once     sync.Once
}

func (r *fakeDVRef) DataView() *viewpb.DataViewOfCollection { return r.dv }
func (r *fakeDVRef) Version() *viewpb.DataVersion           { return r.dv.GetDataVersion() }
func (r *fakeDVRef) Stats(int64) (qviews.SegmentStats, bool) {
	return qviews.SegmentStats{}, false
}

func (r *fakeDVRef) Deref() {
	r.once.Do(func() {
		r.derefCnt.Add(1)
		r.active.Add(-1)
	})
}

type fakeDVMgr struct {
	dataview.Manager
	mu         sync.Mutex
	views      map[string]*viewpb.DataViewOfCollection // "<collID>:<streamingVer>:<compactVer>"
	getCalls   int
	activeRefs atomic.Int64
	derefCnt   atomic.Int64
}

func newFakeDVMgr() *fakeDVMgr {
	return &fakeDVMgr{
		views: make(map[string]*viewpb.DataViewOfCollection),
	}
}

func dvKey(collID int64, ver *viewpb.DataVersion) string {
	return fmt.Sprintf("%d:%d:%d", collID, ver.GetStreamingVersion(), ver.GetCompactVersion())
}

func (m *fakeDVMgr) Put(collID int64, dv *viewpb.DataViewOfCollection) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.views[dvKey(collID, dv.GetDataVersion())] = dv
}

func (m *fakeDVMgr) Get(_ context.Context, collID int64, ver *viewpb.DataVersion) (dataview.DataViewRef, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.getCalls++
	dv := m.views[dvKey(collID, ver)]
	if dv == nil {
		return nil, merr.WrapErrCollectionNotFound(collID)
	}
	m.activeRefs.Add(1)
	return &fakeDVRef{dv: dv, derefCnt: &m.derefCnt, active: &m.activeRefs}, nil
}

type fakeScheduler struct {
	mu      sync.Mutex
	tasks   map[int64]task.Task
	aborted []int64
}

func newFakeScheduler() *fakeScheduler {
	return &fakeScheduler{tasks: make(map[int64]task.Task)}
}

func (s *fakeScheduler) Enqueue(t task.Task) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.tasks[t.GetTaskID()]; !exists {
		s.tasks[t.GetTaskID()] = t
	}
}

func (s *fakeScheduler) RemoveTask(taskID int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.tasks, taskID)
}

func (s *fakeScheduler) AbortAndRemoveTask(taskID int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.aborted = append(s.aborted, taskID)
	delete(s.tasks, taskID)
}

func (s *fakeScheduler) Finalize(taskID int64, cleanup func()) {
	s.RemoveTask(taskID)
	cleanup()
}

func (s *fakeScheduler) GetPendingTaskCount(_ taskcommon.Type) int { return 0 }
func (s *fakeScheduler) Start()                                    {}
func (s *fakeScheduler) Stop()                                     {}

func (s *fakeScheduler) snapshotTasks() []task.Task {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]task.Task, 0, len(s.tasks))
	for _, t := range s.tasks {
		out = append(out, t)
	}
	return out
}

// stepScheduler drives every enqueued task through CreateTaskOnWorker or
// QueryTaskForPublication (mirroring GlobalScheduler's schedule/check/finishCheck).
func (s *fakeScheduler) stepAll(cluster session.Cluster, nodeID int64) {
	for _, t := range s.snapshotTasks() {
		switch t.GetTaskState() {
		case taskcommon.Init:
			t.CreateTaskOnWorker(nodeID, cluster, t.GetTaskResource())
			switch t.GetTaskState() {
			case taskcommon.None, taskcommon.Finished, taskcommon.Failed:
				s.RemoveTask(t.GetTaskID())
			}
		case taskcommon.InProgress:
			if pub, ok := t.(task.PublishingTask); ok {
				if fn := pub.QueryTaskForPublication(cluster); fn != nil {
					fn()
				}
			} else {
				t.QueryTaskOnWorker(cluster)
			}
			switch t.GetTaskState() {
			case taskcommon.None:
				s.RemoveTask(t.GetTaskID())
			case taskcommon.Finished, taskcommon.Failed:
				t.DropTaskOnWorker(cluster)
				s.RemoveTask(t.GetTaskID())
			}
		case taskcommon.None, taskcommon.Finished, taskcommon.Failed:
			s.RemoveTask(t.GetTaskID())
		}
	}
}

type fakeCluster struct {
	session.Cluster
	mu           sync.Mutex
	scanReqs     map[int64]*pkindexpb.PKScanSortRequest
	splitReqs    map[int64]*pkindexpb.PKPlanSplitRequest
	mergeReqs    map[int64]*pkindexpb.PKRangeMergeRequest
	droppedTasks []int64

	onCreateScan  func(nodeID int64, in *pkindexpb.PKScanSortRequest) error
	onQueryScan   func(nodeID int64, taskID int64, in *pkindexpb.PKScanSortRequest) (*pkindexpb.PKScanSortResult, taskcommon.State, string, error)
	onCreateSplit func(nodeID int64, in *pkindexpb.PKPlanSplitRequest) error
	onQuerySplit  func(nodeID int64, taskID int64, in *pkindexpb.PKPlanSplitRequest) (*pkindexpb.PKPlanSplitResult, taskcommon.State, string, error)
	onCreateMerge func(nodeID int64, in *pkindexpb.PKRangeMergeRequest) error
	onQueryMerge  func(nodeID int64, taskID int64, in *pkindexpb.PKRangeMergeRequest) (*pkindexpb.PKRangeMergeResult, taskcommon.State, string, error)
}

func newFakeCluster() *fakeCluster {
	return &fakeCluster{
		scanReqs:  make(map[int64]*pkindexpb.PKScanSortRequest),
		splitReqs: make(map[int64]*pkindexpb.PKPlanSplitRequest),
		mergeReqs: make(map[int64]*pkindexpb.PKRangeMergeRequest),
	}
}

func (f *fakeCluster) CreatePKScanSort(nodeID int64, in *pkindexpb.PKScanSortRequest, slot int64, _ taskcommon.Resource) error {
	if slot <= 0 {
		return merr.WrapErrServiceInternalMsg("slot must be positive")
	}
	f.mu.Lock()
	f.scanReqs[in.GetTaskId()] = in
	fn := f.onCreateScan
	f.mu.Unlock()
	if fn != nil {
		return fn(nodeID, in)
	}
	return nil
}

func (f *fakeCluster) QueryPKScanSort(nodeID int64, taskID int64) (*pkindexpb.PKScanSortResult, taskcommon.State, string, error) {
	f.mu.Lock()
	in := f.scanReqs[taskID]
	fn := f.onQueryScan
	f.mu.Unlock()
	if fn != nil {
		return fn(nodeID, taskID, in)
	}
	keyPrefix := fmt.Sprintf("%s-%04d", in.GetVchannel(), in.GetOutputSstId())
	liveRows := make(map[int64]int64, len(in.GetSegments()))
	for _, s := range in.GetSegments() {
		liveRows[s.GetSegmentId()] = 10
	}
	return &pkindexpb.PKScanSortResult{
		Status:           merr.Success(),
		EntriesProcessed: int64(len(in.GetSegments()) * 10),
		CoarseSst: &pkindexpb.SSTRef{
			Id:         in.GetOutputSstId(),
			Size:       4096,
			NumEntries: int64(len(in.GetSegments()) * 10),
			MinKey:     []byte(keyPrefix + "-a"),
			MaxKey:     []byte(keyPrefix + "-z"),
		},
		LiveRowsPerSeg: liveRows,
	}, taskcommon.Finished, "", nil
}

func (f *fakeCluster) DropPKScanSort(_ int64, taskID int64) error {
	f.mu.Lock()
	f.droppedTasks = append(f.droppedTasks, taskID)
	f.mu.Unlock()
	return nil
}

func (f *fakeCluster) CreatePKPlanSplit(nodeID int64, in *pkindexpb.PKPlanSplitRequest, _, slot int64, _ taskcommon.Resource) error {
	if slot <= 0 {
		return merr.WrapErrServiceInternalMsg("slot must be positive")
	}
	f.mu.Lock()
	f.splitReqs[in.GetTaskId()] = in
	fn := f.onCreateSplit
	f.mu.Unlock()
	if fn != nil {
		return fn(nodeID, in)
	}
	return nil
}

func (f *fakeCluster) QueryPKPlanSplit(nodeID int64, taskID int64) (*pkindexpb.PKPlanSplitResult, taskcommon.State, string, error) {
	f.mu.Lock()
	in := f.splitReqs[taskID]
	fn := f.onQuerySplit
	f.mu.Unlock()
	if fn != nil {
		return fn(nodeID, taskID, in)
	}
	// Deterministic 2-reducer split by default.
	return &pkindexpb.PKPlanSplitResult{
		Status:            merr.Success(),
		SplitKeys:         [][]byte{[]byte("m")},
		EffectiveReducers: 2,
	}, taskcommon.Finished, "", nil
}

func (f *fakeCluster) DropPKPlanSplit(_ int64, taskID int64) error {
	f.mu.Lock()
	f.droppedTasks = append(f.droppedTasks, taskID)
	f.mu.Unlock()
	return nil
}

func (f *fakeCluster) CreatePKRangeMerge(nodeID int64, in *pkindexpb.PKRangeMergeRequest, slot int64, _ taskcommon.Resource) error {
	if slot <= 0 {
		return merr.WrapErrServiceInternalMsg("slot must be positive")
	}
	f.mu.Lock()
	f.mergeReqs[in.GetTaskId()] = in
	fn := f.onCreateMerge
	f.mu.Unlock()
	if fn != nil {
		return fn(nodeID, in)
	}
	return nil
}

func (f *fakeCluster) QueryPKRangeMerge(nodeID int64, taskID int64) (*pkindexpb.PKRangeMergeResult, taskcommon.State, string, error) {
	f.mu.Lock()
	in := f.mergeReqs[taskID]
	fn := f.onQueryMerge
	f.mu.Unlock()
	if fn != nil {
		return fn(nodeID, taskID, in)
	}
	// Build strictly ordered non-overlapping key range inside [range_start, range_end).
	var minKey, maxKey []byte
	if len(in.GetRangeStart()) == 0 {
		minKey = []byte("a")
	} else {
		minKey = append(slices.Clone(in.GetRangeStart()), '1')
	}
	if len(in.GetRangeEnd()) == 0 {
		maxKey = []byte("z")
	} else {
		// Strictly less than range_end.
		endCopy := slices.Clone(in.GetRangeEnd())
		endCopy[len(endCopy)-1]--
		if string(endCopy) < string(minKey) {
			maxKey = slices.Clone(minKey)
		} else {
			maxKey = endCopy
		}
	}
	return &pkindexpb.PKRangeMergeResult{
		Status:           merr.Success(),
		EntriesProcessed: 10,
		RBaseOutputs: []*pkindexpb.SSTRef{{
			Id:          in.GetOutputIdBegin(),
			Size:        2048,
			NumEntries:  10,
			MinKey:      minKey,
			MaxKey:      maxKey,
			SortedRunId: 1,
		}},
	}, taskcommon.Finished, "", nil
}

func (f *fakeCluster) DropPKRangeMerge(_ int64, taskID int64) error {
	f.mu.Lock()
	f.droppedTasks = append(f.droppedTasks, taskID)
	f.mu.Unlock()
	return nil
}

type fakeManifestInstaller struct {
	mu       sync.Mutex
	installs []manifest.BaseManifestInstall
	err      error
}

func (m *fakeManifestInstaller) InstallBase(_ context.Context, req manifest.BaseManifestInstall) (*pkindexpb.Manifest, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.err != nil {
		return nil, m.err
	}
	m.installs = append(m.installs, req)
	return &pkindexpb.Manifest{Version: 1, CheckpointTimeTick: req.CheckpointTimeTick, Ssts: req.SSTs}, nil
}

type fakePrewarmClient struct {
	mu          sync.Mutex
	startCalls  int
	queryCalls  int
	queryStates map[string][]streamingpb.BackfillPrewarmState
	failKind    streamingpb.BackfillPrewarmFailKind
	failReason  string
}

func (p *fakePrewarmClient) StartBackfillPrewarm(_ context.Context, _ *streamingpb.StartBackfillPrewarmRequest) (*streamingpb.StartBackfillPrewarmResponse, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.startCalls++
	return &streamingpb.StartBackfillPrewarmResponse{
		State: streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_LOADING_BASE,
	}, nil
}

func (p *fakePrewarmClient) QueryBackfillPrewarmState(_ context.Context, req *streamingpb.QueryBackfillPrewarmStateRequest) (*streamingpb.QueryBackfillPrewarmStateResponse, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.queryCalls++
	if p.failKind != streamingpb.BackfillPrewarmFailKind_BACKFILL_PREWARM_FAIL_KIND_NONE {
		return &streamingpb.QueryBackfillPrewarmStateResponse{
			State:      streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_FAILED,
			FailKind:   p.failKind,
			FailReason: p.failReason,
		}, nil
	}
	seq := p.queryStates[req.GetVchannel()]
	if len(seq) == 0 {
		return &streamingpb.QueryBackfillPrewarmStateResponse{
			State: streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_CAUGHT_UP,
		}, nil
	}
	st := seq[0]
	p.queryStates[req.GetVchannel()] = seq[1:]
	return &streamingpb.QueryBackfillPrewarmStateResponse{State: st}, nil
}

type fakeStagingCleaner struct {
	mu       sync.Mutex
	prefixes []string
}

func (c *fakeStagingCleaner) RemoveWithPrefix(_ context.Context, prefix string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.prefixes = append(c.prefixes, prefix)
	return nil
}

type fakeCompactionDrainer struct {
	mu      sync.Mutex
	calls   int
	drained bool
}

func (d *fakeCompactionDrainer) AbortCollectionCompactions(_ context.Context, _ int64) (bool, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.calls++
	return d.drained, nil
}

type fakeBroadcaster struct {
	onPrepare  func(ctx context.Context, collID, fieldID, indexID, jobID int64) error
	onActivate func(ctx context.Context, collID, fieldID, indexID, jobID int64) error
	prepCalls  int
	actCalls   int
}

func (b *fakeBroadcaster) BroadcastPreparePKIndexBackfill(ctx context.Context, collID, fieldID, indexID, jobID int64) error {
	b.prepCalls++
	if b.onPrepare != nil {
		return b.onPrepare(ctx, collID, fieldID, indexID, jobID)
	}
	return nil
}

func (b *fakeBroadcaster) BroadcastActivatePKIndex(ctx context.Context, collID, fieldID, indexID, jobID int64) error {
	b.actCalls++
	if b.onActivate != nil {
		return b.onActivate(ctx, collID, fieldID, indexID, jobID)
	}
	return nil
}

type testHarness struct {
	t           *testing.T
	kv          *memMetaKV
	meta        Meta
	sched       *fakeScheduler
	cluster     *fakeCluster
	dvMgr       *fakeDVMgr
	alloc       *fakeAlloc
	installer   *fakeManifestInstaller
	prewarm     *fakePrewarmClient
	cleaner     *fakeStagingCleaner
	drainer     *fakeCompactionDrainer
	broadcaster *fakeBroadcaster
	ctrl        *Controller

	mu                sync.Mutex
	collCreated       bool
	indexLive         bool
	role              replicateutil.Role
	coll              *meta.CollectionInfo
	segments          map[int64]*meta.SegmentInfo
	markedFailed      bool
	markedFailReason  string
	markFailedErr     error
	notifiedFailCount int
	cfg               Config
}

func newTestHarness(t *testing.T) *testHarness {
	t.Helper()
	h := &testHarness{
		t:           t,
		kv:          newMemMetaKV(),
		sched:       newFakeScheduler(),
		cluster:     newFakeCluster(),
		dvMgr:       newFakeDVMgr(),
		alloc:       newFakeAlloc(1000),
		installer:   &fakeManifestInstaller{},
		prewarm:     &fakePrewarmClient{queryStates: map[string][]streamingpb.BackfillPrewarmState{}},
		cleaner:     &fakeStagingCleaner{},
		drainer:     &fakeCompactionDrainer{drained: true},
		broadcaster: &fakeBroadcaster{},
		collCreated: true,
		indexLive:   true,
		role:        replicateutil.RolePrimary,
		segments:    make(map[int64]*meta.SegmentInfo),
		cfg: Config{
			ScanBatchSegments:   2,
			MaxScanBatches:      32,
			BackfillReducers:    2,
			ScanSortSlotUsage:   8,
			PlanSplitSlotUsage:  1,
			RangeMergeSlotUsage: 8,
			TargetFileSize:      32 << 20,
			JobTimeout:          time.Hour,
			FailedJobRetainTTL:  time.Hour,
			ReconcileInterval:   20 * time.Millisecond,
			RetryBackoffBase:    0, // deterministic instant retry in unit tests
			RetryBackoffMax:     0,
		},
		coll: &meta.CollectionInfo{
			ID:            10,
			DatabaseID:    1,
			DatabaseName:  "default",
			VChannelNames: []string{"ch0_10v0", "ch1_10v1"},
			Partitions:    []int64{100},
			Schema: &schemapb.CollectionSchema{
				Name: "coll_10",
				Fields: []*schemapb.FieldSchema{
					{FieldID: common.RowIDField, Name: common.RowIDFieldName, DataType: schemapb.DataType_Int64},
					{FieldID: common.TimeStampField, Name: common.TimeStampFieldName, DataType: schemapb.DataType_Int64},
					{FieldID: 100, Name: "pk", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
					{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector},
				},
			},
		},
	}
	h.meta = NewMeta(h.kv, func() time.Duration { return h.cfg.FailedJobRetainTTL })
	h.rebuildController()
	return h
}

func (h *testHarness) rebuildController() {
	h.ctrl = NewController(context.Background(), h.meta, h.sched, Deps{
		RootPath:        "files",
		Config:          func() Config { return h.cfg },
		DataViewManager: h.dvMgr,
		Allocator:       h.alloc,
		PluginContextOf: func(_ context.Context, _ int64) (int64, []*commonpb.KeyValuePair, error) {
			return 0, nil, nil
		},
		GetCollection: func(collID int64) *meta.CollectionInfo {
			h.mu.Lock()
			defer h.mu.Unlock()
			if h.coll != nil && h.coll.ID == collID {
				return h.coll
			}
			return nil
		},
		IsCollectionCreated: func(collID int64) bool {
			h.mu.Lock()
			defer h.mu.Unlock()
			return h.collCreated && h.coll != nil && h.coll.ID == collID
		},
		GetSegment: func(_ context.Context, segID int64) *meta.SegmentInfo {
			h.mu.Lock()
			defer h.mu.Unlock()
			return h.segments[segID]
		},
		SelectSegments: func(_ context.Context, collID int64, vc string) []*meta.SegmentInfo {
			h.mu.Lock()
			defer h.mu.Unlock()
			var out []*meta.SegmentInfo
			for _, seg := range h.segments {
				if seg.GetCollectionID() == collID && seg.GetInsertChannel() == vc {
					out = append(out, seg)
				}
			}
			return out
		},
		CompactionDrainer: h.drainer,
		StagingCleaner:    h.cleaner,
		ManifestInstaller: h.installer,
		PrewarmClient:     func() BackfillPrewarmClient { return h.prewarm },
		Broadcaster:       h.broadcaster,
		GetReplicationRole: func(_ context.Context) (replicateutil.Role, bool, error) {
			h.mu.Lock()
			defer h.mu.Unlock()
			return h.role, h.role != replicateutil.RolePrimary, nil
		},
		IsIndexLive: func(_, _ int64) bool {
			h.mu.Lock()
			defer h.mu.Unlock()
			return h.indexLive
		},
		MarkIndexFailed: func(_ context.Context, _, _ int64, reason string) error {
			h.mu.Lock()
			defer h.mu.Unlock()
			if h.markFailedErr != nil {
				return h.markFailedErr
			}
			h.markedFailed = true
			h.markedFailReason = reason
			return nil
		},
		NotifyPKIndexFail: func(_ context.Context, _, _ int64) {
			h.mu.Lock()
			defer h.mu.Unlock()
			h.notifiedFailCount++
		},
	})
}

func (h *testHarness) addV3Segment(id int64, vc string, rows int64, manifestVer int64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.segments[id] = &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:             id,
			CollectionID:   10,
			PartitionID:    100,
			InsertChannel:  vc,
			NumOfRows:      rows,
			State:          commonpb.SegmentState_Flushed,
			Level:          datapb.SegmentLevel_L1,
			StorageVersion: storage.StorageV3,
			ManifestPath:   packed.MarshalManifestPath(fmt.Sprintf("files/insert_log/10/100/%d", id), manifestVer),
		},
	}
}

func (h *testHarness) addL0Segment(id int64, vc string, ts uint64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.segments[id] = &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:             id,
			CollectionID:   10,
			PartitionID:    common.AllPartitionsID,
			InsertChannel:  vc,
			State:          commonpb.SegmentState_Flushed,
			Level:          datapb.SegmentLevel_L0,
			StorageVersion: storage.StorageV3,
			ManifestPath:   packed.MarshalManifestPath(fmt.Sprintf("files/delta_log/10/-1/%d", id), 1),
			DmlPosition:    &msgpb.MsgPosition{ChannelName: vc, Timestamp: ts},
		},
	}
}

// --- Tests ---

func TestController_FullBackfillLifecycle(t *testing.T) {
	ctx := context.Background()
	h := newTestHarness(t)
	h.drainer.drained = false // First reconcile in PENDING must wait for compaction drain.

	h.addV3Segment(1, "ch0_10v0", 100, 2)
	h.addV3Segment(2, "ch0_10v0", 120, 2)
	h.addV3Segment(3, "ch0_10v0", 80, 2)
	h.addV3Segment(4, "ch1_10v1", 90, 2)
	h.addL0Segment(90, "ch0_10v0", 400)

	dvVer0 := &viewpb.DataVersion{StreamingVersion: 5}
	dvVer1 := &viewpb.DataVersion{StreamingVersion: 6}
	h.dvMgr.Put(10, &viewpb.DataViewOfCollection{
		CollectionId: 10,
		DataVersion:  dvVer0,
		Shards: []*viewpb.DataViewOfShard{{
			Vchannel: "ch0_10v0",
			Partitions: []*viewpb.DataViewOfPartition{{
				PartitionId:             100,
				SegmentIds:              []int64{1, 2, 3},
				SegmentManifestVersions: []int64{1, 1, 1}, // pinned at v1 even though live meta is v2!
			}},
		}},
	})
	h.dvMgr.Put(10, &viewpb.DataViewOfCollection{
		CollectionId: 10,
		DataVersion:  dvVer1,
		Shards: []*viewpb.DataViewOfShard{{
			Vchannel: "ch1_10v1",
			Partitions: []*viewpb.DataViewOfPartition{{
				PartitionId:             100,
				SegmentIds:              []int64{4},
				SegmentManifestVersions: []int64{2},
			}},
		}},
	})

	h.broadcaster.onPrepare = func(ctx context.Context, collID, fieldID, indexID, jobID int64) error {
		return h.ctrl.OnPrepareBackfillAck(ctx, collID, fieldID, indexID, jobID, []VChannelPrepareAck{
			{VChannel: "ch0_10v0", CutTimestamp: 500, CutMessageID: []byte("m0"), AckDataVersion: dvVer0},
			{VChannel: "ch1_10v1", CutTimestamp: 510, CutMessageID: []byte("m1"), AckDataVersion: dvVer1},
		}, 0, "")
	}
	h.broadcaster.onActivate = func(ctx context.Context, collID, _, indexID, jobID int64) error {
		return h.ctrl.OnActivateBackfillAck(ctx, collID, indexID, jobID, commonpb.IndexState_Finished, 0, "", []string{"ch0_10v0", "ch1_10v1"})
	}
	h.prewarm.queryStates["ch0_10v0"] = []streamingpb.BackfillPrewarmState{
		streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_REPLAYING,
		streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_CAUGHT_UP,
	}

	require.NoError(t, h.ctrl.CreateBackfillJob(ctx, 10, 100, 200, "pk_idx"))
	assert.True(t, h.meta.IsCompactionBlocked(10))

	// PENDING waits while compaction is draining.
	h.ctrl.ReconcileOnce(ctx, 200)
	assert.Equal(t, pkindexpb.PKJobState_PK_JOB_STATE_PENDING, h.meta.GetJob(200).GetState())

	// Once drained -> PREPARING.
	h.drainer.drained = true
	h.ctrl.ReconcileOnce(ctx, 200)
	assert.Equal(t, pkindexpb.PKJobState_PK_JOB_STATE_PREPARING, h.meta.GetJob(200).GetState())

	// PREPARING -> SCANNING (broadcasts PreparePKIndexBackfill, pins dvRefs).
	h.ctrl.ReconcileOnce(ctx, 200)
	assert.Equal(t, pkindexpb.PKJobState_PK_JOB_STATE_SCANNING, h.meta.GetJob(200).GetState())
	assert.Equal(t, int64(2), h.dvMgr.activeRefs.Load(), "both per-vchannel DataViewRefs must be pinned")

	// Execute ScanSort tasks (ch0 has 3 segs / batchSize 2 => 2 batches; ch1 has 1 seg => 1 batch).
	h.sched.stepAll(h.cluster, 1) // dispatch
	// Verify projected schema & pinned manifest v1 & L0 input on ch0 ScanSort request.
	var sawCh0Req bool
	for _, req := range h.cluster.scanReqs {
		if req.GetVchannel() == "ch0_10v0" {
			sawCh0Req = true
			assert.Len(t, req.GetSchema().GetFields(), 3, "projected schema must keep only RowID, TS, PK")
			assert.Len(t, req.GetL0Segments(), 1)
			assert.Equal(t, int64(90), req.GetL0Segments()[0].GetSegmentId())
			for _, seg := range req.GetSegments() {
				_, ver, err := packed.UnmarshalManifestPath(seg.GetManifestPath())
				require.NoError(t, err)
				assert.Equal(t, int64(1), ver, "must use AckBarrier pinned manifest revision 1, not live revision 2")
			}
		}
	}
	assert.True(t, sawCh0Req)

	h.sched.stepAll(h.cluster, 1) // finish scan tasks
	h.ctrl.ReconcileOnce(ctx, 200)
	assert.Equal(t, pkindexpb.PKJobState_PK_JOB_STATE_PLANNING_SPLIT, h.meta.GetJob(200).GetState())

	// Execute PlanSplit tasks (populates RAM-only splitCache, never etcd).
	h.sched.stepAll(h.cluster, 1)
	h.sched.stepAll(h.cluster, 1)
	assert.NotNil(t, h.ctrl.getSplitPlan(200, "ch0_10v0"))
	assert.NotNil(t, h.ctrl.getSplitPlan(200, "ch1_10v1"))

	h.ctrl.ReconcileOnce(ctx, 200)
	assert.Equal(t, pkindexpb.PKJobState_PK_JOB_STATE_MERGING, h.meta.GetJob(200).GetState())

	// Execute RangeMerge tasks (2 reducers per vchannel = 4 tasks).
	h.sched.stepAll(h.cluster, 1)
	h.sched.stepAll(h.cluster, 1)
	h.ctrl.ReconcileOnce(ctx, 200)
	job := h.meta.GetJob(200)
	assert.Equal(t, pkindexpb.PKJobState_PK_JOB_STATE_INSTALLING, job.GetState())
	assert.Len(t, job.GetVchannels()["ch0_10v0"].GetRBaseOutputs(), 2)
	assert.Len(t, job.GetVchannels()["ch1_10v1"].GetRBaseOutputs(), 2)

	// INSTALLING -> PREWARMING.
	h.ctrl.ReconcileOnce(ctx, 200)
	assert.Equal(t, pkindexpb.PKJobState_PK_JOB_STATE_PREWARMING, h.meta.GetJob(200).GetState())
	require.Len(t, h.installer.installs, 2)
	assert.Equal(t, uint64(500), h.installer.installs[0].CheckpointTimeTick)
	assert.Equal(t, uint64(510), h.installer.installs[1].CheckpointTimeTick)

	// PREWARMING: first poll sees REPLAYING on ch0 -> stays in PREWARMING.
	h.ctrl.ReconcileOnce(ctx, 200)
	assert.Equal(t, pkindexpb.PKJobState_PK_JOB_STATE_PREWARMING, h.meta.GetJob(200).GetState())

	// Second poll sees CAUGHT_UP -> ACTIVATING.
	h.ctrl.ReconcileOnce(ctx, 200)
	assert.Equal(t, pkindexpb.PKJobState_PK_JOB_STATE_ACTIVATING, h.meta.GetJob(200).GetState())

	// ACTIVATING -> COMPLETED, DataViewRefs released, staging cleaned, fence released.
	h.ctrl.ReconcileOnce(ctx, 200)
	assert.Equal(t, pkindexpb.PKJobState_PK_JOB_STATE_COMPLETED, h.meta.GetJob(200).GetState())
	assert.False(t, h.meta.IsCompactionBlocked(10))
	assert.Zero(t, h.dvMgr.activeRefs.Load(), "all per-vchannel DataViewRefs must be released on completion")
	assert.Equal(t, []string{"files/pk_index/_staging/10/200"}, h.cleaner.prefixes)
}

func TestController_ZeroSegmentAndZeroLiveRowFastPath(t *testing.T) {
	ctx := context.Background()

	t.Run("0-segment fast path skips SCANNING/PLANNING_SPLIT/MERGING", func(t *testing.T) {
		h := newTestHarness(t)
		ver := &viewpb.DataVersion{StreamingVersion: 1}
		h.dvMgr.Put(10, &viewpb.DataViewOfCollection{CollectionId: 10, DataVersion: ver})
		h.broadcaster.onPrepare = func(ctx context.Context, collID, fieldID, indexID, jobID int64) error {
			return h.ctrl.OnPrepareBackfillAck(ctx, collID, fieldID, indexID, jobID, []VChannelPrepareAck{
				{VChannel: "ch0_10v0", CutTimestamp: 100, AckDataVersion: ver},
				{VChannel: "ch1_10v1", CutTimestamp: 100, AckDataVersion: ver},
			}, 0, "")
		}
		h.broadcaster.onActivate = func(ctx context.Context, collID, _, indexID, jobID int64) error {
			return h.ctrl.OnActivateBackfillAck(ctx, collID, indexID, jobID, commonpb.IndexState_Finished, 0, "", []string{"ch0_10v0", "ch1_10v1"})
		}

		require.NoError(t, h.ctrl.CreateBackfillJob(ctx, 10, 100, 201, "pk_empty"))
		h.ctrl.ReconcileOnce(ctx, 201) // PENDING -> PREPARING
		h.ctrl.ReconcileOnce(ctx, 201) // PREPARING -> INSTALLING (0-segment fast path!)
		assert.Equal(t, pkindexpb.PKJobState_PK_JOB_STATE_INSTALLING, h.meta.GetJob(201).GetState())
		assert.Empty(t, h.meta.ListTasks(201, ""))

		h.ctrl.ReconcileOnce(ctx, 201) // INSTALLING -> PREWARMING
		h.ctrl.ReconcileOnce(ctx, 201) // PREWARMING -> ACTIVATING
		h.ctrl.ReconcileOnce(ctx, 201) // ACTIVATING -> COMPLETED
		assert.Equal(t, pkindexpb.PKJobState_PK_JOB_STATE_COMPLETED, h.meta.GetJob(201).GetState())
		assert.Zero(t, h.dvMgr.activeRefs.Load())
	})

	t.Run("0-live-row after deletes skips PLANNING_SPLIT/MERGING", func(t *testing.T) {
		h := newTestHarness(t)
		h.coll.VChannelNames = []string{"ch0_10v0"}
		h.addV3Segment(1, "ch0_10v0", 50, 1)
		ver := &viewpb.DataVersion{StreamingVersion: 2}
		h.dvMgr.Put(10, &viewpb.DataViewOfCollection{
			CollectionId: 10,
			DataVersion:  ver,
			Shards: []*viewpb.DataViewOfShard{{
				Vchannel:   "ch0_10v0",
				Partitions: []*viewpb.DataViewOfPartition{{PartitionId: 100, SegmentIds: []int64{1}, SegmentManifestVersions: []int64{1}}},
			}},
		})
		h.broadcaster.onPrepare = func(ctx context.Context, collID, fieldID, indexID, jobID int64) error {
			return h.ctrl.OnPrepareBackfillAck(ctx, collID, fieldID, indexID, jobID, []VChannelPrepareAck{
				{VChannel: "ch0_10v0", CutTimestamp: 200, AckDataVersion: ver},
			}, 0, "")
		}
		h.cluster.onQueryScan = func(_ int64, _ int64, _ *pkindexpb.PKScanSortRequest) (*pkindexpb.PKScanSortResult, taskcommon.State, string, error) {
			return &pkindexpb.PKScanSortResult{Status: merr.Success(), CoarseSst: nil}, taskcommon.Finished, "", nil
		}

		require.NoError(t, h.ctrl.CreateBackfillJob(ctx, 10, 100, 202, "pk_all_deleted"))
		h.ctrl.ReconcileOnce(ctx, 202) // PENDING -> PREPARING
		h.ctrl.ReconcileOnce(ctx, 202) // PREPARING -> SCANNING
		h.sched.stepAll(h.cluster, 1)
		h.sched.stepAll(h.cluster, 1)
		h.ctrl.ReconcileOnce(ctx, 202) // SCANNING -> INSTALLING directly
		assert.Equal(t, pkindexpb.PKJobState_PK_JOB_STATE_INSTALLING, h.meta.GetJob(202).GetState())
	})
}

func TestController_PostTCutFlushIsolation(t *testing.T) {
	ctx := context.Background()
	h := newTestHarness(t)
	h.coll.VChannelNames = []string{"ch0_10v0"}
	h.addV3Segment(1, "ch0_10v0", 50, 1) // flushed <= T_cut
	h.addV3Segment(2, "ch0_10v0", 50, 1) // flushed > T_cut concurrently!

	pinnedVer := &viewpb.DataVersion{StreamingVersion: 10}
	postCutVer := &viewpb.DataVersion{StreamingVersion: 11}
	h.dvMgr.Put(10, &viewpb.DataViewOfCollection{
		CollectionId: 10,
		DataVersion:  pinnedVer,
		Shards: []*viewpb.DataViewOfShard{{
			Vchannel:   "ch0_10v0",
			Partitions: []*viewpb.DataViewOfPartition{{PartitionId: 100, SegmentIds: []int64{1}, SegmentManifestVersions: []int64{1}}},
		}},
	})
	h.dvMgr.Put(10, &viewpb.DataViewOfCollection{
		CollectionId: 10,
		DataVersion:  postCutVer,
		Shards: []*viewpb.DataViewOfShard{{
			Vchannel:   "ch0_10v0",
			Partitions: []*viewpb.DataViewOfPartition{{PartitionId: 100, SegmentIds: []int64{1, 2}, SegmentManifestVersions: []int64{1, 1}}},
		}},
	})
	h.broadcaster.onPrepare = func(ctx context.Context, collID, fieldID, indexID, jobID int64) error {
		return h.ctrl.OnPrepareBackfillAck(ctx, collID, fieldID, indexID, jobID, []VChannelPrepareAck{
			{VChannel: "ch0_10v0", CutTimestamp: 500, AckDataVersion: pinnedVer},
		}, 0, "")
	}

	require.NoError(t, h.ctrl.CreateBackfillJob(ctx, 10, 100, 203, "pk_cut"))
	h.ctrl.ReconcileOnce(ctx, 203)
	h.ctrl.ReconcileOnce(ctx, 203)
	assert.Equal(t, pkindexpb.PKJobState_PK_JOB_STATE_SCANNING, h.meta.GetJob(203).GetState())

	tasks := h.meta.ListTasks(203, "ch0_10v0")
	require.Len(t, tasks, 1)
	assert.Equal(t, []int64{1}, tasks[0].GetScanSort().GetSegmentIds(), "post-T_cut segment 2 must be excluded by AckDataVersion pin")
}

func TestController_StorageV3OnlyRejection(t *testing.T) {
	ctx := context.Background()
	h := newTestHarness(t)
	h.coll.VChannelNames = []string{"ch0_10v0"}
	// Legacy StorageV2 segment pinned in DataView.
	h.segments[1] = &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:             1,
			CollectionID:   10,
			PartitionID:    100,
			InsertChannel:  "ch0_10v0",
			State:          commonpb.SegmentState_Flushed,
			Level:          datapb.SegmentLevel_L1,
			StorageVersion: storage.StorageV2,
		},
	}
	ver := &viewpb.DataVersion{StreamingVersion: 1}
	h.dvMgr.Put(10, &viewpb.DataViewOfCollection{
		CollectionId: 10,
		DataVersion:  ver,
		Shards: []*viewpb.DataViewOfShard{{
			Vchannel:   "ch0_10v0",
			Partitions: []*viewpb.DataViewOfPartition{{PartitionId: 100, SegmentIds: []int64{1}}},
		}},
	})
	h.broadcaster.onPrepare = func(ctx context.Context, collID, fieldID, indexID, jobID int64) error {
		return h.ctrl.OnPrepareBackfillAck(ctx, collID, fieldID, indexID, jobID, []VChannelPrepareAck{
			{VChannel: "ch0_10v0", CutTimestamp: 300, AckDataVersion: ver},
		}, 0, "")
	}

	require.NoError(t, h.ctrl.CreateBackfillJob(ctx, 10, 100, 204, "pk_v2"))
	h.ctrl.ReconcileOnce(ctx, 204)
	h.ctrl.ReconcileOnce(ctx, 204)
	job := h.meta.GetJob(204)
	assert.Equal(t, pkindexpb.PKJobState_PK_JOB_STATE_FAILED, job.GetState())
	assert.Equal(t, merr.Code(merr.ErrOperationNotSupported), job.GetFailCode())
	assert.True(t, h.markedFailed)
	assert.Equal(t, 1, h.notifiedFailCount)
	assert.Zero(t, h.dvMgr.activeRefs.Load())
}

func TestController_MergingRestartSplitCacheRebuild(t *testing.T) {
	ctx := context.Background()
	h := newTestHarness(t)
	h.coll.VChannelNames = []string{"ch0_10v0"}
	h.cfg.BackfillReducers = 4
	h.addV3Segment(1, "ch0_10v0", 100, 1)

	ver := &viewpb.DataVersion{StreamingVersion: 3}
	h.dvMgr.Put(10, &viewpb.DataViewOfCollection{
		CollectionId: 10,
		DataVersion:  ver,
		Shards: []*viewpb.DataViewOfShard{{
			Vchannel:   "ch0_10v0",
			Partitions: []*viewpb.DataViewOfPartition{{PartitionId: 100, SegmentIds: []int64{1}, SegmentManifestVersions: []int64{1}}},
		}},
	})
	h.broadcaster.onPrepare = func(ctx context.Context, collID, fieldID, indexID, jobID int64) error {
		return h.ctrl.OnPrepareBackfillAck(ctx, collID, fieldID, indexID, jobID, []VChannelPrepareAck{
			{VChannel: "ch0_10v0", CutTimestamp: 500, AckDataVersion: ver},
		}, 0, "")
	}
	h.broadcaster.onActivate = func(ctx context.Context, collID, _, indexID, jobID int64) error {
		return h.ctrl.OnActivateBackfillAck(ctx, collID, indexID, jobID, commonpb.IndexState_Finished, 0, "", []string{"ch0_10v0"})
	}

	splitCount := 0
	h.cluster.onQuerySplit = func(_ int64, _ int64, _ *pkindexpb.PKPlanSplitRequest) (*pkindexpb.PKPlanSplitResult, taskcommon.State, string, error) {
		splitCount++
		return &pkindexpb.PKPlanSplitResult{
			Status:            merr.Success(),
			SplitKeys:         [][]byte{[]byte("d"), []byte("h"), []byte("p")},
			EffectiveReducers: 4,
		}, taskcommon.Finished, "", nil
	}

	// Track which merge reducers are dispatched.
	mergedByAttempt := map[int64]int32{}
	mergeDispatchCount := map[int32]int{}
	allowFinish := map[int32]bool{0: true, 1: true, 2: false, 3: false}
	h.cluster.onCreateMerge = func(_ int64, in *pkindexpb.PKRangeMergeRequest) error {
		var reducerIdx int32
		switch string(in.GetRangeStart()) {
		case "":
			reducerIdx = 0
		case "d":
			reducerIdx = 1
		case "h":
			reducerIdx = 2
		case "p":
			reducerIdx = 3
		}
		mergedByAttempt[in.GetTaskId()] = reducerIdx
		mergeDispatchCount[reducerIdx]++
		return nil
	}
	h.cluster.onQueryMerge = func(_ int64, taskID int64, in *pkindexpb.PKRangeMergeRequest) (*pkindexpb.PKRangeMergeResult, taskcommon.State, string, error) {
		idx := mergedByAttempt[taskID]
		if !allowFinish[idx] {
			return &pkindexpb.PKRangeMergeResult{Status: merr.Success()}, taskcommon.InProgress, "", nil
		}
		minKeys := [][]byte{[]byte("a"), []byte("d1"), []byte("h1"), []byte("p1")}
		maxKeys := [][]byte{[]byte("c"), []byte("g"), []byte("o"), []byte("z")}
		return &pkindexpb.PKRangeMergeResult{
			Status: merr.Success(),
			RBaseOutputs: []*pkindexpb.SSTRef{{
				Id: in.GetOutputIdBegin(), Size: 1024, NumEntries: 5, MinKey: minKeys[idx], MaxKey: maxKeys[idx], SortedRunId: 1,
			}},
		}, taskcommon.Finished, "", nil
	}

	require.NoError(t, h.ctrl.CreateBackfillJob(ctx, 10, 100, 205, "pk_restart"))
	h.ctrl.ReconcileOnce(ctx, 205) // PENDING -> PREPARING
	h.ctrl.ReconcileOnce(ctx, 205) // PREPARING -> SCANNING
	h.sched.stepAll(h.cluster, 1)
	h.sched.stepAll(h.cluster, 1)
	h.ctrl.ReconcileOnce(ctx, 205) // SCANNING -> PLANNING_SPLIT
	h.sched.stepAll(h.cluster, 1)
	h.sched.stepAll(h.cluster, 1)
	assert.Equal(t, 1, splitCount)
	h.ctrl.ReconcileOnce(ctx, 205) // PLANNING_SPLIT -> MERGING
	assert.Equal(t, pkindexpb.PKJobState_PK_JOB_STATE_MERGING, h.meta.GetJob(205).GetState())

	// Dispatch all 4 reducers, finish ONLY reducers 0 and 1.
	h.sched.stepAll(h.cluster, 1)
	h.sched.stepAll(h.cluster, 1)
	assert.Equal(t, pkindexpb.PKTaskState_PK_TASK_STATE_FINISHED, h.meta.GetTask(205, MergeLogicalID("ch0_10v0", 0)).GetState())
	assert.Equal(t, pkindexpb.PKTaskState_PK_TASK_STATE_FINISHED, h.meta.GetTask(205, MergeLogicalID("ch0_10v0", 1)).GetState())
	assert.Equal(t, pkindexpb.PKTaskState_PK_TASK_STATE_IN_PROGRESS, h.meta.GetTask(205, MergeLogicalID("ch0_10v0", 2)).GetState())

	// Also mark reducer 3 as INIT to simulate an undispatched slice across restart.
	t3 := h.meta.GetTask(205, MergeLogicalID("ch0_10v0", 3))
	t3.State = pkindexpb.PKTaskState_PK_TASK_STATE_INIT
	require.NoError(t, h.meta.SaveTasks(ctx, t3))

	// Simulate DataCoord restart: close old controller (derefs dvRefs, drops RAM splitCache),
	// build fresh Meta + Scheduler + Controller backed by the same etcd KV.
	h.ctrl.Close()
	assert.Zero(t, h.dvMgr.activeRefs.Load())
	h.meta = NewMeta(h.kv, func() time.Duration { return h.cfg.FailedJobRetainTTL })
	h.sched = newFakeScheduler()
	h.rebuildController()

	// Reload MUST re-acquire dvRefs immediately before GC starts.
	require.NoError(t, h.ctrl.Reload(ctx))
	assert.Equal(t, int64(1), h.dvMgr.activeRefs.Load(), "Reload must re-acquire pinned DataViewRef before GC")
	assert.Nil(t, h.ctrl.getSplitPlan(205, "ch0_10v0"), "splitCache must be empty right after restart")

	// First reconcile in MERGING triggers ONLY 1 PlanSplit rebuild without resetting merge/0 or merge/1.
	h.ctrl.ReconcileOnce(ctx, 205)
	assert.Equal(t, pkindexpb.PKTaskState_PK_TASK_STATE_FINISHED, h.meta.GetTask(205, MergeLogicalID("ch0_10v0", 0)).GetState())
	assert.Equal(t, pkindexpb.PKTaskState_PK_TASK_STATE_FINISHED, h.meta.GetTask(205, MergeLogicalID("ch0_10v0", 1)).GetState())
	assert.Equal(t, pkindexpb.PKTaskState_PK_TASK_STATE_INIT, h.meta.GetTask(205, SplitLogicalID("ch0_10v0")).GetState())

	// Now allow reducers 2 and 3 to finish after PlanSplit rebuilds splitCache.
	allowFinish[2] = true
	allowFinish[3] = true
	h.sched.stepAll(h.cluster, 1) // dispatch PlanSplit (and query in-progress merge/2 -> finishes!)
	h.sched.stepAll(h.cluster, 1) // finish PlanSplit -> populates splitCache
	assert.Equal(t, 2, splitCount)
	assert.NotNil(t, h.ctrl.getSplitPlan(205, "ch0_10v0"))

	h.ctrl.ReconcileOnce(ctx, 205) // enqueues remaining INIT merge/3
	h.sched.stepAll(h.cluster, 1)  // dispatch merge/3
	h.sched.stepAll(h.cluster, 1)  // finish merge/3

	// Completed reducers 0 and 1 were NEVER re-dispatched!
	assert.Equal(t, 1, mergeDispatchCount[0])
	assert.Equal(t, 1, mergeDispatchCount[1])

	h.ctrl.ReconcileOnce(ctx, 205) // MERGING -> INSTALLING
	assert.Equal(t, pkindexpb.PKJobState_PK_JOB_STATE_INSTALLING, h.meta.GetJob(205).GetState())
	assert.Len(t, h.meta.GetJob(205).GetVchannels()["ch0_10v0"].GetRBaseOutputs(), 4)
}

func TestController_HummerFailureSimulation(t *testing.T) {
	ctx := context.Background()

	setupScanning := func(t *testing.T, jobID int64) *testHarness {
		h := newTestHarness(t)
		h.coll.VChannelNames = []string{"ch0_10v0"}
		h.addV3Segment(1, "ch0_10v0", 10, 1)
		ver := &viewpb.DataVersion{StreamingVersion: 1}
		h.dvMgr.Put(10, &viewpb.DataViewOfCollection{
			CollectionId: 10,
			DataVersion:  ver,
			Shards: []*viewpb.DataViewOfShard{{
				Vchannel:   "ch0_10v0",
				Partitions: []*viewpb.DataViewOfPartition{{PartitionId: 100, SegmentIds: []int64{1}, SegmentManifestVersions: []int64{1}}},
			}},
		})
		h.broadcaster.onPrepare = func(ctx context.Context, collID, fieldID, indexID, jID int64) error {
			return h.ctrl.OnPrepareBackfillAck(ctx, collID, fieldID, indexID, jID, []VChannelPrepareAck{
				{VChannel: "ch0_10v0", CutTimestamp: 500, AckDataVersion: ver},
			}, 0, "")
		}
		require.NoError(t, h.ctrl.CreateBackfillJob(ctx, 10, 100, jobID, "pk_hummer"))
		h.ctrl.ReconcileOnce(ctx, jobID) // PENDING -> PREPARING
		h.ctrl.ReconcileOnce(ctx, jobID) // PREPARING -> SCANNING
		return h
	}

	t.Run("CreateTask timeout rotates attempt_task_id and output_sst_id", func(t *testing.T) {
		h := setupScanning(t, 210)
		logicalID := ScanLogicalID("ch0_10v0", 0)
		firstMeta := h.meta.GetTask(210, logicalID)
		firstAttemptID := firstMeta.GetAttemptTaskId()
		firstOutputID := firstMeta.GetScanSort().GetOutputSstId()

		var seenAttemptIDs []int64
		h.cluster.onCreateScan = func(_ int64, in *pkindexpb.PKScanSortRequest) error {
			seenAttemptIDs = append(seenAttemptIDs, in.GetTaskId())
			if len(seenAttemptIDs) == 1 {
				return merr.WrapErrServiceUnavailableMsg("rpc timeout")
			}
			return nil
		}

		// First attempt times out -> rotates attempt_task_id, exits scheduler via None.
		h.sched.stepAll(h.cluster, 1)
		assert.Empty(t, h.sched.snapshotTasks(), "old attempt must exit GlobalScheduler via taskcommon.None")
		rotated := h.meta.GetTask(210, logicalID)
		assert.NotEqual(t, firstAttemptID, rotated.GetAttemptTaskId())
		assert.NotEqual(t, firstOutputID, rotated.GetScanSort().GetOutputSstId())
		assert.Equal(t, int64(2), rotated.GetRunId())
		assert.Equal(t, pkindexpb.PKTaskState_PK_TASK_STATE_INIT, rotated.GetState())

		// Reconcile enqueues new attempt -> succeeds with NEW attempt_task_id.
		h.ctrl.ReconcileOnce(ctx, 210)
		h.sched.stepAll(h.cluster, 1)
		h.sched.stepAll(h.cluster, 1)
		require.Len(t, seenAttemptIDs, 2)
		assert.NotEqual(t, seenAttemptIDs[0], seenAttemptIDs[1])
		assert.Equal(t, pkindexpb.PKTaskState_PK_TASK_STATE_FINISHED, h.meta.GetTask(210, logicalID).GetState())
	})

	t.Run("QueryTask Retry and None rotate attempt_task_id", func(t *testing.T) {
		h := setupScanning(t, 211)
		logicalID := ScanLogicalID("ch0_10v0", 0)
		queryCount := 0
		h.cluster.onQueryScan = func(_ int64, _ int64, in *pkindexpb.PKScanSortRequest) (*pkindexpb.PKScanSortResult, taskcommon.State, string, error) {
			queryCount++
			switch queryCount {
			case 1:
				return nil, taskcommon.Retry, "hummer worker evicted", nil
			case 2:
				return nil, taskcommon.None, "task not found on hummer", nil
			default:
				return &pkindexpb.PKScanSortResult{
					Status: merr.Success(),
					CoarseSst: &pkindexpb.SSTRef{
						Id: in.GetOutputSstId(), Size: 1024, NumEntries: 1, MinKey: []byte("a"), MaxKey: []byte("z"),
					},
				}, taskcommon.Finished, "", nil
			}
		}

		// Attempt 1 -> Retry -> drop old + rotate.
		h.sched.stepAll(h.cluster, 1)
		h.sched.stepAll(h.cluster, 1)
		assert.Empty(t, h.sched.snapshotTasks())
		assert.Equal(t, int64(2), h.meta.GetTask(211, logicalID).GetRunId())
		assert.Len(t, h.cluster.droppedTasks, 1, "Retry must best-effort drop old attempt")

		// Attempt 2 -> None -> rotate.
		h.ctrl.ReconcileOnce(ctx, 211)
		h.sched.stepAll(h.cluster, 1)
		h.sched.stepAll(h.cluster, 1)
		assert.Equal(t, int64(3), h.meta.GetTask(211, logicalID).GetRunId())

		// Attempt 3 -> Finished.
		h.ctrl.ReconcileOnce(ctx, 211)
		h.sched.stepAll(h.cluster, 1)
		h.sched.stepAll(h.cluster, 1)
		assert.Equal(t, pkindexpb.PKTaskState_PK_TASK_STATE_FINISHED, h.meta.GetTask(211, logicalID).GetState())
	})

	t.Run("Failed with empty payload rotates and recovers 704 (capped at 3)", func(t *testing.T) {
		h := setupScanning(t, 212)
		logicalID := ScanLogicalID("ch0_10v0", 0)
		queryCount := 0
		h.cluster.onQueryScan = func(_ int64, _ int64, _ *pkindexpb.PKScanSortRequest) (*pkindexpb.PKScanSortResult, taskcommon.State, string, error) {
			queryCount++
			if queryCount <= 2 {
				// Simulate Hummer restart stripping Failed payload.
				return nil, taskcommon.Failed, "hummer lost failed payload", nil
			}
			// Third attempt recovers real typed duplicate PK 704 error!
			return &pkindexpb.PKScanSortResult{
				Status:    merr.Status(merr.WrapErrDuplicatePrimaryKeyMsg("dup pk 99")),
				Retriable: false,
			}, taskcommon.Failed, "dup pk 99", nil
		}

		for range 3 {
			h.ctrl.ReconcileOnce(ctx, 212)
			h.sched.stepAll(h.cluster, 1)
			h.sched.stepAll(h.cluster, 1)
		}
		h.ctrl.ReconcileOnce(ctx, 212)
		job := h.meta.GetJob(212)
		assert.Equal(t, pkindexpb.PKJobState_PK_JOB_STATE_FAILED, job.GetState())
		assert.Equal(t, merr.Code(merr.ErrDuplicatePrimaryKey), job.GetFailCode())
		assert.Equal(t, int64(3), h.meta.GetTask(212, logicalID).GetRunId())
	})

	t.Run("Failed with empty payload stops after maxMissingPayloadRetries=3", func(t *testing.T) {
		h := setupScanning(t, 213)
		h.cluster.onQueryScan = func(_ int64, _ int64, _ *pkindexpb.PKScanSortRequest) (*pkindexpb.PKScanSortResult, taskcommon.State, string, error) {
			return nil, taskcommon.Failed, "always empty payload", nil
		}
		// 3 rotations + 4th empty-payload failure terminates the task.
		for range 4 {
			h.ctrl.ReconcileOnce(ctx, 213)
			h.sched.stepAll(h.cluster, 1)
			h.sched.stepAll(h.cluster, 1)
		}
		h.ctrl.ReconcileOnce(ctx, 213)
		job := h.meta.GetJob(213)
		assert.Equal(t, pkindexpb.PKJobState_PK_JOB_STATE_FAILED, job.GetState())
		assert.Equal(t, merr.Code(merr.ErrServiceInternal), job.GetFailCode())
	})
}

func TestController_DuplicatePKFailFastAllStages(t *testing.T) {
	ctx := context.Background()

	stages := []string{"SCANNING", "MERGING", "PREWARMING", "ACTIVATING"}
	for idx, stage := range stages {
		t.Run(stage, func(t *testing.T) {
			h := newTestHarness(t)
			h.coll.VChannelNames = []string{"ch0_10v0"}
			h.addV3Segment(1, "ch0_10v0", 50, 1)
			ver := &viewpb.DataVersion{StreamingVersion: 1}
			h.dvMgr.Put(10, &viewpb.DataViewOfCollection{
				CollectionId: 10,
				DataVersion:  ver,
				Shards: []*viewpb.DataViewOfShard{{
					Vchannel:   "ch0_10v0",
					Partitions: []*viewpb.DataViewOfPartition{{PartitionId: 100, SegmentIds: []int64{1}, SegmentManifestVersions: []int64{1}}},
				}},
			})
			h.broadcaster.onPrepare = func(ctx context.Context, collID, fieldID, indexID, jobID int64) error {
				return h.ctrl.OnPrepareBackfillAck(ctx, collID, fieldID, indexID, jobID, []VChannelPrepareAck{
					{VChannel: "ch0_10v0", CutTimestamp: 500, AckDataVersion: ver},
				}, 0, "")
			}

			switch stage {
			case "SCANNING":
				h.cluster.onQueryScan = func(_ int64, _ int64, _ *pkindexpb.PKScanSortRequest) (*pkindexpb.PKScanSortResult, taskcommon.State, string, error) {
					return &pkindexpb.PKScanSortResult{
						Status:    merr.Status(merr.WrapErrDuplicatePrimaryKeyMsg("scan dup")),
						Retriable: false,
					}, taskcommon.Failed, "scan dup", nil
				}
			case "MERGING":
				h.cluster.onQueryMerge = func(_ int64, _ int64, _ *pkindexpb.PKRangeMergeRequest) (*pkindexpb.PKRangeMergeResult, taskcommon.State, string, error) {
					return &pkindexpb.PKRangeMergeResult{
						Status:    merr.Status(merr.WrapErrDuplicatePrimaryKeyMsg("merge dup")),
						Retriable: false,
					}, taskcommon.Failed, "merge dup", nil
				}
			case "PREWARMING":
				h.prewarm.failKind = streamingpb.BackfillPrewarmFailKind_BACKFILL_PREWARM_FAIL_KIND_DUPLICATE_PK
				h.prewarm.failReason = "prewarm dup"
			case "ACTIVATING":
				h.broadcaster.onActivate = func(ctx context.Context, collID, _, indexID, jobID int64) error {
					return h.ctrl.OnActivateBackfillAck(ctx, collID, indexID, jobID, commonpb.IndexState_Failed, merr.Code(merr.ErrDuplicatePrimaryKey), "activate dup", nil)
				}
			}

			jobID := int64(300 + idx)
			require.NoError(t, h.ctrl.CreateBackfillJob(ctx, 10, 100, jobID, "pk_dup"))
			for range 12 {
				h.ctrl.ReconcileOnce(ctx, jobID)
				h.sched.stepAll(h.cluster, 1)
				if h.meta.GetJob(jobID).GetState() == pkindexpb.PKJobState_PK_JOB_STATE_FAILED {
					break
				}
			}
			job := h.meta.GetJob(jobID)
			require.Equal(t, pkindexpb.PKJobState_PK_JOB_STATE_FAILED, job.GetState())
			assert.Equal(t, merr.Code(merr.ErrDuplicatePrimaryKey), job.GetFailCode())
			assert.True(t, h.markedFailed)
			assert.Equal(t, 1, h.notifiedFailCount)
			assert.Zero(t, h.dvMgr.activeRefs.Load())
			assert.NotNil(t, h.meta.LatestFailedBackfill(10, "pk_dup"))
		})
	}
}

func TestController_DropCollectionAndDropIndexPreemption(t *testing.T) {
	ctx := context.Background()

	t.Run("DropCollection preempts active job and clears failed record", func(t *testing.T) {
		h := newTestHarness(t)
		h.coll.VChannelNames = []string{"ch0_10v0"}
		h.addV3Segment(1, "ch0_10v0", 10, 1)
		ver := &viewpb.DataVersion{StreamingVersion: 1}
		h.dvMgr.Put(10, &viewpb.DataViewOfCollection{
			CollectionId: 10,
			DataVersion:  ver,
			Shards: []*viewpb.DataViewOfShard{{
				Vchannel:   "ch0_10v0",
				Partitions: []*viewpb.DataViewOfPartition{{PartitionId: 100, SegmentIds: []int64{1}, SegmentManifestVersions: []int64{1}}},
			}},
		})
		h.broadcaster.onPrepare = func(ctx context.Context, collID, fieldID, indexID, jobID int64) error {
			return h.ctrl.OnPrepareBackfillAck(ctx, collID, fieldID, indexID, jobID, []VChannelPrepareAck{
				{VChannel: "ch0_10v0", CutTimestamp: 500, AckDataVersion: ver},
			}, 0, "")
		}

		require.NoError(t, h.ctrl.CreateBackfillJob(ctx, 10, 100, 310, "pk_drop_coll"))
		h.ctrl.ReconcileOnce(ctx, 310)
		h.ctrl.ReconcileOnce(ctx, 310)
		assert.Equal(t, pkindexpb.PKJobState_PK_JOB_STATE_SCANNING, h.meta.GetJob(310).GetState())
		assert.Equal(t, int64(1), h.dvMgr.activeRefs.Load())

		h.mu.Lock()
		h.collCreated = false
		h.mu.Unlock()
		h.ctrl.OnCollectionDropping(10)
		h.ctrl.ReconcileOnce(ctx, 310)

		assert.Nil(t, h.meta.GetJob(310), "dropped collection job/task metadata must be cleaned up")
		assert.Nil(t, h.meta.LatestFailedBackfill(10, "pk_drop_coll"))
		assert.Zero(t, h.dvMgr.activeRefs.Load())
		assert.NotEmpty(t, h.sched.aborted)
		assert.False(t, h.markedFailed, "dropped collection needs no index drop compensation")
		assert.Zero(t, h.notifiedFailCount)
	})

	t.Run("DropIndex preempts active job without compensation loop", func(t *testing.T) {
		h := newTestHarness(t)
		h.coll.VChannelNames = []string{"ch0_10v0"}
		h.addV3Segment(1, "ch0_10v0", 10, 1)
		ver := &viewpb.DataVersion{StreamingVersion: 1}
		h.dvMgr.Put(10, &viewpb.DataViewOfCollection{
			CollectionId: 10,
			DataVersion:  ver,
			Shards: []*viewpb.DataViewOfShard{{
				Vchannel:   "ch0_10v0",
				Partitions: []*viewpb.DataViewOfPartition{{PartitionId: 100, SegmentIds: []int64{1}, SegmentManifestVersions: []int64{1}}},
			}},
		})
		h.broadcaster.onPrepare = func(ctx context.Context, collID, fieldID, indexID, jobID int64) error {
			return h.ctrl.OnPrepareBackfillAck(ctx, collID, fieldID, indexID, jobID, []VChannelPrepareAck{
				{VChannel: "ch0_10v0", CutTimestamp: 500, AckDataVersion: ver},
			}, 0, "")
		}

		require.NoError(t, h.ctrl.CreateBackfillJob(ctx, 10, 100, 311, "pk_drop_idx"))
		h.ctrl.ReconcileOnce(ctx, 311)
		h.ctrl.ReconcileOnce(ctx, 311)
		assert.Equal(t, pkindexpb.PKJobState_PK_JOB_STATE_SCANNING, h.meta.GetJob(311).GetState())

		h.mu.Lock()
		h.indexLive = false
		h.mu.Unlock()
		h.ctrl.OnIndexDropped(10, []int64{311})
		h.ctrl.ReconcileOnce(ctx, 311)

		assert.Equal(t, pkindexpb.PKJobState_PK_JOB_STATE_FAILED, h.meta.GetJob(311).GetState())
		assert.Nil(t, h.meta.LatestFailedBackfill(10, "pk_drop_idx"), "user DropIndex preemption must not surface as DescribeIndex Failed")
		assert.Zero(t, h.dvMgr.activeRefs.Load())
		assert.Zero(t, h.notifiedFailCount)
	})
}

func TestController_CDCSecondarySymmetry(t *testing.T) {
	ctx := context.Background()
	h := newTestHarness(t)
	h.role = replicateutil.RoleSecondary
	h.coll.VChannelNames = []string{"ch0_10v0"}
	ver := &viewpb.DataVersion{StreamingVersion: 1}
	h.dvMgr.Put(10, &viewpb.DataViewOfCollection{CollectionId: 10, DataVersion: ver})

	require.NoError(t, h.ctrl.CreateBackfillJob(ctx, 10, 100, 320, "pk_sec"))
	h.ctrl.ReconcileOnce(ctx, 320) // PENDING -> PREPARING
	// Secondary must NOT broadcast PreparePKIndexBackfill; stays in PREPARING.
	h.ctrl.ReconcileOnce(ctx, 320)
	assert.Zero(t, h.broadcaster.prepCalls)
	assert.Equal(t, pkindexpb.PKJobState_PK_JOB_STATE_PREPARING, h.meta.GetJob(320).GetState())

	// Replicated PreparePKIndexBackfillV2AckCallback arrives.
	require.NoError(t, h.ctrl.OnPrepareBackfillAck(ctx, 10, 100, 320, 320, []VChannelPrepareAck{
		{VChannel: "ch0_10v0", CutTimestamp: 600, AckDataVersion: ver},
	}, 0, ""))
	h.ctrl.ReconcileOnce(ctx, 320) // PREPARING -> INSTALLING (0-seg)
	h.ctrl.ReconcileOnce(ctx, 320) // INSTALLING -> PREWARMING
	h.ctrl.ReconcileOnce(ctx, 320) // PREWARMING caught up, stays PREWARMING waiting for replicated Activate!
	assert.Zero(t, h.broadcaster.actCalls)
	assert.Equal(t, pkindexpb.PKJobState_PK_JOB_STATE_PREWARMING, h.meta.GetJob(320).GetState())

	// Replicated ActivatePKIndexV2AckCallback arrives -> completes cleanly!
	require.NoError(t, h.ctrl.OnActivateBackfillAck(ctx, 10, 320, 320, commonpb.IndexState_Finished, 0, "", []string{"ch0_10v0"}))
	h.ctrl.ReconcileOnce(ctx, 320)
	assert.Equal(t, pkindexpb.PKJobState_PK_JOB_STATE_COMPLETED, h.meta.GetJob(320).GetState())
	assert.Zero(t, h.dvMgr.activeRefs.Load())

	t.Run("deferred secondary activation still drives StartBackfillPrewarm to CAUGHT_UP", func(t *testing.T) {
		h2 := newTestHarness(t)
		h2.role = replicateutil.RoleSecondary
		h2.coll.VChannelNames = []string{"ch0_10v0"}
		v2 := &viewpb.DataVersion{StreamingVersion: 2}
		h2.dvMgr.Put(10, &viewpb.DataViewOfCollection{CollectionId: 10, DataVersion: v2})

		h2.prewarm.queryStates = map[string][]streamingpb.BackfillPrewarmState{
			"ch0_10v0": {
				streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_REPLAYING,
				streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_CAUGHT_UP,
			},
		}

		require.NoError(t, h2.ctrl.CreateBackfillJob(ctx, 10, 100, 321, "pk_sec_deferred"))
		h2.ctrl.ReconcileOnce(ctx, 321) // PENDING -> PREPARING
		require.NoError(t, h2.ctrl.OnPrepareBackfillAck(ctx, 10, 100, 321, 321, []VChannelPrepareAck{
			{VChannel: "ch0_10v0", CutTimestamp: 610, AckDataVersion: v2},
		}, 0, ""))
		// Replicated ActivatePKIndex arrives early before Secondary installs or prewarms!
		require.NoError(t, h2.ctrl.OnActivateBackfillAck(ctx, 10, 321, 321, commonpb.IndexState_Finished, 0, "", []string{"ch0_10v0"}))

		h2.ctrl.ReconcileOnce(ctx, 321) // PREPARING -> INSTALLING (0-seg)
		h2.ctrl.ReconcileOnce(ctx, 321) // INSTALLING -> PREWARMING
		h2.ctrl.ReconcileOnce(ctx, 321) // PREWARMING starts prewarm; still REPLAYING so MUST NOT complete yet!
		assert.Equal(t, 1, h2.prewarm.startCalls, "secondary must call StartBackfillPrewarm even when Activate already arrived")
		assert.Equal(t, pkindexpb.PKJobState_PK_JOB_STATE_PREWARMING, h2.meta.GetJob(321).GetState())

		// Once SN prewarm reaches CAUGHT_UP (triggering maybePromoteDeferredSecondaryLocked), job completes!
		h2.ctrl.ReconcileOnce(ctx, 321)
		assert.Equal(t, pkindexpb.PKJobState_PK_JOB_STATE_COMPLETED, h2.meta.GetJob(321).GetState())
		assert.Zero(t, h2.broadcaster.actCalls)
		assert.Zero(t, h2.dvMgr.activeRefs.Load())
	})

	t.Run("Primary ActivatePKIndex NOT_PREWARMED transitions terminally to FAILED without re-broadcasting", func(t *testing.T) {
		h3 := newTestHarness(t)
		h3.coll.VChannelNames = []string{"ch0_10v0"}
		v3 := &viewpb.DataVersion{StreamingVersion: 3}
		h3.dvMgr.Put(10, &viewpb.DataViewOfCollection{CollectionId: 10, DataVersion: v3})
		h3.broadcaster.onPrepare = func(ctx context.Context, collID, fieldID, indexID, jobID int64) error {
			return h3.ctrl.OnPrepareBackfillAck(ctx, collID, fieldID, indexID, jobID, []VChannelPrepareAck{
				{VChannel: "ch0_10v0", CutTimestamp: 700, AckDataVersion: v3},
			}, 0, "")
		}
		h3.broadcaster.onActivate = func(ctx context.Context, collID, _, indexID, jobID int64) error {
			return h3.ctrl.OnActivateBackfillAck(ctx, collID, indexID, jobID,
				commonpb.IndexState_Failed, merr.Code(merr.ErrServiceNotReady), "vchannel was not prewarmed", nil)
		}

		require.NoError(t, h3.ctrl.CreateBackfillJob(ctx, 10, 100, 322, "pk_not_prewarmed"))
		h3.ctrl.ReconcileOnce(ctx, 322) // PENDING -> PREPARING
		h3.ctrl.ReconcileOnce(ctx, 322) // PREPARING -> INSTALLING
		h3.ctrl.ReconcileOnce(ctx, 322) // INSTALLING -> PREWARMING
		h3.ctrl.ReconcileOnce(ctx, 322) // PREWARMING -> ACTIVATING
		h3.ctrl.ReconcileOnce(ctx, 322) // ACTIVATING -> FAILED via NOT_PREWARMED

		job := h3.meta.GetJob(322)
		assert.Equal(t, pkindexpb.PKJobState_PK_JOB_STATE_FAILED, job.GetState())
		assert.Equal(t, merr.Code(merr.ErrServiceNotReady), job.GetFailCode())
		assert.Equal(t, 1, h3.broadcaster.actCalls)
		assert.Zero(t, h3.dvMgr.activeRefs.Load())
		assert.NotNil(t, h3.meta.LatestFailedBackfill(10, "pk_not_prewarmed"))

		// Subsequent reconcile must NEVER re-broadcast ActivatePKIndex.
		h3.ctrl.ReconcileOnce(ctx, 322)
		assert.Equal(t, 1, h3.broadcaster.actCalls)
	})
}

// --- GC Safety Test during Backfill MERGING ---

type gcMemMetaStore struct {
	mu   sync.Mutex
	data map[string]string
}

func (s *gcMemMetaStore) Load(_ context.Context, key string) (string, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.data[key]
	return v, ok, nil
}

func (s *gcMemMetaStore) MultiLoad(_ context.Context, keys []string) ([]string, []bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	vals := make([]string, len(keys))
	found := make([]bool, len(keys))
	for i, k := range keys {
		vals[i], found[i] = s.data[k]
	}
	return vals, found, nil
}

func (s *gcMemMetaStore) Save(_ context.Context, saves map[string]string, _ ...predicates.Predicate) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for k, v := range saves {
		s.data[k] = v
	}
	return nil
}

func (s *gcMemMetaStore) List(_ context.Context, prefix string) ([]string, []string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var keys, vals []string
	for k, v := range s.data {
		if strings.HasPrefix(k, prefix) {
			keys = append(keys, k)
			vals = append(vals, v)
		}
	}
	return keys, vals, nil
}

func (s *gcMemMetaStore) Remove(_ context.Context, keys []string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, k := range keys {
		delete(s.data, k)
	}
	return nil
}

type gcMemObj struct {
	data    []byte
	modTime time.Time
}

type gcMemObjStore struct {
	mu      sync.Mutex
	objects map[string]gcMemObj
}

func (s *gcMemObjStore) Write(_ context.Context, key string, data []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.objects[key] = gcMemObj{data: slices.Clone(data), modTime: time.Now()}
	return nil
}

func (s *gcMemObjStore) Read(_ context.Context, key string) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	o, ok := s.objects[key]
	if !ok {
		return nil, pkindex.ErrCorrupted
	}
	return o.data, nil
}

func (s *gcMemObjStore) Walk(_ context.Context, prefix string, fn func(string, time.Time) bool) error {
	s.mu.Lock()
	var keys []string
	for k := range s.objects {
		if strings.HasPrefix(k, prefix) {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	snapshot := make([]gcMemObj, len(keys))
	for i, k := range keys {
		snapshot[i] = s.objects[k]
	}
	s.mu.Unlock()
	for i, k := range keys {
		if !fn(k, snapshot[i].modTime) {
			break
		}
	}
	return nil
}

func (s *gcMemObjStore) MultiRemove(_ context.Context, keys []string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, k := range keys {
		delete(s.objects, k)
	}
	return nil
}

func TestPKIndexGCNoopDuringBackfillMerging(t *testing.T) {
	ctx := context.Background()
	rootPath := "files"
	const (
		collID  = int64(10)
		indexID = int64(200)
		jobID   = int64(200)
		vc      = "ch0_10v0"
	)

	jobKV := newMemMetaKV()
	jobMeta := NewMeta(jobKV, func() time.Duration { return time.Hour })
	require.NoError(t, jobMeta.CreateJob(ctx, &pkindexpb.PKUniqueJobMeta{
		JobId:        jobID,
		Mode:         pkindexpb.PKJobMode_PK_JOB_MODE_BACKFILL,
		State:        pkindexpb.PKJobState_PK_JOB_STATE_MERGING,
		CollectionId: collID,
		IndexId:      indexID,
		IndexName:    "pk_idx",
	}))

	oldTime := time.Now().Add(-24 * time.Hour)
	stagingKey := pkindex.SSTKey(pkindex.StagingSSTBasePath(rootPath, collID, jobID, vc, pkindex.StagingModeBackfill), 101)
	rBaseKey := pkindex.SSTKey(pkindex.SSTBasePath(rootPath, collID, indexID, vc), 201)

	objStore := &gcMemObjStore{
		objects: map[string]gcMemObj{
			stagingKey: {data: []byte("coarse"), modTime: oldTime},
			rBaseKey:   {data: []byte("rbase"), modTime: oldTime},
		},
	}
	metaStore := &gcMemMetaStore{data: map[string]string{}}
	mgr := manifest.New(metaStore, objStore, rootPath)

	g, err := pkindexgc.New(metaStore, objStore, rootPath, pkindexgc.Config{
		Interval:         time.Minute,
		Grace:            pkindexgc.MinGrace,
		RetainVersions:   2,
		RetainDuration:   time.Hour,
		DropTolerance:    time.Minute,
		MissingTolerance: time.Minute,
	}, mgr, nil, nil)
	require.NoError(t, err)
	g.EnableDroppedIndexGC(pkindexgc.IndexDeps{
		IndexPresence: func(cID, iID int64) pkindexgc.IndexPresence {
			if cID == collID && iID == indexID {
				return pkindexgc.IndexLive // InProgress backfill index is live!
			}
			return pkindexgc.IndexMissing
		},
		HasCollection:    func(_ context.Context, _ int64) (bool, error) { return true, nil },
		CollectionPaused: func(int64) bool { return false },
	}, mgr)
	g.EnableStagingGC(pkindexgc.StagingDeps{
		JobAlive:         jobMeta.JobAlive,
		CollectionPaused: func(int64) bool { return false },
	})

	// While job is MERGING: neither Coarse-SST nor R_base SST may be deleted!
	require.NoError(t, g.RunOnce(ctx))
	assert.Contains(t, objStore.objects, stagingKey, "staging Coarse-SST must be preserved while JobAlive==true")
	assert.Contains(t, objStore.objects, rBaseKey, "R_base SST must be preserved during MERGING (no manifest pointer yet, index is IndexLive)")

	// Once job transitions to FAILED: JobAlive==false so abandoned staging is reclaimed!
	failedJob := jobMeta.GetJob(jobID)
	failedJob.State = pkindexpb.PKJobState_PK_JOB_STATE_FAILED
	require.NoError(t, jobMeta.SaveJob(ctx, failedJob))
	require.NoError(t, g.RunOnce(ctx))
	assert.NotContains(t, objStore.objects, stagingKey, "abandoned staging object must be reclaimed once job is terminal")
}

func TestController_TerminalCleanupRetryAndRestartRecovery(t *testing.T) {
	ctx := context.Background()

	t.Run("transient MarkIndexFailed failure is retried by loop ticker until index is dropped", func(t *testing.T) {
		h := newTestHarness(t)
		h.cfg.ReconcileInterval = 15 * time.Millisecond
		h.markFailedErr = merr.WrapErrServiceUnavailableMsg("etcd temporarily unavailable")

		require.NoError(t, h.meta.CreateJob(ctx, &pkindexpb.PKUniqueJobMeta{
			JobId:        200,
			Mode:         pkindexpb.PKJobMode_PK_JOB_MODE_BACKFILL,
			State:        pkindexpb.PKJobState_PK_JOB_STATE_SCANNING,
			CollectionId: 10,
			IndexId:      200,
			IndexName:    "pk_idx",
			FieldId:      100,
		}))
		// Initial failure persists FAILED, attempts MarkIndexFailed which fails
		// transiently, and must NOT notify dropFailedPKIndex yet.
		h.ctrl.failJob(ctx, h.meta.GetJob(200), merr.Code(merr.ErrDuplicatePrimaryKey), "dup pk")
		h.mu.Lock()
		assert.False(t, h.markedFailed)
		assert.Zero(t, h.notifiedFailCount)
		h.mu.Unlock()

		// Clear transient error and start the reconcile loop: ticker must re-enqueue
		// the FAILED backfill job because isIndexLive is still true.
		h.ctrl.Start()
		defer h.ctrl.Close()

		h.mu.Lock()
		h.markFailedErr = nil
		h.mu.Unlock()

		require.Eventually(t, func() bool {
			h.mu.Lock()
			defer h.mu.Unlock()
			return h.markedFailed && h.notifiedFailCount >= 1
		}, 2*time.Second, 10*time.Millisecond, "ticker must retry CleanupOnFail for FAILED backfill with live InProgress index")
	})

	t.Run("Reload recovers FAILED backfill left with live InProgress index after crash", func(t *testing.T) {
		h := newTestHarness(t)
		require.NoError(t, h.meta.CreateJob(ctx, &pkindexpb.PKUniqueJobMeta{
			JobId:        201,
			Mode:         pkindexpb.PKJobMode_PK_JOB_MODE_BACKFILL,
			State:        pkindexpb.PKJobState_PK_JOB_STATE_FAILED,
			CollectionId: 10,
			IndexId:      201,
			IndexName:    "pk_idx",
			FieldId:      100,
			FailCode:     merr.Code(merr.ErrDuplicatePrimaryKey),
			FailReason:   "duplicate primary key",
		}))

		// Simulate DataCoord restart: rebuild Controller, call Reload() + Start().
		h.meta = NewMeta(h.kv, func() time.Duration { return time.Hour })
		h.rebuildController()
		require.NoError(t, h.ctrl.Reload(ctx))
		h.ctrl.Start()
		defer h.ctrl.Close()

		require.Eventually(t, func() bool {
			h.mu.Lock()
			defer h.mu.Unlock()
			return h.markedFailed && h.notifiedFailCount >= 1
		}, 2*time.Second, 10*time.Millisecond, "Reload must enqueue FAILED backfill whose index is still live")
	})

	t.Run("Reload cleans up terminal job belonging to dropped collection", func(t *testing.T) {
		h := newTestHarness(t)
		require.NoError(t, h.meta.CreateJob(ctx, &pkindexpb.PKUniqueJobMeta{
			JobId:        202,
			Mode:         pkindexpb.PKJobMode_PK_JOB_MODE_BACKFILL,
			State:        pkindexpb.PKJobState_PK_JOB_STATE_COMPLETED,
			CollectionId: 10,
			IndexId:      202,
			IndexName:    "pk_idx",
		}))
		h.collCreated = false

		h.meta = NewMeta(h.kv, func() time.Duration { return time.Hour })
		h.rebuildController()
		require.NoError(t, h.ctrl.Reload(ctx))
		h.ctrl.Start()
		defer h.ctrl.Close()

		require.Eventually(t, func() bool {
			return h.meta.GetJob(202) == nil
		}, 2*time.Second, 10*time.Millisecond, "Reload must clean up terminal job metadata for dropped collections")
	})
}

func TestController_EmptyVarCharPKAndEmptySplitKeyGuard(t *testing.T) {
	ctx := context.Background()

	// validateRBaseOutputs accepts legal empty VarChar PK "" (encoded []byte{}).
	require.NoError(t, validateRBaseOutputs("ch0_10v0", []*pkindexpb.SSTRef{
		{Id: 1, SortedRunId: 1, NumEntries: 10, Size: 256, MinKey: []byte{}, MaxKey: []byte("m")},
		{Id: 2, SortedRunId: 1, NumEntries: 5, Size: 128, MinKey: []byte("n"), MaxKey: []byte("z")},
	}))
	// Single-key table holding only "".
	require.NoError(t, validateRBaseOutputs("ch0_10v0", []*pkindexpb.SSTRef{
		{Id: 3, SortedRunId: 1, NumEntries: 1, Size: 64, MinKey: []byte{}, MaxKey: []byte{}},
	}))
	// Non-positive entries/size still rejected.
	require.ErrorIs(t, validateRBaseOutputs("ch0_10v0", []*pkindexpb.SSTRef{
		{Id: 4, SortedRunId: 1, NumEntries: 0, Size: 64, MinKey: []byte("a"), MaxKey: []byte("b")},
	}), merr.ErrDataIntegrity)

	// Empty split key in PKPlanSplitResult is rejected with ErrDataIntegrity.
	h := newTestHarness(t)
	require.NoError(t, h.meta.CreateJob(ctx, &pkindexpb.PKUniqueJobMeta{
		JobId:        210,
		Mode:         pkindexpb.PKJobMode_PK_JOB_MODE_BACKFILL,
		State:        pkindexpb.PKJobState_PK_JOB_STATE_PLANNING_SPLIT,
		CollectionId: 10,
		IndexId:      210,
		IndexName:    "pk_idx",
		Vchannels:    map[string]*pkindexpb.VChannelJobState{"ch0_10v0": {Vchannel: "ch0_10v0"}},
	}))
	tm := &pkindexpb.PKTaskMeta{
		LogicalId:     SplitLogicalID("ch0_10v0"),
		JobId:         210,
		Vchannel:      "ch0_10v0",
		Kind:          pkindexpb.PKTaskKind_PK_TASK_KIND_PLAN_SPLIT,
		AttemptTaskId: 5001,
		RunId:         1,
		State:         pkindexpb.PKTaskState_PK_TASK_STATE_IN_PROGRESS,
		NodeId:        1,
		TaskSlot:      1,
		Detail:        &pkindexpb.PKTaskMeta_PlanSplit{PlanSplit: &pkindexpb.PlanSplitTaskMeta{TargetReducers: 2}},
	}
	require.NoError(t, h.meta.SaveTasks(ctx, tm))
	runner := newAttemptRunner(h.ctrl, tm, 1)
	runner.publishFinished(ctx, h.cluster, 1, nil, &pkindexpb.PKPlanSplitResult{
		Status:            merr.Success(),
		EffectiveReducers: 2,
		SplitKeys:         [][]byte{{}},
	}, nil)

	updated := h.meta.GetTask(210, SplitLogicalID("ch0_10v0"))
	require.NotNil(t, updated)
	assert.Equal(t, pkindexpb.PKTaskState_PK_TASK_STATE_FAILED, updated.GetState())
	assert.Equal(t, merr.Code(merr.ErrDataIntegrity), updated.GetFailCode())
}

func TestController_MultiShardPrewarmSelfHealsAfterSNRestart(t *testing.T) {
	ctx := context.Background()
	h := newTestHarness(t)

	// Pass 1: vc0 is CAUGHT_UP, vc1 is still REPLAYING.
	// Pass 2 (vc0's SN restarted while vc1 caught up!): vc0 drops back to
	// LOADING_BASE, vc1 reaches CAUGHT_UP -> job MUST stay in PREWARMING and
	// clear vc0.Prewarmed rather than prematurely advancing to ACTIVATING.
	// Pass 3: both vc0 and vc1 are CAUGHT_UP -> job advances to ACTIVATING!
	h.prewarm.queryStates["ch0_10v0"] = []streamingpb.BackfillPrewarmState{
		streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_CAUGHT_UP,
		streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_LOADING_BASE,
		streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_CAUGHT_UP,
	}
	h.prewarm.queryStates["ch1_10v1"] = []streamingpb.BackfillPrewarmState{
		streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_REPLAYING,
		streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_CAUGHT_UP,
		streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_CAUGHT_UP,
	}

	require.NoError(t, h.meta.CreateJob(ctx, &pkindexpb.PKUniqueJobMeta{
		JobId:        220,
		Mode:         pkindexpb.PKJobMode_PK_JOB_MODE_BACKFILL,
		State:        pkindexpb.PKJobState_PK_JOB_STATE_PREWARMING,
		CollectionId: 10,
		IndexId:      220,
		IndexName:    "pk_idx",
		FieldId:      100,
		Vchannels: map[string]*pkindexpb.VChannelJobState{
			"ch0_10v0": {Vchannel: "ch0_10v0", CutTimestamp: 100, ManifestInstalled: true},
			"ch1_10v1": {Vchannel: "ch1_10v1", CutTimestamp: 100, ManifestInstalled: true},
		},
	}))

	// Pass 1: vc0 caught up, vc1 replaying.
	h.ctrl.ReconcileOnce(ctx, 220)
	job := h.meta.GetJob(220)
	require.Equal(t, pkindexpb.PKJobState_PK_JOB_STATE_PREWARMING, job.GetState())
	assert.True(t, job.GetVchannels()["ch0_10v0"].GetPrewarmed())
	assert.False(t, job.GetVchannels()["ch1_10v1"].GetPrewarmed())

	// Pass 2: vc0 restarted (LOADING_BASE), vc1 caught up -> must stay PREWARMING and clear vc0.Prewarmed.
	h.ctrl.ReconcileOnce(ctx, 220)
	job = h.meta.GetJob(220)
	require.Equal(t, pkindexpb.PKJobState_PK_JOB_STATE_PREWARMING, job.GetState())
	assert.False(t, job.GetVchannels()["ch0_10v0"].GetPrewarmed())
	assert.True(t, job.GetVchannels()["ch1_10v1"].GetPrewarmed())
	assert.Zero(t, h.broadcaster.actCalls, "must not broadcast ActivatePKIndex while restarted vc0 is reloading")

	// Pass 3: both vc0 and vc1 simultaneously CAUGHT_UP -> advances to ACTIVATING!
	h.ctrl.ReconcileOnce(ctx, 220)
	job = h.meta.GetJob(220)
	require.Equal(t, pkindexpb.PKJobState_PK_JOB_STATE_ACTIVATING, job.GetState())
	assert.True(t, job.GetVchannels()["ch0_10v0"].GetPrewarmed())
	assert.True(t, job.GetVchannels()["ch1_10v1"].GetPrewarmed())
}

func TestController_ClearFailedBackfillAndPermanentInstallErr(t *testing.T) {
	ctx := context.Background()

	t.Run("CreateBackfillJob clears prior failed backfill metadata", func(t *testing.T) {
		h := newTestHarness(t)
		require.NoError(t, h.meta.CreateJob(ctx, &pkindexpb.PKUniqueJobMeta{
			JobId:        150,
			Mode:         pkindexpb.PKJobMode_PK_JOB_MODE_BACKFILL,
			State:        pkindexpb.PKJobState_PK_JOB_STATE_FAILED,
			CollectionId: 10,
			IndexId:      150,
			IndexName:    "pk_idx",
			FailCode:     merr.Code(merr.ErrDuplicatePrimaryKey),
			FailReason:   "old dup",
		}))
		require.NotNil(t, h.meta.GetJob(150))

		require.NoError(t, h.ctrl.CreateBackfillJob(ctx, 10, 100, 151, "pk_idx"))
		assert.Nil(t, h.meta.GetJob(150), "prior failed backfill metadata must be cleared when a new CreateBackfillJob starts")
		assert.NotNil(t, h.meta.GetJob(151))
	})

	t.Run("permanent storage error in stepInstalling fails fast without masking to ErrServiceUnavailable", func(t *testing.T) {
		h := newTestHarness(t)
		h.installer.err = pkindex.MarkRemote(merr.WrapErrIoPermissionDenied("bucket/key", fmt.Errorf("access denied")), "write manifest body")
		require.Error(t, h.installer.err)
		require.NoError(t, h.meta.CreateJob(ctx, &pkindexpb.PKUniqueJobMeta{
			JobId:        230,
			Mode:         pkindexpb.PKJobMode_PK_JOB_MODE_BACKFILL,
			State:        pkindexpb.PKJobState_PK_JOB_STATE_INSTALLING,
			CollectionId: 10,
			IndexId:      230,
			IndexName:    "pk_idx",
			FieldId:      100,
			Vchannels: map[string]*pkindexpb.VChannelJobState{
				"ch0_10v0": {Vchannel: "ch0_10v0", CutTimestamp: 100},
			},
		}))

		h.ctrl.ReconcileOnce(ctx, 230)
		job := h.meta.GetJob(230)
		require.Equal(t, pkindexpb.PKJobState_PK_JOB_STATE_FAILED, job.GetState())
		assert.Equal(t, merr.Code(merr.ErrIoPermissionDenied), job.GetFailCode())
	})
}

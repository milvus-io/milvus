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

package index

import (
	"cmp"
	"context"
	"fmt"
	sio "io"
	"math"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/apache/arrow/go/v17/parquet/file"
	"github.com/apache/arrow/go/v17/parquet/pqarrow"
	"github.com/cockroachdb/errors"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/metastore/kv/binlog"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/clusteringindex"
	"github.com/milvus-io/milvus/internal/util/clusterparquet"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const (
	refreshScoreConcurrency = 8
	refreshTakeBatchRows    = 16384
	refreshTakeParallelism  = 4

	defaultRefreshSplitSampleBudgetBytes = 64 * 1024 * 1024
	minRefreshSplitSampleBudgetBytes     = 16 * 1024 * 1024
	maxRefreshSplitSampleBudgetBytes     = 128 * 1024 * 1024
	refreshSplitMinRowsPerTarget         = 256
	refreshSplitMaxRowsPerTarget         = 16384
	refreshScalarSplitMinSamples         = 1024
	refreshScalarSplitMaxSamples         = 65536
)

// splitMix64RNG is a fast, deterministic 64-bit PRNG for reproducible Algorithm-R reservoir sampling.
type splitMix64RNG struct {
	state uint64
}

func newSplitMix64RNG(seed uint64) splitMix64RNG {
	if seed == 0 {
		seed = 0x9e3779b97f4a7c15
	}
	return splitMix64RNG{state: seed}
}

func (r *splitMix64RNG) nextUint64() uint64 {
	r.state += 0x9e3779b97f4a7c15
	z := r.state
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}

func (r *splitMix64RNG) int63n(n int64) int64 {
	if n <= 1 {
		return 0
	}
	un := uint64(n)
	limit := ^uint64(0) - (^uint64(0) % un)
	for {
		v := r.nextUint64()
		if v < limit {
			return int64(v % un)
		}
	}
}

func (t *clusterRefreshTask) splitSampleBudgetBytes() int64 {
	if t != nil && t.resource.Memory > 0 {
		scaled := t.resource.Memory / 8
		return min(int64(maxRefreshSplitSampleBudgetBytes), max(int64(minRefreshSplitSampleBudgetBytes), scaled))
	}
	return defaultRefreshSplitSampleBudgetBytes
}

func scalarSampleValueBytes(v any) int64 {
	if s, ok := v.(string); ok {
		return int64(len(s)) + 32
	}
	return 24
}

var _ Task = (*clusterRefreshTask)(nil)

type clusterRefreshTask struct {
	ident         string
	ctx           context.Context
	cancel        context.CancelFunc
	req           *workerpb.ClusterRefreshRequest
	tr            *timerecord.TimeRecorder
	cm            storage.ChunkManager
	manager       *TaskManager
	info          *ClusterRefreshTaskInfo
	pluginContext *indexcgopb.StoragePluginContext
	resource      taskcommon.Resource
}

func NewClusterRefreshTask(
	ctx context.Context,
	cancel context.CancelFunc,
	req *workerpb.ClusterRefreshRequest,
	cm storage.ChunkManager,
	manager *TaskManager,
	info *ClusterRefreshTaskInfo,
	pluginContext *indexcgopb.StoragePluginContext,
	resource taskcommon.Resource,
) *clusterRefreshTask {
	return &clusterRefreshTask{
		ident:         fmt.Sprintf("%s/%d", req.GetClusterID(), req.GetTaskId()),
		ctx:           ctx,
		cancel:        cancel,
		req:           req,
		cm:            cm,
		manager:       manager,
		info:          info,
		pluginContext: pluginContext,
		resource:      resource,
		tr:            timerecord.NewTimeRecorder(fmt.Sprintf("ClusterRefresh ClusterID: %s, TaskID: %d", req.GetClusterID(), req.GetTaskId())),
	}
}

func (t *clusterRefreshTask) Ctx() context.Context             { return t.ctx }
func (t *clusterRefreshTask) Name() string                     { return t.ident }
func (t *clusterRefreshTask) GetSlot() int64                   { return t.req.GetTaskSlot() }
func (t *clusterRefreshTask) GetResource() taskcommon.Resource { return t.resource }
func (t *clusterRefreshTask) IsVectorIndex() bool              { return false }

func (t *clusterRefreshTask) OnEnqueue(ctx context.Context) error {
	t.tr.RecordSpan()
	mlog.Info(ctx, "clusterRefreshTask enqueued",
		mlog.String("clusterID", t.req.GetClusterID()),
		mlog.FieldTaskID(t.req.GetTaskId()))
	return nil
}

func (t *clusterRefreshTask) PreExecute(ctx context.Context) error {
	t.tr.RecordSpan()
	scope := t.req.GetExpectedSnapshot().GetScope()
	mlog.Info(ctx, "Begin to prepare cluster refresh task",
		mlog.String("clusterID", t.req.GetClusterID()),
		mlog.FieldTaskID(t.req.GetTaskId()),
		mlog.FieldCollectionID(scope.GetCollectionId()),
		mlog.FieldPartitionID(scope.GetPartitionId()),
		mlog.FieldFieldID(scope.GetFieldId()))
	return nil
}

func (t *clusterRefreshTask) Execute(ctx context.Context) error {
	if err := t.executeClusterRefresh(ctx); err != nil {
		mlog.Error(ctx, "failed to refresh cluster stats",
			mlog.FieldTaskID(t.req.GetTaskId()), mlog.Err(err))
		return err
	}
	mlog.Info(ctx, "cluster refresh done",
		mlog.FieldTaskID(t.req.GetTaskId()),
		mlog.Int64("costMs", t.tr.RecordSpan().Milliseconds()))
	return nil
}

func (t *clusterRefreshTask) PostExecute(ctx context.Context) error {
	t.tr.Elapse("cluster refresh task done")
	return nil
}

func (t *clusterRefreshTask) SetState(state indexpb.JobState, failReason string) {
	t.manager.StoreClusterRefreshTaskState(t.req.GetClusterID(), t.req.GetTaskId(), t.info, state, failReason)
}

func (t *clusterRefreshTask) GetState() indexpb.JobState {
	return t.manager.LoadClusterRefreshTaskState(t.req.GetClusterID(), t.req.GetTaskId())
}

func (t *clusterRefreshTask) Reset() {
	t.ident = ""
	t.ctx = nil
	t.cancel = nil
	t.req = nil
	t.tr = nil
	t.manager = nil
	t.cm = nil
	t.pluginContext = nil
}

func (t *clusterRefreshTask) appendPluginContextOpt(opts []storage.RwOption) []storage.RwOption {
	if t != nil && t.pluginContext != nil {
		return append(opts, storage.WithPluginContext(t.pluginContext))
	}
	return opts
}

func encodeTypedFloat32VectorInto(dst []byte, dtype schemapb.DataType, vec []float32) {
	switch dtype {
	case schemapb.DataType_FloatVector:
		copy(dst, typeutil.Float32ArrayToBytes(vec))
	case schemapb.DataType_Float16Vector:
		copy(dst, typeutil.Float32ArrayToFloat16Bytes(vec))
	case schemapb.DataType_BFloat16Vector:
		copy(dst, typeutil.Float32ArrayToBFloat16Bytes(vec))
	}
}

func resolveTTLField(schema *schemapb.CollectionSchema) *schemapb.FieldSchema {
	if schema == nil {
		return nil
	}
	ttlFieldName := ""
	for _, pair := range schema.GetProperties() {
		if pair.GetKey() == common.CollectionTTLFieldKey {
			ttlFieldName = pair.GetValue()
			break
		}
	}
	if ttlFieldName == "" {
		return nil
	}
	for _, f := range schema.GetFields() {
		if f.GetName() == ttlFieldName {
			return f
		}
	}
	return nil
}

// refreshMutableState holds the in-memory evolution state across Steps 1..4 of ClusterStatsRefresh.
type refreshMutableState struct {
	isVector        bool
	dtype           schemapb.DataType
	metricType      string
	dim             int64
	version         int64
	nextVer         int64
	nextVer32       int32
	nextSplitGID    int64
	splitGIDLimit   int64
	maxActiveGroups int
	maxTotalGroups  int

	groups    []*clusteringpb.GroupState
	centroids []clusterutil.CentroidRow // empty for Scalar

	// Count from the same mask used for assignment, including group-level disables.
	writableCentroids int

	operations []string
	opSeen     map[string]bool

	// sampledBytes accumulates vector bytes read in Step 3; take/stream/skipped track segment I/O mode.
	sampledBytes int64
	takeSegs     int
	streamSegs   int
	skippedSegs  int
}

func (s *refreshMutableState) addOp(op string) {
	if s.opSeen == nil {
		s.opSeen = make(map[string]bool, 8)
	}
	if !s.opSeen[op] {
		s.opSeen[op] = true
		s.operations = append(s.operations, op)
	}
}

func (s *refreshMutableState) allocNextGroupID() (int64, error) {
	if s.nextSplitGID <= 0 {
		return 0, merr.WrapErrDataIntegrityMsg("missing pre-allocated split_group_id_begin")
	}
	if s.splitGIDLimit > 0 && s.nextSplitGID >= s.splitGIDLimit {
		return 0, merr.WrapErrDataIntegrityMsg(
			"exhausted pre-allocated split_group_id window (next=%d, limit=%d)",
			s.nextSplitGID, s.splitGIDLimit,
		)
	}
	for _, g := range s.groups {
		if g.GetGroupId() >= s.nextSplitGID {
			return 0, merr.WrapErrDataIntegrityMsg(
				"next split group_id %d collides with existing group_id %d",
				s.nextSplitGID, g.GetGroupId(),
			)
		}
	}
	id := s.nextSplitGID
	s.nextSplitGID++
	return id, nil
}

func (s *refreshMutableState) findGroup(gid int64) *clusteringpb.GroupState {
	for _, g := range s.groups {
		if g.GetGroupId() == gid {
			return g
		}
	}
	return nil
}

func (s *refreshMutableState) normalWritableGroups() []*clusteringpb.GroupState {
	out := make([]*clusteringpb.GroupState, 0, len(s.groups))
	for _, g := range s.groups {
		if !g.GetIsNullGroup() && g.GetDisableVersion() == 0 {
			out = append(out, g)
		}
	}
	return out
}

func (s *refreshMutableState) normalWritableGroupCount() int {
	n := 0
	for _, g := range s.groups {
		if !g.GetIsNullGroup() && g.GetDisableVersion() == 0 {
			n++
		}
	}
	return n
}

func (s *refreshMutableState) activeWritableGroupCount() int {
	n := 0
	for _, g := range s.groups {
		if g.GetDisableVersion() == 0 {
			n++
		}
	}
	return n
}

func (s *refreshMutableState) groupHasCentroidLineage(gid int64, unlockedCIDs map[clusterutil.ClusterKey]bool) bool {
	for i := range s.centroids {
		c := &s.centroids[i]
		if c.GroupID == gid && (c.FromLocalID != 0 || unlockedCIDs[clusterutil.ClusterKey{GroupID: gid, ClusterID: c.ClusterLocalID}]) {
			return true
		}
	}
	return false
}

func (s *refreshMutableState) writableCentroidIndices(gid int64) []int {
	var idx []int
	for i := range s.centroids {
		if s.centroids[i].GroupID == gid && s.centroids[i].DisableVersion == 0 {
			idx = append(idx, i)
		}
	}
	return idx
}

func (s *refreshMutableState) writableCentroidCount(gid int64) int {
	n := 0
	for i := range s.centroids {
		if s.centroids[i].GroupID == gid && s.centroids[i].DisableVersion == 0 {
			n++
		}
	}
	return n
}

func (s *refreshMutableState) totalNormalValidRows() int64 {
	var total int64
	for i := range s.centroids {
		if s.centroids[i].RowCount > 0 {
			total += s.centroids[i].RowCount
		}
	}
	return total
}

func (s *refreshMutableState) targetCentroidMetrics() (kStar int, lTarget float64) {
	dcCfg := &paramtable.Get().DataCoordCfg
	exp := dcCfg.ClusterIndexVectorCentroidGrowthExponent.GetAsFloat()
	minK := dcCfg.ClusterIndexVectorMinCentroids.GetAsInt()
	maxK := dcCfg.ClusterIndexVectorMaxCentroids.GetAsInt()
	validRows := s.totalNormalValidRows()
	kStar = clusterutil.TargetCentroidCount(validRows, exp, minK, maxK)
	lTarget = clusterutil.TargetCentroidRows(validRows, kStar)
	return kStar, lTarget
}

// chargeSamples accounts sampled vector bytes against the per-round Refresh sampling budget.
func (s *refreshMutableState) chargeSamples(samples map[int32][][]float32) {
	for _, vecs := range samples {
		for _, v := range vecs {
			s.sampledBytes += int64(len(v)) * 4
		}
	}
}

func (t *clusterRefreshTask) executeClusterRefresh(ctx context.Context) error {
	if t.pluginContext != nil ||
		(t.req.GetSchema() != nil && hookutil.ContainsCipherProperties(t.req.GetSchema().GetProperties(), nil)) {
		return merr.WrapErrParameterInvalidMsg("cluster index does not support CMEK-encrypted collections yet")
	}
	if t.cm == nil {
		return merr.WrapErrServiceInternalMsg("missing object store for ClusterStatsRefresh task")
	}
	expected := t.req.GetExpectedSnapshot()
	candidate := t.req.GetCandidateSnapshot()
	scope := expected.GetScope()
	if scope == nil || candidate == nil || !proto.Equal(scope, candidate.GetScope()) || candidate.GetVersion() != expected.GetVersion()+1 {
		return merr.WrapErrDataIntegrityMsg("invalid ClusterStatsRefresh expected/candidate snapshot pair")
	}
	root := t.req.GetStorageConfig().GetRootPath()
	parsedExpScope, expAnalyzeVer, parsedExpVer, ok := metautil.ParseClusterStatsSnapshotPath(root, expected.GetPath())
	if !ok || expAnalyzeVer <= 0 || parsedExpVer != expected.GetVersion() || !proto.Equal(parsedExpScope, scope) {
		return merr.WrapErrDataIntegrityMsg("ClusterStatsRefresh expected snapshot path %q is outside storage root", expected.GetPath())
	}
	parsedCandScope, candAnalyzeVer, parsedCandVer, attemptID, ok := metautil.ParseClusterStatsSnapshotPathAttempt(root, candidate.GetPath())
	if !ok || attemptID == "" || candAnalyzeVer != expAnalyzeVer || parsedCandVer != candidate.GetVersion() || !proto.Equal(parsedCandScope, scope) {
		return merr.WrapErrDataIntegrityMsg("ClusterStatsRefresh candidate snapshot path %q is invalid, mismatched analyze_version, or missing attemptID", candidate.GetPath())
	}
	artifactPrefix, ok := metautil.ClusterSnapshotDirFromPath(candidate.GetPath())
	if !ok {
		return merr.WrapErrDataIntegrityMsg("invalid ClusterStatsRefresh candidate dir %q", candidate.GetPath())
	}

	rawSnap, err := t.cm.Read(ctx, expected.GetPath())
	if err != nil {
		return err
	}
	prevSnap, err := clusterutil.UnmarshalSnapshot(rawSnap)
	if err != nil {
		return err
	}
	prevMeta := prevSnap.Metadata()
	if err := clusterutil.ValidateSnapshotBinding(prevMeta, expected); err != nil {
		return merr.WrapErrDataIntegrity(err, "mismatched ClusterStatsRefresh expected snapshot")
	}

	schema := t.req.GetSchema()
	if schema == nil {
		return merr.WrapErrDataIntegrityMsg("ClusterStatsRefresh missing collection schema")
	}
	ckField := typeutil.GetField(schema, scope.GetFieldId())
	if ckField == nil || ckField.GetDataType() != prevMeta.GetDataType() {
		return merr.WrapErrDataIntegrityMsg("ClusterStatsRefresh field %d missing or dtype mismatch", scope.GetFieldId())
	}

	isVector := clusterutil.IsVectorSnapshot(prevMeta)
	var (
		prevCentroids []clusterutil.CentroidRow
		metricType    string
		dim           int64
	)
	if isVector {
		prevVec := prevMeta.GetVector()
		metricType = prevVec.GetMetricType()
		dim = prevVec.GetDim()
		fieldDim, dimErr := typeutil.GetDim(ckField)
		if dimErr != nil || fieldDim != dim {
			return merr.WrapErrDataIntegrityMsg("ClusterStatsRefresh vector schema dim mismatch")
		}
		readerAt, rErr := clusterparquet.NewSizedReaderAtSeeker(
			ctx, prevVec.GetCentroidsFileSize(), clusterparquet.NewChunkRangeReadFunc(t.cm, prevVec.GetCentroidsFile()),
		)
		if rErr != nil {
			return rErr
		}
		cMeta, rows, cErr := clusterparquet.ReadCentroidsAll(ctx, readerAt)
		if cErr != nil {
			return cErr
		}
		if cMeta.SnapshotVersion != prevMeta.GetVersion() || cMeta.NumCentroids != int(prevVec.GetNumCentroids()) || cMeta.Dim != dim || cMeta.MetricType != metricType {
			return merr.WrapErrDataIntegrityMsg("centroids.parquet header mismatch on snapshot v%d", prevMeta.GetVersion())
		}
		prevCentroids = rows
	}

	// Validate and decompress transient sample segment binlogs once upfront.
	knownGIDs := make(map[int64]bool, len(prevMeta.GetGroups()))
	for _, g := range prevMeta.GetGroups() {
		knownGIDs[g.GetGroupId()] = true
	}
	seenSegIDs := make(map[int64]int64)
	segsByGroup := make(map[int64][]*datapb.CompactionSegmentBinlogs, len(t.req.GetGroupSegments()))
	for gid, refs := range t.req.GetGroupSegments() {
		if refs == nil || len(refs.GetSegments()) == 0 {
			continue
		}
		if gid <= 0 || !knownGIDs[gid] {
			return merr.WrapErrDataIntegrityMsg("GroupSegments references unknown group %d on snapshot v%d", gid, prevMeta.GetVersion())
		}
		cloned := make([]*datapb.CompactionSegmentBinlogs, 0, len(refs.GetSegments()))
		for _, s := range refs.GetSegments() {
			if s == nil {
				return merr.WrapErrDataIntegrityMsg("nil segment entry in GroupSegments[%d]", gid)
			}
			segID := s.GetSegmentID()
			if segID <= 0 {
				return merr.WrapErrDataIntegrityMsg("invalid segment ID %d in GroupSegments[%d]", segID, gid)
			}
			if prevGID, dup := seenSegIDs[segID]; dup {
				return merr.WrapErrDataIntegrityMsg("duplicate segment %d in GroupSegments (%d vs %d)", segID, prevGID, gid)
			}
			seenSegIDs[segID] = gid
			if s.GetClusterGroupId() != gid {
				return merr.WrapErrDataIntegrityMsg("segment %d has cluster_group_id=%d, expected GroupSegments key %d", segID, s.GetClusterGroupId(), gid)
			}
			if s.GetCollectionID() != scope.GetCollectionId() {
				return merr.WrapErrDataIntegrityMsg("segment %d collection_id=%d mismatches scope collection_id=%d", segID, s.GetCollectionID(), scope.GetCollectionId())
			}
			if scope.GetPartitionId() > 0 && s.GetPartitionID() != scope.GetPartitionId() {
				return merr.WrapErrDataIntegrityMsg("segment %d partition_id=%d mismatches scope partition_id=%d", segID, s.GetPartitionID(), scope.GetPartitionId())
			}
			if s.GetInsertChannel() != "" && s.GetInsertChannel() != scope.GetChannel() {
				return merr.WrapErrDataIntegrityMsg("segment %d channel=%q mismatches scope channel=%q", segID, s.GetInsertChannel(), scope.GetChannel())
			}
			cloned = append(cloned, proto.Clone(s).(*datapb.CompactionSegmentBinlogs))
		}
		if len(cloned) > 0 {
			if err := binlog.DecompressCompactionBinlogsWithRootPath(root, cloned); err != nil {
				return err
			}
			segsByGroup[gid] = cloned
		}
	}

	state, err := newRefreshMutableState(prevMeta, prevCentroids, candidate.GetVersion(), t.req.GetSplitGroupIdBegin(), t.req.GetMaxActiveGroups())
	if err != nil {
		return err
	}

	rMaxSeg := max(int64(1), t.req.GetMaxSegmentRows())
	mult := t.req.GetGroupSplitSizeMultiplier()
	if mult <= 0 || math.IsNaN(mult) || math.IsInf(mult, 0) {
		mult = paramtable.Get().DataCoordCfg.ClusterIndexGroupSplitSizeMultiplier.GetAsFloat()
		if mult <= 0 {
			mult = 1.0
		}
	}
	rMaxGroup := max(int64(1), int64(math.Round(mult*float64(rMaxSeg))))

	// =========================================================================
	// Step 1: 16-worker bounded concurrent Parquet delta fold + centroid update
	// =========================================================================
	if err := t.runRefreshStep1Accumulate(ctx, state, root, scope, rMaxGroup); err != nil {
		return err
	}

	// =========================================================================
	// Step 2: Pure-function physical reclamation & atomic lineage unlocking
	// =========================================================================
	unlockedGIDs, unlockedCIDs := runRefreshStep2ReclaimPure(state, t.req.GetMinInflightVersion())

	// =========================================================================
	// Step 3: Balance policy (3.0 empty disable -> 3.1 split -> 3.2 shrink)
	// =========================================================================
	if err := t.runRefreshStep3Balance(ctx, state, schema, ckField, segsByGroup, rMaxSeg, rMaxGroup, unlockedGIDs, unlockedCIDs); err != nil {
		return err
	}

	// =========================================================================
	// Step 4: Sort, HeadIndex reuse/rebuild, mandatory 1,024-row scoring & write
	// =========================================================================
	nextMeta, err := t.runRefreshStep4FinalizeAndPublish(ctx, state, prevSnap, prevMeta, candidate, artifactPrefix, root, schema, ckField, segsByGroup)
	if err != nil {
		return err
	}

	published := proto.Clone(candidate).(*clusteringpb.ClusterSnapshotRef)
	t.manager.StoreClusterRefreshResult(t.req.GetClusterID(), t.req.GetTaskId(), t.info, published, state.operations...)
	var drainingGroups, disabledCentroids int
	for _, g := range nextMeta.GetGroups() {
		if !g.GetIsNullGroup() && g.GetDisableVersion() > 0 {
			drainingGroups++
		}
		disabledCentroids += int(g.GetDisabledCentroids())
	}
	// Count each slot once. A draining parent can also own individually disabled slots.
	drainingCentroids := len(state.centroids) - state.writableCentroids - disabledCentroids
	kStar := 0
	if state.isVector {
		kStar, _ = state.targetCentroidMetrics()
	}
	mlog.Info(ctx, "ClusterStatsRefresh published candidate snapshot",
		mlog.FieldTaskID(t.req.GetTaskId()),
		mlog.FieldCollectionID(candidate.GetScope().GetCollectionId()),
		mlog.FieldPartitionID(candidate.GetScope().GetPartitionId()),
		mlog.FieldFieldID(candidate.GetScope().GetFieldId()),
		mlog.FieldVChannel(candidate.GetScope().GetChannel()),
		mlog.Int64("version", nextMeta.GetVersion()),
		mlog.Bool("isVector", state.isVector),
		mlog.Int("groups", len(nextMeta.GetGroups())),
		mlog.Int("writableGroups", state.normalWritableGroupCount()),
		mlog.Int("drainingGroups", drainingGroups),
		mlog.Int("centroids", len(state.centroids)),
		mlog.Int("writableCentroids", state.writableCentroids),
		mlog.Int("drainingCentroids", drainingCentroids),
		mlog.Int("disabledCentroids", disabledCentroids),
		mlog.Int("kStar", kStar),
		mlog.Int64("sampledBytes", state.sampledBytes),
		mlog.Int("takeSegs", state.takeSegs),
		mlog.Int("streamSegs", state.streamSegs),
		mlog.Int("skippedSegs", state.skippedSegs),
		mlog.Strings("operations", state.operations))
	return nil
}

func newRefreshMutableState(
	prevMeta *clusteringpb.ClusterStatsSnapshot,
	prevCentroids []clusterutil.CentroidRow,
	nextVer int64,
	splitGroupIDBegin int64,
	rawMaxActiveGroups int32,
) (*refreshMutableState, error) {
	if nextVer <= 0 || nextVer > math.MaxInt32 {
		return nil, merr.WrapErrDataIntegrityMsg("invalid ClusterStatsRefresh next snapshot version %d", nextVer)
	}
	var maxExisting int64
	clonedGroups := make([]*clusteringpb.GroupState, len(prevMeta.GetGroups()))
	for i, g := range prevMeta.GetGroups() {
		if g.GetGroupId() > maxExisting {
			maxExisting = g.GetGroupId()
		}
		clonedGroups[i] = proto.Clone(g).(*clusteringpb.GroupState)
	}
	if splitGroupIDBegin <= 0 || splitGroupIDBegin <= maxExisting {
		return nil, merr.WrapErrDataIntegrityMsg(
			"invalid ClusterStatsRefresh split_group_id_begin %d (must exceed max existing group_id %d)",
			splitGroupIDBegin, maxExisting,
		)
	}
	if splitGroupIDBegin > math.MaxInt64-(clusterutil.MaxTotalClusterGroups+1) {
		return nil, merr.WrapErrDataIntegrityMsg("split_group_id_begin %d overflows int64 allocation window", splitGroupIDBegin)
	}
	clonedCentroids := make([]clusterutil.CentroidRow, len(prevCentroids))
	for i, c := range prevCentroids {
		clonedCentroids[i] = c.Clone()
	}
	isVec := clusterutil.IsVectorSnapshot(prevMeta)
	var metric string
	var dim int64
	if isVec {
		metric = prevMeta.GetVector().GetMetricType()
		dim = prevMeta.GetVector().GetDim()
	}
	maxActive := resolveMaxActiveGroupCap(rawMaxActiveGroups)
	return &refreshMutableState{
		isVector:        isVec,
		dtype:           prevMeta.GetDataType(),
		metricType:      metric,
		dim:             dim,
		version:         prevMeta.GetVersion(),
		nextVer:         nextVer,
		nextVer32:       int32(nextVer),
		nextSplitGID:    splitGroupIDBegin,
		splitGIDLimit:   splitGroupIDBegin + clusterutil.MaxTotalClusterGroups + 1,
		maxActiveGroups: maxActive,
		maxTotalGroups:  clusterutil.MaxTotalClusterGroups,
		groups:          clonedGroups,
		centroids:       clonedCentroids,
	}, nil
}

func (t *clusterRefreshTask) resolveSealedDeltaPaths(
	root string,
	scope *clusteringpb.ClusterScope,
) []string {
	seen := make(map[int64]struct{}, len(t.req.GetSealedDeltaLogIds()))
	var allIDs []int64
	for _, id := range t.req.GetSealedDeltaLogIds() {
		if id > 0 {
			if _, dup := seen[id]; !dup {
				seen[id] = struct{}{}
				allIDs = append(allIDs, id)
			}
		}
	}
	slices.Sort(allIDs)
	paths := make([]string, len(allIDs))
	for i, id := range allIDs {
		paths[i] = metautil.BuildClusterDeltaPath(root, scope, id)
	}
	return paths
}

// runRefreshStep1Accumulate folds sealed CompactionDelta Parquet files via the 16-worker bounded pool
// into single-consumer FP64 sum vectors, updates G_special / Scalar group & null counters, clamps
// drained <= 0 buckets, recomputes FP32 centroid coordinates, and resets unsplittable_hotkey flags.
func (t *clusterRefreshTask) runRefreshStep1Accumulate(
	ctx context.Context,
	state *refreshMutableState,
	root string,
	scope *clusteringpb.ClusterScope,
	rMaxGroup int64,
) error {
	groupDeltas := t.req.GetSealedGroupDeltas()

	knownGroups := make(map[int64]*clusteringpb.GroupState, len(state.groups))
	for _, g := range state.groups {
		knownGroups[g.GetGroupId()] = g
	}
	for gid, delta := range groupDeltas {
		g, ok := knownGroups[gid]
		if !ok {
			return merr.WrapErrDataIntegrityMsg(
				"sealed_group_deltas references unknown group %d (delta=%d) on snapshot v%d",
				gid, delta, state.version,
			)
		}
		if state.isVector && !g.GetIsNullGroup() && delta != 0 {
			return merr.WrapErrDataIntegrityMsg(
				"unexpected non-zero group delta %d on normal vector group %d",
				delta, gid,
			)
		}
	}

	if state.isVector {
		dimInt := int(state.dim)
		k := len(state.centroids)
		sums := make([]float64, k*dimInt)
		keyToIdx := make(map[clusterutil.ClusterKey]int, k)
		for i := range state.centroids {
			c := &state.centroids[i]
			keyToIdx[clusterutil.ClusterKey{GroupID: c.GroupID, ClusterID: c.ClusterLocalID}] = i
			if c.RowCount > 0 {
				scale := float64(c.RowCount)
				if state.metricType == "COSINE" {
					scale = c.SumNorm
				}
				if scale > 0 {
					base := i * dimInt
					for d := 0; d < dimInt; d++ {
						sums[base+d] = scale * float64(c.Centroid[d])
					}
				}
			}
		}

		deltaPaths := t.resolveSealedDeltaPaths(root, scope)
		if len(deltaPaths) > 0 {
			state.addOp("accumulate")
			err := clusterparquet.StreamDeltaParquetReadersBounded(
				ctx,
				deltaPaths,
				clusterparquet.NewChunkManagerDeltaReaderOpener(t.cm),
				state.metricType,
				state.dim,
				clusterparquet.DefaultDeltaReaderConcurrency,
				clusterparquet.DefaultDeltaMaxBatchRows,
				clusterparquet.DefaultDeltaChannelCapacity,
				func(rows []clusterutil.DeltaParquetRow) error {
					for _, row := range rows {
						idx, ok := keyToIdx[clusterutil.ClusterKey{GroupID: row.GroupID, ClusterID: row.ClusterLocalID}]
						if !ok {
							return merr.WrapErrDataIntegrityMsg(
								"CompactionDelta references unknown bucket (%d, %d) on snapshot v%d",
								row.GroupID, row.ClusterLocalID, state.version,
							)
						}
						state.centroids[idx].RowCount += row.DeltaN
						if row.DeltaNorm > 0 {
							base := idx * dimInt
							for d := 0; d < dimInt; d++ {
								sums[base+d] += row.DeltaNorm * float64(row.DeltaCentroid[d])
							}
						}
					}
					return nil
				},
			)
			if err != nil {
				return err
			}
		}
		if len(groupDeltas) > 0 {
			state.addOp("accumulate")
		}

		// Never silently clamp negative counts: any negative residual indicates ledger corruption.
		for i := range state.centroids {
			if state.centroids[i].RowCount < 0 {
				return merr.WrapErrDataIntegrityMsg(
					"negative centroid row_count %d on (%d, %d) after delta fold on snapshot v%d",
					state.centroids[i].RowCount, state.centroids[i].GroupID, state.centroids[i].ClusterLocalID, state.version,
				)
			}
			if state.centroids[i].RowCount == 0 {
				state.centroids[i].SumNorm = 0.0
			}
		}
		_, lTarget := state.targetCentroidMetrics()
		splitRatio := paramtable.Get().DataCoordCfg.ClusterIndexVectorCentroidSplitRatio.GetAsFloat()
		if splitRatio <= 0 {
			splitRatio = 5.0
		}
		lSplit := splitRatio * lTarget

		groupSumRows := make(map[int64]int64, len(state.groups))
		for i := range state.centroids {
			c := &state.centroids[i]
			if c.RowCount > 0 {
				base := i * dimInt
				if state.metricType == "COSINE" {
					norm := clusterutil.ScaledL2NormFP64(sums[base : base+dimInt])
					if norm > 1e-30 && !math.IsNaN(norm) && !math.IsInf(norm, 0) {
						c.SumNorm = norm
						var maxAbs float64
						for d := 0; d < dimInt; d++ {
							if ax := math.Abs(sums[base+d]); ax > maxAbs {
								maxAbs = ax
							}
						}
						if maxAbs > 0 {
							invMax := 1.0 / maxAbs
							var scaledSq float64
							for d := 0; d < dimInt; d++ {
								sv := sums[base+d] * invMax
								scaledSq += sv * sv
							}
							scaledNorm := math.Sqrt(scaledSq)
							if scaledNorm > 0 {
								for d := 0; d < dimInt; d++ {
									c.Centroid[d] = float32((sums[base+d] * invMax) / scaledNorm)
								}
							}
						}
					} else {
						c.SumNorm = 0.0
					}
				} else {
					c.SumNorm = 0.0
					inv := 1.0 / float64(c.RowCount)
					for d := 0; d < dimInt; d++ {
						c.Centroid[d] = float32(sums[base+d] * inv)
					}
				}
				groupSumRows[c.GroupID] += c.RowCount
			}
			if c.UnsplittableHotkey && float64(c.RowCount) <= lSplit {
				c.UnsplittableHotkey = false
			}
		}

		for _, g := range state.groups {
			gid := g.GetGroupId()
			if g.GetIsNullGroup() {
				newTotal := g.GetGroupTotalRows() + groupDeltas[gid]
				if newTotal < 0 {
					return merr.WrapErrDataIntegrityMsg(
						"corrupted special group %d row counter (total=%d) after delta fold",
						gid, newTotal,
					)
				}
				g.GroupTotalRows = newTotal
			} else {
				g.GroupTotalRows = groupSumRows[gid]
			}
		}
	} else {
		if len(groupDeltas) > 0 {
			state.addOp("accumulate")
		}
		for _, g := range state.groups {
			gid := g.GetGroupId()
			newTotal := g.GetGroupTotalRows() + groupDeltas[gid]
			if newTotal < 0 {
				return merr.WrapErrDataIntegrityMsg(
					"corrupted scalar group %d row counter (total=%d) after delta fold",
					gid, newTotal,
				)
			}
			g.GroupTotalRows = newTotal
		}
	}

	for _, g := range state.groups {
		if !g.GetIsNullGroup() && g.GetUnsplittableHotkey() && g.GetGroupTotalRows() <= rMaxGroup {
			g.UnsplittableHotkey = false
		}
	}
	return nil
}

// runRefreshStep2ReclaimPure performs pure-function physical reclamation of drained disabled groups
// and centroids satisfying disable_version <= minInflightVersion, and clears child lineage pointers
// in the same round while recording newly unlocked IDs (exempt from Step 3.2 shrink in this round).
func runRefreshStep2ReclaimPure(
	state *refreshMutableState,
	minInflightVersion int64,
) (map[int64]bool, map[clusterutil.ClusterKey]bool) {
	reclaimedGIDs := make(map[int64]bool)
	keptGroups := state.groups[:0]
	hasNormalWritable := state.normalWritableGroupCount() > 0
	for _, g := range state.groups {
		if !g.GetIsNullGroup() && g.GetDisableVersion() > 0 &&
			g.GetGroupTotalRows() == 0 &&
			int64(g.GetDisableVersion()) <= minInflightVersion && hasNormalWritable {
			reclaimedGIDs[g.GetGroupId()] = true
			state.addOp("reclaim")
			continue
		}
		keptGroups = append(keptGroups, g)
	}
	state.groups = keptGroups

	if len(reclaimedGIDs) > 0 && len(state.centroids) > 0 {
		keptCentroids := state.centroids[:0]
		for _, c := range state.centroids {
			if !reclaimedGIDs[c.GroupID] {
				keptCentroids = append(keptCentroids, c)
			}
		}
		state.centroids = keptCentroids
	}

	survivingDisabledGIDs := make(map[int64]bool, len(state.groups))
	for _, g := range state.groups {
		if g.GetDisableVersion() > 0 {
			survivingDisabledGIDs[g.GetGroupId()] = true
		}
	}
	unlockedGIDs := make(map[int64]bool)
	for _, g := range state.groups {
		if len(g.GetFromGroupIds()) == 0 {
			continue
		}
		filtered := g.FromGroupIds[:0]
		for _, pid := range g.GetFromGroupIds() {
			if survivingDisabledGIDs[pid] {
				filtered = append(filtered, pid)
			}
		}
		g.FromGroupIds = filtered
		if len(g.FromGroupIds) == 0 {
			unlockedGIDs[g.GetGroupId()] = true
		}
	}

	unlockedCIDs := make(map[clusterutil.ClusterKey]bool)
	if state.isVector {
		specialGID := int64(0)
		for _, g := range state.groups {
			if g.GetIsNullGroup() {
				specialGID = g.GetGroupId()
				break
			}
		}
		keptCentroids := state.centroids[:0]
		for _, c := range state.centroids {
			if c.GroupID != specialGID && c.DisableVersion > 0 && c.RowCount == 0 && int64(c.DisableVersion) <= minInflightVersion {
				state.addOp("reclaim")
				continue
			}
			keptCentroids = append(keptCentroids, c)
		}
		state.centroids = keptCentroids

		survivingDisabledCIDs := make(map[clusterutil.ClusterKey]bool)
		for _, c := range state.centroids {
			if c.DisableVersion > 0 {
				survivingDisabledCIDs[clusterutil.ClusterKey{GroupID: c.GroupID, ClusterID: c.ClusterLocalID}] = true
			}
		}
		for i := range state.centroids {
			c := &state.centroids[i]
			if c.FromLocalID != 0 && !survivingDisabledCIDs[clusterutil.ClusterKey{GroupID: c.GroupID, ClusterID: c.FromLocalID}] {
				c.FromLocalID = 0
				unlockedCIDs[clusterutil.ClusterKey{GroupID: c.GroupID, ClusterID: c.ClusterLocalID}] = true
			}
		}
	}
	return unlockedGIDs, unlockedCIDs
}

func (t *clusterRefreshTask) runRefreshStep3Balance(
	ctx context.Context,
	state *refreshMutableState,
	schema *schemapb.CollectionSchema,
	ckField *schemapb.FieldSchema,
	segsByGroup map[int64][]*datapb.CompactionSegmentBinlogs,
	rMaxSeg int64,
	rMaxGroup int64,
	unlockedGIDs map[int64]bool,
	unlockedCIDs map[clusterutil.ClusterKey]bool,
) error {
	dcCfg := &paramtable.Get().DataCoordCfg
	// Step 3 makes topology decisions purely by thresholds (no wave budget). Pacing of the resulting
	// data movement is owned by the L2 Shuffle scheduler via Step 4 out_group/out_centroid ratios.
	mutatedGIDs := make(map[int64]bool)

	pkField, err := typeutil.GetPrimaryFieldSchema(schema)
	if err != nil {
		return err
	}
	ttlField := resolveTTLField(schema)
	ttlDuration := time.Duration(t.req.GetCollectionTtlSeconds()) * time.Second
	now := time.Now()

	// Step 3.1a: Overloaded Group Split (384 active writable cap + 16 turnover = 400 total cap, NOT blocked by from_group_ids).
	splitGroupCandidates := state.normalWritableGroups()
	slices.SortFunc(splitGroupCandidates, func(a, b *clusteringpb.GroupState) int {
		if c := cmp.Compare(b.GetGroupTotalRows(), a.GetGroupTotalRows()); c != 0 {
			return c
		}
		return cmp.Compare(a.GetGroupId(), b.GetGroupId())
	})
	for _, g := range splitGroupCandidates {
		availActive := state.maxActiveGroups - state.activeWritableGroupCount()
		availTotal := state.maxTotalGroups - len(state.groups)
		if availActive < 1 || availTotal < 2 {
			break
		}
		gid := g.GetGroupId()
		splittableRows := g.GetGroupTotalRows()
		if mutatedGIDs[gid] || g.GetUnsplittableHotkey() || splittableRows <= rMaxGroup {
			continue
		}
		m := int(math.Ceil(float64(splittableRows) / float64(rMaxGroup)))
		m = max(2, min(m, refreshMaxSplitChildren, availActive+1, availTotal))

		if state.isVector {
			didSplit, err := t.splitVectorGroupBalanced(
				ctx, state, g, m, segsByGroup[gid], schema, pkField, ckField, ttlField, ttlDuration, now,
			)
			if err != nil {
				return err
			}
			if didSplit {
				mutatedGIDs[gid] = true
				state.addOp("split_g")
			}
		} else {
			didSplit, err := t.splitScalarGroupQuantile(
				ctx, state, g, m, segsByGroup[gid], schema, pkField, ckField, ttlField, ttlDuration, now,
			)
			if err != nil {
				return err
			}
			if didSplit {
				mutatedGIDs[gid] = true
				state.addOp("split_g")
			}
		}
	}

	// Step 3.1b: Overloaded Centroid Split inside normal Vector groups (Plan A: pure centroid unfitness,
	// no group count-ratio or L_hot gate; vectors fetched via MCLV-assisted point lookup).
	if state.isVector {
		_, lTarget := state.targetCentroidMetrics()
		splitRatio := dcCfg.ClusterIndexVectorCentroidSplitRatio.GetAsFloat()
		if splitRatio <= 0 {
			splitRatio = 5.0
		}
		lSplit := splitRatio * lTarget

		allByGroup := make(map[int64][]int, len(state.groups))
		for i := range state.centroids {
			gid := state.centroids[i].GroupID
			allByGroup[gid] = append(allByGroup[gid], i)
		}

		type centroidSplitGroupCand struct {
			g      *clusteringpb.GroupState
			maxRow int64
		}
		var cands []centroidSplitGroupCand
		for _, g := range state.normalWritableGroups() {
			gid := g.GetGroupId()
			if mutatedGIDs[gid] {
				continue
			}
			var maxR int64
			for _, idx := range allByGroup[gid] {
				if state.centroids[idx].DisableVersion == 0 && state.centroids[idx].RowCount > maxR {
					maxR = state.centroids[idx].RowCount
				}
			}
			cands = append(cands, centroidSplitGroupCand{g: g, maxRow: maxR})
		}
		slices.SortFunc(cands, func(a, b centroidSplitGroupCand) int {
			if c := cmp.Compare(b.maxRow, a.maxRow); c != 0 {
				return c
			}
			return cmp.Compare(a.g.GetGroupId(), b.g.GetGroupId())
		})

		dimInt := int(state.dim)
		for _, cand := range cands {
			if err := ctx.Err(); err != nil {
				return err
			}
			g := cand.g
			gid := g.GetGroupId()
			if mutatedGIDs[gid] {
				continue
			}
			allIdx := allByGroup[gid]
			if len(allIdx) == 0 {
				continue
			}
			var overIdx []int
			for _, idx := range allIdx {
				c := &state.centroids[idx]
				if c.DisableVersion == 0 && !c.UnsplittableHotkey && float64(c.RowCount) > lSplit {
					overIdx = append(overIdx, idx)
				}
			}
			if len(overIdx) == 0 {
				continue
			}

			overRows := make([]clusterutil.CentroidRow, len(overIdx))
			for i, idx := range overIdx {
				overRows[i] = state.centroids[idx]
			}
			samplesMap, readAnySeg, err := t.readSplitTargetRowsViaMCLV(
				ctx, state, gid, overRows, segsByGroup[gid], schema, pkField, ckField, ttlField, ttlDuration, now,
			)
			if err != nil {
				return err
			}
			state.chargeSamples(samplesMap)

			usedLocalIDs := make(map[int32]struct{}, len(allIdx)*3)
			for _, idx := range allIdx {
				usedLocalIDs[state.centroids[idx].ClusterLocalID] = struct{}{}
			}

			splitAny := false
			var newChildren []clusterutil.CentroidRow
			for _, idx := range overIdx {
				c0 := &state.centroids[idx]
				vecs := samplesMap[c0.ClusterLocalID]
				if len(vecs) < 2 {
					if readAnySeg {
						c0.UnsplittableHotkey = true
					}
					continue
				}
				xWay := int(max(int64(2), min(int64(refreshMaxCentroidSplitChildren), int64(math.Round(float64(c0.RowCount)/max(1.0, lTarget))))))
				subCenters, _, ok := adaptiveXMeansSplit(vecs, dimInt, xWay, state.metricType, uint64(state.nextVer)^uint64(gid)^uint64(c0.ClusterLocalID))
				if !ok {
					c0.UnsplittableHotkey = true
					continue
				}
				childIDs := make([]int32, 0, len(subCenters))
				allocOK := true
				for range subCenters {
					cid, ok := clusterutil.AllocateLocalClusterID(usedLocalIDs)
					if !ok {
						allocOK = false
						break
					}
					usedLocalIDs[cid] = struct{}{}
					childIDs = append(childIDs, cid)
				}
				if !allocOK {
					for _, cid := range childIDs {
						delete(usedLocalIDs, cid)
					}
					continue
				}
				c0.DisableVersion = state.nextVer32
				for j, mu := range subCenters {
					newChildren = append(newChildren, clusterutil.CentroidRow{
						GroupID:        gid,
						ClusterLocalID: childIDs[j],
						DisableVersion: 0,
						FromLocalID:    c0.ClusterLocalID,
						RowCount:       0,
						SumNorm:        0.0,
						Centroid:       mu,
					})
				}
				splitAny = true
			}
			// Release sampled buffers immediately after clustering this group.
			clear(samplesMap)
			if splitAny {
				state.centroids = append(state.centroids, newChildren...)
				state.addOp("split_c")
				mutatedGIDs[gid] = true
			}
		}
	}

	// Step 3.2: Lineage-protected shrink of low-volume groups and centroids (Plan A: pure unfitness,
	// no 15% centroid-count gate and no 1.3 * kStar lazy bound; L2 Shuffle admission is owned by Step 4).
	groupDelRatio := dcCfg.ClusterIndexGroupDeleteRatio.GetAsFloat()
	if groupDelRatio <= 0 || groupDelRatio >= 1 {
		groupDelRatio = 0.10
	}
	minGroupRows := float64(rMaxSeg) * groupDelRatio

	shrinkGroupCandidates := state.normalWritableGroups()
	slices.SortFunc(shrinkGroupCandidates, func(a, b *clusteringpb.GroupState) int {
		if c := cmp.Compare(a.GetGroupTotalRows(), b.GetGroupTotalRows()); c != 0 {
			return c
		}
		return cmp.Compare(a.GetGroupId(), b.GetGroupId())
	})
	for _, g := range shrinkGroupCandidates {
		if state.normalWritableGroupCount() <= 1 {
			break
		}
		gid := g.GetGroupId()
		if mutatedGIDs[gid] || len(g.GetFromGroupIds()) > 0 || unlockedGIDs[gid] || float64(g.GetGroupTotalRows()) >= minGroupRows {
			continue
		}
		if state.isVector {
			if state.groupHasCentroidLineage(gid, unlockedCIDs) {
				continue
			}
			g.DisableVersion = state.nextVer32
			mutatedGIDs[gid] = true
			state.addOp("disable_g")
		} else {
			if err := t.tryPairAdjacentScalarMerge(
				ctx, state, g, rMaxSeg, segsByGroup, schema, pkField, ckField, ttlField, ttlDuration, now, mutatedGIDs, unlockedGIDs,
			); err != nil {
				return err
			}
		}
	}

	if state.isVector {
		_, lTarget := state.targetCentroidMetrics()
		delRatio := dcCfg.ClusterIndexVectorCentroidDeleteRatio.GetAsFloat()
		if delRatio <= 0 {
			delRatio = 0.05
		}
		lDel := delRatio * lTarget

		// Uniformly mark any unprotected centroid with RowCount < lDel (including 0-row dead centroids)
		// as disabled; zero vector I/O, and L2 Shuffle runs only if the group's Step 4 score exceeds thresholds.
		writableByGroup := make(map[int64][]int, len(state.groups))
		for i := range state.centroids {
			if state.centroids[i].DisableVersion == 0 {
				gid := state.centroids[i].GroupID
				writableByGroup[gid] = append(writableByGroup[gid], i)
			}
		}
		for _, g := range state.normalWritableGroups() {
			if err := ctx.Err(); err != nil {
				return err
			}
			gid := g.GetGroupId()
			if len(g.GetFromGroupIds()) > 0 || unlockedGIDs[gid] {
				continue
			}
			wIdx := writableByGroup[gid]
			writableLeft := len(wIdx)
			if writableLeft <= 1 {
				continue
			}
			for step, idx := range wIdx {
				if step&1023 == 0 {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
				if writableLeft <= 1 {
					break
				}
				c := &state.centroids[idx]
				if c.FromLocalID == 0 &&
					!unlockedCIDs[clusterutil.ClusterKey{GroupID: gid, ClusterID: c.ClusterLocalID}] &&
					float64(c.RowCount) < lDel {
					c.DisableVersion = state.nextVer32
					writableLeft--
					state.addOp("disable_c")
				}
			}
		}
	}
	return nil
}

func (t *clusterRefreshTask) splitVectorGroupBalanced(
	ctx context.Context,
	state *refreshMutableState,
	g *clusteringpb.GroupState,
	m int,
	segs []*datapb.CompactionSegmentBinlogs,
	schema *schemapb.CollectionSchema,
	pkField, vecField, ttlField *schemapb.FieldSchema,
	ttlDuration time.Duration,
	now time.Time,
) (bool, error) {
	gid := g.GetGroupId()
	wIdx := state.writableCentroidIndices(gid)
	if len(wIdx) == 0 {
		return false, nil
	}
	writable := make([]clusterutil.CentroidRow, len(wIdx))
	targetCap := max(int64(1), g.GetGroupTotalRows()/int64(m))
	var needPreSplit []clusterutil.CentroidRow
	for i, idx := range wIdx {
		c := state.centroids[idx]
		writable[i] = c
		if !c.UnsplittableHotkey && (c.RowCount > targetCap || len(wIdx) < m) {
			needPreSplit = append(needPreSplit, c)
		}
	}

	var (
		samplesByCID map[int32][][]float32
		readAnySeg   bool
	)
	if len(needPreSplit) > 0 && len(segs) > 0 {
		var err error
		samplesByCID, readAnySeg, err = t.readSplitTargetRowsViaMCLV(
			ctx, state, gid, needPreSplit, segs, schema, pkField, vecField, ttlField, ttlDuration, now,
		)
		if err != nil {
			return false, err
		}
		state.chargeSamples(samplesByCID)
	}

	dimInt := int(state.dim)
	pool := preSplitHotspotCentroidsRestoreWeights(
		writable, samplesByCID, dimInt, targetCap, m, state.metricType, uint64(state.nextVer)^uint64(gid),
	)
	clear(samplesByCID)
	if len(pool) < 2 {
		if len(needPreSplit) == 0 || readAnySeg {
			g.UnsplittableHotkey = true
		}
		return false, nil
	}

	mEff := min(m, max(2, len(pool)))
	buckets, ok := balancedKMeansPartition(pool, dimInt, mEff, state.metricType)
	if !ok || len(buckets) < 2 {
		g.UnsplittableHotkey = true
		return false, nil
	}

	childGIDs := make([]int64, len(buckets))
	for i := range buckets {
		id, allocErr := state.allocNextGroupID()
		if allocErr != nil {
			return false, allocErr
		}
		childGIDs[i] = id
	}
	g.DisableVersion = state.nextVer32
	for i, bucket := range buckets {
		newGID := childGIDs[i]
		state.groups = append(state.groups, &clusteringpb.GroupState{
			GroupId:        newGID,
			DisableVersion: 0,
			FromGroupIds:   []int64{gid},
			TotalCentroids: int32(len(bucket)),
		})
		for localIdx, item := range bucket {
			state.centroids = append(state.centroids, clusterutil.CentroidRow{
				GroupID:        newGID,
				ClusterLocalID: int32(localIdx + 1),
				DisableVersion: 0,
				FromLocalID:    0,
				RowCount:       0,
				SumNorm:        0.0,
				Centroid:       item.Centroid,
			})
		}
	}
	return true, nil
}

func (t *clusterRefreshTask) readLiveScalarValues(
	ctx context.Context,
	segs []*datapb.CompactionSegmentBinlogs,
	schema *schemapb.CollectionSchema,
	pkField, ckField, ttlField *schemapb.FieldSchema,
	ttlDuration time.Duration,
	now time.Time,
) ([]any, bool, error) {
	storageCfg := t.req.GetStorageConfig()
	var ckDefaultVal any
	hasCKDefault := false
	if ckField.GetDefaultValue() != nil {
		if dv := storage.GetDefaultValue(ckField); dv != nil {
			ckDefaultVal = dv
			hasCKDefault = true
		}
	}
	budgetBytes := t.splitSampleBudgetBytes()
	maxSamples := min(int(refreshScalarSplitMaxSamples), max(int(refreshScalarSplitMinSamples), int(budgetBytes/64)))
	seed := uint64(t.req.GetTaskId()) ^ (uint64(ckField.GetFieldID()) * 0x9e3779b97f4a7c15)
	if len(segs) > 0 && segs[0] != nil {
		seed ^= uint64(segs[0].GetSegmentID()) * 0xbf58476d1ce4e5b9
	}
	rng := newSplitMix64RNG(seed)
	var (
		values        []any
		seenLive      int64
		retainedBytes int64
	)
	readAnySeg := false
	for _, seg := range segs {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		deltaOpts := t.appendPluginContextOpt([]storage.RwOption{
			storage.WithDownloader(t.cm.MultiRead),
			storage.WithStorageConfig(storageCfg),
		})
		delta, dErr := compaction.ComposeDeleteFromDeltalogs(ctx, pkField.GetDataType(), seg, deltaOpts...)
		if dErr != nil {
			return nil, false, dErr
		}
		needFilter := len(delta) > 0 || ttlDuration > 0 || ttlField != nil
		var entityFilter compaction.EntityFilter
		if needFilter {
			entityFilter = compaction.NewEntityFilter(delta, ttlDuration.Nanoseconds(), now, seg.GetCommitTimestamp())
		}
		neededFields := typeutil.NewSet[int64](ckField.GetFieldID())
		if needFilter {
			neededFields.Insert(pkField.GetFieldID(), common.TimeStampField)
			if ttlField != nil {
				neededFields.Insert(ttlField.GetFieldID())
			}
		}
		readSchema := buildProjectedReadSchema(schema, neededFields)
		opts := t.appendPluginContextOpt([]storage.RwOption{
			storage.WithDownloader(t.cm.MultiRead),
			storage.WithCollectionID(seg.GetCollectionID()),
			storage.WithVersion(seg.GetStorageVersion()),
			storage.WithStorageConfig(storageCfg),
			storage.WithNeededFields(neededFields),
		})
		var (
			reader storage.RecordReader
			err    error
		)
		if seg.GetManifest() != "" {
			reader, err = storage.NewManifestRecordReader(ctx, seg.GetManifest(), readSchema, opts...)
		} else {
			fieldBinlogs := seg.GetFieldBinlogs()
			if seg.GetStorageVersion() == storage.StorageV1 {
				v1 := make([]*datapb.FieldBinlog, 0, len(fieldBinlogs))
				for _, fb := range fieldBinlogs {
					if neededFields.Contain(fb.GetFieldID()) {
						v1 = append(v1, fb)
					}
				}
				fieldBinlogs = v1
			}
			reader, err = storage.NewBinlogRecordReader(ctx, fieldBinlogs, readSchema, opts...)
		}
		if err != nil {
			if err == sio.EOF {
				readAnySeg = true
				continue
			}
			return nil, false, err
		}
		segErr := func() error {
			defer reader.Close()
			for {
				if err := ctx.Err(); err != nil {
					return err
				}
				r, err := reader.Next()
				if err != nil {
					if err == sio.EOF {
						return nil
					}
					return err
				}
				if r.Len() == 0 {
					continue
				}
				ckCol, ckExists := storage.TryRecordColumn(r, ckField.GetFieldID())
				var pkCol, tsColRaw, ttlCol arrow.Array
				if needFilter {
					pkCol, _ = storage.TryRecordColumn(r, pkField.GetFieldID())
					tsColRaw, _ = storage.TryRecordColumn(r, common.TimeStampField)
					if ttlField != nil {
						ttlCol, _ = storage.TryRecordColumn(r, ttlField.GetFieldID())
					}
				}
				for i := 0; i < r.Len(); i++ {
					if needFilter {
						filtered, fErr := filteredRow(pkField, pkCol, tsColRaw, ttlCol, entityFilter, i)
						if fErr != nil {
							return fErr
						}
						if filtered {
							continue
						}
					}
					var (
						val any
						ok  bool
					)
					if !ckExists || ckCol == nil {
						if !hasCKDefault {
							continue
						}
						val, ok = ckDefaultVal, true
					} else if ckCol.IsNull(i) {
						continue
					} else {
						val, ok = extractArrowScalarValue(ckField.GetDataType(), ckCol, i)
					}
					if ok {
						seenLive++
						vb := scalarSampleValueBytes(val)
						if len(values) < maxSamples && (len(values) == 0 || retainedBytes+vb <= budgetBytes) {
							values = append(values, val)
							retainedBytes += vb
						} else if len(values) > 0 {
							slot := rng.int63n(seenLive)
							if slot < int64(len(values)) {
								oldBytes := scalarSampleValueBytes(values[slot])
								if retainedBytes-oldBytes+vb <= budgetBytes || vb <= oldBytes {
									values[slot] = val
									retainedBytes += vb - oldBytes
								}
							}
						}
					}
				}
			}
		}()
		if segErr != nil {
			return nil, false, segErr
		}
		readAnySeg = true
	}
	return values, readAnySeg, nil
}

func (t *clusterRefreshTask) splitScalarGroupQuantile(
	ctx context.Context,
	state *refreshMutableState,
	g *clusteringpb.GroupState,
	m int,
	segs []*datapb.CompactionSegmentBinlogs,
	schema *schemapb.CollectionSchema,
	pkField, ckField, ttlField *schemapb.FieldSchema,
	ttlDuration time.Duration,
	now time.Time,
) (bool, error) {
	if len(segs) == 0 {
		return false, nil
	}
	samples, readAnySeg, err := t.readLiveScalarValues(ctx, segs, schema, pkField, ckField, ttlField, ttlDuration, now)
	if err != nil {
		return false, err
	}
	if !readAnySeg {
		return false, nil
	}

	pivots, err := extractInteriorScalarPivots(state.dtype, g.GetScalarRange(), samples, m)
	if err != nil {
		return false, err
	}
	if len(pivots) == 0 {
		g.UnsplittableHotkey = true
		return false, nil
	}

	numChildren := len(pivots) + 1
	childGIDs := make([]int64, numChildren)
	for i := 0; i < numChildren; i++ {
		id, allocErr := state.allocNextGroupID()
		if allocErr != nil {
			return false, allocErr
		}
		childGIDs[i] = id
	}
	gid := g.GetGroupId()
	g.DisableVersion = state.nextVer32
	parentRange := g.GetScalarRange()
	for i := 0; i < numChildren; i++ {
		childGID := childGIDs[i]
		r := &clusteringpb.ScalarGroupRange{GroupId: childGID}
		if i == 0 {
			if parentRange.GetLowerBound() != nil {
				r.LowerBound = proto.Clone(parentRange.GetLowerBound()).(*schemapb.ValueField)
				r.IncludeLower = parentRange.GetIncludeLower()
			}
		} else {
			r.LowerBound = proto.Clone(pivots[i-1]).(*schemapb.ValueField)
			r.IncludeLower = true
		}
		if i == numChildren-1 {
			if parentRange.GetUpperBound() != nil {
				r.UpperBound = proto.Clone(parentRange.GetUpperBound()).(*schemapb.ValueField)
				r.IncludeUpper = parentRange.GetIncludeUpper()
			}
		} else {
			r.UpperBound = proto.Clone(pivots[i]).(*schemapb.ValueField)
			r.IncludeUpper = false
		}
		state.groups = append(state.groups, &clusteringpb.GroupState{
			GroupId:        childGID,
			DisableVersion: 0,
			FromGroupIds:   []int64{gid},
			IsNullGroup:    false,
			ScalarRange:    r,
		})
	}
	return true, nil
}

func extractInteriorScalarPivots(
	dtype schemapb.DataType,
	parent *clusteringpb.ScalarGroupRange,
	samples []any,
	targetChildren int,
) ([]*schemapb.ValueField, error) {
	rawSplits, err := clusterutil.ExtractStrictlyIncreasingQuantiles(dtype, samples, targetChildren)
	if err != nil || len(rawSplits) == 0 {
		return nil, err
	}
	lo := parent.GetLowerBound()
	hi := parent.GetUpperBound()
	out := make([]*schemapb.ValueField, 0, len(rawSplits))
	for _, p := range rawSplits {
		if lo != nil {
			c, err := clusterutil.CompareValueFields(dtype, lo, p)
			if err != nil {
				return nil, err
			}
			if c >= 0 {
				continue
			}
		}
		if hi != nil {
			c, err := clusterutil.CompareValueFields(dtype, p, hi)
			if err != nil {
				return nil, err
			}
			if c >= 0 {
				continue
			}
		}
		out = append(out, p)
	}
	return out, nil
}

func (t *clusterRefreshTask) tryPairAdjacentScalarMerge(
	ctx context.Context,
	state *refreshMutableState,
	g1 *clusteringpb.GroupState,
	rMaxSeg int64,
	segsByGroup map[int64][]*datapb.CompactionSegmentBinlogs,
	schema *schemapb.CollectionSchema,
	pkField, ckField, ttlField *schemapb.FieldSchema,
	ttlDuration time.Duration,
	now time.Time,
	mutatedGIDs map[int64]bool,
	unlockedGIDs map[int64]bool,
) error {
	// Order active scalar groups in domain order (-inf .. +inf).
	active := state.normalWritableGroups()
	var sortErr error
	slices.SortFunc(active, func(a, b *clusteringpb.GroupState) int {
		ra, rb := a.GetScalarRange(), b.GetScalarRange()
		if ra.GetLowerBound() == nil && rb.GetLowerBound() == nil {
			return cmp.Compare(a.GetGroupId(), b.GetGroupId())
		}
		if ra.GetLowerBound() == nil {
			return -1
		}
		if rb.GetLowerBound() == nil {
			return 1
		}
		c, err := clusterutil.CompareValueFields(state.dtype, ra.GetLowerBound(), rb.GetLowerBound())
		if err != nil {
			sortErr = err
			return 0
		}
		return c
	})
	if sortErr != nil {
		return sortErr
	}

	pos := -1
	for i, g := range active {
		if g.GetGroupId() == g1.GetGroupId() {
			pos = i
			break
		}
	}
	if pos < 0 {
		return nil
	}
	eligibleNeighbor := func(x *clusteringpb.GroupState) bool {
		return x != nil && x.GetDisableVersion() == 0 && len(x.GetFromGroupIds()) == 0 &&
			!mutatedGIDs[x.GetGroupId()] && !unlockedGIDs[x.GetGroupId()]
	}
	var candLeft, candRight *clusteringpb.GroupState
	if pos > 0 && eligibleNeighbor(active[pos-1]) {
		candLeft = active[pos-1]
	}
	if pos+1 < len(active) && eligibleNeighbor(active[pos+1]) {
		candRight = active[pos+1]
	}
	if candLeft == nil && candRight == nil {
		return nil
	}
	var loG, hiG *clusteringpb.GroupState
	if candLeft != nil && (candRight == nil || candLeft.GetGroupTotalRows() < candRight.GetGroupTotalRows() ||
		(candLeft.GetGroupTotalRows() == candRight.GetGroupTotalRows() && candLeft.GetGroupId() < candRight.GetGroupId())) {
		loG, hiG = candLeft, g1
	} else {
		loG, hiG = g1, candRight
	}

	rSum := loG.GetGroupTotalRows() + hiG.GetGroupTotalRows()
	// Anti-ping-pong guard band: (0.80, 1.00] * R_max_seg skips merge.
	if float64(rSum) > 0.80*float64(rMaxSeg) && float64(rSum) <= 1.00*float64(rMaxSeg) {
		return nil
	}

	parents := []int64{loG.GetGroupId(), hiG.GetGroupId()}
	slices.Sort(parents)
	mergedRange := &clusteringpb.ScalarGroupRange{}
	if loG.GetScalarRange().GetLowerBound() != nil {
		mergedRange.LowerBound = proto.Clone(loG.GetScalarRange().GetLowerBound()).(*schemapb.ValueField)
		mergedRange.IncludeLower = loG.GetScalarRange().GetIncludeLower()
	}
	if hiG.GetScalarRange().GetUpperBound() != nil {
		mergedRange.UpperBound = proto.Clone(hiG.GetScalarRange().GetUpperBound()).(*schemapb.ValueField)
		mergedRange.IncludeUpper = hiG.GetScalarRange().GetIncludeUpper()
	}

	if float64(rSum) <= 0.80*float64(rMaxSeg) {
		if len(state.groups)+1 > state.maxTotalGroups {
			return nil
		}
		newGID, allocErr := state.allocNextGroupID()
		if allocErr != nil {
			return allocErr
		}
		mergedRange.GroupId = newGID
		loG.DisableVersion = state.nextVer32
		hiG.DisableVersion = state.nextVer32
		state.groups = append(state.groups, &clusteringpb.GroupState{
			GroupId:        newGID,
			DisableVersion: 0,
			FromGroupIds:   parents,
			IsNullGroup:    false,
			ScalarRange:    mergedRange,
		})
		mutatedGIDs[loG.GetGroupId()] = true
		mutatedGIDs[hiG.GetGroupId()] = true
		state.addOp("disable_g")
		return nil
	}

	// rSum > 1.00 * R_max_seg: full live read & bisect into 2 balanced groups (uses turnover slots <= maxTotalGroups).
	if len(state.groups)+2 > state.maxTotalGroups {
		return nil
	}
	jointSegs := append([]*datapb.CompactionSegmentBinlogs(nil), segsByGroup[loG.GetGroupId()]...)
	jointSegs = append(jointSegs, segsByGroup[hiG.GetGroupId()]...)
	if len(jointSegs) == 0 {
		return nil
	}
	samples, readAnySeg, err := t.readLiveScalarValues(ctx, jointSegs, schema, pkField, ckField, ttlField, ttlDuration, now)
	if err != nil || !readAnySeg {
		return err
	}
	pivots, err := extractInteriorScalarPivots(state.dtype, mergedRange, samples, 2)
	if err != nil || len(pivots) == 0 {
		return err
	}
	mid := pivots[0]
	if prevUpper := loG.GetScalarRange().GetUpperBound(); prevUpper != nil {
		cmpBound, cmpErr := clusterutil.CompareValueFields(state.dtype, mid, prevUpper)
		if cmpErr != nil {
			return cmpErr
		}
		if cmpBound == 0 && !loG.GetScalarRange().GetIncludeUpper() && hiG.GetScalarRange().GetIncludeLower() {
			return nil
		}
	}
	gid3, allocErr := state.allocNextGroupID()
	if allocErr != nil {
		return allocErr
	}
	gid4, allocErr := state.allocNextGroupID()
	if allocErr != nil {
		return allocErr
	}
	r3 := &clusteringpb.ScalarGroupRange{
		GroupId:      gid3,
		LowerBound:   mergedRange.LowerBound,
		IncludeLower: mergedRange.IncludeLower,
		UpperBound:   proto.Clone(mid).(*schemapb.ValueField),
		IncludeUpper: false,
	}
	r4 := &clusteringpb.ScalarGroupRange{
		GroupId:      gid4,
		LowerBound:   proto.Clone(mid).(*schemapb.ValueField),
		IncludeLower: true,
		UpperBound:   mergedRange.UpperBound,
		IncludeUpper: mergedRange.IncludeUpper,
	}
	loG.DisableVersion = state.nextVer32
	hiG.DisableVersion = state.nextVer32
	state.groups = append(state.groups,
		&clusteringpb.GroupState{
			GroupId:        gid3,
			DisableVersion: 0,
			FromGroupIds:   append([]int64(nil), parents...),
			IsNullGroup:    false,
			ScalarRange:    r3,
		},
		&clusteringpb.GroupState{
			GroupId:        gid4,
			DisableVersion: 0,
			FromGroupIds:   append([]int64(nil), parents...),
			IsNullGroup:    false,
			ScalarRange:    r4,
		},
	)
	mutatedGIDs[loG.GetGroupId()] = true
	mutatedGIDs[hiG.GetGroupId()] = true
	state.addOp("disable_g")
	return nil
}

// buildStridedPhaseCandidates picks strictly increasing row offsets spanning the full
// [0, totalRows) domain across up to 4 disjoint refill phases without tail truncation bias.
func buildStridedPhaseCandidates(totalRows int64, want, phase int) []int64 {
	if totalRows <= 0 || want <= 0 || phase < 0 {
		return nil
	}
	if totalRows <= int64(want) {
		if phase > 0 {
			return nil
		}
		out := make([]int64, totalRows)
		for i := int64(0); i < totalRows; i++ {
			out[i] = i
		}
		return out
	}
	slots := int64(want)
	out := make([]int64, 0, want)
	for s := int64(0); s < slots; s++ {
		lo := (s * totalRows) / slots
		hi := ((s + 1) * totalRows) / slots
		idx := lo + int64(phase)
		if idx < hi {
			out = append(out, idx)
		}
	}
	return out
}

// buildProjectedReadSchema returns a CollectionSchema restricted to neededFields.
func buildProjectedReadSchema(schema *schemapb.CollectionSchema, neededFields typeutil.UniqueSet) *schemapb.CollectionSchema {
	readSchema := proto.Clone(schema).(*schemapb.CollectionSchema)
	filtered := make([]*schemapb.FieldSchema, 0, neededFields.Len())
	for _, f := range schema.GetFields() {
		if neededFields.Contain(f.GetFieldID()) {
			filtered = append(filtered, f)
		}
	}
	readSchema.Fields = filtered
	readSchema.StructArrayFields = nil
	return readSchema
}

// readSplitTargetRowsViaMCLV reads all live non-null (and for COSINE, non-zero-norm) rows owned by each
// split target centroid in one group. Under Decision D2, DataViewRef leases guarantee live segment files
// are never physically GC'd during Refresh, so storage/decode failures propagate fail-closed.
// It reads each segment's tiny MCLV first to find matching row offsets: segments with 0 matches are skipped
// completely, sparse StorageV3 segments (<50% match) use Loon Take point lookup (projecting only vecField
// when no deletes/TTL apply), and dense (>=50%) or legacy/CMEK segments use streaming reads.
func (t *clusterRefreshTask) readSplitTargetRowsViaMCLV(
	ctx context.Context,
	state *refreshMutableState,
	gid int64,
	targets []clusterutil.CentroidRow,
	segs []*datapb.CompactionSegmentBinlogs,
	schema *schemapb.CollectionSchema,
	pkField, vecField, ttlField *schemapb.FieldSchema,
	ttlDuration time.Duration,
	now time.Time,
) (map[int32][][]float32, bool, error) {
	_ = gid
	if len(targets) == 0 || len(segs) == 0 {
		return nil, false, nil
	}
	dimInt := int(stateDimOr1(vecField))
	budgetBytes := t.splitSampleBudgetBytes()
	perVecRetainedBytes := max(int64(1), int64(dimInt)*4+24)
	perTargetCap := min(
		int(refreshSplitMaxRowsPerTarget),
		max(int(refreshSplitMinRowsPerTarget), int(budgetBytes/(int64(len(targets))*perVecRetainedBytes))),
	)
	effCaps := make(map[int32]int, len(targets))
	for _, c := range targets {
		effCaps[c.ClusterLocalID] = perTargetCap
	}
	isCosine := state != nil && state.metricType == "COSINE"
	reservoirs := make(map[int32][][]float32, len(effCaps))
	seenLive := make(map[int32]int64, len(effCaps))
	var seedVer uint64
	if state != nil {
		seedVer = uint64(state.nextVer)
	}
	rng := newSplitMix64RNG((seedVer * 0x9e3779b97f4a7c15) ^ uint64(gid))
	scratchDecoded := make([]float32, dimInt)
	vecByteWidth := dimInt * clusterutil.VectorElementBytes(vecField.GetDataType())
	storageCfg := t.req.GetStorageConfig()
	readAnySeg := false

	acceptRow := func(cid int32, capC int, rawVec []byte) error {
		if capC <= 0 {
			return nil
		}
		zeroNorm, dErr := clusterutil.DecodeRawVectorToFloat32(rawVec, vecField.GetDataType(), dimInt, scratchDecoded)
		if dErr != nil {
			return dErr
		}
		// Skip COSINE zero-norm vectors when computing split sub-centroids.
		if isCosine && zeroNorm {
			return nil
		}
		seenLive[cid]++
		cur := reservoirs[cid]
		if len(cur) < capC {
			owned := make([]float32, dimInt)
			copy(owned, scratchDecoded)
			reservoirs[cid] = append(cur, owned)
			return nil
		}
		slot := rng.int63n(seenLive[cid])
		if slot < int64(capC) {
			copy(cur[slot], scratchDecoded)
		}
		return nil
	}

	type groupMCLVRef struct {
		segIdx int
		row    int64
		cid    int32
	}
	groupScanCap := make(map[int32]int, len(effCaps))
	for cid, capC := range effCaps {
		sc := capC
		if sc < math.MaxInt/4 {
			sc = max(capC*4, refreshSplitMinRowsPerTarget*4)
		}
		groupScanCap[cid] = sc
	}
	groupMatches := make(map[int32][]groupMCLVRef, len(effCaps))
	groupSeen := make(map[int32]int64, len(effCaps))
	segTotalMCLVRows := make([]int64, len(segs))

	// Pass 1: Scan tiny MCLV files across all segments in the group into a single
	// group-wide uniform reservoir per target centroid so heterogeneous segment sizes
	// (e.g. 5M rows vs 60K rows) retain exact row-proportional weights without per-segment bias.
	for segIdx, seg := range segs {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		root := storageCfg.GetRootPath()
		paths, rows, mErr := packed.NewStatsResolver(seg.GetManifest(), storageCfg).
			WithVectorClusterLogs(seg.GetVectorClusterLogs()).
			VectorClusterLogs(vecField.GetFieldID(), root, seg.GetCollectionID(), seg.GetPartitionID(), seg.GetSegmentID())
		if mErr != nil {
			return nil, false, mErr
		}
		if len(paths) == 0 {
			return nil, false, merr.WrapErrDataIntegrityMsg("missing MCLV stats on vector L2 segment %d", seg.GetSegmentID())
		}
		var offset int64
		for i, p := range paths {
			if err := ctx.Err(); err != nil {
				return nil, false, err
			}
			blob, rErr := t.cm.Read(ctx, p)
			if rErr != nil {
				return nil, false, rErr
			}
			gotGroup, cids, uErr := clusterparquet.UnmarshalMCLVParquet(blob, rows[i])
			if uErr != nil {
				return nil, false, uErr
			}
			if gotGroup != seg.GetClusterGroupId() {
				return nil, false, merr.WrapErrDataIntegrityMsg("MCLV footer group_id %d != segment cluster_group_id %d", gotGroup, seg.GetClusterGroupId())
			}
			for j, cid := range cids {
				scanCap, want := groupScanCap[cid]
				if !want || scanCap <= 0 {
					continue
				}
				groupSeen[cid]++
				ref := groupMCLVRef{segIdx: segIdx, row: offset + int64(j), cid: cid}
				cur := groupMatches[cid]
				if len(cur) < scanCap {
					groupMatches[cid] = append(cur, ref)
				} else {
					slot := rng.int63n(groupSeen[cid])
					if slot < int64(scanCap) {
						cur[slot] = ref
					}
				}
			}
			offset += int64(len(cids))
		}
		segTotalMCLVRows[segIdx] = offset
	}

	perSegPairs := make([][]groupMCLVRef, len(segs))
	for _, list := range groupMatches {
		for _, ref := range list {
			perSegPairs[ref.segIdx] = append(perSegPairs[ref.segIdx], ref)
		}
	}

	truncatedAny := false
	for cid, seen := range groupSeen {
		if seen > int64(len(groupMatches[cid])) {
			truncatedAny = true
			break
		}
	}

	for segIdx, seg := range segs {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		segPairs := perSegPairs[segIdx]
		if len(segPairs) == 0 {
			if state != nil {
				state.skippedSegs++
			}
			readAnySeg = true
			continue
		}
		slices.SortFunc(segPairs, func(a, b groupMCLVRef) int {
			return cmp.Compare(a.row, b.row)
		})
		matchRows := make([]int64, len(segPairs))
		matchCIDs := make([]int32, len(segPairs))
		for i, sp := range segPairs {
			matchRows[i] = sp.row
			matchCIDs[i] = sp.cid
		}
		totalMCLVRows := segTotalMCLVRows[segIdx]

		// Step B: Point-lookup via Loon Take when StorageV3 manifest is present and match ratio < 50%.
		useTake := seg.GetManifest() != "" && int64(len(matchRows))*2 < totalMCLVRows
		if useTake {
			deltaOpts := t.appendPluginContextOpt([]storage.RwOption{
				storage.WithDownloader(t.cm.MultiRead),
				storage.WithStorageConfig(storageCfg),
			})
			delta, dErr := compaction.ComposeDeleteFromDeltalogs(ctx, pkField.GetDataType(), seg, deltaOpts...)
			if dErr != nil {
				return nil, false, dErr
			}
			needFilter := len(delta) > 0 || ttlDuration > 0 || ttlField != nil
			var entityFilter compaction.EntityFilter
			if needFilter {
				entityFilter = compaction.NewEntityFilter(delta, ttlDuration.Nanoseconds(), now, seg.GetCommitTimestamp())
			}
			neededFields := typeutil.NewSet[int64](vecField.GetFieldID())
			if needFilter {
				neededFields.Insert(pkField.GetFieldID(), common.TimeStampField)
				if ttlField != nil {
					neededFields.Insert(ttlField.GetFieldID())
				}
			}
			readSchema := buildProjectedReadSchema(schema, neededFields)
			takeOpts := t.appendPluginContextOpt([]storage.RwOption{
				storage.WithCollectionID(seg.GetCollectionID()),
				storage.WithVersion(seg.GetStorageVersion()),
				storage.WithStorageConfig(storageCfg),
			})
			takeReader, tErr := storage.NewManifestTakeReader(ctx, seg.GetManifest(), readSchema, takeOpts...)
			if tErr == nil {
				if state != nil {
					state.takeSegs++
				}
				takeErr := func() error {
					defer takeReader.Close()
					for start := 0; start < len(matchRows); start += refreshTakeBatchRows {
						if err := ctx.Err(); err != nil {
							return err
						}
						end := min(len(matchRows), start+refreshTakeBatchRows)
						recs, err := takeReader.Take(matchRows[start:end], refreshTakeParallelism)
						if err != nil {
							return err
						}
						chunkPos := 0
						var innerErr error
						for _, r := range recs {
							if innerErr == nil && r.Len() > 0 {
								vecCol, ok := storage.TryRecordColumn(r, vecField.GetFieldID())
								if !ok || vecCol == nil {
									innerErr = merr.WrapErrDataIntegrityMsg("missing vector column on segment %d during split take", seg.GetSegmentID())
								} else {
									var pkCol, tsColRaw, ttlCol arrow.Array
									if needFilter {
										pkCol, _ = storage.TryRecordColumn(r, pkField.GetFieldID())
										tsColRaw, _ = storage.TryRecordColumn(r, common.TimeStampField)
										if ttlField != nil {
											ttlCol, _ = storage.TryRecordColumn(r, ttlField.GetFieldID())
										}
									}
									for row := 0; row < r.Len(); row++ {
										if start+chunkPos >= end {
											innerErr = merr.WrapErrDataIntegrityMsg("take returned more rows than requested on segment %d", seg.GetSegmentID())
											break
										}
										cid := matchCIDs[start+chunkPos]
										chunkPos++
										if needFilter {
											filtered, fErr := filteredRow(pkField, pkCol, tsColRaw, ttlCol, entityFilter, row)
											if fErr != nil {
												innerErr = fErr
												break
											}
											if filtered {
												continue
											}
										}
										rawVec, isNull, vErr := extractDenseVectorBytes(vecCol, row, vecByteWidth)
										if vErr != nil {
											innerErr = vErr
											break
										}
										if isNull {
											continue
										}
										if aErr := acceptRow(cid, effCaps[cid], rawVec); aErr != nil {
											innerErr = aErr
											break
										}
									}
								}
							}
							r.Release()
						}
						if innerErr != nil {
							return innerErr
						}
						if chunkPos != end-start {
							return merr.WrapErrDataIntegrityMsg("take returned %d rows, expected %d on segment %d", chunkPos, end-start, seg.GetSegmentID())
						}
					}
					return nil
				}()
				if takeErr != nil {
					return nil, false, takeErr
				}
				readAnySeg = true
				continue
			}
			if !errors.Is(tErr, merr.ErrServiceUnimplemented) {
				return nil, false, tErr
			}
			// CMEK or unsupported manifest falls through to streaming path below.
		}

		// Step C: Streaming fallback (dense >= 50% match, legacy V1/V2 binlogs, or CMEK).
		reader, entityFilter, err := t.openSegmentWithMCLV(ctx, seg, schema, pkField, vecField, ttlField, ttlDuration, now)
		if err != nil {
			if err == sio.EOF {
				readAnySeg = true
				continue
			}
			return nil, false, err
		}
		if state != nil {
			state.streamSegs++
		}
		readErr := func() error {
			defer reader.Close()
			for {
				if err := ctx.Err(); err != nil {
					return err
				}
				r, err := reader.Next()
				if err != nil {
					if err == sio.EOF {
						break
					}
					return err
				}
				if r.Len() == 0 {
					continue
				}
				cd := storage.GetRecordVectorClusterData(r)
				if cd == nil || len(cd.Stats.ClusterIDs) != r.Len() {
					return merr.WrapErrDataIntegrityMsg("missing MCLV on segment %d during split sample", seg.GetSegmentID())
				}
				vecCol, ok := storage.TryRecordColumn(r, vecField.GetFieldID())
				if !ok || vecCol == nil {
					return merr.WrapErrDataIntegrityMsg("missing vector column on segment %d during split sample", seg.GetSegmentID())
				}
				pkCol, _ := storage.TryRecordColumn(r, pkField.GetFieldID())
				tsColRaw, _ := storage.TryRecordColumn(r, common.TimeStampField)
				var ttlCol arrow.Array
				if ttlField != nil {
					ttlCol, _ = storage.TryRecordColumn(r, ttlField.GetFieldID())
				}
				for row := 0; row < r.Len(); row++ {
					cid := cd.Stats.ClusterIDs[row]
					capC, want := effCaps[cid]
					if !want {
						continue
					}
					filtered, fErr := filteredRow(pkField, pkCol, tsColRaw, ttlCol, entityFilter, row)
					if fErr != nil {
						return fErr
					}
					if filtered {
						continue
					}
					rawVec, isNull, vErr := extractDenseVectorBytes(vecCol, row, vecByteWidth)
					if vErr != nil {
						return vErr
					}
					if isNull {
						continue
					}
					if aErr := acceptRow(cid, capC, rawVec); aErr != nil {
						return aErr
					}
				}
			}
			return nil
		}()
		if readErr != nil {
			return nil, false, readErr
		}
		readAnySeg = true
	}
	return reservoirs, readAnySeg && !truncatedAny, nil
}

func stateDimOr1(field *schemapb.FieldSchema) int64 {
	if d, err := typeutil.GetDim(field); err == nil && d > 0 {
		return d
	}
	return 1
}

func (t *clusterRefreshTask) runRefreshStep4FinalizeAndPublish(
	ctx context.Context,
	state *refreshMutableState,
	prevSnap *clusterutil.Snapshot,
	prevMeta *clusteringpb.ClusterStatsSnapshot,
	candidate *clusteringpb.ClusterSnapshotRef,
	artifactPrefix string,
	root string,
	schema *schemapb.CollectionSchema,
	ckField *schemapb.FieldSchema,
	segsByGroup map[int64][]*datapb.CompactionSegmentBinlogs,
) (*clusteringpb.ClusterStatsSnapshot, error) {
	slices.SortFunc(state.groups, func(a, b *clusteringpb.GroupState) int {
		return cmp.Compare(a.GetGroupId(), b.GetGroupId())
	})

	if !state.isVector {
		activeRanges := make([]*clusteringpb.ScalarGroupRange, 0, len(state.groups))
		for _, g := range state.groups {
			if g.GetIsNullGroup() {
				g.TotalCentroids = 0
				g.DisabledCentroids = 0
				g.CrossGroupRatio = 0.0
				g.CrossClusterRatio = 0.0
				continue
			}
			if g.GetDisableVersion() > 0 {
				g.CrossGroupRatio = 1.0
				g.CrossClusterRatio = 1.0
			} else {
				g.CrossGroupRatio = 0.0
				g.CrossClusterRatio = 0.0
				activeRanges = append(activeRanges, proto.Clone(g.GetScalarRange()).(*clusteringpb.ScalarGroupRange))
			}
		}
		var sortErr error
		slices.SortFunc(activeRanges, func(a, b *clusteringpb.ScalarGroupRange) int {
			if a.GetLowerBound() == nil && b.GetLowerBound() == nil {
				return cmp.Compare(a.GetGroupId(), b.GetGroupId())
			}
			if a.GetLowerBound() == nil {
				return -1
			}
			if b.GetLowerBound() == nil {
				return 1
			}
			c, err := clusterutil.CompareValueFields(state.dtype, a.GetLowerBound(), b.GetLowerBound())
			if err != nil {
				sortErr = err
				return 0
			}
			return c
		})
		if sortErr != nil {
			return nil, sortErr
		}

		nextMeta := &clusteringpb.ClusterStatsSnapshot{
			FormatVersion:  clusterutil.SnapshotFormatVersion,
			Scope:          proto.Clone(candidate.GetScope()).(*clusteringpb.ClusterScope),
			Version:        state.nextVer,
			AnalyzeVersion: prevMeta.GetAnalyzeVersion(),
			DataType:       state.dtype,
			Groups:         state.groups,
			AnalyzeTime:    prevMeta.GetAnalyzeTime(),
			Spec: &clusteringpb.ClusterStatsSnapshot_Scalar{
				Scalar: &clusteringpb.ScalarClusterSpec{
					Ranges: activeRanges,
				},
			},
		}
		if err := prevSnap.ValidateSuccessor(nextMeta); err != nil {
			return nil, err
		}
		if err := clusterutil.ValidatePublicationArtifacts(nextMeta, prevMeta, candidate, root); err != nil {
			return nil, err
		}
		nextSnap, err := clusterutil.NewSnapshot(nextMeta)
		if err != nil {
			return nil, err
		}
		snapBytes, err := nextSnap.MarshalBinary()
		if err != nil {
			return nil, err
		}
		if err := t.cm.Write(ctx, candidate.GetPath(), snapBytes); err != nil {
			return nil, err
		}
		return nextMeta, nil
	}

	// Vector Step 4: sort centroids strictly ascending by (GroupID, ClusterLocalID).
	slices.SortFunc(state.centroids, func(a, b clusterutil.CentroidRow) int {
		if c := cmp.Compare(a.GroupID, b.GroupID); c != 0 {
			return c
		}
		return cmp.Compare(a.ClusterLocalID, b.ClusterLocalID)
	})

	totalByGroup := make(map[int64]int32, len(state.groups))
	disByGroup := make(map[int64]int32, len(state.groups))
	sumRowsByGroup := make(map[int64]int64, len(state.groups))
	for _, c := range state.centroids {
		totalByGroup[c.GroupID]++
		sumRowsByGroup[c.GroupID] += c.RowCount
		if c.DisableVersion > 0 {
			disByGroup[c.GroupID]++
		}
	}
	for _, g := range state.groups {
		gid := g.GetGroupId()
		if g.GetIsNullGroup() {
			g.TotalCentroids = 0
			g.DisabledCentroids = 0
			g.CrossGroupRatio = 0.0
			g.CrossClusterRatio = 0.0
			continue
		}
		g.TotalCentroids = totalByGroup[gid]
		g.DisabledCentroids = disByGroup[gid]
		g.GroupTotalRows = sumRowsByGroup[gid]
		if g.GetDisableVersion() > 0 {
			g.CrossGroupRatio = 1.0
			g.CrossClusterRatio = 1.0
		} else if g.GetGroupTotalRows() == 0 {
			g.CrossGroupRatio = 0.0
			g.CrossClusterRatio = 0.0
		} else {
			outG := max(0.0, min(1.0, g.GetCrossGroupRatio()))
			outC := max(outG, min(1.0, g.GetCrossClusterRatio()))
			g.CrossGroupRatio = outG
			g.CrossClusterRatio = outC
		}
	}

	centroidsParquetBytes, err := clusterparquet.MarshalCentroidsParquet(
		state.centroids, state.nextVer, state.metricType, state.dim,
	)
	if err != nil {
		return nil, err
	}
	centroidsOut := artifactPrefix + metautil.ClusterCentroidsFile
	if err := t.cm.Write(ctx, centroidsOut, centroidsParquetBytes); err != nil {
		return nil, err
	}

	k := len(state.centroids)
	dimInt := int(state.dim)
	flatCentroids := make([]float32, k*dimInt)
	for i, c := range state.centroids {
		copy(flatCentroids[i*dimInt:(i+1)*dimInt], c.Centroid)
	}

	desiredHeadParams := clusterHeadIndexParams(k, state.metricType)
	desiredHeadVer := clusteringindex.DefaultHeadVersion()

	nextMeta := &clusteringpb.ClusterStatsSnapshot{
		FormatVersion:  clusterutil.SnapshotFormatVersion,
		Scope:          proto.Clone(candidate.GetScope()).(*clusteringpb.ClusterScope),
		Version:        state.nextVer,
		AnalyzeVersion: prevMeta.GetAnalyzeVersion(),
		DataType:       state.dtype,
		Groups:         state.groups,
		AnalyzeTime:    prevMeta.GetAnalyzeTime(),
		Spec: &clusteringpb.ClusterStatsSnapshot_Vector{
			Vector: &clusteringpb.VectorClusterSpec{
				MetricType:        state.metricType,
				Dim:               state.dim,
				NumCentroids:      int32(k),
				CentroidsFile:     centroidsOut,
				CentroidsFileSize: int64(len(centroidsParquetBytes)),
				HeadIndexParams:   desiredHeadParams,
				HeadIndexVersion:  desiredHeadVer,
			},
		},
	}
	// Always build a fresh, self-contained HeadIndex for every published snapshot version,
	// retaining the in-memory handle directly for outbound scoring without re-downloading from object storage.
	headFiles, builtHead, bErr := clusteringindex.BuildAndLoad(ctx, chunkManagerBlobWriter{cm: t.cm}, nextMeta, flatCentroids, artifactPrefix)
	if bErr != nil {
		return nil, bErr
	}
	defer builtHead.Close()
	nextMeta.GetVector().HeadIndexFiles = headFiles

	now := time.Now()
	// Mandatory 1,024-row sampling on EVERY normal non-empty active Vector group against the newly built HeadIndex.
	nextTopo, err := clusterutil.NewVectorTopologyFromCentroidRows(state.centroids)
	if err != nil {
		return nil, err
	}
	disableBitset, writable := nextTopo.BuildDisableBitset(nextMeta)
	state.writableCentroids = writable
	if err := t.computeMandatoryVectorOutboundScores(
		ctx, state, builtHead, flatCentroids, disableBitset, schema, ckField, segsByGroup, now,
	); err != nil {
		return nil, err
	}
	applyExactDisabledCentroidRatio(state)

	if err := prevSnap.ValidateSuccessor(nextMeta); err != nil {
		return nil, err
	}
	if err := clusterutil.ValidatePublicationArtifacts(nextMeta, prevMeta, candidate, root); err != nil {
		return nil, err
	}
	nextSnap, err := clusterutil.NewSnapshot(nextMeta)
	if err != nil {
		return nil, err
	}
	snapBytes, err := nextSnap.MarshalBinary()
	if err != nil {
		return nil, err
	}
	if err := t.cm.Write(ctx, candidate.GetPath(), snapBytes); err != nil {
		return nil, err
	}
	return nextMeta, nil
}

// applyExactDisabledCentroidRatio folds the exact fraction of rows still owned by disabled centroids into
// out_centroid_ratio of every normal writable group, so that L2 Shuffle admission is driven by a single
// out_group/out_centroid ratio signal (disabled groups already carry 1.0).
func applyExactDisabledCentroidRatio(state *refreshMutableState) {
	disRows := make(map[int64]int64, len(state.groups))
	for _, c := range state.centroids {
		if c.DisableVersion > 0 && c.RowCount > 0 {
			disRows[c.GroupID] += c.RowCount
		}
	}
	for _, g := range state.groups {
		if g.GetIsNullGroup() {
			g.CrossGroupRatio = 0.0
			g.CrossClusterRatio = 0.0
			continue
		}
		if g.GetDisableVersion() > 0 {
			g.CrossGroupRatio = 1.0
			g.CrossClusterRatio = 1.0
			continue
		}
		if g.GetGroupTotalRows() <= 0 {
			continue
		}
		exact := min(1.0, float64(disRows[g.GetGroupId()])/float64(g.GetGroupTotalRows()))
		g.CrossClusterRatio = max(g.GetCrossGroupRatio(), g.GetCrossClusterRatio(), exact)
	}
}

func (t *clusterRefreshTask) computeMandatoryVectorOutboundScores(
	ctx context.Context,
	state *refreshMutableState,
	headIdx *clusteringindex.Index,
	flatCentroids []float32,
	disableBitset []byte,
	schema *schemapb.CollectionSchema,
	vecField *schemapb.FieldSchema,
	segsByGroup map[int64][]*datapb.CompactionSegmentBinlogs,
	now time.Time,
) error {
	var scoreTargets []*clusteringpb.GroupState
	for _, g := range state.groups {
		if isRefreshSampleGroup(g, segsByGroup) {
			scoreTargets = append(scoreTargets, g)
		}
	}
	if len(scoreTargets) == 0 {
		return nil
	}

	pkField, err := typeutil.GetPrimaryFieldSchema(schema)
	if err != nil {
		return err
	}
	ttlField := resolveTTLField(schema)
	ttlDuration := time.Duration(t.req.GetCollectionTtlSeconds()) * time.Second

	dimInt := int(state.dim)
	k := len(state.centroids)
	vecByteWidth := dimInt * clusterutil.VectorElementBytes(state.dtype)

	var scoreMu sync.Mutex
	scoredAny := false
	eg, egCtx := errgroup.WithContext(ctx)
	eg.SetLimit(min(refreshScoreConcurrency, len(scoreTargets)))
	for _, targetGroup := range scoreTargets {
		g := targetGroup
		gid := g.GetGroupId()
		segs := segsByGroup[gid]
		eg.Go(func() error {
			outG, outC, sampled, sErr := t.sampleSingleGroupOutboundRatios(
				egCtx, gid, segs, schema, pkField, vecField, ttlField, ttlDuration, now,
				headIdx, state.centroids, flatCentroids, state.metricType, disableBitset, dimInt, k, vecByteWidth,
			)
			if sErr != nil {
				return sErr
			}
			if sampled > 0 {
				scoreMu.Lock()
				g.CrossGroupRatio = outG
				g.CrossClusterRatio = outC
				scoredAny = true
				scoreMu.Unlock()
			}
			return nil
		})
	}
	if err := eg.Wait(); err != nil {
		return err
	}
	if scoredAny {
		state.addOp("score")
	}
	return nil
}

type weightedSampleSegment struct {
	seg  *datapb.CompactionSegmentBinlogs
	rows int64
}

func allocateLargestRemainderQuotas(weights []int64, target int) []int {
	quotas := make([]int, len(weights))
	if target <= 0 || len(weights) == 0 {
		return quotas
	}
	var total int64
	for _, w := range weights {
		if w > 0 {
			total += w
		}
	}
	if total <= 0 {
		return quotas
	}
	if int64(target) >= total {
		for i, w := range weights {
			if w > 0 {
				quotas[i] = int(w)
			}
		}
		return quotas
	}

	type remItem struct {
		idx int
		rem int64
	}
	rems := make([]remItem, 0, len(weights))
	allocated := 0
	for i, w := range weights {
		if w <= 0 {
			continue
		}
		num := w * int64(target)
		q := int(num / total)
		quotas[i] = q
		allocated += q
		rems = append(rems, remItem{idx: i, rem: num % total})
	}
	remNeeded := target - allocated
	if remNeeded > 0 {
		slices.SortFunc(rems, func(a, b remItem) int {
			if c := cmp.Compare(b.rem, a.rem); c != 0 {
				return c
			}
			return cmp.Compare(a.idx, b.idx)
		})
		for i := 0; i < remNeeded && i < len(rems); i++ {
			quotas[rems[i].idx]++
		}
	}
	return quotas
}

func (t *clusterRefreshTask) resolveSegmentSampleRowCount(
	ctx context.Context,
	seg *datapb.CompactionSegmentBinlogs,
	vecFieldID int64,
) (int64, error) {
	for _, fb := range seg.GetVectorClusterLogs() {
		if fb.GetFieldID() != vecFieldID {
			continue
		}
		var n int64
		for _, b := range fb.GetBinlogs() {
			if b.GetEntriesNum() > 0 {
				n += b.GetEntriesNum()
			}
		}
		if n > 0 {
			return n, nil
		}
	}
	var maxFieldRows int64
	for _, fb := range seg.GetFieldBinlogs() {
		var n int64
		for _, b := range fb.GetBinlogs() {
			if b.GetEntriesNum() > 0 {
				n += b.GetEntriesNum()
			}
		}
		if n > maxFieldRows {
			maxFieldRows = n
		}
	}
	if maxFieldRows > 0 {
		return maxFieldRows, nil
	}
	if seg.GetManifest() != "" {
		storageCfg := t.req.GetStorageConfig()
		root := storageCfg.GetRootPath()
		_, rows, _, err := packed.NewStatsResolver(seg.GetManifest(), storageCfg).
			WithVectorClusterLogs(seg.GetVectorClusterLogs()).
			VectorClusterLogsWithSizesCtx(ctx, vecFieldID, root, seg.GetCollectionID(), seg.GetPartitionID(), seg.GetSegmentID())
		if err != nil {
			return 0, err
		}
		var n int64
		for _, r := range rows {
			if r > 0 {
				n += r
			}
		}
		if n > 0 {
			return n, nil
		}
		return 1, nil
	}
	return 0, nil
}

func (t clusterSampleReader) sampleFilter(ctx context.Context, seg *datapb.CompactionSegmentBinlogs,
	pkField, ttlField *schemapb.FieldSchema, ttlDuration time.Duration, now time.Time,
) (compaction.EntityFilter, error) {
	deltaOpts := t.options()
	delta, dErr := compaction.ComposeDeleteFromDeltalogs(ctx, pkField.GetDataType(), seg, deltaOpts...)
	if dErr != nil {
		return nil, dErr
	}
	needFilter := len(delta) > 0 || ttlDuration > 0 || ttlField != nil
	var entityFilter compaction.EntityFilter
	if needFilter {
		entityFilter = compaction.NewEntityFilter(delta, ttlDuration.Nanoseconds(), now, seg.GetCommitTimestamp())
	}
	return entityFilter, nil
}

func (t *clusterRefreshTask) sampleSingleGroupSegmentStrided(
	ctx context.Context,
	seg *datapb.CompactionSegmentBinlogs,
	segRows int64,
	want int,
	schema *schemapb.CollectionSchema,
	pkField, vecField, ttlField *schemapb.FieldSchema,
	ttlDuration time.Duration,
	now time.Time,
	vecByteWidth int,
	queryBytes *[]byte,
	oldCIDs *[]int32,
) (int, error) {
	if want <= 0 {
		return 0, nil
	}
	storageCfg := t.req.GetStorageConfig()

	// Sparse selective sampling path when want < 50% of segment rows so large V1/V2/V3 segments never stream all vector blocks/row-groups.
	if segRows > 0 && int64(want)*2 < segRows {
		root := storageCfg.GetRootPath()
		paths, rows, err := packed.NewStatsResolver(seg.GetManifest(), storageCfg).
			WithVectorClusterLogs(seg.GetVectorClusterLogs()).
			VectorClusterLogs(vecField.GetFieldID(), root, seg.GetCollectionID(), seg.GetPartitionID(), seg.GetSegmentID())
		if err != nil {
			return 0, err
		}
		if len(paths) == 0 {
			return 0, merr.WrapErrDataIntegrityMsg("missing MCLV on segment %d during 1024-row score sample", seg.GetSegmentID())
		}
		var allCIDs []int32
		for i, p := range paths {
			if err := ctx.Err(); err != nil {
				return 0, err
			}
			blob, rErr := t.cm.Read(ctx, p)
			if rErr != nil {
				return 0, rErr
			}
			gotGroup, cids, uErr := clusterparquet.UnmarshalMCLVParquet(blob, rows[i])
			if uErr != nil {
				return 0, uErr
			}
			if gotGroup != seg.GetClusterGroupId() {
				return 0, merr.WrapErrDataIntegrityMsg("MCLV footer group_id %d != segment cluster_group_id %d", gotGroup, seg.GetClusterGroupId())
			}
			allCIDs = append(allCIDs, cids...)
		}
		totalMCLVRows := int64(len(allCIDs))
		if totalMCLVRows == 0 {
			return 0, nil
		}
		entityFilter, dErr := t.sampleReader().sampleFilter(ctx, seg, pkField, ttlField, ttlDuration, now)
		if dErr != nil {
			return 0, dErr
		}
		needFilter := entityFilter != nil
		neededFields := typeutil.NewSet[int64](vecField.GetFieldID())
		if needFilter {
			neededFields.Insert(pkField.GetFieldID(), common.TimeStampField)
			if ttlField != nil {
				neededFields.Insert(ttlField.GetFieldID())
			}
		}
		readSchema := buildProjectedReadSchema(schema, neededFields)

		if seg.GetStorageVersion() == storage.StorageV3 && seg.GetManifest() != "" {
			takeOpts := t.appendPluginContextOpt([]storage.RwOption{
				storage.WithCollectionID(seg.GetCollectionID()),
				storage.WithVersion(seg.GetStorageVersion()),
				storage.WithStorageConfig(storageCfg),
			})
			takeReader, tErr := storage.NewManifestTakeReader(ctx, seg.GetManifest(), readSchema, takeOpts...)
			if tErr == nil {
				got := 0
				takeErr := func() error {
					defer takeReader.Close()
					for phase := 0; phase < 4 && got < want; phase++ {
						candRows := buildStridedPhaseCandidates(totalMCLVRows, want, phase)
						if len(candRows) == 0 {
							break
						}
						for start := 0; start < len(candRows) && got < want; start += refreshTakeBatchRows {
							if err := ctx.Err(); err != nil {
								return err
							}
							end := min(len(candRows), start+refreshTakeBatchRows)
							recs, err := takeReader.Take(candRows[start:end], refreshTakeParallelism)
							if err != nil {
								return err
							}
							chunkPos := 0
							var innerErr error
							for _, r := range recs {
								if innerErr == nil && r.Len() > 0 && got < want {
									vecCol, ok := storage.TryRecordColumn(r, vecField.GetFieldID())
									if !ok || vecCol == nil {
										innerErr = merr.WrapErrDataIntegrityMsg("missing vector column on segment %d during 1024-row score sample", seg.GetSegmentID())
									} else {
										var pkCol, tsColRaw, ttlCol arrow.Array
										if needFilter {
											pkCol, _ = storage.TryRecordColumn(r, pkField.GetFieldID())
											tsColRaw, _ = storage.TryRecordColumn(r, common.TimeStampField)
											if ttlField != nil {
												ttlCol, _ = storage.TryRecordColumn(r, ttlField.GetFieldID())
											}
										}
										for row := 0; row < r.Len() && got < want; row++ {
											if start+chunkPos >= end {
												innerErr = merr.WrapErrDataIntegrityMsg("take returned more rows than requested on segment %d", seg.GetSegmentID())
												break
											}
											cid := allCIDs[candRows[start+chunkPos]]
											chunkPos++
											if needFilter {
												filtered, fErr := filteredRow(pkField, pkCol, tsColRaw, ttlCol, entityFilter, row)
												if fErr != nil {
													innerErr = fErr
													break
												}
												if filtered {
													continue
												}
											}
											rawVec, isNull, vErr := extractDenseVectorBytes(vecCol, row, vecByteWidth)
											if vErr != nil {
												innerErr = vErr
												break
											}
											if isNull {
												continue
											}
											*queryBytes = append(*queryBytes, rawVec...)
											*oldCIDs = append(*oldCIDs, cid)
											got++
										}
									}
								}
								r.Release()
							}
							if innerErr != nil {
								return innerErr
							}
						}
					}
					return nil
				}()
				if takeErr != nil {
					return 0, takeErr
				}
				return got, nil
			}
			if !errors.Is(tErr, merr.ErrServiceUnimplemented) {
				return 0, tErr
			}
		} else if seg.GetManifest() == "" {
			origBytesLen := len(*queryBytes)
			origCIDsLen := len(*oldCIDs)
			if seg.GetStorageVersion() == storage.StorageV2 || seg.GetStorageVersion() == storage.StorageV3 {
				isEncrypted := t.pluginContext != nil || hookutil.GetEzByCollProperties(schema.GetProperties(), seg.GetCollectionID()) != nil
				if !isEncrypted {
					got, handled, v2Err := t.sampleStorageV2RowGroupsStrided(
						ctx, seg, allCIDs, want, schema, pkField, vecField, ttlField,
						needFilter, entityFilter, vecByteWidth, queryBytes, oldCIDs,
					)
					if v2Err != nil {
						*queryBytes = (*queryBytes)[:origBytesLen]
						*oldCIDs = (*oldCIDs)[:origCIDsLen]
						return 0, v2Err
					}
					if handled {
						return got, nil
					}
					*queryBytes = (*queryBytes)[:origBytesLen]
					*oldCIDs = (*oldCIDs)[:origCIDsLen]
				} else {
					got, handled, bErr := t.sampleBinlogChunksStrided(
						ctx, seg, allCIDs, want, readSchema, neededFields, pkField, vecField, ttlField,
						needFilter, entityFilter, vecByteWidth, queryBytes, oldCIDs,
					)
					if bErr != nil {
						*queryBytes = (*queryBytes)[:origBytesLen]
						*oldCIDs = (*oldCIDs)[:origCIDsLen]
						return 0, bErr
					}
					if handled {
						return got, nil
					}
					*queryBytes = (*queryBytes)[:origBytesLen]
					*oldCIDs = (*oldCIDs)[:origCIDsLen]
				}
			} else if seg.GetStorageVersion() == storage.StorageV1 {
				got, handled, v1Err := t.sampleStorageV1BinlogsStrided(
					ctx, seg, allCIDs, want, schema, pkField, vecField, ttlField,
					needFilter, entityFilter, vecByteWidth, queryBytes, oldCIDs,
				)
				if v1Err != nil {
					*queryBytes = (*queryBytes)[:origBytesLen]
					*oldCIDs = (*oldCIDs)[:origCIDsLen]
					return 0, v1Err
				}
				if handled {
					return got, nil
				}
				*queryBytes = (*queryBytes)[:origBytesLen]
				*oldCIDs = (*oldCIDs)[:origCIDsLen]
			}
		}
	}

	reader, entityFilter, openErr := t.openSegmentWithMCLV(ctx, seg, schema, pkField, vecField, ttlField, ttlDuration, now)
	if openErr != nil {
		if openErr == sio.EOF {
			return 0, nil
		}
		return 0, openErr
	}
	nextTargetFor := func(sampled int) int64 {
		if segRows <= int64(want) || sampled <= 0 {
			return 0
		}
		return (int64(sampled) * segRows) / int64(want)
	}
	var physIdx, nextTarget int64
	got := 0
	readErr := func() error {
		defer reader.Close()
		for got < want {
			if err := ctx.Err(); err != nil {
				return err
			}
			r, err := reader.Next()
			if err != nil {
				if err == sio.EOF {
					break
				}
				return err
			}
			if r.Len() == 0 {
				continue
			}
			cd := storage.GetRecordVectorClusterData(r)
			if cd == nil || len(cd.Stats.ClusterIDs) != r.Len() {
				return merr.WrapErrDataIntegrityMsg("missing MCLV on segment %d during 1024-row score sample", seg.GetSegmentID())
			}
			vecCol, ok := storage.TryRecordColumn(r, vecField.GetFieldID())
			if !ok || vecCol == nil {
				return merr.WrapErrDataIntegrityMsg("missing vector column on segment %d during 1024-row score sample", seg.GetSegmentID())
			}
			pkCol, _ := storage.TryRecordColumn(r, pkField.GetFieldID())
			tsColRaw, _ := storage.TryRecordColumn(r, common.TimeStampField)
			var ttlCol arrow.Array
			if ttlField != nil {
				ttlCol, _ = storage.TryRecordColumn(r, ttlField.GetFieldID())
			}
			for row := 0; row < r.Len() && got < want; row++ {
				curIdx := physIdx
				physIdx++
				if curIdx < nextTarget {
					continue
				}
				filtered, fErr := filteredRow(pkField, pkCol, tsColRaw, ttlCol, entityFilter, row)
				if fErr != nil {
					return fErr
				}
				if filtered {
					continue
				}
				rawVec, isNull, vErr := extractDenseVectorBytes(vecCol, row, vecByteWidth)
				if vErr != nil {
					return vErr
				}
				if isNull {
					continue
				}
				*queryBytes = append(*queryBytes, rawVec...)
				*oldCIDs = append(*oldCIDs, cd.Stats.ClusterIDs[row])
				got++
				nextTarget = nextTargetFor(got)
			}
		}
		return nil
	}()
	if readErr != nil {
		return 0, readErr
	}
	return got, nil
}

func (t *clusterRefreshTask) sampleSingleGroupOutboundRatios(
	ctx context.Context,
	gid int64,
	segs []*datapb.CompactionSegmentBinlogs,
	schema *schemapb.CollectionSchema,
	pkField, vecField, ttlField *schemapb.FieldSchema,
	ttlDuration time.Duration,
	now time.Time,
	headIdx *clusteringindex.Index,
	centroids []clusterutil.CentroidRow,
	flatCentroids []float32,
	metricType string,
	disableBitset []byte,
	dimInt int,
	numCentroids int,
	vecByteWidth int,
) (outGroupRatio float64, outCentroidRatio float64, sampled int, err error) {
	weighted := make([]weightedSampleSegment, 0, len(segs))
	var totalSegRows int64
	for _, seg := range segs {
		if seg == nil {
			continue
		}
		rows, rErr := t.resolveSegmentSampleRowCount(ctx, seg, vecField.GetFieldID())
		if rErr != nil {
			return 0, 0, 0, rErr
		}
		if rows <= 0 {
			continue
		}
		weighted = append(weighted, weightedSampleSegment{seg: seg, rows: rows})
		totalSegRows += rows
	}
	if len(weighted) == 0 || totalSegRows <= 0 {
		return 0, 0, 0, nil
	}

	// Order by NumOfRows DESC, SegmentID ASC so main segments dominate proportional quotas
	// and newest tiny boundary fragments neither bias NPA ratios nor trigger redundant S3 GETs.
	slices.SortFunc(weighted, func(a, b weightedSampleSegment) int {
		if c := cmp.Compare(b.rows, a.rows); c != 0 {
			return c
		}
		return cmp.Compare(a.seg.GetSegmentID(), b.seg.GetSegmentID())
	})

	rowWeights := make([]int64, len(weighted))
	for i, ws := range weighted {
		rowWeights[i] = ws.rows
	}
	targetTotal := int(min(int64(refreshScoreSampleRows), totalSegRows))
	quotas := allocateLargestRemainderQuotas(rowWeights, targetTotal)

	queryBytes := make([]byte, 0, targetTotal*vecByteWidth)
	oldCIDs := make([]int32, 0, targetTotal)
	deficit := 0

	for i, ws := range weighted {
		if len(oldCIDs) >= refreshScoreSampleRows {
			break
		}
		want := min(refreshScoreSampleRows-len(oldCIDs), quotas[i]+deficit)
		if want <= 0 {
			continue
		}
		got, sErr := t.sampleSingleGroupSegmentStrided(
			ctx, ws.seg, ws.rows, want, schema, pkField, vecField, ttlField, ttlDuration, now,
			vecByteWidth, &queryBytes, &oldCIDs,
		)
		if sErr != nil {
			return 0, 0, 0, sErr
		}
		deficit = max(0, want-got)
	}

	n := len(oldCIDs)
	if n == 0 {
		return 0, 0, 0, nil
	}
	var scratchFP32 []float32
	var cosineZeroRow []bool
	if metricType == "COSINE" {
		scratchFP32 = make([]float32, dimInt)
		cosineZeroRow = make([]bool, n)
		for i := 0; i < n; i++ {
			rawRow := queryBytes[i*vecByteWidth : (i+1)*vecByteWidth]
			zeroNorm, dErr := clusterutil.DecodeRawVectorToFloat32(rawRow, vecField.GetDataType(), dimInt, scratchFP32)
			if dErr != nil {
				return 0, 0, 0, dErr
			}
			if zeroNorm {
				cosineZeroRow[i] = true
				continue
			}
			var maxAbs float32
			for _, v := range scratchFP32 {
				av := float32(math.Abs(float64(v)))
				if av > maxAbs {
					maxAbs = av
				}
			}
			if maxAbs > 0 && maxAbs < 1e-12 {
				if normed, ok := normalizeUnitFP32(scratchFP32); ok {
					encodeTypedFloat32VectorInto(rawRow, vecField.GetDataType(), normed)
				}
			}
		}
	}
	slots, _, err := headIdx.SearchMasked(ctx, queryBytes, int64(n), 1, disableBitset, numCentroids)
	if err != nil {
		return 0, 0, 0, err
	}

	writableOldCIDs := make(map[int32]bool)
	if metricType == "COSINE" {
		for slot := range centroids {
			c := &centroids[slot]
			if c.GroupID == gid && !isSlotMasked(disableBitset, slot) {
				writableOldCIDs[c.ClusterLocalID] = true
			}
		}
	}

	var outG, outC int
	for i := 0; i < n; i++ {
		if metricType == "COSINE" && cosineZeroRow[i] {
			// COSINE zero-norm vector stays in (gid, old_cid) if still writable (0 migration).
			if writableOldCIDs[oldCIDs[i]] {
				continue
			}
			slot := firstUnmaskedSlot(disableBitset, numCentroids)
			if slot < 0 {
				return 0, 0, 0, merr.WrapErrDataIntegrityMsg("no writable centroid found for COSINE zero-norm row during score evaluation")
			}
			dst := &centroids[slot]
			if dst.GroupID != gid {
				outG++
			}
			outC++
			continue
		}

		slot := int(slots[i])
		if slot < 0 || slot >= len(centroids) || isSlotMasked(disableBitset, slot) {
			return 0, 0, 0, merr.WrapErrServiceInternalMsg("head index top-1 search returned invalid or masked centroid slot %d during outbound score evaluation", slot)
		}
		dst := &centroids[slot]
		if dst.GroupID != gid {
			outG++
		}
		if dst.GroupID != gid || dst.ClusterLocalID != oldCIDs[i] {
			outC++
		}
	}
	rg := float64(outG) / float64(n)
	rc := max(rg, float64(outC)/float64(n))
	return rg, rc, n, nil
}

func (t *clusterRefreshTask) openSegmentWithMCLV(
	ctx context.Context,
	seg *datapb.CompactionSegmentBinlogs,
	schema *schemapb.CollectionSchema,
	pkField, vecField, ttlField *schemapb.FieldSchema,
	ttlDuration time.Duration,
	now time.Time,
) (storage.RecordReader, compaction.EntityFilter, error) {
	storageCfg := t.req.GetStorageConfig()
	root := storageCfg.GetRootPath()
	deltaOpts := t.appendPluginContextOpt([]storage.RwOption{
		storage.WithDownloader(t.cm.MultiRead),
		storage.WithStorageConfig(storageCfg),
	})
	delta, err := compaction.ComposeDeleteFromDeltalogs(ctx, pkField.GetDataType(), seg, deltaOpts...)
	if err != nil {
		return nil, nil, err
	}
	entityFilter := compaction.NewEntityFilter(delta, ttlDuration.Nanoseconds(), now, seg.GetCommitTimestamp())

	paths, rows, err := packed.NewStatsResolver(seg.GetManifest(), storageCfg).
		WithVectorClusterLogs(seg.GetVectorClusterLogs()).
		VectorClusterLogs(vecField.GetFieldID(), root, seg.GetCollectionID(), seg.GetPartitionID(), seg.GetSegmentID())
	if err != nil {
		return nil, nil, err
	}
	neededFields := typeutil.NewSet[int64](common.RowIDField, common.TimeStampField, pkField.GetFieldID(), vecField.GetFieldID())
	if ttlField != nil {
		neededFields.Insert(ttlField.GetFieldID())
	}
	readSchema := proto.Clone(schema).(*schemapb.CollectionSchema)
	filtered := make([]*schemapb.FieldSchema, 0, neededFields.Len())
	for _, f := range schema.GetFields() {
		if neededFields.Contain(f.GetFieldID()) {
			filtered = append(filtered, f)
		}
	}
	readSchema.Fields = filtered
	readSchema.StructArrayFields = nil

	opts := t.appendPluginContextOpt([]storage.RwOption{
		storage.WithDownloader(t.cm.MultiRead),
		storage.WithCollectionID(seg.GetCollectionID()),
		storage.WithVersion(seg.GetStorageVersion()),
		storage.WithStorageConfig(storageCfg),
		storage.WithNeededFields(neededFields),
	})
	var reader storage.RecordReader
	if seg.GetManifest() != "" {
		reader, err = storage.NewManifestRecordReader(ctx, seg.GetManifest(), readSchema, opts...)
	} else {
		fieldBinlogs := seg.GetFieldBinlogs()
		if seg.GetStorageVersion() == storage.StorageV1 {
			v1 := make([]*datapb.FieldBinlog, 0, len(fieldBinlogs))
			for _, fb := range fieldBinlogs {
				if neededFields.Contain(fb.GetFieldID()) {
					v1 = append(v1, fb)
				}
			}
			fieldBinlogs = v1
		}
		reader, err = storage.NewBinlogRecordReader(ctx, fieldBinlogs, readSchema, opts...)
	}
	if err != nil {
		return nil, nil, err
	}
	wrapped, err := storage.WithVectorClusterLogReader(ctx, reader, vecField.GetFieldID(), seg.GetClusterGroupId(), paths, rows, opts...)
	if err != nil {
		reader.Close()
		return nil, nil, err
	}
	return wrapped, entityFilter, nil
}

func extractDenseVectorBytes(col arrow.Array, row int, vecByteWidth int) ([]byte, bool, error) {
	if col == nil || col.IsNull(row) {
		return nil, true, nil
	}
	switch arr := col.(type) {
	case *array.FixedSizeBinary:
		v := arr.Value(row)
		if len(v) != vecByteWidth {
			return nil, false, merr.WrapErrDataIntegrityMsg("dense vector row width %d != %d", len(v), vecByteWidth)
		}
		return v, false, nil
	case *array.Binary:
		v := arr.Value(row)
		if len(v) != vecByteWidth {
			return nil, false, merr.WrapErrDataIntegrityMsg("nullable dense vector row width %d != %d", len(v), vecByteWidth)
		}
		return v, false, nil
	default:
		return nil, false, merr.WrapErrDataIntegrityMsg("unexpected dense vector Arrow column %T", col)
	}
}

func filteredRow(
	pkField *schemapb.FieldSchema,
	pkCol arrow.Array,
	tsColRaw arrow.Array,
	ttlCol arrow.Array,
	entityFilter compaction.EntityFilter,
	row int,
) (bool, error) {
	if entityFilter == nil {
		return false, nil
	}
	if pkCol == nil {
		return false, merr.WrapErrDataIntegrityMsg("missing primary key column during refresh entity filter")
	}
	tsCol, ok := tsColRaw.(*array.Int64)
	if !ok || tsCol == nil {
		return false, merr.WrapErrDataIntegrityMsg("missing or invalid timestamp column %T during refresh entity filter", tsColRaw)
	}
	var pk any
	switch pkField.GetDataType() {
	case schemapb.DataType_Int64:
		arr, ok := pkCol.(*array.Int64)
		if !ok {
			return false, merr.WrapErrDataIntegrityMsg("unexpected Int64 primary key column %T", pkCol)
		}
		pk = arr.Value(row)
	case schemapb.DataType_VarChar, schemapb.DataType_String:
		switch arr := pkCol.(type) {
		case *array.String:
			pk = arr.Value(row)
		case *array.LargeString:
			pk = arr.Value(row)
		default:
			return false, merr.WrapErrDataIntegrityMsg("unexpected VarChar primary key column %T", pkCol)
		}
	default:
		return false, merr.WrapErrDataIntegrityMsg("unsupported primary key data type %s", pkField.GetDataType())
	}
	expireTs := int64(-1)
	if ttlCol != nil && !ttlCol.IsNull(row) {
		arr, ok := ttlCol.(*array.Int64)
		if !ok {
			return false, merr.WrapErrDataIntegrityMsg("unexpected TTL column %T", ttlCol)
		}
		expireTs = arr.Value(row)
	}
	return entityFilter.Filtered(pk, uint64(tsCol.Value(row)), expireTs), nil
}

type v2ParquetGroupHandle struct {
	pf         *file.Reader
	fr         *pqarrow.FileReader
	fieldToCol map[int64]int
}

func (h *v2ParquetGroupHandle) close() {
	if h != nil && h.pf != nil {
		_ = h.pf.Close()
	}
}

func (t clusterSampleReader) openV2ParquetGroupHandle(
	ctx context.Context,
	fb *datapb.FieldBinlog,
	logPath string,
) (*v2ParquetGroupHandle, error) {
	sz, err := t.cm.Size(ctx, logPath)
	if err != nil {
		return nil, err
	}
	if sz <= 0 {
		return nil, merr.WrapErrDataIntegrityMsg("invalid StorageV2 packed parquet size %d at %q", sz, logPath)
	}
	sr, err := clusterparquet.NewSizedReaderAtSeeker(ctx, sz, clusterparquet.NewChunkRangeReadFunc(t.cm, logPath))
	if err != nil {
		return nil, err
	}
	pf, err := file.NewParquetReader(sr)
	if err != nil {
		return nil, err
	}
	fr, err := pqarrow.NewFileReader(pf, pqarrow.ArrowReadProperties{BatchSize: 1024}, memory.DefaultAllocator)
	if err != nil {
		_ = pf.Close()
		return nil, err
	}
	sc, err := fr.Schema()
	if err != nil {
		_ = pf.Close()
		return nil, err
	}
	fieldToCol := make(map[int64]int, sc.NumFields())
	children := fb.GetChildFields()
	for colIdx := 0; colIdx < sc.NumFields(); colIdx++ {
		af := sc.Field(colIdx)
		fid := int64(-1)
		hasFID := false
		if metaIdx := af.Metadata.FindKey(packed.ArrowFieldIdMetadataKey); metaIdx >= 0 {
			if parsed, pErr := strconv.ParseInt(af.Metadata.Values()[metaIdx], 10, 64); pErr == nil {
				fid = parsed
				hasFID = true
			}
		}
		if !hasFID {
			if parsed, pErr := strconv.ParseInt(af.Name, 10, 64); pErr == nil {
				fid = parsed
				hasFID = true
			}
		}
		if !hasFID && colIdx < len(children) && len(children) == sc.NumFields() {
			fid = children[colIdx]
			hasFID = true
		}
		if !hasFID && sc.NumFields() == 1 && fb.GetFieldID() > 0 {
			fid = fb.GetFieldID()
			hasFID = true
		}
		if hasFID && (fid > 0 || fid == common.RowIDField || fid == common.TimeStampField) {
			if af.Metadata.FindKey(packed.ArrowFieldIdMetadataKey) >= 0 || len(children) == sc.NumFields() || sc.NumFields() == 1 {
				fieldToCol[fid] = colIdx
			}
		}
	}
	return &v2ParquetGroupHandle{pf: pf, fr: fr, fieldToCol: fieldToCol}, nil
}

func binlogOrderKey(b *datapb.Binlog) (int64, bool) {
	if b.GetLogID() > 0 {
		return b.GetLogID(), true
	}
	if _, _, _, _, logID, ok := metautil.ParseInsertLogPath(b.GetLogPath()); ok && logID > 0 {
		return logID, true
	}
	return 0, false
}

func sortBinlogsByLogOrder(binlogs []*datapb.Binlog) {
	allHaveKey := len(binlogs) > 1
	for _, b := range binlogs {
		if _, ok := binlogOrderKey(b); !ok {
			allHaveKey = false
			break
		}
	}
	if !allHaveKey {
		return
	}
	slices.SortStableFunc(binlogs, func(a, b *datapb.Binlog) int {
		ka, _ := binlogOrderKey(a)
		kb, _ := binlogOrderKey(b)
		return cmp.Compare(ka, kb)
	})
}

func readV2ParquetColumnAtSortedOffsets(
	ctx context.Context,
	h *v2ParquetGroupHandle,
	colIdx int,
	sortedOffsets []int64,
	visit func(targetIdx int, arr arrow.Array, row int) error,
) error {
	return readV2ParquetColumnAtSortedOffsetsWithStop(ctx, h, colIdx, sortedOffsets, nil, visit)
}

func readV2ParquetColumnAtSortedOffsetsWithStop(
	ctx context.Context,
	h *v2ParquetGroupHandle,
	colIdx int,
	sortedOffsets []int64,
	stopEarly func() bool,
	visit func(targetIdx int, arr arrow.Array, row int) error,
) error {
	if len(sortedOffsets) == 0 {
		return nil
	}
	numRG := h.pf.NumRowGroups()
	var rgStart int64
	pos := 0
	for rg := 0; rg < numRG && pos < len(sortedOffsets); rg++ {
		if stopEarly != nil && stopEarly() {
			return nil
		}
		rgRows := h.pf.RowGroup(rg).NumRows()
		rgEnd := rgStart + rgRows
		if sortedOffsets[pos] >= rgEnd {
			rgStart = rgEnd
			continue
		}
		endPos := pos
		for endPos < len(sortedOffsets) && sortedOffsets[endPos] < rgEnd {
			endPos++
		}
		rr, err := h.fr.GetRecordReader(ctx, []int{colIdx}, []int{rg})
		if err != nil {
			return err
		}
		batchStart := rgStart
		curPos := pos
		var visitErr error
		stopped := false
		for curPos < endPos && rr.Next() {
			rec := rr.Record()
			n := rec.NumRows()
			if n <= 0 {
				continue
			}
			batchEnd := batchStart + n
			col := rec.Column(0)
			for curPos < endPos && sortedOffsets[curPos] < batchEnd {
				if stopEarly != nil && stopEarly() {
					stopped = true
					break
				}
				row := int(sortedOffsets[curPos] - batchStart)
				if err := visit(curPos, col, row); err != nil {
					visitErr = err
					break
				}
				curPos++
			}
			batchStart = batchEnd
			if visitErr != nil || stopped {
				break
			}
		}
		rErr := rr.Err()
		rr.Release()
		if visitErr != nil {
			return visitErr
		}
		if rErr != nil && !errors.Is(rErr, sio.EOF) {
			return rErr
		}
		if stopped || (stopEarly != nil && stopEarly()) {
			return nil
		}
		if curPos != endPos {
			return merr.WrapErrDataIntegrityMsg("short StorageV2 row group %d read (%d/%d targets)", rg, curPos-pos, endPos-pos)
		}
		pos = endPos
		rgStart = rgEnd
	}
	if pos != len(sortedOffsets) && (stopEarly == nil || !stopEarly()) {
		return merr.WrapErrDataIntegrityMsg("StorageV2 parquet row count shorter than target offset %d", sortedOffsets[pos])
	}
	return nil
}

// sampleStorageV2RowGroupsStrided reads ONLY the Parquet footers and hit RowGroups/columns of plaintext
// StorageV2 packed segments via SizedReaderAtSeeker HTTP Range requests, avoiding full-segment vector scans.
// Each column group maps global offsets across its own rolled file list independently so scalar and vector
// column groups with different file counts still skip non-targeted files and non-targeted RowGroups.
func (t *clusterRefreshTask) sampleStorageV2RowGroupsStrided(
	ctx context.Context,
	seg *datapb.CompactionSegmentBinlogs,
	allCIDs []int32,
	want int,
	schema *schemapb.CollectionSchema,
	pkField, vecField, ttlField *schemapb.FieldSchema,
	needFilter bool,
	entityFilter compaction.EntityFilter,
	vecByteWidth int,
	queryBytes *[]byte,
	oldCIDs *[]int32,
) (int, bool, error) {
	if t.pluginContext != nil || hookutil.GetEzByCollProperties(schema.GetProperties(), seg.GetCollectionID()) != nil {
		return 0, false, nil
	}
	// Struct arrays are irrelevant here since we only project PK, TS, optional TTL, and dense Vec.
	fbs := make([]*datapb.FieldBinlog, 0, len(seg.GetFieldBinlogs()))
	for _, rawFB := range seg.GetFieldBinlogs() {
		if rawFB == nil || len(rawFB.GetBinlogs()) == 0 {
			continue
		}
		cloned := proto.Clone(rawFB).(*datapb.FieldBinlog)
		sortBinlogsByLogOrder(cloned.Binlogs)
		fbs = append(fbs, cloned)
	}
	if len(fbs) == 0 {
		return 0, false, nil
	}
	slices.SortFunc(fbs, func(a, b *datapb.FieldBinlog) int {
		return cmp.Compare(a.GetFieldID(), b.GetFieldID())
	})

	totalMCLVRows := int64(len(allCIDs))
	handles := make([][]*v2ParquetGroupHandle, len(fbs))
	groupFileRows := make([][]int64, len(fbs))
	for gIdx, fb := range fbs {
		handles[gIdx] = make([]*v2ParquetGroupHandle, len(fb.GetBinlogs()))
	}
	defer func() {
		for gIdx := range handles {
			for fIdx := range handles[gIdx] {
				handles[gIdx][fIdx].close()
			}
		}
	}()
	getHandle := func(groupIdx, fileIdx int) (*v2ParquetGroupHandle, error) {
		if h := handles[groupIdx][fileIdx]; h != nil {
			return h, nil
		}
		lp := fbs[groupIdx].GetBinlogs()[fileIdx].GetLogPath()
		if lp == "" {
			return nil, merr.WrapErrDataIntegrityMsg("empty StorageV2 binlog path on segment %d", seg.GetSegmentID())
		}
		h, err := t.sampleReader().openV2ParquetGroupHandle(ctx, fbs[groupIdx], lp)
		if err != nil {
			return nil, err
		}
		handles[groupIdx][fileIdx] = h
		return h, nil
	}
	ensureGroupFileRows := func(groupIdx int) ([]int64, bool, error) {
		if rows := groupFileRows[groupIdx]; rows != nil {
			return rows, true, nil
		}
		binlogs := fbs[groupIdx].GetBinlogs()
		rows := make([]int64, len(binlogs))
		var sum int64
		for fIdx, b := range binlogs {
			h, err := getHandle(groupIdx, fIdx)
			if err != nil {
				return nil, false, err
			}
			n := h.pf.NumRows()
			if n <= 0 || (b.GetEntriesNum() > 0 && b.GetEntriesNum() != n) || n > math.MaxInt64-sum {
				return nil, false, nil
			}
			rows[fIdx] = n
			sum += n
		}
		if sum != totalMCLVRows {
			return nil, false, nil
		}
		groupFileRows[groupIdx] = rows
		return rows, true, nil
	}
	fieldOwnerGroup := make(map[int64]int, 4)
	resolveFieldGroup := func(fid int64) (groupIdx int, present bool, valid bool, err error) {
		if gIdx, ok := fieldOwnerGroup[fid]; ok {
			return gIdx, true, true, nil
		}
		for pass := 0; pass < 2; pass++ {
			for gIdx, fb := range fbs {
				matchMeta := slices.Contains(fb.GetChildFields(), fid) || (len(fb.GetChildFields()) == 0 && fb.GetFieldID() == fid)
				if (pass == 0) != matchMeta {
					continue
				}
				if pass == 0 && slices.Contains(fb.GetChildFields(), fid) {
					if _, ok, rErr := ensureGroupFileRows(gIdx); rErr != nil || !ok {
						return 0, true, false, rErr
					}
					fieldOwnerGroup[fid] = gIdx
					return gIdx, true, true, nil
				}
				h, hErr := getHandle(gIdx, 0)
				if hErr != nil {
					return 0, false, false, hErr
				}
				if _, ok := h.fieldToCol[fid]; ok {
					if _, okRows, rErr := ensureGroupFileRows(gIdx); rErr != nil || !okRows {
						return 0, true, false, rErr
					}
					fieldOwnerGroup[fid] = gIdx
					return gIdx, true, true, nil
				}
			}
		}
		return 0, false, false, nil
	}
	readFieldAtGlobalOffsets := func(
		groupIdx int,
		fid int64,
		globalOffsets []int64,
		stopEarly func() bool,
		visit func(targetIdx int, arr arrow.Array, row int) error,
	) (bool, error) {
		if len(globalOffsets) == 0 {
			return true, nil
		}
		fileRows, ok, err := ensureGroupFileRows(groupIdx)
		if err != nil || !ok {
			return false, err
		}
		var fileStart int64
		pos := 0
		for fIdx, n := range fileRows {
			if pos >= len(globalOffsets) || (stopEarly != nil && stopEarly()) {
				break
			}
			fileEnd := fileStart + n
			if globalOffsets[pos] >= fileEnd {
				fileStart = fileEnd
				continue
			}
			endPos := pos
			for endPos < len(globalOffsets) && globalOffsets[endPos] < fileEnd {
				endPos++
			}
			h, err := getHandle(groupIdx, fIdx)
			if err != nil {
				return false, err
			}
			colIdx, hasCol := h.fieldToCol[fid]
			if !hasCol {
				return false, nil
			}
			localOffsets := make([]int64, endPos-pos)
			for i := range localOffsets {
				localOffsets[i] = globalOffsets[pos+i] - fileStart
			}
			basePos := pos
			if err := readV2ParquetColumnAtSortedOffsetsWithStop(ctx, h, colIdx, localOffsets, stopEarly, func(localIdx int, arr arrow.Array, row int) error {
				return visit(basePos+localIdx, arr, row)
			}); err != nil {
				return false, err
			}
			pos = endPos
			fileStart = fileEnd
		}
		return pos == len(globalOffsets) || (stopEarly != nil && stopEarly()), nil
	}

	vecGroupIdx, _, hasVec, err := resolveFieldGroup(vecField.GetFieldID())
	if err != nil || !hasVec {
		return 0, false, err
	}
	var pkGroupIdx, tsGroupIdx, ttlGroupIdx int
	var hasTTL bool
	defaultTTL := int64(-1)
	if needFilter {
		var hasPK, hasTS bool
		pkGroupIdx, _, hasPK, err = resolveFieldGroup(pkField.GetFieldID())
		if err != nil || !hasPK {
			return 0, false, err
		}
		tsGroupIdx, _, hasTS, err = resolveFieldGroup(common.TimeStampField)
		if err != nil || !hasTS {
			return 0, false, err
		}
		if ttlField != nil {
			var ttlPresent, ttlValid bool
			ttlGroupIdx, ttlPresent, ttlValid, err = resolveFieldGroup(ttlField.GetFieldID())
			if err != nil || (ttlPresent && !ttlValid) {
				return 0, false, err
			}
			hasTTL = ttlPresent && ttlValid
			if !hasTTL && ttlField.GetDefaultValue() != nil {
				defaultTTL = ttlField.GetDefaultValue().GetTimestamptzData()
			}
		}
	}

	got := 0
	for phase := 0; phase < 4 && got < want; phase++ {
		candRows := buildStridedPhaseCandidates(totalMCLVRows, want, phase)
		if len(candRows) == 0 {
			break
		}

		liveGlobal := candRows
		if needFilter {
			pks := make([]any, len(candRows))
			ok, err := readFieldAtGlobalOffsets(pkGroupIdx, pkField.GetFieldID(), candRows, nil, func(tIdx int, arr arrow.Array, row int) error {
				switch pkField.GetDataType() {
				case schemapb.DataType_Int64:
					a, ok := arr.(*array.Int64)
					if !ok {
						return merr.WrapErrDataIntegrityMsg("unexpected Int64 PK column %T", arr)
					}
					pks[tIdx] = a.Value(row)
				case schemapb.DataType_VarChar, schemapb.DataType_String:
					switch a := arr.(type) {
					case *array.String:
						pks[tIdx] = a.Value(row)
					case *array.LargeString:
						pks[tIdx] = a.Value(row)
					default:
						return merr.WrapErrDataIntegrityMsg("unexpected string PK column %T", arr)
					}
				default:
					return merr.WrapErrDataIntegrityMsg("unsupported PK type %s", pkField.GetDataType())
				}
				return nil
			})
			if err != nil || !ok {
				return 0, false, err
			}
			tss := make([]uint64, len(candRows))
			ok, err = readFieldAtGlobalOffsets(tsGroupIdx, common.TimeStampField, candRows, nil, func(tIdx int, arr arrow.Array, row int) error {
				a, ok := arr.(*array.Int64)
				if !ok {
					return merr.WrapErrDataIntegrityMsg("unexpected timestamp column %T", arr)
				}
				tss[tIdx] = uint64(a.Value(row))
				return nil
			})
			if err != nil || !ok {
				return 0, false, err
			}
			ttls := make([]int64, len(candRows))
			for i := range ttls {
				ttls[i] = defaultTTL
			}
			if ttlField != nil && hasTTL {
				ok, err = readFieldAtGlobalOffsets(ttlGroupIdx, ttlField.GetFieldID(), candRows, nil, func(tIdx int, arr arrow.Array, row int) error {
					if !arr.IsNull(row) {
						a, ok := arr.(*array.Int64)
						if !ok {
							return merr.WrapErrDataIntegrityMsg("unexpected TTL column %T", arr)
						}
						ttls[tIdx] = a.Value(row)
					}
					return nil
				})
				if err != nil || !ok {
					return 0, false, err
				}
			}
			filtered := make([]int64, 0, len(candRows))
			for i, off := range candRows {
				if !entityFilter.Filtered(pks[i], tss[i], ttls[i]) {
					filtered = append(filtered, off)
				}
			}
			liveGlobal = filtered
		}

		if len(liveGlobal) == 0 {
			continue
		}
		// Keep all remaining live candidates in this phase so any NULL vector rows can still refill up to want.
		ok, err := readFieldAtGlobalOffsets(vecGroupIdx, vecField.GetFieldID(), liveGlobal, func() bool { return got >= want }, func(tIdx int, arr arrow.Array, row int) error {
			if got >= want {
				return nil
			}
			rawVec, isNull, vErr := extractDenseVectorBytes(arr, row, vecByteWidth)
			if vErr != nil {
				return vErr
			}
			if isNull {
				return nil
			}
			*queryBytes = append(*queryBytes, rawVec...)
			*oldCIDs = append(*oldCIDs, allCIDs[liveGlobal[tIdx]])
			got++
			return nil
		})
		if err != nil || !ok {
			return 0, false, err
		}
	}
	return got, true, nil
}

// sampleStorageV1BinlogsStrided maps global strided sample offsets onto each StorageV1 field's
// own Binlogs list using per-file EntriesNum metadata (requiring EntriesNum > 0 and sum == totalMCLVRows,
// safely falling back to sequential decoding when EntriesNum is absent or mismatched). Non-targeted
// binlog files receive zero I/O, and targeted shards are decoded via the standard BinlogRecordReader.
func (t *clusterRefreshTask) sampleStorageV1BinlogsStrided(
	ctx context.Context,
	seg *datapb.CompactionSegmentBinlogs,
	allCIDs []int32,
	want int,
	schema *schemapb.CollectionSchema,
	pkField, vecField, ttlField *schemapb.FieldSchema,
	needFilter bool,
	entityFilter compaction.EntityFilter,
	vecByteWidth int,
	queryBytes *[]byte,
	oldCIDs *[]int32,
) (int, bool, error) {
	totalMCLVRows := int64(len(allCIDs))
	if totalMCLVRows <= 0 {
		return 0, true, nil
	}

	type v1FieldTrack struct {
		field   *schemapb.FieldSchema
		binlogs []*datapb.Binlog
	}
	resolveTrack := func(f *schemapb.FieldSchema) (*v1FieldTrack, bool) {
		if f == nil {
			return nil, false
		}
		for _, fb := range seg.GetFieldBinlogs() {
			if fb.GetFieldID() != f.GetFieldID() {
				continue
			}
			if len(fb.GetBinlogs()) == 0 {
				return nil, false
			}
			cloned := make([]*datapb.Binlog, len(fb.GetBinlogs()))
			for i, b := range fb.GetBinlogs() {
				cloned[i] = proto.Clone(b).(*datapb.Binlog)
			}
			sortBinlogsByLogOrder(cloned)
			var sum int64
			for _, b := range cloned {
				n := b.GetEntriesNum()
				if n <= 0 || b.GetLogPath() == "" || n > math.MaxInt64-sum {
					return nil, false
				}
				sum += n
			}
			if sum != totalMCLVRows {
				return nil, false
			}
			return &v1FieldTrack{field: f, binlogs: cloned}, true
		}
		return nil, false
	}

	vecTrack, ok := resolveTrack(vecField)
	if !ok {
		return 0, false, nil
	}
	var pkTrack, tsTrack, ttlTrack *v1FieldTrack
	if needFilter {
		pkTrack, ok = resolveTrack(pkField)
		if !ok {
			return 0, false, nil
		}
		tsField := typeutil.GetField(schema, common.TimeStampField)
		if tsField == nil {
			tsField = &schemapb.FieldSchema{
				FieldID:  common.TimeStampField,
				Name:     common.TimeStampFieldName,
				DataType: schemapb.DataType_Int64,
			}
		}
		tsTrack, ok = resolveTrack(tsField)
		if !ok {
			return 0, false, nil
		}
		if ttlField != nil {
			ttlTrack, ok = resolveTrack(ttlField)
			if !ok {
				// Fall back to sequential reader whenever ttlField is absent (evolved column) or unaligned.
				return 0, false, nil
			}
		}
	}

	readTrackAtGlobalOffsets := func(
		tr *v1FieldTrack,
		globalOffsets []int64,
		stopEarly func() bool,
		visit func(targetIdx int, arr arrow.Array, row int) error,
	) (bool, error) {
		if len(globalOffsets) == 0 {
			return true, nil
		}
		fid := tr.field.GetFieldID()
		singleFieldSet := typeutil.NewSet[int64](fid)
		singleSchema := &schemapb.CollectionSchema{
			Name:       schema.GetName(),
			Properties: schema.GetProperties(),
			Fields:     []*schemapb.FieldSchema{tr.field},
		}

		var fileStart int64
		pos := 0
		for c, b := range tr.binlogs {
			if pos >= len(globalOffsets) || (stopEarly != nil && stopEarly()) {
				break
			}
			expectedRows := b.GetEntriesNum()
			fileEnd := fileStart + expectedRows
			if globalOffsets[pos] >= fileEnd {
				fileStart = fileEnd
				continue
			}
			endPos := pos
			for endPos < len(globalOffsets) && globalOffsets[endPos] < fileEnd {
				endPos++
			}
			localOffsets := make([]int64, endPos-pos)
			for i := range localOffsets {
				localOffsets[i] = globalOffsets[pos+i] - fileStart
			}
			basePos := pos

			opts := t.appendPluginContextOpt([]storage.RwOption{
				storage.WithDownloader(t.cm.MultiRead),
				storage.WithCollectionID(seg.GetCollectionID()),
				storage.WithVersion(storage.StorageV1),
				storage.WithStorageConfig(t.req.GetStorageConfig()),
				storage.WithNeededFields(singleFieldSet),
			})
			shardFB := []*datapb.FieldBinlog{{
				FieldID: fid,
				Binlogs: []*datapb.Binlog{b},
			}}
			reader, err := storage.NewBinlogRecordReader(ctx, shardFB, singleSchema, opts...)
			if err != nil {
				return false, err
			}
			shardOK, cErr := func() (bool, error) {
				defer reader.Close()
				var localPos int64
				cursor := 0
				for {
					if stopEarly != nil && stopEarly() {
						return true, nil
					}
					if err := ctx.Err(); err != nil {
						return false, err
					}
					r, err := reader.Next()
					if err != nil {
						if errors.Is(err, sio.EOF) {
							break
						}
						return false, err
					}
					if r.Len() == 0 {
						continue
					}
					batchEnd := localPos + int64(r.Len())
					if cursor < len(localOffsets) && localOffsets[cursor] < batchEnd {
						col, okCol := storage.TryRecordColumn(r, fid)
						if !okCol || col == nil {
							return false, merr.WrapErrDataIntegrityMsg("missing field %d on StorageV1 segment %d shard %d", fid, seg.GetSegmentID(), c)
						}
						for cursor < len(localOffsets) && localOffsets[cursor] < batchEnd {
							if stopEarly != nil && stopEarly() {
								return true, nil
							}
							row := int(localOffsets[cursor] - localPos)
							if err := visit(basePos+cursor, col, row); err != nil {
								return false, err
							}
							cursor++
						}
					}
					localPos = batchEnd
				}
				if localPos != expectedRows || cursor < len(localOffsets) {
					return false, nil
				}
				return true, nil
			}()
			if cErr != nil || !shardOK {
				return false, cErr
			}

			pos = endPos
			fileStart = fileEnd
		}
		return true, nil
	}

	got := 0
	for phase := 0; phase < 4 && got < want; phase++ {
		candRows := buildStridedPhaseCandidates(totalMCLVRows, want, phase)
		if len(candRows) == 0 {
			break
		}

		liveGlobal := candRows
		if needFilter {
			pks := make([]any, len(candRows))
			ok, err := readTrackAtGlobalOffsets(pkTrack, candRows, nil, func(tIdx int, arr arrow.Array, row int) error {
				switch pkField.GetDataType() {
				case schemapb.DataType_Int64:
					a, ok := arr.(*array.Int64)
					if !ok {
						return merr.WrapErrDataIntegrityMsg("unexpected Int64 PK column %T", arr)
					}
					pks[tIdx] = a.Value(row)
				case schemapb.DataType_VarChar, schemapb.DataType_String:
					switch a := arr.(type) {
					case *array.String:
						pks[tIdx] = a.Value(row)
					case *array.LargeString:
						pks[tIdx] = a.Value(row)
					default:
						return merr.WrapErrDataIntegrityMsg("unexpected string PK column %T", arr)
					}
				default:
					return merr.WrapErrDataIntegrityMsg("unsupported PK type %s", pkField.GetDataType())
				}
				return nil
			})
			if err != nil || !ok {
				return 0, false, err
			}
			tss := make([]uint64, len(candRows))
			ok, err = readTrackAtGlobalOffsets(tsTrack, candRows, nil, func(tIdx int, arr arrow.Array, row int) error {
				a, ok := arr.(*array.Int64)
				if !ok {
					return merr.WrapErrDataIntegrityMsg("unexpected timestamp column %T", arr)
				}
				tss[tIdx] = uint64(a.Value(row))
				return nil
			})
			if err != nil || !ok {
				return 0, false, err
			}
			ttls := make([]int64, len(candRows))
			for i := range ttls {
				ttls[i] = -1
			}
			if ttlTrack != nil {
				ok, err = readTrackAtGlobalOffsets(ttlTrack, candRows, nil, func(tIdx int, arr arrow.Array, row int) error {
					if !arr.IsNull(row) {
						a, ok := arr.(*array.Int64)
						if !ok {
							return merr.WrapErrDataIntegrityMsg("unexpected TTL column %T", arr)
						}
						ttls[tIdx] = a.Value(row)
					}
					return nil
				})
				if err != nil || !ok {
					return 0, false, err
				}
			}
			filtered := make([]int64, 0, len(candRows))
			for i, off := range candRows {
				if !entityFilter.Filtered(pks[i], tss[i], ttls[i]) {
					filtered = append(filtered, off)
				}
			}
			liveGlobal = filtered
		}

		if len(liveGlobal) == 0 {
			continue
		}
		ok, err := readTrackAtGlobalOffsets(vecTrack, liveGlobal, func() bool { return got >= want }, func(tIdx int, arr arrow.Array, row int) error {
			if got >= want {
				return nil
			}
			rawVec, isNull, vErr := extractDenseVectorBytes(arr, row, vecByteWidth)
			if vErr != nil {
				return vErr
			}
			if isNull {
				return nil
			}
			*queryBytes = append(*queryBytes, rawVec...)
			*oldCIDs = append(*oldCIDs, allCIDs[liveGlobal[tIdx]])
			got++
			return nil
		})
		if err != nil || !ok {
			return 0, false, err
		}
	}
	return got, true, nil
}

// projectedSampleChunks validates that the same physical offsets address all
// selected fields. Callers can fall back to a projected sequential reader.
func projectedSampleChunks(seg *datapb.CompactionSegmentBinlogs, neededFields typeutil.UniqueSet, totalRows int64) ([]*datapb.FieldBinlog, []int64) {
	fieldBinlogs := seg.GetFieldBinlogs()
	if seg.GetStorageVersion() == storage.StorageV1 {
		v1 := make([]*datapb.FieldBinlog, 0, len(fieldBinlogs))
		for _, fb := range fieldBinlogs {
			if neededFields.Contain(fb.GetFieldID()) {
				cloned := proto.Clone(fb).(*datapb.FieldBinlog)
				sortBinlogsByLogOrder(cloned.Binlogs)
				v1 = append(v1, cloned)
			}
		}
		fieldBinlogs = v1
	}
	if len(fieldBinlogs) == 0 {
		return nil, nil
	}
	numChunks := len(fieldBinlogs[0].GetBinlogs())
	if numChunks == 0 {
		return nil, nil
	}
	for _, fb := range fieldBinlogs[1:] {
		if len(fb.GetBinlogs()) != numChunks {
			// V1 supports fields added in later chunks via its sequential reader.
			if seg.GetStorageVersion() == storage.StorageV1 {
				return fieldBinlogs, nil
			}
			return nil, nil
		}
	}
	chunkRows := make([]int64, numChunks)
	var sumRows int64
	for c := 0; c < numChunks; c++ {
		n := fieldBinlogs[0].GetBinlogs()[c].GetEntriesNum()
		if n <= 0 && numChunks == 1 {
			n = totalRows
		}
		if n <= 0 {
			return fieldBinlogs, nil
		}
		for _, fb := range fieldBinlogs[1:] {
			if other := fb.GetBinlogs()[c].GetEntriesNum(); other > 0 && other != n {
				return fieldBinlogs, nil
			}
		}
		chunkRows[c] = n
		sumRows += n
	}
	if sumRows != totalRows {
		return fieldBinlogs, nil
	}

	return fieldBinlogs, chunkRows
}

// sampleBinlogChunksStrided skips untouched binlog shards using per-shard EntriesNum metadata
// on StorageV1 (and CMEK StorageV2) segments, projecting only neededFields and stopping early
// once each hit shard's last target offset is consumed.
func (t *clusterRefreshTask) sampleBinlogChunksStrided(
	ctx context.Context,
	seg *datapb.CompactionSegmentBinlogs,
	allCIDs []int32,
	want int,
	readSchema *schemapb.CollectionSchema,
	neededFields typeutil.UniqueSet,
	pkField, vecField, ttlField *schemapb.FieldSchema,
	needFilter bool,
	entityFilter compaction.EntityFilter,
	vecByteWidth int,
	queryBytes *[]byte,
	oldCIDs *[]int32,
) (int, bool, error) {
	totalMCLVRows := int64(len(allCIDs))
	fieldBinlogs, chunkRows := projectedSampleChunks(seg, neededFields, totalMCLVRows)
	numChunks := len(chunkRows)
	if numChunks == 0 {
		return 0, false, nil
	}

	opts := t.appendPluginContextOpt([]storage.RwOption{
		storage.WithDownloader(t.cm.MultiRead),
		storage.WithCollectionID(seg.GetCollectionID()),
		storage.WithVersion(seg.GetStorageVersion()),
		storage.WithStorageConfig(t.req.GetStorageConfig()),
		storage.WithNeededFields(neededFields),
	})

	got := 0
	for phase := 0; phase < 4 && got < want; phase++ {
		candRows := buildStridedPhaseCandidates(totalMCLVRows, want, phase)
		if len(candRows) == 0 {
			break
		}

		var chunkStart int64
		pos := 0
		for c := 0; c < numChunks && pos < len(candRows) && got < want; c++ {
			chunkEnd := chunkStart + chunkRows[c]
			if candRows[pos] >= chunkEnd {
				chunkStart = chunkEnd
				continue
			}
			endPos := pos
			for endPos < len(candRows) && candRows[endPos] < chunkEnd {
				endPos++
			}
			localOffsets := make([]int64, endPos-pos)
			for i := range localOffsets {
				localOffsets[i] = candRows[pos+i] - chunkStart
			}

			chunkFBs := make([]*datapb.FieldBinlog, len(fieldBinlogs))
			for i, fb := range fieldBinlogs {
				cloned := proto.Clone(fb).(*datapb.FieldBinlog)
				cloned.Binlogs = []*datapb.Binlog{fb.GetBinlogs()[c]}
				chunkFBs[i] = cloned
			}
			reader, err := storage.NewBinlogRecordReader(ctx, chunkFBs, readSchema, opts...)
			if err != nil {
				if errors.Is(err, sio.EOF) {
					pos = endPos
					chunkStart = chunkEnd
					continue
				}
				return 0, false, err
			}
			cErr := func() error {
				defer reader.Close()
				var localPos int64
				targetCursor := 0
				for targetCursor < len(localOffsets) && got < want {
					if err := ctx.Err(); err != nil {
						return err
					}
					r, err := reader.Next()
					if err != nil {
						if errors.Is(err, sio.EOF) {
							break
						}
						return err
					}
					if r.Len() == 0 {
						continue
					}
					batchEnd := localPos + int64(r.Len())
					if localOffsets[targetCursor] >= batchEnd {
						localPos = batchEnd
						continue
					}
					vecCol, ok := storage.TryRecordColumn(r, vecField.GetFieldID())
					if !ok || vecCol == nil {
						return merr.WrapErrDataIntegrityMsg("missing vector column on segment %d shard %d", seg.GetSegmentID(), c)
					}
					var pkCol, tsColRaw, ttlCol arrow.Array
					if needFilter {
						pkCol, _ = storage.TryRecordColumn(r, pkField.GetFieldID())
						tsColRaw, _ = storage.TryRecordColumn(r, common.TimeStampField)
						if ttlField != nil {
							ttlCol, _ = storage.TryRecordColumn(r, ttlField.GetFieldID())
						}
					}
					for targetCursor < len(localOffsets) && localOffsets[targetCursor] < batchEnd && got < want {
						row := int(localOffsets[targetCursor] - localPos)
						globalIdx := chunkStart + localOffsets[targetCursor]
						targetCursor++
						if needFilter {
							filtered, fErr := filteredRow(pkField, pkCol, tsColRaw, ttlCol, entityFilter, row)
							if fErr != nil {
								return fErr
							}
							if filtered {
								continue
							}
						}
						rawVec, isNull, vErr := extractDenseVectorBytes(vecCol, row, vecByteWidth)
						if vErr != nil {
							return vErr
						}
						if isNull {
							continue
						}
						*queryBytes = append(*queryBytes, rawVec...)
						*oldCIDs = append(*oldCIDs, allCIDs[globalIdx])
						got++
					}
					localPos = batchEnd
				}
				return nil
			}()
			if cErr != nil {
				return 0, false, cErr
			}

			pos = endPos
			chunkStart = chunkEnd
		}
	}
	return got, true, nil
}

func isRefreshSampleGroup(g *clusteringpb.GroupState, segments map[int64][]*datapb.CompactionSegmentBinlogs) bool {
	return !g.GetIsNullGroup() && g.GetDisableVersion() == 0 && g.GetGroupTotalRows() > 0 && len(segments[g.GetGroupId()]) > 0
}

type clusterSampleReader struct {
	cm            storage.ChunkManager
	config        *indexpb.StorageConfig
	pluginContext *indexcgopb.StoragePluginContext
}

func (t *clusterRefreshTask) sampleReader() clusterSampleReader {
	return clusterSampleReader{cm: t.cm, config: t.req.GetStorageConfig(), pluginContext: t.pluginContext}
}

func (t clusterSampleReader) options() []storage.RwOption {
	opts := []storage.RwOption{storage.WithDownloader(t.cm.MultiRead), storage.WithStorageConfig(t.config)}
	if t.pluginContext != nil {
		opts = append(opts, storage.WithPluginContext(t.pluginContext))
	}
	return opts
}

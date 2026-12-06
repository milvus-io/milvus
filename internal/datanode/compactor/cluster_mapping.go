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

package compactor

import (
	"context"
	sio "io"
	"maps"
	"math"
	"math/rand/v2"
	"path"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/samber/lo"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/flushcommon/io"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/analyzecgowrapper"
	"github.com/milvus-io/milvus/internal/util/clusteringindex"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const (
	scalarReservoirSampleCap = 100_000
	maxScalarTargetGroups    = 1024
)

type binlogBlobWriter struct {
	io io.BinlogIO
}

func (w binlogBlobWriter) Write(ctx context.Context, key string, data []byte) error {
	return w.io.Upload(ctx, map[string][]byte{key: data})
}

type stableMapping struct {
	isScalar          bool
	isShuffle         bool
	scope             *clusteringpb.ClusterScope
	snapshot          *clusterutil.Snapshot
	snapshotVersion   int64
	topologyVersion   int64
	numClusters       int
	groups            map[int64]*ClusterBuffer
	scalarRanges      []*clusteringpb.ScalarGroupRange
	assigner          *analyzecgowrapper.ClusterAssigner
	vecByteWidth      int
	shuffleCache      map[int64]*cachedShuffleSeg
	expectedRef       *clusteringpb.ClusterSnapshotRef
	r0Meta            *clusteringpb.ClusterStatsSnapshot
	r0CentroidsMCCN   []byte
	r0Counts          []int64
	groupLiveRows     map[int64]int64
	l2Mu              sync.Mutex
	windowTracking    bool
	totalBuffers      int
	pendingBuffers    map[int64][]bool
	publishedSnapshot *clusteringpb.ClusterSnapshotRef
	snapshotDecided   bool
}

func (m *stableMapping) close() {
	if m != nil && m.assigner != nil {
		m.assigner.Close()
		m.assigner = nil
	}
}

func (m *stableMapping) getShuffleCache(segID int64) *cachedShuffleSeg {
	m.l2Mu.Lock()
	defer m.l2Mu.Unlock()
	if m.shuffleCache == nil {
		return nil
	}
	return m.shuffleCache[segID]
}

func (m *stableMapping) setShuffleCache(segID int64, cache *cachedShuffleSeg) {
	m.l2Mu.Lock()
	defer m.l2Mu.Unlock()
	if m.shuffleCache != nil && cache != nil {
		m.shuffleCache[segID] = cache
	}
}

func (m *stableMapping) addR0Counts(counts []int64) {
	m.l2Mu.Lock()
	defer m.l2Mu.Unlock()
	for i, c := range counts {
		if c != 0 {
			m.r0Counts[i] += c
		}
	}
}

func (m *stableMapping) addGroupLiveRows(counts map[int64]int64) {
	m.l2Mu.Lock()
	defer m.l2Mu.Unlock()
	for gid, c := range counts {
		if c != 0 {
			m.groupLiveRows[gid] += c
		}
	}
}

func (m *stableMapping) enableWindowTracking(totalBuffers int) {
	m.l2Mu.Lock()
	defer m.l2Mu.Unlock()
	m.windowTracking = true
	m.totalBuffers = totalBuffers
	m.pendingBuffers = make(map[int64][]bool)
}

func (m *stableMapping) setSegmentPendingBuffers(segID int64, pending []bool) {
	m.l2Mu.Lock()
	defer m.l2Mu.Unlock()
	if m.pendingBuffers != nil {
		m.pendingBuffers[segID] = pending
	}
}

func (m *stableMapping) segmentHasBufferInRange(segID int64, loID, hiID int) bool {
	m.l2Mu.Lock()
	defer m.l2Mu.Unlock()
	if !m.windowTracking {
		return true
	}
	pending := m.pendingBuffers[segID]
	if len(pending) == 0 {
		return false
	}
	for id := max(0, loID); id <= hiID && id < len(pending); id++ {
		if pending[id] {
			return true
		}
	}
	return false
}

func parseAnalyzeResultPath(root, analyzeResultPath string) (int64, int64, bool) {
	version, err := strconv.ParseInt(path.Base(analyzeResultPath), 10, 64)
	if err != nil || version <= 0 {
		return 0, 0, false
	}
	taskID, err := strconv.ParseInt(path.Base(path.Dir(analyzeResultPath)), 10, 64)
	if err != nil || taskID <= 0 {
		return 0, 0, false
	}
	return taskID, version, analyzeResultPath == metautil.BuildClusterAnalyzeResultPath(root, taskID, version)
}

// initialClusterIdentities assigns deterministic stable cluster IDs and group IDs
// for first training (R0) or FullRetrain. Empty buckets inherit the smallest occupied group ID.
func initialClusterIdentities(first int64, groups []int32, counts []int64) ([]int64, []int64, error) {
	k := int64(len(groups))
	if k <= 0 || len(groups) != len(counts) || first <= 0 || k > (math.MaxInt64-first)/2 {
		return nil, nil, merr.WrapErrDataIntegrityMsg("invalid stable cluster ID allocation")
	}
	fallback := int32(math.MaxInt32)
	for i, g := range groups {
		if int64(g) >= k || g < -1 || counts[i] < 0 || (counts[i] > 0 && g < 0) {
			return nil, nil, merr.WrapErrDataIntegrityMsg("invalid first training group")
		}
		if g >= 0 && counts[i] > 0 && g < fallback {
			fallback = g
		}
	}
	if fallback == math.MaxInt32 {
		return nil, nil, merr.WrapErrDataIntegrityMsg("no occupied cluster after first training")
	}
	ids := make([]int64, k)
	owners := make([]int64, k)
	for i, g := range groups {
		if g < 0 {
			g = fallback
		}
		ids[i] = first + int64(i)
		owners[i] = first + k + int64(g)
	}
	return ids, owners, nil
}

func validateSnapshotRefPath(root string, scope *clusteringpb.ClusterScope, ref *clusteringpb.ClusterSnapshotRef) bool {
	return ref != nil && proto.Equal(scope, ref.GetScope()) && ref.GetVersion() > 0 &&
		ref.GetPath() == metautil.BuildClusterStatsSnapshotPath(root, scope.CollectionId, scope.PartitionId, scope.Channel, scope.FieldId, ref.GetVersion())
}

// prepareVectorClusterMapping sets up Vector R0 / FullRetrain mapping (TrainAndAssign only).
func (t *clusteringCompactionTask) prepareVectorClusterMapping(ctx context.Context) error {
	if t.plan.GetAnalyzeMode() != clusteringpb.AnalyzeMode_VectorClusterTrain {
		return merr.WrapErrDataIntegrityMsg("invalid vector cluster mapping analyze mode %s", t.plan.GetAnalyzeMode())
	}
	scope := &clusteringpb.ClusterScope{
		CollectionId: t.collectionID,
		PartitionId:  t.partitionID,
		Channel:      t.plan.GetChannel(),
		FieldId:      t.clusteringKeyField.GetFieldID(),
	}
	if !clusterutil.IsVectorClusterDataType(t.clusteringKeyField.GetDataType()) || t.clusteringKeyField.GetNullable() {
		return merr.WrapErrDataIntegrityMsg("invalid or nullable clustering key field %d on vector mapping plan", scope.FieldId)
	}
	root := t.compactionParams.StorageConfig.GetRootPath()
	analyzeResultPath := t.plan.GetAnalyzeResultPath()
	if _, _, ok := parseAnalyzeResultPath(root, analyzeResultPath); !ok {
		return merr.WrapErrDataIntegrityMsg("invalid Analyze result path %q", analyzeResultPath)
	}
	dim, err := typeutil.GetDim(t.clusteringKeyField)
	if err != nil {
		return err
	}

	candidate := t.plan.GetClusterCandidateSnapshot()
	if candidate == nil || !validateSnapshotRefPath(root, scope, candidate) {
		return merr.WrapErrDataIntegrityMsg("invalid TrainAndAssign candidate cluster snapshot on plan %d", t.plan.GetPlanID())
	}
	expected := t.plan.GetClusterExpectedSnapshot()
	if expected != nil && (!validateSnapshotRefPath(root, scope, expected) || candidate.GetVersion() <= expected.GetVersion()) {
		return merr.WrapErrDataIntegrityMsg("invalid TrainAndAssign expected/candidate snapshot pair on plan %d", t.plan.GetPlanID())
	}
	centroidsFile := t.plan.GetVectorAnalyzeCentroidsFile()
	if centroidsFile == "" || !strings.HasPrefix(centroidsFile, strings.TrimSuffix(analyzeResultPath, "/")+"/") {
		return merr.WrapErrDataIntegrityMsg("invalid trained centroids file %q", centroidsFile)
	}
	countsFile := path.Join(path.Dir(centroidsFile), "cluster_counts.bin")
	blobs, err := t.binlogIO.Download(ctx, []string{centroidsFile, countsFile})
	if err != nil {
		return err
	}
	if len(blobs) != 2 {
		return merr.WrapErrDataIntegrityMsg("missing trained centroids or cluster_counts files")
	}
	centroidsMCCN := blobs[0]
	hdr, _, err := clusterutil.UnmarshalCentroidsMCCN(centroidsMCCN)
	if err != nil {
		return merr.WrapErrDataIntegrity(err, "decode trained MCCN centroids")
	}
	counts, err := clusterutil.UnmarshalVectorClusterCounts(blobs[1], int(hdr.Count))
	if err != nil {
		return merr.WrapErrDataIntegrity(err, "decode trained MCCC counts")
	}
	if hdr.Count != t.plan.GetVectorClusterNumClusters() || int64(len(counts)) != hdr.Count || hdr.Dim != dim || hdr.DataType != t.clusteringKeyField.GetDataType() {
		return merr.WrapErrDataIntegrityMsg("unexpected first training geometry")
	}

	cfg := &paramtable.Get().KnowhereConfig
	planParams := maps.Clone(cfg.GetCompactionPlanParams())
	if planParams == nil {
		planParams = make(map[string]string, 1)
	}
	planParams["metric_type"] = t.plan.GetVectorClusterMetricType()
	groups, err := analyzecgowrapper.BuildCompactionPlan(ctx, centroidsMCCN, t.clusteringKeyField.GetDataType(), counts, cfg.ClusterType.GetValue(), planParams, t.plan.GetPreferSegmentRows())
	if err != nil {
		return err
	}
	ids, groupIDs, err := initialClusterIdentities(t.plan.GetVectorClusterStableIdBegin(), groups, counts)
	if err != nil {
		return err
	}
	artifactPrefix := metautil.BuildClusterStatsSnapshotDir(root, scope.GetCollectionId(), scope.GetPartitionId(), scope.GetChannel(), scope.GetFieldId(), candidate.GetVersion())
	topoVer := candidate.GetTopologyVersion()
	if topoVer <= 0 {
		topoVer = candidate.GetVersion()
	}
	md := &clusteringpb.ClusterStatsSnapshot{
		FormatVersion:   clusterutil.SnapshotFormatVersion,
		Scope:           scope,
		Version:         candidate.GetVersion(),
		TopologyVersion: topoVer,
		DataType:        t.clusteringKeyField.GetDataType(),
		Spec: &clusteringpb.ClusterStatsSnapshot_Vector{
			Vector: &clusteringpb.VectorClusterSpec{
				CentroidsVersion:  candidate.GetVersion(),
				Dim:               dim,
				MetricType:        t.plan.GetVectorClusterMetricType(),
				ClusterIds:        ids,
				ClusterGroupIds:   groupIDs,
				CentroidsFile:     artifactPrefix + common.Centroids,
				CentroidsFileSize: int64(len(centroidsMCCN)),
				HeadIndexFiles:    []string{artifactPrefix + "head/placeholder"},
				HeadIndexVersion:  clusteringindex.DefaultHeadVersion(),
				HeadIndexParams:   maps.Clone(cfg.GetClusterIndexParams()),
				ClusterCountFile:  artifactPrefix + "cluster_counts.bin",
			},
		},
	}
	snapshot, err := clusterutil.NewSnapshot(md)
	if err != nil {
		return err
	}
	assigner, err := analyzecgowrapper.OpenClusterAssigner(
		centroidsMCCN,
		t.clusteringKeyField.GetDataType(),
		t.plan.GetVectorClusterMetricType(),
		cfg.ClusterType.GetValue(),
		maps.Clone(cfg.GetClusterIndexParams()),
	)
	if err != nil {
		return err
	}
	mapping := &stableMapping{
		isScalar:        false,
		scope:           scope,
		snapshot:        snapshot,
		snapshotVersion: candidate.GetVersion(),
		topologyVersion: topoVer,
		numClusters:     len(ids),
		groups:          make(map[int64]*ClusterBuffer),
		assigner:        assigner,
		vecByteWidth:    int(dim) * clusterutil.MCCNElementBytes(t.clusteringKeyField.GetDataType()),
		shuffleCache:    make(map[int64]*cachedShuffleSeg),
		expectedRef:     expected,
		r0Meta:          md,
		r0CentroidsMCCN: centroidsMCCN,
		r0Counts:        make([]int64, len(ids)),
	}

	seen := make(map[int64]struct{}, len(t.plan.GetSegmentBinlogs()))
	planSegIDs := make([]int64, 0, len(t.plan.GetSegmentBinlogs()))
	for _, s := range t.plan.GetSegmentBinlogs() {
		id := s.GetSegmentID()
		if _, dup := seen[id]; dup || s.GetCollectionID() != scope.CollectionId || s.GetPartitionID() != scope.PartitionId || (s.GetInsertChannel() != "" && s.GetInsertChannel() != scope.Channel) {
			assigner.Close()
			return merr.WrapErrDataIntegrityMsg("segment %d has duplicate or mismatched scope in mapping plan", id)
		}
		seen[id] = struct{}{}
		effLevel := clusterutil.MixLevel(s.GetLevel())
		allowL2 := expected != nil
		if effLevel != datapb.SegmentLevel_L1 && (!allowL2 || effLevel != datapb.SegmentLevel_L2) {
			assigner.Close()
			return merr.WrapErrDataIntegrityMsg("invalid cluster mapping segment level %s", s.GetLevel())
		}
		if effLevel == datapb.SegmentLevel_L2 {
			if s.GetClusterGroupId() <= 0 {
				assigner.Close()
				return merr.WrapErrDataIntegrityMsg("missing source L2 ownership for segment %d", id)
			}
		} else if clusterutil.HasClusterOwnership(s) {
			assigner.Close()
			return merr.WrapErrDataIntegrityMsg("L1 segment %d already has cluster ownership", id)
		}
		planSegIDs = append(planSegIDs, id)
	}
	if expectedIDs := slices.Clone(t.plan.GetAnalyzeSegmentIds()); len(expectedIDs) > 0 {
		slices.Sort(expectedIDs)
		actual := slices.Clone(planSegIDs)
		slices.Sort(actual)
		if !slices.Equal(expectedIDs, actual) {
			assigner.Close()
			return merr.WrapErrDataIntegrityMsg("mapping plan segments differ from analyzed segment IDs")
		}
	}

	t.stable = mapping
	for _, group := range groupIDs {
		if _, found := mapping.groups[group]; found {
			continue
		}
		writer, err := t.newBucketWriter(ctx)
		if err != nil {
			return err
		}
		b := newClusterBuffer(len(t.clusterBuffers), writer, nil)
		mapping.groups[group] = b
		t.clusterBuffers = append(t.clusterBuffers, b)
	}
	return nil
}

// prepareScalarClusterMapping builds Scalar Cluster Index (Group = Range) R0 / FullRetrain
// directly inside clustering_compactor without any AnalyzeTask.
func (t *clusteringCompactionTask) prepareScalarClusterMapping(ctx context.Context) error {
	scope := &clusteringpb.ClusterScope{
		CollectionId: t.collectionID,
		PartitionId:  t.partitionID,
		Channel:      t.plan.GetChannel(),
		FieldId:      t.clusteringKeyField.GetFieldID(),
	}
	root := t.compactionParams.StorageConfig.GetRootPath()
	candidate := t.plan.GetClusterCandidateSnapshot()
	if candidate == nil || !validateSnapshotRefPath(root, scope, candidate) {
		return merr.WrapErrDataIntegrityMsg("invalid scalar cluster candidate snapshot on plan %d", t.plan.GetPlanID())
	}
	expected := t.plan.GetClusterExpectedSnapshot()
	if expected != nil && (!validateSnapshotRefPath(root, scope, expected) || candidate.GetVersion() <= expected.GetVersion()) {
		return merr.WrapErrDataIntegrityMsg("invalid scalar expected/candidate snapshot pair on plan %d", t.plan.GetPlanID())
	}
	groupIDBegin := t.plan.GetScalarClusterGroupIdBegin()
	if groupIDBegin <= 0 {
		return merr.WrapErrDataIntegrityMsg("missing cluster_group_id_begin on scalar cluster plan %d", t.plan.GetPlanID())
	}

	samples, totalLive, err := t.sampleScalarClusteringKeys(ctx, scalarReservoirSampleCap)
	if err != nil {
		return err
	}

	preferRows := max(int64(1), t.plan.GetPreferSegmentRows())
	maxGroups := max(int64(64), paramtable.Get().DataCoordCfg.SegmentChangeGroupMaxMembers.GetAsInt64())
	targetGroups := int(math.Ceil(float64(max(int64(1), totalLive)) / float64(preferRows)))
	targetGroups = max(1, min(targetGroups, int(min(maxGroups, int64(maxScalarTargetGroups)))))

	ranges, err := clusterutil.BuildScalarRangesFromSamples(
		t.clusteringKeyField.GetDataType(),
		samples,
		targetGroups,
		groupIDBegin,
		t.clusteringKeyField.GetNullable(),
	)
	if err != nil {
		return err
	}

	topoVer := candidate.GetTopologyVersion()
	if topoVer <= 0 {
		topoVer = candidate.GetVersion()
	}
	md := &clusteringpb.ClusterStatsSnapshot{
		FormatVersion:   clusterutil.SnapshotFormatVersion,
		Scope:           scope,
		Version:         candidate.GetVersion(),
		TopologyVersion: topoVer,
		DataType:        t.clusteringKeyField.GetDataType(),
		GroupLiveRows:   make(map[int64]int64, len(ranges)),
		Spec: &clusteringpb.ClusterStatsSnapshot_Scalar{
			Scalar: &clusteringpb.ScalarClusterSpec{
				Ranges: ranges,
			},
		},
	}
	snapshot, err := clusterutil.NewSnapshot(md)
	if err != nil {
		return err
	}
	mapping := &stableMapping{
		isScalar:        true,
		scope:           scope,
		snapshot:        snapshot,
		snapshotVersion: candidate.GetVersion(),
		topologyVersion: topoVer,
		groups:          make(map[int64]*ClusterBuffer, len(ranges)),
		scalarRanges:    ranges,
		expectedRef:     expected,
		r0Meta:          md,
		groupLiveRows:   make(map[int64]int64, len(ranges)),
	}
	t.stable = mapping
	for _, r := range ranges {
		gid := r.GetGroupId()
		writer, err := t.newBucketWriter(ctx)
		if err != nil {
			return err
		}
		writer.SetClusterOwnership(gid, candidate.GetVersion())
		b := newClusterBuffer(len(t.clusterBuffers), writer, nil)
		mapping.groups[gid] = b
		t.clusterBuffers = append(t.clusterBuffers, b)
	}
	return nil
}

// sampleScalarClusteringKeys performs a lightweight single pass over live rows (applying deltalogs and TTL)
// to collect up to capSamples uniform reservoir samples for equal-depth quantile range construction.
func (t *clusteringCompactionTask) sampleScalarClusteringKeys(ctx context.Context, capSamples int) ([]any, int64, error) {
	inputSegments := t.plan.GetSegmentBinlogs()
	perSegCap := max(1, capSamples/max(1, len(inputSegments)))
	var mu sync.Mutex
	samples := make([]any, 0, min(capSamples, 4096))
	var totalLive int64
	futures := make([]*conc.Future[any], 0, len(inputSegments))
	for idx, seg := range inputSegments {
		segClone := proto.Clone(seg).(*datapb.CompactionSegmentBinlogs)
		seed := uint64(t.GetPlanID()) ^ uint64(seg.GetSegmentID()) ^ uint64(idx+1)
		futures = append(futures, t.mappingPool.Submit(func() (any, error) {
			localSamples, localLive, err := t.sampleScalarSegment(ctx, segClone, perSegCap, seed)
			if err != nil {
				return nil, err
			}
			mu.Lock()
			totalLive += localLive
			samples = append(samples, localSamples...)
			mu.Unlock()
			return struct{}{}, nil
		}))
	}
	if err := conc.BlockOnAll(futures...); err != nil {
		return nil, 0, err
	}
	if len(samples) > capSamples {
		// Deterministic down-sample to capSamples.
		rng := rand.New(rand.NewPCG(uint64(t.GetPlanID()), uint64(len(samples))))
		rng.Shuffle(len(samples), func(i, j int) { samples[i], samples[j] = samples[j], samples[i] })
		samples = samples[:capSamples]
	}
	return samples, totalLive, nil
}

func (t *clusteringCompactionTask) sampleScalarSegment(
	ctx context.Context,
	segment *datapb.CompactionSegmentBinlogs,
	capSamples int,
	seed uint64,
) ([]any, int64, error) {
	delta, err := compaction.ComposeDeleteFromDeltalogs(ctx, t.primaryKeyField.DataType, segment,
		storage.WithDownloader(t.binlogIO.Download),
		storage.WithStorageConfig(t.compactionParams.StorageConfig))
	if err != nil {
		return nil, 0, err
	}
	entityFilter := compaction.NewEntityFilter(delta, t.plan.GetCollectionTtl(), t.currentTime, segment.GetCommitTimestamp())

	requiredFields := typeutil.NewSet[int64]()
	requiredFields.Insert(common.RowIDField, common.TimeStampField, t.primaryKeyField.GetFieldID(), t.clusteringKeyField.GetFieldID())
	hasTTLField := t.ttlFieldID >= common.StartOfUserFieldID
	var ttlField *schemapb.FieldSchema
	if hasTTLField {
		requiredFields.Insert(t.ttlFieldID)
		ttlField = typeutil.GetField(t.plan.GetSchema(), t.ttlFieldID)
	}
	selectedFields := lo.Filter(t.plan.GetSchema().GetFields(), func(field *schemapb.FieldSchema, _ int) bool {
		return requiredFields.Contain(field.GetFieldID())
	})
	readSchema := proto.Clone(t.plan.GetSchema()).(*schemapb.CollectionSchema)
	readSchema.Fields = selectedFields
	readSchema.StructArrayFields = nil

	textDecodeConfigs, err := t.lobContext.GetSourceTextColumnConfigs(segment.GetManifest())
	if err != nil {
		return nil, 0, err
	}
	rr, existingFields, err := newTextDecodedCompactionSegmentRecordReader(ctx, segment, readSchema, t.compactionParams.StorageConfig, textDecodeConfigs,
		storage.WithDownloader(func(ctx context.Context, paths []string) ([][]byte, error) {
			return t.binlogIO.Download(ctx, paths)
		}),
		storage.WithVersion(segment.StorageVersion),
		storage.WithBufferSize(t.bufferSize),
		storage.WithStorageConfig(t.compactionParams.StorageConfig),
		storage.WithNeededFields(requiredFields),
		storage.WithCollectionID(t.GetCollection()),
	)
	if err != nil {
		if err == sio.EOF {
			return nil, 0, nil
		}
		return nil, 0, err
	}
	materializer, err := NewRecordMaterializer(readSchema, nil, existingFields)
	if err != nil {
		rr.Close()
		return nil, 0, err
	}
	rr = newMaterializedRecordReader(rr, materializer)
	rr = wrapReaderWithTimestampOverwrite(rr, segment.GetCommitTimestamp())
	defer rr.Close()

	rng := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
	reservoir := make([]any, 0, min(capSamples, 1024))
	var liveCount int64
	var nonNullSeen int64
	for {
		if err := ctx.Err(); err != nil {
			return nil, 0, err
		}
		r, err := rr.Next()
		if err != nil {
			if err == sio.EOF {
				break
			}
			return nil, 0, err
		}
		if r.Len() == 0 {
			continue
		}
		pkCol, _ := storage.TryRecordColumn(r, t.primaryKeyField.GetFieldID())
		ts, ok := storage.TryRecordColumn(r, common.TimeStampField)
		tsCol, tsOK := ts.(*array.Int64)
		if !ok || !tsOK {
			return nil, 0, merr.WrapErrServiceInternalMsg("timestamp field is not int64 in scalar cluster sampling")
		}
		var ttlCol arrow.Array
		if hasTTLField {
			ttlCol, _ = storage.TryRecordColumn(r, t.ttlFieldID)
		}
		keyCol, _ := storage.TryRecordColumn(r, t.clusteringKeyField.GetFieldID())
		for row := 0; row < r.Len(); row++ {
			pk, err := clusteringScalarValue(pkCol, t.primaryKeyField, row)
			if err != nil {
				return nil, 0, err
			}
			expireTs := int64(-1)
			if hasTTLField {
				v, err := clusteringScalarValue(ttlCol, ttlField, row)
				if err != nil {
					return nil, 0, err
				}
				if tsVal, ok := v.(int64); ok {
					expireTs = tsVal
				}
			}
			if entityFilter.Filtered(pk, uint64(tsCol.Value(row)), expireTs) {
				continue
			}
			// Count NULL rows toward liveCount (for group sizing), but omit them from the
			// quantile reservoir; BuildScalarRangesFromSamples routes NULLs via contains_null.
			liveCount++
			key, err := clusteringScalarValue(keyCol, t.clusteringKeyField, row)
			if err != nil {
				return nil, 0, err
			}
			if key == nil {
				continue
			}
			nonNullSeen++
			if len(reservoir) < capSamples {
				reservoir = append(reservoir, key)
			} else if pos := rng.Int64N(nonNullSeen); pos < int64(capSamples) {
				reservoir[pos] = key
			}
		}
	}
	return reservoir, liveCount, nil
}

// Packed writers retain a multipart buffer until Close. Each scan routes rows
// to one bounded window. Window 0 records which segments contain surviving rows
// for later windows so non-overlapping segments are never re-opened.
func (t *clusteringCompactionTask) mapStableWindows(ctx context.Context) ([]*datapb.CompactionSegment, error) {
	buffers := t.clusterBuffers
	defer func() { t.clusterBuffers = buffers }()
	var segments []*datapb.CompactionSegment
	window := len(buffers)
	if window == 0 {
		return nil, merr.WrapErrDataIntegrityMsg("stable snapshot has no mapping group")
	}
	if t.compactionParams.StorageVersion >= storage.StorageV2 {
		perWriter := int64(packed.DefaultMultiPartUploadSize) + max(int64(1), t.bufferSize/2)
		window = int(min(int64(window), max(int64(1), t.memoryLimit/2/perWriter)))
	}
	if window < len(buffers) {
		t.stable.enableWindowTracking(len(buffers))
	}
	for start := 0; start < len(buffers); start += window {
		t.clusterBuffers = buffers[start:min(start+window, len(buffers))]
		output, _, err := t.mapping(ctx)
		if err != nil {
			return nil, err
		}
		segments = append(segments, output...)
	}
	if !t.stable.isShuffle {
		if err := t.finalizeClusterPublication(ctx, segments); err != nil {
			return nil, err
		}
	}
	return segments, nil
}

func (t *clusteringCompactionTask) finalizeClusterPublication(ctx context.Context, segments []*datapb.CompactionSegment) error {
	candidate := t.plan.GetClusterCandidateSnapshot()
	if candidate == nil {
		return nil
	}
	var hasNonEmptyOutput bool
	for _, s := range segments {
		if s.GetNumOfRows() > 0 {
			hasNonEmptyOutput = true
			break
		}
	}
	// If every input row was deleted or TTL-expired, avoid installing an empty cluster head:
	// R0 publishes nil (scope stays unclustered), while FullRetrain preserves expectedRef.
	if !hasNonEmptyOutput {
		if t.stable.expectedRef != nil {
			t.stable.publishedSnapshot = proto.Clone(t.stable.expectedRef).(*clusteringpb.ClusterSnapshotRef)
		} else {
			t.stable.publishedSnapshot = nil
		}
		t.stable.snapshotDecided = true
		return nil
	}

	if t.stable.isScalar {
		md := proto.Clone(t.stable.r0Meta).(*clusteringpb.ClusterStatsSnapshot)
		md.Version = candidate.GetVersion()
		md.GroupLiveRows = make(map[int64]int64, len(t.stable.scalarRanges))
		for _, r := range t.stable.scalarRanges {
			md.GroupLiveRows[r.GetGroupId()] = t.stable.groupLiveRows[r.GetGroupId()]
		}
		if err := clusterutil.ValidatePublicationArtifacts(md, nil, candidate, t.compactionParams.StorageConfig.GetRootPath()); err != nil {
			return err
		}
		snap, err := clusterutil.NewSnapshot(md)
		if err != nil {
			return err
		}
		snapBytes, err := snap.MarshalBinary()
		if err != nil {
			return err
		}
		if err := t.binlogIO.Upload(ctx, map[string][]byte{candidate.GetPath(): snapBytes}); err != nil {
			return err
		}
		t.stable.publishedSnapshot = proto.Clone(candidate).(*clusteringpb.ClusterSnapshotRef)
		t.stable.snapshotDecided = true
		return nil
	}

	if err := writeVectorClusterSnapshotCandidate(
		ctx,
		t.binlogIO,
		t.compactionParams.StorageConfig.GetRootPath(),
		candidate,
		nil,
		t.stable.r0Meta,
		t.stable.r0CentroidsMCCN,
		t.stable.r0Counts,
	); err != nil {
		return err
	}
	t.stable.publishedSnapshot = proto.Clone(candidate).(*clusteringpb.ClusterSnapshotRef)
	t.stable.snapshotDecided = true
	return nil
}

func writeVectorClusterSnapshotCandidate(
	ctx context.Context,
	binlogIO io.BinlogIO,
	root string,
	candidate *clusteringpb.ClusterSnapshotRef,
	prevMeta *clusteringpb.ClusterStatsSnapshot,
	md *clusteringpb.ClusterStatsSnapshot,
	centroidsMCCN []byte,
	counts []int64,
) error {
	scope := candidate.GetScope()
	prefix := metautil.BuildClusterStatsSnapshotDir(root, scope.GetCollectionId(), scope.GetPartitionId(), scope.GetChannel(), scope.GetFieldId(), candidate.GetVersion())
	rawCounts, err := clusterutil.MarshalVectorClusterCounts(counts)
	if err != nil {
		return err
	}
	md = proto.Clone(md).(*clusteringpb.ClusterStatsSnapshot)
	md.Version = candidate.GetVersion()
	if prevMeta != nil && md.TopologyVersion == 0 {
		md.TopologyVersion = clusterutil.EffectiveTopologyVersion(prevMeta)
	} else if md.TopologyVersion == 0 {
		md.TopologyVersion = md.Version
	}
	vec := md.GetVector()
	if vec == nil {
		return merr.WrapErrDataIntegrityMsg("nil vector cluster spec")
	}
	vec.CentroidsVersion = md.Version
	vec.CentroidsFile = prefix + common.Centroids
	vec.CentroidsFileSize = int64(len(centroidsMCCN))
	vec.HeadIndexVersion = clusteringindex.DefaultHeadVersion()
	vec.HeadIndexParams = maps.Clone(paramtable.Get().KnowhereConfig.GetClusterIndexParams())
	vec.HeadIndexFiles = nil
	vec.ClusterCountFile = prefix + "cluster_counts.bin"

	// Populate exact group_live_rows from MCCC counts.
	groupRows := make(map[int64]int64)
	for i, gid := range vec.GetClusterGroupIds() {
		if i < len(counts) {
			groupRows[gid] += counts[i]
		} else if _, ok := groupRows[gid]; !ok {
			groupRows[gid] = 0
		}
	}
	md.GroupLiveRows = groupRows

	if err := binlogIO.Upload(ctx, map[string][]byte{
		vec.CentroidsFile:    centroidsMCCN,
		vec.ClusterCountFile: rawCounts,
	}); err != nil {
		return err
	}
	vec.HeadIndexFiles, err = clusteringindex.Build(ctx, binlogBlobWriter{io: binlogIO}, md, centroidsMCCN, prefix)
	if err != nil {
		return err
	}
	if err := clusterutil.ValidatePublicationArtifacts(md, prevMeta, candidate, root); err != nil {
		return err
	}
	snapshot, err := clusterutil.NewSnapshot(md)
	if err != nil {
		return err
	}
	snapBytes, err := snapshot.MarshalBinary()
	if err != nil {
		return err
	}
	return binlogIO.Upload(ctx, map[string][]byte{candidate.GetPath(): snapBytes})
}

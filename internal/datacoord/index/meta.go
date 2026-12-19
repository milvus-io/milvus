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

// Package datacoord contains core functions in datacoord
package index

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/hashicorp/golang-lru/v2/expirable"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/samber/lo"
	"golang.org/x/sync/errgroup"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/json"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/util/indexparamcheck"
	"github.com/milvus-io/milvus/internal/util/vecindexmgr"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/indexparams"
	"github.com/milvus-io/milvus/pkg/v3/util/lock"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/metricsinfo"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

var ErrIndexOperationIgnored = errors.New("index operation ignored")

func validateIndexStorePathVersionForFinish(buildID int64, requested, actual indexpb.IndexStorePathVersion) error {
	if metautil.IsSegmentRooted(requested) && actual != requested {
		return merr.WrapErrServiceInternalMsg("index worker changed segment-rooted path layout, buildID=%d, requested=%s, actual=%s",
			buildID, requested.String(), actual.String())
	}
	if actual > requested {
		return merr.WrapErrParameterInvalidMsg(
			"index store path version returned by worker is newer than requested, buildID=%d, requested=%s, actual=%s",
			buildID,
			requested.String(),
			actual.String(),
		)
	}
	return nil
}

// IndexMeta keeps the collection index definitions in memory.
//
// Published definitions are immutable. Every getter that returns a
// *model.Index or a param list hands out the stored object itself, so its
// fields, its TypeParams/IndexParams/UserIndexParams lists and their
// elements are shared and read-only: a caller that needs to change one
// must copy it first. Writers never modify a published definition either;
// they build a new one and replace the map entry under fieldIndexLock
// (copy-on-write), so a definition obtained earlier stays unchanged.
type IndexMeta struct {
	summarySource metacache.MetaView
	ctx           context.Context
	Catalog       metastore.GenericCatalog

	// fieldIndexLock protects collection index definitions and serializes the
	// resident publication of segment index records observed together by
	// GetQueryViewIndexSnapshot. The concurrent maps remain self-synchronized
	// for readers that do not require that cross-metadata snapshot boundary.
	// Index DDL never holds it across catalog I/O.
	// indexes: collID -> indexID -> index
	fieldIndexLock      sync.RWMutex
	Indexes             map[UniqueID]map[UniqueID]*model.Index
	getCollectionSchema func(UniqueID) *schemapb.CollectionSchema
	taskCounts          indexTaskCounts

	// buildID2Meta records building index meta information of the segment
	SegmentBuildInfo *segmentBuildInfo

	// buildID -> lock
	KeyLock *lock.KeyLock[UniqueID]
	// segmentID -> indexID -> segmentIndex
	SegmentIndexes *typeutil.ConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]]
	// Build IDs still in SegmentBuildInfo after losing the current index slot.
	// Entries for a segment are protected by the same lock as its index slots.
	supersededBuilds typeutil.ConcurrentMap[UniqueID, map[UniqueID]struct{}]
	// Serialize updates to each segment's index map across per-BuildID keyLocks.
	// Removing its last index must not unlink the map while another index is
	// added to that segment. Different segments can update independently.
	// These locks cover only memory updates and never acquire other meta locks.
	segmentIndexMapLocksOnce sync.Once
	segmentIndexMapLocks     *lock.KeyLock[UniqueID]

	// Coalesced placement notifications after records are installed in memory.
	// They carry no backlog state; recovery and scans derive that from records.
	manifestIndexBackfillNotify chan struct{}
}

func newIndexTaskStats(s *model.SegmentIndex) *metricsinfo.IndexTaskStats {
	return &metricsinfo.IndexTaskStats{
		IndexID:         s.IndexID,
		CollectionID:    s.CollectionID,
		SegmentID:       s.SegmentID,
		BuildID:         s.BuildID,
		IndexState:      s.IndexState.String(),
		FailReason:      s.FailReason,
		IndexSize:       s.IndexMemSize,
		IndexVersion:    s.IndexVersion,
		CreatedUTCTime:  typeutil.TimestampToString(s.CreatedUTCTime * 1000),
		FinishedUTCTime: typeutil.TimestampToString(s.FinishedUTCTime * 1000),
		NodeID:          s.NodeID,
	}
}

type segmentBuildInfo struct {
	// buildID2Meta records the meta information of the segment
	// buildID -> segmentIndex
	buildID2SegmentIndex *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]
	// taskStats records the task stats of the segment
	taskStats *expirable.LRU[UniqueID, *metricsinfo.IndexTaskStats]
}

const taskStatsLRUCapacity = 1024

func NewSegmentIndexBuildInfo() *segmentBuildInfo {
	return &segmentBuildInfo{
		// build ID -> segment index
		buildID2SegmentIndex: typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex](),
		// build ID -> task stats
		taskStats: expirable.NewLRU[UniqueID, *metricsinfo.IndexTaskStats](taskStatsLRUCapacity, nil, time.Minute*30),
	}
}

func (m *segmentBuildInfo) Add(segIdx *model.SegmentIndex) {
	m.buildID2SegmentIndex.Insert(segIdx.BuildID, segIdx)
	m.taskStats.Add(segIdx.BuildID, newIndexTaskStats(segIdx))
}

// AddForRecovery inserts segment index during recovery. It skips the LRU write
// only when the LRU is already full and the index task is finished, since
// finished tasks are unlikely to be queried and the LRU write is expensive
// during bulk recovery.
func (m *segmentBuildInfo) AddForRecovery(segIdx *model.SegmentIndex) {
	m.buildID2SegmentIndex.Insert(segIdx.BuildID, segIdx)
	if m.taskStats.Len() >= taskStatsLRUCapacity && segIdx.IndexState == commonpb.IndexState_Finished {
		return
	}
	m.taskStats.Add(segIdx.BuildID, newIndexTaskStats(segIdx))
}

func (m *segmentBuildInfo) Get(key UniqueID) (*model.SegmentIndex, bool) {
	value, exists := m.buildID2SegmentIndex.Get(key)
	return value, exists
}

func (m *segmentBuildInfo) Remove(key UniqueID) {
	m.buildID2SegmentIndex.Remove(key)
}

func (m *segmentBuildInfo) List() []*model.SegmentIndex {
	return m.buildID2SegmentIndex.Values()
}

func (m *segmentBuildInfo) GetTaskStats() []*metricsinfo.IndexTaskStats {
	return m.taskStats.Values()
}

// NewMeta creates meta from provided `kv.TxnKV`
func NewIndexMeta(ctx context.Context, catalog metastore.GenericCatalog, collectionIDs []int64) (*IndexMeta, error) {
	mt := &IndexMeta{
		ctx:                         ctx,
		Catalog:                     catalog,
		Indexes:                     make(map[UniqueID]map[UniqueID]*model.Index),
		KeyLock:                     lock.NewKeyLock[UniqueID](),
		SegmentBuildInfo:            NewSegmentIndexBuildInfo(),
		SegmentIndexes:              typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]](),
		manifestIndexBackfillNotify: make(chan struct{}, 1),
	}
	err := mt.reloadFromKV(collectionIDs)
	if err != nil {
		return nil, err
	}
	return mt, nil
}

// reloadFromKV loads meta from KV storage
func (m *IndexMeta) reloadFromKV(collectionIDs []int64) error {
	record := timerecord.NewTimeRecorder("indexMeta-reloadFromKV")

	// Parallel load and process: ListIndexes and ListSegmentIndexes have no dependency,
	// and they update completely separate data structures so memory updates can also run in parallel.
	// collectionSegIdxes is hoisted to function scope for the metrics goroutine
	// launched after g.Wait.
	collectionSegIdxes := make([][]*model.SegmentIndex, len(collectionIDs))
	g, _ := errgroup.WithContext(m.ctx)
	g.Go(func() error {
		fieldIndexes, err := metastore.ListValues[*model.Index](m.ctx, m.Catalog, metastore.IndexType, nil)
		if err != nil {
			mlog.Error(context.TODO(), "indexMeta reloadFromKV load field indexes fail", mlog.Err(err))
			return err
		}
		for _, fieldIndex := range fieldIndexes {
			m.updateCollectionIndex(fieldIndex)
		}
		return nil
	})
	g.Go(func() error {
		pool := conc.NewPool[any](paramtable.Get().MetaStoreCfg.ReadConcurrency.GetAsInt())
		defer pool.Release()
		futures := make([]*conc.Future[any], 0, len(collectionIDs))
		for i, collID := range collectionIDs {
			i, collID := i, collID
			futures = append(futures, pool.Submit(func() (any, error) {
				segIdxes, err := metastore.ListSegmentIndexes(m.ctx, m.Catalog, collID)
				if err != nil {
					return nil, err
				}
				collectionSegIdxes[i] = segIdxes
				return nil, nil
			}))
		}
		if err := conc.AwaitAll(futures...); err != nil {
			return err
		}
		for _, segIdxes := range collectionSegIdxes {
			for _, segIdx := range segIdxes {
				// ListSegmentIndexes supplied a durable catalog row.
				segIdx.ManifestPublished = false
				if segIdx.IndexMemSize == 0 {
					segIdx.IndexMemSize = segIdx.IndexSerializedSize * paramtable.Get().DataCoordCfg.IndexMemSizeEstimateMultiplier.GetAsUint64()
				}
				m.setSegmentIndexSlot(segIdx, true)
				old, _ := m.SegmentBuildInfo.Get(segIdx.BuildID)
				m.taskCounts.replaceTask(old, segIdx)
				m.SegmentBuildInfo.AddForRecovery(segIdx)
			}
		}
		return nil
	})
	if err := g.Wait(); err != nil {
		return err
	}

	// Update Prometheus metrics asynchronously, off the startup path, once both
	// loads are complete. Publishing writes each collection's current stored
	// size, so it cannot race a live update into a stale value.
	go func() {
		m.taskCounts.publishStoredSizes()
		for _, segIdxes := range collectionSegIdxes {
			for _, segIdx := range segIdxes {
				metrics.FlushedSegmentFileNum.WithLabelValues(metrics.IndexFileLabel).Observe(float64(len(segIdx.IndexFileKeys)))
			}
		}
	}()

	mlog.Info(context.TODO(), "indexMeta reloadFromKV done", mlog.Duration("duration", record.ElapseSpan()))
	return nil
}

// updateCollectionIndex installs index, which replaces any stored definition
// with the same IDs. The caller must own index and must not have published
// it yet. Its param lists are replaced by canonical lists, shared with every
// index that has equal params (common.CanonicalKeyValuePairs) and read-only.
// Their capacity equals their length, so a reader that appends to one always
// gets a new backing array.
func (m *IndexMeta) updateCollectionIndex(index *model.Index) {
	index.TypeParams = common.CanonicalKeyValuePairs(index.TypeParams)
	index.IndexParams = common.CanonicalKeyValuePairs(index.IndexParams)
	index.UserIndexParams = common.CanonicalKeyValuePairs(index.UserIndexParams)
	m.taskCounts.replaceIndex(m.Indexes[index.CollectionID][index.IndexID], index)
	if _, ok := m.Indexes[index.CollectionID]; !ok {
		m.Indexes[index.CollectionID] = make(map[UniqueID]*model.Index)
	}
	m.Indexes[index.CollectionID][index.IndexID] = index
}

func (m *IndexMeta) getSegmentIndexMapLocks() *lock.KeyLock[UniqueID] {
	m.segmentIndexMapLocksOnce.Do(func() {
		m.segmentIndexMapLocks = lock.NewKeyLock[UniqueID]()
	})
	return m.segmentIndexMapLocks
}

func (m *IndexMeta) updateSegmentIndex(segIdx *model.SegmentIndex) {
	locks := m.getSegmentIndexMapLocks()
	locks.Lock(segIdx.SegmentID)
	defer locks.Unlock(segIdx.SegmentID)
	old, _ := m.SegmentBuildInfo.Get(segIdx.BuildID)
	m.taskCounts.replaceTask(old, segIdx)
	if m.UsesSegmentSummaries() && segIdx.ManifestPublished && segIdx.IndexState == commonpb.IndexState_Finished {
		if indexes, ok := m.SegmentIndexes.Get(segIdx.SegmentID); ok {
			if current, exists := indexes.Get(segIdx.IndexID); exists && current.BuildID == segIdx.BuildID {
				indexes.Remove(segIdx.IndexID)
				if indexes.Len() == 0 {
					m.SegmentIndexes.Remove(segIdx.SegmentID)
				}
			}
		}
		m.forgetSupersededBuild(segIdx)
		m.SegmentBuildInfo.Remove(segIdx.BuildID)
		return
	}
	m.setSegmentIndexSlot(segIdx, false)
	m.SegmentBuildInfo.Add(segIdx)
	m.NotifyManifestIndexMigration(segIdx)
}

// setSegmentIndexSlot updates the current slot and retains displaced build IDs.
// The caller holds the segment's index map lock or is loading the catalog.
func (m *IndexMeta) setSegmentIndexSlot(segIdx *model.SegmentIndex, recovering bool) {
	indexes, ok := m.SegmentIndexes.Get(segIdx.SegmentID)
	if !ok {
		indexes = typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex]()
	}
	if current, exists := indexes.Get(segIdx.IndexID); exists && current.BuildID != segIdx.BuildID {
		// Recovery selects the newest build in any catalog key order.
		if recovering && current.BuildID > segIdx.BuildID {
			m.rememberSupersededBuild(segIdx)
			return
		}
		m.rememberSupersededBuild(current)
	}
	m.forgetSupersededBuild(segIdx)
	indexes.Insert(segIdx.IndexID, segIdx)
	if !ok {
		m.SegmentIndexes.Insert(segIdx.SegmentID, indexes)
	}
}

func (m *IndexMeta) rememberSupersededBuild(segIdx *model.SegmentIndex) {
	builds, ok := m.supersededBuilds.Get(segIdx.SegmentID)
	if !ok {
		builds = make(map[UniqueID]struct{})
		m.supersededBuilds.Insert(segIdx.SegmentID, builds)
	}
	builds[segIdx.BuildID] = struct{}{}
}

func (m *IndexMeta) forgetSupersededBuild(segIdx *model.SegmentIndex) {
	if builds, ok := m.supersededBuilds.Get(segIdx.SegmentID); ok {
		delete(builds, segIdx.BuildID)
		if len(builds) == 0 {
			m.supersededBuilds.Remove(segIdx.SegmentID)
		}
	}
}

// writeSegmentIndexToManifest selects manifest publication for new StorageV3
// tasks. Existing index builds follow their persisted path version. SegmentIndex
// remains the durable task record while a build is active or failed. Only a successful
// publication retires its Finished etcd row.
func WriteSegmentIndexToManifest() bool {
	return paramtable.Get().CommonCfg.UseLoonFFI.GetAsBool() &&
		paramtable.Get().DataCoordCfg.WriteSegmentIndexToManifest.GetAsBool()
}

func (m *IndexMeta) alterSegmentIndexes(segIdxes []*model.SegmentIndex) error {
	return m.alterSegmentIndexesWithContext(m.ctx, segIdxes)
}

func (m *IndexMeta) alterSegmentIndexesWithContext(ctx context.Context, segIdxes []*model.SegmentIndex) error {
	err := m.Catalog.Update(ctx, lo.Map(segIdxes, func(segIdx *model.SegmentIndex, _ int) metastore.UpdateAction {
		return metastore.SaveSegmentIndex(segIdx)
	})...)
	if err != nil {
		mlog.Error(ctx, "failed to alter segments index in meta store", mlog.Int("segment indexes num", len(segIdxes)),
			mlog.Err(err))
		return err
	}
	m.fieldIndexLock.Lock()
	for _, segIdx := range segIdxes {
		// A successful save creates or replaces the catalog
		// row even when this record was previously manifest-resident.
		segIdx = model.CloneSegmentIndex(segIdx)
		segIdx.ManifestPublished = false
		m.updateSegmentIndex(segIdx)
	}
	m.fieldIndexLock.Unlock()
	m.taskCounts.publishStoredSizes()
	return nil
}

// Publication precedes notification so an idle inspector cannot observe an
// empty backlog and then miss the record that woke it. Never block a metadata
// writer: one buffered notification is enough to request a fresh scan.
func (m *IndexMeta) NotifyManifestIndexMigration(record *model.SegmentIndex) {
	if !catalogBackfillCandidate(record) {
		return
	}
	m.WakeManifestIndexBackfill()
}

// WakeManifestIndexBackfill requests a scan after a segment becomes eligible.
func (m *IndexMeta) WakeManifestIndexBackfill() {
	if m == nil {
		return
	}
	select {
	case m.manifestIndexBackfillNotify <- struct{}{}:
	default:
	}
}

func (m *IndexMeta) updateIndexMeta(index *model.Index, updateFunc func(clonedIndex *model.Index) error) error {
	return updateFunc(model.CloneIndex(index))
}

func (m *IndexMeta) updateSegIndexMeta(segIdx *model.SegmentIndex, updateFunc func(clonedSegIdx *model.SegmentIndex) error) error {
	return updateFunc(model.CloneSegmentIndex(segIdx))
}

// buildFinishedSegmentIndex projects a worker completion result onto a fresh
// copy of the task's metadata without persisting it or touching the in-memory
// record. Callers that must compose this update with another metadata write
// stage the returned value in the same catalog transaction.
//
// Precondition: the caller holds keyLock for taskInfo.BuildID.
func (m *IndexMeta) buildFinishedSegmentIndex(segIdx *model.SegmentIndex, taskInfo *workerpb.IndexTaskInfo) (*model.SegmentIndex, error) {
	if segIdx.IndexID < 0 && taskInfo.GetState() == commonpb.IndexState_Finished && len(taskInfo.GetIndexFileKeys()) == 0 {
		return nil, merr.WrapErrDataIntegrityMsg("PK lookup build %d returned no files", segIdx.BuildID)
	}
	actualPathVersion := taskInfo.GetIndexStorePathVersion()
	// Failed/empty results may be synthesized by the scheduler without a
	// worker payload. They carry no artifact layout; retain the dispatched
	// version so terminal tasks can retire and GC can reclaim their uploads.
	if taskInfo.GetState() != commonpb.IndexState_Finished || len(taskInfo.GetIndexFileKeys()) == 0 {
		actualPathVersion = segIdx.IndexStorePathVersion
	}
	if err := validateIndexStorePathVersionForFinish(taskInfo.GetBuildID(), segIdx.IndexStorePathVersion, actualPathVersion); err != nil {
		mlog.Warn(m.ctx, "invalid index store path version returned by worker",
			mlog.Int64("buildID", taskInfo.GetBuildID()),
			mlog.String("requested", segIdx.IndexStorePathVersion.String()),
			mlog.String("actual", actualPathVersion.String()),
			mlog.Err(err))
		return nil, err
	}
	if actualPathVersion < segIdx.IndexStorePathVersion {
		mlog.Info(m.ctx, "worker downgraded index store path version",
			mlog.Int64("buildID", taskInfo.GetBuildID()),
			mlog.String("requested", segIdx.IndexStorePathVersion.String()),
			mlog.String("actual", actualPathVersion.String()))
	}

	updated := model.CloneSegmentIndex(segIdx)
	updated.IndexState = taskInfo.GetState()
	updated.IndexFileKeys = common.CloneStringList(taskInfo.GetIndexFileKeys())
	updated.FailReason = taskInfo.GetFailReason()
	updated.IndexSerializedSize = taskInfo.GetSerializedSize()
	updated.IndexMemSize = taskInfo.GetMemSize()
	updated.CurrentIndexVersion = taskInfo.GetCurrentIndexVersion()
	updated.FinishedUTCTime = uint64(time.Now().Unix())
	updated.CurrentScalarIndexVersion = taskInfo.GetCurrentScalarIndexVersion()
	updated.EncryptionState = taskInfo.GetEncryptionState()
	updated.IndexStorePathVersion = actualPathVersion
	return updated, nil
}

// recordFinishedTask updates process-local observability only. The caller must
// have already persisted the finished task and installed it in the in-memory
// metadata, which also updated its stored size, and must not hold a segment
// writer lock.
func (m *IndexMeta) recordFinishedTask(taskInfo *workerpb.IndexTaskInfo) {
	mlog.Info(m.ctx, "finish index task success", mlog.Int64("buildID", taskInfo.GetBuildID()),
		mlog.String("state", taskInfo.GetState().String()), mlog.String("fail reason", taskInfo.GetFailReason()),
		mlog.Int32("current_index_version", taskInfo.GetCurrentIndexVersion()))

	metrics.FlushedSegmentFileNum.WithLabelValues(metrics.IndexFileLabel).Observe(float64(len(taskInfo.GetIndexFileKeys())))
}

func (m *IndexMeta) indexTaskCountsSnapshot() indexTaskStateCounts {
	return m.taskCounts.snapshot()
}

func (m *IndexMeta) UpdateIndexTasksMetrics() {
	counts := m.indexTaskCountsSnapshot()
	jobType := indexpb.JobType_JobTypeIndexJob.String()
	for state, count := range counts {
		metrics.IndexStatsTaskNum.WithLabelValues(jobType, indexTaskMetricStates[state].String()).Set(float64(count))
	}
}

func checkIdenticalJSON(index *model.Index, req *indexpb.CreateIndexRequest) bool {
	// Compare JSON path.
	jsonPath1, _ := GetIndexParam(index.IndexParams, common.JSONPathKey)
	jsonPath2, _ := GetIndexParam(req.GetIndexParams(), common.JSONPathKey)
	if jsonPath1 != jsonPath2 {
		return false
	}
	// Compare JSON cast type (case-insensitive).
	castType1, _ := GetIndexParam(index.IndexParams, common.JSONCastTypeKey)
	castType2, _ := GetIndexParam(req.GetIndexParams(), common.JSONCastTypeKey)
	if !strings.EqualFold(strings.TrimSpace(castType1), strings.TrimSpace(castType2)) {
		return false
	}
	// Compare JSON cast function (case-insensitive).
	castFunc1, _ := GetIndexParam(index.IndexParams, common.JSONCastFunctionKey)
	castFunc2, _ := GetIndexParam(req.GetIndexParams(), common.JSONCastFunctionKey)
	return strings.EqualFold(strings.TrimSpace(castFunc1), strings.TrimSpace(castFunc2))
}

func sameKeyValuePairs(a, b []*commonpb.KeyValuePair) bool {
	if len(a) != len(b) {
		return false
	}
	for _, p1 := range a {
		found := false
		for _, p2 := range b {
			if p2.Key == p1.Key && p2.Value == p1.Value {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

type scalarBuildKey struct {
	indexType      string
	jsonPath       string
	jsonCastType   string
	jsonCastFunc   string
	minGram        string
	maxGram        string
	fmSaSampleRate string
	fmBlockBytes   string
	bitmapLimit    string
	hybridLowType  string
	hybridHighType string
}

func normalizeScalarBuildKey(params []*commonpb.KeyValuePair, isJSON bool) (scalarBuildKey, bool) {
	normalizeInt := func(raw string) string {
		if n, err := strconv.Atoi(raw); err == nil {
			return strconv.Itoa(n)
		}
		return raw
	}
	// NGRAM native parsing uses std::from_chars<uint64_t>, which accepts leading
	// zeros but rejects leading '+' or whitespace.
	normalizeUnsignedInt := func(raw string) string {
		if n, err := strconv.ParseUint(raw, 10, 64); err == nil {
			return strconv.FormatUint(n, 10)
		}
		return raw
	}
	var (
		rawType        string
		jsonPath       string
		jsonCastType   string
		jsonCastFunc   string
		minGram        string
		maxGram        string
		fmSaSampleRate string
		hasFmSample    bool
		fmBlockBytes   string
		hasFmBlock     bool
		bitmapLimit    string
		hybridLowType  string
		hybridHighType string
	)
	for _, p := range params {
		switch p.GetKey() {
		case common.IndexTypeKey:
			rawType = p.GetValue()
		case common.JSONPathKey:
			jsonPath = p.GetValue()
		case common.JSONCastTypeKey:
			jsonCastType = p.GetValue()
		case common.JSONCastFunctionKey:
			jsonCastFunc = p.GetValue()
		case indexparamcheck.MinGramKey:
			minGram = p.GetValue()
		case indexparamcheck.MaxGramKey:
			maxGram = p.GetValue()
		case indexparamcheck.FmSaSampleRateKey:
			fmSaSampleRate = p.GetValue()
			hasFmSample = true
		case indexparamcheck.FmBlockBytesKey:
			fmBlockBytes = p.GetValue()
			hasFmBlock = true
		case common.BitmapCardinalityLimitKey:
			bitmapLimit = p.GetValue()
		case common.HybridLowCardinalityIndexTypeKey:
			hybridLowType = p.GetValue()
		case common.HybridHighCardinalityIndexTypeKey:
			hybridHighType = p.GetValue()
		}
	}
	if !indexparamcheck.IsScalarIndexType(rawType) {
		return scalarBuildKey{}, false
	}
	normType := indexparamcheck.NormalizeScalarIndexType(rawType)
	key := scalarBuildKey{
		indexType: normType,
	}
	if isJSON {
		key.jsonPath = jsonPath
		key.jsonCastType = strings.ToUpper(strings.TrimSpace(jsonCastType))
		// NGRAM, flat JSON, and JSON array projections never apply json_cast_function.
		if normType != indexparamcheck.IndexNGRAM &&
			key.jsonCastType != "JSON" &&
			!indexparamcheck.IsJSONArrayCastType(key.jsonCastType) {
			key.jsonCastFunc = strings.ToUpper(strings.TrimSpace(jsonCastFunc))
		}
	}
	switch normType {
	case indexparamcheck.IndexNGRAM:
		key.minGram = normalizeUnsignedInt(minGram)
		key.maxGram = normalizeUnsignedInt(maxGram)
	case indexparamcheck.IndexFMINDEX:
		if hasFmSample {
			key.fmSaSampleRate = normalizeInt(fmSaSampleRate)
		} else {
			key.fmSaSampleRate = strconv.Itoa(indexparamcheck.FmSaSampleRateDefault)
		}
		if hasFmBlock {
			key.fmBlockBytes = normalizeInt(fmBlockBytes)
		} else {
			key.fmBlockBytes = strconv.Itoa(indexparamcheck.FmBlockBytesDefault)
		}
	case indexparamcheck.IndexHybrid:
		key.bitmapLimit = normalizeInt(bitmapLimit)
		if hybridLowType != "" {
			key.hybridLowType = indexparamcheck.NormalizeScalarIndexType(hybridLowType)
		}
		if hybridHighType != "" {
			key.hybridHighType = indexparamcheck.NormalizeScalarIndexType(hybridHighType)
		}
	}
	return key, true
}

// findScalarAutoIndexDrift matches an existing scalar AutoIndex when the server's
// default AutoIndex type drifted after creation. Kept self-contained so it can be
// removed cleanly once scalar AutoIndex is deprecated.
func findScalarAutoIndexDrift(candidates []*model.Index, req *indexpb.CreateIndexRequest) *model.Index {
	reqType, _ := GetIndexParam(req.GetUserIndexParams(), common.IndexTypeKey)
	if !req.GetIsAutoIndex() && reqType != common.AutoIndexName {
		return nil
	}
	ignoreDrift := func(k string, v any) bool {
		if indexparams.IsConfigableIndexParam(k) {
			return true
		}
		switch k {
		case common.JSONPathKey, common.JSONCastTypeKey, common.JSONCastFunctionKey:
			return true
		case common.IndexTypeKey:
			s, ok := v.(string)
			return ok && s == common.AutoIndexName
		default:
			return false
		}
	}
	reqFiltered := filterIndexParams(req.GetUserIndexParams(), ignoreDrift)
	matches := func(idx *model.Index) bool {
		idxType, _ := GetIndexParam(idx.UserIndexParams, common.IndexTypeKey)
		if !idx.IsAutoIndex && idxType != common.AutoIndexName {
			return false
		}
		return checkIdenticalJSON(idx, req) &&
			sameKeyValuePairs(filterIndexParams(idx.UserIndexParams, ignoreDrift), reqFiltered)
	}
	if reqName := req.GetIndexName(); reqName != "" {
		idx, ok := lo.Find(candidates, func(idx *model.Index) bool {
			return idx.IndexName == reqName && matches(idx)
		})
		return lo.Ternary(ok, idx, nil)
	}
	driftMatches := lo.Filter(candidates, func(idx *model.Index, _ int) bool {
		return matches(idx)
	})
	if len(driftMatches) == 1 {
		return driftMatches[0]
	}
	return nil
}

func checkParams(ctx context.Context, fieldIndex *model.Index, req *indexpb.CreateIndexRequest) bool {
	metaTypeParams := DeleteParams(fieldIndex.TypeParams, []string{common.MmapEnabledKey, common.WarmupKey})
	reqTypeParams := DeleteParams(req.GetTypeParams(), []string{common.MmapEnabledKey, common.WarmupKey})
	if !sameKeyValuePairs(metaTypeParams, reqTypeParams) {
		return false
	}

	idxType, _ := GetIndexParam(fieldIndex.UserIndexParams, common.IndexTypeKey)
	useAutoIndex := fieldIndex.IsAutoIndex || idxType == common.AutoIndexName
	ignoreConfigurable := func(k string, _ any) bool {
		return indexparams.IsConfigableIndexParam(k)
	}
	metaUserParams := filterIndexParams(fieldIndex.UserIndexParams, ignoreConfigurable)
	reqUserParams := filterIndexParams(req.GetUserIndexParams(), ignoreConfigurable)
	if len(metaUserParams) != len(reqUserParams) {
		return false
	}
	for _, param1 := range metaUserParams {
		exist := false
		for _, param2 := range reqUserParams {
			if param2.Key == param1.Key && param2.Value == param1.Value {
				exist = true
				break
			}
			if param1.Key == common.MetricTypeKey &&
				param2.Key == param1.Key &&
				useAutoIndex &&
				!req.GetUserAutoindexMetricTypeSpecified() {
				mlog.Warn(ctx, "user not specify autoindex metric type, autoindex config has changed, use old metric for compatibility",
					mlog.String("old metric type", param1.Value), mlog.String("new metric type", param2.Value))
				exist = true
				break
			}
		}
		if !exist {
			return false
		}
	}
	return true
}

// PlanCreateIndex validates index creation policy, resolves unnamed index names,
// and checks collection-wide name uniqueness and idempotency in a single read-locked pass.
func (m *IndexMeta) PlanCreateIndex(
	ctx context.Context,
	req *indexpb.CreateIndexRequest,
	defaultBaseName string,
	isVector bool,
	isJSON bool,
) (UniqueID, string, error) {
	m.fieldIndexLock.RLock()
	defer m.fieldIndexLock.RUnlock()

	reqName := req.GetIndexName()
	reqPath, _ := GetIndexParam(req.GetIndexParams(), common.JSONPathKey)
	targetName := lo.Ternary(reqName != "", reqName, defaultBaseName)

	// Collect active indexes on the target field (scoped by json_path for JSON) and any name collision.
	var candidates []*model.Index
	var collidingIndex *model.Index
	for _, idx := range m.Indexes[req.GetCollectionID()] {
		if idx.IsDeleted {
			continue
		}
		if idx.FieldID == req.GetFieldID() {
			idxPath, _ := GetIndexParam(idx.IndexParams, common.JSONPathKey)
			if isVector || !isJSON || idxPath == reqPath {
				candidates = append(candidates, idx)
			}
		}
		if idx.IndexName == targetName && (collidingIndex == nil || idx.IndexID < collidingIndex.IndexID) {
			collidingIndex = idx
		}
	}
	sort.Slice(candidates, func(i, j int) bool {
		return candidates[i].IndexID < candidates[j].IndexID
	})

	reqKey, hasReqKey := normalizeScalarBuildKey(req.GetIndexParams(), isJSON)
	sameBuildKey := func(idx *model.Index) bool {
		idxKey, ok := normalizeScalarBuildKey(idx.IndexParams, isJSON)
		return hasReqKey && ok && idxKey == reqKey
	}

	// 1. Idempotency check (normalized build key first, then legacy scalar AutoIndex drift fallback).
	var matchedIdx *model.Index
	if isVector {
		matchedIdx, _ = lo.Find(candidates, func(idx *model.Index) bool {
			return (reqName == "" || idx.IndexName == reqName) && checkParams(ctx, idx, req)
		})
	} else if !hasReqKey {
		// Fallback for scalar/JSON indexes without a recognized index_type.
		matchedIdx, _ = lo.Find(candidates, func(idx *model.Index) bool {
			return (reqName == "" || idx.IndexName == reqName) && checkParams(ctx, idx, req) && (!isJSON || checkIdenticalJSON(idx, req))
		})
	} else if reqName != "" {
		if idx, ok := lo.Find(candidates, func(idx *model.Index) bool {
			return idx.IndexName == reqName && sameBuildKey(idx)
		}); ok {
			matchedIdx = idx
		} else {
			matchedIdx = findScalarAutoIndexDrift(candidates, req)
		}
	} else if idx, ok := lo.Find(candidates, func(idx *model.Index) bool {
		return idx.IndexName == defaultBaseName && sameBuildKey(idx)
	}); ok {
		matchedIdx = idx
	} else if idx := findScalarAutoIndexDrift(candidates, req); idx != nil {
		matchedIdx = idx
	} else if idx, ok := lo.Find(candidates, sameBuildKey); ok {
		matchedIdx = idx
	}

	if matchedIdx != nil {
		if reqVisible, reqHasVisible := common.IsIndexVisible(req.GetIndexParams()...); reqHasVisible {
			existingVisible, _ := common.IsIndexVisible(matchedIdx.IndexParams...)
			if reqVisible != existingVisible {
				return 0, "", merr.WrapErrParameterInvalidMsg(
					"index %q already exists with %s=%t; use AlterIndex to change %s",
					matchedIdx.IndexName,
					common.IndexVisibleKey,
					existingVisible,
					common.IndexVisibleKey)
			}
		}
		return matchedIdx.IndexID, matchedIdx.IndexName, ErrIndexOperationIgnored
	}

	// 2. Permanent InputError validations (single vector index, scalar dedup & per-field cap).
	if isVector {
		if len(candidates) > 0 {
			return 0, "", merr.WrapErrParameterInvalidMsg(
				"creating multiple indexes on a vector field is not supported")
		}
	} else {
		if dup, ok := lo.Find(candidates, sameBuildKey); ok {
			return 0, "", merr.WrapErrParameterInvalidMsg(
				"field %d already has index %q with the same definition",
				req.GetFieldID(),
				dup.IndexName)
		}
		maxScalarIndexes := paramtable.Get().DataCoordCfg.MultiScalarIndexMaxNumPerField.GetAsInt()
		if len(candidates) >= maxScalarIndexes {
			return 0, "", merr.WrapErrParameterInvalidMsg(
				"field %d already has %d indexes, the limit is %d",
				req.GetFieldID(),
				len(candidates),
				maxScalarIndexes)
		}
	}

	// 3. Collection-wide index name uniqueness check.
	if collidingIndex != nil {
		if reqName == "" {
			return 0, "", merr.WrapErrParameterInvalidMsg(
				"index name %q derived for field %d is already used by an index with a different definition; specify index_name explicitly",
				targetName,
				req.GetFieldID())
		}
		mlog.Warn(ctx, "index name is already used by another index in this collection",
			mlog.String("source index", fmt.Sprintf("{index_name: %s, field_id: %d, index_params: %v, user_params: %v, type_params: %v}",
				collidingIndex.IndexName, collidingIndex.FieldID, collidingIndex.IndexParams, collidingIndex.UserIndexParams, collidingIndex.TypeParams)),
			mlog.String("current index", fmt.Sprintf("{index_name: %s, field_id: %d, index_params: %v, user_params: %v, type_params: %v}",
				req.GetIndexName(), req.GetFieldID(), req.GetIndexParams(), req.GetUserIndexParams(), req.GetTypeParams())))
		return 0, "", merr.WrapErrParameterInvalidMsg("index name is already used by another index in this collection")
	}

	// 4. Multi-scalar software-upgrade / operator gate.
	if !isVector && len(candidates) > 0 {
		if err := checkMultiScalarIndex(); err != nil {
			return 0, "", err
		}
	}

	return 0, targetName, nil
}

// checkMultiScalarIndex rejects creating a second scalar index on a field while
// dataCoord.index.multiScalarIndex.enable is not enabled.
func checkMultiScalarIndex() error {
	if paramtable.Get().DataCoordCfg.MultiScalarIndexEnable.GetAsBool() {
		return nil
	}
	return merr.WrapErrParameterInvalidMsg("creating multiple indexes on same field is not supported")
}

// ValidateRestoredIndexes checks restored snapshot indexes against vector
// single-index, scalar per-field cap, duplicate definition, and multi-scalar rules.
func ValidateRestoredIndexes(
	schema *schemapb.CollectionSchema,
	indexes []*indexpb.IndexInfo,
) error {
	if len(indexes) == 0 {
		return nil
	}
	type indexIdentity struct {
		fieldID  int64
		jsonPath string
	}
	type scalarIdentityBuildKey struct {
		id       indexIdentity
		buildKey scalarBuildKey
	}

	maxScalarIndexes := paramtable.Get().DataCoordCfg.MultiScalarIndexMaxNumPerField.GetAsInt()
	seenNames := make(map[string]struct{}, len(indexes))
	indexesPerIdentity := make(map[indexIdentity]int, len(indexes))
	seenBuildKeys := make(map[scalarIdentityBuildKey]string, len(indexes))
	var multiScalarFieldIDs []int64

	for _, indexInfo := range indexes {
		if name := indexInfo.GetIndexName(); name != "" {
			if _, dup := seenNames[name]; dup {
				return merr.WrapErrParameterInvalidMsg(
					"duplicate index name %q", name)
			}
			seenNames[name] = struct{}{}
		}
		fid := indexInfo.GetFieldID()
		field := typeutil.GetField(schema, fid)
		isJSON := field != nil && typeutil.IsJSONType(field.GetDataType())
		var path string
		if isJSON {
			path, _ = funcutil.GetAttrByKeyFromRepeatedKV(common.JSONPathKey, indexInfo.GetIndexParams())
		}
		id := indexIdentity{fid, path}
		count := indexesPerIdentity[id] + 1
		indexesPerIdentity[id] = count

		if field != nil && typeutil.IsVectorType(field.GetDataType()) {
			if count > 1 {
				return merr.WrapErrParameterInvalidMsg(
					"creating multiple indexes on vector field %d is not supported",
					fid)
			}
			continue
		}
		if count > maxScalarIndexes {
			return merr.WrapErrParameterInvalidMsg(
				"field %d has %d indexes, the limit is %d",
				fid, count, maxScalarIndexes)
		}
		if buildKey, ok := normalizeScalarBuildKey(indexInfo.GetIndexParams(), isJSON); ok {
			gk := scalarIdentityBuildKey{id: id, buildKey: buildKey}
			if prevName, dup := seenBuildKeys[gk]; dup {
				return merr.WrapErrParameterInvalidMsg(
					"field %d has duplicate scalar index definition (%q and %q)",
					fid, prevName, indexInfo.GetIndexName())
			}
			seenBuildKeys[gk] = indexInfo.GetIndexName()
		}
		if count == 2 {
			multiScalarFieldIDs = append(multiScalarFieldIDs, fid)
		}
	}

	for _, fid := range multiScalarFieldIDs {
		if err := checkMultiScalarIndex(); err != nil {
			return merr.Wrapf(err, "failed to validate indexes on field %d", fid)
		}
	}
	return nil
}

// CreateIndex persists index and installs it. It takes ownership of index:
// the caller must not use index afterwards, since its TypeParams, IndexParams
// and UserIndexParams are replaced by shared, read-only lists.
func (m *IndexMeta) CreateIndex(ctx context.Context, index *model.Index) error {
	mlog.Info(ctx, "meta update: CreateIndex", mlog.Int64("collectionID", index.CollectionID),
		mlog.Int64("fieldID", index.FieldID), mlog.Int64("indexID", index.IndexID), mlog.String("indexName", index.IndexName))

	if err := m.Catalog.Update(ctx, metastore.SaveIndex(index)); err != nil {
		mlog.Error(ctx, "meta update: CreateIndex save meta fail", mlog.Int64("collectionID", index.CollectionID),
			mlog.Int64("fieldID", index.FieldID), mlog.Int64("indexID", index.IndexID),
			mlog.String("indexName", index.IndexName), mlog.Err(err))
		return err
	}

	m.fieldIndexLock.Lock()
	m.updateCollectionIndex(index)
	m.fieldIndexLock.Unlock()
	m.taskCounts.publishStoredSizes()
	mlog.Info(ctx, "meta update: CreateIndex success", mlog.Int64("collectionID", index.CollectionID),
		mlog.Int64("fieldID", index.FieldID), mlog.Int64("indexID", index.IndexID), mlog.String("indexName", index.IndexName))
	return nil
}

// AlterIndex persists indexes and installs them. Like CreateIndex, it takes
// ownership of each index and replaces its param lists by shared, read-only
// lists, so the caller must not use the indexes afterwards.
func (m *IndexMeta) AlterIndex(ctx context.Context, indexes ...*model.Index) error {
	err := m.Catalog.Update(ctx, saveIndexes(indexes)...)
	if err != nil {
		return err
	}

	m.fieldIndexLock.Lock()
	for _, index := range indexes {
		m.updateCollectionIndex(index)
	}
	m.fieldIndexLock.Unlock()
	m.taskCounts.publishStoredSizes()
	return nil
}

// AddSegmentIndex adds the index meta corresponding the indexBuildID to meta table.
func (m *IndexMeta) AddSegmentIndex(ctx context.Context, segIndex *model.SegmentIndex) error {
	switch m.indexKindByID(segIndex.CollectionID, segIndex.IndexID) {
	case indexLogicalOnlyJSONFlat:
		return nil
	case indexUnknown:
		return merr.Wrap(merr.ErrServiceUnavailable, "index field schema is not visible yet")
	}
	buildID := segIndex.BuildID

	m.KeyLock.Lock(buildID)
	defer m.KeyLock.Unlock(buildID)

	mlog.Info(ctx, "meta update: adding segment index", mlog.Int64("collectionID", segIndex.CollectionID),
		mlog.Int64("segmentID", segIndex.SegmentID), mlog.Int64("indexID", segIndex.IndexID),
		mlog.Int64("buildID", buildID), mlog.String("indexType", segIndex.IndexType))

	// Only override to Unissued if the caller hasn't set a specific state.
	// Copy segment sets Finished because index files are already copied.
	if segIndex.IndexState == commonpb.IndexState_IndexStateNone {
		segIndex.IndexState = commonpb.IndexState_Unissued
	}
	if err := m.Catalog.Update(ctx, metastore.SaveSegmentIndex(segIndex)); err != nil {
		mlog.Warn(ctx, "meta update: adding segment index failed",
			mlog.Int64("segmentID", segIndex.SegmentID), mlog.Int64("indexID", segIndex.IndexID),
			mlog.Int64("buildID", segIndex.BuildID), mlog.String("indexType", segIndex.IndexType), mlog.Err(err))
		return err
	}
	segIndex.ManifestPublished = false

	// Resident publication must be serialized with collection-index mutation and
	// QueryView index snapshots. The gauge write can wait for a Prometheus scrape,
	// so it runs after the lock is released.
	m.fieldIndexLock.Lock()
	m.updateSegmentIndex(segIndex)
	m.fieldIndexLock.Unlock()
	m.taskCounts.publishStoredSizes()

	mlog.Info(ctx, "meta update: adding segment index success", mlog.Int64("collectionID", segIndex.CollectionID),
		mlog.Int64("segmentID", segIndex.SegmentID), mlog.Int64("indexID", segIndex.IndexID),
		mlog.Int64("buildID", buildID), mlog.String("indexType", segIndex.IndexType))
	return nil
}

func (m *IndexMeta) GetIndexIDByName(collID int64, indexName string) map[int64]uint64 {
	m.fieldIndexLock.RLock()
	defer m.fieldIndexLock.RUnlock()

	indexID2CreateTs := make(map[int64]uint64)

	fieldIndexes, ok := m.Indexes[collID]
	if !ok {
		return indexID2CreateTs
	}

	for _, index := range fieldIndexes {
		if !index.IsDeleted && (indexName == "" || index.IndexName == indexName) {
			indexID2CreateTs[index.IndexID] = index.CreateTime
		}
	}
	return indexID2CreateTs
}

func (m *IndexMeta) GetSegmentIndexState(collID, segmentID UniqueID, indexID UniqueID) *indexpb.SegmentIndexState {
	classify := m.indexClassifier(collID)
	state := &indexpb.SegmentIndexState{
		SegmentID:  segmentID,
		State:      commonpb.IndexState_IndexStateNone,
		FailReason: "",
	}

	m.fieldIndexLock.RLock()
	indexes, ok := m.Indexes[collID]
	index := indexes[indexID]
	m.fieldIndexLock.RUnlock()
	if !ok {
		state.FailReason = fmt.Sprintf("collection not exist with ID: %d", collID)
		return state
	}

	if index != nil && !index.IsDeleted {
		switch classify(index) {
		case indexLogicalOnlyJSONFlat:
			state.IndexName = index.IndexName
			state.State = commonpb.IndexState_Finished
			return state
		case indexUnknown:
			state.State = commonpb.IndexState_Unissued
			return state
		}
	}

	m.readSegmentIndexRecords(segmentID, func(records segmentIndexRecords) {
		if (records.tasks == nil || records.tasks.Len() == 0) && len(records.segment.GetIndexSummaries()) == 0 {
			state.State = commonpb.IndexState_Unissued
			state.FailReason = fmt.Sprintf("segment index not exist with ID: %d", segmentID)
			return
		}
		if index == nil || index.IsDeleted {
			state.FailReason = fmt.Sprintf("there is no index on indexID: %d", indexID)
			return
		}
		task, completed := records.lookup(indexID)
		switch {
		case task != nil && !task.IsDeleted:
			state.IndexName = index.IndexName
			state.State = task.IndexState
			state.FailReason = task.FailReason
		case completed != nil:
			state.IndexName = index.IndexName
			state.State = commonpb.IndexState_Finished
		default:
			state.State = commonpb.IndexState_Unissued
		}
	})
	return state
}

func (m *IndexMeta) GetIndexedSegments(collectionID int64, segmentIDs, fieldIDs []UniqueID) []int64 {
	classify := m.indexClassifier(collectionID)
	m.fieldIndexLock.RLock()
	indexes, exists := m.Indexes[collectionID]
	fieldIndexes := make([]*model.Index, 0, len(indexes))
	for _, index := range indexes {
		if !index.IsDeleted {
			fieldIndexes = append(fieldIndexes, index)
		}
	}
	m.fieldIndexLock.RUnlock()
	if !exists {
		return nil
	}
	fieldIDSet := typeutil.NewUniqueSet(fieldIDs...)
	matchedFields := typeutil.NewUniqueSet()
	var targetIndices []*model.Index
	logicalOnly := len(fieldIndexes) > 0
	for _, index := range fieldIndexes {
		kind := classify(index)
		logicalOnly = logicalOnly && kind == indexLogicalOnlyJSONFlat
		// The caller may have derived its targets from the physical view, which
		// deliberately omits unknowns. Do not infer readiness from that omission.
		if kind == indexUnknown {
			return nil
		}
		if !fieldIDSet.Contain(index.FieldID) {
			continue
		}
		matchedFields.Insert(index.FieldID)
		if kind == indexPhysical {
			targetIndices = append(targetIndices, index)
		}
	}
	// A required field without any live definition is still missing an index.
	if len(matchedFields) != len(fieldIDSet) {
		return nil
	}
	// Explicit logical-only targets require no segment records. For an empty
	// target list, bypass the legacy map gate only for a confirmed flat-only
	// collection; ordinary scalar collections retain their previous semantics.
	if len(targetIndices) == 0 && (len(fieldIDSet) > 0 || logicalOnly) {
		return append([]int64(nil), segmentIDs...)
	}
	ret := make([]int64, 0)
	for _, sid := range segmentIDs {
		summaries := m.segmentIndexSummaries(sid)
		if len(summaries) == 0 {
			continue
		}
		ready := true
		for _, index := range targetIndices {
			summary := summaries[index.IndexID]
			if summary == nil || summary.IsDeleted || summary.IndexState != commonpb.IndexState_Finished {
				ready = false
				break
			}
		}
		if ready {
			ret = append(ret, sid)
		}
	}
	return ret
}

// GetPKLookupIndexFailure shares the newest-build rule with readiness. A
// superseded failed task must never trigger a replacement of a usable segment.
func (m *IndexMeta) GetPKLookupIndexFailure(collectionID, segmentID, pkFieldID UniqueID) (string, bool) {
	if pkFieldID <= 0 {
		return "", false
	}
	var reason string
	var failed bool
	m.readSegmentIndexRecords(segmentID, func(records segmentIndexRecords) {
		task, _ := records.lookup(-pkFieldID)
		if task != nil && task.CollectionID == collectionID && !task.IsDeleted && task.IndexState == commonpb.IndexState_Failed {
			reason, failed = task.FailReason, true
		}
	})
	return reason, failed
}

// GetPKLookupIndexReady inspects the newest record without opening a manifest.
// A successful no-file completion (valid for ordinary small indexes) cannot
// serve as the access path for an unsorted segment.
func (m *IndexMeta) GetPKLookupIndexReady(collectionID, segmentID, pkFieldID UniqueID) bool {
	if pkFieldID <= 0 {
		return false
	}
	ready := false
	m.readSegmentIndexRecords(segmentID, func(records segmentIndexRecords) {
		task, summary := records.lookup(-pkFieldID)
		if task != nil {
			ready = task.CollectionID == collectionID && !task.IsDeleted && task.IndexState == commonpb.IndexState_Finished &&
				task.IndexType == common.PKIndexTypeSTLSort && task.HasArtifact()
		} else if summary != nil {
			ready = summary.GetBuildId() > 0 && records.segment.GetCollectionID() == collectionID && summary.GetFieldId() == pkFieldID &&
				summary.GetIndexType() == common.PKIndexTypeSTLSort && summary.GetHasArtifact() && records.segment.GetManifestHasIndex()
		}
	})
	return ready
}

// System indexes have no collection DDL row. Derive the physical definition
// even when the write policy changes, for recovery, loading and file ownership.
func (m *IndexMeta) pkLookupDefinition(collectionID int64) *model.Index {
	if m.getCollectionSchema == nil {
		return nil
	}
	return pkLookupDefinition(collectionID, indexparams.PKLookupFieldID(m.getCollectionSchema(collectionID)))
}

func pkLookupDefinition(collectionID, fieldID int64) *model.Index {
	if fieldID <= 0 {
		return nil
	}
	return model.UnmarshalIndexModel(&indexpb.FieldIndex{IndexInfo: indexparams.PKLookupIndex(collectionID, fieldID)})
}

func (m *IndexMeta) definitionLocked(collectionID, indexID int64) *model.Index {
	if indexID < 0 {
		// Preserve ownership during schema-cache misses. Only the inspector
		// can issue a new build, after validating the actual primary field.
		if m.getCollectionSchema != nil {
			schema := m.getCollectionSchema(collectionID)
			if schema == nil || indexparams.PKLookupFieldID(schema) == -indexID {
				return pkLookupDefinition(collectionID, -indexID)
			}
		}
		return nil
	}
	return m.Indexes[collectionID][indexID]
}

// GetIndexesForCollection returns the live indexes of the collection, all of
// them when indexName is empty.
func (m *IndexMeta) GetIndexesForCollection(collID UniqueID, indexName string) []*model.Index {
	m.fieldIndexLock.RLock()
	defer m.fieldIndexLock.RUnlock()

	indexInfos := make([]*model.Index, 0)
	for _, index := range m.Indexes[collID] {
		if index.IsDeleted {
			continue
		}
		if indexName == "" || indexName == index.IndexName {
			indexInfos = append(indexInfos, index)
		}
	}
	return indexInfos
}

// SetCollectionSchemaGetter binds the collection schema cache before index recovery.
// The getter must be local and must not fetch collection metadata over RPC.
func (m *IndexMeta) SetCollectionSchemaGetter(getter func(UniqueID) *schemapb.CollectionSchema) {
	m.getCollectionSchema = getter
}

// indexKind describes physical requirements, independently of artifact ownership.
// Missing definitions have an explicit lifecycle state; a schema miss cannot
// establish that a field was dropped. Retained deleted definitions can still
// describe artifacts pinned by an older query view.
type indexKind int

const (
	indexUnknown indexKind = iota
	indexPhysical
	indexLogicalOnlyJSONFlat
	indexAbsent
)

func classifyIndex(schema *schemapb.CollectionSchema, index *model.Index) indexKind {
	if index == nil {
		return indexAbsent
	}
	if !indexparams.IsJSONFlatIndex(schemapb.DataType_JSON, index.IndexParams) {
		return indexPhysical
	}
	field := typeutil.GetFieldByID(schema, index.FieldID)
	if field == nil {
		return indexUnknown
	}
	if indexparams.IsJSONFlatIndex(field.GetDataType(), index.IndexParams) {
		return indexLogicalOnlyJSONFlat
	}
	return indexPhysical
}

// indexClassifier holds one local schema snapshot, including nested fields.
// Unknown candidates are neither physical artifacts nor logical completion.
func (m *IndexMeta) indexClassifier(collectionID UniqueID) func(*model.Index) indexKind {
	var schema *schemapb.CollectionSchema
	if m.getCollectionSchema != nil {
		schema = m.getCollectionSchema(collectionID)
	}
	return func(index *model.Index) indexKind { return classifyIndex(schema, index) }
}

// PhysicalIndexFilter selects confirmed physical kinds, including retained
// deleted definitions referenced by an older query view. Callers choose the
// applicable definition lifecycle separately.
func (m *IndexMeta) PhysicalIndexFilter(collectionID UniqueID) func(*model.Index) bool {
	classify := m.indexClassifier(collectionID)
	return func(index *model.Index) bool { return classify(index) == indexPhysical }
}

// JSONFlatIndexFilter identifies only confirmed logical definitions.
func (m *IndexMeta) JSONFlatIndexFilter(collectionID UniqueID) func(*model.Index) bool {
	classify := m.indexClassifier(collectionID)
	return func(index *model.Index) bool { return classify(index) == indexLogicalOnlyJSONFlat }
}

func (m *IndexMeta) indexKindByID(collectionID, indexID UniqueID) indexKind {
	classify := m.indexClassifier(collectionID)
	m.fieldIndexLock.RLock()
	defer m.fieldIndexLock.RUnlock()
	return classify(m.definitionLocked(collectionID, indexID))
}

func (m *IndexMeta) isJSONFlatIndexByID(collectionID, indexID UniqueID) bool {
	return m.indexKindByID(collectionID, indexID) == indexLogicalOnlyJSONFlat
}

// Backfill retries unknown candidates, while confirmed flat and GC-owned
// definitions retain their original durable rows. Rollback does not classify:
// it restores ownership records, including retired or unknown artifacts.
func (m *IndexMeta) indexMigrationClassifier() func(UniqueID, UniqueID) indexKind {
	classifiers := make(map[UniqueID]func(*model.Index) indexKind)
	return func(collectionID, indexID UniqueID) indexKind {
		classify, seen := classifiers[collectionID]
		if !seen {
			classify = m.indexClassifier(collectionID)
			classifiers[collectionID] = classify
		}
		m.fieldIndexLock.RLock()
		defer m.fieldIndexLock.RUnlock()
		index := m.definitionLocked(collectionID, indexID)
		if index == nil || index.IsDeleted {
			return indexAbsent
		}
		return classify(index)
	}
}

// GetPhysicalIndexesForCollection returns only confirmed physical definitions.
// Readiness callers must separately retain unknown metadata as pending debt.
func (m *IndexMeta) GetPhysicalIndexesForCollection(collID UniqueID) []*model.Index {
	classify := m.indexClassifier(collID)
	return lo.Filter(m.GetIndexesForCollection(collID, ""), func(index *model.Index, _ int) bool {
		return classify(index) == indexPhysical
	})
}

// GetIndexesByID resolves exact index references, including definitions retained
// after logical deletion. It does not substitute a newer index on the same field.
func (m *IndexMeta) GetIndexesByID(collectionID int64, ids []int64) []*model.Index {
	m.fieldIndexLock.RLock()
	defer m.fieldIndexLock.RUnlock()
	result := make([]*model.Index, 0, len(ids))
	for _, id := range ids {
		if index := m.Indexes[collectionID][id]; index != nil {
			result = append(result, index)
		}
	}
	return result
}

// ListAllIndexes returns every index that is not deleted, across all
// collections. Used by the feature usage report.
func (m *IndexMeta) ListAllIndexes() []*model.Index {
	m.fieldIndexLock.RLock()
	defer m.fieldIndexLock.RUnlock()

	out := make([]*model.Index, 0)
	for _, indexes := range m.Indexes {
		for _, index := range indexes {
			if index.IsDeleted {
				continue
			}
			out = append(out, index)
		}
	}
	return out
}

// GetFieldIndexes returns the live indexes of the field, all of them when
// indexName is empty.
func (m *IndexMeta) GetFieldIndexes(collID, fieldID UniqueID, indexName string) []*model.Index {
	m.fieldIndexLock.RLock()
	defer m.fieldIndexLock.RUnlock()

	indexInfos := make([]*model.Index, 0)
	for _, index := range m.Indexes[collID] {
		if index.IsDeleted || index.FieldID != fieldID {
			continue
		}
		if indexName == "" || indexName == index.IndexName {
			indexInfos = append(indexInfos, index)
		}
	}
	return indexInfos
}

// MarkIndexAsDeleted marks indexes as deleted. File cleanup is split by path layout:
// recycleUnusedIndexFilesV0 handles legacy v0 index_files objects, and
// recycleUnusedIndexFilesV1 handles v1 index_v1 objects.
func (m *IndexMeta) MarkIndexAsDeleted(ctx context.Context, collID UniqueID, indexIDs []UniqueID) error {
	mlog.Info(ctx, "IndexCoord metaTable MarkIndexAsDeleted", mlog.Int64("collectionID", collID),
		mlog.Int64s("indexIDs", indexIDs))

	// Index DDL of one collection is serialized by the broadcast ack callbacks
	// (exclusive collection-name resource key), and GC's RemoveIndex only
	// removes definitions that are already deleted, so the definitions read
	// here cannot change while the catalog is written without the lock.
	m.fieldIndexLock.RLock()
	if len(indexIDs) == 0 {
		// drop all indexes if indexIDs is empty.
		indexIDs = make([]UniqueID, 0, len(m.Indexes[collID]))
		for indexID, index := range m.Indexes[collID] {
			if index.IsDeleted {
				continue
			}
			indexIDs = append(indexIDs, indexID)
		}
	}

	fieldIndexes := m.Indexes[collID]
	indexes := make([]*model.Index, 0)
	for _, indexID := range indexIDs {
		index, ok := fieldIndexes[indexID]
		if !ok || index.IsDeleted {
			continue
		}
		// Copy-on-write: the stored definition is shared with readers. A
		// shallow copy suffices; its param lists stay shared, read-only.
		deleted := *index
		deleted.IsDeleted = true
		indexes = append(indexes, &deleted)
	}
	m.fieldIndexLock.RUnlock()
	if len(indexes) == 0 {
		return nil
	}
	err := m.Catalog.Update(ctx, saveIndexes(indexes)...)
	if err != nil {
		mlog.Error(ctx, "failed to alter index meta in meta store", mlog.Int("indexes num", len(indexes)), mlog.Err(err))
		return err
	}

	// Deactivating the indexes in taskCounts drops their stored size from the
	// gauge at once; GC removing their segment indexes later changes nothing.
	m.fieldIndexLock.Lock()
	for _, index := range indexes {
		m.updateCollectionIndex(index)
	}
	m.fieldIndexLock.Unlock()
	m.taskCounts.publishStoredSizes()

	mlog.Info(ctx, "IndexCoord metaTable MarkIndexAsDeleted success", mlog.Int64("collectionID", collID), mlog.Int64s("indexIDs", indexIDs))
	return nil
}

func (m *IndexMeta) IsUnIndexedSegment(collectionID UniqueID, segID UniqueID) bool {
	return m.GetUnIndexedSegmentIDsForIndexTask(collectionID, []UniqueID{segID}).Contain(segID)
}

func (m *IndexMeta) GetUnIndexedSegmentIDsForIndexTask(collectionID UniqueID, segIDs []UniqueID) typeutil.UniqueSet {
	isFlat := m.JSONFlatIndexFilter(collectionID)
	unindexed := typeutil.NewUniqueSet()
	if len(segIDs) == 0 {
		return unindexed
	}

	m.fieldIndexLock.RLock()
	fieldIndexesMap, ok := m.Indexes[collectionID]
	if !ok {
		m.fieldIndexLock.RUnlock()
		return unindexed
	}
	activeIndexIDs := make([]UniqueID, 0, len(fieldIndexesMap))
	for _, index := range fieldIndexesMap {
		if !index.IsDeleted && !isFlat(index) {
			activeIndexIDs = append(activeIndexIDs, index.IndexID)
		}
	}
	m.fieldIndexLock.RUnlock()
	if len(activeIndexIDs) == 0 {
		return unindexed
	}

	var missing typeutil.UniqueSet
	if m.UsesSegmentSummaries() {
		// Reuse storage for the active IDs missing from each segment's task map.
		missing = make(typeutil.UniqueSet, len(activeIndexIDs))
	}
	for _, segID := range segIDs {
		m.readSegmentIndexRecords(segID, func(records segmentIndexRecords) {
			if !records.coversIndexes(activeIndexIDs, missing) {
				unindexed.Insert(segID)
			}
		})
	}

	return unindexed
}

func (m *IndexMeta) GetSegmentsIndexTasks(collectionID UniqueID, segIDs []UniqueID) map[int64]map[UniqueID]*model.SegmentIndex {
	classify := m.indexClassifier(collectionID)
	m.fieldIndexLock.RLock()
	defer m.fieldIndexLock.RUnlock()
	segmentsIndexes := make(map[int64]map[UniqueID]*model.SegmentIndex)
	for _, segmentID := range segIDs {
		segmentsIndexes[segmentID] = m.getSegmentIndexTasksLocked(collectionID, segmentID, classify)
	}
	return segmentsIndexes
}

// GetQueryViewIndexSnapshot returns collection index definitions and segment
// index records from the same field-index metadata snapshot. Callers must use
// the returned collection definitions to build FieldIndexInfo instead of
// looking the definitions up again after this method returns. If supplied,
// captureSegment reads the segment under its writer lock and invokes the task
// read under that same lock. Neither read may open a manifest.
func (m *IndexMeta) GetQueryViewIndexSnapshot(collectionID UniqueID, segmentIDs []UniqueID, captureSegment func(int64, func())) ([]*model.Index, map[int64]map[UniqueID]*model.SegmentIndex) {
	classify := m.indexClassifier(collectionID)
	m.fieldIndexLock.RLock()
	defer m.fieldIndexLock.RUnlock()

	indexes := make([]*model.Index, 0, len(m.Indexes[collectionID]))
	for _, index := range m.Indexes[collectionID] {
		if !index.IsDeleted && classify(index) == indexPhysical {
			indexes = append(indexes, index)
		}
	}
	// Only physical snapshots include the implicit PK definition. It is
	// deliberately absent from GetIndexesForCollection and public index DDL.
	if pk := m.pkLookupDefinition(collectionID); pk != nil {
		indexes = append(indexes, pk)
	}
	segmentIndexes := make(map[int64]map[UniqueID]*model.SegmentIndex, len(segmentIDs))
	for _, segmentID := range segmentIDs {
		readTasks := func() {
			segmentIndexes[segmentID] = m.getSegmentIndexTasksLocked(collectionID, segmentID, classify)
		}
		if captureSegment != nil {
			captureSegment(segmentID, readTasks)
		} else {
			readTasks()
		}
	}
	return indexes, segmentIndexes
}

// getCurrentSegmentIndexTasks snapshots current task slots without the physical
// load filter. Recovery must see cold-schema and retired flat tasks, but must
// not revive superseded builds retained for garbage collection.
func (m *IndexMeta) getCurrentSegmentIndexTasks(segID UniqueID) []*model.SegmentIndex {
	locks := m.getSegmentIndexMapLocks()
	locks.Lock(segID)
	defer locks.Unlock(segID)
	if m.SegmentIndexes == nil {
		return nil
	}
	var tasks []*model.SegmentIndex
	if records, ok := m.SegmentIndexes.Get(segID); ok {
		for _, record := range records.Values() {
			tasks = append(tasks, model.CloneSegmentIndex(record))
		}
	}
	return tasks
}

// GetAllSegmentIndexSummaries returns detached inventory for active, completed and
// deleted builds, including builds whose index definition has been deleted.
// It performs no I/O and exposes no file metadata.
func (m *IndexMeta) GetAllSegmentIndexSummaries(segID UniqueID) []*model.SegmentIndexSummary {
	locks := m.getSegmentIndexMapLocks()
	locks.Lock(segID)
	defer locks.Unlock(segID)

	var summaries []*model.SegmentIndexSummary
	recordBuildIDs := make(map[int64]struct{})
	if m.SegmentIndexes != nil {
		if records, ok := m.SegmentIndexes.Get(segID); ok {
			for _, record := range records.Values() {
				summaries = append(summaries, model.SummarizeSegmentIndex(record))
				recordBuildIDs[record.BuildID] = struct{}{}
			}
		}
	}
	if builds, ok := m.supersededBuilds.Get(segID); ok {
		for buildID := range builds {
			if record, exists := m.SegmentBuildInfo.Get(buildID); exists {
				summaries = append(summaries, model.SummarizeSegmentIndex(record))
				recordBuildIDs[buildID] = struct{}{}
			}
		}
	}
	if m.UsesSegmentSummaries() {
		if segment, ok := m.summarySource.GetSegment(segID); ok {
			for _, summary := range segment.GetIndexSummaries() {
				if _, exists := recordBuildIDs[summary.GetBuildId()]; !exists {
					summaries = append(summaries, model.SegmentIndexSummaryFromProto(segment, summary))
				}
			}
		}
	}
	return summaries
}

// GetSegmentIndexTasks returns current task records for confirmed physical
// live definitions. Legacy mode also retains completed records in this map.
// Recovery and artifact ownership must use the unfiltered inventory instead.
func (m *IndexMeta) GetSegmentIndexTasks(collectionID, segmentID UniqueID) map[UniqueID]*model.SegmentIndex {
	classify := m.indexClassifier(collectionID)
	m.fieldIndexLock.RLock()
	defer m.fieldIndexLock.RUnlock()
	return m.getSegmentIndexTasksLocked(collectionID, segmentID, classify)
}

func (m *IndexMeta) getSegmentIndexTasksLocked(collectionID, segmentID UniqueID, classify func(*model.Index) indexKind) map[UniqueID]*model.SegmentIndex {
	return m.GetSegmentIndexTasksLocked(collectionID, segmentID, func(index *model.Index) bool { return classify(index) == indexPhysical })
}

// GetSegmentIndexTasksLocked returns detached live records. Hold RLockFieldIndexes.
func (m *IndexMeta) GetSegmentIndexTasksLocked(collectionID, segmentID UniqueID, physical func(*model.Index) bool) map[UniqueID]*model.SegmentIndex {
	if m.SegmentIndexes == nil {
		return nil
	}
	tasks, _ := m.SegmentIndexes.Get(segmentID)
	ret := make(map[UniqueID]*model.SegmentIndex)
	if tasks == nil || tasks.Len() == 0 {
		return ret
	}

	for _, segIdx := range tasks.Values() {
		if index := m.definitionLocked(collectionID, segIdx.IndexID); index != nil && !index.IsDeleted && !segIdx.IsDeleted && physical(index) {
			ret[segIdx.IndexID] = model.CloneSegmentIndex(segIdx)
		}
	}
	return ret
}

// rangeSegmentIndexesBySegment visits, without cloning, the SegmentIndex record
// of each index of each segment: the records getSegmentIndexes filters. Writers
// replace a resident record instead of mutating it, so fn may read it but must
// neither mutate nor keep it; fn returns false to stop. Like any sync.Map
// traversal, it may miss concurrent updates.
func (m *IndexMeta) rangeSegmentIndexesBySegment(fn func(segIdx *model.SegmentIndex) bool) {
	m.SegmentIndexes.Range(func(_ UniqueID, segIndexes *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]) bool {
		next := true
		segIndexes.Range(func(_ UniqueID, segIdx *model.SegmentIndex) bool {
			next = fn(segIdx)
			return next
		})
		return next
	})
}

func (m *IndexMeta) GetFieldIDByIndexID(collID, indexID UniqueID) UniqueID {
	m.fieldIndexLock.RLock()
	defer m.fieldIndexLock.RUnlock()
	if index := m.definitionLocked(collID, indexID); index != nil {
		return index.FieldID
	}
	return 0
}

func (m *IndexMeta) GetIndexNameByID(collID, indexID UniqueID) string {
	m.fieldIndexLock.RLock()
	defer m.fieldIndexLock.RUnlock()
	if index := m.definitionLocked(collID, indexID); index != nil {
		return index.IndexName
	}
	return ""
}

// GetIndexParams returns the stored IndexParams of the index.
func (m *IndexMeta) GetIndexParams(collID, indexID UniqueID) []*commonpb.KeyValuePair {
	m.fieldIndexLock.RLock()
	defer m.fieldIndexLock.RUnlock()
	if index := m.definitionLocked(collID, indexID); index != nil {
		return index.IndexParams
	}
	return nil
}

// GetTypeParams returns the stored TypeParams of the index.
func (m *IndexMeta) GetTypeParams(collID, indexID UniqueID) []*commonpb.KeyValuePair {
	m.fieldIndexLock.RLock()
	defer m.fieldIndexLock.RUnlock()
	if index := m.definitionLocked(collID, indexID); index != nil {
		return index.TypeParams
	}
	return nil
}

func (m *IndexMeta) GetIndexJob(buildID UniqueID) (*model.SegmentIndex, bool) {
	segIdx, ok := m.SegmentBuildInfo.Get(buildID)
	if ok {
		return model.CloneSegmentIndex(segIdx), true
	}

	return nil, false
}

func (m *IndexMeta) IsIndexExist(collID, indexID UniqueID) bool {
	m.fieldIndexLock.RLock()
	defer m.fieldIndexLock.RUnlock()

	_, exists := m.GetLiveIndexFieldIDLocked(collID, indexID)
	return exists
}

func (m *IndexMeta) GetLiveIndexFieldIDLocked(collectionID, indexID int64) (int64, bool) {
	index := m.definitionLocked(collectionID, indexID)
	if index == nil || index.IsDeleted {
		return 0, false
	}
	return index.FieldID, true
}

// UpdateVersion updates the version and nodeID of the index meta, whenever the task is built once, the version will be updated once.
func (m *IndexMeta) UpdateVersion(buildID, nodeID UniqueID) error {
	m.KeyLock.Lock(buildID)
	defer m.KeyLock.Unlock(buildID)

	mlog.Info(m.ctx, "IndexCoord metaTable UpdateVersion receive", mlog.Int64("buildID", buildID), mlog.Int64("nodeID", nodeID))
	segIdx, ok := m.SegmentBuildInfo.Get(buildID)
	if !ok {
		return merr.WrapErrServiceInternalMsg("there is no index with buildID: %d", buildID)
	}

	updateFunc := func(segIdx *model.SegmentIndex) error {
		segIdx.IndexVersion++
		segIdx.NodeID = nodeID
		return m.alterSegmentIndexes([]*model.SegmentIndex{segIdx})
	}

	return m.updateSegIndexMeta(segIdx, updateFunc)
}

func (m *IndexMeta) UpdateIndexState(buildID UniqueID, state commonpb.IndexState, failReason string) error {
	return m.UpdateIndexStateWithContext(m.ctx, buildID, state, failReason)
}

// UpdateIndexStateWithContext allows local completion to bound catalog writes.
func (m *IndexMeta) UpdateIndexStateWithContext(ctx context.Context, buildID UniqueID, state commonpb.IndexState, failReason string) error {
	m.KeyLock.Lock(buildID)
	defer m.KeyLock.Unlock(buildID)

	segIdx, ok := m.SegmentBuildInfo.Get(buildID)
	if !ok {
		mlog.Warn(ctx, "there is no index with buildID", mlog.FieldBuildID(buildID))
		return merr.WrapErrServiceInternalMsg("there is no index with buildID: %d", buildID)
	}

	updateFunc := func(segIdx *model.SegmentIndex) error {
		segIdx.IndexState = state
		segIdx.FailReason = failReason
		return m.alterSegmentIndexesWithContext(ctx, []*model.SegmentIndex{segIdx})
	}

	if err := m.updateSegIndexMeta(segIdx, updateFunc); err != nil {
		mlog.Warn(ctx, "failed to update index meta", mlog.FieldBuildID(buildID), mlog.Err(err))
		return err
	}

	mlog.Info(ctx, "update index task state success", mlog.FieldBuildID(buildID),
		mlog.String("state", state.String()), mlog.String("fail reason", failReason))
	return nil
}

// retireJSONFlatTask removes an artifact-free pending build after its worker
// has been canceled. Keep completed/history records and their file ownership.
// Downgrade recreates missing builds from the retained collection definition.
func (m *IndexMeta) retireJSONFlatTask(ctx context.Context, buildID UniqueID) error {
	m.KeyLock.Lock(buildID)
	defer m.KeyLock.Unlock(buildID)
	segIdx, ok := m.SegmentBuildInfo.Get(buildID)
	if !ok || segIdx.IsDeleted {
		return nil
	}
	switch segIdx.IndexState {
	case commonpb.IndexState_Unissued, commonpb.IndexState_Retry, commonpb.IndexState_InProgress:
	default:
		return nil
	}
	// Never remove the ownership record of an artifact, even if its state is
	// unexpected. Normal pending tasks have no published file list.
	if len(segIdx.IndexFileKeys) != 0 || segIdx.ManifestPublished {
		return nil
	}
	return m.removeSegmentIndex(ctx, segIdx)
}

func (m *IndexMeta) FinishTask(taskInfo *workerpb.IndexTaskInfo) error {
	m.KeyLock.Lock(taskInfo.GetBuildID())
	defer m.KeyLock.Unlock(taskInfo.GetBuildID())

	segIdx, ok := m.SegmentBuildInfo.Get(taskInfo.GetBuildID())
	if !ok {
		mlog.Warn(m.ctx, "there is no index with buildID", mlog.Int64("buildID", taskInfo.GetBuildID()))
		return nil
	}

	switch m.indexKindByID(segIdx.CollectionID, segIdx.IndexID) {
	case indexLogicalOnlyJSONFlat:
		return nil
	case indexUnknown:
		return merr.Wrap(merr.ErrServiceUnavailable, "index field schema is not visible yet")
	}

	updated, err := m.buildFinishedSegmentIndex(segIdx, taskInfo)
	if err != nil {
		return err
	}
	if err := m.alterSegmentIndexes([]*model.SegmentIndex{updated}); err != nil {
		return err
	}
	m.recordFinishedTask(taskInfo)
	return nil
}

func (m *IndexMeta) DeleteTask(buildID int64) error {
	m.KeyLock.Lock(buildID)
	defer m.KeyLock.Unlock(buildID)

	segIdx, ok := m.SegmentBuildInfo.Get(buildID)
	if !ok {
		mlog.Warn(m.ctx, "there is no index with buildID", mlog.Int64("buildID", buildID))
		return nil
	}

	if segIdx.IsDeleted {
		return nil
	}

	updateFunc := func(segIdx *model.SegmentIndex) error {
		segIdx.IsDeleted = true
		return m.alterSegmentIndexes([]*model.SegmentIndex{segIdx})
	}

	if err := m.updateSegIndexMeta(segIdx, updateFunc); err != nil {
		return err
	}

	mlog.Info(m.ctx, "delete index task success", mlog.Int64("buildID", buildID))
	return nil
}

// BuildIndex set the index state to be InProgress. It means IndexNode is building the index.
func (m *IndexMeta) BuildIndex(buildID UniqueID) error {
	m.KeyLock.Lock(buildID)
	defer m.KeyLock.Unlock(buildID)

	segIdx, ok := m.SegmentBuildInfo.Get(buildID)
	if !ok {
		return merr.WrapErrServiceInternalMsg("there is no index with buildID: %d", buildID)
	}

	updateFunc := func(segIdx *model.SegmentIndex) error {
		segIdx.IndexState = commonpb.IndexState_InProgress

		err := m.alterSegmentIndexes([]*model.SegmentIndex{segIdx})
		if err != nil {
			mlog.Error(m.ctx, "meta Update: segment index in progress fail", mlog.Int64("buildID", segIdx.BuildID), mlog.Err(err))
			return err
		}
		return nil
	}
	if err := m.updateSegIndexMeta(segIdx, updateFunc); err != nil {
		return err
	}
	mlog.Info(m.ctx, "meta update: segment index in progress success", mlog.Int64("buildID", segIdx.BuildID),
		mlog.Int64("segmentID", segIdx.SegmentID))
	return nil
}

func (m *IndexMeta) GetAllSegIndexes() map[int64]*model.SegmentIndex {
	tasks := m.SegmentBuildInfo.List()
	segIndexes := make(map[int64]*model.SegmentIndex, len(tasks))
	for _, segIndex := range tasks {
		segIndexes[segIndex.BuildID] = segIndex
	}
	return segIndexes
}

func (m *IndexMeta) RangeSegmentIndexes(f func(*model.SegmentIndex) bool) {
	m.SegmentBuildInfo.buildID2SegmentIndex.Range(func(_ UniqueID, item *model.SegmentIndex) bool { return f(item) })
}

func sameSegmentIndexGCVersion(candidate, current *model.SegmentIndex) bool {
	if candidate == nil || current == nil {
		return false
	}
	return candidate.BuildID == current.BuildID &&
		candidate.CollectionID == current.CollectionID &&
		candidate.PartitionID == current.PartitionID &&
		candidate.SegmentID == current.SegmentID &&
		candidate.IndexID == current.IndexID &&
		candidate.IndexVersion == current.IndexVersion &&
		candidate.IndexStorePathVersion == current.IndexStorePathVersion &&
		candidate.IndexState == current.IndexState &&
		slices.Equal(candidate.IndexFileKeys, current.IndexFileKeys)
}

// RemoveSegmentIndexes persists an exact batch removal before publishing any
// resident deletion. Candidates changed since file GC are skipped. If a
// catalog transaction fails, all resident entries remain for an idempotent
// retry. The input is capped at the metastore transaction limit so this method
// never spans multiple persistence transactions.
func (m *IndexMeta) RemoveSegmentIndexes(ctx context.Context, candidates []*model.SegmentIndex) (int, error) {
	maxBatchSize := Params.MetaStoreCfg.MaxEtcdTxnNum.GetAsInt()
	if maxBatchSize <= 0 {
		maxBatchSize = 64
	}
	if len(candidates) > maxBatchSize {
		return 0, merr.WrapErrServiceInternalMsg(
			"segment index metadata batch size %d exceeds metastore transaction limit %d",
			len(candidates), maxBatchSize)
	}

	candidateByBuildID := make(map[UniqueID]*model.SegmentIndex, len(candidates))
	buildIDs := make([]UniqueID, 0, len(candidates))
	for _, candidate := range candidates {
		if candidate == nil {
			continue
		}
		if _, exists := candidateByBuildID[candidate.BuildID]; !exists {
			buildIDs = append(buildIDs, candidate.BuildID)
		}
		candidateByBuildID[candidate.BuildID] = candidate
	}
	lock.LockManyOrdered(m.KeyLock, buildIDs)
	defer m.KeyLock.UnlockMany(buildIDs)

	currentIndexes := make([]*model.SegmentIndex, 0, len(buildIDs))
	for _, buildID := range buildIDs {
		current, exists := m.SegmentBuildInfo.Get(buildID)
		if !exists || !sameSegmentIndexGCVersion(candidateByBuildID[buildID], current) {
			continue
		}
		currentIndexes = append(currentIndexes, current)
	}
	if len(currentIndexes) == 0 {
		return 0, nil
	}

	actions := lo.Map(currentIndexes, func(segIdx *model.SegmentIndex, _ int) metastore.UpdateAction {
		return metastore.DropSegmentIndex(segIdx)
	})
	if err := m.Catalog.Update(ctx, actions...); err != nil {
		return 0, err
	}
	for _, segIdx := range currentIndexes {
		m.removeSegmentIndexRecordInMemory(segIdx)
	}
	m.taskCounts.publishStoredSizes()
	return len(currentIndexes), nil
}

func (m *IndexMeta) RemoveSegmentIndex(ctx context.Context, buildID UniqueID) error {
	m.KeyLock.Lock(buildID)
	defer m.KeyLock.Unlock(buildID)

	segIdx, ok := m.SegmentBuildInfo.Get(buildID)
	if !ok {
		return nil
	}

	return m.removeSegmentIndex(ctx, segIdx)
}

// removeSegmentIndex requires the caller to hold KeyLock for this build.
func (m *IndexMeta) removeSegmentIndex(ctx context.Context, segIdx *model.SegmentIndex) error {
	err := m.Catalog.Update(ctx, metastore.DropSegmentIndex(segIdx))
	if err != nil {
		return err
	}

	m.removeSegmentIndexRecordInMemory(segIdx)
	m.taskCounts.publishStoredSizes()
	return nil
}

// removeSegmentIndexRecordInMemory drops a SegmentIndex from the in-memory
// indexes after its catalog record has been removed; taskCounts reclaims its
// stored size. The caller must hold keyLock for segIdx.BuildID. It mutates
// only the in-memory segment-index maps and the memory-only task counters and
// never acquires fieldIndexLock, so it is safe to run under a segment writer
// lock.
func (m *IndexMeta) removeSegmentIndexRecordInMemory(segIdx *model.SegmentIndex) {
	locks := m.getSegmentIndexMapLocks()
	locks.Lock(segIdx.SegmentID)
	defer locks.Unlock(segIdx.SegmentID)
	segIndexes, ok := m.SegmentIndexes.Get(segIdx.SegmentID)
	if ok {
		if current, exists := segIndexes.Get(segIdx.IndexID); exists && current.BuildID == segIdx.BuildID {
			segIndexes.Remove(segIdx.IndexID)
		}
		if segIndexes.Len() == 0 {
			m.SegmentIndexes.Remove(segIdx.SegmentID)
		} else {
			m.SegmentIndexes.Insert(segIdx.SegmentID, segIndexes)
		}
	}

	m.forgetSupersededBuild(segIdx)
	m.taskCounts.replaceTask(segIdx, nil)
	m.SegmentBuildInfo.Remove(segIdx.BuildID)
}

// stageSegmentIndexMutation projects mut against the SegmentIndex record
// current under its per-buildID key lock, and returns the catalog action to
// compose into the caller's transaction plus the in-memory install to run once
// that transaction commits. The lock is held from projection through install,
// so a persisted value can never be built from a read that predates it.
//
// A missing record abandons upsert and backfill publication. Only
// removal may still retract an entry after its record has already disappeared.
//
// Precondition: the caller holds keyLock(mut.BuildID) across this projection,
// the returned install and the observability closure it returns. It is acquired
// by the caller rather than here so that it is ordered before the segment writer
// lock, matching every other SegmentIndex writer; see CommitSegmentManifest's
// lock-order note.
func (m *IndexMeta) stageSegmentIndexMutation(mut meta.SegmentIndexMutation) (*meta.StagedSegmentIndexMutation, error) {
	if mut.BuildID == 0 {
		return nil, merr.WrapErrServiceInternalMsg("segment index mutation requires a build ID")
	}
	switch mut.Type {
	case meta.SegmentIndexUpsert:
		if mut.FinishedTask == nil {
			return nil, merr.WrapErrServiceInternalMsg("segment index upsert requires a finished task, buildID=%d", mut.BuildID)
		}
		if mut.FinishedTask.GetBuildID() != mut.BuildID {
			return nil, merr.WrapErrServiceInternalMsg("finished task buildID %d does not match segment index mutation buildID %d",
				mut.FinishedTask.GetBuildID(), mut.BuildID)
		}
	case meta.SegmentIndexRemove, meta.SegmentIndexBackfill:
		if mut.FinishedTask != nil {
			return nil, merr.WrapErrServiceInternalMsg("segment index mutation %d cannot carry a finished task, buildID=%d", mut.Type, mut.BuildID)
		}
	default:
		return nil, merr.WrapErrServiceInternalMsg("unknown segment index mutation type %d, buildID=%d", mut.Type, mut.BuildID)
	}

	staged := &meta.StagedSegmentIndexMutation{
		PublishSummary: m.UsesSegmentSummaries(),
		Install:        func() func() { return func() {} },
	}

	previous, ok := m.SegmentBuildInfo.Get(mut.BuildID)
	if !ok && mut.Type == meta.SegmentIndexRemove {
		if summary, exists := m.completedIndexSummary(mut.SegmentID, mut.BuildID); exists {
			staged.Summary = summary
			staged.Install = func() func() {
				m.taskCounts.adjustSummary(summary, -1)
				return m.taskCounts.publishStoredSizes
			}
		}
		return staged, nil
	}
	if !ok {
		if mut.Type == meta.SegmentIndexUpsert {
			return staged, meta.ErrSegmentIndexRecordGone
		}
		if mut.Type == meta.SegmentIndexBackfill {
			return staged, meta.ErrSegmentIndexBackfillSkipped
		}
		return staged, nil
	}

	if mut.Type == meta.SegmentIndexRemove {
		segIdx := previous
		action := metastore.DropSegmentIndex(segIdx)
		staged.Action = &action
		staged.Record = segIdx
		staged.Summary = model.SummarizeSegmentIndex(segIdx)
		staged.Install = func() func() {
			m.removeSegmentIndexRecordInMemory(segIdx)
			return m.taskCounts.publishStoredSizes
		}
		return staged, nil
	}

	var replacedSummary *model.SegmentIndexSummary
	if m.UsesSegmentSummaries() {
		if segment, exists := m.summarySource.GetSegment(previous.SegmentID); exists {
			for _, summary := range segment.GetIndexSummaries() {
				if summary.GetIndexId() != previous.IndexID || summary.GetBuildId() == previous.BuildID {
					continue
				}
				if summary.GetBuildId() > previous.BuildID {
					if mut.Type == meta.SegmentIndexBackfill {
						return staged, meta.ErrSegmentIndexBackfillSkipped
					}
					action := metastore.DropSegmentIndex(previous)
					staged.Action = &action
					staged.Summary = model.SummarizeSegmentIndex(previous)
					staged.Obsolete = true
					staged.Install = func() func() {
						m.removeSegmentIndexRecordInMemory(previous)
						return m.taskCounts.publishStoredSizes
					}
					return staged, nil
				}
				replacedSummary = model.SegmentIndexSummaryFromProto(segment, summary)
			}
		}
	}
	if mut.Type == meta.SegmentIndexBackfill {
		// The catalog row is the migration marker in the exclusive-placement
		// design. Once it is absent, this build is already manifest-resident and
		// republishing it would create a new revision on every inspector tick.
		if !catalogBackfillCandidate(previous) {
			return staged, meta.ErrSegmentIndexBackfillSkipped
		}
		if m.indexMigrationClassifier()(previous.CollectionID, previous.IndexID) != indexPhysical {
			return staged, meta.ErrSegmentIndexBackfillSkipped
		}
		if !m.IsIndexExist(previous.CollectionID, previous.IndexID) {
			// A dropped definition is owned by index GC. It cannot supply the
			// identity fields a valid manifest entry requires, and publishing it
			// here would race GC's delete-then-retract protocol.
			return staged, meta.ErrSegmentIndexBackfillSkipped
		}
		// A rebuild may replace the (segment, index) slot with a new BuildID
		// after the scan. Publishing the old record would then overwrite the
		// newer artifact under the manifest's index_id replacement key.
		indexes, ok := m.SegmentIndexes.Get(previous.SegmentID)
		if !ok {
			return staged, meta.ErrSegmentIndexBackfillSkipped
		}
		current, ok := indexes.Get(previous.IndexID)
		if !ok || current.BuildID != mut.BuildID {
			return staged, meta.ErrSegmentIndexBackfillSkipped
		}

		destination := model.CloneSegmentIndex(previous)
		destination.IndexStorePathVersion = indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_SEGMENT_ROOTED
		staged.Source = previous
		action := metastore.DropSegmentIndex(previous)
		staged.Action = &action
		staged.Record = destination
		staged.Summary = model.SummarizeSegmentIndex(destination)
		staged.Install = func() func() {
			if replacedSummary != nil {
				m.taskCounts.adjustSummary(replacedSummary, -1)
			}
			destination.ManifestPublished = true
			m.updateSegmentIndex(destination)
			return m.taskCounts.publishStoredSizes
		}
		return staged, nil
	}

	finished, err := m.buildFinishedSegmentIndex(previous, mut.FinishedTask)
	if err != nil {
		return staged, err
	}
	// The task row remains durable throughout Unissued/InProgress/Failed. A
	// successful manifest publication is the single transition that retires
	// it, in the same catalog transaction that advances manifest_path.
	action := metastore.DropSegmentIndex(finished)
	staged.Action = &action
	staged.Record = finished
	staged.Summary = model.SummarizeSegmentIndex(finished)
	staged.Install = func() func() {
		finished.ManifestPublished = true
		if replacedSummary != nil {
			m.taskCounts.adjustSummary(replacedSummary, -1)
		}
		m.updateSegmentIndex(finished)
		// recordFinishedTask is observability only, and the stored-size gauge
		// can wait for a Prometheus scrape, so the whole step is deferred out
		// of the segment writer lock.
		return func() {
			m.recordFinishedTask(mut.FinishedTask)
			m.taskCounts.publishStoredSizes()
		}
	}
	return staged, nil
}

// GetDeletedIndexes returns the logically deleted indexes.
func (m *IndexMeta) GetDeletedIndexes() []*model.Index {
	m.fieldIndexLock.RLock()
	defer m.fieldIndexLock.RUnlock()

	deletedIndexes := make([]*model.Index, 0)
	for _, fieldIndexes := range m.Indexes {
		for _, index := range fieldIndexes {
			if index.IsDeleted {
				deletedIndexes = append(deletedIndexes, index)
			}
		}
	}
	return deletedIndexes
}

func (m *IndexMeta) RemoveIndex(ctx context.Context, collID, indexID UniqueID) error {
	mlog.Info(ctx, "IndexCoord meta table remove index", mlog.Int64("collectionID", collID), mlog.Int64("indexID", indexID))
	err := m.Catalog.Update(ctx, metastore.DropIndex(collID, indexID))
	if err != nil {
		mlog.Info(ctx, "IndexCoord meta table remove index fail", mlog.Int64("collectionID", collID),
			mlog.Int64("indexID", indexID), mlog.Err(err))
		return err
	}

	m.fieldIndexLock.Lock()
	m.taskCounts.replaceIndex(m.Indexes[collID][indexID], nil)
	delete(m.Indexes[collID], indexID)
	lastIndex := len(m.Indexes[collID]) == 0
	if lastIndex {
		delete(m.Indexes, collID)
	}
	m.fieldIndexLock.Unlock()
	m.taskCounts.publishStoredSizes()
	if lastIndex {
		metrics.IndexTaskNum.Delete(prometheus.Labels{"collection_id": strconv.FormatInt(collID, 10), "index_task_status": metrics.UnissuedIndexTaskLabel})
		metrics.IndexTaskNum.Delete(prometheus.Labels{"collection_id": strconv.FormatInt(collID, 10), "index_task_status": metrics.InProgressIndexTaskLabel})
		metrics.IndexTaskNum.Delete(prometheus.Labels{"collection_id": strconv.FormatInt(collID, 10), "index_task_status": metrics.FinishedIndexTaskLabel})
		metrics.IndexTaskNum.Delete(prometheus.Labels{"collection_id": strconv.FormatInt(collID, 10), "index_task_status": metrics.FailedIndexTaskLabel})
	}
	mlog.Info(ctx, "IndexCoord meta table remove index success", mlog.Int64("collectionID", collID), mlog.Int64("indexID", indexID))
	return nil
}

// removeIndexLocked drops a field index whose catalog record is gone and
// reports whether it was the last index of its collection. The caller holds
// fieldIndexLock.
func (m *IndexMeta) removeIndexLocked(collID, indexID UniqueID) bool {
	m.taskCounts.replaceIndex(m.Indexes[collID][indexID], nil)
	delete(m.Indexes[collID], indexID)
	if len(m.Indexes[collID]) > 0 {
		return false
	}
	delete(m.Indexes, collID)
	return true
}

func deleteCollectionIndexTaskMetrics(collID UniqueID) {
	metrics.IndexTaskNum.Delete(prometheus.Labels{"collection_id": strconv.FormatInt(collID, 10), "index_task_status": metrics.UnissuedIndexTaskLabel})
	metrics.IndexTaskNum.Delete(prometheus.Labels{"collection_id": strconv.FormatInt(collID, 10), "index_task_status": metrics.InProgressIndexTaskLabel})
	metrics.IndexTaskNum.Delete(prometheus.Labels{"collection_id": strconv.FormatInt(collID, 10), "index_task_status": metrics.FinishedIndexTaskLabel})
	metrics.IndexTaskNum.Delete(prometheus.Labels{"collection_id": strconv.FormatInt(collID, 10), "index_task_status": metrics.FailedIndexTaskLabel})
}

// RemoveIndexes persists a bounded exact-key batch before publishing resident
// field-index removals. Like RemoveIndex, it only removes terminal tombstones;
// collection DDL is serialized by broadcast callbacks and never revives one.
// Catalog I/O stays outside fieldIndexLock.
func (m *IndexMeta) RemoveIndexes(ctx context.Context, candidates []*model.Index) (int, error) {
	maxBatchSize := Params.MetaStoreCfg.MaxEtcdTxnNum.GetAsInt()
	if maxBatchSize <= 0 {
		maxBatchSize = 64
	}
	if len(candidates) > maxBatchSize {
		return 0, merr.WrapErrServiceInternalMsg(
			"field index metadata batch size %d exceeds metastore transaction limit %d",
			len(candidates), maxBatchSize)
	}

	currentIndexes := make([]*model.Index, 0, len(candidates))
	seen := make(map[[2]UniqueID]struct{}, len(candidates))
	m.fieldIndexLock.RLock()
	for _, candidate := range candidates {
		if candidate == nil {
			continue
		}
		key := [2]UniqueID{candidate.CollectionID, candidate.IndexID}
		if _, exists := seen[key]; exists {
			continue
		}
		seen[key] = struct{}{}
		current, exists := m.Indexes[candidate.CollectionID][candidate.IndexID]
		if !exists || current != candidate || !current.IsDeleted {
			continue
		}
		currentIndexes = append(currentIndexes, current)
	}
	m.fieldIndexLock.RUnlock()
	if len(currentIndexes) == 0 {
		return 0, nil
	}

	actions := lo.Map(currentIndexes, func(index *model.Index, _ int) metastore.UpdateAction {
		return metastore.DropIndex(index.CollectionID, index.IndexID)
	})
	if err := m.Catalog.Update(ctx, actions...); err != nil {
		return 0, err
	}

	removedCollections := make([]UniqueID, 0)
	m.fieldIndexLock.Lock()
	for _, index := range currentIndexes {
		if m.Indexes[index.CollectionID][index.IndexID] != index {
			continue
		}
		if m.removeIndexLocked(index.CollectionID, index.IndexID) {
			removedCollections = append(removedCollections, index.CollectionID)
		}
	}
	m.fieldIndexLock.Unlock()
	m.taskCounts.publishStoredSizes()

	for _, collID := range removedCollections {
		deleteCollectionIndexTaskMetrics(collID)
	}
	return len(currentIndexes), nil
}

func (m *IndexMeta) CheckCleanSegmentIndex(buildID UniqueID) (bool, *model.SegmentIndex) {
	if segIndex, ok := m.SegmentBuildInfo.Get(buildID); ok {
		if segIndex.IndexState == commonpb.IndexState_Finished {
			return true, model.CloneSegmentIndex(segIndex)
		}
		return false, model.CloneSegmentIndex(segIndex)
	}
	return true, nil
}

func (m *IndexMeta) GetSegmentsIndexStates(collectionID UniqueID, segmentIDs []UniqueID) map[int64]map[int64]*indexpb.SegmentIndexState {
	classify := m.indexClassifier(collectionID)
	ret := make(map[int64]map[int64]*indexpb.SegmentIndexState, 0)
	m.fieldIndexLock.RLock()
	fieldIndexesMap, ok := m.Indexes[collectionID]
	if !ok {
		m.fieldIndexLock.RUnlock()
		return ret
	}
	fieldIndexes := make(map[UniqueID]*model.Index, len(fieldIndexesMap))
	for id, index := range fieldIndexesMap {
		fieldIndexes[id] = index
	}
	m.fieldIndexLock.RUnlock()

	for _, segID := range segmentIDs {
		summaries := m.segmentIndexSummaries(segID)
		if len(summaries) == 0 {
			// Leave the entry out rather than storing an empty map. Both
			// callers read it as `states[indexID]`, which behaves identically
			// on a missing key and on an empty map - and a caller that scans
			// every flushed segment of a large collection on a timer would
			// otherwise allocate one map per segment per pass.
			continue
		}
		ret[segID] = make(map[int64]*indexpb.SegmentIndexState)

		for _, summary := range summaries {
			if index, ok := fieldIndexes[summary.IndexID]; ok && !index.IsDeleted && !summary.IsDeleted && classify(index) == indexPhysical {
				indexVersion := summary.CurrentIndexVersion
				if indexparamcheck.IsScalarIndexType(summary.IndexType) {
					indexVersion = summary.CurrentScalarIndexVersion
				}
				ret[segID][summary.IndexID] = &indexpb.SegmentIndexState{
					SegmentID:    segID,
					State:        summary.IndexState,
					FailReason:   summary.FailReason,
					IndexName:    index.IndexName,
					IndexVersion: indexVersion,
				}
			}
		}
	}

	return ret
}

func (m *IndexMeta) GetUnindexedSegments(collectionID int64, segmentIDs []int64) []int64 {
	classify := m.indexClassifier(collectionID)
	var required []*model.Index
	for _, index := range m.GetIndexesForCollection(collectionID, "") {
		switch classify(index) {
		case indexUnknown:
			return append([]int64(nil), segmentIDs...)
		case indexPhysical:
			required = append(required, index)
		}
	}
	if len(required) == 0 {
		return nil
	}
	var unindexed []int64
	for _, segmentID := range segmentIDs {
		summaries := m.segmentIndexSummaries(segmentID)
		for _, index := range required {
			if summary := summaries[index.IndexID]; summary != nil && !summary.IsDeleted && summary.IndexState == commonpb.IndexState_Finished {
				continue
			}
			unindexed = append(unindexed, segmentID)
			break
		}
	}
	return unindexed
}

// AllDenseWithDiskIndex reports whether every dense vector field (struct
// vector sub-fields included, sparse excluded) has at least one live index
// and all of its live indexes are disk indexes.
func (m *IndexMeta) AllDenseWithDiskIndex(collectionID int64, schema *schemapb.CollectionSchema) bool {
	// A collection without a vector field has no DiskANN index and keeps the
	// default segment size; without this guard the empty loop selected the
	// DiskANN size. Sparse-only collections keep their pre-existing result.
	if !typeutil.HasVectorField(schema) {
		return false
	}
	// allDisk[fieldID] is set for every field with a live index, and true
	// while all of that field's live indexes are disk indexes.
	mgr := vecindexmgr.GetVecIndexMgrInstance()
	allDisk := make(map[int64]bool)
	for _, idx := range m.GetIndexesForCollection(collectionID, "") {
		disk := mgr.IsDiskVecIndex(meta.GetIndexType(idx.IndexParams))
		if prev, ok := allDisk[idx.FieldID]; ok {
			disk = disk && prev
		}
		allDisk[idx.FieldID] = disk
	}
	for _, field := range typeutil.GetVectorFieldSchemas(schema) {
		if typeutil.IsSparseFloatVectorType(field.GetDataType()) {
			continue
		}
		if !allDisk[field.GetFieldID()] {
			return false
		}
	}
	return true
}

// HasIndex includes unresolved requirements so callers cannot infer readiness
// from an incomplete schema. Physical views exclude those same unknowns.
func (m *IndexMeta) HasIndex(collectionID int64) bool {
	isFlat := m.JSONFlatIndexFilter(collectionID)
	m.fieldIndexLock.RLock()
	defer m.fieldIndexLock.RUnlock()

	indexes, ok := m.Indexes[collectionID]
	if ok {
		for _, index := range indexes {
			if !index.IsDeleted && !isFlat(index) {
				return true
			}
		}
	}
	return false
}

func (m *IndexMeta) TaskStatsJSON() string {
	tasks := m.SegmentBuildInfo.GetTaskStats()
	ret, err := json.Marshal(tasks)
	if err != nil {
		return ""
	}
	return string(ret)
}

func (m *IndexMeta) GetIndexJSON(collectionID int64) string {
	m.fieldIndexLock.RLock()
	defer m.fieldIndexLock.RUnlock()

	var indexMetrics []*metricsinfo.Index
	for collID, indexes := range m.Indexes {
		for _, index := range indexes {
			if collectionID == 0 || collID == collectionID {
				im := &metricsinfo.Index{
					CollectionID:    collID,
					IndexID:         index.IndexID,
					FieldID:         index.FieldID,
					Name:            index.IndexName,
					IsDeleted:       index.IsDeleted,
					CreateTime:      tsoutil.PhysicalTimeFormat(index.CreateTime),
					IndexParams:     funcutil.KeyValuePair2Map(index.IndexParams),
					IsAutoIndex:     index.IsAutoIndex,
					UserIndexParams: funcutil.KeyValuePair2Map(index.UserIndexParams),
				}
				indexMetrics = append(indexMetrics, im)
			}
		}
	}

	ret, err := json.Marshal(indexMetrics)
	if err != nil {
		return ""
	}
	return string(ret)
}

func (m *IndexMeta) GetSegmentIndexedFields(collectionID UniqueID, segmentID UniqueID) (bool, []*metricsinfo.IndexedField) {
	m.fieldIndexLock.RLock()
	fieldIndexesMap, ok := m.Indexes[collectionID]
	if !ok {
		// the segment should be unindexed status if the collection has no indexes
		m.fieldIndexLock.RUnlock()
		return false, []*metricsinfo.IndexedField{}
	}
	// Copy the map to avoid data race after releasing the lock
	fieldIndexes := make(map[UniqueID]*model.Index, len(fieldIndexesMap))
	for id, index := range fieldIndexesMap {
		fieldIndexes[id] = index
	}
	m.fieldIndexLock.RUnlock()

	// the segment should be unindexed status if the segment indexes is not found
	summaries := m.segmentIndexSummaries(segmentID)
	if len(summaries) == 0 {
		return false, []*metricsinfo.IndexedField{}
	}

	isIndexed := true
	var SegmentIndexes []*metricsinfo.IndexedField
	for _, index := range fieldIndexes {
		if summary := summaries[index.IndexID]; !index.IsDeleted {
			buildID := int64(-1)
			serializedSize := int64(0)
			if summary == nil {
				// the segment should be unindexed status if the segment index is not found within field indexes
				isIndexed = false
			} else {
				buildID = summary.BuildID
				serializedSize = int64(summary.IndexSerializedSize)
			}

			SegmentIndexes = append(SegmentIndexes, &metricsinfo.IndexedField{
				IndexFieldID: index.FieldID,
				IndexID:      index.IndexID,
				BuildID:      buildID,
				IndexSize:    serializedSize,
			})
		}
	}
	return isIndexed, SegmentIndexes
}

func (m *IndexMeta) PublishStoredIndexSizes() {
	m.taskCounts.publishStoredSizes()
}

func (m *IndexMeta) HasBuildInfo(buildID int64) bool {
	_, ok := m.SegmentBuildInfo.Get(buildID)
	return ok
}

func (m *IndexMeta) LockBuildIDs(buildIDs []int64) { lock.LockManyOrdered(m.KeyLock, buildIDs) }

// RLockFieldIndexes takes the read side of fieldIndexLock.
func (m *IndexMeta) RLockFieldIndexes() { m.fieldIndexLock.RLock() }

// RUnlockFieldIndexes releases the read side of fieldIndexLock.
func (m *IndexMeta) RUnlockFieldIndexes() { m.fieldIndexLock.RUnlock() }

// LiveIndexIDsOnColumnsLocked returns the IDs of the live indexes of the
// collection whose field ID, formatted as a manifest column name, is in
// columns. The caller must hold the read side of fieldIndexLock.
func (m *IndexMeta) LiveIndexIDsOnColumnsLocked(collectionID int64, columns map[string]struct{}) map[int64]struct{} {
	indexIDs := make(map[int64]struct{})
	if pk := m.pkLookupDefinition(collectionID); pk != nil {
		if _, ok := columns[strconv.FormatInt(pk.FieldID, 10)]; ok {
			indexIDs[pk.IndexID] = struct{}{}
		}
	}
	for _, index := range m.Indexes[collectionID] {
		if index.IsDeleted {
			continue
		}
		if _, ok := columns[strconv.FormatInt(index.FieldID, 10)]; ok {
			indexIDs[index.IndexID] = struct{}{}
		}
	}
	return indexIDs
}

func (m *IndexMeta) UnlockBuildIDs(buildIDs []int64) { m.KeyLock.UnlockMany(buildIDs) }

func (m *IndexMeta) StageSegmentIndexMutation(mut meta.SegmentIndexMutation) (*meta.StagedSegmentIndexMutation, error) {
	return m.stageSegmentIndexMutation(mut)
}

var _ meta.SegmentIndexCatalog = (*IndexMeta)(nil)

// saveIndexes returns the actions that save indexes.
func saveIndexes(indexes []*model.Index) []metastore.UpdateAction {
	return lo.Map(indexes, func(index *model.Index, _ int) metastore.UpdateAction {
		return metastore.SaveIndex(index)
	})
}

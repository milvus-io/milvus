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
	"cmp"
	"context"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/hashicorp/golang-lru/v2/expirable"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/samber/lo"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/json"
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
	"github.com/milvus-io/milvus/pkg/v3/util/metricsinfo"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

var ErrIndexOperationIgnored = errors.New("index operation ignored")

func validateIndexStorePathVersionForFinish(buildID int64, requested, actual indexpb.IndexStorePathVersion) error {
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

type IndexMeta struct {
	ctx     context.Context
	Catalog metastore.DataCoordCatalog

	// collectionIndexes records which indexes are on the collection
	// collID -> indexID -> index
	fieldIndexLock sync.RWMutex
	// A new cell identifies a new definition snapshot, including an empty one.
	// Its timestamp is allocated on the first versioned read. Both are protected by fieldIndexLock.
	definitionVersions  map[int64]*uint64
	segmentLocksOnce    sync.Once
	segmentLocks        *lock.KeyLock[int64]
	Indexes             map[UniqueID]map[UniqueID]*model.Index
	getCollectionSchema func(UniqueID) *schemapb.CollectionSchema

	// buildID2Meta records building index meta information of the segment
	SegmentBuildInfo *segmentBuildInfo

	// buildID -> lock
	KeyLock *lock.KeyLock[UniqueID]
	// segmentID -> indexID -> segmentIndex
	SegmentIndexes *typeutil.ConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]]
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
func NewIndexMeta(ctx context.Context, catalog metastore.DataCoordCatalog, collectionIDs []int64) (*IndexMeta, error) {
	mt := &IndexMeta{
		ctx:              ctx,
		Catalog:          catalog,
		Indexes:          make(map[UniqueID]map[UniqueID]*model.Index),
		KeyLock:          lock.NewKeyLock[UniqueID](),
		SegmentBuildInfo: NewSegmentIndexBuildInfo(),
		SegmentIndexes:   typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]](),
	}
	err := mt.ReloadFromKV(collectionIDs)
	if err != nil {
		return nil, err
	}
	return mt, nil
}

// reloadFromKV loads meta from KV storage
func (m *IndexMeta) ReloadFromKV(collectionIDs []int64) error {
	record := timerecord.NewTimeRecorder("indexMeta-reloadFromKV")

	// Parallel load and process: ListIndexes and ListSegmentIndexes have no dependency,
	// and they update completely separate data structures so memory updates can also run in parallel.
	// collectionSegIdxes is hoisted to function scope so the gauge goroutine
	// (launched after g.Wait) can access it when both indexes and segment indexes are loaded.
	collectionSegIdxes := make([][]*model.SegmentIndex, len(collectionIDs))
	g, _ := errgroup.WithContext(m.ctx)
	g.Go(func() error {
		fieldIndexes, err := m.Catalog.ListIndexes(m.ctx)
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
				segIdxes, err := m.Catalog.ListSegmentIndexes(m.ctx, collID)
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
				if segIdx.IndexMemSize == 0 {
					segIdx.IndexMemSize = segIdx.IndexSerializedSize * paramtable.Get().DataCoordCfg.IndexMemSizeEstimateMultiplier.GetAsUint64()
				}
				indexes, ok := m.SegmentIndexes.Get(segIdx.SegmentID)
				if ok {
					indexes.Insert(segIdx.IndexID, segIdx)
				} else {
					indexes = typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex]()
					indexes.Insert(segIdx.IndexID, segIdx)
					m.SegmentIndexes.Insert(segIdx.SegmentID, indexes)
				}
				m.SegmentBuildInfo.AddForRecovery(segIdx)
			}
		}
		return nil
	})
	if err := g.Wait(); err != nil {
		return err
	}

	// Update Prometheus metrics asynchronously. Launched after g.Wait() so that
	// both m.Indexes (from goroutine 1) and collectionSegIdxes (from goroutine 2)
	// are fully populated. Only count active indexes (index definition alive).
	go func() {
		storedSizeByCollection := make(map[int64]float64)
		for _, segIdxes := range collectionSegIdxes {
			for _, segIdx := range segIdxes {
				metrics.FlushedSegmentFileNum.WithLabelValues(metrics.IndexFileLabel).Observe(float64(len(segIdx.IndexFileKeys)))
				if m.IsIndexExist(segIdx.CollectionID, segIdx.IndexID) {
					storedSizeByCollection[segIdx.CollectionID] += float64(segIdx.IndexSerializedSize)
				}
			}
		}
		for collID, size := range storedSizeByCollection {
			metrics.DataCoordStoredIndexFilesSize.WithLabelValues("", "",
				fmt.Sprintf("%d", collID)).Add(size)
		}
	}()

	mlog.Info(context.TODO(), "indexMeta reloadFromKV done", mlog.Duration("duration", record.ElapseSpan()))
	return nil
}

func (m *IndexMeta) updateCollectionIndex(index *model.Index) {
	if _, ok := m.Indexes[index.CollectionID]; !ok {
		m.Indexes[index.CollectionID] = make(map[UniqueID]*model.Index)
	}
	previous := m.Indexes[index.CollectionID][index.IndexID]
	if m.definitionVersions[index.CollectionID] != nil && !proto.Equal(model.MarshalIndexModel(previous), model.MarshalIndexModel(index)) {
		delete(m.definitionVersions, index.CollectionID)
	}
	m.Indexes[index.CollectionID][index.IndexID] = index
}

func (m *IndexMeta) updateSegmentIndex(segIdx *model.SegmentIndex) {
	indexes, ok := m.SegmentIndexes.Get(segIdx.SegmentID)
	if ok {
		indexes.Insert(segIdx.IndexID, segIdx)
	} else {
		indexes := typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex]()
		indexes.Insert(segIdx.IndexID, segIdx)
		m.SegmentIndexes.Insert(segIdx.SegmentID, indexes)
	}
	m.SegmentBuildInfo.Add(segIdx)
}

func (m *IndexMeta) alterSegmentIndexes(segIdxes []*model.SegmentIndex) error {
	return m.alterSegmentIndexesWithContext(m.ctx, segIdxes)
}

func (m *IndexMeta) alterSegmentIndexesWithContext(ctx context.Context, segIdxes []*model.SegmentIndex) error {
	err := m.Catalog.AlterSegmentIndexes(ctx, segIdxes)
	if err != nil {
		mlog.Error(ctx, "failed to alter segments index in meta store", mlog.Int("segment indexes num", len(segIdxes)),
			mlog.Err(err))
		return err
	}
	for _, segIdx := range segIdxes {
		m.updateSegmentIndex(segIdx)
	}
	return nil
}

func (m *IndexMeta) updateIndexMeta(index *model.Index, updateFunc func(clonedIndex *model.Index) error) error {
	return updateFunc(model.CloneIndex(index))
}

func (m *IndexMeta) updateSegIndexMeta(segIdx *model.SegmentIndex, updateFunc func(clonedSegIdx *model.SegmentIndex) error) error {
	return updateFunc(model.CloneSegmentIndex(segIdx))
}

func (m *IndexMeta) UpdateIndexTasksMetrics() {
	taskMetrics := make(map[indexpb.JobState]int)
	taskMetrics[indexpb.JobState_JobStateNone] = 0
	taskMetrics[indexpb.JobState_JobStateInit] = 0
	taskMetrics[indexpb.JobState_JobStateInProgress] = 0
	taskMetrics[indexpb.JobState_JobStateFinished] = 0
	taskMetrics[indexpb.JobState_JobStateFailed] = 0
	taskMetrics[indexpb.JobState_JobStateRetry] = 0
	for _, segIdx := range m.SegmentBuildInfo.List() {
		if segIdx.IsDeleted || !m.IsIndexExist(segIdx.CollectionID, segIdx.IndexID) {
			continue
		}

		switch segIdx.IndexState {
		case commonpb.IndexState_IndexStateNone:
			taskMetrics[indexpb.JobState_JobStateNone]++
		case commonpb.IndexState_Unissued:
			taskMetrics[indexpb.JobState_JobStateInit]++
		case commonpb.IndexState_InProgress:
			taskMetrics[indexpb.JobState_JobStateInProgress]++
		case commonpb.IndexState_Finished:
			taskMetrics[indexpb.JobState_JobStateFinished]++
		case commonpb.IndexState_Failed:
			taskMetrics[indexpb.JobState_JobStateFailed]++
		case commonpb.IndexState_Retry:
			taskMetrics[indexpb.JobState_JobStateRetry]++
		}
	}

	jobType := indexpb.JobType_JobTypeIndexJob.String()
	for k, v := range taskMetrics {
		metrics.IndexStatsTaskNum.WithLabelValues(jobType, k.String()).Set(float64(v))
	}
	mlog.Info(m.ctx, "update index metric", mlog.Int("collectionNum", len(taskMetrics)))
}

func checkIdenticalJSON(index *model.Index, req *indexpb.CreateIndexRequest) bool {
	// Skip error handling since json path existence is guaranteed in CreateIndex
	jsonPath1, _ := GetIndexParam(index.IndexParams, common.JSONPathKey)
	jsonPath2, _ := GetIndexParam(req.GetIndexParams(), common.JSONPathKey)

	if jsonPath1 != jsonPath2 {
		return false
	}
	castType1, _ := GetIndexParam(index.IndexParams, common.JSONCastTypeKey)
	castType2, _ := GetIndexParam(req.GetIndexParams(), common.JSONCastTypeKey)
	return castType1 == castType2
}

func checkParams(fieldIndex *model.Index, req *indexpb.CreateIndexRequest) bool {
	metaTypeParams := DeleteParams(fieldIndex.TypeParams, []string{common.MmapEnabledKey, common.WarmupKey})
	reqTypeParams := DeleteParams(req.TypeParams, []string{common.MmapEnabledKey, common.WarmupKey})
	if len(metaTypeParams) != len(reqTypeParams) {
		return false
	}
	notEq := false
	for _, param1 := range metaTypeParams {
		exist := false
		for _, param2 := range reqTypeParams {
			if param2.Key == param1.Key && param2.Value == param1.Value {
				exist = true
			}
		}
		if !exist {
			notEq = true
			break
		}
	}
	if notEq {
		return false
	}

	useAutoIndex := false
	userIndexParamsWithoutConfigableKey := make([]*commonpb.KeyValuePair, 0)
	for _, param := range fieldIndex.UserIndexParams {
		if indexparams.IsConfigableIndexParam(param.Key) {
			continue
		}
		if param.Key == common.IndexTypeKey && param.Value == common.AutoIndexName {
			useAutoIndex = true
		}
		userIndexParamsWithoutConfigableKey = append(userIndexParamsWithoutConfigableKey, param)
	}

	if len(userIndexParamsWithoutConfigableKey) != len(req.GetUserIndexParams()) {
		return false
	}
	for _, param1 := range userIndexParamsWithoutConfigableKey {
		exist := false
		for i, param2 := range req.GetUserIndexParams() {
			if param2.Key == param1.Key && param2.Value == param1.Value {
				exist = true
				break
			} else if param1.Key == common.MetricTypeKey && param2.Key == param1.Key && useAutoIndex && !req.GetUserAutoindexMetricTypeSpecified() {
				// when users use autoindex, metric type is the only thing they can specify
				// if they do not specify metric type, will use autoindex default metric type
				// when autoindex default config upgraded, remain the old metric type at the very first time for compatibility
				// warn! replace request metric type
				mlog.Warn(context.TODO(), "user not specify autoindex metric type, autoindex config has changed, use old metric for compatibility",
					mlog.String("old metric type", param1.Value), mlog.String("new metric type", param2.Value))
				req.GetUserIndexParams()[i].Value = param1.Value
				for j, param := range req.GetIndexParams() {
					if param.Key == common.MetricTypeKey {
						req.GetIndexParams()[j].Value = param1.Value
						break
					}
				}
				exist = true
				break
			}
		}
		if !exist {
			notEq = true
			break
		}
	}
	// Check whether new index type match old, if not, only
	// allow autoindex config changed when upgraded to new config
	// using store meta config to rewrite new config
	if !notEq && req.GetIsAutoIndex() && useAutoIndex {
		for _, param1 := range fieldIndex.IndexParams {
			if param1.Key == common.IndexTypeKey &&
				indexparamcheck.IsScalarIndexType(param1.Value) {
				for _, param2 := range req.GetIndexParams() {
					if param1.Key == param2.Key && param1.Value != param2.Value {
						req.IndexParams = make([]*commonpb.KeyValuePair, len(fieldIndex.IndexParams))
						copy(req.IndexParams, fieldIndex.IndexParams)
						break
					}
				}
			}
		}
	}
	mlog.Info(context.TODO(), "final request", mlog.Any("create index request", req.String()))
	return !notEq
}

// CanCreateIndex currently is used in Unittest
func (m *IndexMeta) CanCreateIndex(req *indexpb.CreateIndexRequest, isJSON bool) (UniqueID, error) {
	m.fieldIndexLock.RLock()
	defer m.fieldIndexLock.RUnlock()
	indexID, err := m.canCreateIndex(req, isJSON)
	if err != nil {
		return 0, err
	}

	return indexID, nil
}

func (m *IndexMeta) canCreateIndex(req *indexpb.CreateIndexRequest, isJSON bool) (UniqueID, error) {
	indexes, ok := m.Indexes[req.CollectionID]
	if !ok {
		return 0, nil
	}
	for _, index := range indexes {
		if index.IsDeleted {
			continue
		}
		if req.IndexName == index.IndexName {
			if req.FieldID == index.FieldID && checkParams(index, req) &&
				/*only check json params when it is json index*/ (!isJSON || checkIdenticalJSON(index, req)) {
				return index.IndexID, ErrIndexOperationIgnored
			}
			errMsg := "at most one distinct index is allowed per field"
			mlog.Warn(context.TODO(), errMsg,
				mlog.String("source index", fmt.Sprintf("{index_name: %s, field_id: %d, index_params: %v, user_params: %v, type_params: %v}",
					index.IndexName, index.FieldID, index.IndexParams, index.UserIndexParams, index.TypeParams)),
				mlog.String("current index", fmt.Sprintf("{index_name: %s, field_id: %d, index_params: %v, user_params: %v, type_params: %v}",
					req.GetIndexName(), req.GetFieldID(), req.GetIndexParams(), req.GetUserIndexParams(), req.GetTypeParams())))
			return 0, merr.WrapErrParameterInvalidMsg("%s", errMsg)
		}
		if req.FieldID == index.FieldID {
			if isJSON {
				// Skip error handling since json path existence is guaranteed in CreateIndex
				jsonPath1, _ := GetIndexParam(index.IndexParams, common.JSONPathKey)
				jsonPath2, _ := GetIndexParam(req.GetIndexParams(), common.JSONPathKey)

				if jsonPath1 != jsonPath2 {
					// if json path is not same, create index is allowed
					continue
				}
			}
			// creating multiple indexes on same field is not supported
			errMsg := "CreateIndex failed: creating multiple indexes on same field is not supported"
			mlog.Warn(context.TODO(), errMsg)
			// Client-caused conflict, same family as the "one distinct index per
			// field" case above: return an input-class error rather than
			// ServiceInternal (code 5, "never return out of Milvus") so the
			// caller is not blamed with a system error / counted as a system-caused failure.
			return 0, merr.WrapErrParameterInvalidMsg("%s", errMsg)
		}
	}
	return 0, nil
}

// HasSameReq determine whether there are same indexing tasks.
func (m *IndexMeta) HasSameReq(req *indexpb.CreateIndexRequest) (bool, UniqueID) {
	m.fieldIndexLock.RLock()
	defer m.fieldIndexLock.RUnlock()

	for _, fieldIndex := range m.Indexes[req.CollectionID] {
		if fieldIndex.IsDeleted {
			continue
		}
		if fieldIndex.FieldID != req.FieldID || fieldIndex.IndexName != req.IndexName {
			continue
		}
		if !checkParams(fieldIndex, req) {
			continue
		}
		mlog.Debug(context.TODO(), "has same index", mlog.Int64("collectionID", req.CollectionID),
			mlog.Int64("fieldID", req.FieldID), mlog.String("indexName", req.IndexName),
			mlog.Int64("indexID", fieldIndex.IndexID))
		return true, fieldIndex.IndexID
	}

	return false, 0
}

func (m *IndexMeta) CreateIndex(ctx context.Context, index *model.Index) error {
	m.fieldIndexLock.Lock()
	defer m.fieldIndexLock.Unlock()

	mlog.Info(ctx, "meta update: CreateIndex", mlog.Int64("collectionID", index.CollectionID),
		mlog.Int64("fieldID", index.FieldID), mlog.Int64("indexID", index.IndexID), mlog.String("indexName", index.IndexName))

	if err := m.Catalog.CreateIndex(ctx, index); err != nil {
		mlog.Error(ctx, "meta update: CreateIndex save meta fail", mlog.Int64("collectionID", index.CollectionID),
			mlog.Int64("fieldID", index.FieldID), mlog.Int64("indexID", index.IndexID),
			mlog.String("indexName", index.IndexName), mlog.Err(err))
		return err
	}

	m.updateCollectionIndex(index)
	mlog.Info(ctx, "meta update: CreateIndex success", mlog.Int64("collectionID", index.CollectionID),
		mlog.Int64("fieldID", index.FieldID), mlog.Int64("indexID", index.IndexID), mlog.String("indexName", index.IndexName))
	return nil
}

func (m *IndexMeta) AlterIndex(ctx context.Context, indexes ...*model.Index) error {
	m.fieldIndexLock.Lock()
	defer m.fieldIndexLock.Unlock()

	err := m.Catalog.AlterIndexes(ctx, indexes)
	if err != nil {
		return err
	}

	for _, index := range indexes {
		m.updateCollectionIndex(index)
	}

	return nil
}

// Precondition: caller holds fieldIndexLock — serializes the indexes map read with MarkIndexAsDeleted.
func (m *IndexMeta) addStoredIndexSizeMetric(collID, indexID UniqueID, delta float64) {
	if delta == 0 {
		return
	}
	if idx, ok := m.Indexes[collID][indexID]; ok && !idx.IsDeleted {
		metrics.DataCoordStoredIndexFilesSize.WithLabelValues("", "",
			fmt.Sprintf("%d", collID)).Add(delta)
	}
}

// lockSegmentIndexes serializes membership changes with backfill replacement.
// Acquire it before individual build locks. Ordinary task state transitions
// only need their build lock.
func (m *IndexMeta) lockSegmentIndexes(id int64) func() {
	m.segmentLocksOnce.Do(func() { m.segmentLocks = lock.NewKeyLock[int64]() })
	m.segmentLocks.Lock(id)
	return func() { m.segmentLocks.Unlock(id) }
}

// AddSegmentIndex persists the new build before making it available to the scheduler.
func (m *IndexMeta) AddSegmentIndex(ctx context.Context, segIndex *model.SegmentIndex) error {
	unlock := m.lockSegmentIndexes(segIndex.SegmentID)
	defer unlock()
	switch m.indexKindByID(segIndex.CollectionID, segIndex.IndexID) {
	case indexLogicalOnlyJSONFlat:
		return nil
	case indexUnknown:
		return merr.WrapErrServiceNotReadyMsg("index field schema is not visible yet")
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
	if err := m.Catalog.CreateSegmentIndex(ctx, segIndex); err != nil {
		mlog.Warn(ctx, "meta update: adding segment index failed",
			mlog.Int64("segmentID", segIndex.SegmentID), mlog.Int64("indexID", segIndex.IndexID),
			mlog.Int64("buildID", segIndex.BuildID), mlog.String("indexType", segIndex.IndexType), mlog.Err(err))
		return err
	}

	// Insert + gauge Add must be serialized vs MarkIndexAsDeleted.
	m.fieldIndexLock.RLock()
	defer m.fieldIndexLock.RUnlock()

	m.updateSegmentIndex(segIndex)

	if segIndex.IndexState == commonpb.IndexState_Finished {
		m.addStoredIndexSizeMetric(segIndex.CollectionID, segIndex.IndexID,
			float64(segIndex.IndexSerializedSize))
	}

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
	fieldIndexesMap, ok := m.Indexes[collID]
	if !ok {
		state.FailReason = fmt.Sprintf("collection not exist with ID: %d", collID)
		m.fieldIndexLock.RUnlock()
		return state
	}
	// Copy the map to avoid data race after releasing the lock
	fieldIndexes := make(map[UniqueID]*model.Index, len(fieldIndexesMap))
	for id, index := range fieldIndexesMap {
		fieldIndexes[id] = index
	}
	m.fieldIndexLock.RUnlock()

	if index := fieldIndexes[indexID]; index != nil && !index.IsDeleted && classify(index) == indexLogicalOnlyJSONFlat {
		state.IndexName = index.IndexName
		state.State = commonpb.IndexState_Finished
		return state
	}

	if index := fieldIndexes[indexID]; index != nil && !index.IsDeleted && classify(index) == indexUnknown {
		state.State = commonpb.IndexState_Unissued
		return state
	}

	indexes, ok := m.SegmentIndexes.Get(segmentID)
	if !ok {
		state.State = commonpb.IndexState_Unissued
		state.FailReason = fmt.Sprintf("segment index not exist with ID: %d", segmentID)
		return state
	}

	if index, ok := fieldIndexes[indexID]; ok && !index.IsDeleted {
		if segIdx, ok := indexes.Get(indexID); ok && !segIdx.IsDeleted {
			state.IndexName = index.IndexName
			state.State = segIdx.IndexState
			state.FailReason = segIdx.FailReason
			return state
		}
		state.State = commonpb.IndexState_Unissued
		return state
	}

	state.FailReason = fmt.Sprintf("there is no index on indexID: %d", indexID)
	return state
}

// GetIndexedSegments requires an index definition for every explicitly requested field.
func (m *IndexMeta) GetIndexedSegments(collectionID int64, segmentIDs, fieldIDs []UniqueID) []int64 {
	return m.getIndexedSegments(collectionID, segmentIDs, fieldIDs, true)
}

// GetSegmentsWithReadyIndexes checks the live indexes on the selected fields.
// Schema evolution can add a vector before CreateIndex. Resolve definitions and
// build requirements from one snapshot so a new definition cannot be skipped
// between a separate field-existence check and the segment check.
func (m *IndexMeta) GetSegmentsWithReadyIndexes(collectionID int64, segmentIDs, fieldIDs []UniqueID) []int64 {
	return m.getIndexedSegments(collectionID, segmentIDs, fieldIDs, false)
}

func (m *IndexMeta) getIndexedSegments(collectionID int64, segmentIDs, fieldIDs []UniqueID, requireDefinition bool) []int64 {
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
	if !exists && (requireDefinition || len(fieldIDs) == 0) {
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
		if requireDefinition {
			matchedFields.Insert(index.FieldID)
		}
		if kind == indexPhysical {
			targetIndices = append(targetIndices, index)
		}
	}
	if requireDefinition && len(matchedFields) != len(fieldIDSet) {
		return nil
	}
	// When no physical index applies, there is no segment build to wait for.
	// Preserve the legacy segment-map check for an empty field list.
	if len(targetIndices) == 0 && (len(fieldIDSet) > 0 || logicalOnly) {
		return append([]int64(nil), segmentIDs...)
	}
	ret := make([]int64, 0)
	for _, sid := range segmentIDs {
		indexes, ok := m.SegmentIndexes.Get(sid)
		if !ok {
			continue
		}
		ready := true
		for _, index := range targetIndices {
			segIdx, ok := indexes.Get(index.IndexID)
			if !ok || segIdx.IsDeleted || segIdx.IndexState != commonpb.IndexState_Finished {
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

// GetIndexesForCollection gets all indexes info with the specified collection.
func (m *IndexMeta) GetIndexesForCollection(collID UniqueID, indexName string) []*model.Index {
	m.fieldIndexLock.RLock()
	defer m.fieldIndexLock.RUnlock()

	return m.getIndexesForCollectionLocked(collID, indexName)
}

// GetIndexSnapshot binds a TSO to a committed definition list. Allocating it
// outside fieldIndexLock keeps unrelated collections and DDL moving. A DDL
// that replaced the list while allocation was in flight invalidates the cell.
func (m *IndexMeta) GetIndexSnapshot(ctx context.Context, collID int64, allocate func(context.Context) (uint64, error)) ([]*model.Index, int64, error) {
	for {
		m.fieldIndexLock.RLock()
		cell := m.definitionVersions[collID]
		if cell != nil && *cell != 0 {
			indexes, version := m.getIndexesForCollectionLocked(collID, ""), *cell
			m.fieldIndexLock.RUnlock()
			slices.SortFunc(indexes, func(a, b *model.Index) int { return cmp.Compare(a.IndexID, b.IndexID) })
			return indexes, int64(version), nil
		}
		m.fieldIndexLock.RUnlock()

		m.fieldIndexLock.Lock()
		if m.definitionVersions == nil {
			m.definitionVersions = make(map[int64]*uint64)
		}
		cell = m.definitionVersions[collID]
		if cell == nil {
			cell = new(uint64)
			m.definitionVersions[collID] = cell
		}
		m.fieldIndexLock.Unlock()

		ts, err := allocate(ctx)
		if err != nil {
			return nil, 0, err
		}
		if ts == 0 {
			return nil, 0, merr.WrapErrServiceInternal("TSO returned zero for index definition version")
		}
		m.fieldIndexLock.Lock()
		if m.definitionVersions[collID] == cell && *cell == 0 {
			*cell = ts
		}
		m.fieldIndexLock.Unlock()
		if err := ctx.Err(); err != nil {
			return nil, 0, err
		}
	}
}

func (m *IndexMeta) getIndexesForCollectionLocked(collID UniqueID, indexName string) []*model.Index {
	indexInfos := make([]*model.Index, 0)
	for _, index := range m.Indexes[collID] {
		if index.IsDeleted {
			continue
		}
		if indexName == "" || indexName == index.IndexName {
			indexInfos = append(indexInfos, model.CloneIndex(index))
		}
	}
	return indexInfos
}

// SetCollectionSchemaGetter binds the local collection cache before recovery.
// The getter must not fetch metadata over RPC.
func (m *IndexMeta) SetCollectionSchemaGetter(getter func(UniqueID) *schemapb.CollectionSchema) {
	m.getCollectionSchema = getter
}

// indexKind describes physical requirements, independently of artifact ownership.
// Missing definitions have an explicit lifecycle state; a schema miss cannot
// establish that a field was dropped. Definition lifecycle is handled separately.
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

// JSONFlatIndexFilter identifies only confirmed logical definitions.
func (m *IndexMeta) JSONFlatIndexFilter(collectionID UniqueID) func(*model.Index) bool {
	classify := m.indexClassifier(collectionID)
	return func(index *model.Index) bool { return classify(index) == indexLogicalOnlyJSONFlat }
}

func (m *IndexMeta) indexKindByID(collectionID, indexID UniqueID) indexKind {
	classify := m.indexClassifier(collectionID)
	m.fieldIndexLock.RLock()
	defer m.fieldIndexLock.RUnlock()
	return classify(m.Indexes[collectionID][indexID])
}

func (m *IndexMeta) isJSONFlatIndexByID(collectionID, indexID UniqueID) bool {
	return m.indexKindByID(collectionID, indexID) == indexLogicalOnlyJSONFlat
}

// JSONFlatSchemaReady avoids classifying candidates from their params alone
// while the existing asynchronous collection reload is still catching up.
func (m *IndexMeta) JSONFlatSchemaReady(collectionID UniqueID) bool {
	classify := m.indexClassifier(collectionID)
	for _, index := range m.GetIndexesForCollection(collectionID, "") {
		if classify(index) == indexUnknown {
			return false
		}
	}
	return true
}

func (m *IndexMeta) GetPhysicalIndexesForCollection(collID UniqueID) []*model.Index {
	return m.FilterPhysicalIndexes(collID, m.GetIndexesForCollection(collID, ""))
}

// FilterPhysicalIndexes projects an existing definition snapshot without rereading
// definitions, so the result retains the snapshot's definition version.
func (m *IndexMeta) FilterPhysicalIndexes(collID UniqueID, indexes []*model.Index) []*model.Index {
	classify := m.indexClassifier(collID)
	return lo.Filter(indexes, func(index *model.Index, _ int) bool {
		return classify(index) == indexPhysical
	})
}

func (m *IndexMeta) GetFieldIndexes(collID, fieldID UniqueID, indexName string) []*model.Index {
	m.fieldIndexLock.RLock()
	defer m.fieldIndexLock.RUnlock()

	indexInfos := make([]*model.Index, 0)
	for _, index := range m.Indexes[collID] {
		if index.IsDeleted || index.FieldID != fieldID {
			continue
		}
		if indexName == "" || indexName == index.IndexName {
			indexInfos = append(indexInfos, model.CloneIndex(index))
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

	m.fieldIndexLock.Lock()
	defer m.fieldIndexLock.Unlock()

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

	fieldIndexes, ok := m.Indexes[collID]
	if !ok {
		return nil
	}
	indexes := make([]*model.Index, 0)
	for _, indexID := range indexIDs {
		index, ok := fieldIndexes[indexID]
		if !ok || index.IsDeleted {
			continue
		}
		clonedIndex := model.CloneIndex(index)
		clonedIndex.IsDeleted = true
		indexes = append(indexes, clonedIndex)
	}
	if len(indexes) == 0 {
		return nil
	}
	err := m.Catalog.AlterIndexes(ctx, indexes)
	if err != nil {
		mlog.Error(ctx, "failed to alter index meta in meta store", mlog.Int("indexes num", len(indexes)), mlog.Err(err))
		return err
	}

	deletedSet := make(map[UniqueID]struct{}, len(indexes))
	for _, index := range indexes {
		m.updateCollectionIndex(index)
		deletedSet[index.IndexID] = struct{}{}
	}

	// Subtract immediately — gauge tracks alive indexes only; deferred GC (RemoveSegmentIndex)
	// must not re-subtract. fieldIndexLock.Lock serializes with concurrent RLock gauge adders.
	var totalSize float64
	m.SegmentIndexes.Range(func(_ UniqueID, idxMap *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]) bool {
		for indexID := range deletedSet {
			if segIdx, ok := idxMap.Get(indexID); ok && segIdx.CollectionID == collID {
				totalSize += float64(segIdx.IndexSerializedSize)
			}
		}
		return true
	})
	if totalSize > 0 {
		metrics.DataCoordStoredIndexFilesSize.WithLabelValues("", "",
			fmt.Sprintf("%d", collID)).Sub(totalSize)
	}

	mlog.Info(ctx, "IndexCoord metaTable MarkIndexAsDeleted success", mlog.Int64("collectionID", collID), mlog.Int64s("indexIDs", indexIDs))
	return nil
}

func (m *IndexMeta) IsUnIndexedSegment(collectionID UniqueID, segID UniqueID) bool {
	classify := m.indexClassifier(collectionID)
	records, _ := m.SegmentIndexes.Get(segID)
	for _, index := range m.GetIndexesForCollection(collectionID, "") {
		if classify(index) == indexLogicalOnlyJSONFlat {
			continue
		}
		if records == nil {
			return true
		}
		if record, ok := records.Get(index.IndexID); !ok || record.IsDeleted {
			return true
		}
	}
	return false
}

func (m *IndexMeta) GetSegmentsIndexes(collectionID UniqueID, segIDs []UniqueID) map[int64]map[UniqueID]*model.SegmentIndex {
	classify := m.indexClassifier(collectionID)
	m.fieldIndexLock.RLock()
	defer m.fieldIndexLock.RUnlock()
	segmentsIndexes := make(map[int64]map[UniqueID]*model.SegmentIndex)
	for _, segmentID := range segIDs {
		segmentsIndexes[segmentID] = m.getSegmentIndexes(collectionID, segmentID, classify)
	}
	return segmentsIndexes
}

func (m *IndexMeta) GetSegmentIndexes(collectionID UniqueID, segID UniqueID) map[UniqueID]*model.SegmentIndex {
	m.fieldIndexLock.RLock()
	defer m.fieldIndexLock.RUnlock()
	return m.getSegmentIndexes(collectionID, segID, m.indexClassifier(collectionID))
}

// GetAllSegmentIndexes returns a deep-clone of every SegmentIndex recorded
// for segID, including deleted tasks and records whose parent field index has
// been deleted. GC needs their file keys until cleanup completes.
//
// It only reads the self-synchronized segmentIndexes map and does not acquire
// fieldIndexLock or consult field-index definitions.
func (m *IndexMeta) GetAllSegmentIndexes(segID UniqueID) []*model.SegmentIndex {
	if m.SegmentIndexes == nil {
		return nil
	}
	segIndexInfos, ok := m.SegmentIndexes.Get(segID)
	if !ok || segIndexInfos.Len() == 0 {
		return nil
	}

	segIndexes := segIndexInfos.Values()
	ret := make([]*model.SegmentIndex, 0, len(segIndexes))
	for _, segIdx := range segIndexes {
		ret = append(ret, model.CloneSegmentIndex(segIdx))
	}
	return ret
}

// Note: thread-unsafe, don't call it outside indexMeta
func (m *IndexMeta) getSegmentIndexes(collectionID UniqueID, segID UniqueID, classify func(*model.Index) indexKind) map[UniqueID]*model.SegmentIndex {
	ret := make(map[UniqueID]*model.SegmentIndex, 0)
	segIndexInfos, ok := m.SegmentIndexes.Get(segID)
	if !ok || segIndexInfos.Len() == 0 {
		return ret
	}

	fieldIndexes, ok := m.Indexes[collectionID]
	if !ok {
		return ret
	}

	for _, segIdx := range segIndexInfos.Values() {
		if index, ok := fieldIndexes[segIdx.IndexID]; ok && !index.IsDeleted && !segIdx.IsDeleted && classify(index) == indexPhysical {
			ret[segIdx.IndexID] = model.CloneSegmentIndex(segIdx)
		}
	}
	return ret
}

func (m *IndexMeta) GetFieldIDByIndexID(collID, indexID UniqueID) UniqueID {
	m.fieldIndexLock.RLock()
	defer m.fieldIndexLock.RUnlock()

	if fieldIndexes, ok := m.Indexes[collID]; ok {
		if index, ok := fieldIndexes[indexID]; ok {
			return index.FieldID
		}
	}
	return 0
}

func (m *IndexMeta) GetIndexNameByID(collID, indexID UniqueID) string {
	m.fieldIndexLock.RLock()
	defer m.fieldIndexLock.RUnlock()

	if fieldIndexes, ok := m.Indexes[collID]; ok {
		if index, ok := fieldIndexes[indexID]; ok {
			return index.IndexName
		}
	}
	return ""
}

func (m *IndexMeta) GetIndexParams(collID, indexID UniqueID) []*commonpb.KeyValuePair {
	m.fieldIndexLock.RLock()
	defer m.fieldIndexLock.RUnlock()

	fieldIndexes, ok := m.Indexes[collID]
	if !ok {
		return nil
	}
	index, ok := fieldIndexes[indexID]
	if !ok {
		return nil
	}
	indexParams := make([]*commonpb.KeyValuePair, 0, len(index.IndexParams))

	for _, param := range index.IndexParams {
		indexParams = append(indexParams, proto.Clone(param).(*commonpb.KeyValuePair))
	}

	return indexParams
}

func (m *IndexMeta) GetTypeParams(collID, indexID UniqueID) []*commonpb.KeyValuePair {
	m.fieldIndexLock.RLock()
	defer m.fieldIndexLock.RUnlock()

	fieldIndexes, ok := m.Indexes[collID]
	if !ok {
		return nil
	}
	index, ok := fieldIndexes[indexID]
	if !ok {
		return nil
	}
	typeParams := make([]*commonpb.KeyValuePair, 0, len(index.TypeParams))

	for _, param := range index.TypeParams {
		typeParams = append(typeParams, proto.Clone(param).(*commonpb.KeyValuePair))
	}

	return typeParams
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

	fieldIndexes, ok := m.Indexes[collID]
	if !ok {
		return false
	}
	if index, ok := fieldIndexes[indexID]; !ok || index.IsDeleted {
		return false
	}

	return true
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
	current, exists := m.SegmentBuildInfo.Get(buildID)
	if !exists {
		return nil
	}
	unlock := m.lockSegmentIndexes(current.SegmentID)
	defer unlock()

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
	if len(segIdx.IndexFileKeys) != 0 {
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
		return merr.WrapErrServiceNotReadyMsg("index field schema is not visible yet")
	}

	actualPathVersion := taskInfo.GetIndexStorePathVersion()
	if err := validateIndexStorePathVersionForFinish(taskInfo.GetBuildID(), segIdx.IndexStorePathVersion, actualPathVersion); err != nil {
		mlog.Warn(m.ctx, "invalid index store path version returned by worker",
			mlog.Int64("buildID", taskInfo.GetBuildID()),
			mlog.String("requested", segIdx.IndexStorePathVersion.String()),
			mlog.String("actual", actualPathVersion.String()),
			mlog.Err(err))
		return err
	}
	if actualPathVersion < segIdx.IndexStorePathVersion {
		mlog.Info(m.ctx, "worker downgraded index store path version",
			mlog.Int64("buildID", taskInfo.GetBuildID()),
			mlog.String("requested", segIdx.IndexStorePathVersion.String()),
			mlog.String("actual", actualPathVersion.String()))
	}

	oldSize := segIdx.IndexSerializedSize

	updateFunc := func(segIdx *model.SegmentIndex) error {
		segIdx.IndexState = taskInfo.GetState()
		segIdx.IndexFileKeys = common.CloneStringList(taskInfo.GetIndexFileKeys())
		segIdx.FailReason = taskInfo.GetFailReason()
		segIdx.IndexSerializedSize = taskInfo.GetSerializedSize()
		segIdx.IndexMemSize = taskInfo.GetMemSize()
		segIdx.CurrentIndexVersion = taskInfo.GetCurrentIndexVersion()
		segIdx.FinishedUTCTime = uint64(time.Now().Unix())
		segIdx.CurrentScalarIndexVersion = taskInfo.GetCurrentScalarIndexVersion()
		segIdx.EncryptionState = taskInfo.GetEncryptionState()
		segIdx.IndexStorePathVersion = actualPathVersion
		return m.alterSegmentIndexes([]*model.SegmentIndex{segIdx})
	}

	if err := m.updateSegIndexMeta(segIdx, updateFunc); err != nil {
		return err
	}

	mlog.Info(m.ctx, "finish index task success", mlog.Int64("buildID", taskInfo.GetBuildID()),
		mlog.String("state", taskInfo.GetState().String()), mlog.String("fail reason", taskInfo.GetFailReason()),
		mlog.Int32("current_index_version", taskInfo.GetCurrentIndexVersion()),
	)

	// gauge Add must be serialized vs MarkIndexAsDeleted.
	newSize := taskInfo.GetSerializedSize()
	m.fieldIndexLock.RLock()
	m.addStoredIndexSizeMetric(segIdx.CollectionID, segIdx.IndexID,
		float64(newSize)-float64(oldSize))
	m.fieldIndexLock.RUnlock()

	metrics.FlushedSegmentFileNum.WithLabelValues(metrics.IndexFileLabel).Observe(float64(len(taskInfo.GetIndexFileKeys())))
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

// PublishColumnReplacement keeps matching build records stable until the
// caller saves their removals and the new manifest pointer in one transaction.
// A build admitted afterwards will read the replacement manifest.
func (m *IndexMeta) PublishColumnReplacement(segmentID int64, fields map[int64]struct{}, publish func([]metastore.UpdateAction, func()) error) error {
	unlock := m.lockSegmentIndexes(segmentID)
	defer unlock()

	var builds []int64
	for _, si := range m.GetAllSegmentIndexes(segmentID) {
		fieldID := m.GetFieldIDByIndexID(si.CollectionID, si.IndexID)
		if _, replaced := fields[fieldID]; replaced && !si.IsDeleted {
			builds = append(builds, si.BuildID)
		}
	}
	slices.Sort(builds)
	var records []*model.SegmentIndex
	var actions []metastore.UpdateAction
	for _, id := range builds {
		m.KeyLock.Lock(id)
		defer m.KeyLock.Unlock(id)
		si, exists := m.SegmentBuildInfo.Get(id)
		if exists && !si.IsDeleted {
			records = append(records, si)
			actions = append(actions, metastore.DropSegmentIndex(si))
		}
	}
	// Hold the read lock through the gauge changes to serialize with DropIndex.
	m.fieldIndexLock.RLock()
	defer m.fieldIndexLock.RUnlock()
	return publish(actions, func() {
		for _, si := range records {
			m.removeSegmentIndexFromMemory(si)
		}
	})
}

func (m *IndexMeta) RemoveSegmentIndex(ctx context.Context, buildID UniqueID) error {
	current, exists := m.SegmentBuildInfo.Get(buildID)
	if !exists {
		return nil
	}
	unlock := m.lockSegmentIndexes(current.SegmentID)
	defer unlock()

	m.KeyLock.Lock(buildID)
	defer m.KeyLock.Unlock(buildID)

	segIdx, ok := m.SegmentBuildInfo.Get(buildID)
	if !ok {
		return nil
	}

	return m.removeSegmentIndex(ctx, segIdx)
}

// removeSegmentIndex requires the caller to hold the segment membership and build locks.
func (m *IndexMeta) removeSegmentIndex(ctx context.Context, segIdx *model.SegmentIndex) error {
	buildID := segIdx.BuildID

	err := m.Catalog.DropSegmentIndex(ctx, segIdx.CollectionID, segIdx.PartitionID, segIdx.SegmentID, buildID)
	if err != nil {
		return err
	}

	// Reclaim size only when the index is still alive (segment-drop case);
	// MarkIndexAsDeleted already subtracted otherwise.
	m.fieldIndexLock.RLock()
	defer m.fieldIndexLock.RUnlock()
	m.removeSegmentIndexFromMemory(segIdx)

	return nil
}

// Caller holds the segment membership lock, build lock and field index read lock.
func (m *IndexMeta) removeSegmentIndexFromMemory(si *model.SegmentIndex) {
	m.addStoredIndexSizeMetric(si.CollectionID, si.IndexID, -float64(si.IndexSerializedSize))
	if indexes, ok := m.SegmentIndexes.Get(si.SegmentID); ok {
		if current, ok := indexes.Get(si.IndexID); ok && current.BuildID == si.BuildID {
			indexes.Remove(si.IndexID)
			if indexes.Len() == 0 {
				m.SegmentIndexes.Remove(si.SegmentID)
			}
		}
	}
	m.SegmentBuildInfo.Remove(si.BuildID)
}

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
	m.fieldIndexLock.Lock()
	defer m.fieldIndexLock.Unlock()
	mlog.Info(ctx, "IndexCoord meta table remove index", mlog.Int64("collectionID", collID), mlog.Int64("indexID", indexID))
	err := m.Catalog.DropIndex(ctx, collID, indexID)
	if err != nil {
		mlog.Info(ctx, "IndexCoord meta table remove index fail", mlog.Int64("collectionID", collID),
			mlog.Int64("indexID", indexID), mlog.Err(err))
		return err
	}

	if idx := m.Indexes[collID][indexID]; idx != nil && !idx.IsDeleted {
		delete(m.definitionVersions, collID)
	}
	delete(m.Indexes[collID], indexID)
	if len(m.Indexes[collID]) == 0 {
		delete(m.Indexes, collID)
		metrics.IndexTaskNum.Delete(prometheus.Labels{"collection_id": strconv.FormatInt(collID, 10), "index_task_status": metrics.UnissuedIndexTaskLabel})
		metrics.IndexTaskNum.Delete(prometheus.Labels{"collection_id": strconv.FormatInt(collID, 10), "index_task_status": metrics.InProgressIndexTaskLabel})
		metrics.IndexTaskNum.Delete(prometheus.Labels{"collection_id": strconv.FormatInt(collID, 10), "index_task_status": metrics.FinishedIndexTaskLabel})
		metrics.IndexTaskNum.Delete(prometheus.Labels{"collection_id": strconv.FormatInt(collID, 10), "index_task_status": metrics.FailedIndexTaskLabel})
	}
	mlog.Info(ctx, "IndexCoord meta table remove index success", mlog.Int64("collectionID", collID), mlog.Int64("indexID", indexID))
	return nil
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
		segIndexInfos, ok := m.SegmentIndexes.Get(segID)
		if !ok || segIndexInfos.Len() == 0 {
			// Leave the entry out rather than storing an empty map. Both
			// callers read it as `states[indexID]`, which behaves identically
			// on a missing key and on an empty map - and a caller that scans
			// every flushed segment of a large collection on a timer would
			// otherwise allocate one map per segment per pass.
			continue
		}
		ret[segID] = make(map[int64]*indexpb.SegmentIndexState)

		for _, segIdx := range segIndexInfos.Values() {
			if index, ok := fieldIndexes[segIdx.IndexID]; ok && !index.IsDeleted && !segIdx.IsDeleted && classify(index) == indexPhysical {
				indexVersion := segIdx.CurrentIndexVersion
				if indexparamcheck.IsScalarIndexType(segIdx.IndexType) {
					indexVersion = segIdx.CurrentScalarIndexVersion
				}
				ret[segID][segIdx.IndexID] = &indexpb.SegmentIndexState{
					SegmentID:    segID,
					State:        segIdx.IndexState,
					FailReason:   segIdx.FailReason,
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
		records, _ := m.SegmentIndexes.Get(segmentID)
		for _, index := range required {
			if records != nil {
				if record, ok := records.Get(index.IndexID); ok && !record.IsDeleted && record.IndexState == commonpb.IndexState_Finished {
					continue
				}
			}
			unindexed = append(unindexed, segmentID)
			break
		}
	}
	return unindexed
}

func (m *IndexMeta) AllDenseWithDiskIndex(collectionID int64, schema *schemapb.CollectionSchema) bool {
	m.fieldIndexLock.RLock()
	indexes := m.Indexes[collectionID]
	fieldIndexTypes := make(map[int64]indexparamcheck.IndexType, len(indexes))
	for _, index := range indexes {
		if !index.IsDeleted {
			fieldIndexTypes[index.FieldID] = meta.GetIndexType(index.IndexParams)
		}
	}
	m.fieldIndexLock.RUnlock()

	for _, field := range typeutil.GetVectorFieldSchemas(schema) {
		if typeutil.IsSparseFloatVectorType(field.GetDataType()) {
			continue
		}
		indexType, ok := fieldIndexTypes[field.GetFieldID()]
		if !ok || !vecindexmgr.GetVecIndexMgrInstance().IsDiskVecIndex(indexType) {
			return false
		}
	}
	return true
}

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
	classify := m.indexClassifier(collectionID)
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
	segIndexInfos, ok := m.SegmentIndexes.Get(segmentID)
	if !ok || segIndexInfos.Len() == 0 {
		return false, []*metricsinfo.IndexedField{}
	}

	isIndexed := true
	var segmentIndexes []*metricsinfo.IndexedField
	for _, index := range fieldIndexes {
		if !index.IsDeleted && classify(index) == indexUnknown {
			isIndexed = false
			continue
		}
		if si, ok := segIndexInfos.Get(index.IndexID); !index.IsDeleted && classify(index) == indexPhysical {
			buildID := int64(-1)
			serializedSize := int64(0)
			if !ok || si == nil {
				// the segment should be unindexed status if the segment index is not found within field indexes
				isIndexed = false
			} else {
				buildID = si.BuildID
				serializedSize = int64(si.IndexSerializedSize)
			}

			segmentIndexes = append(segmentIndexes, &metricsinfo.IndexedField{
				IndexFieldID: index.FieldID,
				IndexID:      index.IndexID,
				BuildID:      buildID,
				IndexSize:    serializedSize,
			})
		}
	}
	return isIndexed, segmentIndexes
}

func (m *IndexMeta) UpdateSegmentIndex(segIdx *model.SegmentIndex) { m.updateSegmentIndex(segIdx) }

var _ meta.SegmentIndexCatalog = (*IndexMeta)(nil)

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

package meta

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	prometheustestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"golang.org/x/exp/slices"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/broker"
	dataviewpkg "github.com/milvus-io/milvus/internal/dataview"
	mockkv "github.com/milvus-io/milvus/internal/kv/mocks"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	mocks2 "github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	kvfactory "github.com/milvus-io/milvus/internal/util/dependency/kv"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/metricsinfo"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/testutils"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

func TestMeta_Basic(t *testing.T) {
	const collID = UniqueID(0)
	const partID0 = UniqueID(100)
	const partID1 = UniqueID(101)
	const channelName = "c1"

	// mockAllocator := newMockAllocator(t)
	meta, err := NewMemoryMeta(t)
	assert.NoError(t, err)

	testSchema := NewTestSchema()

	collInfo := &CollectionInfo{
		ID:             collID,
		Schema:         testSchema,
		Partitions:     []UniqueID{partID0, partID1},
		StartPositions: []*commonpb.KeyDataPair{},
		DatabaseName:   util.DefaultDBName,
	}
	collInfoWoPartition := &CollectionInfo{
		ID:         collID,
		Schema:     testSchema,
		Partitions: []UniqueID{},
	}

	count := atomic.Int64{}
	AllocID := func() int64 {
		return count.Add(1)
	}

	t.Run("Test Segment", func(t *testing.T) {
		meta.AddCollection(collInfoWoPartition)
		// create seg0 for partition0, seg0/seg1 for partition1
		segID0_0 := AllocID()
		segInfo0_0 := BuildSegment(collID, partID0, segID0_0, channelName)
		segID1_0 := AllocID()
		segInfo1_0 := BuildSegment(collID, partID1, segID1_0, channelName)
		segID1_1 := AllocID()
		segInfo1_1 := BuildSegment(collID, partID1, segID1_1, channelName)

		// check AddSegment
		err = meta.AddSegment(context.TODO(), segInfo0_0)
		assert.NoError(t, err)
		err = meta.AddSegment(context.TODO(), segInfo1_0)
		assert.NoError(t, err)
		err = meta.AddSegment(context.TODO(), segInfo1_1)
		assert.NoError(t, err)

		// check GetSegment
		info0_0 := meta.GetHealthySegment(context.TODO(), segID0_0)
		assert.NotNil(t, info0_0)
		assert.True(t, proto.Equal(info0_0, segInfo0_0))
		info1_0 := meta.GetHealthySegment(context.TODO(), segID1_0)
		assert.NotNil(t, info1_0)
		assert.True(t, proto.Equal(info1_0, segInfo1_0))

		// check GetSegmentsOfCollection
		segIDs := meta.GetSegmentsIDOfCollection(context.TODO(), collID)
		assert.EqualValues(t, 3, len(segIDs))
		assert.Contains(t, segIDs, segID0_0)
		assert.Contains(t, segIDs, segID1_0)
		assert.Contains(t, segIDs, segID1_1)

		// check GetSegmentsOfPartition
		segIDs = meta.GetSegmentsIDOfPartition(context.TODO(), collID, partID0)
		assert.EqualValues(t, 1, len(segIDs))
		assert.Contains(t, segIDs, segID0_0)
		segIDs = meta.GetSegmentsIDOfPartition(context.TODO(), collID, partID1)
		assert.EqualValues(t, 2, len(segIDs))
		assert.Contains(t, segIDs, segID1_0)
		assert.Contains(t, segIDs, segID1_1)

		// check DropSegment
		err = meta.DropSegment(context.TODO(), segID1_0)
		assert.NoError(t, err)
		segIDs = meta.GetSegmentsIDOfPartition(context.TODO(), collID, partID1)
		assert.EqualValues(t, 1, len(segIDs))
		assert.Contains(t, segIDs, segID1_1)

		err = meta.SetState(context.TODO(), segID0_0, commonpb.SegmentState_Sealed)
		assert.NoError(t, err)
		err = meta.SetState(context.TODO(), segID0_0, commonpb.SegmentState_Flushed)
		assert.NoError(t, err)

		info0_0 = meta.GetHealthySegment(context.TODO(), segID0_0)
		assert.NotNil(t, info0_0)
		assert.EqualValues(t, commonpb.SegmentState_Flushed, info0_0.State)
	})

	t.Run("Test segment with kv fails", func(t *testing.T) {
		// inject error for every write
		metakv := mockkv.NewMetaKv(t)
		metakv.EXPECT().MaxTxnOps().Return(128).Maybe()
		metakv.EXPECT().MultiSaveAndRemove(mock.Anything, mock.Anything, mock.Anything).Return(errors.New("failed")).Maybe()
		metakv.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
		metakv.EXPECT().LoadWithPrefix(mock.Anything, mock.Anything).Return(nil, nil, nil).Maybe()
		catalog := datacoord.NewCatalog(metakv, "")
		broker := broker.NewMockBroker(t)
		meta, err := NewMeta(context.TODO(), catalog, nil, metacache.NewMetaStore(catalog), broker, NoDomainMetas)
		assert.NoError(t, err)

		err = meta.AddSegment(context.TODO(), NewSegmentInfo(&datapb.SegmentInfo{}))
		assert.Error(t, err)

		// saves succeed; the binlog-subtree removal of a drop fails
		metakv2 := mockkv.NewMetaKv(t)
		metakv2.EXPECT().MaxTxnOps().Return(128).Maybe()
		metakv2.EXPECT().MultiSaveAndRemove(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
		metakv2.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
		metakv2.EXPECT().LoadWithPrefix(mock.Anything, mock.Anything).Return(nil, nil, nil).Maybe()
		metakv2.EXPECT().MultiSaveAndRemoveWithPrefix(mock.Anything, mock.Anything, mock.Anything).Return(errors.New("failed"))
		catalog = datacoord.NewCatalog(metakv2, "")
		meta, err = NewMeta(context.TODO(), catalog, nil, metacache.NewMetaStore(catalog), broker, NoDomainMetas)
		assert.NoError(t, err)
		// nil, since no segment yet
		err = meta.DropSegment(context.TODO(), 0)
		assert.NoError(t, err)
		// nil, since Save error not injected
		err = meta.AddSegment(context.TODO(), NewSegmentInfo(&datapb.SegmentInfo{}))
		assert.NoError(t, err)
		// error injected
		err = meta.DropSegment(context.TODO(), 0)
		assert.Error(t, err)

		catalog = datacoord.NewCatalog(metakv, "")
		meta, err = NewMeta(context.TODO(), catalog, nil, metacache.NewMetaStore(catalog), broker, NoDomainMetas)
		assert.NoError(t, err)
		assert.NotNil(t, meta)
	})

	t.Run("Test GetCount", func(t *testing.T) {
		const rowCount0 = 100
		const rowCount1 = 300

		// no segment
		nums := meta.GetNumRowsOfCollection(context.Background(), collID)
		assert.EqualValues(t, 0, nums)

		// add seg1 with 100 rows
		segID0 := AllocID()
		segInfo0 := BuildSegment(collID, partID0, segID0, channelName)
		segInfo0.NumOfRows = rowCount0
		err = meta.AddSegment(context.TODO(), segInfo0)
		assert.NoError(t, err)

		// add seg2 with 300 rows
		segID1 := AllocID()
		segInfo1 := BuildSegment(collID, partID0, segID1, channelName)
		segInfo1.NumOfRows = rowCount1
		err = meta.AddSegment(context.TODO(), segInfo1)
		assert.NoError(t, err)

		// check partition/collection statistics
		nums = meta.GetNumRowsOfPartition(context.TODO(), collID, partID0)
		assert.EqualValues(t, (rowCount0 + rowCount1), nums)
		nums = meta.GetNumRowsOfCollection(context.Background(), collID)
		assert.EqualValues(t, (rowCount0 + rowCount1), nums)
	})

	t.Run("Test GetSegmentsChanPart", func(t *testing.T) {
		result := GetSegmentsChanPart(meta, collID, SegmentFilterFunc(func(segment *SegmentInfo) bool { return true }))
		assert.Equal(t, 2, len(result))
		for _, entry := range result {
			assert.Equal(t, "c1", entry.ChannelName)
			if entry.PartitionID == UniqueID(100) {
				assert.Equal(t, 3, len(entry.Segments))
			}
			if entry.PartitionID == UniqueID(101) {
				assert.Equal(t, 1, len(entry.Segments))
			}
		}
		result = GetSegmentsChanPart(meta, 10)
		assert.Equal(t, 0, len(result))
	})

	t.Run("GetCollection", func(t *testing.T) {
		// collection does not exist
		ret := meta.GetCollection(-1)
		assert.Nil(t, ret)

		// AddCollection stores the pointer and GetCollection hands it back, so
		// comparing the argument against the result would compare an object
		// with itself and pass whatever the store did. Assert against
		// independently-built expectations instead.
		collInfo.Properties = []*commonpb.KeyValuePair{
			{Key: common.CollectionTTLConfigKey, Value: "3600"},
		}
		meta.AddCollection(collInfo)
		ret = meta.GetCollection(collInfo.ID)
		require.NotNil(t, ret)
		assert.Equal(t, collInfo.ID, ret.ID)
		ttl, ok := common.GetStringValue(ret.Properties, common.CollectionTTLConfigKey)
		assert.True(t, ok)
		assert.Equal(t, "3600", ttl)
		assert.Empty(t, ret.StartPositions)

		// A re-add must replace the entry wholesale, not merge into it.
		collInfo.StartPositions = []*commonpb.KeyDataPair{
			{
				Key:  "k",
				Data: []byte("v"),
			},
		}
		meta.AddCollection(collInfo)
		ret = meta.GetCollection(collInfo.ID)
		require.NotNil(t, ret)
		require.Len(t, ret.StartPositions, 1)
		assert.Equal(t, "k", ret.StartPositions[0].GetKey())
		assert.Equal(t, []byte("v"), ret.StartPositions[0].GetData())
	})

	t.Run("Test GetCollectionBinlogSize", func(t *testing.T) {
		const size0 = 1024
		const size1 = 2048

		// add seg0 with size0
		segID0 := AllocID()
		segInfo0 := BuildSegment(collID, partID0, segID0, channelName)
		segInfo0.Stats = &datapb.Statistics{InsertBinlogSize: size0}
		err = meta.AddSegment(context.TODO(), segInfo0)
		assert.NoError(t, err)

		// add seg1 with size1
		segID1 := AllocID()
		segInfo1 := BuildSegment(collID, partID0, segID1, channelName)
		segInfo1.Stats = &datapb.Statistics{InsertBinlogSize: size1}
		err = meta.AddSegment(context.TODO(), segInfo1)
		assert.NoError(t, err)

		// check TotalBinlogSize
		quotaInfo := meta.GetQuotaInfo()
		assert.Len(t, quotaInfo.CollectionBinlogSize, 1)
		assert.Equal(t, int64(size0+size1), quotaInfo.CollectionBinlogSize[collID])
		assert.Equal(t, int64(size0+size1), quotaInfo.TotalBinlogSize)

		meta.AddCollection(collInfo)
		quotaInfo = meta.GetQuotaInfo()
		assert.Len(t, quotaInfo.CollectionBinlogSize, 1)
		assert.Equal(t, int64(size0+size1), quotaInfo.CollectionBinlogSize[collID])
		assert.Equal(t, int64(size0+size1), quotaInfo.TotalBinlogSize)
	})
}

func TestGetQuotaInfoCollectionMetrics(t *testing.T) {
	const (
		flushed = "Flushed"
		growing = "Growing"
	)
	// Every healthy, non-importing segment counts towards the returned quota
	// info, whether or not its collection is known.
	expectedInfo := &metricsinfo.DataCoordQuotaMetrics{
		TotalBinlogSize:      2140,
		CollectionBinlogSize: map[int64]int64{1: 330, 2: 400, 3: 560, 4: 700, 5: 150},
		PartitionsBinlogSize: map[int64]map[int64]int64{
			1: {10: 130, 11: 200},
			2: {20: 400},
			3: {30: 560},
			4: {40: 700},
			5: {50: 150},
		},
		CollectionL0RowCount: map[int64]int64{1: 14, 3: 6, 4: 7},
	}
	cases := []struct {
		mode string
		// Expected series keyed by label values in declaration order.
		storedBinlogSize map[string]float64
		binlogFileCount  map[string]float64
		storedRows       map[string]float64
		l0DeleteEntries  map[string]float64
		l0UpdateEntries  map[string]float64
		l0DeltalogFiles  map[string]float64
	}{
		{
			mode: metrics.CollectionLevelMetricsModeFull,
			storedBinlogSize: map[string]float64{
				"db-a|1|" + flushed: 130,
				"db-a|1|" + growing: 200,
				"db-a|2|" + flushed: 400,
				"db-b|3|" + growing: 500,
				"db-b|3|" + flushed: 60,
				"db-c|5|" + growing: 150,
			},
			binlogFileCount: map[string]float64{"1": 6, "2": 4, "3": 10, "5": 3},
			storedRows: map[string]float64{
				"db-a|1|coll-1|" + flushed: 10,
				"db-a|1|coll-1|" + growing: 20,
				"db-a|2|coll-2|" + flushed: 40,
				"db-b|3|coll-3|" + growing: 50,
				"db-b|3|coll-3|" + flushed: 0,
				"db-c|5|coll-5|" + growing: 15,
			},
			l0DeleteEntries: map[string]float64{"db-a|1": 3, "db-b|3": 6},
			l0UpdateEntries: map[string]float64{"db-a|1": 11},
			l0DeltalogFiles: map[string]float64{"db-a|1": 2, "db-a|2": 0, "db-b|3": 4, "db-c|5": 0},
		},
		{
			mode: metrics.CollectionLevelMetricsModeAggregate,
			storedBinlogSize: map[string]float64{
				"db-a|all|" + flushed: 530,
				"db-a|all|" + growing: 200,
				"db-b|all|" + growing: 500,
				"db-b|all|" + flushed: 60,
				"db-c|all|" + growing: 150,
			},
			binlogFileCount: map[string]float64{"all": 23},
			storedRows: map[string]float64{
				"db-a|all|all|" + flushed: 50,
				"db-a|all|all|" + growing: 20,
				"db-b|all|all|" + growing: 50,
				"db-b|all|all|" + flushed: 0,
				"db-c|all|all|" + growing: 15,
			},
			l0DeleteEntries: map[string]float64{"db-a|all": 3, "db-b|all": 6},
			l0UpdateEntries: map[string]float64{"db-a|all": 11},
			l0DeltalogFiles: map[string]float64{"db-a|all": 2, "db-b|all": 4},
		},
	}
	for _, tc := range cases {
		t.Run(tc.mode, func(t *testing.T) {
			previousMode := metrics.CollectionLevelMetricsMode()
			metrics.SetCollectionLevelMetricsMode(tc.mode)
			t.Cleanup(func() {
				metrics.SetCollectionLevelMetricsMode(previousMode)
				metrics.DataCoordStoredBinlogSize.Reset()
				metrics.DataCoordSegmentBinLogFileCount.Reset()
				metrics.DataCoordNumStoredRows.Reset()
				metrics.DataCoordL0DeleteEntriesNum.Reset()
				metrics.DataCoordL0UpdateEntriesNum.Reset()
				// Prune the deltalog series this run published.
				reportDeltalogMetrics(nil)
				metrics.DataCoordL0DeltalogFileNum.Reset()
			})

			meta, err := NewMemoryMeta(t)
			require.NoError(t, err)
			for _, coll := range []struct {
				id     int64
				dbName string
			}{{1, "db-a"}, {2, "db-a"}, {3, "db-b"}, {5, "db-c"}} {
				meta.AddCollection(&CollectionInfo{
					ID:           coll.id,
					DatabaseName: coll.dbName,
					Schema:       &schemapb.CollectionSchema{Name: fmt.Sprintf("coll-%d", coll.id)},
				})
			}
			for _, seg := range []struct {
				id, collectionID, partitionID int64
				state                         commonpb.SegmentState
				level                         datapb.SegmentLevel
				rows, size, binlogs, deletes  int64
				updates, deltalogs            int64
				importing                     bool
			}{
				{id: 1, collectionID: 1, partitionID: 10, state: commonpb.SegmentState_Flushed, level: datapb.SegmentLevel_L1, rows: 10, size: 100, binlogs: 1},
				{id: 2, collectionID: 1, partitionID: 11, state: commonpb.SegmentState_Growing, level: datapb.SegmentLevel_L1, rows: 20, size: 200, binlogs: 2},
				{id: 3, collectionID: 1, partitionID: 10, state: commonpb.SegmentState_Flushed, level: datapb.SegmentLevel_L0, size: 30, binlogs: 1, deletes: 3, updates: 11, deltalogs: 2},
				{id: 4, collectionID: 2, partitionID: 20, state: commonpb.SegmentState_Flushed, level: datapb.SegmentLevel_L1, rows: 40, size: 400, binlogs: 4},
				{id: 5, collectionID: 3, partitionID: 30, state: commonpb.SegmentState_Growing, level: datapb.SegmentLevel_L1, rows: 50, size: 500, binlogs: 5},
				{id: 6, collectionID: 3, partitionID: 30, state: commonpb.SegmentState_Flushed, level: datapb.SegmentLevel_L0, size: 60, binlogs: 1, deletes: 6, deltalogs: 4},
				// db-c has no L0 segment, so it has no L0 delete entry series.
				{id: 10, collectionID: 5, partitionID: 50, state: commonpb.SegmentState_Growing, level: datapb.SegmentLevel_L1, rows: 15, size: 150, binlogs: 3},
				// Collection 4 is not in meta, so no collection or database series counts it.
				{id: 7, collectionID: 4, partitionID: 40, state: commonpb.SegmentState_Flushed, level: datapb.SegmentLevel_L0, rows: 70, size: 700, binlogs: 7, deletes: 7, deltalogs: 5},
				// Dropped and importing segments count nowhere.
				{id: 8, collectionID: 1, partitionID: 10, state: commonpb.SegmentState_Dropped, level: datapb.SegmentLevel_L1, rows: 80, size: 800, binlogs: 8},
				{id: 9, collectionID: 2, partitionID: 20, state: commonpb.SegmentState_Flushed, level: datapb.SegmentLevel_L1, rows: 90, size: 900, binlogs: 9, importing: true},
			} {
				segment := BuildSegment(seg.collectionID, seg.partitionID, seg.id, "channel")
				segment.State = seg.state
				segment.Level = seg.level
				segment.NumOfRows = seg.rows
				segment.IsImporting = seg.importing
				segment.Stats = &datapb.Statistics{
					InsertBinlogSize:  seg.size,
					InsertBinlogCount: seg.binlogs,
					DeleteNumRows:     seg.deletes,
					UpdateNumRows:     seg.updates,
					DeltaBinlogCount:  seg.deltalogs,
				}
				require.NoError(t, meta.AddSegment(context.Background(), segment))
			}
			// Series of a dropped collection left by an earlier refresh.
			metrics.DataCoordStoredBinlogSize.WithLabelValues("db-x", "99", flushed).Set(1)
			metrics.DataCoordSegmentBinLogFileCount.WithLabelValues("99").Set(1)
			metrics.DataCoordNumStoredRows.WithLabelValues("db-x", "99", "coll-99", flushed).Set(1)
			metrics.DataCoordL0DeleteEntriesNum.WithLabelValues("db-x", "99").Set(1)
			metrics.DataCoordL0UpdateEntriesNum.WithLabelValues("db-x", "99").Set(1)

			assert.Equal(t, expectedInfo, meta.GetQuotaInfo())
			assert.Equal(t, tc.storedBinlogSize, testutils.GaugeSeries(t, metrics.DataCoordStoredBinlogSize,
				"db_name", "collection_id", "segment_state"))
			assert.Equal(t, tc.binlogFileCount, testutils.GaugeSeries(t, metrics.DataCoordSegmentBinLogFileCount,
				"collection_id"))
			assert.Equal(t, tc.storedRows, testutils.GaugeSeries(t, metrics.DataCoordNumStoredRows,
				"db_name", "collection_id", "collection_name", "segment_state"))
			assert.Equal(t, tc.l0DeleteEntries, testutils.GaugeSeries(t, metrics.DataCoordL0DeleteEntriesNum,
				"db_name", "collection_id"))
			assert.Equal(t, tc.l0UpdateEntries, testutils.GaugeSeries(t, metrics.DataCoordL0UpdateEntriesNum,
				"db_name", "collection_id"))
			assert.Equal(t, tc.l0DeltalogFiles, testutils.GaugeSeries(t, metrics.DataCoordL0DeltalogFileNum,
				"db_name", "collection_id"))
		})
	}
}

func TestGetUnFlushedSegments(t *testing.T) {
	meta, err := NewMemoryMeta(t)
	assert.NoError(t, err)
	s1 := &datapb.SegmentInfo{
		ID:           0,
		CollectionID: 0,
		PartitionID:  0,
		State:        commonpb.SegmentState_Growing,
	}
	err = meta.AddSegment(context.TODO(), NewSegmentInfo(s1))
	assert.NoError(t, err)
	s2 := &datapb.SegmentInfo{
		ID:           1,
		CollectionID: 0,
		PartitionID:  0,
		State:        commonpb.SegmentState_Flushed,
	}
	err = meta.AddSegment(context.TODO(), NewSegmentInfo(s2))
	assert.NoError(t, err)

	segments := meta.GetUnFlushedSegments()
	assert.NoError(t, err)

	assert.EqualValues(t, 1, len(segments))
	assert.EqualValues(t, 0, segments[0].ID)
	assert.NotEqualValues(t, commonpb.SegmentState_Flushed, segments[0].State)
}

func TestAlterSegmentsWithRecovery(t *testing.T) {
	rootPath := "AlterSegmentsWithRecovery-" + funcutil.RandomString(10)
	meta, _ := newMetaWithEtcd(t, rootPath)
	etcdCli, _ := kvfactory.GetEtcdAndPath()

	collectionID := int64(1)
	partitionID := int64(1)
	segmentID := int64(1)
	fieldID := int64(1)
	segment1 := NewSegmentInfo(&datapb.SegmentInfo{
		CollectionID:  collectionID,
		PartitionID:   partitionID,
		ID:            segmentID,
		State:         commonpb.SegmentState_Growing,
		Binlogs:       []*datapb.FieldBinlog{GetFieldBinlogIDs(1, 10, 333)},
		Statslogs:     []*datapb.FieldBinlog{GetFieldBinlogIDs(1, 334)},
		Deltalogs:     []*datapb.FieldBinlog{GetFieldBinlogIDs(1, 100)},
		Bm25Statslogs: []*datapb.FieldBinlog{GetFieldBinlogIDs(1, 20)},
	})
	err := meta.AddSegment(context.TODO(), segment1)
	require.NoError(t, err)

	segmentPath := fmt.Sprintf("%s/%s/%d/%d/%d", rootPath, datacoord.SegmentPrefix, collectionID, partitionID, segmentID)
	binlogsPath := fmt.Sprintf("%s/%s/%d/%d/%d/%d", rootPath, metastore.InsertBinlogType.Root(), collectionID, partitionID, segmentID, fieldID)
	statslogsPath := fmt.Sprintf("%s/%s/%d/%d/%d/%d", rootPath, metastore.StatsBinlogType.Root(), collectionID, partitionID, segmentID, fieldID)
	deltalogsPath := fmt.Sprintf("%s/%s/%d/%d/%d/%d", rootPath, metastore.DeltaBinlogType.Root(), collectionID, partitionID, segmentID, fieldID)
	bm25StatslogsPath := fmt.Sprintf("%s/%s/%d/%d/%d/%d", rootPath, metastore.BM25BinlogType.Root(), collectionID, partitionID, segmentID, fieldID)

	checkVersion := func(sVersion int64, bVersion int64, stVersion int64, dVersion int64, bm25Version int64) {
		kv, err := etcdCli.Get(context.TODO(), segmentPath)
		require.NoError(t, err)
		require.Equal(t, kv.Kvs[0].Version, sVersion)
		kv, err = etcdCli.Get(context.TODO(), binlogsPath)
		require.NoError(t, err)
		require.Equal(t, kv.Kvs[0].Version, bVersion)
		kv, err = etcdCli.Get(context.TODO(), statslogsPath)
		require.NoError(t, err)
		require.Equal(t, kv.Kvs[0].Version, stVersion)
		kv, err = etcdCli.Get(context.TODO(), deltalogsPath)
		require.NoError(t, err)
		require.Equal(t, kv.Kvs[0].Version, dVersion)
		kv, err = etcdCli.Get(context.TODO(), bm25StatslogsPath)
		require.NoError(t, err)
		require.Equal(t, kv.Kvs[0].Version, bm25Version)
	}
	checkVersion(1, 1, 1, 1, 1)

	err = meta.UpdateSegmentsInfo(context.TODO(), AddBinlogsOperator(1,
		[]*datapb.FieldBinlog{GetFieldBinlogIDs(1, 10, 333)},
		nil,
		nil,
		nil,
	))
	require.NoError(t, err)
	checkVersion(2, 2, 1, 1, 1)

	err = meta.UpdateSegmentsInfo(context.TODO(), AddBinlogsOperator(1,
		nil,
		[]*datapb.FieldBinlog{GetFieldBinlogIDs(1, 10, 333)},
		nil,
		nil,
	))
	require.NoError(t, err)
	checkVersion(3, 2, 2, 1, 1)

	err = meta.UpdateSegmentsInfo(context.TODO(), AddBinlogsOperator(1,
		nil,
		nil,
		[]*datapb.FieldBinlog{GetFieldBinlogIDs(1, 10, 333)},
		nil,
	))
	require.NoError(t, err)
	checkVersion(4, 2, 2, 2, 1)

	err = meta.UpdateSegmentsInfo(context.TODO(), AddBinlogsOperator(1,
		nil,
		nil,
		nil,
		[]*datapb.FieldBinlog{GetFieldBinlogIDs(1, 10, 333)},
	))
	require.NoError(t, err)
	checkVersion(5, 2, 2, 2, 2)

	err = meta.UpdateSegmentsInfo(context.TODO(), AddBinlogsOperator(1,
		[]*datapb.FieldBinlog{GetFieldBinlogIDs(1, 10, 333)},
		[]*datapb.FieldBinlog{GetFieldBinlogIDs(1, 10, 333)},
		[]*datapb.FieldBinlog{GetFieldBinlogIDs(1, 10, 333)},
		[]*datapb.FieldBinlog{GetFieldBinlogIDs(1, 10, 333)},
	))
	require.NoError(t, err)
	checkVersion(6, 3, 3, 3, 3)
}

func TestAddL0DeltalogsAndUpdateManifestOperator(t *testing.T) {
	basePath := "/tmp/milvus/insert_log/1/10/200"
	oldManifest := packed.MarshalManifestPath(basePath, 7)
	newManifest := packed.MarshalManifestPath(basePath, 8)

	meta, err := NewMemoryMeta(t)
	require.NoError(t, err)
	require.NoError(t, meta.AddSegment(context.TODO(), NewSegmentInfo(&datapb.SegmentInfo{
		ID:           200,
		CollectionID: 1,
		PartitionID:  10,
		State:        commonpb.SegmentState_Flushed,
		ManifestPath: oldManifest,
	})))

	deltalogs := []*datapb.FieldBinlog{{
		Binlogs: []*datapb.Binlog{{
			LogID:      9001,
			LogPath:    basePath + "/_delta/9001",
			EntriesNum: 3,
			LogSize:    91,
			MemorySize: 128,
		}},
	}}

	patch := mockL0ManifestSubmissions(
		func(_ context.Context, _ *packed.ManifestIOContext, manifestPath string, storageConfig *indexpb.StorageConfig, deltaLogs []packed.DeltaLogEntry) (string, error) {
			require.Equal(t, oldManifest, manifestPath)
			require.NotNil(t, storageConfig)
			require.Len(t, deltaLogs, 1)
			require.Equal(t, basePath+"/_delta/9001", deltaLogs[0].Path)
			require.EqualValues(t, 3, deltaLogs[0].NumEntries)
			require.EqualValues(t, 91, deltaLogs[0].FileSize)
			require.EqualValues(t, 128, deltaLogs[0].MemorySize)
			return newManifest, nil
		},
	)
	defer patch.UnPatch()

	cache := make(map[int64]string)
	err = meta.UpdateSegmentsInfo(context.TODO(), AddL0DeltalogsAndUpdateManifestOperator(
		200,
		deltalogs,
		&indexpb.StorageConfig{},
		cache,
	))
	require.NoError(t, err)

	updated := meta.GetSegment(context.TODO(), 200)
	require.Equal(t, newManifest, updated.GetManifestPath())
	require.Equal(t, newManifest, cache[int64(200)])
	require.Len(t, updated.GetDeltalogs(), 1)
	require.Len(t, updated.GetDeltalogs()[0].GetBinlogs(), 1)
	require.Empty(t, updated.GetDeltalogs()[0].GetBinlogs()[0].GetLogPath())
	require.EqualValues(t, 9001, updated.GetDeltalogs()[0].GetBinlogs()[0].GetLogID())
	require.EqualValues(t, 3, updated.GetDeltalogs()[0].GetBinlogs()[0].GetEntriesNum())
}

// Regression for the V3 restart undercount: AlterSegments skips persisting
// per-FieldBinlog deltalog KVs for V3, so after a DataCoord restart the
// in-memory Deltalogs array is empty and the cumulative deltas live only in
// the persisted Stats. An L0 delete compaction must accumulate the new batch
// onto that persisted baseline, not recompute from the empty array.
func TestAddL0DeltalogsAccumulatesDeltaStatsAfterRestart(t *testing.T) {
	basePath := "/tmp/milvus/insert_log/1/10/200"
	oldManifest := packed.MarshalManifestPath(basePath, 7)
	newManifest := packed.MarshalManifestPath(basePath, 8)

	meta, err := NewMemoryMeta(t)
	require.NoError(t, err)
	// V3 segment as it looks post-restart: cumulative deltas persisted on
	// Stats, but the Deltalogs array empty (its per-field KVs were never
	// written). NewSegmentInfo keeps the non-nil Stats verbatim.
	require.NoError(t, meta.AddSegment(context.TODO(), NewSegmentInfo(&datapb.SegmentInfo{
		ID:           200,
		CollectionID: 1,
		PartitionID:  10,
		State:        commonpb.SegmentState_Flushed,
		ManifestPath: oldManifest,
		Stats: &datapb.Statistics{
			DeltaBinlogSize:    4096,
			DeleteNumRows:      1000,
			DeltaBinlogCount:   10,
			DeltaTimestampFrom: 100,
			DeltaTimestampTo:   900,
		},
	})))

	deltalogs := []*datapb.FieldBinlog{{
		Binlogs: []*datapb.Binlog{{
			LogID:         9001,
			LogPath:       basePath + "/_delta/9001",
			EntriesNum:    50,
			MemorySize:    256,
			TimestampFrom: 950,
			TimestampTo:   1000,
		}},
	}}

	patch := mockL0ManifestSubmissions(
		func(_ context.Context, _ *packed.ManifestIOContext, manifestPath string, storageConfig *indexpb.StorageConfig, deltaLogs []packed.DeltaLogEntry) (string, error) {
			return newManifest, nil
		},
	)
	defer patch.UnPatch()

	cache := make(map[int64]string)
	err = meta.UpdateSegmentsInfo(context.TODO(), AddL0DeltalogsAndUpdateManifestOperator(
		200,
		deltalogs,
		&indexpb.StorageConfig{},
		cache,
	))
	require.NoError(t, err)

	stats := meta.GetSegment(context.TODO(), 200).GetStats()
	// Baseline + new batch, not the new batch alone.
	require.EqualValues(t, 1050, stats.GetDeleteNumRows())
	require.EqualValues(t, 4096+256, stats.GetDeltaBinlogSize())
	require.EqualValues(t, 11, stats.GetDeltaBinlogCount())
	require.EqualValues(t, 100, stats.GetDeltaTimestampFrom())
	require.EqualValues(t, 1000, stats.GetDeltaTimestampTo())
}

// Regression for the L0 retry double-add: l0CompactionTask re-runs
// saveSegmentMeta when the subsequent meta_saved task-state write fails, so the
// SAME committed manifest and deltalogs re-enter apply. The committedV3Manifests
// cache makes the manifest re-commit idempotent, but the delta Stats
// accumulation must be idempotent too — otherwise for V3 (durable Stats) the
// retry permanently over-counts deletes.
func TestAddL0DeltalogsRetryDoesNotDoubleCountDeltaStats(t *testing.T) {
	basePath := "/tmp/milvus/insert_log/1/10/202"
	oldManifest := packed.MarshalManifestPath(basePath, 7)
	newManifest := packed.MarshalManifestPath(basePath, 8)

	meta, err := NewMemoryMeta(t)
	require.NoError(t, err)
	require.NoError(t, meta.AddSegment(context.TODO(), NewSegmentInfo(&datapb.SegmentInfo{
		ID:           202,
		CollectionID: 1,
		PartitionID:  10,
		State:        commonpb.SegmentState_Flushed,
		ManifestPath: oldManifest,
		Stats: &datapb.Statistics{
			DeltaBinlogSize:  4096,
			DeleteNumRows:    1000,
			DeltaBinlogCount: 10,
		},
	})))

	deltalogs := []*datapb.FieldBinlog{{
		Binlogs: []*datapb.Binlog{{
			LogID:      9001,
			LogPath:    basePath + "/_delta/9001",
			EntriesNum: 50,
			MemorySize: 256,
		}},
	}}

	var commitCalls int
	patch := mockL0ManifestSubmissions(
		func(_ context.Context, _ *packed.ManifestIOContext, manifestPath string, storageConfig *indexpb.StorageConfig, deltaLogs []packed.DeltaLogEntry) (string, error) {
			commitCalls++
			return newManifest, nil
		},
	)
	defer patch.UnPatch()

	// First run: commits manifest, accumulates deltas.
	cache := make(map[int64]string)
	require.NoError(t, meta.UpdateSegmentsInfo(context.TODO(), AddL0DeltalogsAndUpdateManifestOperator(
		202, deltalogs, &indexpb.StorageConfig{}, cache)))

	// Retry with the SAME cache and deltalogs (meta_saved write failed after the
	// first run persisted segment stats).
	require.NoError(t, meta.UpdateSegmentsInfo(context.TODO(), AddL0DeltalogsAndUpdateManifestOperator(
		202, deltalogs, &indexpb.StorageConfig{}, cache)))

	stats := meta.GetSegment(context.TODO(), 202).GetStats()
	require.EqualValues(t, 1050, stats.GetDeleteNumRows(), "deltas must accumulate exactly once across retry")
	require.EqualValues(t, 4096+256, stats.GetDeltaBinlogSize())
	require.EqualValues(t, 11, stats.GetDeltaBinlogCount())
	require.Equal(t, 1, commitCalls, "manifest must be committed only once (cache idempotency)")
	require.Len(t, meta.GetSegment(context.TODO(), 202).GetDeltalogs(), 1, "deltalog array must not duplicate")
}

func TestAddL0DeltalogsAndUpdateManifestOperatorCommitsManifestsConcurrently(t *testing.T) {
	basePath1 := "/tmp/milvus/insert_log/1/10/200"
	basePath2 := "/tmp/milvus/insert_log/1/10/201"
	oldManifest1 := packed.MarshalManifestPath(basePath1, 7)
	oldManifest2 := packed.MarshalManifestPath(basePath2, 11)
	newManifest1 := packed.MarshalManifestPath(basePath1, 8)
	newManifest2 := packed.MarshalManifestPath(basePath2, 12)

	meta, err := NewMemoryMeta(t)
	require.NoError(t, err)
	require.NoError(t, meta.AddSegment(context.TODO(), NewSegmentInfo(&datapb.SegmentInfo{
		ID:           200,
		CollectionID: 1,
		PartitionID:  10,
		State:        commonpb.SegmentState_Flushed,
		ManifestPath: oldManifest1,
	})))
	require.NoError(t, meta.AddSegment(context.TODO(), NewSegmentInfo(&datapb.SegmentInfo{
		ID:           201,
		CollectionID: 1,
		PartitionID:  10,
		State:        commonpb.SegmentState_Flushed,
		ManifestPath: oldManifest2,
	})))

	paramtable.Get().Save(paramtable.Get().DataCoordCfg.ManifestCommitConcurrency.Key, "2")
	defer paramtable.Get().Reset(paramtable.Get().DataCoordCfg.ManifestCommitConcurrency.Key)

	entered := make(chan string, 2)
	release := make(chan struct{})
	patch := mockL0ManifestSubmissions(
		func(_ context.Context, _ *packed.ManifestIOContext, manifestPath string, storageConfig *indexpb.StorageConfig, deltaLogs []packed.DeltaLogEntry) (string, error) {
			entered <- manifestPath
			<-release
			switch manifestPath {
			case oldManifest1:
				return newManifest1, nil
			case oldManifest2:
				return newManifest2, nil
			default:
				require.Failf(t, "unexpected manifest", manifestPath)
				return "", nil
			}
		},
	)
	defer patch.UnPatch()

	errCh := make(chan error, 1)
	go func() {
		errCh <- meta.UpdateSegmentsInfo(context.TODO(),
			AddL0DeltalogsAndUpdateManifestOperator(200, []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogID: 9001, LogPath: basePath1 + "/_delta/9001", EntriesNum: 3}}}}, &indexpb.StorageConfig{}, nil),
			AddL0DeltalogsAndUpdateManifestOperator(201, []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogID: 9002, LogPath: basePath2 + "/_delta/9002", EntriesNum: 5}}}}, &indexpb.StorageConfig{}, nil),
		)
	}()

	got := map[string]struct{}{}
	for i := 0; i < 2; i++ {
		select {
		case manifestPath := <-entered:
			got[manifestPath] = struct{}{}
		case <-time.After(time.Second):
			require.FailNow(t, "manifest updates did not run concurrently")
		}
	}
	require.Contains(t, got, oldManifest1)
	require.Contains(t, got, oldManifest2)
	close(release)
	require.NoError(t, <-errCh)

	updated1 := meta.GetSegment(context.TODO(), 200)
	require.Equal(t, newManifest1, updated1.GetManifestPath())
	require.Empty(t, updated1.GetDeltalogs()[0].GetBinlogs()[0].GetLogPath())
	updated2 := meta.GetSegment(context.TODO(), 201)
	require.Equal(t, newManifest2, updated2.GetManifestPath())
	require.Empty(t, updated2.GetDeltalogs()[0].GetBinlogs()[0].GetLogPath())
}

func TestAddL0DeltalogsAndUpdateManifestOperatorSerializesConcurrentUpdates(t *testing.T) {
	basePath := "/tmp/milvus/insert_log/1/10/200"
	oldManifest := packed.MarshalManifestPath(basePath, 7)
	manifest8 := packed.MarshalManifestPath(basePath, 8)
	manifest9 := packed.MarshalManifestPath(basePath, 9)

	meta, err := NewMemoryMeta(t)
	require.NoError(t, err)
	require.NoError(t, meta.AddSegment(context.TODO(), NewSegmentInfo(&datapb.SegmentInfo{
		ID:           200,
		CollectionID: 1,
		PartitionID:  10,
		State:        commonpb.SegmentState_Flushed,
		ManifestPath: oldManifest,
	})))

	var mu sync.Mutex
	calls := make([]string, 0, 2)
	patch := mockL0ManifestSubmissions(
		func(_ context.Context, _ *packed.ManifestIOContext, manifestPath string, storageConfig *indexpb.StorageConfig, deltaLogs []packed.DeltaLogEntry) (string, error) {
			mu.Lock()
			defer mu.Unlock()
			calls = append(calls, manifestPath)
			if len(calls) == 1 {
				return manifest8, nil
			}
			return manifest9, nil
		},
	)
	defer patch.UnPatch()

	makeDelta := func(logID int64) []*datapb.FieldBinlog {
		return []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{
			LogID:      logID,
			LogPath:    fmt.Sprintf("%s/_delta/%d", basePath, logID),
			EntriesNum: 1,
		}}}}
	}

	errs := make(chan error, 2)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		errs <- meta.UpdateSegmentsInfo(context.TODO(), AddL0DeltalogsAndUpdateManifestOperator(200, makeDelta(9001), &indexpb.StorageConfig{}, nil))
	}()
	go func() {
		defer wg.Done()
		errs <- meta.UpdateSegmentsInfo(context.TODO(), AddL0DeltalogsAndUpdateManifestOperator(200, makeDelta(9002), &indexpb.StorageConfig{}, nil))
	}()
	wg.Wait()
	close(errs)

	for err := range errs {
		require.NoError(t, err)
	}
	require.Equal(t, []string{oldManifest, manifest8}, calls)

	updated := meta.GetSegment(context.TODO(), 200)
	require.Equal(t, manifest9, updated.GetManifestPath())
	require.Len(t, updated.GetDeltalogs(), 1)
	require.Len(t, updated.GetDeltalogs()[0].GetBinlogs(), 2)
}

func TestAddL0DeltalogsAndUpdateManifestOperatorRequiresLogPath(t *testing.T) {
	basePath := "/tmp/milvus/insert_log/1/10/200"
	oldManifest := packed.MarshalManifestPath(basePath, 7)

	meta, err := NewMemoryMeta(t)
	require.NoError(t, err)
	require.NoError(t, meta.AddSegment(context.TODO(), NewSegmentInfo(&datapb.SegmentInfo{
		ID:           200,
		State:        commonpb.SegmentState_Flushed,
		ManifestPath: oldManifest,
	})))

	err = meta.UpdateSegmentsInfo(context.TODO(), AddL0DeltalogsAndUpdateManifestOperator(
		200,
		[]*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogID: 9001, EntriesNum: 3}}}},
		&indexpb.StorageConfig{},
		nil,
	))

	require.Error(t, err)
	require.Contains(t, err.Error(), "missing deltalog path")
	updated := meta.GetSegment(context.TODO(), 200)
	require.Equal(t, oldManifest, updated.GetManifestPath())
	require.Empty(t, updated.GetDeltalogs())
}

func TestAddL0DeltalogsAndUpdateManifestOperatorCacheDoesNotRegressManifest(t *testing.T) {
	basePath := "/tmp/milvus/insert_log/1/10/200"
	manifest8 := packed.MarshalManifestPath(basePath, 8)
	manifest9 := packed.MarshalManifestPath(basePath, 9)

	meta, err := NewMemoryMeta(t)
	require.NoError(t, err)
	require.NoError(t, meta.AddSegment(context.TODO(), NewSegmentInfo(&datapb.SegmentInfo{
		ID:           200,
		State:        commonpb.SegmentState_Flushed,
		ManifestPath: manifest9,
	})))

	calls := 0
	patch := mockL0ManifestSubmissions(
		func(_ context.Context, _ *packed.ManifestIOContext, manifestPath string, storageConfig *indexpb.StorageConfig, deltaLogs []packed.DeltaLogEntry) (string, error) {
			calls++
			return "", errors.New("should not be called")
		},
	)
	defer patch.UnPatch()

	cache := map[int64]string{200: manifest8}
	err = meta.UpdateSegmentsInfo(context.TODO(), AddL0DeltalogsAndUpdateManifestOperator(
		200,
		[]*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogID: 9001, LogPath: basePath + "/_delta/9001", EntriesNum: 3}}}},
		&indexpb.StorageConfig{},
		cache,
	))

	require.NoError(t, err)
	require.Zero(t, calls)
	updated := meta.GetSegment(context.TODO(), 200)
	require.Equal(t, manifest9, updated.GetManifestPath())
	require.Len(t, updated.GetDeltalogs(), 1)
}

func TestUpdateSegmentsInfo(t *testing.T) {
	t.Run("operator error stops update", func(t *testing.T) {
		meta, err := NewMemoryMeta(t)
		require.NoError(t, err)

		segment := NewSegmentInfo(&datapb.SegmentInfo{
			ID:    1,
			State: commonpb.SegmentState_Flushed,
		})
		require.NoError(t, meta.AddSegment(context.TODO(), segment))

		expectedErr := errors.New("operator failed")
		err = meta.UpdateSegmentsInfo(
			context.TODO(),
			func(pack *UpdateSegmentPack) bool {
				pack.err = expectedErr
				return false
			},
			UpdateStatusOperator(1, commonpb.SegmentState_Dropped),
		)

		require.ErrorIs(t, err, expectedErr)
		updated := meta.GetSegment(context.TODO(), 1)
		require.Equal(t, commonpb.SegmentState_Flushed, updated.GetState())
	})

	t.Run("normal", func(t *testing.T) {
		meta, err := NewMemoryMeta(t)
		assert.NoError(t, err)

		segment1 := NewSegmentInfo(&datapb.SegmentInfo{
			ID: 1, State: commonpb.SegmentState_Growing,
			Binlogs:   []*datapb.FieldBinlog{getFieldBinlogIDsWithEntry(1, 1, 222)},
			Statslogs: []*datapb.FieldBinlog{GetFieldBinlogIDs(1, 2)},
		})
		err = meta.AddSegment(context.TODO(), segment1)
		assert.NoError(t, err)
		assert.EqualValues(t, 0, segment1.getDeltaCount())

		err = meta.UpdateSegmentsInfo(
			context.TODO(),
			UpdateStatusOperator(1, commonpb.SegmentState_Growing),
			AddBinlogsOperator(1,
				[]*datapb.FieldBinlog{getFieldBinlogIDsWithEntry(1, 10, 333)},
				[]*datapb.FieldBinlog{GetFieldBinlogIDs(1, 334)},
				[]*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{EntriesNum: 1, TimestampFrom: 100, TimestampTo: 200, LogSize: 1000, LogID: 335}}}},
				[]*datapb.FieldBinlog{},
			),
			UpdateStartPosition([]*datapb.SegmentStartPosition{{SegmentID: 1, StartPosition: &msgpb.MsgPosition{MsgID: []byte{1, 2, 3}}}}),
			UpdateCheckPointOperator(1, []*datapb.CheckPoint{{SegmentID: 1, NumOfRows: 10}}),
		)
		assert.NoError(t, err)

		updated := meta.GetHealthySegment(context.TODO(), 1)
		assert.EqualValues(t, 1, updated.getDeltaCount())

		expected := &SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID: 1, State: commonpb.SegmentState_Growing, NumOfRows: 11,
			StartPosition: &msgpb.MsgPosition{MsgID: []byte{1, 2, 3}},
			Binlogs:       []*datapb.FieldBinlog{GetFieldBinlogIDs(1, 222, 333)},
			Statslogs:     []*datapb.FieldBinlog{GetFieldBinlogIDs(1, 0, 1)},
			Deltalogs:     []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{EntriesNum: 1, TimestampFrom: 100, TimestampTo: 200, LogSize: 1000}}}},
		}}

		assert.Equal(t, updated.StartPosition, expected.StartPosition)
		assert.Equal(t, updated.DmlPosition, expected.DmlPosition)
		assert.Equal(t, updated.DmlPosition, expected.DmlPosition)
		assert.Equal(t, len(updated.Binlogs[0].Binlogs), len(expected.Binlogs[0].Binlogs))
		assert.Equal(t, len(updated.Statslogs[0].Binlogs), len(expected.Statslogs[0].Binlogs))
		assert.Equal(t, len(updated.Deltalogs[0].Binlogs), len(expected.Deltalogs[0].Binlogs))
		assert.Equal(t, updated.State, expected.State)
		assert.Equal(t, updated.NumOfRows, expected.NumOfRows)
	})

	t.Run("update binlogs from save binlog paths", func(t *testing.T) {
		meta, err := NewMemoryMeta(t)
		assert.NoError(t, err)

		segment1 := NewSegmentInfo(&datapb.SegmentInfo{
			ID: 1, State: commonpb.SegmentState_Growing,
			Binlogs:   []*datapb.FieldBinlog{},
			Statslogs: []*datapb.FieldBinlog{},
		})
		err = meta.AddSegment(context.TODO(), segment1)
		assert.NoError(t, err)
		assert.EqualValues(t, 0, segment1.getDeltaCount())

		err = meta.UpdateSegmentsInfo(
			context.TODO(),
			UpdateStatusOperator(1, commonpb.SegmentState_Growing),
			UpdateBinlogsFromSaveBinlogPathsOperator(1,
				[]*datapb.FieldBinlog{getFieldBinlogIDsWithEntry(1, 10, 333)},
				[]*datapb.FieldBinlog{GetFieldBinlogIDs(1, 334)},
				[]*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{EntriesNum: 1, TimestampFrom: 100, TimestampTo: 200, LogSize: 1000, LogID: 335}}}},
				[]*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{EntriesNum: 1, TimestampFrom: 100, TimestampTo: 200, LogSize: 1000, LogID: 335}}}},
			),
			UpdateStartPosition([]*datapb.SegmentStartPosition{{SegmentID: 1, StartPosition: &msgpb.MsgPosition{MsgID: []byte{1, 2, 3}}}}),
			UpdateCheckPointOperator(1, []*datapb.CheckPoint{{SegmentID: 1, NumOfRows: 10, Position: &msgpb.MsgPosition{MsgID: []byte{1, 2, 3}, Timestamp: 100}}}, true),
			UpdateManifest(1, "files/binlogs/1/2/1000/manifest_0"),
		)
		assert.NoError(t, err)

		updated := meta.GetHealthySegment(context.TODO(), 1)
		assert.EqualValues(t, 1, updated.getDeltaCount())

		assert.Equal(t, updated.StartPosition, &msgpb.MsgPosition{MsgID: []byte{1, 2, 3}})
		assert.Equal(t, updated.DmlPosition, &msgpb.MsgPosition{MsgID: []byte{1, 2, 3}, Timestamp: 100})
		assert.Equal(t, len(updated.Binlogs[0].Binlogs), 1)
		assert.Equal(t, len(updated.Statslogs[0].Binlogs), 1)
		assert.Equal(t, len(updated.Deltalogs[0].Binlogs), 1)
		assert.Equal(t, len(updated.Bm25Statslogs[0].Binlogs), 1)
		assert.Equal(t, updated.State, commonpb.SegmentState_Growing)
		assert.Equal(t, updated.NumOfRows, int64(10))
		assert.Equal(t, updated.ManifestPath, "files/binlogs/1/2/1000/manifest_0")

		err = meta.UpdateSegmentsInfo(
			context.TODO(),
			UpdateStatusOperator(1, commonpb.SegmentState_Growing),
			UpdateBinlogsFromSaveBinlogPathsOperator(1, nil, nil, nil, nil),
			UpdateStartPosition([]*datapb.SegmentStartPosition{{SegmentID: 1, StartPosition: &msgpb.MsgPosition{MsgID: []byte{1, 2, 3}}}}),
			UpdateCheckPointOperator(1, []*datapb.CheckPoint{{SegmentID: 1, NumOfRows: 10, Position: &msgpb.MsgPosition{MsgID: []byte{1, 2, 3}, Timestamp: 99}}}, true),
		)
		assert.NoError(t, err) // stale update is swallowed as a benign no-op; segment must stay unchanged below

		err = meta.UpdateSegmentsInfo(
			context.TODO(),
			UpdateStatusOperator(1, commonpb.SegmentState_Growing),
			UpdateBinlogsFromSaveBinlogPathsOperator(1,
				[]*datapb.FieldBinlog{getFieldBinlogIDsWithEntry(1, 10, 335, 337)},
				[]*datapb.FieldBinlog{GetFieldBinlogIDs(1, 336)},
				[]*datapb.FieldBinlog{},
				[]*datapb.FieldBinlog{},
			),
			UpdateStatusOperator(1, commonpb.SegmentState_Flushed),
			UpdateStartPosition([]*datapb.SegmentStartPosition{{SegmentID: 1, StartPosition: &msgpb.MsgPosition{MsgID: []byte{1, 2, 3}}}}),
			UpdateCheckPointOperator(1, []*datapb.CheckPoint{{SegmentID: 1, NumOfRows: 12, Position: &msgpb.MsgPosition{MsgID: []byte{1, 2, 3}, Timestamp: 101}}}, true),
			UpdateManifest(1, "files/binlogs/1/2/1000/manifest_2"),
		)
		assert.NoError(t, err)

		updated = meta.GetHealthySegment(context.TODO(), 1)
		assert.Equal(t, updated.NumOfRows, int64(20))
		assert.Equal(t, updated.DmlPosition, &msgpb.MsgPosition{MsgID: []byte{1, 2, 3}, Timestamp: 101})
		assert.Equal(t, len(updated.Binlogs[0].Binlogs), 2)
		assert.Equal(t, len(updated.Statslogs[0].Binlogs), 1)
		assert.Equal(t, len(updated.Deltalogs), 0)
		assert.Equal(t, len(updated.Bm25Statslogs), 0)
		assert.Equal(t, updated.State, commonpb.SegmentState_Flushed)
		assert.Equal(t, updated.ManifestPath, "files/binlogs/1/2/1000/manifest_2")

		err = meta.UpdateSegmentsInfo(
			context.TODO(),
			UpdateStatusOperator(1, commonpb.SegmentState_Flushed),
			UpdateBinlogsFromSaveBinlogPathsOperator(1,
				[]*datapb.FieldBinlog{},
				[]*datapb.FieldBinlog{},
				[]*datapb.FieldBinlog{},
				[]*datapb.FieldBinlog{}),
			UpdateCheckPointOperator(1, []*datapb.CheckPoint{{SegmentID: 1, NumOfRows: 12, Position: &msgpb.MsgPosition{MsgID: []byte{1, 2, 3}, Timestamp: 101}}}, true),
		)
		assert.NoError(t, err) // stale update is swallowed as a benign no-op; segment must stay unchanged below

		updated = meta.GetHealthySegment(context.TODO(), 1)
		assert.Equal(t, updated.NumOfRows, int64(20))
		assert.Equal(t, updated.DmlPosition, &msgpb.MsgPosition{MsgID: []byte{1, 2, 3}, Timestamp: 101})
		assert.Equal(t, len(updated.Binlogs[0].Binlogs), 2)
		assert.Equal(t, len(updated.Statslogs[0].Binlogs), 1)
		assert.Equal(t, len(updated.Deltalogs), 0)
		assert.Equal(t, len(updated.Bm25Statslogs), 0)
		assert.Equal(t, updated.State, commonpb.SegmentState_Flushed)

		err = meta.UpdateSegmentsInfo(
			context.TODO(),
			UpdateStatusOperator(1, commonpb.SegmentState_Dropped),
			UpdateBinlogsFromSaveBinlogPathsOperator(1,
				[]*datapb.FieldBinlog{},
				[]*datapb.FieldBinlog{},
				[]*datapb.FieldBinlog{},
				[]*datapb.FieldBinlog{}),
			UpdateCheckPointOperator(1, []*datapb.CheckPoint{{SegmentID: 1, NumOfRows: 12, Position: &msgpb.MsgPosition{MsgID: []byte{1, 2, 3}, Timestamp: 101}}}, true),
		)
		assert.NoError(t, err)

		updated = meta.GetSegment(context.TODO(), 1)
		assert.Equal(t, updated.State, commonpb.SegmentState_Dropped)
	})

	t.Run("v3 storage segment with empty binlogs uses checkpoint NumOfRows", func(t *testing.T) {
		meta, err := NewMemoryMeta(t)
		assert.NoError(t, err)

		// Create a V3 segment with no binlogs (V3 storage uses ManifestPath instead)
		segment1 := NewSegmentInfo(&datapb.SegmentInfo{
			ID:             1,
			State:          commonpb.SegmentState_Growing,
			Binlogs:        []*datapb.FieldBinlog{},
			Statslogs:      []*datapb.FieldBinlog{},
			StorageVersion: storage.StorageV3,
			ManifestPath:   "files/binlogs/1/2/1000/manifest_0",
		})
		err = meta.AddSegment(context.TODO(), segment1)
		assert.NoError(t, err)
		assert.EqualValues(t, 0, segment1.NumOfRows)

		// UpdateCheckPointOperator with cpNumRows=100, segment has no binlogs
		// CalcRowCountFromBinLog will return 0, so should fall back to cpNumRows
		err = meta.UpdateSegmentsInfo(
			context.TODO(),
			UpdateCheckPointOperator(1, []*datapb.CheckPoint{{
				SegmentID: 1,
				NumOfRows: 100,
				Position:  &msgpb.MsgPosition{MsgID: []byte{1, 2, 3}, Timestamp: 100},
			}}, true),
		)
		assert.NoError(t, err)

		updated := meta.GetHealthySegment(context.TODO(), 1)
		// NumOfRows should be set from checkpoint, not left at 0
		assert.EqualValues(t, 100, updated.NumOfRows)
	})

	t.Run("non-v3 storage segment with empty binlogs ignores checkpoint NumOfRows", func(t *testing.T) {
		meta, err := NewMemoryMeta(t)
		assert.NoError(t, err)

		segment1 := NewSegmentInfo(&datapb.SegmentInfo{
			ID:             1,
			State:          commonpb.SegmentState_Growing,
			Binlogs:        []*datapb.FieldBinlog{},
			Statslogs:      []*datapb.FieldBinlog{},
			StorageVersion: storage.StorageV2,
		})
		err = meta.AddSegment(context.TODO(), segment1)
		assert.NoError(t, err)
		assert.EqualValues(t, 0, segment1.NumOfRows)

		err = meta.UpdateSegmentsInfo(
			context.TODO(),
			UpdateCheckPointOperator(1, []*datapb.CheckPoint{{
				SegmentID: 1,
				NumOfRows: 100,
				Position:  &msgpb.MsgPosition{MsgID: []byte{1, 2, 3}, Timestamp: 100},
			}}, true),
		)
		assert.NoError(t, err)

		updated := meta.GetHealthySegment(context.TODO(), 1)
		assert.EqualValues(t, 0, updated.NumOfRows)
	})

	t.Run("update compacted segment", func(t *testing.T) {
		meta, err := NewMemoryMeta(t)
		assert.NoError(t, err)

		// segment not found
		err = meta.UpdateSegmentsInfo(
			context.TODO(),
			UpdateCompactedOperator(1),
		)
		assert.NoError(t, err)

		// normal
		segment1 := &SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID: 1, State: commonpb.SegmentState_Flushed,
			Binlogs:   []*datapb.FieldBinlog{GetFieldBinlogIDs(1, 2)},
			Statslogs: []*datapb.FieldBinlog{GetFieldBinlogIDs(1, 2)},
		}}
		err = meta.AddSegment(context.TODO(), segment1)
		assert.NoError(t, err)

		err = meta.UpdateSegmentsInfo(
			context.TODO(),
			UpdateCompactedOperator(1),
		)
		assert.NoError(t, err)
	})
	t.Run("update non-existed segment", func(t *testing.T) {
		meta, err := NewMemoryMeta(t)
		assert.NoError(t, err)

		err = meta.UpdateSegmentsInfo(
			context.TODO(),
			UpdateStatusOperator(1, commonpb.SegmentState_Flushing),
		)
		assert.NoError(t, err)

		err = meta.UpdateSegmentsInfo(
			context.TODO(),
			AddBinlogsOperator(1, nil, nil, nil, nil),
		)
		assert.NoError(t, err)

		err = meta.UpdateSegmentsInfo(
			context.TODO(),
			UpdateStartPosition([]*datapb.SegmentStartPosition{{SegmentID: 1, StartPosition: &msgpb.MsgPosition{MsgID: []byte{1, 2, 3}}}}),
		)
		assert.NoError(t, err)

		err = meta.UpdateSegmentsInfo(
			context.TODO(),
			UpdateCheckPointOperator(1, []*datapb.CheckPoint{{SegmentID: 1, NumOfRows: 10}}),
		)
		assert.NoError(t, err)

		err = meta.UpdateSegmentsInfo(
			context.TODO(),
			UpdateBinlogsOperator(1, nil, nil, nil, nil),
		)
		assert.NoError(t, err)

		err = meta.UpdateSegmentsInfo(
			context.TODO(),
			UpdateDmlPosition(1, nil),
		)
		assert.NoError(t, err)

		err = meta.UpdateSegmentsInfo(
			context.TODO(),
			UpdateDmlPosition(1, &msgpb.MsgPosition{MsgID: []byte{1}}),
		)
		assert.NoError(t, err)

		err = meta.UpdateSegmentsInfo(
			context.TODO(),
			UpdateImportedRows(1, 0),
		)
		assert.NoError(t, err)

		err = meta.UpdateSegmentsInfo(
			context.TODO(),
			UpdateIsImporting(1, true),
		)
		assert.NoError(t, err)

		err = meta.UpdateSegmentsInfo(
			context.TODO(),
			UpdateManifest(1, "files/binlogs/1/2/1000/manifest_0"),
		)
		assert.NoError(t, err)

		err = meta.UpdateSegmentsInfo(context.TODO(), UpdateAsDroppedIfEmptyWhenFlushing(1))
		assert.NoError(t, err)
	})

	t.Run("update empty segment into flush", func(t *testing.T) {
		meta, err := NewMemoryMeta(t)
		assert.NoError(t, err)
		meta.AddSegment(context.Background(), &SegmentInfo{SegmentInfo: &datapb.SegmentInfo{ID: 1, State: commonpb.SegmentState_Growing}})
		err = meta.UpdateSegmentsInfo(
			context.TODO(),
			UpdateStatusOperator(1, commonpb.SegmentState_Flushing),
			UpdateAsDroppedIfEmptyWhenFlushing(1),
		)
		assert.NoError(t, err)
	})

	t.Run("update checkpoints and start position of non existed segment", func(t *testing.T) {
		meta, err := NewMemoryMeta(t)
		assert.NoError(t, err)

		segment1 := &SegmentInfo{SegmentInfo: &datapb.SegmentInfo{ID: 1, State: commonpb.SegmentState_Growing}}
		err = meta.AddSegment(context.TODO(), segment1)
		assert.NoError(t, err)

		err = meta.UpdateSegmentsInfo(
			context.TODO(),
			UpdateCheckPointOperator(1, []*datapb.CheckPoint{{SegmentID: 2, NumOfRows: 10}}),
		)

		assert.NoError(t, err)
		assert.Nil(t, meta.GetHealthySegment(context.TODO(), 2))
	})

	t.Run("test save etcd failed", func(t *testing.T) {
		metakv := mockkv.NewMetaKv(t)
		metakv.EXPECT().MaxTxnOps().Return(128).Maybe()
		metakv.EXPECT().MultiSaveAndRemove(mock.Anything, mock.Anything, mock.Anything).Return(errors.New("mocked fail")).Maybe()
		metakv.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
		metakv.EXPECT().LoadWithPrefix(mock.Anything, mock.Anything).Return(nil, nil, nil).Maybe()
		metakv.EXPECT().Has(mock.Anything, mock.Anything).Return(false, nil).Maybe()
		catalog := datacoord.NewCatalog(metakv, "")
		broker := broker.NewMockBroker(t)
		meta, err := NewMeta(context.TODO(), catalog, nil, metacache.NewMetaStore(catalog), broker, NoDomainMetas)
		assert.NoError(t, err)

		segmentInfo := &SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:        1,
				NumOfRows: 0,
				State:     commonpb.SegmentState_Growing,
			},
		}
		meta.Segments.SetSegment(1, segmentInfo)

		err = meta.UpdateSegmentsInfo(
			context.TODO(),
			UpdateStatusOperator(1, commonpb.SegmentState_Flushing),
			AddBinlogsOperator(1,
				[]*datapb.FieldBinlog{GetFieldBinlogIDs(1, 2)},
				[]*datapb.FieldBinlog{GetFieldBinlogIDs(1, 2)},
				[]*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{EntriesNum: 1, TimestampFrom: 100, TimestampTo: 200, LogSize: 1000, LogPath: "", LogID: 2}}}},
				[]*datapb.FieldBinlog{},
			),
			UpdateStartPosition([]*datapb.SegmentStartPosition{{SegmentID: 1, StartPosition: &msgpb.MsgPosition{MsgID: []byte{1, 2, 3}}}}),
			UpdateCheckPointOperator(1, []*datapb.CheckPoint{{SegmentID: 1, NumOfRows: 10}}),
		)

		assert.Error(t, err)
		assert.Equal(t, "mocked fail", err.Error())
		segmentInfo = meta.GetHealthySegment(context.TODO(), 1)
		assert.EqualValues(t, 0, segmentInfo.NumOfRows)
		assert.Equal(t, commonpb.SegmentState_Growing, segmentInfo.State)
		assert.Nil(t, segmentInfo.Binlogs)
		assert.Nil(t, segmentInfo.StartPosition)
	})

	t.Run("update commit timestamp", func(t *testing.T) {
		meta, err := NewMemoryMeta(t)
		assert.NoError(t, err)
		meta.AddSegment(context.Background(), &SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{ID: 1, State: commonpb.SegmentState_Flushed},
		})

		const testTs uint64 = 1234567890

		err = meta.UpdateSegmentsInfo(context.TODO(), UpdateCommitTimestamp(1, testTs))
		assert.NoError(t, err)
		seg := meta.GetSegment(context.TODO(), 1)
		assert.Equal(t, testTs, seg.GetCommitTimestamp())

		// verify clearing to zero works
		err = meta.UpdateSegmentsInfo(context.TODO(), UpdateCommitTimestamp(1, 0))
		assert.NoError(t, err)
		seg = meta.GetSegment(context.TODO(), 1)
		assert.Equal(t, uint64(0), seg.GetCommitTimestamp())
	})
}

func TestUpdateSegmentsInfoUpdatesSegmentFormatMetric(t *testing.T) {
	metrics.DataCoordNumSegments.Reset()
	meta, err := NewMemoryMeta(t)
	require.NoError(t, err)
	defer metrics.DataCoordNumSegments.Reset()

	segment := NewSegmentInfo(&datapb.SegmentInfo{
		ID:             1,
		State:          commonpb.SegmentState_Flushed,
		Level:          datapb.SegmentLevel_L1,
		StorageVersion: storage.StorageV3,
	})
	require.NoError(t, meta.AddSegment(context.TODO(), segment))

	unknownLabels := []string{metrics.FlushedSegmentLabel, datapb.SegmentLevel_L1.String(), "unsorted", fmt.Sprint(storage.StorageV3), "unknown"}
	icebergLabels := []string{metrics.FlushedSegmentLabel, datapb.SegmentLevel_L1.String(), "unsorted", fmt.Sprint(storage.StorageV3), "iceberg-table"}
	assert.Equal(t, float64(1), prometheustestutil.ToFloat64(metrics.DataCoordNumSegments.WithLabelValues(unknownLabels...)))

	err = meta.UpdateSegmentsInfo(context.TODO(), AddBinlogsOperator(1,
		[]*datapb.FieldBinlog{
			{
				FieldID:     100,
				ChildFields: []int64{100},
				Format:      "iceberg-table",
				Binlogs: []*datapb.Binlog{
					{LogID: 10, EntriesNum: 100, LogSize: 1000, MemorySize: 1000},
				},
			},
		},
		nil,
		nil,
		nil,
	))
	require.NoError(t, err)

	assert.Equal(t, float64(0), prometheustestutil.ToFloat64(metrics.DataCoordNumSegments.WithLabelValues(unknownLabels...)))
	assert.Equal(t, float64(1), prometheustestutil.ToFloat64(metrics.DataCoordNumSegments.WithLabelValues(icebergLabels...)))
}

func TestUpdateSegmentsInfoUpdatesSegmentFormatMetricToMixed(t *testing.T) {
	metrics.DataCoordNumSegments.Reset()
	meta, err := NewMemoryMeta(t)
	require.NoError(t, err)
	defer metrics.DataCoordNumSegments.Reset()

	segment := NewSegmentInfo(&datapb.SegmentInfo{
		ID:             1,
		State:          commonpb.SegmentState_Flushed,
		Level:          datapb.SegmentLevel_L1,
		StorageVersion: storage.StorageV3,
	})
	require.NoError(t, meta.AddSegment(context.TODO(), segment))

	unknownLabels := []string{metrics.FlushedSegmentLabel, datapb.SegmentLevel_L1.String(), "unsorted", fmt.Sprint(storage.StorageV3), "unknown"}
	mixedLabels := []string{metrics.FlushedSegmentLabel, datapb.SegmentLevel_L1.String(), "unsorted", fmt.Sprint(storage.StorageV3), "mixed"}
	assert.Equal(t, float64(1), prometheustestutil.ToFloat64(metrics.DataCoordNumSegments.WithLabelValues(unknownLabels...)))

	err = meta.UpdateSegmentsInfo(context.TODO(), AddBinlogsOperator(1,
		[]*datapb.FieldBinlog{
			{
				FieldID:     100,
				ChildFields: []int64{100},
				Format:      "parquet",
				Binlogs: []*datapb.Binlog{
					{LogID: 10, EntriesNum: 100, LogSize: 1000, MemorySize: 1000},
				},
			},
			{
				FieldID:     101,
				ChildFields: []int64{101},
				Format:      "vortex",
				Binlogs: []*datapb.Binlog{
					{LogID: 11, EntriesNum: 100, LogSize: 1000, MemorySize: 1000},
				},
			},
		},
		nil,
		nil,
		nil,
	))
	require.NoError(t, err)

	assert.Equal(t, float64(0), prometheustestutil.ToFloat64(metrics.DataCoordNumSegments.WithLabelValues(unknownLabels...)))
	assert.Equal(t, float64(1), prometheustestutil.ToFloat64(metrics.DataCoordNumSegments.WithLabelValues(mixedLabels...)))
}

func TestUpdateSegmentsInfoUpdatesSegmentFormatMetricWithStateChange(t *testing.T) {
	metrics.DataCoordNumSegments.Reset()
	meta, err := NewMemoryMeta(t)
	require.NoError(t, err)
	defer metrics.DataCoordNumSegments.Reset()

	segment := NewSegmentInfo(&datapb.SegmentInfo{
		ID:             1,
		State:          commonpb.SegmentState_Growing,
		Level:          datapb.SegmentLevel_L1,
		StorageVersion: storage.StorageV3,
	})
	require.NoError(t, meta.AddSegment(context.TODO(), segment))

	growingUnknownLabels := []string{commonpb.SegmentState_Growing.String(), datapb.SegmentLevel_L1.String(), "unsorted", fmt.Sprint(storage.StorageV3), "unknown"}
	flushedUnknownLabels := []string{metrics.FlushedSegmentLabel, datapb.SegmentLevel_L1.String(), "unsorted", fmt.Sprint(storage.StorageV3), "unknown"}
	flushedLanceLabels := []string{metrics.FlushedSegmentLabel, datapb.SegmentLevel_L1.String(), "unsorted", fmt.Sprint(storage.StorageV3), "lance-table"}
	assert.Equal(t, float64(1), prometheustestutil.ToFloat64(metrics.DataCoordNumSegments.WithLabelValues(growingUnknownLabels...)))

	err = meta.UpdateSegmentsInfo(context.TODO(),
		UpdateStatusOperator(1, commonpb.SegmentState_Flushed),
		AddBinlogsOperator(1,
			[]*datapb.FieldBinlog{
				{
					FieldID:     100,
					ChildFields: []int64{100},
					Format:      "lance-table",
					Binlogs: []*datapb.Binlog{
						{LogID: 10, EntriesNum: 100, LogSize: 1000, MemorySize: 1000},
					},
				},
			},
			nil,
			nil,
			nil,
		),
	)
	require.NoError(t, err)

	assert.Equal(t, float64(0), prometheustestutil.ToFloat64(metrics.DataCoordNumSegments.WithLabelValues(growingUnknownLabels...)))
	assert.Equal(t, float64(0), prometheustestutil.ToFloat64(metrics.DataCoordNumSegments.WithLabelValues(flushedUnknownLabels...)))
	assert.Equal(t, float64(1), prometheustestutil.ToFloat64(metrics.DataCoordNumSegments.WithLabelValues(flushedLanceLabels...)))
}

func TestUpdateSegmentsInfoUpdatesSegmentFormatMetricWithBinlogsBeforeStateChange(t *testing.T) {
	metrics.DataCoordNumSegments.Reset()
	meta, err := NewMemoryMeta(t)
	require.NoError(t, err)
	defer metrics.DataCoordNumSegments.Reset()

	segment := NewSegmentInfo(&datapb.SegmentInfo{
		ID:             1,
		State:          commonpb.SegmentState_Importing,
		Level:          datapb.SegmentLevel_L1,
		StorageVersion: storage.StorageV3,
		NumOfRows:      100,
	})
	require.NoError(t, meta.AddSegment(context.TODO(), segment))

	importingUnknownLabels := []string{commonpb.SegmentState_Importing.String(), datapb.SegmentLevel_L1.String(), "unsorted", fmt.Sprint(storage.StorageV3), "unknown"}
	importingParquetLabels := []string{commonpb.SegmentState_Importing.String(), datapb.SegmentLevel_L1.String(), "unsorted", fmt.Sprint(storage.StorageV3), "parquet"}
	flushedParquetLabels := []string{metrics.FlushedSegmentLabel, datapb.SegmentLevel_L1.String(), "unsorted", fmt.Sprint(storage.StorageV3), "parquet"}
	assert.Equal(t, float64(1), prometheustestutil.ToFloat64(metrics.DataCoordNumSegments.WithLabelValues(importingUnknownLabels...)))

	err = meta.UpdateSegmentsInfo(context.TODO(),
		UpdateBinlogsOperator(1,
			[]*datapb.FieldBinlog{
				{
					FieldID:     100,
					ChildFields: []int64{100},
					Format:      "parquet",
					Binlogs: []*datapb.Binlog{
						{LogID: 10, EntriesNum: 100, LogSize: 1000, MemorySize: 1000},
					},
				},
			},
			nil,
			nil,
			nil,
		),
		UpdateStatusOperator(1, commonpb.SegmentState_Flushed),
	)
	require.NoError(t, err)

	assert.Equal(t, float64(0), prometheustestutil.ToFloat64(metrics.DataCoordNumSegments.WithLabelValues(importingUnknownLabels...)))
	assert.Equal(t, float64(0), prometheustestutil.ToFloat64(metrics.DataCoordNumSegments.WithLabelValues(importingParquetLabels...)))
	assert.Equal(t, float64(1), prometheustestutil.ToFloat64(metrics.DataCoordNumSegments.WithLabelValues(flushedParquetLabels...)))
}

func TestUpdateManifestVersion(t *testing.T) {
	t.Run("segment not found", func(t *testing.T) {
		meta, err := NewMemoryMeta(t)
		assert.NoError(t, err)

		operator := UpdateManifestVersion(999, 10)
		pack := &UpdateSegmentPack{
			Meta:     meta,
			Segments: make(map[int64]*SegmentInfo),
		}
		assert.False(t, operator(pack))
	})

	t.Run("empty manifest path", func(t *testing.T) {
		meta, err := NewMemoryMeta(t)
		assert.NoError(t, err)

		meta.AddSegment(context.Background(), &SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:           1,
				State:        commonpb.SegmentState_Flushed,
				ManifestPath: "",
			},
		})

		operator := UpdateManifestVersion(1, 10)
		pack := &UpdateSegmentPack{
			Meta:     meta,
			Segments: make(map[int64]*SegmentInfo),
		}
		assert.False(t, operator(pack))
	})

	t.Run("invalid manifest path - unmarshal error", func(t *testing.T) {
		meta, err := NewMemoryMeta(t)
		assert.NoError(t, err)

		meta.AddSegment(context.Background(), &SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:           1,
				State:        commonpb.SegmentState_Flushed,
				ManifestPath: "not-json",
			},
		})

		operator := UpdateManifestVersion(1, 10)
		pack := &UpdateSegmentPack{
			Meta:     meta,
			Segments: make(map[int64]*SegmentInfo),
		}
		assert.False(t, operator(pack))
	})

	t.Run("same version - no update", func(t *testing.T) {
		meta, err := NewMemoryMeta(t)
		assert.NoError(t, err)

		manifestPath := packed.MarshalManifestPath("/data/segments/1", 10)
		meta.AddSegment(context.Background(), &SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:           1,
				State:        commonpb.SegmentState_Flushed,
				ManifestPath: manifestPath,
			},
		})

		operator := UpdateManifestVersion(1, 10)
		pack := &UpdateSegmentPack{
			Meta:     meta,
			Segments: make(map[int64]*SegmentInfo),
		}
		assert.False(t, operator(pack))
	})

	t.Run("success - version updated", func(t *testing.T) {
		meta, err := NewMemoryMeta(t)
		assert.NoError(t, err)

		manifestPath := packed.MarshalManifestPath("/data/segments/1", 5)
		meta.AddSegment(context.Background(), &SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:           1,
				State:        commonpb.SegmentState_Flushed,
				ManifestPath: manifestPath,
			},
		})

		operator := UpdateManifestVersion(1, 10)
		pack := &UpdateSegmentPack{
			Meta:     meta,
			Segments: make(map[int64]*SegmentInfo),
		}
		assert.True(t, operator(pack))

		// Verify the manifest path was updated
		seg := pack.Get(1)
		assert.NotNil(t, seg)
		basePath, version, err := packed.UnmarshalManifestPath(seg.ManifestPath)
		assert.NoError(t, err)
		assert.Equal(t, "/data/segments/1", basePath)
		assert.Equal(t, int64(10), version)
	})

	t.Run("success - via UpdateSegmentsInfo", func(t *testing.T) {
		meta, err := NewMemoryMeta(t)
		assert.NoError(t, err)

		manifestPath := packed.MarshalManifestPath("/data/segments/1", 1)
		meta.AddSegment(context.Background(), &SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:           1,
				State:        commonpb.SegmentState_Flushed,
				ManifestPath: manifestPath,
			},
		})

		err = meta.UpdateSegmentsInfo(
			context.TODO(),
			UpdateManifestVersion(1, 5),
		)
		assert.NoError(t, err)

		updated := meta.GetHealthySegment(context.TODO(), 1)
		assert.NotNil(t, updated)
		basePath, version, err := packed.UnmarshalManifestPath(updated.ManifestPath)
		assert.NoError(t, err)
		assert.Equal(t, "/data/segments/1", basePath)
		assert.Equal(t, int64(5), version)
	})

	t.Run("rollback rejected - currentVer > incomingVer is a no-op", func(t *testing.T) {
		meta, err := NewMemoryMeta(t)
		assert.NoError(t, err)

		// Current version = 10. A stale broadcast carrying version = 5 must
		// not regress the pointer. classifyBackfillSegments pre-checks
		// monotonicity at broadcast time, but concurrent compaction may have
		// advanced ManifestPath between pre-check and this apply -- the
		// operator-level guard is the last line of defense.
		manifestPath := packed.MarshalManifestPath("/data/segments/1", 10)
		meta.AddSegment(context.Background(), &SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:           1,
				State:        commonpb.SegmentState_Flushed,
				ManifestPath: manifestPath,
			},
		})

		operator := UpdateManifestVersion(1, 5)
		pack := &UpdateSegmentPack{
			Meta:     meta,
			Segments: make(map[int64]*SegmentInfo),
		}
		assert.False(t, operator(pack))

		// Confirm the stored manifest path was not mutated in the pack.
		got := pack.Get(1)
		_, currentVer, err := packed.UnmarshalManifestPath(got.ManifestPath)
		assert.NoError(t, err)
		assert.Equal(t, int64(10), currentVer)
	})
}

func TestUpdateSegmentColumnGroupsOperator(t *testing.T) {
	// Helper: build a segment with two pre-existing column groups, where the
	// first group owns top-level fieldID=100 and child_fields=[200,201], and
	// the second group owns top-level fieldID=300.
	newSegmentWithExistingGroups := func() *SegmentInfo {
		return &SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:             1,
				CollectionID:   1000,
				State:          commonpb.SegmentState_Flushed,
				StorageVersion: storage.StorageV2,
				DataVersion:    int32(5),
				Binlogs: []*datapb.FieldBinlog{
					{
						FieldID:     100,
						ChildFields: []int64{200, 201},
						Binlogs:     []*datapb.Binlog{{LogID: 1}},
					},
					{
						FieldID: 300,
						Binlogs: []*datapb.Binlog{{LogID: 2}},
					},
				},
			},
		}
	}

	t.Run("segment not found returns false", func(t *testing.T) {
		m, err := NewMemoryMeta(t)
		assert.NoError(t, err)
		op := UpdateSegmentColumnGroupsOperator(999, map[int64]*datapb.FieldBinlog{
			400: {FieldID: 400},
		})
		pack := &UpdateSegmentPack{
			Meta:       m,
			Segments:   make(map[int64]*SegmentInfo),
			Increments: make(map[int64]metastore.BinlogsIncrement),
		}
		assert.False(t, op(pack))
	})

	t.Run("append new group bumps DataVersion", func(t *testing.T) {
		m, err := NewMemoryMeta(t)
		assert.NoError(t, err)
		seg := newSegmentWithExistingGroups()
		m.AddSegment(context.Background(), seg)

		op := UpdateSegmentColumnGroupsOperator(1, map[int64]*datapb.FieldBinlog{
			400: {FieldID: 400, Binlogs: []*datapb.Binlog{{LogID: 10, EntriesNum: 100}}},
		})
		pack := &UpdateSegmentPack{
			Meta:       m,
			Segments:   make(map[int64]*SegmentInfo),
			Increments: make(map[int64]metastore.BinlogsIncrement),
		}
		assert.True(t, op(pack))

		got := pack.Get(1)
		assert.NotNil(t, got)
		assert.Equal(t, int32(6), got.DataVersion)
		// Two pre-existing + one new.
		assert.Len(t, got.Binlogs, 3)
		var fids []int64
		for _, fb := range got.Binlogs {
			fids = append(fids, fb.GetFieldID())
		}
		assert.ElementsMatch(t, []int64{100, 300, 400}, fids)
		// child_fields on 100 untouched because no child collision.
		for _, fb := range got.Binlogs {
			if fb.GetFieldID() == 100 {
				assert.ElementsMatch(t, []int64{200, 201}, fb.GetChildFields())
			}
		}
		_, ok := pack.Increments[1]
		assert.True(t, ok)
	})

	t.Run("strips child fields from existing group", func(t *testing.T) {
		m, err := NewMemoryMeta(t)
		assert.NoError(t, err)
		seg := newSegmentWithExistingGroups()
		m.AddSegment(context.Background(), seg)

		// new group 500 owns child 200 which was held by group 100.
		op := UpdateSegmentColumnGroupsOperator(1, map[int64]*datapb.FieldBinlog{
			500: {FieldID: 500, ChildFields: []int64{200}},
		})
		pack := &UpdateSegmentPack{
			Meta:       m,
			Segments:   make(map[int64]*SegmentInfo),
			Increments: make(map[int64]metastore.BinlogsIncrement),
		}
		assert.True(t, op(pack))

		got := pack.Get(1)
		for _, fb := range got.Binlogs {
			if fb.GetFieldID() == 100 {
				assert.ElementsMatch(t, []int64{201}, fb.GetChildFields(),
					"child 200 should have been stripped from old group")
			}
		}
	})

	t.Run("replace same fieldID in place", func(t *testing.T) {
		m, err := NewMemoryMeta(t)
		assert.NoError(t, err)
		seg := newSegmentWithExistingGroups()
		m.AddSegment(context.Background(), seg)

		op := UpdateSegmentColumnGroupsOperator(1, map[int64]*datapb.FieldBinlog{
			100: {FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 999, EntriesNum: 7}}},
		})
		pack := &UpdateSegmentPack{
			Meta:       m,
			Segments:   make(map[int64]*SegmentInfo),
			Increments: make(map[int64]metastore.BinlogsIncrement),
		}
		assert.True(t, op(pack))

		got := pack.Get(1)
		// 100 replaced, 300 preserved => still 2 groups.
		assert.Len(t, got.Binlogs, 2)
		for _, fb := range got.Binlogs {
			if fb.GetFieldID() == 100 {
				assert.Len(t, fb.GetBinlogs(), 1)
				assert.Equal(t, int64(999), fb.GetBinlogs()[0].GetLogID())
			}
		}
	})

	t.Run("drops empty-children existing group and records DroppedBinlogFieldIDs", func(t *testing.T) {
		// Pre-existing single-child group (fieldID=100 owns child 200) whose
		// only child is claimed by a new schema bump group (fieldID=200). After
		// stripping, group 100's ChildFields is empty -- the operator must
		// drop it from segment.Binlogs AND record 100 in DroppedBinlogFieldIDs
		// so the catalog removes the orphan etcd KV (without it, listBinlogs'
		// prefix scan would resurrect the zombie on restart).
		m, err := NewMemoryMeta(t)
		assert.NoError(t, err)
		m.AddSegment(context.Background(), &SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:             1,
				CollectionID:   1000,
				State:          commonpb.SegmentState_Flushed,
				StorageVersion: storage.StorageV2,
				Binlogs: []*datapb.FieldBinlog{
					{
						FieldID:     100,
						ChildFields: []int64{200}, // single child
						Binlogs:     []*datapb.Binlog{{LogID: 1}},
					},
					{
						FieldID:     300,
						ChildFields: []int64{301, 302},
						Binlogs:     []*datapb.Binlog{{LogID: 2}},
					},
				},
			},
		})

		op := UpdateSegmentColumnGroupsOperator(1, map[int64]*datapb.FieldBinlog{
			200: {FieldID: 200, ChildFields: []int64{200}, Binlogs: []*datapb.Binlog{{LogID: 99}}},
		})
		pack := &UpdateSegmentPack{
			Meta:       m,
			Segments:   make(map[int64]*SegmentInfo),
			Increments: make(map[int64]metastore.BinlogsIncrement),
		}
		assert.True(t, op(pack))

		got := pack.Get(1)
		// Group 100 must be gone from in-memory binlogs; 300 (unaffected) plus
		// new 200 remain.
		assert.Len(t, got.Binlogs, 2)
		fids := lo.Map(got.Binlogs, func(fb *datapb.FieldBinlog, _ int) int64 { return fb.GetFieldID() })
		assert.ElementsMatch(t, []int64{200, 300}, fids)

		// Increment carries the orphan FieldID so AlterSegments can remove
		// the persisted KV.
		inc, ok := pack.Increments[1]
		assert.True(t, ok)
		assert.ElementsMatch(t, []int64{100}, inc.DroppedBinlogFieldIDs)
	})

	t.Run("DataVersion monotonic across reruns", func(t *testing.T) {
		m, err := NewMemoryMeta(t)
		assert.NoError(t, err)
		seg := newSegmentWithExistingGroups()
		m.AddSegment(context.Background(), seg)

		err = m.UpdateSegmentsInfo(context.Background(),
			UpdateSegmentColumnGroupsOperator(1, map[int64]*datapb.FieldBinlog{
				400: {FieldID: 400, Binlogs: []*datapb.Binlog{{LogID: 10}}},
			}),
		)
		assert.NoError(t, err)
		err = m.UpdateSegmentsInfo(context.Background(),
			UpdateSegmentColumnGroupsOperator(1, map[int64]*datapb.FieldBinlog{
				400: {FieldID: 400, Binlogs: []*datapb.Binlog{{LogID: 11}}},
			}),
		)
		assert.NoError(t, err)

		got := m.GetHealthySegment(context.Background(), 1)
		assert.NotNil(t, got)
		// Started at 5, two bumps => 7.
		assert.Equal(t, int32(7), got.DataVersion)
	})
}

func Test_meta_SetSegmentsCompacting(t *testing.T) {
	ms := metacache.NewMetaStore(nil)
	type fields struct {
		client   kv.MetaKv
		segments *SegmentsInfo
	}
	type args struct {
		segmentID  UniqueID
		compacting bool
	}
	tests := []struct {
		name   string
		fields fields
		args   args
	}{
		{
			"test set segment compacting",
			fields{
				NewMetaMemoryKV(),
				func() *SegmentsInfo {
					s := NewSegmentsInfo(ms)
					s.SetSegment(1, &SegmentInfo{
						SegmentInfo: &datapb.SegmentInfo{
							ID:    1,
							State: commonpb.SegmentState_Flushed,
						},
						IsCompacting: false,
					})
					return s
				}(),
			},
			args{
				segmentID:  1,
				compacting: true,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := &Meta{
				Catalog:  &datacoord.Catalog{MetaKv: tt.fields.client},
				Segments: tt.fields.segments,
			}
			m.SetSegmentsCompacting(context.TODO(), []UniqueID{tt.args.segmentID}, tt.args.compacting)
			segment := m.GetHealthySegment(context.TODO(), tt.args.segmentID)
			assert.Equal(t, tt.args.compacting, segment.IsCompacting)
		})
	}
}

func Test_meta_GetSegmentsOfCollection(t *testing.T) {
	ms := metacache.NewMetaStore(nil)
	storedSegments := NewSegmentsInfo(ms)

	for segID, segment := range map[int64]*SegmentInfo{
		1: {
			SegmentInfo: &datapb.SegmentInfo{
				ID:           1,
				CollectionID: 1,
				State:        commonpb.SegmentState_Flushed,
			},
		},
		2: {
			SegmentInfo: &datapb.SegmentInfo{
				ID:           2,
				CollectionID: 1,
				State:        commonpb.SegmentState_Growing,
			},
		},
		3: {
			SegmentInfo: &datapb.SegmentInfo{
				ID:           3,
				CollectionID: 2,
				State:        commonpb.SegmentState_Flushed,
			},
		},
	} {
		storedSegments.SetSegment(segID, segment)
	}
	expectedSeg := map[int64]commonpb.SegmentState{1: commonpb.SegmentState_Flushed, 2: commonpb.SegmentState_Growing}
	m := &Meta{Segments: storedSegments}
	got := m.GetSegmentsOfCollection(context.TODO(), 1)
	assert.Equal(t, len(expectedSeg), len(got))
	for _, gotInfo := range got {
		expected, ok := expectedSeg[gotInfo.ID]
		assert.True(t, ok)
		assert.Equal(t, expected, gotInfo.GetState())
	}

	got = m.GetSegmentsOfCollection(context.TODO(), -1)
	assert.Equal(t, 3, len(got))

	got = m.GetSegmentsOfCollection(context.TODO(), 10)
	assert.Equal(t, 0, len(got))
}

func Test_meta_GetSegmentsWithChannel(t *testing.T) {
	ms := metacache.NewMetaStore(nil)
	storedSegments := NewSegmentsInfo(ms)
	for segID, segment := range map[int64]*SegmentInfo{
		1: {
			SegmentInfo: &datapb.SegmentInfo{
				ID:            1,
				CollectionID:  1,
				InsertChannel: "h1",
				State:         commonpb.SegmentState_Flushed,
			},
		},
		2: {
			SegmentInfo: &datapb.SegmentInfo{
				ID:            2,
				CollectionID:  1,
				InsertChannel: "h2",
				State:         commonpb.SegmentState_Growing,
			},
		},
		3: {
			SegmentInfo: &datapb.SegmentInfo{
				ID:            3,
				CollectionID:  2,
				State:         commonpb.SegmentState_Flushed,
				InsertChannel: "h1",
			},
		},
	} {
		storedSegments.SetSegment(segID, segment)
	}
	m := &Meta{Segments: storedSegments}
	got := m.GetSegmentsByChannel("h1")
	assert.Equal(t, 2, len(got))
	assert.ElementsMatch(t, []int64{1, 3}, lo.Map(
		got,
		func(s *SegmentInfo, i int) int64 {
			return s.ID
		},
	))

	got = m.GetSegmentsByChannel("h3")
	assert.Equal(t, 0, len(got))

	got = m.SelectSegments(context.TODO(), WithCollection(1), WithChannel("h1"), SegmentFilterFunc(func(segment *SegmentInfo) bool {
		return segment != nil && segment.GetState() == commonpb.SegmentState_Flushed
	}))
	assert.Equal(t, 1, len(got))
	assert.ElementsMatch(t, []int64{1}, lo.Map(
		got,
		func(s *SegmentInfo, i int) int64 {
			return s.ID
		},
	))

	m.Segments.DropSegment(3)
	// After dropping segment 3 (the only segment of collection 2), the
	// per-collection and per-channel views are derived from the store.
	got = m.GetSegmentsByChannel("h1")
	assert.Equal(t, 1, len(got))
	assert.Equal(t, int64(1), got[0].ID)
	got = m.GetSegmentsByChannel("h2")
	assert.Equal(t, 1, len(got))
	assert.Equal(t, int64(2), got[0].ID)
	assert.Equal(t, 2, len(m.GetSegmentsOfCollection(context.TODO(), 1)))
	assert.Equal(t, 0, len(m.GetSegmentsOfCollection(context.TODO(), 2)))

	m.Segments.DropSegment(2)
	got = m.GetSegmentsByChannel("h1")
	assert.Equal(t, 1, len(got))
	assert.Equal(t, int64(1), got[0].ID)
	got = m.GetSegmentsByChannel("h2")
	assert.Equal(t, 0, len(got))
	assert.Equal(t, 1, len(m.GetSegmentsOfCollection(context.TODO(), 1)))
}

func TestMeta_HasSegments(t *testing.T) {
	ms := metacache.NewMetaStore(nil)
	segmentsInfo := NewSegmentsInfo(ms)
	segmentsInfo.SetSegment(1, &SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:        1,
			NumOfRows: 100,
		},
	})
	m := &Meta{Segments: segmentsInfo}

	has, err := m.HasSegments([]UniqueID{1})
	assert.Equal(t, true, has)
	assert.NoError(t, err)

	has, err = m.HasSegments([]UniqueID{2})
	assert.Equal(t, false, has)
	assert.Error(t, err)
}

func TestMeta_GetAllSegments(t *testing.T) {
	ms := metacache.NewMetaStore(nil)
	segmentsInfo := NewSegmentsInfo(ms)
	segmentsInfo.SetSegment(1, &SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:    1,
			State: commonpb.SegmentState_Growing,
		},
	})
	segmentsInfo.SetSegment(2, &SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:    2,
			State: commonpb.SegmentState_Dropped,
		},
	})
	m := &Meta{Segments: segmentsInfo}

	seg1 := m.GetHealthySegment(context.TODO(), 1)
	seg1All := m.GetSegment(context.TODO(), 1)
	seg2 := m.GetHealthySegment(context.TODO(), 2)
	seg2All := m.GetSegment(context.TODO(), 2)
	assert.NotNil(t, seg1)
	assert.NotNil(t, seg1All)
	assert.Nil(t, seg2)
	assert.NotNil(t, seg2All)
}

func TestMeta_isSegmentHealthy_issue17823_panic(t *testing.T) {
	var seg *SegmentInfo

	assert.False(t, IsSegmentHealthy(seg))
}

func equalCollectionInfo(t *testing.T, a *CollectionInfo, b *CollectionInfo) {
	assert.Equal(t, a.ID, b.ID)
	assert.Equal(t, a.Partitions, b.Partitions)
	assert.Equal(t, a.Schema, b.Schema)
	assert.Equal(t, a.Properties, b.Properties)
	assert.Equal(t, a.StartPositions, b.StartPositions)
}

func TestUpdateChannelCheckpoint_DifferentChannelsPersistConcurrently(t *testing.T) {
	const (
		channel1 = "channel-1"
		channel2 = "channel-2"
	)

	catalog := mocks2.NewGenericCatalog(t)
	catalog.EXPECT().List(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(metastore.ListResult{}, nil).Maybe()
	channel1Entered := make(chan struct{})
	releaseChannel1 := make(chan struct{})
	channel2Entered := make(chan struct{})
	catalog.EXPECT().Update(mock.Anything, mocks2.SaveOf(metastore.ChannelCheckpointType)).
		RunAndReturn(func(context.Context, ...metastore.UpdateAction) error {
			close(channel1Entered)
			<-releaseChannel1
			return nil
		}).Once()
	catalog.EXPECT().Update(mock.Anything, mocks2.SaveOf(metastore.ChannelCheckpointType)).
		RunAndReturn(func(context.Context, ...metastore.UpdateAction) error {
			close(channel2Entered)
			return nil
		}).Once()

	ms := metacache.NewMetaStore(catalog)
	meta := &Meta{
		Ctx:         context.Background(),
		Catalog:     catalog,
		MetaStore:   ms,
		Segments:    NewSegmentsInfo(ms),
		ChannelSync: NewChannelSync(),
	}
	channel1Done := make(chan error, 1)
	go func() {
		channel1Done <- meta.UpdateChannelCheckpoint(context.Background(), channel1, &msgpb.MsgPosition{
			ChannelName: channel1,
			MsgID:       []byte{1},
			Timestamp:   1,
		})
	}()

	select {
	case <-channel1Entered:
	case <-time.After(3 * time.Second):
		close(releaseChannel1)
		select {
		case <-channel1Done:
		case <-time.After(3 * time.Second):
		}
		t.Fatal("channel-1 did not enter SaveChannelCheckpoint")
	}

	channel2Done := make(chan error, 1)
	go func() {
		channel2Done <- meta.UpdateChannelCheckpoint(context.Background(), channel2, &msgpb.MsgPosition{
			ChannelName: channel2,
			MsgID:       []byte{2},
			Timestamp:   2,
		})
	}()

	channel2PersistedConcurrently := false
	select {
	case <-channel2Entered:
		channel2PersistedConcurrently = true
	case <-time.After(3 * time.Second):
	}

	close(releaseChannel1)
	errs := make(map[string]error, 2)
	for channel, done := range map[string]<-chan error{
		channel1: channel1Done,
		channel2: channel2Done,
	} {
		select {
		case err := <-done:
			errs[channel] = err
		case <-time.After(3 * time.Second):
			assert.Failf(t, "checkpoint update did not finish", "channel: %s", channel)
		}
	}
	for _, err := range errs {
		assert.NoError(t, err)
	}
	require.True(t, channel2PersistedConcurrently, "channel-2 did not enter catalog while channel-1 was blocked")
}

func TestUpdateChannelCheckpoints_SerializesWithSingleUpdateOnSameChannel(t *testing.T) {
	const channel = "channel-1"

	catalog := mocks2.NewGenericCatalog(t)
	catalog.EXPECT().List(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(metastore.ListResult{}, nil).Maybe()
	batchEntered := make(chan struct{})
	releaseBatch := make(chan struct{})
	singleEntered := make(chan struct{})
	catalog.EXPECT().Update(mock.Anything, mocks2.SaveOf(metastore.ChannelCheckpointType)).
		RunAndReturn(func(context.Context, ...metastore.UpdateAction) error {
			close(batchEntered)
			<-releaseBatch
			return nil
		}).Once()
	catalog.EXPECT().Update(mock.Anything, mocks2.SaveOf(metastore.ChannelCheckpointType)).
		RunAndReturn(func(context.Context, ...metastore.UpdateAction) error {
			close(singleEntered)
			return nil
		}).Once()

	ms := metacache.NewMetaStore(catalog)
	meta := &Meta{
		Ctx:         context.Background(),
		Catalog:     catalog,
		MetaStore:   ms,
		Segments:    NewSegmentsInfo(ms),
		ChannelSync: NewChannelSync(),
	}
	batchDone := make(chan error, 1)
	go func() {
		batchDone <- meta.UpdateChannelCheckpoints(context.Background(), []*msgpb.MsgPosition{{
			ChannelName: channel,
			MsgID:       []byte{1},
			Timestamp:   1,
		}})
	}()

	select {
	case <-batchEntered:
	case <-time.After(3 * time.Second):
		close(releaseBatch)
		select {
		case <-batchDone:
		case <-time.After(3 * time.Second):
		}
		t.Fatal("batch update did not enter the catalog Update")
	}

	singleStarted := make(chan struct{})
	singleDone := make(chan error, 1)
	go func() {
		close(singleStarted)
		singleDone <- meta.UpdateChannelCheckpoint(context.Background(), channel, &msgpb.MsgPosition{
			ChannelName: channel,
			MsgID:       []byte{2},
			Timestamp:   2,
		})
	}()
	<-singleStarted

	singleEnteredBeforeBatchRelease := false
	select {
	case <-singleEntered:
		singleEnteredBeforeBatchRelease = true
	case <-time.After(2 * time.Second):
	}

	close(releaseBatch)
	errs := make([]error, 0, 2)
	for operation, done := range map[string]<-chan error{
		"batch":  batchDone,
		"single": singleDone,
	} {
		select {
		case err := <-done:
			errs = append(errs, err)
		case <-time.After(3 * time.Second):
			assert.Failf(t, "checkpoint update did not finish", "operation: %s", operation)
		}
	}
	for _, err := range errs {
		assert.NoError(t, err)
	}
	assert.False(t, singleEnteredBeforeBatchRelease, "single update entered catalog before the overlapping batch completed")
	require.Equal(t, uint64(2), meta.GetChannelCheckpoint(channel).GetTimestamp())
}

func TestChannelCP(t *testing.T) {
	mockVChannel := "fake-by-dev-rootcoord-dml-1-testchannelcp-v0"
	mockPChannel := "fake-by-dev-rootcoord-dml-1"

	pos := &msgpb.MsgPosition{
		ChannelName: mockPChannel,
		MsgID:       []byte{0, 0, 0, 0, 0, 0, 0, 0},
		Timestamp:   1000,
	}

	t.Run("UpdateChannelCheckpoint", func(t *testing.T) {
		meta, err := NewMemoryMeta(t)
		assert.NoError(t, err)

		// nil position
		err = meta.UpdateChannelCheckpoint(context.TODO(), mockVChannel, nil)
		assert.Error(t, err)

		err = meta.UpdateChannelCheckpoint(context.TODO(), mockVChannel, pos)
		assert.NoError(t, err)
	})

	t.Run("UpdateChannelCheckpoints", func(t *testing.T) {
		meta, err := NewMemoryMeta(t)
		assert.NoError(t, err)
		assert.Equal(t, 0, len(meta.MetaStore.GetChannelCheckpoints()))

		err = meta.UpdateChannelCheckpoints(context.TODO(), nil)
		assert.NoError(t, err)
		assert.Equal(t, 0, len(meta.MetaStore.GetChannelCheckpoints()))

		err = meta.UpdateChannelCheckpoints(context.TODO(), []*msgpb.MsgPosition{pos, {
			ChannelName: "",
		}})
		assert.NoError(t, err)
		assert.Equal(t, 1, len(meta.MetaStore.GetChannelCheckpoints()))
	})

	t.Run("GetChannelCheckpoint", func(t *testing.T) {
		meta, err := NewMemoryMeta(t)
		assert.NoError(t, err)

		position := meta.GetChannelCheckpoint(mockVChannel)
		assert.Nil(t, position)

		err = meta.UpdateChannelCheckpoint(context.TODO(), mockVChannel, pos)
		assert.NoError(t, err)
		position = meta.GetChannelCheckpoint(mockVChannel)
		assert.NotNil(t, position)
		assert.True(t, position.ChannelName == pos.ChannelName)
		assert.True(t, position.Timestamp == pos.Timestamp)
	})

	t.Run("DropChannelCheckpoint", func(t *testing.T) {
		meta, err := NewMemoryMeta(t)
		assert.NoError(t, err)

		err = meta.DropChannelCheckpoint(mockVChannel)
		assert.NoError(t, err)

		err = meta.UpdateChannelCheckpoint(context.TODO(), mockVChannel, pos)
		assert.NoError(t, err)
		err = meta.DropChannelCheckpoint(mockVChannel)
		assert.NoError(t, err)
	})

	t.Run("TruncateChannelByTime", func(t *testing.T) {
		meta, err := NewMemoryMeta(t)
		assert.NoError(t, err)

		flushTs := uint64(2000)
		channelName := mockVChannel

		// Test case 1: No segments to drop
		err = meta.TruncateChannelByTime(context.TODO(), 0, channelName, flushTs)
		assert.NoError(t, err)

		// Test case 2: Add segments that should be dropped (timestamp <= flushTs)
		seg1 := &SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:            1,
				CollectionID:  1,
				PartitionID:   1,
				InsertChannel: channelName,
				State:         commonpb.SegmentState_Flushed,
				DmlPosition: &msgpb.MsgPosition{
					ChannelName: channelName,
					Timestamp:   flushTs - 100, // less than flushTs
				},
			},
		}
		err = meta.AddSegment(context.TODO(), seg1)
		assert.NoError(t, err)

		// Test case 3: Add segment that should NOT be dropped (timestamp > flushTs)
		seg2 := &SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:            2,
				CollectionID:  1,
				PartitionID:   1,
				InsertChannel: channelName,
				State:         commonpb.SegmentState_Flushed,
				DmlPosition: &msgpb.MsgPosition{
					ChannelName: channelName,
					Timestamp:   flushTs + 100, // greater than flushTs
				},
			},
		}
		err = meta.AddSegment(context.TODO(), seg2)
		assert.NoError(t, err)

		// Test case 4: Add segment that is already dropped (should be skipped)
		seg3 := &SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:            3,
				CollectionID:  1,
				PartitionID:   1,
				InsertChannel: channelName,
				State:         commonpb.SegmentState_Dropped,
				DmlPosition: &msgpb.MsgPosition{
					ChannelName: channelName,
					Timestamp:   flushTs - 100, // less than flushTs but already dropped
				},
			},
		}
		err = meta.AddSegment(context.TODO(), seg3)
		assert.NoError(t, err)

		// Test case 5: TruncateChannelByTime should drop seg1 but not seg2 or seg3
		err = meta.TruncateChannelByTime(context.TODO(), 0, channelName, flushTs)
		assert.NoError(t, err)

		// Verify seg1 is dropped
		seg1After := meta.GetSegment(context.TODO(), seg1.ID)
		assert.NotNil(t, seg1After)
		assert.Equal(t, commonpb.SegmentState_Dropped, seg1After.GetState())

		// Verify seg2 is not dropped
		seg2After := meta.GetSegment(context.TODO(), seg2.ID)
		assert.NotNil(t, seg2After)
		assert.NotEqual(t, commonpb.SegmentState_Dropped, seg2After.GetState())

		// Verify seg3 remains dropped
		seg3After := meta.GetSegment(context.TODO(), seg3.ID)
		assert.NotNil(t, seg3After)
		assert.Equal(t, commonpb.SegmentState_Dropped, seg3After.GetState())

		// Test case 6: Call again with same flushTs, should return nil (no segments to drop)
		err = meta.TruncateChannelByTime(context.TODO(), 0, channelName, flushTs)
		assert.NoError(t, err)
	})
}

func Test_meta_GcConfirm(t *testing.T) {
	// GC is confirmed once the store holds no segment of the collection or
	// partition, whatever its state; the catalog is not read.
	for _, tc := range []struct {
		name      string
		segment   *datapb.SegmentInfo
		partition int64
		confirmed bool
	}{
		{"no segment", nil, 10000, true},
		{"segment in the partition", &datapb.SegmentInfo{ID: 1, CollectionID: 100, PartitionID: 10000}, 10000, false},
		{"dropped segment in the partition", &datapb.SegmentInfo{ID: 1, CollectionID: 100, PartitionID: 10000, State: commonpb.SegmentState_Dropped}, 10000, false},
		{"segment in another partition", &datapb.SegmentInfo{ID: 1, CollectionID: 100, PartitionID: 10001}, 10000, true},
		{"segment in the collection", &datapb.SegmentInfo{ID: 1, CollectionID: 100, PartitionID: 10001}, common.AllPartitionsID, false},
		{"segment in another collection", &datapb.SegmentInfo{ID: 1, CollectionID: 101, PartitionID: 10000}, common.AllPartitionsID, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			catalog := mocks2.NewGenericCatalog(t)
			m := &Meta{Catalog: catalog, MetaStore: metacache.NewMetaStore(catalog)}
			if tc.segment != nil {
				m.MetaStore.PutSegment(tc.segment)
			}
			assert.Equal(t, tc.confirmed, m.GcConfirm(context.TODO(), 100, tc.partition))
		})
	}
}

func TestMeta_GetSegmentsJSON(t *testing.T) {
	ms := metacache.NewMetaStore(nil)
	// Create a mock meta object
	segmentsInfo := NewSegmentsInfo(ms)
	segmentsInfo.SetSegment(1, &SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:            1,
			CollectionID:  1,
			PartitionID:   1,
			InsertChannel: "channel1",
			NumOfRows:     100,
			State:         commonpb.SegmentState_Growing,
			MaxRowNum:     1000,
			Compacted:     false,
		},
	})
	segmentsInfo.SetSegment(2, &SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:            2,
			CollectionID:  2,
			PartitionID:   2,
			InsertChannel: "channel2",
			NumOfRows:     200,
			State:         commonpb.SegmentState_Sealed,
			MaxRowNum:     2000,
			Compacted:     true,
		},
	})
	m := &Meta{Segments: segmentsInfo}

	segments := m.GetSegmentsMetrics(0)

	// Check the length of the segments
	assert.Equal(t, 2, len(segments))

	slices.SortFunc(segments, func(i, j *metricsinfo.Segment) int { return int(i.SegmentID - j.SegmentID) })

	// Check the first segment
	assert.Equal(t, int64(1), segments[0].SegmentID)
	assert.Equal(t, int64(1), segments[0].CollectionID)
	assert.Equal(t, int64(1), segments[0].PartitionID)
	assert.Equal(t, "channel1", segments[0].Channel)
	assert.Equal(t, int64(100), segments[0].NumOfRows)
	assert.Equal(t, "Growing", segments[0].State)
	assert.False(t, segments[0].Compacted)

	// Check the second segment
	assert.Equal(t, int64(2), segments[1].SegmentID)
	assert.Equal(t, int64(2), segments[1].CollectionID)
	assert.Equal(t, int64(2), segments[1].PartitionID)
	assert.Equal(t, "channel2", segments[1].Channel)
	assert.Equal(t, int64(200), segments[1].NumOfRows)
	assert.Equal(t, "Sealed", segments[1].State)
	assert.True(t, segments[1].Compacted)
}

func TestTruncatePreservesPreStagedImport(t *testing.T) {
	ctx := t.Context()
	member := flushedTestSegment(1, 10)
	member.IsImporting = true
	m, _ := newSegmentLockTestMeta(t, member, flushedTestSegment(2, 10))
	group, _, err := m.StageAdmittedChange(ctx, &model.SegmentChangeGroup{
		GroupID: 40, CollectionID: 100, VChannel: "ch-0", NewSegmentIDs: []int64{1},
		Source: model.SegmentChangeSourceImportJob, AwaitCommitFence: true,
	}, true)
	require.NoError(t, err)
	require.True(t, group.AwaitCommitFence)
	require.Zero(t, group.CommitTS)
	require.False(t, m.GetSegment(ctx, 1).GetIsImporting())

	require.NoError(t, m.TruncateChannelByTime(ctx, 100, "ch-0", 100))
	require.Equal(t, commonpb.SegmentState_Flushed, m.GetSegment(ctx, 1).GetState())
	require.Equal(t, commonpb.SegmentState_Dropped, m.GetSegment(ctx, 2).GetState())
}

func TestTruncateChannelByTime(t *testing.T) {
	t.Run("truncate preserves positionless growing segments and in-flight imports", func(t *testing.T) {
		m, err := NewMemoryMeta(t)
		require.NoError(t, err)
		for _, segment := range []*datapb.SegmentInfo{
			{ID: 102, InsertChannel: "ch1", State: commonpb.SegmentState_Growing},
			{ID: 103, InsertChannel: "ch1", State: commonpb.SegmentState_Flushed},
			{ID: 104, InsertChannel: "ch1", State: commonpb.SegmentState_Importing},
			{ID: 105, InsertChannel: "ch1", State: commonpb.SegmentState_Flushed, IsImporting: true},
		} {
			require.NoError(t, m.AddSegment(t.Context(), NewSegmentInfo(segment)))
		}
		require.NoError(t, m.TruncateChannelByTime(t.Context(), 0, "ch1", 3000))
		seg := m.GetSegment(t.Context(), 102)
		require.Equal(t, commonpb.SegmentState_Growing, seg.GetState())
		require.Nil(t, seg.GetDmlPosition())
		require.Zero(t, seg.GetCommitTimestamp())
		require.Equal(t, commonpb.SegmentState_Dropped, m.GetSegment(t.Context(), 103).GetState())
		require.Equal(t, commonpb.SegmentState_Importing, m.GetSegment(t.Context(), 104).GetState())
		require.Equal(t, commonpb.SegmentState_Flushed, m.GetSegment(t.Context(), 105).GetState())
	})

	t.Run("import segment not dropped when flushTs < commit_timestamp", func(t *testing.T) {
		meta, err := NewMemoryMeta(t)
		assert.NoError(t, err)
		err = meta.AddSegment(context.Background(), &SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID:              100,
			InsertChannel:   "ch1",
			State:           commonpb.SegmentState_Flushed,
			DmlPosition:     &msgpb.MsgPosition{ChannelName: "ch1", Timestamp: 1000},
			CommitTimestamp: 5000,
		}})
		assert.NoError(t, err)
		err = meta.TruncateChannelByTime(context.Background(), 0, "ch1", 3000)
		assert.NoError(t, err)
		seg := meta.GetSegment(context.TODO(), 100)
		assert.NotEqual(t, commonpb.SegmentState_Dropped, seg.GetState(),
			"import segment should NOT be dropped when flushTs < commit_timestamp")
	})

	t.Run("import segment dropped when flushTs >= commit_timestamp", func(t *testing.T) {
		meta, err := NewMemoryMeta(t)
		assert.NoError(t, err)
		err = meta.AddSegment(context.Background(), &SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID:              101,
			InsertChannel:   "ch2",
			State:           commonpb.SegmentState_Flushed,
			DmlPosition:     &msgpb.MsgPosition{ChannelName: "ch2", Timestamp: 1000},
			CommitTimestamp: 5000,
		}})
		assert.NoError(t, err)
		err = meta.TruncateChannelByTime(context.Background(), 0, "ch2", 6000)
		assert.NoError(t, err)
		seg := meta.GetSegment(context.TODO(), 101)
		assert.Equal(t, commonpb.SegmentState_Dropped, seg.GetState(),
			"import segment should be dropped when flushTs >= commit_timestamp")
	})
}

func Test_meta_DropSegmentsOfPartition(t *testing.T) {
	meta, err := NewMemoryMeta(t)
	assert.NoError(t, err)

	err = meta.AddSegment(context.Background(), NewSegmentInfo(&datapb.SegmentInfo{
		ID:           1,
		PartitionID:  1,
		CollectionID: 1,
	}))
	assert.NoError(t, err)
	err = meta.AddSegment(context.Background(), NewSegmentInfo(&datapb.SegmentInfo{
		ID:           2,
		PartitionID:  1,
		CollectionID: 1,
	}))
	assert.NoError(t, err)
	err = meta.AddSegment(context.Background(), NewSegmentInfo(&datapb.SegmentInfo{
		ID:           3,
		PartitionID:  2,
		CollectionID: 1,
	}))
	assert.NoError(t, err)

	err = meta.DropSegmentsOfPartition(context.Background(), []int64{1})
	assert.NoError(t, err)

	segment := meta.GetSegment(context.Background(), 1)
	assert.Equal(t, commonpb.SegmentState_Dropped, segment.GetState())
	segment = meta.GetSegment(context.Background(), 2)
	assert.Equal(t, commonpb.SegmentState_Dropped, segment.GetState())
	segment = meta.GetSegment(context.Background(), 3)
	assert.NotEqual(t, commonpb.SegmentState_Dropped, segment.GetState())
}

func TestCompactionCompletionRecordsSegmentCreateTsFromTaskCreateTs(t *testing.T) {
	previous := Params.DataCoordCfg.SegmentChangeEnabled.SwapTempValue("false")
	t.Cleanup(func() { Params.DataCoordCfg.SegmentChangeEnabled.SwapTempValue(previous) })
	ctx := context.Background()
	startTime := time.Date(2026, time.May, 20, 12, 0, 0, 0, time.UTC).Unix()
	expectedCreateTS := tsoutil.ComposeTSByTimeWithLogical(time.Unix(startTime, 0), 7)

	t.Run("mix", func(t *testing.T) {
		meta := newCompactionCreateTsTestMeta(
			newCompactionCreateTsTestSegment(1, datapb.SegmentLevel_L1),
			newCompactionCreateTsTestSegment(2, datapb.SegmentLevel_L1),
		)
		task := &datapb.CompactionTask{
			InputSegments: []int64{1, 2},
			Type:          datapb.CompactionType_MixCompaction,
			Channel:       "ch-1",
			StartTime:     startTime,
			CreateTs:      expectedCreateTS,
			Schema:        &schemapb.CollectionSchema{Version: 1},
		}
		result := &datapb.CompactionPlanResult{
			Segments: []*datapb.CompactionSegment{{
				SegmentID:           3,
				InsertLogs:          []*datapb.FieldBinlog{GetFieldBinlogIDs(0, 50000)},
				Field2StatslogPaths: []*datapb.FieldBinlog{GetFieldBinlogIDs(0, 50001)},
				NumOfRows:           100,
			}},
		}

		infos, err := meta.CompleteCompactionMutation(ctx, task, result)
		require.NoError(t, err)
		require.Len(t, infos, 1)
		require.Equal(t, expectedCreateTS, infos[0].GetCreateTs())
		require.Equal(t, expectedCreateTS, meta.GetSegment(ctx, 3).GetCreateTs())
	})

	t.Run("sort", func(t *testing.T) {
		meta := newCompactionCreateTsTestMeta(newCompactionCreateTsTestSegment(1, datapb.SegmentLevel_L2))
		task := &datapb.CompactionTask{
			InputSegments: []int64{1},
			Type:          datapb.CompactionType_SortCompaction,
			Channel:       "ch-1",
			StartTime:     startTime,
			CreateTs:      expectedCreateTS,
			Schema:        &schemapb.CollectionSchema{Version: 1},
		}
		result := &datapb.CompactionPlanResult{
			Segments: []*datapb.CompactionSegment{{
				SegmentID:           2,
				InsertLogs:          []*datapb.FieldBinlog{GetFieldBinlogIDs(0, 60000)},
				Field2StatslogPaths: []*datapb.FieldBinlog{GetFieldBinlogIDs(0, 60001)},
				NumOfRows:           100,
			}},
		}

		infos, err := meta.CompleteCompactionMutation(ctx, task, result)
		require.NoError(t, err)
		require.Len(t, infos, 1)
		require.Equal(t, expectedCreateTS, infos[0].GetCreateTs())
		require.Equal(t, expectedCreateTS, meta.GetSegment(ctx, 2).GetCreateTs())
	})

	t.Run("clustering", func(t *testing.T) {
		meta := newCompactionCreateTsTestMeta(
			newCompactionCreateTsTestSegment(1, datapb.SegmentLevel_L1),
			newCompactionCreateTsTestSegment(2, datapb.SegmentLevel_L1),
		)
		task := &datapb.CompactionTask{
			InputSegments: []int64{1, 2},
			Type:          datapb.CompactionType_ClusteringCompaction,
			Channel:       "ch-1",
			StartTime:     startTime,
			CreateTs:      expectedCreateTS,
			Schema:        &schemapb.CollectionSchema{Version: 1},
		}
		result := &datapb.CompactionPlanResult{
			Segments: []*datapb.CompactionSegment{{
				SegmentID:           3,
				InsertLogs:          []*datapb.FieldBinlog{GetFieldBinlogIDs(0, 65000)},
				Field2StatslogPaths: []*datapb.FieldBinlog{GetFieldBinlogIDs(0, 65001)},
				NumOfRows:           100,
			}},
		}

		infos, err := meta.CompleteCompactionMutation(ctx, task, result)
		require.NoError(t, err)
		require.Len(t, infos, 1)
		require.Equal(t, expectedCreateTS, infos[0].GetCreateTs())
		require.Equal(t, expectedCreateTS, meta.GetSegment(ctx, 3).GetCreateTs())
	})

	t.Run("bump schema replacement", func(t *testing.T) {
		meta := newCompactionCreateTsTestMeta(newCompactionCreateTsTestSegment(1, datapb.SegmentLevel_L1))
		task := &datapb.CompactionTask{
			InputSegments:          []int64{1},
			Type:                   datapb.CompactionType_BumpSchemaVersionCompaction,
			Channel:                "ch-1",
			StartTime:              startTime,
			CreateTs:               expectedCreateTS,
			Schema:                 &schemapb.CollectionSchema{Version: 2},
			PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 2, End: 3},
		}
		result := &datapb.CompactionPlanResult{
			Segments: []*datapb.CompactionSegment{{
				SegmentID:           2,
				InsertLogs:          []*datapb.FieldBinlog{GetFieldBinlogIDs(0, 68000)},
				Field2StatslogPaths: []*datapb.FieldBinlog{GetFieldBinlogIDs(0, 68001)},
				NumOfRows:           100,
				StorageVersion:      storage.StorageV3,
				Manifest:            "replacement-manifest",
			}},
		}

		infos, err := meta.CompleteCompactionMutation(ctx, task, result)
		require.NoError(t, err)
		require.Len(t, infos, 1)
		require.Equal(t, expectedCreateTS, infos[0].GetCreateTs())
		require.Equal(t, expectedCreateTS, meta.GetSegment(ctx, 2).GetCreateTs())
	})

	t.Run("backfill preserves existing segment create ts", func(t *testing.T) {
		segment := newCompactionCreateTsTestSegment(1, datapb.SegmentLevel_L1)
		segment.CreateTs = 777
		segment.StorageVersion = storage.StorageV3
		segment.ManifestPath = "manifest"
		meta := newCompactionCreateTsTestMeta(segment)
		task := &datapb.CompactionTask{
			InputSegments: []int64{1},
			Type:          datapb.CompactionType_BumpSchemaVersionCompaction,
			Channel:       "ch-1",
			StartTime:     startTime,
			CreateTs:      expectedCreateTS,
			Schema:        &schemapb.CollectionSchema{Version: 1},
		}
		result := &datapb.CompactionPlanResult{
			Segments: []*datapb.CompactionSegment{{
				SegmentID:      1,
				InsertLogs:     []*datapb.FieldBinlog{GetFieldBinlogIDs(0, 70000)},
				StorageVersion: storage.StorageV3,
				Manifest:       "manifest",
				BaseManifest:   "manifest",
			}},
		}

		infos, err := meta.CompleteCompactionMutation(ctx, task, result)
		require.NoError(t, err)
		require.Len(t, infos, 1)
		require.Equal(t, uint64(777), infos[0].GetCreateTs())
		require.Equal(t, uint64(777), meta.GetSegment(ctx, 1).GetCreateTs())
	})
}

func TestCompleteCompactionMutationPublishesOnlyFinalDataViewSegments(t *testing.T) {
	previous := Params.DataCoordCfg.SegmentChangeEnabled.SwapTempValue("false")
	t.Cleanup(func() { Params.DataCoordCfg.SegmentChangeEnabled.SwapTempValue(previous) })
	ctx := context.Background()
	newMetaWithDataView := func(t *testing.T) (*Meta, dataviewpkg.Manager) {
		catalog := datacoord.NewCatalog(NewMetaMemoryKV(), "")
		metaStore := metacache.NewMetaStore(nil)
		metaStore.PutCollection(&CollectionInfo{ID: 100, Schema: &schemapb.CollectionSchema{Version: 1}})
		segments := NewSegmentsInfo(metaStore)
		for _, segmentID := range []int64{1, 2} {
			segments.SetSegment(segmentID, NewSegmentInfo(&datapb.SegmentInfo{
				ID:            segmentID,
				CollectionID:  100,
				PartitionID:   10,
				InsertChannel: "ch-1",
				State:         commonpb.SegmentState_Flushed,
				Level:         datapb.SegmentLevel_L1,
				NumOfRows:     100,
				Binlogs: []*datapb.FieldBinlog{{
					FieldID: 100,
					Binlogs: []*datapb.Binlog{{LogID: segmentID}},
				}},
			}))
		}
		manager := dataviewpkg.NewManager(catalog, nil)
		_, err := manager.OnCreateCollection(ctx, dataviewpkg.CreateCollectionDataViewEvent{
			CollectionID:  100,
			SchemaVersion: 1,
			VChannels:     []string{"ch-1"},
		})
		require.NoError(t, err)
		_, err = manager.RecomputeNow(ctx, 100, func(_ context.Context, _ int64, _ *viewpb.DataViewOfCollection) ([]dataviewpkg.LoadableSegment, error) {
			return []dataviewpkg.LoadableSegment{
				{SegmentID: 1, VChannel: "ch-1", PartitionID: 10},
				{SegmentID: 2, VChannel: "ch-1", PartitionID: 10},
			}, nil
		})
		require.NoError(t, err)
		return &Meta{Ctx: ctx, Catalog: catalog, MetaStore: metaStore, Segments: segments, DataViewManager: manager}, manager
	}
	dataViewSegmentIDs := func(t *testing.T, manager dataviewpkg.Manager) []int64 {
		ref, err := manager.Latest(ctx, 100)
		require.NoError(t, err)
		require.NotNil(t, ref)
		defer ref.Deref()
		return lo.FlatMap(ref.DataView().GetShards(), func(shard *viewpb.DataViewOfShard, _ int) []int64 {
			return lo.FlatMap(shard.GetPartitions(), func(partition *viewpb.DataViewOfPartition, _ int) []int64 {
				return partition.GetSegmentIds()
			})
		})
	}
	// reconcile drives the same loadable projection the async recompute queue
	// worker would run after the SegmentMeta mutation commits.
	reconcile := func(t *testing.T, meta *Meta, manager dataviewpkg.Manager) {
		_, err := manager.RecomputeNow(ctx, 100, meta.LoadableProjection)
		require.NoError(t, err)
	}
	result := &datapb.CompactionPlanResult{Segments: []*datapb.CompactionSegment{{
		SegmentID: 3,
		IsSorted:  true,
		NumOfRows: 100,
		InsertLogs: []*datapb.FieldBinlog{{
			FieldID: 100,
			Binlogs: []*datapb.Binlog{{LogID: 3}},
		}},
	}}}

	t.Run("mix publishes final output", func(t *testing.T) {
		meta, manager := newMetaWithDataView(t)
		task := &datapb.CompactionTask{
			CollectionID:  100,
			PartitionID:   10,
			InputSegments: []int64{1, 2},
			Type:          datapb.CompactionType_MixCompaction,
			Channel:       "ch-1",
			Schema:        &schemapb.CollectionSchema{Version: 1},
		}
		_, err := meta.CompleteCompactionMutation(ctx, task, proto.Clone(result).(*datapb.CompactionPlanResult))
		require.NoError(t, err)
		// The mutation commits SegmentMeta first; the DataView converges via
		// the async recompute over the final SegmentMeta.
		reconcile(t, meta, manager)
		require.Equal(t, []int64{3}, dataViewSegmentIDs(t, manager))
	})

	t.Run("mix converges on retry", func(t *testing.T) {
		meta, manager := newMetaWithDataView(t)
		task := &datapb.CompactionTask{
			CollectionID:  100,
			PartitionID:   10,
			InputSegments: []int64{1, 2},
			Type:          datapb.CompactionType_MixCompaction,
			Channel:       "ch-1",
			Schema:        &schemapb.CollectionSchema{Version: 1},
		}
		compactionResult := proto.Clone(result).(*datapb.CompactionPlanResult)

		segments, err := meta.CompleteCompactionMutation(ctx, task, compactionResult)
		require.NoError(t, err)
		require.Len(t, segments, 1)
		require.Equal(t, commonpb.SegmentState_Dropped, meta.Segments.GetSegment(1).GetState())
		require.Equal(t, commonpb.SegmentState_Dropped, meta.Segments.GetSegment(2).GetState())
		require.NotNil(t, meta.Segments.GetSegment(3))

		// Replaying the same mutation (e.g. a worker retry after the original
		// response was lost) is idempotent, and the recompute still converges.
		require.NoError(t, meta.ValidateSegmentStateBeforeCompleteCompactionMutation(task))
		segments, err = meta.CompleteCompactionMutation(ctx, task, compactionResult)
		require.NoError(t, err)
		require.Len(t, segments, 1)
		reconcile(t, meta, manager)
		require.Equal(t, []int64{3}, dataViewSegmentIDs(t, manager))
	})

	t.Run("clustering does not publish temporary output", func(t *testing.T) {
		meta, manager := newMetaWithDataView(t)
		task := &datapb.CompactionTask{
			CollectionID:  100,
			PartitionID:   10,
			InputSegments: []int64{1, 2},
			Type:          datapb.CompactionType_ClusteringCompaction,
			Channel:       "ch-1",
			Schema:        &schemapb.CollectionSchema{Version: 1},
		}
		_, err := meta.CompleteCompactionMutation(ctx, task, proto.Clone(result).(*datapb.CompactionPlanResult))
		require.NoError(t, err)
		// The DataView is only published by the clustering completeTask after
		// the whole job finishes; the single-mutation view is untouched until
		// the async recompute runs against the final SegmentMeta.
		require.ElementsMatch(t, []int64{1, 2}, dataViewSegmentIDs(t, manager))
		reconcile(t, meta, manager)
		// The clustering output stays invisible (visible after stats and index)
		// until the completeTask marks it loadable; a standalone mutation does
		// not surface it.
		require.ElementsMatch(t, []int64{1, 2}, dataViewSegmentIDs(t, manager))
	})

	t.Run("sort converges after SegmentMeta commit", func(t *testing.T) {
		meta, manager := newMetaWithDataView(t)
		// Simulate a Segment flushed by an older coordinator that still used the
		// delayed-visibility SortCompaction protocol.
		meta.Segments.GetSegment(1).IsInvisible = true
		task := &datapb.CompactionTask{
			CollectionID:  100,
			PartitionID:   10,
			InputSegments: []int64{1},
			Type:          datapb.CompactionType_SortCompaction,
			Channel:       "ch-1",
			Schema:        &schemapb.CollectionSchema{Version: 1},
		}
		result := &datapb.CompactionPlanResult{Segments: []*datapb.CompactionSegment{{
			SegmentID: 3,
			IsSorted:  true,
			NumOfRows: 100,
			InsertLogs: []*datapb.FieldBinlog{{
				FieldID: 100,
				Binlogs: []*datapb.Binlog{{LogID: 3}},
			}},
		}}}

		segments, err := meta.CompleteCompactionMutation(ctx, task, result)
		require.NoError(t, err)
		require.Len(t, segments, 1)
		require.Equal(t, commonpb.SegmentState_Dropped, meta.Segments.GetSegment(1).GetState())
		require.NotNil(t, meta.Segments.GetSegment(3))

		require.NoError(t, meta.ValidateSegmentStateBeforeCompleteCompactionMutation(task))
		segments, err = meta.CompleteCompactionMutation(ctx, task, result)
		require.NoError(t, err)
		require.Len(t, segments, 1)
		reconcile(t, meta, manager)
		require.ElementsMatch(t, []int64{2, 3}, dataViewSegmentIDs(t, manager))

		ref, err := manager.Latest(ctx, 100)
		require.NoError(t, err)
		require.NotNil(t, ref)
		defer ref.Deref()
		require.Equal(t, int64(2), ref.Version().GetCompactVersion())
	})
}

func TestCompleteCompactionMutationKeepsDataViewOrder(t *testing.T) {
	previous := Params.DataCoordCfg.SegmentChangeEnabled.SwapTempValue("false")
	t.Cleanup(func() { Params.DataCoordCfg.SegmentChangeEnabled.SwapTempValue(previous) })
	ctx := context.Background()
	catalog := datacoord.NewCatalog(NewMetaMemoryKV(), "")
	metaStore := metacache.NewMetaStore(nil)
	metaStore.PutCollection(&CollectionInfo{ID: 100, Schema: &schemapb.CollectionSchema{Version: 1}})
	segments := NewSegmentsInfo(metaStore)
	segments.SetSegment(1, NewSegmentInfo(&datapb.SegmentInfo{
		ID:            1,
		CollectionID:  100,
		PartitionID:   10,
		InsertChannel: "ch-1",
		State:         commonpb.SegmentState_Flushed,
		Level:         datapb.SegmentLevel_L1,
		NumOfRows:     100,
		Binlogs: []*datapb.FieldBinlog{{
			FieldID: 100,
			Binlogs: []*datapb.Binlog{{LogID: 1}},
		}},
	}))
	manager := dataviewpkg.NewManager(catalog, nil)
	_, err := manager.OnCreateCollection(ctx, dataviewpkg.CreateCollectionDataViewEvent{CollectionID: 100, SchemaVersion: 1, VChannels: []string{"ch-1"}})
	require.NoError(t, err)
	_, err = manager.RecomputeNow(ctx, 100, func(_ context.Context, _ int64, _ *viewpb.DataViewOfCollection) ([]dataviewpkg.LoadableSegment, error) {
		return []dataviewpkg.LoadableSegment{{SegmentID: 1, VChannel: "ch-1", PartitionID: 10}}, nil
	})
	require.NoError(t, err)
	meta := &Meta{Ctx: ctx, Catalog: catalog, MetaStore: metaStore, Segments: segments, DataViewManager: manager}
	compact := func(from, to int64) error {
		_, err := meta.CompleteCompactionMutation(ctx, &datapb.CompactionTask{
			CollectionID:  100,
			PartitionID:   10,
			InputSegments: []int64{from},
			Type:          datapb.CompactionType_MixCompaction,
			Channel:       "ch-1",
			Schema:        &schemapb.CollectionSchema{Version: 1},
		}, &datapb.CompactionPlanResult{Segments: []*datapb.CompactionSegment{{
			SegmentID: to,
			IsSorted:  true,
			NumOfRows: 100,
			InsertLogs: []*datapb.FieldBinlog{{
				FieldID: 100,
				Binlogs: []*datapb.Binlog{{LogID: to}},
			}},
		}}})
		return err
	}

	// Two compactions in sequence; the DataView recompute (queue worker)
	// later reads the final SegmentMeta and converges to the last output
	// exactly once, in a single snapshot write.
	require.NoError(t, compact(1, 2))
	require.NoError(t, compact(2, 3))

	_, err = manager.RecomputeNow(ctx, 100, meta.LoadableProjection)
	require.NoError(t, err)

	ref, err := manager.Latest(ctx, 100)
	require.NoError(t, err)
	require.NotNil(t, ref)
	defer ref.Deref()
	require.Equal(t, []int64{3}, ref.DataView().GetShards()[0].GetPartitions()[0].GetSegmentIds())
}

func newCompactionCreateTsTestMeta(segments ...*SegmentInfo) *Meta {
	ms := metacache.NewMetaStore(nil)
	segmentStore := NewSegmentsInfo(ms)
	for _, segment := range segments {
		segmentStore.SetSegment(segment.GetID(), segment)
	}
	return &Meta{
		Ctx:      context.Background(),
		Catalog:  &datacoord.Catalog{MetaKv: NewMetaMemoryKV()},
		Segments: segmentStore,
	}
}

func newCompactionCreateTsTestSegment(id int64, level datapb.SegmentLevel) *SegmentInfo {
	return NewSegmentInfo(&datapb.SegmentInfo{
		ID:            id,
		CollectionID:  100,
		PartitionID:   10,
		InsertChannel: "ch-1",
		State:         commonpb.SegmentState_Flushed,
		Level:         level,
		MaxRowNum:     1024,
		Binlogs:       []*datapb.FieldBinlog{GetFieldBinlogIDs(0, id*10000)},
		Statslogs:     []*datapb.FieldBinlog{GetFieldBinlogIDs(0, id*10000+1)},
		NumOfRows:     100,
	})
}

func TestUpdateSegmentStatsOperator(t *testing.T) {
	logID := int64(0)
	mkField := func(entries, mem int64) *datapb.FieldBinlog {
		logID++
		return &datapb.FieldBinlog{Binlogs: []*datapb.Binlog{{LogID: logID, EntriesNum: entries, MemorySize: mem}}}
	}

	t.Run("v2 computes from arrays", func(t *testing.T) {
		meta, err := NewMemoryMeta(t)
		require.NoError(t, err)

		segment := NewSegmentInfo(&datapb.SegmentInfo{
			ID:    1,
			State: commonpb.SegmentState_Flushed,
			// V2: stats are in arrays, manifest_path empty.
			Binlogs:   []*datapb.FieldBinlog{mkField(100, 1024)},
			Statslogs: []*datapb.FieldBinlog{mkField(0, 128)},
			Deltalogs: []*datapb.FieldBinlog{mkField(5, 64)},
		})
		require.NoError(t, meta.AddSegment(context.TODO(), segment))

		err = meta.UpdateSegmentsInfo(context.TODO(), UpdateSegmentStats(1, nil))
		require.NoError(t, err)

		got := meta.GetSegment(context.TODO(), 1)
		require.NotNil(t, got)
		stats := got.GetStats()
		require.NotNil(t, stats)
		assert.EqualValues(t, 1024, stats.GetInsertBinlogSize())
		assert.EqualValues(t, 128, stats.GetStatsBinlogSize())
		assert.EqualValues(t, 64, stats.GetDeltaBinlogSize())
		assert.EqualValues(t, 5, stats.GetDeleteNumRows())
		assert.EqualValues(t, 1, stats.GetInsertBinlogCount())
		assert.EqualValues(t, 1, stats.GetDeltaBinlogCount())
	})

	// Non-nil requestStats is stored wholesale — all fields verbatim as sent
	// by the datanode's StatisticsCollector. No per-field override or array
	// derivation happens.
	t.Run("non-nil request stored wholesale", func(t *testing.T) {
		meta, err := NewMemoryMeta(t)
		require.NoError(t, err)

		segment := NewSegmentInfo(&datapb.SegmentInfo{
			ID:           2,
			State:        commonpb.SegmentState_Flushed,
			ManifestPath: "manifest://foo",
			Binlogs:      []*datapb.FieldBinlog{mkField(200, 2048)},
			Statslogs:    nil,
			Deltalogs:    []*datapb.FieldBinlog{mkField(3, 32)},
		})
		require.NoError(t, meta.AddSegment(context.TODO(), segment))

		// Complete Statistics as shipped by the datanode.
		req := &datapb.Statistics{
			InsertBinlogSize:  8192,
			StatsBinlogSize:   4096,
			DeltaBinlogSize:   256,
			DeleteNumRows:     7,
			InsertBinlogCount: 3,
			DeltaBinlogCount:  2,
		}
		err = meta.UpdateSegmentsInfo(context.TODO(), UpdateSegmentStats(2, req))
		require.NoError(t, err)

		got := meta.GetSegment(context.TODO(), 2)
		require.NotNil(t, got)
		stats := got.GetStats()
		require.NotNil(t, stats)
		// Wholesale: every field matches what the datanode sent, not the arrays.
		assert.EqualValues(t, 8192, stats.GetInsertBinlogSize())
		assert.EqualValues(t, 4096, stats.GetStatsBinlogSize())
		assert.EqualValues(t, 256, stats.GetDeltaBinlogSize())
		assert.EqualValues(t, 7, stats.GetDeleteNumRows())
		assert.EqualValues(t, 3, stats.GetInsertBinlogCount())
		assert.EqualValues(t, 2, stats.GetDeltaBinlogCount())
	})

	// Non-nil requestStats is stored wholesale regardless of storage version.
	// Whatever the datanode sends in requestStats is the authoritative value.
	t.Run("non-nil request StatsBinlogSize taken wholesale", func(t *testing.T) {
		meta, err := NewMemoryMeta(t)
		require.NoError(t, err)

		segment := NewSegmentInfo(&datapb.SegmentInfo{
			ID:    10,
			State: commonpb.SegmentState_Flushed,
			// V2-style: no manifest_path, statslogs array carries 256 bytes.
			Binlogs:   []*datapb.FieldBinlog{mkField(100, 1024)},
			Statslogs: []*datapb.FieldBinlog{mkField(0, 256)},
		})
		require.NoError(t, meta.AddSegment(context.TODO(), segment))

		// Datanode ships a complete Statistics; StatsBinlogSize=128 is taken
		// verbatim — wholesale means no array override.
		err = meta.UpdateSegmentsInfo(context.TODO(),
			UpdateSegmentStats(10, &datapb.Statistics{
				InsertBinlogSize: 1024,
				StatsBinlogSize:  128,
			}))
		require.NoError(t, err)

		got := meta.GetSegment(context.TODO(), 10)
		require.NotNil(t, got)
		stats := got.GetStats()
		require.NotNil(t, stats)
		assert.EqualValues(t, 128, stats.GetStatsBinlogSize(),
			"wholesale: requestStats.StatsBinlogSize is stored verbatim")
		assert.EqualValues(t, 1024, stats.GetInsertBinlogSize())
	})

	t.Run("missing segment returns false", func(t *testing.T) {
		meta, err := NewMemoryMeta(t)
		require.NoError(t, err)

		err = meta.UpdateSegmentsInfo(context.TODO(), UpdateSegmentStats(999, nil))
		// Missing-segment operator returns false; updateSegmentsInfo swallows it.
		require.NoError(t, err)
	})

	// nil requestStats → array-derived fallback via storage.BuildStatsFromFieldBinlogs.
	// V3 segment with no statslogs: StatsBinlogSize falls back to 0 (no
	// array data), InsertBinlogSize is derived from Binlogs array.
	t.Run("nil request falls back to array derivation", func(t *testing.T) {
		meta, err := NewMemoryMeta(t)
		require.NoError(t, err)

		segment := NewSegmentInfo(&datapb.SegmentInfo{
			ID:           3,
			State:        commonpb.SegmentState_Flushed,
			ManifestPath: "manifest://foo",
			Binlogs:      []*datapb.FieldBinlog{mkField(50, 1024)},
			Statslogs:    nil,
		})
		require.NoError(t, meta.AddSegment(context.TODO(), segment))

		// nil requestStats → storage.BuildStatsFromFieldBinlogs(Binlogs, nil, nil, nil).
		err = meta.UpdateSegmentsInfo(context.TODO(), UpdateSegmentStats(3, nil))
		require.NoError(t, err)

		got := meta.GetSegment(context.TODO(), 3)
		require.NotNil(t, got)
		stats := got.GetStats()
		require.NotNil(t, stats)
		// Derived from Binlogs array (1 file, 1024 bytes).
		assert.EqualValues(t, 1024, stats.GetInsertBinlogSize())
		// No statslogs array → array fallback yields 0.
		assert.EqualValues(t, 0, stats.GetStatsBinlogSize())
		assert.EqualValues(t, 1, stats.GetInsertBinlogCount())
	})
}

// addDeltalogsToSegment is invoked by the L0 delete-compaction commit path:
// it appends a deltalog to a flushed segment without re-running the full
// stats recompute (which would zero-out V3 insert/stats fields whose arrays
// are intentionally empty). The contract is: only delta-* fields move;
// insert/stats fields stay put.
func TestAddDeltalogsToSegment_PreservesInsertAndStats(t *testing.T) {
	mkBinlog := func(logID, entries, mem int64, tsFrom, tsTo uint64) *datapb.FieldBinlog {
		return &datapb.FieldBinlog{Binlogs: []*datapb.Binlog{{LogID: logID, EntriesNum: entries, MemorySize: mem, TimestampFrom: tsFrom, TimestampTo: tsTo}}}
	}

	segment := &SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:           7,
			ManifestPath: "manifest://foo",
			Stats: &datapb.Statistics{
				InsertBinlogSize:   1 << 20,
				StatsBinlogSize:    1 << 14,
				InsertBinlogCount:  3,
				TimestampFrom:      100,
				TimestampTo:        200,
				TimestampQuantiles: []int64{110, 130, 150, 170, 200},
				DeltaBinlogSize:    64,
				DeltaBinlogCount:   1,
				DeleteNumRows:      5,
				// Stale delta-ts that must be refreshed from the merged array.
				DeltaTimestampFrom: 999,
				DeltaTimestampTo:   111,
			},
			Deltalogs: []*datapb.FieldBinlog{mkBinlog(1, 5, 64, 200, 300)},
		},
	}

	modPack := &UpdateSegmentPack{
		Segments:   map[int64]*SegmentInfo{7: segment},
		Increments: map[int64]metastore.BinlogsIncrement{},
	}
	newDelta := []*datapb.FieldBinlog{mkBinlog(2, 9, 128, 150, 400)}

	ok := addDeltalogsToSegment(modPack, 7, segment, newDelta)
	require.True(t, ok)

	stats := segment.GetStats()
	// Delta-related fields refreshed from the merged delta array.
	assert.EqualValues(t, 64+128, stats.GetDeltaBinlogSize())
	assert.EqualValues(t, 5+9, stats.GetDeleteNumRows())
	assert.EqualValues(t, 2, stats.GetDeltaBinlogCount())
	// Delta timestamps recomputed (min from / max to) across both deltalogs.
	assert.EqualValues(t, 150, stats.GetDeltaTimestampFrom())
	assert.EqualValues(t, 400, stats.GetDeltaTimestampTo())
	// Insert / stats fields untouched.
	assert.EqualValues(t, 1<<20, stats.GetInsertBinlogSize())
	assert.EqualValues(t, 1<<14, stats.GetStatsBinlogSize())
	assert.EqualValues(t, 3, stats.GetInsertBinlogCount())
	assert.EqualValues(t, 100, stats.GetTimestampFrom())
	assert.EqualValues(t, 200, stats.GetTimestampTo())
	assert.Equal(t, []int64{110, 130, 150, 170, 200}, stats.GetTimestampQuantiles())
	// Increment recorded for the delta-only KV update.
	inc, ok := modPack.Increments[7]
	require.True(t, ok)
	assert.False(t, inc.UpdateMask.WithoutDeltalogs)
	assert.True(t, inc.UpdateMask.WithoutBinlogs)
	assert.True(t, inc.UpdateMask.WithoutStatslogs)
}

func TestAddDeltalogsToSegment_NilStatsInitializes(t *testing.T) {
	mkBinlog := func(logID, entries, mem int64) *datapb.FieldBinlog {
		return &datapb.FieldBinlog{Binlogs: []*datapb.Binlog{{LogID: logID, EntriesNum: entries, MemorySize: mem}}}
	}
	segment := &SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{ID: 8},
	}
	modPack := &UpdateSegmentPack{
		Segments:   map[int64]*SegmentInfo{8: segment},
		Increments: map[int64]metastore.BinlogsIncrement{},
	}
	ok := addDeltalogsToSegment(modPack, 8, segment, []*datapb.FieldBinlog{mkBinlog(1, 7, 256)})
	require.True(t, ok)
	require.NotNil(t, segment.GetStats())
	assert.EqualValues(t, 256, segment.GetStats().GetDeltaBinlogSize())
	assert.EqualValues(t, 7, segment.GetStats().GetDeleteNumRows())
	assert.EqualValues(t, 1, segment.GetStats().GetDeltaBinlogCount())
}

func TestAddDeltalogsToSegment_EmptyInputIsNoOp(t *testing.T) {
	segment := &SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{ID: 9, Stats: &datapb.Statistics{DeltaBinlogSize: 42}},
	}
	modPack := &UpdateSegmentPack{
		Segments:   map[int64]*SegmentInfo{9: segment},
		Increments: map[int64]metastore.BinlogsIncrement{},
	}
	ok := addDeltalogsToSegment(modPack, 9, segment, nil)
	assert.False(t, ok)
	// Stats untouched on no-op.
	assert.EqualValues(t, 42, segment.GetStats().GetDeltaBinlogSize())
	_, hasInc := modPack.Increments[9]
	assert.False(t, hasInc)
}

// UpdateBinlogsOperator fully replaces the FieldBinlog arrays AND recomputes
// Stats from those arrays. Import / copy-segment / sort paths rely on this:
// they don't ship a writer-side Statistics, so the Stats they get out of the
// operator must match what the arrays imply.
func TestUpdateBinlogsOperator_RefreshesStats(t *testing.T) {
	meta, err := NewMemoryMeta(t)
	require.NoError(t, err)

	mkBinlog := func(logID, entries, mem int64, tsFrom, tsTo uint64) *datapb.FieldBinlog {
		return &datapb.FieldBinlog{Binlogs: []*datapb.Binlog{{LogID: logID, EntriesNum: entries, MemorySize: mem, TimestampFrom: tsFrom, TimestampTo: tsTo}}}
	}

	// Seed with stale Stats so we can verify recomputation actually happened.
	require.NoError(t, meta.AddSegment(context.TODO(), &SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:    11,
			State: commonpb.SegmentState_Flushed,
			Stats: &datapb.Statistics{InsertBinlogSize: 999, DeltaBinlogSize: 999, StatsBinlogSize: 999},
		},
	}))

	newBinlogs := []*datapb.FieldBinlog{mkBinlog(1, 100, 4096, 100, 200)}
	newStats := []*datapb.FieldBinlog{mkBinlog(2, 0, 256, 0, 0)}
	newDelta := []*datapb.FieldBinlog{mkBinlog(3, 5, 64, 150, 180)}

	err = meta.UpdateSegmentsInfo(context.TODO(),
		UpdateBinlogsOperator(11, newBinlogs, newStats, newDelta, nil))
	require.NoError(t, err)

	got := meta.GetSegment(context.TODO(), 11)
	require.NotNil(t, got)
	stats := got.GetStats()
	require.NotNil(t, stats)
	assert.EqualValues(t, 4096, stats.GetInsertBinlogSize())
	assert.EqualValues(t, 256, stats.GetStatsBinlogSize())
	assert.EqualValues(t, 64, stats.GetDeltaBinlogSize())
	assert.EqualValues(t, 5, stats.GetDeleteNumRows())
	assert.EqualValues(t, 1, stats.GetInsertBinlogCount())
	assert.EqualValues(t, 1, stats.GetDeltaBinlogCount())
	assert.EqualValues(t, 100, stats.GetTimestampFrom())
	assert.EqualValues(t, 200, stats.GetTimestampTo())
}

func TestUpdateStatusOperator_DroppedIsTerminal(t *testing.T) {
	meta, err := NewMemoryMeta(t)
	require.NoError(t, err)
	require.NoError(t, meta.AddSegment(context.TODO(), NewSegmentInfo(&datapb.SegmentInfo{
		ID:        1,
		State:     commonpb.SegmentState_Dropped,
		DroppedAt: 42,
	})))

	for _, target := range []commonpb.SegmentState{
		commonpb.SegmentState_Growing,
		commonpb.SegmentState_Sealed,
		commonpb.SegmentState_Flushing,
		commonpb.SegmentState_Flushed,
		commonpb.SegmentState_Importing,
	} {
		t.Run(target.String(), func(t *testing.T) {
			require.NoError(t, meta.UpdateSegmentsInfo(context.TODO(), UpdateStatusOperator(1, target)))
			segment := meta.GetSegment(context.TODO(), 1)
			require.Equal(t, commonpb.SegmentState_Dropped, segment.GetState())
			require.EqualValues(t, 42, segment.GetDroppedAt())
		})
	}
}

func TestV3CompactionAndL0RetryDedupNormalization(t *testing.T) {
	ctx := context.Background()
	prevStage := Params.DataCoordCfg.SegmentChangeEnabled.SwapTempValue("false")
	defer Params.DataCoordCfg.SegmentChangeEnabled.SwapTempValue(prevStage)

	mkBinlog := func(fieldID, logID, entries, mem int64) *datapb.FieldBinlog {
		return &datapb.FieldBinlog{
			FieldID: fieldID,
			Format:  "parquet",
			Binlogs: []*datapb.Binlog{{LogID: logID, EntriesNum: entries, MemorySize: mem}},
		}
	}

	t.Run("Flushed V3 preserves Deltalogs for L0 retry dedup and Dropped V3 clears Deltalogs", func(t *testing.T) {
		m, err := NewMemoryMeta(t)
		require.NoError(t, err)
		m.AddCollection(&CollectionInfo{ID: 1, Schema: NewTestSchema()})
		seg := NewSegmentInfo(&datapb.SegmentInfo{
			ID:             100,
			CollectionID:   1,
			PartitionID:    2,
			InsertChannel:  "ch-1",
			State:          commonpb.SegmentState_Flushed,
			StorageVersion: storage.StorageV3,
			ManifestPath:   `{"ver":1,"base_path":"files/insert_log/1/2/100"}`,
			NumOfRows:      100,
			Binlogs:        []*datapb.FieldBinlog{mkBinlog(100, 1, 100, 1024)},
			Statslogs:      []*datapb.FieldBinlog{mkBinlog(100, 2, 100, 128)},
			Bm25Statslogs:  []*datapb.FieldBinlog{mkBinlog(101, 3, 100, 64)},
		})
		require.NoError(t, m.AddSegment(ctx, seg))

		stored := m.GetSegment(ctx, 100)
		require.NotNil(t, stored)
		assert.Nil(t, stored.GetBinlogs())
		assert.Nil(t, stored.GetStatslogs())
		assert.Nil(t, stored.GetBm25Statslogs())

		// First L0 compaction adds deltalog (logID=77, 15 deletes).
		delta := []*datapb.FieldBinlog{mkBinlog(0, 77, 15, 256)}
		require.NoError(t, m.UpdateSegmentsInfo(ctx, AddL0DeltalogsOperator(100, delta)))

		afterFirst := m.GetSegment(ctx, 100)
		require.Len(t, afterFirst.GetDeltalogs(), 1, "Flushed V3 must keep Deltalogs in memory for L0 retry dedup")
		assert.EqualValues(t, 15, afterFirst.GetStats().GetDeleteNumRows())
		assert.EqualValues(t, 1, afterFirst.GetStats().GetDeltaBinlogCount())

		// Retrying the same L0 deltalog batch is deduplicated; DeleteNumRows is NOT double-counted.
		require.NoError(t, m.UpdateSegmentsInfo(ctx, AddL0DeltalogsOperator(100, delta)))
		afterRetry := m.GetSegment(ctx, 100)
		assert.EqualValues(t, 15, afterRetry.GetStats().GetDeleteNumRows())
		assert.EqualValues(t, 1, afterRetry.GetStats().GetDeltaBinlogCount())

		// Transitioning to Dropped clears Deltalogs in memory.
		require.NoError(t, m.UpdateSegmentsInfo(ctx, UpdateStatusOperator(100, commonpb.SegmentState_Dropped)))
		afterDrop := m.GetSegment(ctx, 100)
		assert.Nil(t, afterDrop.GetDeltalogs())
	})

	t.Run("CompleteSortCompactionMutation leaves zero residual V3 binlogs in MetaStore", func(t *testing.T) {
		m, err := NewMemoryMeta(t)
		require.NoError(t, err)
		schema := NewTestSchema()
		m.AddCollection(&CollectionInfo{ID: 1, Schema: schema})
		inSeg := NewSegmentInfo(&datapb.SegmentInfo{
			ID:             201,
			CollectionID:   1,
			PartitionID:    2,
			InsertChannel:  "ch-1",
			State:          commonpb.SegmentState_Flushed,
			Level:          datapb.SegmentLevel_L1,
			StorageVersion: storage.StorageV3,
			ManifestPath:   `{"ver":1,"base_path":"files/insert_log/1/2/201"}`,
			NumOfRows:      50,
			Deltalogs:      []*datapb.FieldBinlog{mkBinlog(0, 88, 5, 64)},
		})
		require.NoError(t, m.AddSegment(ctx, inSeg))

		task := &datapb.CompactionTask{
			PlanID:        1001,
			CollectionID:  1,
			PartitionID:   2,
			Channel:       "ch-1",
			Type:          datapb.CompactionType_SortCompaction,
			InputSegments: []int64{201},
			Schema:        schema,
		}
		res := &datapb.CompactionPlanResult{
			PlanID: 1001,
			Type:   datapb.CompactionType_SortCompaction,
			Segments: []*datapb.CompactionSegment{{
				SegmentID:           202,
				NumOfRows:           50,
				StorageVersion:      storage.StorageV3,
				Manifest:            `{"ver":1,"base_path":"files/insert_log/1/2/202"}`,
				IsSorted:            true,
				InsertLogs:          []*datapb.FieldBinlog{mkBinlog(100, 11, 50, 512)},
				Field2StatslogPaths: []*datapb.FieldBinlog{mkBinlog(100, 12, 50, 64)},
				Bm25Logs:            []*datapb.FieldBinlog{mkBinlog(101, 13, 50, 32)},
				TextStatsLogs: map[int64]*datapb.TextIndexStats{
					100: {FieldID: 100, BuildID: 99, Files: []string{"files/insert_log/1/2/202/_stats/text_index.100/text.bin"}},
				},
			}},
		}

		_, err = m.CompleteSortCompactionMutation(task, res)
		require.NoError(t, err)

		out := m.GetSegment(ctx, 202)
		require.NotNil(t, out)
		assert.Nil(t, out.GetBinlogs())
		assert.Nil(t, out.GetStatslogs())
		assert.Nil(t, out.GetBm25Statslogs())
		require.Contains(t, out.GetTextStatsLogs(), int64(100))
		assert.Nil(t, out.GetTextStatsLogs()[100].GetFiles())
		assert.EqualValues(t, 99, out.GetTextStatsLogs()[100].GetBuildID())

		droppedIn := m.GetSegment(ctx, 201)
		require.NotNil(t, droppedIn)
		assert.Equal(t, commonpb.SegmentState_Dropped, droppedIn.GetState())
		assert.Nil(t, droppedIn.GetDeltalogs())
	})

	t.Run("completeMixCompactionMutation leaves zero residual V3 binlogs in MetaStore", func(t *testing.T) {
		m, err := NewMemoryMeta(t)
		require.NoError(t, err)
		schema := NewTestSchema()
		m.AddCollection(&CollectionInfo{ID: 1, Schema: schema})
		for _, id := range []int64{301, 302} {
			require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
				ID:             id,
				CollectionID:   1,
				PartitionID:    2,
				InsertChannel:  "ch-1",
				State:          commonpb.SegmentState_Flushed,
				Level:          datapb.SegmentLevel_L1,
				StorageVersion: storage.StorageV3,
				ManifestPath:   fmt.Sprintf(`{"ver":1,"base_path":"files/insert_log/1/2/%d"}`, id),
				NumOfRows:      25,
				Deltalogs:      []*datapb.FieldBinlog{mkBinlog(0, id+1000, 2, 32)},
			})))
		}

		task := &datapb.CompactionTask{
			PlanID:        1002,
			CollectionID:  1,
			PartitionID:   2,
			Channel:       "ch-1",
			Type:          datapb.CompactionType_MixCompaction,
			InputSegments: []int64{301, 302},
			Schema:        schema,
		}
		res := &datapb.CompactionPlanResult{
			PlanID: 1002,
			Type:   datapb.CompactionType_MixCompaction,
			Segments: []*datapb.CompactionSegment{{
				SegmentID:           303,
				NumOfRows:           50,
				StorageVersion:      storage.StorageV3,
				Manifest:            `{"ver":1,"base_path":"files/insert_log/1/2/303"}`,
				InsertLogs:          []*datapb.FieldBinlog{mkBinlog(100, 21, 50, 1024)},
				Field2StatslogPaths: []*datapb.FieldBinlog{mkBinlog(100, 22, 50, 128)},
				Bm25Logs:            []*datapb.FieldBinlog{mkBinlog(101, 23, 50, 64)},
			}},
		}

		_, err = m.completeMixCompactionMutation(task, res)
		require.NoError(t, err)

		out := m.GetSegment(ctx, 303)
		require.NotNil(t, out)
		assert.Nil(t, out.GetBinlogs())
		assert.Nil(t, out.GetStatslogs())
		assert.Nil(t, out.GetBm25Statslogs())

		for _, id := range []int64{301, 302} {
			dropped := m.GetSegment(ctx, id)
			require.NotNil(t, dropped)
			assert.Equal(t, commonpb.SegmentState_Dropped, dropped.GetState())
			assert.Nil(t, dropped.GetDeltalogs())
		}
	})

	t.Run("CompleteBumpSchemaVersionCompactionMutation legacy InsertLogs replay stays idempotent without DataVersion bumps", func(t *testing.T) {
		m, err := NewMemoryMeta(t)
		require.NoError(t, err)
		schema := NewTestSchema()
		schema.Version = 3
		m.AddCollection(&CollectionInfo{ID: 1, Schema: schema})

		currentManifest := packed.MarshalManifestPath("/data/segments/401", 10)
		resultManifest := packed.MarshalManifestPath("/data/segments/401", 12)
		require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
			ID:             401,
			CollectionID:   1,
			PartitionID:    2,
			InsertChannel:  "ch-1",
			State:          commonpb.SegmentState_Flushed,
			Level:          datapb.SegmentLevel_L1,
			StorageVersion: storage.StorageV3,
			ManifestPath:   currentManifest,
			SchemaVersion:  1,
			NumOfRows:      5,
			Binlogs: []*datapb.FieldBinlog{
				{FieldID: 0, ChildFields: []int64{0, 1, 100}, Binlogs: []*datapb.Binlog{{LogID: 10000, EntriesNum: 5, MemorySize: 1024}}},
			},
			Stats: &datapb.Statistics{
				InsertBinlogSize:  1024,
				InsertBinlogCount: 1,
				LoadResource: &datapb.LoadResourceStatistics{
					ColumnGroups: []*datapb.ColumnGroupStatistics{
						{GroupId: 0, FieldIds: []int64{0, 1, 100}, MemorySize: 1024},
					},
				},
			},
		})))
		require.Empty(t, m.GetSegment(ctx, 401).GetBinlogs(), "cached V3 Binlogs must be cleared post-publish")

		task := &datapb.CompactionTask{
			InputSegments: []int64{401},
			Type:          datapb.CompactionType_BumpSchemaVersionCompaction,
			Schema:        schema,
		}
		result := &datapb.CompactionPlanResult{
			Segments: []*datapb.CompactionSegment{{
				SegmentID: 401,
				NumOfRows: 5,
				InsertLogs: []*datapb.FieldBinlog{
					{FieldID: 101, ChildFields: []int64{101}, Binlogs: []*datapb.Binlog{{LogID: 10001, EntriesNum: 5, MemorySize: 256}}},
				},
				Manifest:       resultManifest,
				BaseManifest:   currentManifest,
				StorageVersion: storage.StorageV3,
				Stats:          &datapb.Statistics{InsertBinlogSize: 256, InsertBinlogCount: 1},
			}},
		}

		first, err := m.CompleteBumpSchemaVersionCompactionMutation(task, result)
		require.NoError(t, err)
		require.Len(t, first, 1)
		firstDV := first[0].GetDataVersion()
		assert.Empty(t, m.GetSegment(ctx, 401).GetBinlogs())
		assert.Len(t, m.GetSegment(ctx, 401).GetStats().GetLoadResource().GetColumnGroups(), 2)

		// Consecutive replay of the identical result must NOT bump DataVersion.
		replayed, err := m.CompleteBumpSchemaVersionCompactionMutation(task, result)
		require.NoError(t, err)
		require.Len(t, replayed, 1)
		assert.Equal(t, firstDV, replayed[0].GetDataVersion())
		assert.Equal(t, firstDV, m.GetSegment(ctx, 401).GetDataVersion())
		assert.Empty(t, m.GetSegment(ctx, 401).GetBinlogs())
	})
}

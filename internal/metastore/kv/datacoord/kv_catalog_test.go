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

package datacoord

import (
	"context"
	"fmt"
	"log"
	"math/rand"
	"os"
	"path"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"golang.org/x/exp/maps"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	etcdkv "github.com/milvus-io/milvus/internal/kv/etcd"
	"github.com/milvus-io/milvus/internal/kv/mocks"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/model"
	basekv "github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/etcd"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type snapshotExportJobMetaKV struct {
	basekv.MetaKv

	mu        sync.Mutex
	values    map[string]string
	saveErr   error
	walkErr   error
	removeErr error
}

func newSnapshotExportJobMetaKV() *snapshotExportJobMetaKV {
	return &snapshotExportJobMetaKV{values: make(map[string]string)}
}

func (m *snapshotExportJobMetaKV) Save(_ context.Context, key, value string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.saveErr != nil {
		return m.saveErr
	}
	m.values[key] = value
	return nil
}

func (m *snapshotExportJobMetaKV) WalkWithPrefix(
	_ context.Context,
	prefix string,
	_ int,
	fn func([]byte, []byte) error,
) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.walkErr != nil {
		return m.walkErr
	}
	keys := make([]string, 0, len(m.values))
	for key := range m.values {
		if strings.HasPrefix(key, prefix) {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	for _, key := range keys {
		if err := fn([]byte(key), []byte(m.values[key])); err != nil {
			return err
		}
	}
	return nil
}

func (m *snapshotExportJobMetaKV) Remove(_ context.Context, key string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.removeErr != nil {
		return m.removeErr
	}
	delete(m.values, key)
	return nil
}

var (
	logID        = int64(99)
	collectionID = int64(2)
	partitionID  = int64(1)
	segmentID    = int64(1)
	segmentID2   = int64(11)
	fieldID      = int64(1)
	rootPath     = "a"

	k1 = buildFieldBinlogPath(collectionID, partitionID, segmentID, fieldID)
	k2 = buildFieldDeltalogPath(collectionID, partitionID, segmentID, fieldID)
	k3 = buildFieldStatslogPath(collectionID, partitionID, segmentID, fieldID)
	k4 = buildSegmentPath(collectionID, partitionID, segmentID2)
	k5 = buildSegmentPath(collectionID, partitionID, segmentID)
	k6 = buildFieldBinlogPath(collectionID, partitionID, segmentID2, fieldID)
	k7 = buildFieldDeltalogPath(collectionID, partitionID, segmentID2, fieldID)
	k8 = buildFieldStatslogPath(collectionID, partitionID, segmentID2, fieldID)
	k9 = buildStatsTaskKey(10000)

	keys = map[string]struct{}{
		k1: {},
		k2: {},
		k3: {},
		k4: {},
		k5: {},
		k6: {},
		k7: {},
		k8: {},
		k9: {},
	}

	invalidSegment = &datapb.SegmentInfo{
		ID:           segmentID,
		CollectionID: collectionID,
		PartitionID:  partitionID,
		NumOfRows:    100,
		State:        commonpb.SegmentState_Flushed,
		Binlogs: []*datapb.FieldBinlog{
			{
				FieldID: 1,
				Binlogs: []*datapb.Binlog{
					{
						EntriesNum: 5,
						LogPath:    "badpath",
					},
				},
			},
		},
	}

	binlogs = []*datapb.FieldBinlog{
		{
			FieldID: 1,
			Binlogs: []*datapb.Binlog{
				{
					EntriesNum: 5,
					LogID:      logID,
				},
			},
		},
	}

	deltalogs = []*datapb.FieldBinlog{
		{
			FieldID: 1,
			Binlogs: []*datapb.Binlog{
				{
					EntriesNum: 5,
					LogID:      logID,
				},
			},
		},
	}
	statslogs = []*datapb.FieldBinlog{
		{
			FieldID: 1,
			Binlogs: []*datapb.Binlog{
				{
					EntriesNum: 5,
					LogID:      logID,
				},
			},
		},
	}

	segment1 = &datapb.SegmentInfo{
		ID:           segmentID,
		CollectionID: collectionID,
		PartitionID:  partitionID,
		NumOfRows:    100,
		State:        commonpb.SegmentState_Flushed,
		Binlogs:      binlogs,
		Deltalogs:    deltalogs,
		Statslogs:    statslogs,
	}
)

func Test_ListSegments(t *testing.T) {
	t.Run("load failed", func(t *testing.T) {
		metakv := mocks.NewMetaKv(t)
		metakv.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(errors.New("error"))

		catalog := NewCatalog(metakv, rootPath, "")
		ret, err := catalog.ListSegments(context.TODO(), collectionID)
		assert.Nil(t, ret)
		assert.Error(t, err)
	})

	verifySegments := func(t *testing.T, logID int64, ret []*datapb.SegmentInfo) {
		assert.Equal(t, 1, len(ret))
		segment := ret[0]
		assert.Equal(t, segmentID, segment.ID)
		assert.Equal(t, collectionID, segment.CollectionID)
		assert.Equal(t, partitionID, segment.PartitionID)

		assert.Equal(t, 1, len(segment.Binlogs))
		assert.Equal(t, fieldID, segment.Binlogs[0].FieldID)
		assert.Equal(t, 1, len(segment.Binlogs[0].Binlogs))
		assert.Equal(t, logID, segment.Binlogs[0].Binlogs[0].LogID)
		// set log path to empty and only store log id
		assert.Equal(t, "", segment.Binlogs[0].Binlogs[0].LogPath)

		assert.Equal(t, 1, len(segment.Deltalogs))
		assert.Equal(t, fieldID, segment.Deltalogs[0].FieldID)
		assert.Equal(t, 1, len(segment.Deltalogs[0].Binlogs))
		assert.Equal(t, logID, segment.Deltalogs[0].Binlogs[0].LogID)
		// set log path to empty and only store log id
		assert.Equal(t, "", segment.Deltalogs[0].Binlogs[0].LogPath)

		assert.Equal(t, 1, len(segment.Statslogs))
		assert.Equal(t, fieldID, segment.Statslogs[0].FieldID)
		assert.Equal(t, 1, len(segment.Statslogs[0].Binlogs))
		assert.Equal(t, logID, segment.Statslogs[0].Binlogs[0].LogID)
		// set log path to empty and only store log id
		assert.Equal(t, "", segment.Statslogs[0].Binlogs[0].LogPath)
	}

	t.Run("test compatibility", func(t *testing.T) {
		segBytes, err := proto.Marshal(segment1)
		assert.NoError(t, err)

		metakv := mocks.NewMetaKv(t)
		metakv.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, s string, i int, f func([]byte, []byte) error) error {
			if strings.HasPrefix(k5, s) {
				return f([]byte(k5), segBytes)
			}
			return nil
		})

		catalog := NewCatalog(metakv, rootPath, "")
		ret, err := catalog.ListSegments(context.TODO(), collectionID)
		assert.NotNil(t, ret)
		assert.NoError(t, err)

		verifySegments(t, logID, ret)
	})

	t.Run("test compatibility with stats task", func(t *testing.T) {
		metakv := mocks.NewMetaKv(t)
		metakv.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, s string, i int, f func([]byte, []byte) error) error {
			if strings.HasPrefix(k9, path.Join(s)) {
				return f([]byte(k9), nil)
			}
			return nil
		})

		catalog := NewCatalog(metakv, rootPath, "")
		ret, err := catalog.ListSegments(context.TODO(), collectionID)
		assert.NotNil(t, ret)
		assert.NoError(t, err)
		assert.Zero(t, len(ret))
	})

	t.Run("list successfully", func(t *testing.T) {
		var savedKvs map[string]string

		metakv := mocks.NewMetaKv(t)
		metakv.EXPECT().MultiSave(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, m map[string]string) error {
			savedKvs = m
			return nil
		})

		catalog := NewCatalog(metakv, rootPath, "")
		err := catalog.AddSegment(context.TODO(), segment1)
		assert.NoError(t, err)

		metakv.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, s string, i int, f func([]byte, []byte) error) error {
			if strings.HasPrefix(k5, s) {
				return f([]byte(k5), []byte(savedKvs[k5]))
			}

			if strings.HasPrefix(k1, s) {
				return f([]byte(k1), []byte(savedKvs[k1]))
			}

			if strings.HasPrefix(k2, s) {
				return f([]byte(k2), []byte(savedKvs[k2]))
			}
			if strings.HasPrefix(k3, s) {
				return f([]byte(k3), []byte(savedKvs[k3]))
			}
			// return empty bm25log list
			if strings.HasPrefix(s, SegmentBM25logPathPrefix) {
				return nil
			}
			return errors.New("should not reach here")
		})

		ret, err := catalog.ListSegments(context.TODO(), collectionID)
		assert.NotNil(t, ret)
		assert.NoError(t, err)

		verifySegments(t, logID, ret)
	})
}

func TestCatalogListSegments_ExtractsJsonStatsRelativePaths(t *testing.T) {
	segment := &datapb.SegmentInfo{
		ID:           segmentID,
		CollectionID: collectionID,
		PartitionID:  partitionID,
		JsonKeyStats: map[int64]*datapb.JsonKeyStats{
			100: {
				FieldID:                100,
				BuildID:                10,
				Version:                2,
				JsonKeyStatsDataFormat: 3,
				Files: []string{
					"files/json_stats/3/10/2/2/1/1/100/meta.json",
					"files/json_stats/3/10/2/2/1/1/100/shared_key_index/.managed.json_0",
				},
			},
			101: {
				FieldID: 101,
				Files: []string{
					"files/insert_log/2/1/1/_stats/json_stats.101/shredding_data/data.parquet",
				},
			},
		},
	}
	segBytes, err := proto.Marshal(segment)
	assert.NoError(t, err)

	metakv := mocks.NewMetaKv(t)
	metakv.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		RunAndReturn(func(ctx context.Context, prefix string, paginationSize int, f func([]byte, []byte) error) error {
			return f([]byte(k5), segBytes)
		})

	catalog := NewCatalog(metakv, rootPath, "")
	segments, err := catalog.listSegments(context.Background(), collectionID)
	assert.NoError(t, err)
	assert.Len(t, segments, 1)

	assert.Equal(t, []string{
		"meta.json",
		"shared_key_index/.managed.json_0",
	}, segments[0].GetJsonKeyStats()[100].GetFiles())
	assert.Equal(t, []string{
		"shredding_data/data.parquet",
	}, segments[0].GetJsonKeyStats()[101].GetFiles())
}

func Test_AddSegments(t *testing.T) {
	t.Run("generate binlog kvs failed", func(t *testing.T) {
		metakv := mocks.NewMetaKv(t)
		metakv.EXPECT().MultiSave(mock.Anything, mock.Anything).Return(errors.New("error")).Maybe()

		catalog := NewCatalog(metakv, rootPath, "")

		err := catalog.AddSegment(context.TODO(), invalidSegment)
		assert.Error(t, err)
	})

	t.Run("save error", func(t *testing.T) {
		metakv := mocks.NewMetaKv(t)
		metakv.EXPECT().MultiSave(mock.Anything, mock.Anything).Return(errors.New("error"))

		catalog := NewCatalog(metakv, rootPath, "")
		err := catalog.AddSegment(context.TODO(), segment1)
		assert.Error(t, err)
	})

	t.Run("save successfully", func(t *testing.T) {
		savedKvs := make(map[string]string)
		metakv := mocks.NewMetaKv(t)
		metakv.EXPECT().MultiSave(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, m map[string]string) error {
			savedKvs = m
			return nil
		})
		metakv.EXPECT().Load(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, s string) (string, error) {
			if v, ok := savedKvs[s]; ok {
				return v, nil
			}
			return "", errors.New("key not found")
		})

		catalog := NewCatalog(metakv, rootPath, "")
		err := catalog.AddSegment(context.TODO(), segment1)
		assert.NoError(t, err)
		adjustedSeg, err := catalog.LoadFromSegmentPath(context.TODO(), segment1.CollectionID, segment1.PartitionID, segment1.ID)
		assert.NoError(t, err)
		// Check that num of rows is corrected from 100 to 5.
		assert.Equal(t, int64(100), segment1.GetNumOfRows())
		assert.Equal(t, int64(5), adjustedSeg.GetNumOfRows())

		_, ok := savedKvs[k4]
		assert.False(t, ok)
		assert.Equal(t, 4, len(savedKvs))
		verifySavedKvsForSegment(t, savedKvs)
	})

	t.Run("no need to store log path", func(t *testing.T) {
		metakv := mocks.NewMetaKv(t)
		catalog := NewCatalog(metakv, rootPath, "")

		validFieldBinlog := []*datapb.FieldBinlog{{
			FieldID: 1,
			Binlogs: []*datapb.Binlog{
				{
					LogID:   1,
					LogPath: "",
				},
			},
		}}

		invalidFieldBinlog := []*datapb.FieldBinlog{{
			FieldID: 1,
			Binlogs: []*datapb.Binlog{
				{
					LogID:   1,
					LogPath: "no need to store",
				},
			},
		}}

		segment := &datapb.SegmentInfo{
			ID:           segmentID,
			CollectionID: collectionID,
			PartitionID:  partitionID,
			NumOfRows:    100,
			State:        commonpb.SegmentState_Flushed,
		}

		segment.Statslogs = invalidFieldBinlog
		err := catalog.AddSegment(context.TODO(), segment)
		assert.Error(t, err)
		segment.Statslogs = validFieldBinlog

		segment.Binlogs = invalidFieldBinlog
		err = catalog.AddSegment(context.TODO(), segment)
		assert.Error(t, err)
		segment.Binlogs = validFieldBinlog

		segment.Deltalogs = invalidFieldBinlog
		err = catalog.AddSegment(context.TODO(), segment)
		assert.Error(t, err)
	})
}

func Test_AlterSegments(t *testing.T) {
	t.Run("generate binlog kvs failed", func(t *testing.T) {
		metakv := mocks.NewMetaKv(t)
		metakv.EXPECT().MultiSave(mock.Anything, mock.Anything).Return(errors.New("error")).Maybe()

		catalog := NewCatalog(metakv, rootPath, "")
		err := catalog.AlterSegments(context.TODO(), []*datapb.SegmentInfo{invalidSegment}, metastore.BinlogsIncrement{
			Segment: invalidSegment,
		})
		assert.Error(t, err)
	})

	t.Run("save error", func(t *testing.T) {
		metakv := mocks.NewMetaKv(t)
		metakv.EXPECT().MultiSave(mock.Anything, mock.Anything).Return(errors.New("error"))

		catalog := NewCatalog(metakv, rootPath, "")
		err := catalog.AlterSegments(context.TODO(), []*datapb.SegmentInfo{segment1})

		assert.Error(t, err)
	})

	t.Run("save successfully", func(t *testing.T) {
		var savedKvs map[string]string
		metakv := mocks.NewMetaKv(t)
		metakv.EXPECT().MultiSave(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, m map[string]string) error {
			savedKvs = m
			return nil
		})

		catalog := NewCatalog(metakv, rootPath, "")
		err := catalog.AlterSegments(context.TODO(), []*datapb.SegmentInfo{})
		assert.NoError(t, err)

		err = catalog.AlterSegments(context.TODO(), []*datapb.SegmentInfo{segment1}, metastore.BinlogsIncrement{
			Segment: segment1,
		})
		assert.NoError(t, err)

		_, ok := savedKvs[k4]
		assert.False(t, ok)
		assert.Equal(t, 4, len(savedKvs))
		verifySavedKvsForSegment(t, savedKvs)
	})

	t.Run("save successfully with update mask", func(t *testing.T) {
		var savedKvs map[string]string
		metakv := mocks.NewMetaKv(t)
		metakv.EXPECT().MultiSave(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, m map[string]string) error {
			savedKvs = m
			return nil
		})

		catalog := NewCatalog(metakv, rootPath, "")
		err := catalog.AlterSegments(context.TODO(), []*datapb.SegmentInfo{segment1}, metastore.BinlogsIncrement{
			Segment: segment1,
			UpdateMask: metastore.BinlogsUpdateMask{
				WithoutBinlogs:       true,
				WithoutDeltalogs:     true,
				WithoutStatslogs:     true,
				WithoutBm25Statslogs: true,
			},
		})
		assert.NoError(t, err)
		assert.Equal(t, 1, len(savedKvs))
	})

	// V3 segments persist paths via the LOON manifest. AlterSegments must
	// emit ONLY the segment KV — no per-FieldBinlog binlog/deltalog/statslog
	// KVs. The V2 "save successfully" subtest above writes 4 KVs (1 seg + 3
	// binlog) for the same fixture; this V3 variant must write exactly 1.
	t.Run("v3 segment skips per-FieldBinlog KVs", func(t *testing.T) {
		var savedKvs map[string]string
		metakv := mocks.NewMetaKv(t)
		metakv.EXPECT().MultiSave(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, m map[string]string) error {
			savedKvs = m
			return nil
		})

		v3Segment := proto.Clone(segment1).(*datapb.SegmentInfo)
		v3Segment.ManifestPath = "test://manifest/path@1"

		catalog := NewCatalog(metakv, rootPath, "")
		err := catalog.AlterSegments(context.TODO(), []*datapb.SegmentInfo{v3Segment}, metastore.BinlogsIncrement{
			Segment: v3Segment,
		})
		assert.NoError(t, err)

		// Exactly the segment KV — no per-FieldBinlog persistence for V3.
		assert.Equal(t, 1, len(savedKvs))
		segKey := buildSegmentPath(v3Segment.CollectionID, v3Segment.PartitionID, v3Segment.ID)
		_, ok := savedKvs[segKey]
		assert.True(t, ok, "segment KV must still be written")

		for k := range savedKvs {
			assert.NotContains(t, k, SegmentBinlogPathPrefix, "no insert binlog KV for V3")
			assert.NotContains(t, k, SegmentDeltalogPathPrefix, "no delta binlog KV for V3")
			assert.NotContains(t, k, SegmentStatslogPathPrefix, "no stats binlog KV for V3")
		}

		// Verify by re-parsing the persisted segment KV:
		// 1. NumOfRows is unchanged: V3 skips ReCalcRowCount
		//    (binlogs[0].Binlogs has 5 entries but the segment reports
		//    100; the V2 path would correct down to 5).
		// 2. Binlogs/Statslogs/Deltalogs/Bm25Statslogs are empty on the
		//    persisted proto — resetBinlogFields runs before serialization
		//    for every segment, and the V3 path emits no per-FieldBinlog
		//    KVs to compensate, so on reload these arrays will be nil.
		//    SegmentInfo.Stats is the only source of aggregate metrics.
		persisted := &datapb.SegmentInfo{}
		require.NoError(t, proto.Unmarshal([]byte(savedKvs[segKey]), persisted))
		assert.EqualValues(t, 100, persisted.GetNumOfRows(), "V3 must skip array-based row-count reconciliation")
		assert.Empty(t, persisted.GetBinlogs(), "V3 persisted SegmentInfo must have empty Binlogs")
		assert.Empty(t, persisted.GetStatslogs(), "V3 persisted SegmentInfo must have empty Statslogs")
		assert.Empty(t, persisted.GetDeltalogs(), "V3 persisted SegmentInfo must have empty Deltalogs")
		assert.Empty(t, persisted.GetBm25Statslogs(), "V3 persisted SegmentInfo must have empty Bm25Statslogs")
	})

	t.Run("save large ops successfully", func(t *testing.T) {
		savedKvs := make(map[string]string)
		opGroupCount := 0
		metakv := mocks.NewMetaKv(t)
		metakv.EXPECT().MultiSave(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, m map[string]string) error {
			maps.Copy(savedKvs, m)
			opGroupCount++
			return nil
		})
		metakv.EXPECT().Load(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, s string) (string, error) {
			if v, ok := savedKvs[s]; ok {
				return v, nil
			}
			return "", errors.New("key not found")
		})

		catalog := NewCatalog(metakv, rootPath, "")
		err := catalog.AlterSegments(context.TODO(), []*datapb.SegmentInfo{})
		assert.NoError(t, err)

		binlogXL := make([]*datapb.FieldBinlog, 0, 255)
		for i := 0; i < 255; i++ {
			binlogXL = append(binlogXL, &datapb.FieldBinlog{
				FieldID: int64(i),
				Binlogs: []*datapb.Binlog{
					{
						EntriesNum: 5,
						LogID:      logID,
					},
				},
			})
		}

		segmentXL := &datapb.SegmentInfo{
			ID:           segmentID,
			CollectionID: collectionID,
			PartitionID:  partitionID,
			NumOfRows:    100,
			State:        commonpb.SegmentState_Flushed,
			Binlogs:      binlogXL,
			Deltalogs:    deltalogs,
			Statslogs:    statslogs,
		}

		err = catalog.AlterSegments(context.TODO(), []*datapb.SegmentInfo{segmentXL},
			metastore.BinlogsIncrement{
				Segment: segmentXL,
			})
		assert.NoError(t, err)
		assert.Equal(t, 255+3, len(savedKvs))
		assert.Equal(t, 5, opGroupCount)

		adjustedSeg, err := catalog.LoadFromSegmentPath(context.TODO(), segmentXL.CollectionID, segmentXL.PartitionID, segmentXL.ID)
		assert.NoError(t, err)
		// Check that num of rows is corrected from 100 to 1275.
		assert.Equal(t, int64(100), segmentXL.GetNumOfRows())
		assert.Equal(t, int64(5), adjustedSeg.GetNumOfRows())
	})

	t.Run("invalid log id", func(t *testing.T) {
		metakv := mocks.NewMetaKv(t)
		catalog := NewCatalog(metakv, rootPath, "")

		segment := &datapb.SegmentInfo{
			ID:           segmentID,
			CollectionID: collectionID,
			PartitionID:  partitionID,
			NumOfRows:    100,
			State:        commonpb.SegmentState_Flushed,
		}

		invalidLogWithZeroLogID := []*datapb.FieldBinlog{{
			FieldID: 1,
			Binlogs: []*datapb.Binlog{
				{
					LogID:   0,
					LogPath: "mock_log_path",
				},
			},
		}}

		segment.Statslogs = invalidLogWithZeroLogID
		err := catalog.AlterSegments(context.TODO(), []*datapb.SegmentInfo{segment}, metastore.BinlogsIncrement{Segment: segment})
		assert.Error(t, err)
		t.Logf("%v", err)

		segment.Deltalogs = invalidLogWithZeroLogID
		err = catalog.AlterSegments(context.TODO(), []*datapb.SegmentInfo{segment}, metastore.BinlogsIncrement{Segment: segment})
		assert.Error(t, err)
		t.Logf("%v", err)

		segment.Binlogs = invalidLogWithZeroLogID
		err = catalog.AlterSegments(context.TODO(), []*datapb.SegmentInfo{segment}, metastore.BinlogsIncrement{Segment: segment})
		assert.Error(t, err)
		t.Logf("%v", err)
	})
}

func Test_DropSegment(t *testing.T) {
	t.Run("remove failed", func(t *testing.T) {
		metakv := mocks.NewMetaKv(t)
		metakv.EXPECT().MultiSaveAndRemoveWithPrefix(mock.Anything, mock.Anything, mock.Anything).Return(errors.New("error"))

		catalog := NewCatalog(metakv, rootPath, "")
		err := catalog.DropSegment(context.TODO(), segment1)
		assert.Error(t, err)
	})

	t.Run("remove successfully", func(t *testing.T) {
		removedKvs := make(map[string]struct{}, 0)
		metakv := mocks.NewMetaKv(t)
		metakv.EXPECT().MultiSaveAndRemoveWithPrefix(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, m map[string]string, s []string, p ...predicates.Predicate) error {
			for _, key := range s {
				removedKvs[key] = struct{}{}
			}
			return nil
		})

		catalog := NewCatalog(metakv, rootPath, "")
		err := catalog.DropSegment(context.TODO(), segment1)
		assert.NoError(t, err)

		segKey := buildSegmentPath(segment1.GetCollectionID(), segment1.GetPartitionID(), segment1.GetID())
		binlogPrefix := fmt.Sprintf("%s/%d/%d/%d/", SegmentBinlogPathPrefix, segment1.GetCollectionID(), segment1.GetPartitionID(), segment1.GetID())
		deltalogPrefix := fmt.Sprintf("%s/%d/%d/%d/", SegmentDeltalogPathPrefix, segment1.GetCollectionID(), segment1.GetPartitionID(), segment1.GetID())
		statelogPrefix := fmt.Sprintf("%s/%d/%d/%d/", SegmentStatslogPathPrefix, segment1.GetCollectionID(), segment1.GetPartitionID(), segment1.GetID())
		bm25logPrefix := fmt.Sprintf("%s/%d/%d/%d/", SegmentBM25logPathPrefix, segment1.GetCollectionID(), segment1.GetPartitionID(), segment1.GetID())

		assert.Equal(t, 5, len(removedKvs))
		for _, k := range []string{segKey, binlogPrefix, deltalogPrefix, statelogPrefix, bm25logPrefix} {
			_, ok := removedKvs[k]
			assert.True(t, ok)
		}
	})
}

func Test_SaveDroppedSegmentsInBatch_SaveError(t *testing.T) {
	txn := mocks.NewMetaKv(t)
	txn.EXPECT().MultiSave(mock.Anything, mock.Anything).Return(errors.New("mock error"))

	catalog := NewCatalog(txn, rootPath, "")
	segments := []*datapb.SegmentInfo{
		{
			ID:           1,
			CollectionID: 1000,
		},
	}
	err := catalog.SaveDroppedSegmentsInBatch(context.TODO(), segments)
	assert.Error(t, err)
}

func Test_SaveDroppedSegmentsInBatch_MultiSave(t *testing.T) {
	var (
		count  = 0
		kvSize = 0
	)
	txn := mocks.NewMetaKv(t)
	txn.EXPECT().
		MultiSave(mock.Anything, mock.Anything).
		Run(func(ctx context.Context, kvs map[string]string) {
			count++
			kvSize += len(kvs)
		}).
		Return(nil)

	catalog := NewCatalog(txn, rootPath, "")

	// no segments
	{
		var segments []*datapb.SegmentInfo
		err := catalog.SaveDroppedSegmentsInBatch(context.TODO(), segments)
		assert.NoError(t, err)
		assert.Equal(t, 0, count)
		assert.Equal(t, 0, kvSize)
	}

	// testing for no splitting
	{
		segments1 := []*datapb.SegmentInfo{
			{
				ID:           1,
				CollectionID: 1000,
				PartitionID:  100,
			},
		}

		err := catalog.SaveDroppedSegmentsInBatch(context.TODO(), segments1)
		assert.NoError(t, err)
		assert.Equal(t, 1, count)
		assert.Equal(t, 1, kvSize)
	}

	// testing for reaching max operation
	{
		segments2 := make([]*datapb.SegmentInfo, 129)
		for i := 0; i < 129; i++ {
			segments2[i] = &datapb.SegmentInfo{
				ID:           int64(i),
				CollectionID: 1000,
				PartitionID:  100,
			}
		}

		count = 0
		kvSize = 0
		err := catalog.SaveDroppedSegmentsInBatch(context.TODO(), segments2)
		assert.NoError(t, err)
		assert.Equal(t, 3, count)
		assert.Equal(t, 129, kvSize)
	}
}

func TestChannelCP(t *testing.T) {
	mockVChannel := "fake-by-dev-rootcoord-dml-1-testchannelcp-v0"
	mockPChannel := "fake-by-dev-rootcoord-dml-1"

	pos := &msgpb.MsgPosition{
		ChannelName: mockPChannel,
		MsgID:       []byte{},
		Timestamp:   1000,
	}
	k := buildChannelCPKey(mockVChannel)
	v, err := proto.Marshal(pos)
	assert.NoError(t, err)

	t.Run("ListChannelCheckpoint", func(t *testing.T) {
		txn := mocks.NewMetaKv(t)
		txn.EXPECT().Save(mock.Anything, mock.Anything, mock.Anything).Return(nil)
		catalog := NewCatalog(txn, rootPath, "")
		err := catalog.SaveChannelCheckpoint(context.TODO(), mockVChannel, pos)
		assert.NoError(t, err)

		txn.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, _ string, _ int, f func([]byte, []byte) error) error {
			return f([]byte(k), v)
		})
		res, err := catalog.ListChannelCheckpoint(context.TODO())
		assert.NoError(t, err)
		assert.True(t, len(res) > 0)
	})

	t.Run("ListChannelCheckpoint failed", func(t *testing.T) {
		txn := mocks.NewMetaKv(t)
		catalog := NewCatalog(txn, rootPath, "")
		txn.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(errors.New("mock error"))
		_, err = catalog.ListChannelCheckpoint(context.TODO())
		assert.Error(t, err)
	})

	t.Run("SaveChannelCheckpoint", func(t *testing.T) {
		txn := mocks.NewMetaKv(t)
		txn.EXPECT().Save(mock.Anything, mock.Anything, mock.Anything).Return(nil)
		catalog := NewCatalog(txn, rootPath, "")
		err := catalog.SaveChannelCheckpoint(context.TODO(), mockVChannel, pos)
		assert.NoError(t, err)
	})

	t.Run("SaveChannelCheckpoint failed", func(t *testing.T) {
		txn := mocks.NewMetaKv(t)
		catalog := NewCatalog(txn, rootPath, "")
		txn.EXPECT().Save(mock.Anything, mock.Anything, mock.Anything).Return(errors.New("mock error"))
		err = catalog.SaveChannelCheckpoint(context.TODO(), mockVChannel, &msgpb.MsgPosition{})
		assert.Error(t, err)
	})

	t.Run("SaveChannelCheckpoints", func(t *testing.T) {
		txn := mocks.NewMetaKv(t)
		txn.EXPECT().MultiSave(mock.Anything, mock.Anything).Return(nil)
		catalog := NewCatalog(txn, rootPath, "")
		err := catalog.SaveChannelCheckpoints(context.TODO(), []*msgpb.MsgPosition{pos})
		assert.NoError(t, err)
	})

	t.Run("SaveChannelCheckpoints failed", func(t *testing.T) {
		txn := mocks.NewMetaKv(t)
		catalog := NewCatalog(txn, rootPath, "")
		txn.EXPECT().MultiSave(mock.Anything, mock.Anything).Return(errors.New("mock error"))
		err = catalog.SaveChannelCheckpoints(context.TODO(), []*msgpb.MsgPosition{pos})
		assert.Error(t, err)
	})

	t.Run("DropChannelCheckpoint", func(t *testing.T) {
		txn := mocks.NewMetaKv(t)
		txn.EXPECT().Save(mock.Anything, mock.Anything, mock.Anything).Return(nil)
		catalog := NewCatalog(txn, rootPath, "")
		err := catalog.SaveChannelCheckpoint(context.TODO(), mockVChannel, pos)
		assert.NoError(t, err)

		txn.EXPECT().Remove(mock.Anything, mock.Anything).Return(nil)
		txn.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil)
		err = catalog.DropChannelCheckpoint(context.TODO(), mockVChannel)
		assert.NoError(t, err)
		res, err := catalog.ListChannelCheckpoint(context.TODO())
		assert.NoError(t, err)
		assert.True(t, len(res) == 0)
	})

	t.Run("DropChannelCheckpoint failed", func(t *testing.T) {
		txn := mocks.NewMetaKv(t)
		catalog := NewCatalog(txn, rootPath, "")
		txn.EXPECT().Remove(mock.Anything, mock.Anything).Return(errors.New("mock error"))
		err = catalog.DropChannelCheckpoint(context.TODO(), mockVChannel)
		assert.Error(t, err)
	})
}

func Test_MarkChannelAdded_SaveError(t *testing.T) {
	txn := mocks.NewMetaKv(t)
	txn.EXPECT().
		Save(mock.Anything, mock.Anything, mock.Anything).
		Return(errors.New("mock error"))

	catalog := NewCatalog(txn, rootPath, "")
	err := catalog.MarkChannelAdded(context.TODO(), "test_channel_1")
	assert.Error(t, err)
}

func Test_ChannelExists_LoadError(t *testing.T) {
	txn := etcdkv.NewEtcdKV(nil, "")
	loadErr := errors.New("mock error")
	load := mockey.Mock(mockey.GetMethod(txn, "Load")).Return("", loadErr).Build()
	defer load.UnPatch()

	catalog := NewCatalog(txn, rootPath, "")
	exists, err := catalog.ChannelExists(context.TODO(), "test_channel_1")
	assert.False(t, exists)
	require.ErrorIs(t, err, loadErr)
}

func Test_RemoveDroppedChannelFlags(t *testing.T) {
	txn := mocks.NewMetaKv(t)
	flags := map[string]string{
		"live_channel":     NonRemoveFlagTomestone,
		"legacy_channel_1": RemoveFlagTomestone,
		"legacy_channel_2": RemoveFlagTomestone,
	}
	txn.EXPECT().WalkWithPrefix(mock.Anything, ChannelRemovePrefix+"/", mock.Anything, mock.Anything).
		RunAndReturn(func(ctx context.Context, prefix string, _ int, fn func([]byte, []byte) error) error {
			for channel, value := range flags {
				// The walk reports keys under the meta root path.
				if err := fn([]byte(rootPath+"/"+prefix+channel), []byte(value)); err != nil {
					return err
				}
			}
			return nil
		})
	var removed []string
	txn.EXPECT().MultiRemove(mock.Anything, mock.Anything).
		RunAndReturn(func(ctx context.Context, keys []string) error {
			removed = append(removed, keys...)
			return nil
		})
	catalog := NewCatalog(txn, rootPath, "")

	count, err := catalog.RemoveDroppedChannelFlags(context.TODO())
	require.NoError(t, err)
	assert.Equal(t, 2, count)
	// Only the "removed" flags go; the live channel keeps its flag.
	assert.ElementsMatch(t, []string{
		buildChannelRemovePath("legacy_channel_1"),
		buildChannelRemovePath("legacy_channel_2"),
	}, removed)
}

func Test_DropChannel(t *testing.T) {
	txn := mocks.NewMetaKv(t)
	txn.EXPECT().Remove(mock.Anything, buildChannelRemovePath("ch1")).Return(nil).Once()
	catalog := NewCatalog(txn, rootPath, "")
	assert.NoError(t, catalog.DropChannel(context.TODO(), "ch1"))
}

func Test_RemoveDroppedChannelFlags_Error(t *testing.T) {
	t.Run("walk fails", func(t *testing.T) {
		txn := mocks.NewMetaKv(t)
		txn.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(errors.New("mock error"))
		catalog := NewCatalog(txn, rootPath, "")
		_, err := catalog.RemoveDroppedChannelFlags(context.TODO())
		assert.Error(t, err)
	})

	t.Run("remove fails", func(t *testing.T) {
		txn := mocks.NewMetaKv(t)
		txn.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).
			RunAndReturn(func(ctx context.Context, prefix string, _ int, fn func([]byte, []byte) error) error {
				return fn([]byte(prefix+"ch1"), []byte(RemoveFlagTomestone))
			})
		txn.EXPECT().MultiRemove(mock.Anything, []string{buildChannelRemovePath("ch1")}).Return(errors.New("mock error"))
		catalog := NewCatalog(txn, rootPath, "")
		_, err := catalog.RemoveDroppedChannelFlags(context.TODO())
		assert.Error(t, err)
	})
}

func Test_parseBinlogKey(t *testing.T) {
	catalog := NewCatalog(nil, "", "")

	t.Run("parse segment id fail", func(t *testing.T) {
		segmentID, err := catalog.parseBinlogKey("root/1/1/err/1")
		assert.Error(t, err)
		assert.Equal(t, int64(0), segmentID)
	})

	t.Run("test ok", func(t *testing.T) {
		segmentID, err := catalog.parseBinlogKey("root/1/1/1/1")
		assert.NoError(t, err)
		assert.Equal(t, int64(1), segmentID)
	})
}

func verifyBinlogs(t *testing.T, binlogBytes []byte) {
	binlogs := &datapb.FieldBinlog{}
	err := proto.Unmarshal(binlogBytes, binlogs)
	assert.NoError(t, err)
	assert.Equal(t, 1, len(binlogs.Binlogs))
	assert.Equal(t, int64(99), binlogs.Binlogs[0].GetLogID())
	assert.Equal(t, "", binlogs.Binlogs[0].GetLogPath())
}

func verifySegmentInfo(t *testing.T, segmentInfoBytes []byte) {
	segmentInfo := &datapb.SegmentInfo{}
	err := proto.Unmarshal(segmentInfoBytes, segmentInfo)
	assert.NoError(t, err)
	assert.Nil(t, segmentInfo.Binlogs)
	assert.Nil(t, segmentInfo.Binlogs)
	assert.Nil(t, segmentInfo.Deltalogs)
	assert.Equal(t, collectionID, segmentInfo.CollectionID)
	assert.Equal(t, segmentID, segmentInfo.ID)
}

func verifySavedKvsForSegment(t *testing.T, savedKvs map[string]string) {
	for k := range savedKvs {
		_, ok := keys[k]
		assert.True(t, ok)
	}

	for _, k := range []string{k1, k2, k3} {
		ret, ok := savedKvs[k]
		assert.True(t, ok)
		verifyBinlogs(t, []byte(ret))
	}

	ret, ok := savedKvs[k5]
	assert.True(t, ok)
	verifySegmentInfo(t, []byte(ret))
}

func verifySegmentInfo2(t *testing.T, segmentInfoBytes []byte) {
	segmentInfo := &datapb.SegmentInfo{}
	err := proto.Unmarshal(segmentInfoBytes, segmentInfo)
	assert.NoError(t, err)
	assert.Nil(t, segmentInfo.Binlogs)
	assert.Nil(t, segmentInfo.Binlogs)
	assert.Nil(t, segmentInfo.Deltalogs)
	assert.Equal(t, collectionID, segmentInfo.CollectionID)
	assert.Equal(t, segmentID2, segmentInfo.ID)
}

func verifySavedKvsForDroppedSegment(t *testing.T, savedKvs map[string]string) {
	for k := range savedKvs {
		_, ok := keys[k]
		assert.True(t, ok)
	}

	for _, k := range []string{k6, k7, k8} {
		ret, ok := savedKvs[k]
		assert.True(t, ok)
		verifyBinlogs(t, []byte(ret))
	}

	ret, ok := savedKvs[k4]
	assert.True(t, ok)
	verifySegmentInfo2(t, []byte(ret))
}

func TestCatalog_CreateIndex(t *testing.T) {
	t.Run("success", func(t *testing.T) {
		metakv := mocks.NewMetaKv(t)
		metakv.EXPECT().Save(mock.Anything, mock.Anything, mock.Anything).Return(nil)

		catalog := &Catalog{
			MetaKv: metakv,
		}

		err := catalog.CreateIndex(context.Background(), &model.Index{})
		assert.NoError(t, err)
	})

	t.Run("failed", func(t *testing.T) {
		metakv := mocks.NewMetaKv(t)
		metakv.EXPECT().Save(mock.Anything, mock.Anything, mock.Anything).Return(errors.New("error"))

		catalog := &Catalog{
			MetaKv: metakv,
		}

		err := catalog.CreateIndex(context.Background(), &model.Index{})
		assert.Error(t, err)
	})
}

func TestCatalog_ListIndexes(t *testing.T) {
	t.Run("success", func(t *testing.T) {
		metakv := mocks.NewMetaKv(t)
		metakv.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, _ string, _ int, f func([]byte, []byte) error) error {
			i := &indexpb.FieldIndex{
				IndexInfo: &indexpb.IndexInfo{
					CollectionID: 0,
					FieldID:      0,
					IndexName:    "",
					IndexID:      0,
					TypeParams:   nil,
					IndexParams:  nil,
				},
				Deleted:    false,
				CreateTime: 0,
			}
			v, err := proto.Marshal(i)
			assert.NoError(t, err)
			return f([]byte("1"), v)
		})

		catalog := &Catalog{
			MetaKv: metakv,
		}
		indexes, err := catalog.ListIndexes(context.Background())
		assert.NoError(t, err)
		assert.Equal(t, 1, len(indexes))
	})

	t.Run("failed", func(t *testing.T) {
		txn := mocks.NewMetaKv(t)
		txn.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(errors.New("error"))
		catalog := &Catalog{
			MetaKv: txn,
		}
		_, err := catalog.ListIndexes(context.Background())
		assert.Error(t, err)
	})

	t.Run("unmarshal failed", func(t *testing.T) {
		txn := mocks.NewMetaKv(t)
		txn.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, _ string, _ int, f func([]byte, []byte) error) error {
			return f([]byte("1"), []byte("invalid"))
		})

		catalog := &Catalog{
			MetaKv: txn,
		}
		_, err := catalog.ListIndexes(context.Background())
		assert.Error(t, err)
	})
}

func TestCatalog_AlterIndexes(t *testing.T) {
	i := &model.Index{
		CollectionID: 0,
		FieldID:      0,
		IndexID:      0,
		IndexName:    "",
		IsDeleted:    false,
		CreateTime:   0,
		TypeParams:   nil,
		IndexParams:  nil,
	}

	metakv := mocks.NewMetaKv(t)
	metakv.EXPECT().MultiSave(mock.Anything, mock.Anything).Return(nil)
	catalog := &Catalog{
		MetaKv: metakv,
	}

	err := catalog.AlterIndexes(context.Background(), []*model.Index{i})
	assert.NoError(t, err)
}

func TestCatalog_AlterSegmentMultiIndexes(t *testing.T) {
	segIdx := make([]*model.Index, 100)
	for i := 0; i < 100; i++ {
		segIdx[i] = &model.Index{
			CollectionID: 0,
			FieldID:      0,
			IndexID:      int64(i),
			IndexName:    "",
			IsDeleted:    false,
			CreateTime:   0,
			TypeParams:   nil,
			IndexParams:  nil,
		}
	}

	t.Run("batchAdd", func(t *testing.T) {
		metakv := mocks.NewMetaKv(t)

		metakv.EXPECT().MultiSave(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, m map[string]string) error {
			if len(m) > 64 {
				return errors.New("fail")
			}
			return nil
		})

		metakv.EXPECT().MultiSave(mock.Anything, mock.Anything).Return(nil)
		catalog := &Catalog{
			MetaKv: metakv,
		}
		err := catalog.AlterIndexes(context.Background(), segIdx)
		fmt.Println(err)
		assert.NoError(t, err)
	})
}

func TestCatalog_DropIndex(t *testing.T) {
	t.Run("success", func(t *testing.T) {
		metakv := mocks.NewMetaKv(t)
		metakv.EXPECT().Remove(mock.Anything, mock.Anything).Return(nil)
		catalog := &Catalog{
			MetaKv: metakv,
		}

		err := catalog.DropIndex(context.Background(), 0, 0)
		assert.NoError(t, err)
	})

	t.Run("failed", func(t *testing.T) {
		metakv := mocks.NewMetaKv(t)
		metakv.EXPECT().Remove(mock.Anything, mock.Anything).Return(errors.New("error"))
		catalog := &Catalog{
			MetaKv: metakv,
		}

		err := catalog.DropIndex(context.Background(), 0, 0)
		assert.Error(t, err)
	})
}

func TestCatalog_CreateSegmentIndex(t *testing.T) {
	segIdx := &model.SegmentIndex{
		SegmentID:           1,
		CollectionID:        2,
		PartitionID:         3,
		NumRows:             1024,
		IndexID:             4,
		BuildID:             5,
		NodeID:              6,
		IndexState:          commonpb.IndexState_Finished,
		FailReason:          "",
		IndexVersion:        0,
		IsDeleted:           false,
		CreatedUTCTime:      0,
		IndexFileKeys:       nil,
		IndexSerializedSize: 0,
	}

	t.Run("success", func(t *testing.T) {
		metakv := mocks.NewMetaKv(t)
		metakv.EXPECT().Save(mock.Anything, mock.Anything, mock.Anything).Return(nil)
		catalog := &Catalog{
			MetaKv: metakv,
		}

		err := catalog.CreateSegmentIndex(context.Background(), segIdx)
		assert.NoError(t, err)
	})

	t.Run("failed", func(t *testing.T) {
		metakv := mocks.NewMetaKv(t)
		metakv.EXPECT().Save(mock.Anything, mock.Anything, mock.Anything).Return(errors.New("error"))
		catalog := &Catalog{
			MetaKv: metakv,
		}

		err := catalog.CreateSegmentIndex(context.Background(), segIdx)
		assert.Error(t, err)
	})
}

func TestCatalog_ListSegmentIndexes(t *testing.T) {
	t.Run("success", func(t *testing.T) {
		segIdx := &indexpb.SegmentIndex{
			CollectionID:  0,
			PartitionID:   0,
			SegmentID:     0,
			NumRows:       0,
			IndexID:       0,
			BuildID:       0,
			NodeID:        0,
			IndexVersion:  0,
			State:         0,
			FailReason:    "",
			IndexFileKeys: nil,
			Deleted:       false,
			CreateTime:    0,
			SerializeSize: 0,
		}
		v, err := proto.Marshal(segIdx)
		assert.NoError(t, err)

		metakv := mocks.NewMetaKv(t)
		metakv.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, _ string, _ int, f func([]byte, []byte) error) error {
			return f([]byte("key"), v)
		})
		catalog := &Catalog{
			MetaKv: metakv,
		}

		segIdxes, err := catalog.ListSegmentIndexes(context.Background(), 0)
		assert.NoError(t, err)
		assert.Equal(t, 1, len(segIdxes))
	})

	t.Run("failed", func(t *testing.T) {
		metakv := mocks.NewMetaKv(t)
		metakv.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(errors.New("error"))
		catalog := &Catalog{
			MetaKv: metakv,
		}

		_, err := catalog.ListSegmentIndexes(context.Background(), 0)
		assert.Error(t, err)
	})

	t.Run("unmarshal failed", func(t *testing.T) {
		metakv := mocks.NewMetaKv(t)
		metakv.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, _ string, _ int, f func([]byte, []byte) error) error {
			return f([]byte("key"), []byte("invalid"))
		})
		catalog := &Catalog{
			MetaKv: metakv,
		}

		_, err := catalog.ListSegmentIndexes(context.Background(), 0)
		assert.Error(t, err)
	})
}

func TestCatalog_AlterSegmentIndexes(t *testing.T) {
	segIdx := &model.SegmentIndex{
		SegmentID:           0,
		CollectionID:        0,
		PartitionID:         0,
		NumRows:             0,
		IndexID:             0,
		BuildID:             0,
		NodeID:              0,
		IndexState:          0,
		FailReason:          "",
		IndexVersion:        0,
		IsDeleted:           false,
		CreatedUTCTime:      0,
		IndexFileKeys:       nil,
		IndexSerializedSize: 0,
	}

	t.Run("add", func(t *testing.T) {
		metakv := mocks.NewMetaKv(t)
		metakv.EXPECT().MultiSave(mock.Anything, mock.Anything).Return(nil)
		catalog := &Catalog{
			MetaKv: metakv,
		}

		err := catalog.AlterSegmentIndexes(context.Background(), []*model.SegmentIndex{segIdx})
		assert.NoError(t, err)
	})
}

func TestCatalog_DropSegmentIndex(t *testing.T) {
	t.Run("success", func(t *testing.T) {
		metakv := mocks.NewMetaKv(t)
		metakv.EXPECT().Remove(mock.Anything, mock.Anything).Return(nil)
		catalog := &Catalog{
			MetaKv: metakv,
		}

		err := catalog.DropSegmentIndex(context.Background(), 0, 0, 0, 0)
		assert.NoError(t, err)
	})

	t.Run("fail", func(t *testing.T) {
		metakv := mocks.NewMetaKv(t)
		metakv.EXPECT().Remove(mock.Anything, mock.Anything).Return(errors.New("error"))
		catalog := &Catalog{
			MetaKv: metakv,
		}

		err := catalog.DropSegmentIndex(context.Background(), 0, 0, 0, 0)
		assert.Error(t, err)
	})
}

func BenchmarkCatalog_List1000Segments(b *testing.B) {
	paramtable.Init()
	etcdCli, err := etcd.GetEtcdClient(
		Params.EtcdCfg.UseEmbedEtcd.GetAsBool(),
		Params.EtcdCfg.EtcdUseSSL.GetAsBool(),
		Params.EtcdCfg.Endpoints.GetAsStrings(),
		Params.EtcdCfg.EtcdTLSCert.GetValue(),
		Params.EtcdCfg.EtcdTLSKey.GetValue(),
		Params.EtcdCfg.EtcdTLSCACert.GetValue(),
		Params.EtcdCfg.EtcdTLSMinVersion.GetValue())
	if err != nil {
		log.Fatal(err)
	}
	defer etcdCli.Close()

	randVal := rand.Int()
	dataRootPath := fmt.Sprintf("/test/data/list-segment-%d", randVal)

	etcdkv := etcdkv.NewEtcdKV(etcdCli, rootPath)
	defer etcdkv.Close()

	ctx := context.TODO()
	catalog := NewCatalog(etcdkv, dataRootPath, rootPath)

	generateSegments(ctx, catalog, 10, rootPath)
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		segments, err := catalog.ListSegments(ctx, collectionID)
		assert.NoError(b, err)
		for _, s := range segments {
			assert.NotNil(b, s)
			assert.NotNil(b, s.Binlogs)
			assert.NotNil(b, s.Statslogs)
			assert.NotNil(b, s.Deltalogs)
		}
	}
}

func generateSegments(ctx context.Context, catalog *Catalog, n int, rootPath string) {
	rand.Seed(time.Now().UnixNano())

	for i := 0; i < n; i++ {
		v := rand.Int63()
		segment := addSegment(rootPath, collectionID, v, v, v)
		err := catalog.AddSegment(ctx, segment)
		if err != nil {
			log.Fatal(err)
		}
	}
}

func addSegment(rootPath string, collectionID, partitionID, segmentID, fieldID int64) *datapb.SegmentInfo {
	binlogs = []*datapb.FieldBinlog{
		{
			FieldID: fieldID,
			Binlogs: []*datapb.Binlog{
				{
					EntriesNum: 10000,
					LogID:      int64(rand.Int()),
				},
			},
		},
	}

	deltalogs = []*datapb.FieldBinlog{
		{
			FieldID: fieldID,
			Binlogs: []*datapb.Binlog{
				{
					EntriesNum: 5,
					LogID:      int64(rand.Int()),
				},
			},
		},
	}

	statslogs = []*datapb.FieldBinlog{
		{
			FieldID: 1,
			Binlogs: []*datapb.Binlog{
				{
					EntriesNum: 5,
					LogID:      int64(rand.Int()),
				},
			},
		},
	}

	return &datapb.SegmentInfo{
		ID:           segmentID,
		CollectionID: collectionID,
		PartitionID:  partitionID,
		NumOfRows:    10000,
		State:        commonpb.SegmentState_Flushed,
		Binlogs:      binlogs,
		Deltalogs:    deltalogs,
		Statslogs:    statslogs,
	}
}

var Params = paramtable.Get()

func TestMain(m *testing.M) {
	paramtable.Init()
	code := m.Run()
	os.Exit(code)
}

func TestCatalog_GcConfirm(t *testing.T) {
	kc := &Catalog{}
	txn := mocks.NewMetaKv(t)
	kc.MetaKv = txn

	txn.On("LoadWithPrefix",
		mock.Anything,
		mock.AnythingOfType("string")).
		Return(nil, nil, errors.New("error mock LoadWithPrefix")).
		Once()
	assert.False(t, kc.GcConfirm(context.TODO(), 100, 10000))

	txn.On("LoadWithPrefix",
		mock.Anything,
		mock.AnythingOfType("string")).
		Return(nil, nil, nil)
	assert.True(t, kc.GcConfirm(context.TODO(), 100, 10000))
}

func TestCatalog_Import(t *testing.T) {
	kc := &Catalog{}
	mockErr := errors.New("mock error")

	job := &datapb.ImportJob{
		JobID: 0,
	}
	pit := &datapb.PreImportTask{
		JobID:  0,
		TaskID: 1,
	}
	it := &datapb.ImportTaskV2{
		JobID:  0,
		TaskID: 2,
	}

	t.Run("SaveImportJob", func(t *testing.T) {
		txn := mocks.NewMetaKv(t)
		txn.EXPECT().Save(mock.Anything, mock.Anything, mock.Anything).Return(nil)
		kc.MetaKv = txn
		err := kc.SaveImportJob(context.TODO(), job)
		assert.NoError(t, err)

		err = kc.SaveImportJob(context.TODO(), nil)
		assert.NoError(t, err)

		txn = mocks.NewMetaKv(t)
		txn.EXPECT().Save(mock.Anything, mock.Anything, mock.Anything).Return(mockErr)
		kc.MetaKv = txn
		err = kc.SaveImportJob(context.TODO(), job)
		assert.Error(t, err)
	})

	t.Run("ListImportJobs", func(t *testing.T) {
		txn := mocks.NewMetaKv(t)
		value, err := proto.Marshal(job)
		assert.NoError(t, err)
		txn.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, _ string, _ int, f func([]byte, []byte) error) error {
			return f(nil, value)
		})
		kc.MetaKv = txn
		jobs, err := kc.ListImportJobs(context.TODO())
		assert.NoError(t, err)
		assert.Equal(t, 1, len(jobs))

		txn = mocks.NewMetaKv(t)
		txn.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, _ string, _ int, f func([]byte, []byte) error) error {
			return f(nil, []byte("@#%#^#"))
		})
		kc.MetaKv = txn
		_, err = kc.ListImportJobs(context.TODO())
		assert.Error(t, err)

		txn = mocks.NewMetaKv(t)
		txn.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(mockErr)
		kc.MetaKv = txn
		_, err = kc.ListImportJobs(context.TODO())
		assert.Error(t, err)
	})

	t.Run("DropImportJob", func(t *testing.T) {
		txn := mocks.NewMetaKv(t)
		txn.EXPECT().Remove(mock.Anything, mock.Anything).Return(nil)
		kc.MetaKv = txn
		err := kc.DropImportJob(context.TODO(), job.GetJobID())
		assert.NoError(t, err)

		txn = mocks.NewMetaKv(t)
		txn.EXPECT().Remove(mock.Anything, mock.Anything).Return(mockErr)
		kc.MetaKv = txn
		err = kc.DropImportJob(context.TODO(), job.GetJobID())
		assert.Error(t, err)
	})

	t.Run("SavePreImportTask", func(t *testing.T) {
		txn := mocks.NewMetaKv(t)
		txn.EXPECT().Save(mock.Anything, mock.Anything, mock.Anything).Return(nil)
		kc.MetaKv = txn
		err := kc.SavePreImportTask(context.TODO(), pit)
		assert.NoError(t, err)

		err = kc.SavePreImportTask(context.TODO(), nil)
		assert.NoError(t, err)

		txn = mocks.NewMetaKv(t)
		txn.EXPECT().Save(mock.Anything, mock.Anything, mock.Anything).Return(mockErr)
		kc.MetaKv = txn
		err = kc.SavePreImportTask(context.TODO(), pit)
		assert.Error(t, err)
	})

	t.Run("ListPreImportTasks", func(t *testing.T) {
		txn := mocks.NewMetaKv(t)
		value, err := proto.Marshal(pit)
		assert.NoError(t, err)
		txn.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, _ string, _ int, f func([]byte, []byte) error) error {
			return f(nil, value)
		})
		kc.MetaKv = txn
		tasks, err := kc.ListPreImportTasks(context.TODO())
		assert.NoError(t, err)
		assert.Equal(t, 1, len(tasks))

		txn = mocks.NewMetaKv(t)
		txn.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, _ string, _ int, f func([]byte, []byte) error) error {
			return f(nil, []byte("@#%#^#"))
		})
		kc.MetaKv = txn
		_, err = kc.ListPreImportTasks(context.TODO())
		assert.Error(t, err)

		txn = mocks.NewMetaKv(t)
		txn.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(mockErr)
		kc.MetaKv = txn
		_, err = kc.ListPreImportTasks(context.TODO())
		assert.Error(t, err)
	})

	t.Run("DropPreImportTask", func(t *testing.T) {
		txn := mocks.NewMetaKv(t)
		txn.EXPECT().Remove(mock.Anything, mock.Anything).Return(nil)
		kc.MetaKv = txn
		err := kc.DropPreImportTask(context.TODO(), pit.GetTaskID())
		assert.NoError(t, err)

		txn = mocks.NewMetaKv(t)
		txn.EXPECT().Remove(mock.Anything, mock.Anything).Return(mockErr)
		kc.MetaKv = txn
		err = kc.DropPreImportTask(context.TODO(), pit.GetTaskID())
		assert.Error(t, err)
	})

	t.Run("SaveImportTask", func(t *testing.T) {
		txn := mocks.NewMetaKv(t)
		txn.EXPECT().Save(mock.Anything, mock.Anything, mock.Anything).Return(nil)
		kc.MetaKv = txn
		err := kc.SaveImportTask(context.TODO(), it)
		assert.NoError(t, err)

		err = kc.SaveImportTask(context.TODO(), nil)
		assert.NoError(t, err)

		txn = mocks.NewMetaKv(t)
		txn.EXPECT().Save(mock.Anything, mock.Anything, mock.Anything).Return(mockErr)
		kc.MetaKv = txn
		err = kc.SaveImportTask(context.TODO(), it)
		assert.Error(t, err)
	})

	t.Run("ListImportTasks", func(t *testing.T) {
		txn := mocks.NewMetaKv(t)
		value, err := proto.Marshal(it)
		assert.NoError(t, err)
		txn.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, _ string, _ int, f func([]byte, []byte) error) error {
			return f(nil, value)
		})
		kc.MetaKv = txn
		tasks, err := kc.ListImportTasks(context.TODO())
		assert.NoError(t, err)
		assert.Equal(t, 1, len(tasks))

		txn = mocks.NewMetaKv(t)
		txn.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, _ string, _ int, f func([]byte, []byte) error) error {
			return f(nil, []byte("@#%#^#"))
		})
		kc.MetaKv = txn
		_, err = kc.ListImportTasks(context.TODO())
		assert.Error(t, err)

		txn = mocks.NewMetaKv(t)
		txn.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(mockErr)
		kc.MetaKv = txn
		_, err = kc.ListImportTasks(context.TODO())
		assert.Error(t, err)
	})

	t.Run("DropImportTask", func(t *testing.T) {
		txn := mocks.NewMetaKv(t)
		txn.EXPECT().Remove(mock.Anything, mock.Anything).Return(nil)
		kc.MetaKv = txn
		err := kc.DropImportTask(context.TODO(), it.GetTaskID())
		assert.NoError(t, err)

		txn = mocks.NewMetaKv(t)
		txn.EXPECT().Remove(mock.Anything, mock.Anything).Return(mockErr)
		kc.MetaKv = txn
		err = kc.DropImportTask(context.TODO(), it.GetTaskID())
		assert.Error(t, err)
	})
}

func TestCatalog_AnalyzeTask(t *testing.T) {
	kc := &Catalog{}
	mockErr := errors.New("mock error")

	t.Run("ListAnalyzeTasks", func(t *testing.T) {
		txn := mocks.NewMetaKv(t)
		txn.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(mockErr)
		kc.MetaKv = txn

		tasks, err := kc.ListAnalyzeTasks(context.Background())
		assert.Error(t, err)
		assert.Nil(t, tasks)

		task := &indexpb.AnalyzeTask{
			CollectionID:  1,
			PartitionID:   2,
			FieldID:       3,
			FieldName:     "vector",
			FieldType:     schemapb.DataType_FloatVector,
			TaskID:        4,
			Version:       1,
			SegmentIDs:    nil,
			NodeID:        1,
			State:         indexpb.JobState_JobStateFinished,
			FailReason:    "",
			Dim:           8,
			CentroidsFile: "centroids",
		}
		value, err := proto.Marshal(task)
		assert.NoError(t, err)

		txn = mocks.NewMetaKv(t)
		txn.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, _ string, _ int, f func([]byte, []byte) error) error {
			return f([]byte("key1"), value)
		})
		kc.MetaKv = txn

		tasks, err = kc.ListAnalyzeTasks(context.Background())
		assert.NoError(t, err)
		assert.Equal(t, 1, len(tasks))

		txn = mocks.NewMetaKv(t)
		txn.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, _ string, _ int, f func([]byte, []byte) error) error {
			return f([]byte("key1"), []byte("1234"))
		})
		kc.MetaKv = txn

		tasks, err = kc.ListAnalyzeTasks(context.Background())
		assert.Error(t, err)
		assert.Nil(t, tasks)
	})

	t.Run("SaveAnalyzeTask", func(t *testing.T) {
		task := &indexpb.AnalyzeTask{
			CollectionID:  1,
			PartitionID:   2,
			FieldID:       3,
			FieldName:     "vector",
			FieldType:     schemapb.DataType_FloatVector,
			TaskID:        4,
			Version:       1,
			SegmentIDs:    nil,
			NodeID:        1,
			State:         indexpb.JobState_JobStateFinished,
			FailReason:    "",
			Dim:           8,
			CentroidsFile: "centroids",
		}

		txn := mocks.NewMetaKv(t)
		txn.EXPECT().Save(mock.Anything, mock.Anything, mock.Anything).Return(nil)
		kc.MetaKv = txn

		err := kc.SaveAnalyzeTask(context.Background(), task)
		assert.NoError(t, err)

		txn = mocks.NewMetaKv(t)
		txn.EXPECT().Save(mock.Anything, mock.Anything, mock.Anything).Return(mockErr)
		kc.MetaKv = txn

		err = kc.SaveAnalyzeTask(context.Background(), task)
		assert.Error(t, err)
	})

	t.Run("DropAnalyzeTask", func(t *testing.T) {
		txn := mocks.NewMetaKv(t)
		txn.EXPECT().Remove(mock.Anything, mock.Anything).Return(nil)
		kc.MetaKv = txn

		err := kc.DropAnalyzeTask(context.Background(), 1)
		assert.NoError(t, err)

		txn = mocks.NewMetaKv(t)
		txn.EXPECT().Remove(mock.Anything, mock.Anything).Return(mockErr)
		kc.MetaKv = txn

		err = kc.DropAnalyzeTask(context.Background(), 1)
		assert.Error(t, err)
	})
}

func Test_PartitionStatsInfo(t *testing.T) {
	kc := &Catalog{}
	mockErr := errors.New("mock error")

	t.Run("ListPartitionStatsInfo", func(t *testing.T) {
		txn := mocks.NewMetaKv(t)
		txn.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(mockErr)
		kc.MetaKv = txn

		infos, err := kc.ListPartitionStatsInfos(context.Background())
		assert.Error(t, err)
		assert.Nil(t, infos)

		info := &datapb.PartitionStatsInfo{
			CollectionID:  1,
			PartitionID:   2,
			VChannel:      "ch1",
			Version:       1,
			SegmentIDs:    nil,
			AnalyzeTaskID: 3,
			CommitTime:    10,
		}
		value, err := proto.Marshal(info)
		assert.NoError(t, err)

		txn = mocks.NewMetaKv(t)
		txn.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, _ string, _ int, f func([]byte, []byte) error) error {
			return f([]byte("key1"), value)
		})
		kc.MetaKv = txn

		infos, err = kc.ListPartitionStatsInfos(context.Background())
		assert.NoError(t, err)
		assert.Equal(t, 1, len(infos))

		txn = mocks.NewMetaKv(t)
		txn.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, _ string, _ int, f func([]byte, []byte) error) error {
			return f([]byte("key1"), []byte("1234"))
		})
		kc.MetaKv = txn

		infos, err = kc.ListPartitionStatsInfos(context.Background())
		assert.Error(t, err)
		assert.Nil(t, infos)
	})

	t.Run("SavePartitionStatsInfo", func(t *testing.T) {
		txn := mocks.NewMetaKv(t)
		txn.EXPECT().MultiSave(mock.Anything, mock.Anything).Return(mockErr)
		kc.MetaKv = txn

		info := &datapb.PartitionStatsInfo{
			CollectionID:  1,
			PartitionID:   2,
			VChannel:      "ch1",
			Version:       1,
			SegmentIDs:    nil,
			AnalyzeTaskID: 3,
			CommitTime:    10,
		}

		err := kc.SavePartitionStatsInfo(context.Background(), info)
		assert.Error(t, err)

		txn = mocks.NewMetaKv(t)
		txn.EXPECT().MultiSave(mock.Anything, mock.Anything).Return(nil)
		kc.MetaKv = txn

		err = kc.SavePartitionStatsInfo(context.Background(), info)
		assert.NoError(t, err)
	})

	t.Run("DropPartitionStatsInfo", func(t *testing.T) {
		txn := mocks.NewMetaKv(t)
		txn.EXPECT().Remove(mock.Anything, mock.Anything).Return(mockErr)
		kc.MetaKv = txn

		info := &datapb.PartitionStatsInfo{
			CollectionID:  1,
			PartitionID:   2,
			VChannel:      "ch1",
			Version:       1,
			SegmentIDs:    nil,
			AnalyzeTaskID: 3,
			CommitTime:    10,
		}

		err := kc.DropPartitionStatsInfo(context.Background(), info)
		assert.Error(t, err)

		txn = mocks.NewMetaKv(t)
		txn.EXPECT().Remove(mock.Anything, mock.Anything).Return(nil)
		kc.MetaKv = txn

		err = kc.DropPartitionStatsInfo(context.Background(), info)
		assert.NoError(t, err)
	})
}

func Test_CurrentPartitionStatsVersion(t *testing.T) {
	kc := &Catalog{}
	mockErr := errors.New("mock error")
	collID := int64(1)
	partID := int64(2)
	vChannel := "ch1"
	currentVersion := int64(1)

	t.Run("SaveCurrentPartitionStatsVersion", func(t *testing.T) {
		txn := mocks.NewMetaKv(t)
		txn.EXPECT().Save(mock.Anything, mock.Anything, mock.Anything).Return(mockErr)
		kc.MetaKv = txn

		err := kc.SaveCurrentPartitionStatsVersion(context.Background(), collID, partID, vChannel, currentVersion)
		assert.Error(t, err)

		txn = mocks.NewMetaKv(t)
		txn.EXPECT().Save(mock.Anything, mock.Anything, mock.Anything).Return(nil)
		kc.MetaKv = txn

		err = kc.SaveCurrentPartitionStatsVersion(context.Background(), collID, partID, vChannel, currentVersion)
		assert.NoError(t, err)
	})

	t.Run("GetCurrentPartitionStatsVersion", func(t *testing.T) {
		txn := mocks.NewMetaKv(t)
		txn.EXPECT().Load(mock.Anything, mock.Anything).Return("", mockErr)
		kc.MetaKv = txn

		version, err := kc.GetCurrentPartitionStatsVersion(context.Background(), collID, partID, vChannel)
		assert.Error(t, err)
		assert.Equal(t, int64(0), version)

		txn = mocks.NewMetaKv(t)
		txn.EXPECT().Load(mock.Anything, mock.Anything).Return("1", nil)
		kc.MetaKv = txn

		version, err = kc.GetCurrentPartitionStatsVersion(context.Background(), collID, partID, vChannel)
		assert.NoError(t, err)
		assert.Equal(t, int64(1), version)
	})

	t.Run("DropCurrentPartitionStatsVersion", func(t *testing.T) {
		txn := mocks.NewMetaKv(t)
		txn.EXPECT().Remove(mock.Anything, mock.Anything).Return(mockErr)
		kc.MetaKv = txn

		err := kc.DropCurrentPartitionStatsVersion(context.Background(), collID, partID, vChannel)
		assert.Error(t, err)

		txn = mocks.NewMetaKv(t)
		txn.EXPECT().Remove(mock.Anything, mock.Anything).Return(nil)
		kc.MetaKv = txn

		err = kc.DropCurrentPartitionStatsVersion(context.Background(), collID, partID, vChannel)
		assert.NoError(t, err)
	})
}

func Test_StatsTasks(t *testing.T) {
	kc := &Catalog{}
	mockErr := errors.New("mock error")

	t.Run("ListStatsTasks", func(t *testing.T) {
		txn := mocks.NewMetaKv(t)
		txn.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(mockErr)
		kc.MetaKv = txn

		tasks, err := kc.ListStatsTasks(context.Background())
		assert.Error(t, err)
		assert.Nil(t, tasks)

		task := &indexpb.StatsTask{
			CollectionID:  1,
			PartitionID:   2,
			SegmentID:     3,
			InsertChannel: "ch1",
			TaskID:        4,
			Version:       1,
			NodeID:        1,
			State:         indexpb.JobState_JobStateFinished,
			FailReason:    "",
		}
		value, err := proto.Marshal(task)
		assert.NoError(t, err)

		txn = mocks.NewMetaKv(t)
		txn.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, _ string, _ int, f func([]byte, []byte) error) error {
			return f([]byte("key1"), value)
		})
		kc.MetaKv = txn

		tasks, err = kc.ListStatsTasks(context.Background())
		assert.NoError(t, err)
		assert.Equal(t, 1, len(tasks))

		txn = mocks.NewMetaKv(t)
		txn.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, _ string, _ int, f func([]byte, []byte) error) error {
			return f([]byte("key1"), []byte("1234"))
		})
		kc.MetaKv = txn

		tasks, err = kc.ListStatsTasks(context.Background())
		assert.Error(t, err)
		assert.Nil(t, tasks)
	})

	t.Run("SaveStatsTask", func(t *testing.T) {
		txn := mocks.NewMetaKv(t)
		txn.EXPECT().Save(mock.Anything, mock.Anything, mock.Anything).Return(mockErr)
		kc.MetaKv = txn

		task := &indexpb.StatsTask{
			CollectionID:  1,
			PartitionID:   2,
			SegmentID:     3,
			InsertChannel: "ch1",
			TaskID:        4,
			Version:       1,
			NodeID:        1,
			State:         indexpb.JobState_JobStateFinished,
			FailReason:    "",
		}

		err := kc.SaveStatsTask(context.Background(), task)
		assert.Error(t, err)

		txn = mocks.NewMetaKv(t)
		txn.EXPECT().Save(mock.Anything, mock.Anything, mock.Anything).Return(nil)
		kc.MetaKv = txn

		err = kc.SaveStatsTask(context.Background(), task)
		assert.NoError(t, err)
	})

	t.Run("DropStatsTask", func(t *testing.T) {
		txn := mocks.NewMetaKv(t)
		txn.EXPECT().Remove(mock.Anything, mock.Anything).Return(mockErr)
		kc.MetaKv = txn

		err := kc.DropStatsTask(context.Background(), 1)
		assert.Error(t, err)

		txn = mocks.NewMetaKv(t)
		txn.EXPECT().Remove(mock.Anything, mock.Anything).Return(nil)
		kc.MetaKv = txn

		err = kc.DropStatsTask(context.Background(), 1)
		assert.NoError(t, err)
	})
}

func TestCatalog_CopySegmentJob(t *testing.T) {
	kc := &Catalog{}
	mockErr := errors.New("mock error")

	job := &datapb.CopySegmentJob{
		JobId:          1,
		CollectionId:   100,
		CollectionName: "test_collection",
		State:          datapb.CopySegmentJobState_CopySegmentJobPending,
	}

	t.Run("SaveCopySegmentJob", func(t *testing.T) {
		txn := mocks.NewMetaKv(t)
		txn.EXPECT().Save(mock.Anything, mock.Anything, mock.Anything).Return(nil)
		kc.MetaKv = txn

		err := kc.SaveCopySegmentJob(context.Background(), job)
		assert.NoError(t, err)

		txn = mocks.NewMetaKv(t)
		txn.EXPECT().Save(mock.Anything, mock.Anything, mock.Anything).Return(mockErr)
		kc.MetaKv = txn

		err = kc.SaveCopySegmentJob(context.Background(), job)
		assert.Error(t, err)
	})

	t.Run("ListCopySegmentJobs", func(t *testing.T) {
		txn := mocks.NewMetaKv(t)
		txn.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(mockErr)
		kc.MetaKv = txn

		jobs, err := kc.ListCopySegmentJobs(context.Background())
		assert.Error(t, err)
		assert.Nil(t, jobs)

		value, err := proto.Marshal(job)
		assert.NoError(t, err)

		txn = mocks.NewMetaKv(t)
		txn.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, _ string, _ int, f func([]byte, []byte) error) error {
			return f([]byte("key1"), value)
		})
		kc.MetaKv = txn

		jobs, err = kc.ListCopySegmentJobs(context.Background())
		assert.NoError(t, err)
		assert.Equal(t, 1, len(jobs))
		assert.Equal(t, int64(1), jobs[0].JobId)
		assert.Equal(t, int64(100), jobs[0].CollectionId)

		txn = mocks.NewMetaKv(t)
		txn.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, _ string, _ int, f func([]byte, []byte) error) error {
			return f([]byte("key1"), []byte("invalid"))
		})
		kc.MetaKv = txn

		jobs, err = kc.ListCopySegmentJobs(context.Background())
		assert.Error(t, err)
		assert.Nil(t, jobs)
	})

	t.Run("DropCopySegmentJob", func(t *testing.T) {
		txn := mocks.NewMetaKv(t)
		txn.EXPECT().Remove(mock.Anything, mock.Anything).Return(nil)
		kc.MetaKv = txn

		err := kc.DropCopySegmentJob(context.Background(), job.GetJobId())
		assert.NoError(t, err)

		txn = mocks.NewMetaKv(t)
		txn.EXPECT().Remove(mock.Anything, mock.Anything).Return(mockErr)
		kc.MetaKv = txn

		err = kc.DropCopySegmentJob(context.Background(), job.GetJobId())
		assert.Error(t, err)
	})
}

func TestCatalog_ExportSnapshotJob(t *testing.T) {
	ctx := context.Background()
	metaKV := newSnapshotExportJobMetaKV()
	catalog := &Catalog{MetaKv: metaKV, paginationSize: 16}
	job := &datapb.ExportSnapshotJob{
		JobId:          9001,
		SnapshotName:   "snapshot-1",
		CollectionId:   100,
		CollectionName: "collection-1",
		State:          datapb.ExportSnapshotJobState_ExportSnapshotJobPending,
	}

	t.Run("empty catalog", func(t *testing.T) {
		jobs, err := catalog.ListExportSnapshotJobs(ctx)
		require.NoError(t, err)
		assert.Empty(t, jobs)
	})

	t.Run("save overwrite list and drop", func(t *testing.T) {
		require.NoError(t, catalog.SaveExportSnapshotJob(ctx, job))
		updated := proto.Clone(job).(*datapb.ExportSnapshotJob)
		updated.State = datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting
		updated.Progress = 35
		require.NoError(t, catalog.SaveExportSnapshotJob(ctx, updated))

		jobs, err := catalog.ListExportSnapshotJobs(ctx)
		require.NoError(t, err)
		require.Len(t, jobs, 1)
		assert.True(t, proto.Equal(updated, jobs[0]))

		require.NoError(t, catalog.DropExportSnapshotJob(ctx, job.GetJobId()))
		jobs, err = catalog.ListExportSnapshotJobs(ctx)
		require.NoError(t, err)
		assert.Empty(t, jobs)
	})

	t.Run("malformed record", func(t *testing.T) {
		metaKV.mu.Lock()
		metaKV.values[buildExportSnapshotJobKey(9002)] = "not-a-protobuf"
		metaKV.mu.Unlock()
		jobs, err := catalog.ListExportSnapshotJobs(ctx)
		require.Error(t, err)
		assert.Nil(t, jobs)
		metaKV.mu.Lock()
		delete(metaKV.values, buildExportSnapshotJobKey(9002))
		metaKV.mu.Unlock()
	})

	t.Run("storage errors", func(t *testing.T) {
		storageErr := errors.New("storage unavailable")
		metaKV.saveErr = storageErr
		require.ErrorIs(t, catalog.SaveExportSnapshotJob(ctx, job), storageErr)
		metaKV.saveErr = nil

		metaKV.walkErr = storageErr
		jobs, err := catalog.ListExportSnapshotJobs(ctx)
		require.ErrorIs(t, err, storageErr)
		assert.Nil(t, jobs)
		metaKV.walkErr = nil

		metaKV.removeErr = storageErr
		require.ErrorIs(t, catalog.DropExportSnapshotJob(ctx, job.GetJobId()), storageErr)
		metaKV.removeErr = nil
	})
}

func TestCatalog_CopySegmentTask(t *testing.T) {
	kc := &Catalog{}
	mockErr := errors.New("mock error")

	task := &datapb.CopySegmentTask{
		TaskId: 1,
		JobId:  10,
		State:  datapb.CopySegmentTaskState_CopySegmentTaskPending,
	}

	t.Run("SaveCopySegmentTask", func(t *testing.T) {
		txn := mocks.NewMetaKv(t)
		txn.EXPECT().Save(mock.Anything, mock.Anything, mock.Anything).Return(nil)
		kc.MetaKv = txn

		err := kc.SaveCopySegmentTask(context.Background(), task)
		assert.NoError(t, err)

		txn = mocks.NewMetaKv(t)
		txn.EXPECT().Save(mock.Anything, mock.Anything, mock.Anything).Return(mockErr)
		kc.MetaKv = txn

		err = kc.SaveCopySegmentTask(context.Background(), task)
		assert.Error(t, err)
	})

	t.Run("SaveCopySegmentTasksBatch", func(t *testing.T) {
		tasks := []*datapb.CopySegmentTask{
			{TaskId: 1, JobId: 10, State: datapb.CopySegmentTaskState_CopySegmentTaskPending},
			{TaskId: 2, JobId: 10, State: datapb.CopySegmentTaskState_CopySegmentTaskInProgress},
			{TaskId: 3, JobId: 10, State: datapb.CopySegmentTaskState_CopySegmentTaskCompleted},
		}

		txn := mocks.NewMetaKv(t)
		txn.EXPECT().MultiSave(mock.Anything, mock.Anything).Return(nil)
		kc.MetaKv = txn

		err := kc.SaveCopySegmentTasksBatch(context.Background(), tasks)
		assert.NoError(t, err)

		err = kc.SaveCopySegmentTasksBatch(context.Background(), nil)
		assert.NoError(t, err)

		err = kc.SaveCopySegmentTasksBatch(context.Background(), []*datapb.CopySegmentTask{})
		assert.NoError(t, err)

		txn = mocks.NewMetaKv(t)
		txn.EXPECT().MultiSave(mock.Anything, mock.Anything).Return(mockErr)
		kc.MetaKv = txn

		err = kc.SaveCopySegmentTasksBatch(context.Background(), tasks)
		assert.Error(t, err)
	})

	t.Run("ListCopySegmentTasks", func(t *testing.T) {
		txn := mocks.NewMetaKv(t)
		txn.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(mockErr)
		kc.MetaKv = txn

		tasks, err := kc.ListCopySegmentTasks(context.Background())
		assert.Error(t, err)
		assert.Nil(t, tasks)

		value, err := proto.Marshal(task)
		assert.NoError(t, err)

		txn = mocks.NewMetaKv(t)
		txn.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, _ string, _ int, f func([]byte, []byte) error) error {
			return f([]byte("key1"), value)
		})
		kc.MetaKv = txn

		tasks, err = kc.ListCopySegmentTasks(context.Background())
		assert.NoError(t, err)
		assert.Equal(t, 1, len(tasks))
		assert.Equal(t, int64(1), tasks[0].TaskId)
		assert.Equal(t, int64(10), tasks[0].JobId)

		txn = mocks.NewMetaKv(t)
		txn.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, _ string, _ int, f func([]byte, []byte) error) error {
			return f([]byte("key1"), []byte("invalid"))
		})
		kc.MetaKv = txn

		tasks, err = kc.ListCopySegmentTasks(context.Background())
		assert.Error(t, err)
		assert.Nil(t, tasks)
	})

	t.Run("DropCopySegmentTask", func(t *testing.T) {
		txn := mocks.NewMetaKv(t)
		txn.EXPECT().Remove(mock.Anything, mock.Anything).Return(nil)
		kc.MetaKv = txn

		err := kc.DropCopySegmentTask(context.Background(), task.GetTaskId())
		assert.NoError(t, err)

		txn = mocks.NewMetaKv(t)
		txn.EXPECT().Remove(mock.Anything, mock.Anything).Return(mockErr)
		kc.MetaKv = txn

		err = kc.DropCopySegmentTask(context.Background(), task.GetTaskId())
		assert.Error(t, err)
	})
}

func TestCatalog_ExternalCollectionRefresh(t *testing.T) {
	kc := &Catalog{}

	job := &datapb.ExternalCollectionRefreshJob{
		JobId:          12345,
		CollectionName: "test_collection",
		State:          indexpb.JobState_JobStateInProgress,
		Progress:       50,
	}

	task := &datapb.ExternalCollectionRefreshTask{
		TaskId: 54321,
		JobId:  12345,
		State:  indexpb.JobState_JobStateInProgress,
	}

	t.Run("SaveExternalCollectionRefreshJob", func(t *testing.T) {
		txn := mocks.NewMetaKv(t)
		txn.EXPECT().Save(mock.Anything, mock.Anything, mock.Anything).Return(nil).Times(1)
		kc.MetaKv = txn

		err := kc.SaveExternalCollectionRefreshJob(context.Background(), job)
		assert.NoError(t, err)
	})

	t.Run("ListExternalCollectionRefreshJobs", func(t *testing.T) {
		value, err := proto.Marshal(job)
		assert.NoError(t, err)

		txn := mocks.NewMetaKv(t)
		txn.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).RunAndReturn(
			func(_ context.Context, _ string, _ int, f func([]byte, []byte) error) error {
				return f([]byte("key1"), value)
			}).Times(1)
		kc.MetaKv = txn

		jobs, err := kc.ListExternalCollectionRefreshJobs(context.Background())
		assert.NoError(t, err)
		assert.Equal(t, 1, len(jobs))
		assert.Equal(t, int64(12345), jobs[0].JobId)
	})

	t.Run("DropExternalCollectionRefreshJob", func(t *testing.T) {
		txn := mocks.NewMetaKv(t)
		txn.EXPECT().Remove(mock.Anything, mock.Anything).Return(nil).Times(1)
		kc.MetaKv = txn

		err := kc.DropExternalCollectionRefreshJob(context.Background(), job.GetJobId())
		assert.NoError(t, err)
	})

	t.Run("SaveExternalCollectionRefreshTask", func(t *testing.T) {
		txn := mocks.NewMetaKv(t)
		txn.EXPECT().Save(mock.Anything, mock.Anything, mock.Anything).Return(nil).Times(1)
		kc.MetaKv = txn

		err := kc.SaveExternalCollectionRefreshTask(context.Background(), task)
		assert.NoError(t, err)
	})

	t.Run("ListExternalCollectionRefreshTasks", func(t *testing.T) {
		value, err := proto.Marshal(task)
		assert.NoError(t, err)

		txn := mocks.NewMetaKv(t)
		txn.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).RunAndReturn(
			func(_ context.Context, _ string, _ int, f func([]byte, []byte) error) error {
				return f([]byte("key1"), value)
			}).Times(1)
		kc.MetaKv = txn

		tasks, err := kc.ListExternalCollectionRefreshTasks(context.Background())
		assert.NoError(t, err)
		assert.Equal(t, 1, len(tasks))
		assert.Equal(t, int64(54321), tasks[0].TaskId)
	})
	t.Run("DropExternalCollectionRefreshTask", func(t *testing.T) {
		txn := mocks.NewMetaKv(t)
		txn.EXPECT().Remove(mock.Anything, mock.Anything).Return(nil).Times(1)
		kc.MetaKv = txn

		err := kc.DropExternalCollectionRefreshTask(context.Background(), task.GetTaskId())
		assert.NoError(t, err)
	})
}

func (m *snapshotExportJobMetaKV) MultiSaveAndRemove(_ context.Context, saves map[string]string, removals []string, _ ...predicates.Predicate) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.saveErr != nil {
		return m.saveErr
	}
	for k, v := range saves {
		m.values[k] = v
	}
	for _, k := range removals {
		delete(m.values, k)
	}
	return nil
}

func (m *snapshotExportJobMetaKV) RemoveWithPrefix(_ context.Context, prefix string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.removeErr != nil {
		return m.removeErr
	}
	for key := range m.values {
		if strings.HasPrefix(key, prefix) {
			delete(m.values, key)
		}
	}
	return nil
}

func TestCatalog_ExportSnapshotTasks(t *testing.T) {
	ctx := context.Background()
	kv := newSnapshotExportJobMetaKV()
	catalog := &Catalog{MetaKv: kv, paginationSize: 2}
	require.Error(t, catalog.SaveExportSnapshotTasks(ctx, 1, &datapb.ExportSnapshotJob{Reason: string([]byte{0xff})}, nil, nil))
	require.Error(t, catalog.SaveExportSnapshotTasks(ctx, 1, nil, []*datapb.SnapshotExportCopyTask{{Result: &datapb.SnapshotExportCopyResponse{Reason: string([]byte{0xff})}}}, nil))
	first := &datapb.SnapshotExportCopyTask{TaskId: 1, SegmentEnd: 1}
	second := &datapb.SnapshotExportCopyTask{TaskId: 2, SegmentEnd: 1}
	job := &datapb.ExportSnapshotJob{JobId: 1}
	require.NoError(t, catalog.SaveExportSnapshotTasks(ctx, 1, job, []*datapb.SnapshotExportCopyTask{first}, nil))
	require.NoError(t, catalog.SaveExportSnapshotTasks(ctx, 10, nil, []*datapb.SnapshotExportCopyTask{second}, nil))
	first.Retired = true
	kv.saveErr = merr.ErrServiceUnavailable
	require.Error(t, catalog.SaveExportSnapshotTasks(ctx, 1, nil, []*datapb.SnapshotExportCopyTask{first, second}, nil))
	tasks, err := catalog.ListExportSnapshotTasks(ctx, 1)
	require.NoError(t, err)
	require.Len(t, tasks, 1)
	require.False(t, tasks[0].Retired)
	kv.saveErr = nil
	require.NoError(t, catalog.SaveExportSnapshotTasks(ctx, 1, nil, []*datapb.SnapshotExportCopyTask{first, second}, nil))
	tasks, err = catalog.ListExportSnapshotTasks(ctx, 1)
	require.NoError(t, err)
	require.Len(t, tasks, 2)
	require.True(t, tasks[0].Retired)
	require.NoError(t, catalog.SaveExportSnapshotTasks(ctx, 1, nil, nil, []int64{1}))
	tasks, err = catalog.ListExportSnapshotTasks(ctx, 1)
	require.NoError(t, err)
	require.Len(t, tasks, 1)
	kv.values[exportSnapshotTaskPrefix(1)+"3"] = "bad-protobuf"
	_, err = catalog.ListExportSnapshotTasks(ctx, 1)
	require.Error(t, err)
	delete(kv.values, exportSnapshotTaskPrefix(1)+"3")
	value, _ := proto.Marshal(first)
	kv.values[exportSnapshotTaskPrefix(1)+"3"] = string(value)
	_, err = catalog.ListExportSnapshotTasks(ctx, 1)
	require.Error(t, err)
	delete(kv.values, exportSnapshotTaskPrefix(1)+"3")
	kv.walkErr = merr.ErrServiceUnavailable
	_, err = catalog.ListExportSnapshotTasks(ctx, 1)
	require.Error(t, err)
	kv.walkErr = nil
	kv.removeErr = merr.ErrServiceUnavailable
	require.Error(t, catalog.DropExportSnapshotTasks(ctx, 1))
	kv.removeErr = nil
	require.NoError(t, catalog.DropExportSnapshotTasks(ctx, 1))
	tasks, err = catalog.ListExportSnapshotTasks(ctx, 10)
	require.NoError(t, err)
	require.Len(t, tasks, 1, "job 1 cleanup must not remove job 10")
	jobs, err := catalog.ListExportSnapshotJobs(ctx)
	require.NoError(t, err)
	require.Len(t, jobs, 1, "tasks are removed before their owning job")
}

type snapshotGetMetaKV struct {
	basekv.MetaKv
	values  map[string]string
	loadErr error
}

func (m *snapshotGetMetaKV) Load(_ context.Context, key string) (string, error) {
	if m.loadErr != nil {
		return "", m.loadErr
	}
	if v, ok := m.values[key]; ok {
		return v, nil
	}
	return "", merr.WrapErrIoKeyNotFound(key)
}

func (m *snapshotGetMetaKV) Save(_ context.Context, k, v string) error {
	m.values[k] = v
	return nil
}

func TestCatalog_GetSnapshot(t *testing.T) {
	ctx := t.Context()
	kv := &snapshotGetMetaKV{values: make(map[string]string)}
	catalog := &Catalog{MetaKv: kv}

	got, exists, err := catalog.GetSnapshot(ctx, 100, 1)
	require.NoError(t, err)
	require.False(t, exists)
	require.Nil(t, got)

	kv.loadErr = merr.ErrServiceUnavailable
	_, _, err = catalog.GetSnapshot(ctx, 100, 1)
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	kv.loadErr = nil

	kv.values[buildSnapshotKey(100, 1)] = "bad-proto"
	_, _, err = catalog.GetSnapshot(ctx, 100, 1)
	require.Error(t, err)

	want := &datapb.SnapshotInfo{
		Id:               1,
		CollectionId:     100,
		Name:             "s1",
		State:            datapb.SnapshotState_SnapshotStatePending,
		PendingStartTime: 10,
	}
	require.NoError(t, catalog.SaveSnapshot(ctx, want))
	got, exists, err = catalog.GetSnapshot(ctx, 100, 1)
	require.NoError(t, err)
	require.True(t, exists)
	require.True(t, proto.Equal(want, got))
}

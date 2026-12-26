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

package querycoordv2

import (
	"context"
	"sync"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks/streamingcoord/server/mock_broadcaster"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type loadIndexSourceForTest struct {
	types.MixCoord
	mu      sync.Mutex
	indexes map[int64][]*indexpb.IndexInfo
}

func (s *loadIndexSourceForTest) QueryViewCollectionIndexInfos(collectionID int64, _ ...int64) []*indexpb.IndexInfo {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]*indexpb.IndexInfo(nil), s.indexes[collectionID]...)
}

func (s *loadIndexSourceForTest) setIndexes(collectionID int64, indexes []*indexpb.IndexInfo) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.indexes[collectionID] = indexes
}

func TestLoadRejectsDroppedVectorIndexUnderCollectionLock(t *testing.T) {
	const (
		collectionID = int64(100)
		pkFieldID    = int64(100)
		vecFieldID   = int64(101)
		pkIndexID    = int64(2000)
		vecIndexID   = int64(1000)
	)

	schemaWithVector := func() *schemapb.CollectionSchema {
		return &schemapb.CollectionSchema{
			Name: "test_collection",
			Fields: []*schemapb.FieldSchema{
				{FieldID: pkFieldID, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: vecFieldID, Name: "vector", DataType: schemapb.DataType_FloatVector},
			},
		}
	}

	for _, loadPartitions := range []bool{false, true} {
		opName := "LoadCollection"
		if loadPartitions {
			opName = "LoadPartitions"
		}
		for _, tc := range []struct {
			name            string
			remainingUnderL []*indexpb.IndexInfo
		}{
			{
				name: "vector index dropped while scalar index remains",
				remainingUnderL: []*indexpb.IndexInfo{
					{CollectionID: collectionID, FieldID: pkFieldID, IndexID: pkIndexID, IndexName: "id"},
				},
			},
			{
				name:            "vector index dropped with no remaining indexes",
				remainingUnderL: nil,
			},
			{
				name: "only invisible vector index remains",
				remainingUnderL: []*indexpb.IndexInfo{
					{
						CollectionID: collectionID,
						FieldID:      vecFieldID,
						IndexID:      vecIndexID,
						IndexName:    "vector",
						IndexParams:  []*commonpb.KeyValuePair{{Key: common.IndexVisibleKey, Value: "false"}},
					},
				},
			},
		} {
			t.Run(opName+"/"+tc.name, func(t *testing.T) {
				ctx := context.Background()
				server, _, _ := newLoadConfigQViewsServer(t)
				coll := testDescribeCollection(collectionID, []string{"v0"})
				coll.Schema = schemaWithVector()
				putTestCollection(server, coll, 10, 20)

				indexSource := &loadIndexSourceForTest{
					indexes: map[int64][]*indexpb.IndexInfo{
						collectionID: {
							{CollectionID: collectionID, FieldID: vecFieldID, IndexID: vecIndexID, IndexName: "vector"},
							{CollectionID: collectionID, FieldID: pkFieldID, IndexID: pkIndexID, IndexName: "id"},
						},
					},
				}
				server.mixCoord = indexSource

				bapi := mock_broadcaster.NewMockBroadcastAPI(t)
				bapi.EXPECT().Close().Return().Once()
				lock := mockey.Mock((*Server).startBroadcastWithCollectionIDLock).To(
					func(_ *Server, _ context.Context, cid int64) (broadcaster.BroadcastAPI, error) {
						// Simulate a concurrent DropIndex finishing under the collection lock
						// before this load acquires it.
						indexSource.setIndexes(cid, tc.remainingUnderL)
						return bapi, nil
					},
				).Build()
				defer lock.UnPatch()

				staleFieldIndexID := map[int64]int64{
					vecFieldID: vecIndexID,
					pkFieldID:  pkIndexID,
				}
				var err error
				if loadPartitions {
					err = server.broadcastAlterLoadConfigCollectionV2ForLoadPartitions(ctx, &querypb.LoadPartitionsRequest{
						CollectionID: collectionID,
						PartitionIDs: []int64{10},
						FieldIndexID: staleFieldIndexID,
						LoadFields:   []int64{pkFieldID, vecFieldID},
					})
				} else {
					err = server.broadcastAlterLoadConfigCollectionV2ForLoadCollection(ctx, false, &querypb.LoadCollectionRequest{
						CollectionID: collectionID,
						FieldIndexID: staleFieldIndexID,
						LoadFields:   []int64{pkFieldID, vecFieldID},
					})
				}
				require.ErrorIs(t, err, merr.ErrParameterInvalid)
				require.Contains(t, err.Error(), "there is no vector index on field: [vector]")
				bapi.AssertNotCalled(t, "Broadcast", mock.Anything, mock.Anything)
			})
		}
	}
}

func TestLoadRefreshesFieldIndexesUnderCollectionLock(t *testing.T) {
	const (
		collectionID  = int64(100)
		pkFieldID     = int64(100)
		vecFieldID    = int64(101)
		skipFieldID   = int64(102)
		oldVecIndexID = int64(1000)
		newVecIndexID = int64(1500)
		highVecIdxID  = int64(1600)
		pkIndexID     = int64(2000)
	)

	t.Run("refreshes recreated vector index and drops stale scalar index", func(t *testing.T) {
		ctx := context.Background()
		server, _, _ := newLoadConfigQViewsServer(t)
		coll := testDescribeCollection(collectionID, []string{"v0"})
		coll.Schema = &schemapb.CollectionSchema{
			Name: "test_collection",
			Fields: []*schemapb.FieldSchema{
				{FieldID: pkFieldID, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: vecFieldID, Name: "vector", DataType: schemapb.DataType_FloatVector},
				{
					FieldID:    skipFieldID,
					Name:       "skipped_vec",
					DataType:   schemapb.DataType_FloatVector,
					TypeParams: []*commonpb.KeyValuePair{{Key: common.FieldSkipLoadKey, Value: "true"}},
				},
			},
		}
		putTestCollection(server, coll, 10)

		indexSource := &loadIndexSourceForTest{
			indexes: map[int64][]*indexpb.IndexInfo{
				collectionID: {
					nil,
					{CollectionID: collectionID, FieldID: pkFieldID, IndexID: -pkFieldID, IndexName: "__milvus_pk_lookup"},
					{CollectionID: collectionID, FieldID: vecFieldID, IndexID: highVecIdxID, IndexName: "vector_v2"},
					{CollectionID: collectionID, FieldID: vecFieldID, IndexID: newVecIndexID, IndexName: "vector_v1"},
				},
			},
		}
		server.mixCoord = indexSource

		var captured message.BroadcastMutableMessage
		registerCaptureBroadcast(t, func(msg message.BroadcastMutableMessage) {
			captured = msg
		})

		err := server.broadcastAlterLoadConfigCollectionV2ForLoadCollection(ctx, false, &querypb.LoadCollectionRequest{
			CollectionID: collectionID,
			FieldIndexID: map[int64]int64{
				vecFieldID: oldVecIndexID,
				pkFieldID:  pkIndexID,
			},
		})
		require.NoError(t, err)
		require.NotNil(t, captured)

		header := message.MustAsBroadcastAlterLoadConfigMessageV2(captured).Header()
		fieldToIndex := make(map[int64]int64, len(header.GetLoadFields()))
		for _, lf := range header.GetLoadFields() {
			fieldToIndex[lf.GetFieldId()] = lf.GetIndexId()
		}
		require.Equal(t, map[int64]int64{
			pkFieldID:  0,
			vecFieldID: newVecIndexID,
		}, fieldToIndex)
	})

	t.Run("scalar-only collection loads with no indexes", func(t *testing.T) {
		ctx := context.Background()
		server, _, _ := newLoadConfigQViewsServer(t)
		coll := testDescribeCollection(collectionID, []string{"v0"})
		coll.Schema = &schemapb.CollectionSchema{
			Name: "scalar_collection",
			Fields: []*schemapb.FieldSchema{
				{FieldID: pkFieldID, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			},
		}
		putTestCollection(server, coll, 10)
		server.mixCoord = &loadIndexSourceForTest{indexes: map[int64][]*indexpb.IndexInfo{}}

		var captured message.BroadcastMutableMessage
		registerCaptureBroadcast(t, func(msg message.BroadcastMutableMessage) {
			captured = msg
		})

		err := server.broadcastAlterLoadConfigCollectionV2ForLoadCollection(ctx, false, &querypb.LoadCollectionRequest{
			CollectionID: collectionID,
		})
		require.NoError(t, err)
		require.NotNil(t, captured)
	})
}

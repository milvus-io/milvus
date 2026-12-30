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

package snapshot

import (
	"context"
	"encoding/json"
	"fmt"
	"path"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
	"github.com/milvus-io/milvus/tests/integration"
)

type SnapshotRestoreSuite struct {
	integration.MiniClusterSuite
	inline bool
	small  bool
}

func (s *SnapshotRestoreSuite) SetupSuite() {
	s.WithMilvusConfig("common.storage.useLoonFFI", "true")
	if s.inline {
		s.WithMilvusConfig("dataCoord.index.writeSegmentIndexToManifest", "true")
		s.WithMilvusConfig("dataCoord.snapshot.inlineV3MetadataEnabled", "true")
	}
	if s.small {
		s.WithMilvusConfig("dataCoord.snapshot.enableSmallSnapshotOptimize", "true")
		s.WithMilvusConfig("dataCoord.snapshot.materializeOnDescribe", "false")
	}
	s.MiniClusterSuite.SetupSuite()
}

func TestSnapshotRestore(t *testing.T) {
	t.Run("StorageV3", func(t *testing.T) {
		suite.Run(t, &SnapshotRestoreSuite{})
	})
	t.Run("InlineStorageV3", func(t *testing.T) {
		suite.Run(t, &SnapshotRestoreSuite{inline: true})
	})
	t.Run("MetaKV", func(t *testing.T) {
		suite.Run(t, &SnapshotRestoreSuite{inline: true, small: true})
	})
}

// TestSnapshotRestoreWithDynamicField verifies that snapshot restore correctly
// handles collections with dynamic fields (JSON) and that the restored collection
// can be loaded and queried successfully.
//
// This is a regression test for https://github.com/milvus-io/milvus/issues/48579
// where LoadCollection hangs at 90% after restoring a StorageV3 collection with
// dynamic fields, because json_key_index buildIDs were incorrectly remapped during
// CopySegment, causing QueryNode 404 errors when loading the LOON manifest.
func (s *SnapshotRestoreSuite) TestSnapshotRestoreWithDynamicField() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	c := s.Cluster

	const (
		dim    = 128
		rowNum = 3000
	)

	collectionName := "TestSnapshotRestore_" + funcutil.GenRandomStr()

	// Step 1: Create collection with JSON field and dynamic fields enabled
	schema := &schemapb.CollectionSchema{
		Name:               collectionName,
		EnableDynamicField: true,
		Fields: []*schemapb.FieldSchema{
			{
				FieldID:      100,
				Name:         "id",
				IsPrimaryKey: true,
				DataType:     schemapb.DataType_Int64,
			},
			{
				FieldID:  101,
				Name:     "metadata",
				DataType: schemapb.DataType_JSON,
			},
			{
				FieldID:  102,
				Name:     "embeddings",
				DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.DimKey, Value: strconv.Itoa(dim)},
				},
			},
		},
	}
	marshaledSchema, err := proto.Marshal(schema)
	s.NoError(err)

	createResp, err := c.MilvusClient.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{
		CollectionName: collectionName,
		Schema:         marshaledSchema,
		ShardsNum:      common.DefaultShardsNum,
	})
	s.NoError(err)
	s.Equal(commonpb.ErrorCode_Success, createResp.GetErrorCode())
	mlog.Info(context.TODO(), "Created collection", mlog.String("name", collectionName))

	// Step 2: Create indexes
	// Vector index (HNSW)
	createIdxResp, err := c.MilvusClient.CreateIndex(ctx, &milvuspb.CreateIndexRequest{
		CollectionName: collectionName,
		FieldName:      "embeddings",
		IndexName:      "vec_idx",
		ExtraParams:    integration.ConstructIndexParam(dim, integration.IndexHNSW, metric.L2),
	})
	s.NoError(err)
	s.Equal(commonpb.ErrorCode_Success, createIdxResp.GetErrorCode())

	// JSON path index on metadata["category"]
	createIdxResp, err = c.MilvusClient.CreateIndex(ctx, &milvuspb.CreateIndexRequest{
		CollectionName: collectionName,
		FieldName:      "metadata",
		IndexName:      "idx_category",
		ExtraParams: []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: "INVERTED"},
			{Key: "json_path", Value: `metadata["category"]`},
			{Key: "json_cast_type", Value: "varchar"},
		},
	})
	s.NoError(err)
	s.Equal(commonpb.ErrorCode_Success, createIdxResp.GetErrorCode())

	s.WaitForIndexBuiltWithIndexName(ctx, collectionName, "embeddings", "vec_idx")
	s.WaitForIndexBuiltWithIndexName(ctx, collectionName, "metadata", "idx_category")
	mlog.Info(context.TODO(), "Indexes built")

	// Step 3: Insert data with JSON content
	idData := make([]int64, rowNum)
	jsonData := make([][]byte, rowNum)
	vecData := make([]float32, rowNum*dim)
	categories := []string{"electronics", "books", "clothing", "food", "toys"}

	for i := 0; i < rowNum; i++ {
		idData[i] = int64(i)
		category := categories[i%len(categories)]
		data := map[string]interface{}{
			"category": category,
			"price":    float64(i) * 1.5,
			"stock":    i * 10,
		}
		jsonBytes, marshalErr := json.Marshal(data)
		s.NoError(marshalErr)
		jsonData[i] = jsonBytes

		for j := 0; j < dim; j++ {
			vecData[i*dim+j] = float32(i*dim+j) * 0.001
		}
	}

	insertResult, err := c.MilvusClient.Insert(ctx, &milvuspb.InsertRequest{
		CollectionName: collectionName,
		FieldsData: []*schemapb.FieldData{
			{
				Type:      schemapb.DataType_Int64,
				FieldName: "id",
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_LongData{
							LongData: &schemapb.LongArray{Data: idData},
						},
					},
				},
			},
			{
				Type:      schemapb.DataType_JSON,
				FieldName: "metadata",
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_JsonData{
							JsonData: &schemapb.JSONArray{Data: jsonData},
						},
					},
				},
			},
			{
				Type:      schemapb.DataType_FloatVector,
				FieldName: "embeddings",
				Field: &schemapb.FieldData_Vectors{
					Vectors: &schemapb.VectorField{
						Dim: dim,
						Data: &schemapb.VectorField_FloatVector{
							FloatVector: &schemapb.FloatArray{Data: vecData},
						},
					},
				},
			},
		},
		NumRows: uint32(rowNum),
	})
	s.NoError(err)
	s.Equal(commonpb.ErrorCode_Success, insertResult.GetStatus().GetErrorCode())
	mlog.Info(context.TODO(), "Inserted data", mlog.Int("rows", rowNum))

	// Step 4: Flush
	flushResp, err := c.MilvusClient.Flush(ctx, &milvuspb.FlushRequest{
		CollectionNames: []string{collectionName},
	})
	s.NoError(err)
	segmentIDs, has := flushResp.GetFlushCollSegIDs()[collectionName]
	s.True(has)
	s.NotEmpty(segmentIDs.GetData())
	flushTs, has := flushResp.GetCollFlushTs()[collectionName]
	s.True(has)
	s.WaitForFlush(ctx, segmentIDs.GetData(), flushTs, "", collectionName)
	mlog.Info(context.TODO(), "Flushed")

	// Step 5: Load and verify initial data
	loadResp, err := c.MilvusClient.LoadCollection(ctx, &milvuspb.LoadCollectionRequest{
		CollectionName: collectionName,
	})
	s.NoError(err)
	s.Equal(commonpb.ErrorCode_Success, loadResp.GetErrorCode())
	s.WaitForLoad(ctx, collectionName)

	queryResult, err := c.MilvusClient.Query(ctx, &milvuspb.QueryRequest{
		CollectionName: collectionName,
		Expr:           "",
		OutputFields:   []string{"count(*)"},
	})
	s.NoError(err)
	s.Equal(commonpb.ErrorCode_Success, queryResult.GetStatus().GetErrorCode())
	initialCount := queryResult.GetFieldsData()[0].GetScalars().GetLongData().GetData()[0]
	s.Equal(int64(rowNum), initialCount)
	mlog.Info(context.TODO(), "Verified initial data", mlog.Int64("count", initialCount))
	segments, err := c.ShowSegments(collectionName)
	s.Require().NoError(err)
	flushedSegments := 0
	for _, segment := range segments {
		if segment.GetState() == commonpb.SegmentState_Flushed && segment.GetNumOfRows() > 0 {
			flushedSegments++
			s.Require().EqualValues(storage.StorageV3, segment.GetStorageVersion())
			s.Require().NotEmpty(segment.GetManifestPath())
		}
	}
	s.Require().Positive(flushedSegments)

	if s.inline {
		// Wait for the flushed segment's manifest-backed indexes to finish building.
		// Default PK-indexed flushes do not run sort compaction, so IsSorted stays false.
		// Also wait for the JSON stats. A background task adds them, and a snapshot only
		// has what the segment had at that moment, while verifyInlineSnapshot compares
		// it with the segment as it is later.
		const jsonFields = 2 // metadata and the dynamic field
		s.WaitForIndexBuiltWithIndexName(ctx, collectionName, "embeddings", "vec_idx")
		s.WaitForIndexBuiltWithIndexName(ctx, collectionName, "metadata", "idx_category")
		s.Require().Eventually(func() bool {
			segments, err := c.ShowSegments(collectionName)
			if err != nil {
				return false
			}
			ready := false
			for _, segment := range segments {
				if segment.GetState() == commonpb.SegmentState_Flushed && !segment.GetIsInvisible() && segment.GetNumOfRows() > 0 {
					if !segment.GetManifestHasIndex() || len(segment.GetJsonKeyStats()) < jsonFields {
						return false
					}
					ready = true
				}
			}
			return ready
		}, 2*time.Minute, 200*time.Millisecond)
	}

	// Step 6: Create snapshot
	snapshotName := fmt.Sprintf("snap_%s", funcutil.GenRandomStr())
	createSnapResp, err := c.MilvusClient.CreateSnapshot(ctx, &milvuspb.CreateSnapshotRequest{
		Name:           snapshotName,
		CollectionName: collectionName,
		Description:    "snapshot restore load test",
	})
	err = merr.CheckRPCCall(createSnapResp, err)
	s.NoError(err)
	mlog.Info(context.TODO(), "Created snapshot", mlog.String("name", snapshotName))

	if s.small {
		info := s.snapshotCatalogInfo(ctx, snapshotName)
		s.Require().Equal(datapb.SnapshotStorageMode_SnapshotStorageModeMetaKV, info.GetStorageMode())
		s.Require().Greater(info.GetMetakvPayloadBytes(), int64(0))
		_, metadataPath := snapshotstorage.GetSnapshotPaths(c.ChunkManager.RootPath(), info.GetCollectionId(), info.GetId())
		exists, err := c.ChunkManager.Exist(ctx, metadataPath)
		s.Require().NoError(err)
		s.Require().False(exists, "inline creation must not publish an object")
		described, err := c.MilvusClient.DescribeSnapshot(ctx, &milvuspb.DescribeSnapshotRequest{Name: snapshotName, CollectionName: collectionName})
		s.Require().NoError(merr.CheckRPCCall(described, err))
		s.Require().Empty(described.GetS3Location())
	}

	// Step 7: Insert more data after snapshot (to verify point-in-time restore)
	extraIDs := make([]int64, 1000)
	extraJSON := make([][]byte, 1000)
	extraVec := make([]float32, 1000*dim)
	for i := 0; i < 1000; i++ {
		extraIDs[i] = int64(rowNum + i)
		jsonBytes, _ := json.Marshal(map[string]interface{}{"category": "extra", "price": 0.0})
		extraJSON[i] = jsonBytes
		for j := 0; j < dim; j++ {
			extraVec[i*dim+j] = 0.001
		}
	}
	extraInsert, err := c.MilvusClient.Insert(ctx, &milvuspb.InsertRequest{
		CollectionName: collectionName,
		FieldsData: []*schemapb.FieldData{
			{
				Type: schemapb.DataType_Int64, FieldName: "id",
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: extraIDs}},
				}},
			},
			{
				Type: schemapb.DataType_JSON, FieldName: "metadata",
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_JsonData{JsonData: &schemapb.JSONArray{Data: extraJSON}},
				}},
			},
			{
				Type: schemapb.DataType_FloatVector, FieldName: "embeddings",
				Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
					Dim:  dim,
					Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: extraVec}},
				}},
			},
		},
		NumRows: 1000,
	})
	s.NoError(err)
	s.Equal(commonpb.ErrorCode_Success, extraInsert.GetStatus().GetErrorCode())

	// Step 8: Restore snapshot to a new collection
	restoredCollName := fmt.Sprintf("restored_%s", funcutil.GenRandomStr())
	restoreResp, err := c.MilvusClient.RestoreSnapshot(ctx, &milvuspb.RestoreSnapshotRequest{
		Name:                 snapshotName,
		CollectionName:       collectionName,
		TargetCollectionName: restoredCollName,
	})
	err = merr.CheckRPCCall(restoreResp, err)
	s.Require().NoError(err)
	jobID := restoreResp.GetJobId()
	s.Require().NotZero(jobID)
	mlog.Info(context.TODO(), "Restore started", mlog.FieldJobID(jobID), mlog.String("target", restoredCollName))

	// Step 9: Wait for restore to complete
	s.waitForRestoreComplete(ctx, jobID)
	mlog.Info(context.TODO(), "Restore completed")

	// Step 10: Load restored collection - this is where the bug manifests
	// (LoadCollection would hang at ~90% if json_key_index buildIDs were remapped)
	loadRestored, err := c.MilvusClient.LoadCollection(ctx, &milvuspb.LoadCollectionRequest{
		CollectionName: restoredCollName,
	})
	s.NoError(err)
	s.Equal(commonpb.ErrorCode_Success, loadRestored.GetErrorCode())
	s.WaitForLoad(ctx, restoredCollName)
	mlog.Info(context.TODO(), "Loaded restored collection")

	// Step 11: Verify restored data count matches snapshot point-in-time
	queryRestored, err := c.MilvusClient.Query(ctx, &milvuspb.QueryRequest{
		CollectionName: restoredCollName,
		Expr:           "",
		OutputFields:   []string{"count(*)"},
	})
	s.NoError(err)
	s.Equal(commonpb.ErrorCode_Success, queryRestored.GetStatus().GetErrorCode())
	restoredCount := queryRestored.GetFieldsData()[0].GetScalars().GetLongData().GetData()[0]
	s.Equal(int64(rowNum), restoredCount, "Restored count should match snapshot point-in-time, not include post-snapshot inserts")
	mlog.Info(context.TODO(), "Verified restored data count", mlog.Int64("count", restoredCount))

	// Step 12: Verify JSON path index is functional via filter query
	categoryQuery, err := c.MilvusClient.Query(ctx, &milvuspb.QueryRequest{
		CollectionName: restoredCollName,
		Expr:           `metadata["category"] == "electronics"`,
		OutputFields:   []string{"count(*)"},
	})
	s.NoError(err)
	s.Equal(commonpb.ErrorCode_Success, categoryQuery.GetStatus().GetErrorCode())
	categoryCount := categoryQuery.GetFieldsData()[0].GetScalars().GetLongData().GetData()[0]
	// "electronics" is categories[0], assigned to i%5==0, so count = rowNum/5
	s.Equal(int64(rowNum/5), categoryCount, "JSON path index filter should return correct count")
	mlog.Info(context.TODO(), "Verified JSON path index query", mlog.Int64("electronicsCount", categoryCount))

	// Step 13: Verify search works on restored collection
	searchVec := make([]float32, dim)
	for i := range searchVec {
		searchVec[i] = 0.1
	}
	searchResult, err := c.MilvusClient.Search(ctx, integration.ConstructSearchRequest(
		"", restoredCollName, "", "embeddings",
		schemapb.DataType_FloatVector, nil, metric.L2,
		integration.GetSearchParams(integration.IndexHNSW, metric.L2),
		1, dim, 10, -1,
	))
	err = merr.CheckRPCCall(searchResult, err)
	s.NoError(err)
	s.NotEmpty(searchResult.GetResults().GetIds())
	mlog.Info(context.TODO(), "Verified search on restored collection")

	if s.inline {
		s.verifyInlineSnapshot(ctx, collectionName, snapshotName)
		second := "snap_" + funcutil.GenRandomStr()
		resp, err := c.MilvusClient.CreateSnapshot(ctx, &milvuspb.CreateSnapshotRequest{Name: second, CollectionName: restoredCollName})
		s.Require().NoError(merr.CheckRPCCall(resp, err))
		s.verifyInlineSnapshot(ctx, restoredCollName, second)
		target := "restored_" + funcutil.GenRandomStr()
		restore, err := c.MilvusClient.RestoreSnapshot(ctx, &milvuspb.RestoreSnapshotRequest{
			Name: second, CollectionName: restoredCollName, TargetCollectionName: target,
		})
		s.Require().NoError(merr.CheckRPCCall(restore, err))
		s.waitForRestoreComplete(ctx, restore.GetJobId())
		loaded, err := c.MilvusClient.LoadCollection(ctx, &milvuspb.LoadCollectionRequest{CollectionName: target})
		s.Require().NoError(merr.CheckRPCCall(loaded, err))
		s.WaitForLoad(ctx, target)
		result, err := c.MilvusClient.Query(ctx, &milvuspb.QueryRequest{
			CollectionName: target, Expr: `metadata["category"] == "electronics"`, OutputFields: []string{"count(*)"},
		})
		s.Require().NoError(merr.CheckRPCCall(result, err))
		s.Equal(int64(rowNum/5), result.GetFieldsData()[0].GetScalars().GetLongData().GetData()[0])
		dropped, err := c.MilvusClient.DropSnapshot(ctx, &milvuspb.DropSnapshotRequest{Name: second, CollectionName: restoredCollName})
		s.Require().NoError(merr.CheckRPCCall(dropped, err))
	}

	// Cleanup
	dropSnap, err := c.MilvusClient.DropSnapshot(ctx, &milvuspb.DropSnapshotRequest{
		Name:           snapshotName,
		CollectionName: collectionName,
	})
	err = merr.CheckRPCCall(dropSnap, err)
	s.NoError(err)
	mlog.Info(context.TODO(), "Test completed: snapshot restore with dynamic field and JSON path index verified")
}

func (s *SnapshotRestoreSuite) verifyInlineSnapshot(ctx context.Context, collection, snapshot string) {
	described, err := s.Cluster.MilvusClient.DescribeSnapshot(ctx, &milvuspb.DescribeSnapshotRequest{Name: snapshot, CollectionName: collection})
	s.Require().NoError(merr.CheckRPCCall(described, err))
	if s.small {
		s.Require().Empty(described.GetS3Location())
		info := s.snapshotCatalogInfo(ctx, snapshot)
		payloadKey := path.Join(s.Cluster.RootPath(), "meta", "datacoord-meta/snapshot-payload", fmt.Sprint(info.GetCollectionId()), fmt.Sprint(info.GetId()))
		payload, err := s.Cluster.EtcdCli.Get(ctx, payloadKey)
		s.Require().NoError(err)
		s.Require().Len(payload.Kvs, 1)
		restore := s.Cluster.MustModifyMilvusConfig(map[string]string{"dataCoord.snapshot.materializeOnDescribe": "true"})
		defer restore()
		described, err = s.Cluster.MilvusClient.DescribeSnapshot(ctx, &milvuspb.DescribeSnapshotRequest{Name: snapshot, CollectionName: collection})
		s.Require().NoError(merr.CheckRPCCall(described, err))
		s.Require().NotEmpty(described.GetS3Location())
		current := s.snapshotCatalogInfo(ctx, snapshot)
		s.Require().Equal(info.GetId(), current.GetId())
		s.Require().Equal(datapb.SnapshotStorageMode_SnapshotStorageModeMetaKV, current.GetStorageMode())
		s.Require().True(current.GetS3Materialized())
		payload, err = s.Cluster.EtcdCli.Get(ctx, payloadKey)
		s.Require().NoError(err)
		s.Require().Len(payload.Kvs, 1)
	}
	reader := snapshotstorage.NewSnapshotReader(s.Cluster.ChunkManager)
	metadata, err := reader.ReadMetadata(ctx, snapshotstorage.NormalizeSnapshotObjectPath(described.GetS3Location()))
	s.Require().NoError(err)
	s.Require().Empty(metadata.GetManifestList())
	s.Require().NotEmpty(metadata.GetStoragev2ManifestList())
	segments, err := s.Cluster.ShowSegments(collection)
	s.Require().NoError(err)
	for _, entry := range metadata.GetStoragev2ManifestList() {
		inline := entry.GetSegmentMeta()
		s.Require().NotNil(inline)
		found := false
		for _, segment := range segments {
			if segment.GetID() != entry.GetSegmentId() {
				continue
			}
			found = true
			s.Require().Len(inline.GetTextIndexBuildIds(), len(segment.GetTextStatsLogs()))
			for field, stats := range segment.GetTextStatsLogs() {
				s.Equal(stats.GetBuildID(), inline.GetTextIndexBuildIds()[field])
			}
			s.Require().Len(inline.GetJsonKeyIndexBuildIds(), len(segment.GetJsonKeyStats()))
			for field, stats := range segment.GetJsonKeyStats() {
				s.Equal(stats.GetBuildID(), inline.GetJsonKeyIndexBuildIds()[field])
			}
		}
		s.Require().True(found, "segment %d absent from catalog", entry.GetSegmentId())
	}
}

// waitForRestoreComplete polls GetRestoreSnapshotState until the restore job completes or fails.
func (s *SnapshotRestoreSuite) waitForRestoreComplete(ctx context.Context, jobID int64) {
	for {
		select {
		case <-ctx.Done():
			s.FailNow("timeout waiting for restore to complete")
			return
		default:
			time.Sleep(1 * time.Second)
		}

		resp, err := s.Cluster.MilvusClient.GetRestoreSnapshotState(ctx, &milvuspb.GetRestoreSnapshotStateRequest{
			JobId: jobID,
		})
		err = merr.CheckRPCCall(resp, err)
		s.Require().NoError(err)

		info := resp.GetInfo()
		state := info.GetState()
		mlog.Info(ctx, "Restore progress", mlog.Int32("progress", info.GetProgress()), mlog.String("state", state.String()))

		switch state {
		case milvuspb.RestoreSnapshotState_RestoreSnapshotCompleted:
			return
		case milvuspb.RestoreSnapshotState_RestoreSnapshotFailed:
			s.FailNow("restore failed: " + info.GetReason())
			return
		}
	}
}

func (s *SnapshotRestoreSuite) snapshotCatalogInfo(ctx context.Context, name string) *datapb.SnapshotInfo {
	response, err := s.Cluster.EtcdCli.Get(ctx, path.Join(s.Cluster.RootPath(), "meta", "datacoord-meta/snapshot")+"/", clientv3.WithPrefix())
	s.Require().NoError(err)
	for _, value := range response.Kvs {
		info := &datapb.SnapshotInfo{}
		s.Require().NoError(proto.Unmarshal(value.Value, info))
		if info.GetName() == name {
			return info
		}
	}
	s.T().Fatalf("snapshot %s absent from catalog", name)
	return nil
}

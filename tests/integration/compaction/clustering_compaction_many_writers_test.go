// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
// Copyright (c) KIOXIA Corporation. All rights reserved.
// Licensed under the MIT license.
package compaction

import (
	"context"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/hardware"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/tests/integration"
)

// manyWritersEnv enables the test. It is heavy (minutes to hours), so it does not run by default.
const manyWritersEnv = "MILVUS_INTEG_MANY_WRITERS"

// The close load of the 100B clustering compaction depends on the number of output writers and
// the flush pool size, not on the data volume: flushAll closes every cluster writer through the
// flush pool. The test therefore keeps the writer count and pool sizes of the 100B run and shrinks
// the rows per output segment. numClusters = ceil(raw / (SegmentMaxSize * preferRatio)) *
// maxCentroidsPerSegment, so preferRatio is set to make each output segment rowsPerSegment rows.
const (
	manyWritersSegmentMaxSizeMB = 1
	// segment size while inserting; small enough to give the mapping workers several input segments
	manyWritersInsertSegmentMB   = 256
	manyWritersCentroidsPerGroup = 2
	// bytes per insert request; must stay below the WAL message and growing segment limits
	manyWritersInsertBytes = 2 * 1024 * 1024
	// k-means sample size, in vectors per centroid
	trainVectorsPerCentroid = 6
)

func envInt(key string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(key)); err == nil && v > 0 {
		return v
	}
	return def
}

type ClusteringCompactionManyWritersSuite struct {
	integration.MiniClusterSuite

	writers        int
	rowsPerSegment int
	dim            int
	preferRatio    float64
}

func (s *ClusteringCompactionManyWritersSuite) SetupSuite() {
	s.writers = envInt("MANY_WRITERS_TARGET", 6628)
	s.rowsPerSegment = envInt("MANY_WRITERS_ROWS_PER_SEGMENT", 256)
	// 1024 matches the 100B collection, so each writer holds as many bytes at close as there
	s.dim = envInt("MANY_WRITERS_DIM", 16)
	segmentBytes := float64(s.rowsPerSegment * s.dim * 4)
	s.preferRatio = segmentBytes / float64(manyWritersSegmentMaxSizeMB*1024*1024)

	// shape of the plan
	s.WithMilvusConfig(paramtable.Get().CommonCfg.EnableVectorClusteringKey.Key, "true")
	s.WithMilvusConfig(paramtable.Get().DataCoordCfg.EnableAutoCompaction.Key, "false")
	s.WithMilvusConfig(paramtable.Get().DataCoordCfg.SegmentMaxSize.Key, strconv.Itoa(manyWritersInsertSegmentMB))
	s.WithMilvusConfig(paramtable.Get().DataCoordCfg.ClusteringCompactionMaxSegmentSizeRatio.Key, "3")
	s.WithMilvusConfig(paramtable.Get().DataCoordCfg.ClusteringCompactionMaxCentroidsPerSegment.Key, strconv.Itoa(manyWritersCentroidsPerGroup))
	s.WithMilvusConfig(paramtable.Get().DataCoordCfg.ClusteringCompactionMaxCentroidsNum.Key, "102400")
	// k-means runs on CPU here and its cost grows with the sample size, so train on a few vectors
	// per centroid. The centroids only decide which writer a row goes to; the close load does not
	// depend on their quality.
	trainBytes := float64(trainVectorsPerCentroid * manyWritersCentroidsPerGroup * s.writers * s.dim * 4)
	trainRatio := trainBytes / float64(hardware.GetMemoryCount())
	s.WithMilvusConfig(paramtable.Get().DataCoordCfg.ClusteringCompactionMaxTrainSizeRatio.Key, strconv.FormatFloat(trainRatio, 'g', -1, 64))
	// a small sample of random vectors gives uneven clusters; do not reject them as data skew
	s.WithMilvusConfig(paramtable.Get().DataCoordCfg.ClusteringCompactionMinClusterSizeRatio.Key, "0.000001")
	s.WithMilvusConfig(paramtable.Get().DataCoordCfg.ClusteringCompactionMaxClusterSizeRatio.Key, "1000")
	s.WithMilvusConfig(paramtable.Get().DataCoordCfg.TaskCheckInterval.Key, "1")
	s.WithMilvusConfig(paramtable.Get().DataCoordCfg.TaskScheduleInterval.Key, "100")

	// datanode settings of the 100B run
	s.WithMilvusConfig(paramtable.Get().DataNodeCfg.ClusteringCompactionWorkerPoolSize.Key, strconv.Itoa(envInt("MANY_WRITERS_WORK_POOL", 1024)))
	s.WithMilvusConfig(paramtable.Get().DataNodeCfg.ClusteringCompactionFlushPoolSize.Key, strconv.Itoa(envInt("MANY_WRITERS_FLUSH_POOL", 32)))
	s.WithMilvusConfig(paramtable.Get().DataNodeCfg.ClusteringCompactionMemoryBufferRatio.Key, "0.1")
	s.WithMilvusConfig(paramtable.Get().DataNodeCfg.BinLogMaxSize.Key, "524288")
	s.WithMilvusConfig(paramtable.Get().CommonCfg.MaxBloomFalsePositive.Key, "0.5")

	s.MiniClusterSuite.SetupSuite()
}

// TestManyWritersClose runs a vector clustering compaction with as many output writers as the
// 100B run and checks that every row reaches an output segment once all writers are closed.
func (s *ClusteringCompactionManyWritersSuite) TestManyWritersClose() {
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Hour)
	defer cancel()
	c := s.Cluster

	rowNum := s.writers * s.rowsPerSegment
	collectionName := "TestManyWritersClose" + funcutil.GenRandomStr()
	mlog.Info(ctx, "many writers test start", mlog.Int("writers", s.writers),
		mlog.Int("rowsPerSegment", s.rowsPerSegment), mlog.Int("dim", s.dim), mlog.Int("rows", rowNum))

	schema := ConstructVectorClusteringSchema(collectionName, s.dim, true)
	marshaledSchema, err := proto.Marshal(schema)
	s.Require().NoError(err)
	createStatus, err := c.MilvusClient.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{
		CollectionName: collectionName,
		Schema:         marshaledSchema,
		ShardsNum:      1,
	})
	s.Require().NoError(err)
	s.Require().Equal(commonpb.ErrorCode_Success, createStatus.GetErrorCode())

	insertStart := time.Now()
	insertBatch := max(manyWritersInsertBytes/(s.dim*4), 1)
	for inserted := 0; inserted < rowNum; {
		n := min(insertBatch, rowNum-inserted)
		vec := integration.NewFloatVectorFieldData(integration.FloatVecField, n, s.dim)
		resp, err := c.MilvusClient.Insert(ctx, &milvuspb.InsertRequest{
			CollectionName: collectionName,
			FieldsData:     []*schemapb.FieldData{vec},
			HashKeys:       integration.GenerateHashKeys(n),
			NumRows:        uint32(n),
		})
		s.Require().NoError(err)
		s.Require().Equal(commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
		inserted += n
	}
	flushResp, err := c.MilvusClient.Flush(ctx, &milvuspb.FlushRequest{CollectionNames: []string{collectionName}})
	s.Require().NoError(err)
	segIDs, has := flushResp.GetCollSegIDs()[collectionName]
	s.Require().True(has)
	flushTs, has := flushResp.GetCollFlushTs()[collectionName]
	s.Require().True(has)
	s.WaitForFlush(ctx, segIDs.GetData(), flushTs, "", collectionName)
	mlog.Info(ctx, "many writers test inserted", mlog.Int("rows", rowNum), mlog.Duration("elapse", time.Since(insertStart)))

	// the index is not needed by clustering, but waiting for it also waits for the sort stats
	// tasks, which otherwise hold the input segments as compacting
	createIndexStatus, err := c.MilvusClient.CreateIndex(ctx, &milvuspb.CreateIndexRequest{
		CollectionName: collectionName,
		FieldName:      integration.FloatVecField,
		IndexName:      "_default",
		ExtraParams:    integration.ConstructIndexParam(s.dim, integration.IndexFaissIvfFlat, metric.L2),
	})
	s.Require().NoError(err)
	s.Require().Equal(commonpb.ErrorCode_Success, createIndexStatus.GetErrorCode())
	s.WaitForIndexBuilt(ctx, collectionName, integration.FloatVecField)

	desc, err := c.MilvusClient.DescribeCollection(ctx, &milvuspb.DescribeCollectionRequest{CollectionName: collectionName})
	s.Require().NoError(err)
	collectionID := desc.GetCollectionID()
	inputSegments := s.flushedSegments(ctx, collectionID)
	mlog.Info(ctx, "many writers test input segments", mlog.Int("count", len(inputSegments)))

	// tiny target segments so analyze produces about s.writers output segments; set after
	// inserting because the same limit also caps growing segments
	revert := c.MustModifyMilvusConfig(map[string]string{
		paramtable.Get().DataCoordCfg.SegmentMaxSize.Key:                             strconv.Itoa(manyWritersSegmentMaxSizeMB),
		paramtable.Get().DataCoordCfg.ClusteringCompactionPreferSegmentSizeRatio.Key: strconv.FormatFloat(s.preferRatio, 'f', -1, 64),
	})
	defer revert()

	compactStart := time.Now()
	compactResp, err := c.MilvusClient.ManualCompaction(ctx, &milvuspb.ManualCompactionRequest{
		CollectionID:    collectionID,
		MajorCompaction: true,
	})
	s.Require().NoError(err)
	s.Require().Greater(compactResp.GetCompactionID(), int64(0), "clustering compaction was not triggered")
	for {
		resp, err := c.MilvusClient.GetCompactionState(ctx, &milvuspb.GetCompactionStateRequest{CompactionID: compactResp.GetCompactionID()})
		if err == nil && resp.GetState() == commonpb.CompactionState_Completed {
			s.Require().Zero(resp.GetFailedPlanNo(), "clustering compaction plan failed")
			break
		}
		select {
		case <-ctx.Done():
			s.FailNow("clustering compaction did not complete within timeout")
		case <-time.After(10 * time.Second):
		}
	}
	compactElapse := time.Since(compactStart)

	totalRows := int64(0)
	clustered := 0
	for _, seg := range s.flushedSegments(ctx, collectionID) {
		totalRows += seg.GetNumOfRows()
		if seg.GetPartitionStatsVersion() > 0 {
			clustered++
		}
	}
	mlog.Info(ctx, "many writers test result",
		mlog.Int("outputSegments", clustered),
		mlog.Int64("rows", totalRows),
		mlog.Duration("compactionElapse", compactElapse))

	s.Equal(int64(rowNum), totalRows, "every row must reach an output segment")
	// k-means may leave some clusters empty, so allow fewer segments than writers
	s.GreaterOrEqual(clustered, s.writers*8/10, "far fewer output segments than writers")
}

func (s *ClusteringCompactionManyWritersSuite) flushedSegments(ctx context.Context, collectionID int64) []*datapb.SegmentInfo {
	flushed, err := s.Cluster.MixCoordClient.GetFlushedSegments(ctx, &datapb.GetFlushedSegmentsRequest{
		CollectionID: collectionID,
		PartitionID:  -1,
	})
	s.Require().NoError(err)
	ids := flushed.GetSegments()
	segments := make([]*datapb.SegmentInfo, 0, len(ids))
	// batch the lookup: thousands of segment infos exceed the 4 MiB gRPC message limit
	const batch = 500
	for start := 0; start < len(ids); start += batch {
		infos, err := s.Cluster.MixCoordClient.GetSegmentInfo(ctx, &datapb.GetSegmentInfoRequest{
			SegmentIDs: ids[start:min(start+batch, len(ids))],
		})
		s.Require().NoError(err)
		for _, seg := range infos.GetInfos() {
			if seg.GetState() == commonpb.SegmentState_Flushed {
				segments = append(segments, seg)
			}
		}
	}
	return segments
}

func TestClusteringCompactionManyWriters(t *testing.T) {
	if os.Getenv(manyWritersEnv) == "" {
		t.Skipf("set %s=1 to run; it reproduces the 100B close phase and takes long", manyWritersEnv)
	}
	suite.Run(t, new(ClusteringCompactionManyWritersSuite))
}

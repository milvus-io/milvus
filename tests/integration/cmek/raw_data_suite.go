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

//go:build test && dynamic

package cmek

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
	"github.com/milvus-io/milvus/pkg/v3/util/metricsinfo"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
	"github.com/milvus-io/milvus/tests/integration"
)

// RawDataSuite owns the cluster setup and metadata assertions shared by V2 and V3.
type RawDataSuite struct {
	integration.MiniClusterSuite
	DBName                 string
	EZID                   int64
	PhysicalIndexThreshold int
	enableCompaction       bool
}

func (s *RawDataSuite) SetupRawData(storageVersion int64) {
	s.setupRawDataFormat(storageVersion, "parquet")
}

func (s *RawDataSuite) setupRawDataFormat(storageVersion int64, format string) {
	s.WithOptions(integration.WithoutResetDeploymentWhenTestTearDown())
	s.WithMilvusConfig("common.storage.enableGrowingSourceFlush", "false")
	s.WithMilvusConfig("common.storage.useLoonFFI", strconv.FormatBool(storageVersion == 3))
	s.WithMilvusConfig("dataNode.storage.format", format)
	s.WithMilvusConfig("dataCoord.enableCompaction", strconv.FormatBool(s.enableCompaction))
	indexThreshold := s.PhysicalIndexThreshold
	if indexThreshold == 0 {
		indexThreshold = 1024
	}
	s.WithMilvusConfig("indexCoord.segment.minSegmentNumRowsToEnableIndex", strconv.Itoa(indexThreshold))
	s.WithMilvusConfig("queryNode.segcore.interimIndex.enableIndex", "false")
	s.WithMilvusConfig("queryNode.segcore.tieredStorage.warmup.scalarField", "sync")
	s.WithMilvusConfig("queryNode.segcore.tieredStorage.warmup.vectorField", "sync")
	s.SetupSuite()

	ctx := s.Cluster.GetContext()
	s.DBName = fmt.Sprintf("cmek_raw_v%d_%s", storageVersion, funcutil.GenRandomStr())
	status, err := s.Cluster.MilvusClient.CreateDatabase(ctx, &milvuspb.CreateDatabaseRequest{
		DbName: s.DBName,
		Properties: []*commonpb.KeyValuePair{
			{Key: common.EncryptionEnabledKey, Value: "true"},
			{Key: common.EncryptionRootKeyKey, Value: "fixture-root-key"},
		},
	})
	s.Require().NoError(merr.CheckRPCCall(status, err))
	describe, err := s.Cluster.MilvusClient.DescribeDatabase(ctx, &milvuspb.DescribeDatabaseRequest{DbName: s.DBName})
	s.Require().NoError(merr.CheckRPCCall(describe, err))
	s.EZID = describe.GetDbID()
	s.Require().Positive(s.EZID)
	s.Require().Equal(strconv.FormatInt(s.EZID, 10), PropertyValue(describe.GetProperties(), common.EncryptionEzIDKey))
}

func (s *RawDataSuite) TearDownSuite() {
	if s.Cluster != nil && s.DBName != "" {
		status, err := s.Cluster.MilvusClient.DropDatabase(context.Background(), &milvuspb.DropDatabaseRequest{DbName: s.DBName})
		s.NoError(merr.CheckRPCCall(status, err))
	}
	s.MiniClusterSuite.TearDownSuite()
}

func (s *RawDataSuite) createRawVectorIndexes(ctx context.Context, collection string, schema *schemapb.CollectionSchema) {
	create := func(fieldName string, field *schemapb.FieldSchema) {
		if !typeutil.IsVectorType(field.GetDataType()) {
			return
		}
		indexType := integration.IndexFaissIDMap
		metricType := metric.L2
		vectorType := field.GetDataType()
		if field.GetDataType() == schemapb.DataType_ArrayOfVector {
			vectorType = field.GetElementType()
			indexType = integration.IndexHNSW
			metricType = metric.MaxSim
		}
		switch vectorType {
		case schemapb.DataType_BinaryVector:
			if field.GetDataType() == schemapb.DataType_ArrayOfVector {
				metricType = metric.MaxSimHamming
			} else {
				indexType = integration.IndexFaissBinIDMap
				metricType = metric.JACCARD
			}
		case schemapb.DataType_SparseFloatVector:
			indexType = integration.IndexSparseInvertedIndex
			metricType = metric.IP
		case schemapb.DataType_Int8Vector:
			indexType = integration.IndexHNSW
		}
		status, err := s.Cluster.MilvusClient.CreateIndex(ctx, &milvuspb.CreateIndexRequest{
			DbName: s.DBName, CollectionName: collection, FieldName: fieldName, IndexName: "raw_" + field.GetName(),
			ExtraParams: integration.ConstructIndexParam(RawDataDim, indexType, metricType),
		})
		s.Require().NoError(merr.CheckRPCCall(status, err), field.GetName())
		s.WaitForIndexBuiltWithDB(ctx, s.DBName, collection, fieldName)
	}
	for _, field := range schema.GetFields() {
		create(field.GetName(), field)
	}
	for _, structField := range schema.GetStructArrayFields() {
		for _, field := range structField.GetFields() {
			create(typeutil.ConcatStructFieldName(structField.GetName(), field.GetName()), field)
		}
	}
}

func (s *RawDataSuite) AssertRawLoadedSegments(ctx context.Context, collectionID int64, expected []*datapb.SegmentInfo) {
	expectedIDs := make(map[int64]struct{}, len(expected))
	for _, segment := range expected {
		expectedIDs[segment.GetID()] = struct{}{}
	}
	s.Require().Eventually(func() bool {
		seen := make(map[int64]int, len(expectedIDs))
		for _, process := range s.Cluster.GetAllQueryNodes() {
			client := process.MustGetClient(ctx)
			request, err := metricsinfo.ConstructGetMetricsRequest(map[string]interface{}{
				metricsinfo.MetricTypeKey: metricsinfo.SegmentKey, metricsinfo.MetricRequestParamCollectionIDKey: collectionID,
			})
			if err != nil {
				return false
			}
			response, err := client.GetMetrics(ctx, request)
			if err = merr.CheckRPCCall(response, err); err != nil {
				return false
			}
			var segments []*metricsinfo.Segment
			if err := json.Unmarshal([]byte(response.GetResponse()), &segments); err != nil {
				return false
			}
			for _, segment := range segments {
				if segment.CollectionID != collectionID || segment.State != "Sealed" {
					return false
				}
				if _, ok := expectedIDs[segment.SegmentID]; !ok {
					return false
				}
				seen[segment.SegmentID]++
			}
		}
		for segmentID := range expectedIDs {
			if seen[segmentID] != 1 {
				return false
			}
		}
		return true
	}, 3*time.Minute, 500*time.Millisecond)
}

func (s *RawDataSuite) rawFlushedSegments(collection string, flushed []int64) []*datapb.SegmentInfo {
	var segments []*datapb.SegmentInfo
	s.Require().Eventually(func() bool {
		current, err := s.Cluster.ShowSegmentsWithDB(s.DBName, collection)
		if err != nil {
			return false
		}
		segments = selectFlushSegments(flushed, current)
		return len(segments) > 0
	}, 2*time.Minute, 500*time.Millisecond, "no inspectable Segment was found for flush %v", flushed)
	return segments
}

func selectFlushSegments(flushed []int64, current []*datapb.SegmentInfo) []*datapb.SegmentInfo {
	flushedIDs := make(map[int64]struct{}, len(flushed))
	for _, id := range flushed {
		flushedIDs[id] = struct{}{}
	}
	segments := make([]*datapb.SegmentInfo, 0, len(flushed))
	for _, segment := range current {
		persisted := segment.GetState() == commonpb.SegmentState_Sealed || segment.GetState() == commonpb.SegmentState_Flushed
		compacted := segment.GetState() == commonpb.SegmentState_Dropped && segment.GetCompacted()
		if _, ok := flushedIDs[segment.GetID()]; ok &&
			(persisted || compacted) &&
			segment.GetNumOfRows() > 0 {
			segments = append(segments, segment)
		}
	}
	if len(segments) != len(flushedIDs) {
		return nil
	}
	return segments
}

func (s *RawDataSuite) cleanupRawCollectionInDB(dbName, collection string) {
	ctx := context.Background()
	_, _ = s.Cluster.MilvusClient.ReleaseCollection(ctx, &milvuspb.ReleaseCollectionRequest{DbName: dbName, CollectionName: collection})
	status, err := s.Cluster.MilvusClient.DropCollection(ctx, &milvuspb.DropCollectionRequest{DbName: dbName, CollectionName: collection})
	s.NoError(merr.CheckRPCCall(status, err))
}

const FixturePrimaryKey = "id"

func PropertyValue(properties []*commonpb.KeyValuePair, key string) string {
	for _, property := range properties {
		if property.GetKey() == key {
			return property.GetValue()
		}
	}
	return ""
}

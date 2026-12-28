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

package propagationindex

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
	"github.com/milvus-io/milvus/pkg/v3/util/metricsinfo"
	"github.com/milvus-io/milvus/pkg/v3/util/testutils"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
	"github.com/milvus-io/milvus/tests/integration"
	"github.com/milvus-io/milvus/tests/integration/cmek"
	"github.com/milvus-io/milvus/tests/integration/cmek/inspector"
)

func TestMain(m *testing.M) { os.Exit(cmek.RunFixtureTestMain(m)) }

type propagationIndexSuite struct {
	cmek.RawDataSuite
	fixture cmek.PropagationFixture
	version int64
	kind    string
	fault   bool
}

func (s *propagationIndexSuite) SetupSuite() {
	s.fixture.Dir = s.T().TempDir()
	s.WithMilvusConfig("MILVUS_CMEK_FIXTURE_CONTROL", s.fixture.Dir)
	s.WithMilvusConfig("dataCoord.targetScalarIndexVersion", "3")
	s.WithMilvusConfig("dataCoord.forceRebuildScalarSegmentIndex", "true")
	s.WithMilvusConfig("dataCoord.targetVecIndexVersion", "8")
	s.WithMilvusConfig("dataCoord.forceRebuildSegmentIndex", "true")
	s.WithMilvusConfig("dataCoord.index.storePathVersion", "0")
	s.WithMilvusConfig("queryNode.segcore.tieredStorage.warmup.vectorIndex", "sync")
	s.WithMilvusConfig("queryNode.segcore.tieredStorage.warmup.scalarIndex", "sync")
	s.PhysicalIndexThreshold = 64
	s.SetupRawData(s.version)
}

// Completed V3 builds retire their catalog rows when the manifest is published.
// These small, coordinator-stable scenarios remain inside the task-stat LRU's
// 30-minute lifetime and 1024-entry capacity. Keep its real dispatch identity
// separate from the artifact metadata returned by GetIndexInfos.
type propagationIndexTask struct {
	*metricsinfo.IndexTaskStats
	artifact *indexpb.IndexFilePathInfo
}

func (s *propagationIndexSuite) indexTasks(ctx context.Context, collectionID, indexID int64) map[int64]*propagationIndexTask {
	request, err := metricsinfo.ConstructGetMetricsRequest(map[string]interface{}{
		metricsinfo.MetricTypeKey:                 metricsinfo.BuildIndexTaskKey,
		metricsinfo.MetricRequestProcessInRoleKey: typeutil.DataCoordRole,
	})
	s.Require().NoError(err)
	response, err := s.Cluster.MixCoordClient.GetMetrics(ctx, request)
	s.Require().NoError(merr.CheckRPCCall(response, err))
	var stats []*metricsinfo.IndexTaskStats
	s.Require().NoError(json.Unmarshal([]byte(response.GetResponse()), &stats))
	tasks := make(map[int64]*propagationIndexTask)
	var segmentIDs []int64
	for _, task := range stats {
		if task.CollectionID == collectionID && task.IndexID == indexID {
			s.Require().NotContains(tasks, task.BuildID)
			tasks[task.BuildID] = &propagationIndexTask{IndexTaskStats: task}
			segmentIDs = append(segmentIDs, task.SegmentID)
		}
	}
	info, err := s.Cluster.MixCoordClient.GetIndexInfos(ctx, &indexpb.GetIndexInfoRequest{
		CollectionID: collectionID, SegmentIDs: segmentIDs,
	})
	s.Require().NoError(merr.CheckRPCCall(info, err))
	for _, segment := range info.GetSegmentInfo() {
		for _, artifact := range segment.GetIndexInfos() {
			if artifact.GetIndexID() != indexID {
				continue
			}
			task := tasks[artifact.GetBuildID()]
			s.Require().NotNil(task, "artifact must retain its actual build-task identity")
			s.Require().Equal(task.SegmentID, artifact.GetSegmentID())
			task.artifact = artifact
		}
	}
	return tasks
}

func (s *propagationIndexSuite) TestBuild() {
	defer s.fixture.Restore(s.T())
	ctx, cancel := context.WithTimeout(s.Cluster.GetContext(), 7*time.Minute)
	defer cancel()
	campaign := cmek.ConsumerCampaign("propagation_" + s.kind)
	description := s.PrepareRawDataCollection(ctx, campaign)
	collection, collectionID := description.GetCollectionName(), description.GetCollectionID()
	fields, expected := cmek.ConsumerBatch(0, 512, 1)
	s.InsertRawDataBatch(ctx, description, fields, len(expected))
	segments := s.FlushConsumerCollection(ctx, description)
	s.WaitForIndexBuiltWithDB(ctx, s.DBName, collection, "float_vector")
	field, indexType := "batch_id", "STL_SORT"
	params := []*commonpb.KeyValuePair{{Key: "index_type", Value: indexType}}
	if s.kind == "vector" {
		field, indexType = "float_vector", integration.IndexHNSW
		status, err := s.Cluster.MilvusClient.DropIndex(ctx, &milvuspb.DropIndexRequest{
			DbName: s.DBName, CollectionName: collection, IndexName: "raw_float_vector",
		})
		s.Require().NoError(merr.CheckRPCCall(status, err))
		params = integration.ConstructIndexParam(cmek.RawDataDim, indexType, metric.L2)
	}
	if s.kind == "default" {
		field = "default_value"
		encoded, err := proto.Marshal(&schemapb.FieldSchema{
			Name: field, DataType: schemapb.DataType_Int64, Nullable: true,
			DefaultValue: &schemapb.ValueField{Data: &schemapb.ValueField_LongData{LongData: 77}},
		})
		s.Require().NoError(err)
		status, err := s.Cluster.MilvusClient.AddCollectionField(ctx, &milvuspb.AddCollectionFieldRequest{
			DbName: s.DBName, CollectionName: collection, Schema: encoded,
		})
		s.Require().NoError(merr.CheckRPCCall(status, err))
		description, err = s.Cluster.MilvusClient.DescribeCollection(ctx, &milvuspb.DescribeCollectionRequest{
			DbName: s.DBName, CollectionName: collection,
		})
		s.Require().NoError(merr.CheckRPCCall(description, err))
		campaign.LoadFields = append(campaign.LoadFields, field)
	}
	fieldIDs := cmek.RequestedFieldIDs(description.GetSchema(), []string{field})
	s.Require().Len(fieldIDs, 1)
	fieldID := fieldIDs[0]
	if s.version == 3 {
		locators, _ := s.InspectRawDataV3(ctx, segments, collectionID, "")
		if s.kind == "default" {
			for _, locator := range locators {
				raw, err := s.Cluster.ChunkManager.Read(ctx, locator.ObjectPath())
				s.Require().NoError(err)
				objects, err := inspector.ParseParquetObjectsV3(raw, locator.BasePath)
				s.Require().NoError(err)
				for _, object := range objects {
					s.Require().NotContains(object.Columns, strconv.FormatInt(fieldID, 10),
						"default-value build must have no source file for the new field")
				}
			}
		}
	} else {
		s.InspectRawObjects(ctx, segments, collectionID)
	}
	nodeID := s.ColdDataNode(s.fixture)
	prefixes := []string{"index_files", fmt.Sprintf("insert_log/%d", collectionID)}
	before := s.ObjectSnapshot(ctx, prefixes...)
	s.Require().NotEmpty(before, "snapshot must include the existing raw input objects")
	fault := cmek.KeyFaultControl{
		Role: "mixcoord", EZID: s.EZID, CollectionID: collectionID,
		Operation: "unsafe", Caller: "(*indexBuildTask).prepareJobRequest",
	}
	if s.fault {
		s.fixture.SetFault(s.T(), fault)
	}
	status, err := s.Cluster.MilvusClient.CreateIndex(ctx, &milvuspb.CreateIndexRequest{
		DbName: s.DBName, CollectionName: collection, FieldName: field, IndexName: "propagation_index", ExtraParams: params,
	})
	s.Require().NoError(merr.CheckRPCCall(status, err))
	described, err := s.Cluster.MilvusClient.DescribeIndex(ctx, &milvuspb.DescribeIndexRequest{
		DbName: s.DBName, CollectionName: collection, IndexName: "propagation_index",
	})
	s.Require().NoError(merr.CheckRPCCall(described, err))
	s.Require().Len(described.GetIndexDescriptions(), 1)
	indexID := described.GetIndexDescriptions()[0].GetIndexID()
	var blocked map[int64]*propagationIndexTask
	if s.fault {
		s.fixture.WaitForRetry(s.T(), fault, func() {
			s.Require().True(maps.Equal(before, s.ObjectSnapshot(ctx, prefixes...)),
				"writer-key failure produced target index files or changed source objects")
			blocked = s.indexTasks(ctx, collectionID, indexID)
			for _, task := range blocked {
				s.Require().NotEqual(commonpb.IndexState_Finished.String(), task.IndexState)
				s.Require().NotEqual(commonpb.IndexState_Failed.String(), task.IndexState)
				s.Require().Empty(task.artifact.GetIndexFilePaths())
			}
			s.fixture.AssertNotRegistered(s.T(), nodeID, s.EZID)
		})
		s.Require().NotEmpty(blocked)
		s.fixture.Restore(s.T())
	}
	s.WaitForIndexBuiltWithDB(ctx, s.DBName, collection, field)
	tasks := s.indexTasks(ctx, collectionID, indexID)
	s.Require().NotEmpty(tasks)
	if s.fault {
		s.Require().Equal(len(blocked), len(tasks))
		for buildID := range blocked {
			s.Require().Contains(tasks, buildID, "recovery replaced the original task")
		}
	}
	builds := make(map[int64]int64)
	segmentIDs := make([]int64, 0, len(segments))
	partitions := make(map[int64]int64, len(segments))
	for _, segment := range segments {
		segmentIDs = append(segmentIDs, segment.GetID())
		partitions[segment.GetID()] = segment.GetPartitionID()
	}
	info, err := s.Cluster.MixCoordClient.GetIndexInfos(ctx, &indexpb.GetIndexInfoRequest{
		CollectionID: collectionID, SegmentIDs: segmentIDs,
	})
	s.Require().NoError(merr.CheckRPCCall(info, err))
	for _, task := range tasks {
		s.Require().Contains(partitions, task.SegmentID)
		s.Require().Equal(commonpb.IndexState_Finished.String(), task.IndexState)
		s.Require().Equal(nodeID, task.NodeID)
		s.Require().NotEmpty(task.artifact.GetIndexFilePaths(), "fake-finished build is not propagation coverage")
		builds[task.SegmentID] = task.BuildID
		found := false
		for _, index := range info.GetSegmentInfo()[task.SegmentID].GetIndexInfos() {
			if index.GetIndexID() != indexID {
				continue
			}
			found = true
			s.Require().Equal(task.BuildID, index.GetBuildID())
			s.Require().NotEmpty(index.GetIndexFilePaths())
			for _, object := range index.GetIndexFilePaths() {
				raw, err := s.Cluster.ChunkManager.Read(ctx, object)
				s.Require().NoError(err)
				if s.kind == "vector" {
					s.Require().Equal(int32(8), index.GetCurrentIndexVersion())
					err = inspector.InspectIndexDataV2(raw, inspector.VectorIndexObject{
						CollectionID: collectionID, PartitionID: partitions[task.SegmentID], SegmentID: task.SegmentID,
						FieldID: fieldID, BuildID: task.BuildID, EZID: s.EZID,
					})
				} else {
					s.Require().Equal(int32(3), index.GetCurrentScalarIndexVersion())
					err = inspector.InspectV3(raw, s.EZID)
				}
				s.Require().NoError(err, "build=%d object=%s", task.BuildID, object)
			}
		}
		s.Require().True(found)
		s.T().Logf("stage=index-built kind=%s storage=%d node=%d task=%d segment=%d version=%d",
			s.kind, s.version, nodeID, task.BuildID, task.SegmentID, task.IndexVersion)
	}
	s.fixture.AssertRegistration(s.T(), nodeID, s.EZID, collectionID)
	status, err = s.Cluster.MilvusClient.ReleaseCollection(ctx, &milvuspb.ReleaseCollectionRequest{
		DbName: s.DBName, CollectionName: collection,
	})
	s.Require().NoError(merr.CheckRPCCall(status, err))
	s.CheckCollectionCacheReleased(collectionID)
	status, err = s.Cluster.MilvusClient.LoadCollection(ctx, &milvuspb.LoadCollectionRequest{
		DbName: s.DBName, CollectionName: collection, ReplicaNumber: 1, LoadFields: campaign.LoadFields,
	})
	s.Require().NoError(merr.CheckRPCCall(status, err))
	s.WaitForLoadWithDB(ctx, s.DBName, collection)
	s.WaitLoadedHNSW(ctx, description, builds, fieldID, indexID)
	s.AssertConsumerRows(ctx, collection, expected)
	if s.kind == "vector" {
		s.AssertHNSWSearch(ctx, collection, 0)
		s.AssertHNSWSearch(ctx, collection, 511)
	} else {
		value := 1
		if s.kind == "default" {
			value = 77
		}
		result, err := s.Cluster.MilvusClient.Query(ctx, &milvuspb.QueryRequest{
			DbName: s.DBName, CollectionName: collection,
			Expr: fmt.Sprintf("%s == %d", field, value), OutputFields: []string{cmek.FixturePrimaryKey},
			ConsistencyLevel: commonpb.ConsistencyLevel_Strong,
		})
		s.Require().NoError(merr.CheckRPCCall(result, err))
		s.Require().Len(result.GetFieldsData(), 1)
		s.Require().ElementsMatch(cmek.SequentialIDs(len(expected)), result.GetFieldsData()[0].GetScalars().GetLongData().GetData())
	}
}

type propagationJSONSuite struct {
	cmek.RawDataSuite
	fixture cmek.PropagationFixture
	fault   bool
}

func (s *propagationJSONSuite) SetupSuite() {
	s.fixture.Dir = s.T().TempDir()
	s.WithMilvusConfig("MILVUS_CMEK_FIXTURE_CONTROL", s.fixture.Dir)
	s.ConfigurePropagationCompaction()
	// The suite enables JSON stats after flushing the segment, so stats
	// discovery depends on reconciliation within RunPropagationStats's deadline.
	s.WithMilvusConfig("dataCoord.stats.reconcileInterval", "10")
	s.WithMilvusConfig("dataCoord.jsonShreddingRatioThreshold", "0.5")
	s.WithMilvusConfig("common.usingJSONShreddingForQuery", "true")
	// JSON columns and the shared-key Tantivy index inherit these two policies.
	s.WithMilvusConfig("queryNode.segcore.tieredStorage.warmup.scalarField", "sync")
	s.WithMilvusConfig("queryNode.segcore.tieredStorage.warmup.scalarIndex", "sync")
	s.SetupRawData(2)
	s.Cluster.MustModifyMilvusConfig(map[string]string{"dataCoord.enableCompaction": "false"})
}

func (s *propagationJSONSuite) TestSharedKeys() {
	ctx, cancel := context.WithTimeout(s.Cluster.GetContext(), 7*time.Minute)
	defer cancel()
	defer s.fixture.Restore(s.T())
	campaign := cmek.ConsumerCampaign("json_stats")
	campaign.Schema.Fields = append(campaign.Schema.Fields, &schemapb.FieldSchema{Name: "json", DataType: schemapb.DataType_JSON})
	description := s.PrepareRawDataCollection(ctx, campaign)
	collection, collectionID := description.GetCollectionName(), description.GetCollectionID()
	fieldID := cmek.RequestedFieldIDs(description.GetSchema(), []string{"json"})[0]
	fields, expected := cmek.ConsumerBatch(0, 128, 1)
	values := make([][]byte, 128)
	var matching []int64
	for i := range values {
		values[i] = []byte(fmt.Sprintf(`{"frequent":"private-value-%d"}`, i))
		if i%16 == 0 {
			values[i] = []byte(fmt.Sprintf(`{"frequent":"private-value-%d","rare":"private-rare-%d"}`, i, i))
			matching = append(matching, int64(i))
		}
	}
	fields = append(fields, testutils.NewJSONFieldDataWithValue("json", values))
	s.InsertRawDataBatch(ctx, description, fields, len(expected))
	s.FlushConsumerCollection(ctx, description)
	inputs := s.SortPropagationInputs(ctx, collection, 1)
	s.Require().Empty(inputs[0].GetJsonKeyStats())
	s.WaitForIndexBuiltWithDB(ctx, s.DBName, collection, "float_vector")
	s.InspectPropagationRaw(ctx, inputs, collectionID)
	nodeID := s.ColdDataNode(s.fixture)
	tasks := s.RunPropagationStats(ctx, s.fixture, collectionID, nodeID, indexpb.StatsSubJob_JsonKeyIndexJob, s.fault)
	outputs := s.PropagationSegments(ctx, collection)
	s.Require().Len(outputs, 1)
	stats := outputs[0].GetJsonKeyStats()[fieldID]
	s.Require().NotNil(stats)
	s.Require().Contains(tasks, stats.GetBuildID())
	s.Require().Equal(tasks[stats.GetBuildID()].GetVersion(), stats.GetVersion())
	s.Require().NotEmpty(stats.GetFiles())
	basePath := metautil.BuildJSONKeyStatsPrefix(s.Cluster.RootPath(), stats.GetJsonKeyStatsDataFormat(),
		stats.GetBuildID(), stats.GetVersion(), collectionID, outputs[0].GetPartitionID(), outputs[0].GetID(), fieldID)
	files := metautil.BuildStatsFilePaths(basePath, stats.GetFiles())
	shared, metaCount := 0, 0
	for _, object := range files {
		raw, err := s.Cluster.ChunkManager.Read(ctx, object)
		s.Require().NoError(err, object)
		if strings.Contains(object, "/shared_key_index/") {
			shared++
			s.Require().NoError(inspector.InspectIndexDataV2(raw, inspector.VectorIndexObject{
				EZID: s.EZID, CollectionID: collectionID, PartitionID: outputs[0].GetPartitionID(), SegmentID: outputs[0].GetID(), FieldID: fieldID, BuildID: stats.GetBuildID(),
			}), object)
		}
		if strings.HasSuffix(object, "/meta.json") {
			metaCount++
			var meta struct {
				Rows   int64             `json:"num_rows"`
				Layout map[string]string `json:"layout_type_map"`
			}
			s.Require().NoError(json.Unmarshal(raw, &meta))
			s.Require().Equal(int64(len(expected)), meta.Rows)
			found := false
			for key, layout := range meta.Layout {
				if strings.Contains(key, "rare") {
					s.Require().Equal("SHARED", layout)
					found = true
				}
			}
			s.Require().True(found, "rare key is absent from JSON Stats layout")
			s.Require().NotContains(string(raw), "private-value-")
			s.Require().NotContains(string(raw), "private-rare-")
			var shape map[string]json.RawMessage
			s.Require().NoError(json.Unmarshal(raw, &shape))
			for key := range shape {
				s.Require().Contains([]string{"version", "layout_type_map", "num_rows", "num_shredding_columns", "preserves_empty_strings"}, key, "unexpected metadata field")
			}
		}
	}
	s.Require().Positive(shared)
	s.Require().Equal(1, metaCount)
	s.T().Logf("stage=json-stats build=%d version=%d shared_slices=%d files=%v", stats.GetBuildID(), stats.GetVersion(), shared, files)
	s.ReloadPropagation(ctx, description, outputs)
	// reloadPropagation has drained old cache ownership, reloaded, and verified
	// physical segment IDs. For V2 each new binding fetches a fresh loading snapshot.
	// Check durable Up confirmation and that the exact inspected stats metadata
	// remains unchanged across this cold reload; keep actual JSON queries below.
	s.Require().Eventually(func() bool {
		distribution := s.GetQueryViewDistribution(ctx, collectionID)
		placements := distribution.Segments[outputs[0].GetID()]
		return len(distribution.Segments) == 1 && len(placements) == 1 && placements[0].NodeID > 0
	}, time.Minute, 200*time.Millisecond, "expected a confirmed placement for segment %d", outputs[0].GetID())
	current := s.PropagationSegments(ctx, collection)
	s.Require().Len(current, 1)
	s.Require().Equal(outputs[0].GetID(), current[0].GetID())
	s.Require().True(proto.Equal(stats, current[0].GetJsonKeyStats()[fieldID]), "cold reload must retain the inspected JSON Stats build/version/files")

	s.AssertPropagationQuery(ctx, collection, `exists json["rare"]`, matching)
	s.AssertConsumerRows(ctx, collection, expected)
	// The SHARED BSON values in shredding_data remain outside CMEK support.
}

func TestKeyPropagationIndex(t *testing.T) {
	for _, version := range []int64{2, 3} {
		for _, kind := range []string{"vector", "scalar", "default"} {
			if version == 2 && kind == "default" {
				continue // The explicit default-value adapter case uses V3.
			}
			for _, fault := range []bool{false, true} {
				t.Run(fmt.Sprintf("v%d/%s/key_unavailable=%t", version, kind, fault), func(t *testing.T) {
					suite.Run(t, &propagationIndexSuite{version: version, kind: kind, fault: fault})
				})
			}
		}
	}
}

func TestKeyPropagationJSONStats(t *testing.T) {
	for _, fault := range []bool{false, true} {
		t.Run(fmt.Sprintf("key_unavailable=%t", fault), func(t *testing.T) { suite.Run(t, &propagationJSONSuite{fault: fault}) })
	}
}

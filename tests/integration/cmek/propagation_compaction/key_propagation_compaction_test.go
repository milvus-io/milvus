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

package propagationcompaction

import (
	"context"
	"fmt"
	"maps"
	"os"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/tests/integration/cmek"
	"github.com/milvus-io/milvus/tests/integration/cmek/inspector"
)

func TestMain(m *testing.M) { os.Exit(cmek.RunFixtureTestMain(m)) }

type compactionSuite struct{ cmek.RawDataSuite }

type propagationAnalyzeSuite struct {
	compactionSuite
	fixture    cmek.PropagationFixture
	faultStage string
}

func (s *propagationAnalyzeSuite) SetupSuite() {
	s.fixture.Dir = s.T().TempDir()
	s.WithMilvusConfig("MILVUS_CMEK_FIXTURE_CONTROL", s.fixture.Dir)
	s.ConfigurePropagationCompaction()
	// Preserve the existing three-retry clustering budget, while leaving a
	// dispatch interval in which to replace the node after Analyze completes.
	s.WithMilvusConfig("indexCoord.scheduler.interval", "5000")
	s.WithMilvusConfig("common.enableVectorClusteringKey", "true")
	s.WithMilvusConfig("dataCoord.compaction.clustering.minCentroidsNum", "2")
	s.WithMilvusConfig("dataCoord.compaction.clustering.maxSegmentSizeRatio", "0.0625")
	s.WithMilvusConfig("dataCoord.compaction.clustering.preferSegmentSizeRatio", "0.0625")
	s.PhysicalIndexThreshold = 8192
	s.SetupRawData(3)
	s.Cluster.MustModifyMilvusConfig(map[string]string{"dataCoord.enableCompaction": "false"})
}

func (s *propagationAnalyzeSuite) analyzeTasks(ctx context.Context, collectionID int64) map[int64]*indexpb.AnalyzeTask {
	tasks := make(map[int64]*indexpb.AnalyzeTask)
	for _, task := range cmek.ReadPropagationRecords(ctx, &s.RawDataSuite, "datacoord-meta/analyze-task", func() *indexpb.AnalyzeTask { return &indexpb.AnalyzeTask{} }) {
		if task.GetCollectionID() == collectionID {
			tasks[task.GetTaskID()] = task
		}
	}
	return tasks
}

func (s *propagationAnalyzeSuite) TestVectorClustering() {
	ctx, cancel := context.WithTimeout(s.Cluster.GetContext(), 9*time.Minute)
	defer cancel()
	defer s.fixture.Restore(s.T())
	campaign := cmek.ConsumerCampaign("analyze")
	for _, field := range campaign.Schema.GetFields() {
		if field.GetName() == "float_vector" {
			field.IsClusteringKey = true
		}
	}
	description := s.PrepareRawDataCollection(ctx, campaign)
	collection, collectionID := description.GetCollectionName(), description.GetCollectionID()
	fields, expected := cmek.ConsumerBatch(0, 4096, 1)
	s.InsertRawDataBatch(ctx, description, fields, len(expected))
	s.FlushConsumerCollection(ctx, description)
	inputs := s.SortPropagationInputs(ctx, collection, 1)
	s.WaitForIndexBuiltWithDB(ctx, s.DBName, collection, "float_vector")
	s.InspectPropagationRaw(ctx, inputs, collectionID)
	// Segment size must be an integral MiB. A 1/16 clustering size ratio gives
	// 4096 * 8 * sizeof(float) / 64 KiB = two actual centroids, avoiding the
	// production "fake finished" Analyze branch for small collections.
	revert := s.Cluster.MustModifyMilvusConfig(map[string]string{"dataCoord.segment.maxSize": "1"})
	defer revert()
	analyzeNode := s.ColdDataNode(s.fixture)
	analyzeFault := cmek.KeyFaultControl{Role: "mixcoord", EZID: s.EZID, CollectionID: collectionID, Operation: "unsafe", Caller: "(*analyzeTask).CreateTaskOnWorker"}
	compactFault := cmek.KeyFaultControl{Role: "mixcoord", EZID: s.EZID, CollectionID: collectionID, Operation: "unsafe", Caller: "(*ClusteringCompactionTask).BuildCompactionRequest"}
	initialFault := compactFault
	if s.faultStage == "analyze" {
		initialFault = analyzeFault
	}
	s.fixture.SetFault(s.T(), initialFault)
	prefixes := []string{fmt.Sprintf("insert_log/%d", collectionID), fmt.Sprintf("stats_log/%d", collectionID), "analyze_stats", "part_stats"}
	before := s.ObjectSnapshot(ctx, prefixes...)
	s.Require().NotEmpty(before, "snapshot must include the existing raw input objects")
	response, err := s.Cluster.MilvusClient.ManualCompaction(ctx, &milvuspb.ManualCompactionRequest{CollectionID: collectionID, MajorCompaction: true})
	s.Require().NoError(merr.CheckRPCCall(response, err))
	s.Require().Positive(response.GetCompactionID())
	var blocked map[int64]*indexpb.AnalyzeTask
	if s.faultStage == "analyze" {
		s.fixture.WaitForRetry(s.T(), analyzeFault, func() {
			s.Require().True(maps.Equal(before, s.ObjectSnapshot(ctx, prefixes...)))
			s.fixture.AssertNotRegistered(s.T(), analyzeNode, s.EZID)
			blocked = s.analyzeTasks(ctx, collectionID)
			for _, task := range blocked {
				s.Require().NotEqual(indexpb.JobState_JobStateFinished, task.GetState())
				s.Require().Empty(task.GetCentroidsFile())
			}
		})
		s.Require().NotEmpty(blocked)
		// Restore Analyze while holding the independently dispatched writer.
		s.fixture.SetFault(s.T(), compactFault)
	}
	var analyzed *indexpb.AnalyzeTask
	s.Require().Eventually(func() bool {
		for _, task := range s.analyzeTasks(ctx, collectionID) {
			s.Require().NotEqual(indexpb.JobState_JobStateFailed, task.GetState(), task.GetFailReason())
			if task.GetState() == indexpb.JobState_JobStateFinished {
				analyzed = task
				return true
			}
		}
		return false
	}, 2*time.Minute, 100*time.Millisecond)
	s.Require().NotNil(analyzed)
	if blocked != nil {
		s.Require().Contains(blocked, analyzed.GetTaskID())
	}
	s.Require().NotEmpty(analyzed.GetCentroidsFile(), "Analyze skipped input instead of training")
	centroids, err := s.Cluster.ChunkManager.Read(ctx, analyzed.GetCentroidsFile())
	s.Require().NoError(err)
	s.Require().NotEmpty(centroids)
	s.Require().Equal([]int64{inputs[0].GetID()}, analyzed.GetSegmentIDs())
	s.fixture.AssertRegistration(s.T(), analyzeNode, s.EZID, collectionID)
	s.T().Logf("stage=analyze task=%d version=%d node=%d centroid=%s", analyzed.GetTaskID(), analyzed.GetVersion(), analyzeNode, analyzed.GetCentroidsFile())
	s.Require().Eventually(func() bool { return len(s.fixture.FaultHits(s.T(), compactFault)) > 0 }, time.Minute, 100*time.Millisecond)
	// No target writer has run. The replacement cannot inherit Analyze's key.
	before = s.ObjectSnapshot(ctx, prefixes...)
	compactNode := s.ColdDataNode(s.fixture)
	s.fixture.AssertNotRegistered(s.T(), compactNode, s.EZID)
	if s.faultStage != "clustering" {
		s.fixture.Restore(s.T())
	}
	var plan *datapb.CompactionTask
	s.Require().Eventually(func() bool {
		for _, candidate := range s.propagationPlans(ctx, collectionID, datapb.CompactionType_ClusteringCompaction) {
			if candidate.GetTriggerID() != response.GetCompactionID() {
				continue
			}
			if s.faultStage == "clustering" {
				s.Require().True(maps.Equal(before, s.ObjectSnapshot(ctx, prefixes...)))
				s.fixture.AssertNotRegistered(s.T(), compactNode, s.EZID)
				if candidate.GetFailReason() != "" {
					plan = candidate
					return true
				}
			} else {
				s.Require().Empty(candidate.GetFailReason())
				if candidate.GetState() == datapb.CompactionTaskState_completed || candidate.GetState() == datapb.CompactionTaskState_cleaned {
					plan = candidate
					return true
				}
			}
		}
		return false
	}, 3*time.Minute, 100*time.Millisecond)
	s.Require().NotNil(plan)
	s.Require().Equal(analyzed.GetTaskID(), plan.GetAnalyzeTaskID())
	s.T().Logf("stage=clustering plan=%d analyze=%d node=%d state=%s output=%v", plan.GetPlanID(), plan.GetAnalyzeTaskID(), plan.GetNodeID(), plan.GetState(), plan.GetResultSegments())
	if s.faultStage == "clustering" {
		s.Require().Empty(plan.GetResultSegments())
		s.Require().Contains(plan.GetFailReason(), "cannot get ez key")
		return // Exhausting the existing retry budget may fail this task.
	}
	s.Require().Equal(compactNode, plan.GetNodeID())
	outputs := s.PropagationSegments(ctx, collection)
	var ids []int64
	var rows int64
	for _, segment := range outputs {
		ids = append(ids, segment.GetID())
		rows += segment.GetNumOfRows()
		s.Require().NotEqual(inputs[0].GetID(), segment.GetID())
	}
	s.Require().ElementsMatch(plan.GetResultSegments(), ids)
	s.Require().Equal(int64(len(expected)), rows)
	s.Require().True(slices.Contains(plan.GetInputSegments(), inputs[0].GetID()))
	s.InspectPropagationRaw(ctx, outputs, collectionID)
	s.fixture.AssertCppCipherOperation(s.T(), compactNode, s.EZID, collectionID, "read_keyset")
	s.fixture.AssertNativeCipherOperation(s.T(), compactNode, s.EZID, collectionID, "write_keyset")
	s.ReloadPropagation(ctx, description, outputs)
	s.AssertConsumerRows(ctx, collection, expected)
}

type propagationCompactionSuite struct {
	compactionSuite
	fixture cmek.PropagationFixture
	version int64
	kind    datapb.CompactionType
	fault   bool
}

func (s *propagationCompactionSuite) SetupSuite() {
	s.fixture.Dir = s.T().TempDir()
	s.WithMilvusConfig("MILVUS_CMEK_FIXTURE_CONTROL", s.fixture.Dir)
	s.ConfigurePropagationCompaction()
	s.WithMilvusConfig("dataCoord.segment.maxSize", "64")
	s.SetupRawData(s.version)
	s.Cluster.MustModifyMilvusConfig(map[string]string{"dataCoord.enableCompaction": "false"})
}

func (s *compactionSuite) inspectPropagationText(ctx context.Context, segment *datapb.SegmentInfo, fieldID, buildID int64) {
	stats := segment.GetTextStatsLogs()[fieldID]
	s.Require().NotNil(stats)
	s.Require().Equal(buildID, stats.GetBuildID())
	if segment.GetStorageVersion() != 3 || segment.GetManifestPath() == "" {
		s.Require().NotEmpty(stats.GetFiles())
	}
	objects, err := inspector.LocateTextLog(s.Cluster.RootPath(), []*datapb.SegmentInfo{segment}, fieldID, stats.GetCurrentScalarIndexVersion())
	s.Require().NoError(err)
	paths := make([]string, 0, len(objects))
	for _, object := range objects {
		paths = append(paths, object.Path)
		raw, err := s.Cluster.ChunkManager.Read(ctx, object.Path)
		s.Require().NoError(err, object.Path)
		if stats.GetCurrentScalarIndexVersion() >= 3 {
			err = inspector.InspectV3(raw, s.EZID)
		} else {
			err = inspector.InspectV2(raw, s.EZID)
		}
		s.Require().NoError(err, "Text Stats build=%d field=%d object=%s", buildID, fieldID, object.Path)
	}
	if segment.GetStorageVersion() == 3 {
		manifestStats, err := packed.GetManifestStats(segment.GetManifestPath(), packed.CreateStorageConfig())
		s.Require().NoError(err)
		key := fmt.Sprintf("text_index.%d", fieldID)
		s.Require().Contains(manifestStats, key)
		entry := manifestStats[key]
		s.Require().Equal(strconv.FormatInt(buildID, 10), entry.Metadata["build_id"])
		s.Require().Equal(strconv.FormatInt(stats.GetVersion(), 10), entry.Metadata["version"])
		s.Require().ElementsMatch(paths, entry.Paths)
	}
	s.T().Logf("stage=text-stats segment=%d field=%d build=%d files=%v", segment.GetID(), fieldID, buildID, paths)
}

func (s *propagationCompactionSuite) TestRewrite() {
	ctx, cancel := context.WithTimeout(s.Cluster.GetContext(), 7*time.Minute)
	defer cancel()
	defer s.fixture.Restore(s.T())
	campaign := cmek.ConsumerCampaign("compaction")
	for _, field := range campaign.Schema.GetFields() {
		if field.GetName() == "payload" {
			field.TypeParams = append(field.TypeParams, &commonpb.KeyValuePair{Key: "enable_analyzer", Value: "true"}, &commonpb.KeyValuePair{Key: "enable_match", Value: "true"})
		}
	}
	description := s.PrepareRawDataCollection(ctx, campaign)
	collection, collectionID := description.GetCollectionName(), description.GetCollectionID()
	textID := cmek.RequestedFieldIDs(description.GetSchema(), []string{"payload"})[0]
	batches := 1
	if s.kind == datapb.CompactionType_MixCompaction {
		batches = 2
	}
	expected := make(map[int64]cmek.ConsumerRow)
	var inputs []*datapb.SegmentInfo
	for batch := 0; batch < batches; batch++ {
		fields, rows := cmek.ConsumerBatch(batch*128, 128, int64(batch+1))
		maps.Copy(expected, rows)
		s.InsertRawDataBatch(ctx, description, fields, len(rows))
		inputs = append(inputs, s.FlushConsumerCollection(ctx, description)...)
	}
	if s.kind == datapb.CompactionType_MixCompaction {
		inputs = s.SortPropagationInputs(ctx, collection, 2)
	}
	s.WaitForIndexBuiltWithDB(ctx, s.DBName, collection, "float_vector")
	s.InspectPropagationRaw(ctx, inputs, collectionID)
	inputIDs := make([]int64, 0, len(inputs))
	for _, segment := range inputs {
		inputIDs = append(inputIDs, segment.GetID())
	}
	baseline := s.propagationPlans(ctx, collectionID, s.kind)
	nodeID := s.ColdDataNode(s.fixture)
	prefixes := []string{fmt.Sprintf("insert_log/%d", collectionID), fmt.Sprintf("stats_log/%d", collectionID), "text_log"}
	before := s.ObjectSnapshot(ctx, prefixes...)
	s.Require().NotEmpty(before, "snapshot must include the existing raw input objects")
	fault := cmek.KeyFaultControl{Role: "mixcoord", EZID: s.EZID, CollectionID: collectionID, Operation: "unsafe", Caller: "(*MixCompactionTask).BuildCompactionRequest"}
	if s.fault {
		s.fixture.SetFault(s.T(), fault)
	}
	if s.kind == datapb.CompactionType_SortCompaction {
		revert := s.Cluster.MustModifyMilvusConfig(map[string]string{"dataCoord.enableCompaction": "true", "dataCoord.compaction.enableAutoCompaction": "true"})
		defer revert()
	} else {
		response, err := s.Cluster.MilvusClient.ManualCompaction(ctx, &milvuspb.ManualCompactionRequest{CollectionID: collectionID, TargetSize: 64})
		s.Require().NoError(merr.CheckRPCCall(response, err))
		s.Require().Positive(response.GetCompactionID())
	}
	var plan *datapb.CompactionTask
	s.Require().Eventually(func() bool {
		for id, current := range s.propagationPlans(ctx, collectionID, s.kind) {
			if _, old := baseline[id]; old {
				continue
			}
			if len(current.GetInputSegments()) == 0 || !slices.Contains(inputIDs, current.GetInputSegments()[0]) {
				continue
			}
			if s.fault {
				if current.GetState() == datapb.CompactionTaskState_failed || current.GetFailReason() != "" {
					plan = current
					return true
				}
			} else {
				s.Require().Empty(current.GetFailReason())
				if current.GetState() == datapb.CompactionTaskState_completed || current.GetState() == datapb.CompactionTaskState_cleaned {
					plan = current
					return true
				}
			}
		}
		return false
	}, 2*time.Minute, 100*time.Millisecond)
	s.Require().NotNil(plan)
	s.Require().ElementsMatch(inputIDs, plan.GetInputSegments())
	s.T().Logf("stage=compaction type=%s plan=%d node=%d input=%v output=%v state=%s", s.kind, plan.GetPlanID(), plan.GetNodeID(), plan.GetInputSegments(), plan.GetResultSegments(), plan.GetState())
	if s.fault {
		s.Require().NotEmpty(s.fixture.FaultHits(s.T(), fault))
		s.Require().Empty(plan.GetResultSegments())
		s.Require().True(maps.Equal(before, s.ObjectSnapshot(ctx, prefixes...)))
		for _, event := range s.fixture.Observations(s.T(), "go") {
			s.Require().False(event.NodeID == nodeID && event.EZID == s.EZID && event.Operation == "register")
		}
		return
	}
	s.Require().Equal(nodeID, plan.GetNodeID())
	outputs := s.PropagationSegments(ctx, collection)
	s.Require().Len(outputs, 1)
	s.Require().ElementsMatch(plan.GetResultSegments(), []int64{outputs[0].GetID()})
	s.Require().NotContains(inputIDs, outputs[0].GetID())
	s.Require().Equal(int64(len(expected)), outputs[0].GetNumOfRows())
	s.InspectPropagationRaw(ctx, outputs, collectionID)
	s.inspectPropagationText(ctx, outputs[0], textID, outputs[0].GetTextStatsLogs()[textID].GetBuildID())
	s.fixture.AssertCppCipherOperation(s.T(), nodeID, s.EZID, collectionID, "read_keyset")
	s.fixture.AssertNativeCipherOperation(s.T(), nodeID, s.EZID, collectionID, "write_keyset")
	s.fixture.AssertRegistration(s.T(), nodeID, s.EZID, collectionID)
	s.ReloadPropagation(ctx, description, outputs)
	s.AssertConsumerRows(ctx, collection, expected)
	ids := make([]int64, 0, len(expected))
	for id := range expected {
		ids = append(ids, id)
	}
	s.AssertPropagationQuery(ctx, collection, "TEXT_MATCH(payload, 'batch')", ids)
	s.T().Logf("storage=%s collection=%d rows=%d", strconv.FormatInt(s.version, 10), collectionID, len(expected))
}

func propagationTextField(name string) *schemapb.FieldSchema {
	return &schemapb.FieldSchema{
		Name: name, DataType: schemapb.DataType_VarChar, Nullable: true,
		DefaultValue: &schemapb.ValueField{Data: &schemapb.ValueField_StringData{StringData: "propagationtoken"}},
		TypeParams:   []*commonpb.KeyValuePair{{Key: "max_length", Value: "128"}, {Key: "enable_analyzer", Value: "true"}, {Key: "enable_match", Value: "true"}},
	}
}

type propagationSchemaSuite struct {
	compactionSuite
	fixture    cmek.PropagationFixture
	dropField  bool
	rewrite    bool
	faultStage string
}

func (s *propagationSchemaSuite) SetupSuite() {
	s.fixture.Dir = s.T().TempDir()
	s.WithMilvusConfig("MILVUS_CMEK_FIXTURE_CONTROL", s.fixture.Dir)
	s.ConfigurePropagationCompaction()
	s.SetupRawData(3)
	s.Cluster.MustModifyMilvusConfig(map[string]string{
		"dataCoord.enableCompaction":                                       "false",
		"dataCoord.compaction.bumpSchemaVersion.rewriteDroppedFieldGroups": strconv.FormatBool(s.rewrite),
	})
}

func (s *propagationSchemaSuite) propagationColumns(ctx context.Context, segments []*datapb.SegmentInfo, collectionID int64) map[string][]string {
	refs, err := inspector.LocateManifestsV3(segments, collectionID)
	s.Require().NoError(err)
	columns := make(map[string][]string)
	for _, ref := range refs {
		raw, err := s.Cluster.ChunkManager.Read(ctx, ref.Locator.ObjectPath())
		s.Require().NoError(err)
		objects, err := inspector.ParseParquetObjectsV3(raw, ref.Locator.BasePath)
		s.Require().NoError(err)
		for _, object := range objects {
			columns[object.Path] = object.Columns
		}
	}
	return columns
}

func (s *propagationSchemaSuite) TestBackfill() {
	ctx, cancel := context.WithTimeout(s.Cluster.GetContext(), 8*time.Minute)
	defer cancel()
	defer s.fixture.Restore(s.T())
	campaign := cmek.ConsumerCampaign("schema")
	campaign.Schema.Fields = append(campaign.Schema.Fields, &schemapb.FieldSchema{Name: "obsolete", DataType: schemapb.DataType_Int64})
	description := s.PrepareRawDataCollection(ctx, campaign)
	collection, collectionID := description.GetCollectionName(), description.GetCollectionID()
	oldFieldID := cmek.RequestedFieldIDs(description.GetSchema(), []string{"obsolete"})[0]
	fields, expected := cmek.ConsumerBatch(0, 128, 1)
	oldValues := make([]int64, 128)
	for i := range oldValues {
		oldValues[i] = int64(i + 1000)
	}
	fields = append(fields, &schemapb.FieldData{FieldName: "obsolete", Type: schemapb.DataType_Int64, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: oldValues}}}}})
	s.InsertRawDataBatch(ctx, description, fields, len(expected))
	s.FlushConsumerCollection(ctx, description)
	inputs := s.SortPropagationInputs(ctx, collection, 1)
	s.WaitForIndexBuiltWithDB(ctx, s.DBName, collection, "float_vector")
	s.InspectPropagationRaw(ctx, inputs, collectionID)
	oldColumns := s.propagationColumns(ctx, inputs, collectionID)
	oldField := strconv.FormatInt(oldFieldID, 10)
	shared := false
	for _, columns := range oldColumns {
		if slices.Contains(columns, oldField) && len(columns) > 1 {
			shared = true
		}
	}
	s.Require().True(shared, "the obsolete column must share a file with surviving columns")
	baseline := s.propagationPlans(ctx, collectionID, datapb.CompactionType_BumpSchemaVersionCompaction)
	if s.dropField {
		response, err := s.Cluster.MilvusClient.AlterCollectionSchema(ctx, &milvuspb.AlterCollectionSchemaRequest{
			DbName: s.DBName, CollectionName: collection,
			Action: &milvuspb.AlterCollectionSchemaRequest_Action{Op: &milvuspb.AlterCollectionSchemaRequest_Action_DropRequest{
				DropRequest: &milvuspb.AlterCollectionSchemaRequest_DropRequest{Identifier: &milvuspb.AlterCollectionSchemaRequest_DropRequest_FieldName{FieldName: "obsolete"}},
			}},
		})
		s.Require().NoError(err)
		s.Require().NoError(merr.Error(response.GetAlterStatus()))
	}
	field := propagationTextField("backfilled")
	if s.dropField {
		field = &schemapb.FieldSchema{Name: "backfilled", DataType: schemapb.DataType_Int64, Nullable: true, DefaultValue: &schemapb.ValueField{Data: &schemapb.ValueField_LongData{LongData: 77}}}
	}
	encoded, err := proto.Marshal(field)
	s.Require().NoError(err)
	status, err := s.Cluster.MilvusClient.AddCollectionField(ctx, &milvuspb.AddCollectionFieldRequest{DbName: s.DBName, CollectionName: collection, Schema: encoded})
	s.Require().NoError(merr.CheckRPCCall(status, err))
	description = s.propagationDescription(ctx, collection)
	newFieldID := cmek.RequestedFieldIDs(description.GetSchema(), []string{"backfilled"})[0]
	nodeID := s.ColdDataNode(s.fixture)
	prefixes := []string{fmt.Sprintf("insert_log/%d", collectionID), fmt.Sprintf("stats_log/%d", collectionID), "text_log"}
	before := s.ObjectSnapshot(ctx, prefixes...)
	s.Require().NotEmpty(before, "snapshot must include the existing raw input objects")
	fault := cmek.KeyFaultControl{Role: "mixcoord", EZID: s.EZID, CollectionID: collectionID, Operation: "unsafe", Caller: "(*BumpSchemaVersionTask).BuildCompactionRequest"}
	if s.faultStage == "schema" {
		s.fixture.SetFault(s.T(), fault)
	}
	revert := s.Cluster.MustModifyMilvusConfig(map[string]string{"dataCoord.compaction.bumpSchemaVersion.enabled": "true"})
	defer revert()
	var plan *datapb.CompactionTask
	s.Require().Eventually(func() bool {
		for id, candidate := range s.propagationPlans(ctx, collectionID, datapb.CompactionType_BumpSchemaVersionCompaction) {
			if _, old := baseline[id]; old {
				continue
			}
			if s.faultStage == "schema" {
				if candidate.GetFailReason() != "" {
					plan = candidate
					return true
				}
			} else {
				s.Require().Empty(candidate.GetFailReason())
				if candidate.GetState() == datapb.CompactionTaskState_completed || candidate.GetState() == datapb.CompactionTaskState_cleaned {
					plan = candidate
					return true
				}
			}
		}
		return false
	}, 2*time.Minute, 100*time.Millisecond)
	s.Require().NotNil(plan)
	s.Require().Equal([]int64{inputs[0].GetID()}, plan.GetInputSegments())
	s.T().Logf("stage=schema drop=%t rewrite=%t plan=%d node=%d inputs=%v outputs=%v state=%s", s.dropField, s.rewrite, plan.GetPlanID(), plan.GetNodeID(), plan.GetInputSegments(), plan.GetResultSegments(), plan.GetState())
	if s.faultStage == "schema" {
		s.Require().NotEmpty(s.fixture.FaultHits(s.T(), fault))
		s.Require().Empty(plan.GetResultSegments())
		s.Require().True(maps.Equal(before, s.ObjectSnapshot(ctx, prefixes...)))
		s.fixture.AssertNotRegistered(s.T(), nodeID, s.EZID)
		return
	}
	s.Require().Equal(nodeID, plan.GetNodeID())
	outputs := s.PropagationSegments(ctx, collection)
	s.Require().Len(outputs, 1)
	s.Require().Equal(int64(len(expected)), outputs[0].GetNumOfRows())
	s.Require().Equal(description.GetSchema().GetVersion(), outputs[0].GetSchemaVersion())
	s.InspectPropagationRaw(ctx, outputs, collectionID)
	columns := s.propagationColumns(ctx, outputs, collectionID)
	s.Require().Equal(inputs[0].GetID(), outputs[0].GetID())
	s.Require().Equal(plan.GetInputSegments(), plan.GetResultSegments())
	s.Require().NotEqual(inputs[0].GetManifestPath(), outputs[0].GetManifestPath())
	newField := strconv.FormatInt(newFieldID, 10)
	visible := make(map[string]bool)
	for _, fields := range columns {
		for _, field := range fields {
			visible[field] = true
		}
	}
	s.Require().True(visible[newField], "backfill did not materialize the new column")
	s.Require().Equal(!s.dropField, visible[oldField])
	for object, fields := range oldColumns {
		if !s.dropField || !slices.Contains(fields, oldField) {
			s.Require().Equal(fields, columns[object], "unchanged file %s", object)
			continue
		}
		survivors := slices.DeleteFunc(slices.Clone(fields), func(field string) bool { return field == oldField })
		for _, field := range survivors {
			s.Require().True(visible[field], "lost surviving column %s", field)
		}
		if s.rewrite || len(survivors) == 0 {
			s.Require().NotContains(columns, object, "retired file %s", object)
		} else {
			s.Require().Equal(survivors, columns[object], "projected file %s", object)
		}
	}
	s.fixture.AssertCppCipherOperation(s.T(), nodeID, s.EZID, collectionID, "read_keyset")
	s.fixture.AssertNativeCipherOperation(s.T(), nodeID, s.EZID, collectionID, "write_keyset")
	// Disable further schema work before proving the independent Stats entry.
	s.Cluster.MustModifyMilvusConfig(map[string]string{"dataCoord.compaction.bumpSchemaVersion.enabled": "false"})
	if !s.dropField {
		s.Require().Nil(outputs[0].GetTextStatsLogs()[newFieldID])
		nodeID = s.ColdDataNode(s.fixture)
		tasks := s.RunPropagationStats(ctx, s.fixture, collectionID, nodeID, indexpb.StatsSubJob_TextIndexJob, s.faultStage == "text")
		outputs = s.PropagationSegments(ctx, collection)
		s.Require().Len(outputs, 1)
		text := outputs[0].GetTextStatsLogs()[newFieldID]
		s.Require().NotNil(text)
		s.Require().Contains(tasks, text.GetBuildID())
		s.Require().Equal(tasks[text.GetBuildID()].GetVersion(), text.GetVersion())
		s.inspectPropagationText(ctx, outputs[0], newFieldID, text.GetBuildID())
	}
	s.ReloadPropagation(ctx, description, outputs)
	s.AssertConsumerRows(ctx, collection, expected)
	ids := make([]int64, 0, len(expected))
	for id := range expected {
		ids = append(ids, id)
	}
	if s.dropField {
		s.AssertPropagationQuery(ctx, collection, "backfilled == 77", ids)
	} else {
		s.AssertPropagationQuery(ctx, collection, `backfilled == "propagationtoken"`, ids)
		s.AssertPropagationQuery(ctx, collection, `TEXT_MATCH(backfilled, 'propagationtoken')`, ids)
		s.AssertPropagationQuery(ctx, collection, `TEXT_MATCH(backfilled, 'absenttoken')`, nil)
	}
}

// Keep public schema refreshes explicit after schema broadcasts.
func (s *propagationSchemaSuite) propagationDescription(ctx context.Context, collection string) *milvuspb.DescribeCollectionResponse {
	description, err := s.Cluster.MilvusClient.DescribeCollection(ctx, &milvuspb.DescribeCollectionRequest{DbName: s.DBName, CollectionName: collection})
	s.Require().NoError(merr.CheckRPCCall(description, err))
	return description
}

func TestKeyPropagationAnalyzeAndClustering(t *testing.T) {
	for _, stage := range []string{"analyze", "clustering"} {
		t.Run(stage, func(t *testing.T) { suite.Run(t, &propagationAnalyzeSuite{faultStage: stage}) })
	}
}

func TestKeyPropagationCompaction(t *testing.T) {
	for _, version := range []int64{2, 3} {
		for _, kind := range []datapb.CompactionType{datapb.CompactionType_SortCompaction, datapb.CompactionType_MixCompaction} {
			for _, fault := range []bool{false, true} {
				t.Run(fmt.Sprintf("v%d/%s/key_unavailable=%t", version, kind, fault), func(t *testing.T) {
					suite.Run(t, &propagationCompactionSuite{version: version, kind: kind, fault: fault})
				})
			}
		}
	}
}

func TestKeyPropagationSchema(t *testing.T) {
	for _, tc := range []struct {
		name               string
		dropField, rewrite bool
		stages             []string
	}{
		{"append", false, false, []string{"none", "schema", "text"}},
		{"metadata_drop", true, false, []string{"none", "schema"}},
		{"rewrite_group", true, true, []string{"none", "schema"}},
	} {
		for _, stage := range tc.stages {
			t.Run(tc.name+"/fault="+stage, func(t *testing.T) {
				suite.Run(t, &propagationSchemaSuite{dropField: tc.dropField, rewrite: tc.rewrite, faultStage: stage})
			})
		}
	}
}

func (s *compactionSuite) propagationPlans(ctx context.Context, collectionID int64, kind datapb.CompactionType) map[int64]*datapb.CompactionTask {
	plans := make(map[int64]*datapb.CompactionTask)
	for _, plan := range cmek.ReadPropagationRecords(ctx, &s.RawDataSuite, "datacoord-meta/compaction-task", func() *datapb.CompactionTask { return &datapb.CompactionTask{} }) {
		if plan.GetCollectionID() == collectionID && plan.GetType() == kind {
			plans[plan.GetPlanID()] = plan
		}
	}
	return plans
}

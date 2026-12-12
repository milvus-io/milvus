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

package propagationimport

import (
	"context"
	"fmt"
	"maps"
	"os"
	"path"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/util/importutilv2"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/importv3pb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/tests/integration/cmek"
	"github.com/milvus-io/milvus/tests/integration/cmek/inspector"
)

func TestMain(m *testing.M) { os.Exit(cmek.RunFixtureTestMain(m)) }

func TestKeyPropagationImport(t *testing.T) {
	for _, protocol := range []int{2, 3} {
		for _, source := range []bool{false, true} {
			for _, target := range []bool{false, true} {
				stages := []string{"none"}
				if target {
					stages = append(stages, "preimport", "import")
					if protocol == 3 {
						stages = append(stages, "reshard")
					}
				}
				for _, stage := range stages {
					t.Run(fmt.Sprintf("protocol%d/source=%t/target=%t/fault=%s", protocol, source, target, stage), func(t *testing.T) {
						suite.Run(t, &propagationImportSuite{protocol: protocol, sourceEncrypted: source, targetEncrypted: target, faultStage: stage})
					})
				}
			}
		}
	}
}

type propagationImportSuite struct {
	cmek.RawDataSuite
	fixture                          cmek.PropagationFixture
	protocol                         int
	sourceEncrypted, targetEncrypted bool
	faultStage                       string
	waitForNextStage                 bool
}

// Exercise the missed cold-node window deliberately, including tasks whose
// Completed metadata has already lost its NodeID during worker cleanup.
func TestKeyPropagationImportEarlyDispatch(t *testing.T) {
	for _, protocol := range []int{2, 3} {
		t.Run(fmt.Sprintf("protocol%d", protocol), func(t *testing.T) {
			suite.Run(t, &propagationImportSuite{
				protocol: protocol, sourceEncrypted: true, targetEncrypted: true,
				faultStage: "none", waitForNextStage: true,
			})
		})
	}
}

func (s *propagationImportSuite) SetupSuite() {
	s.fixture.Dir = s.T().TempDir()
	s.WithMilvusConfig("MILVUS_CMEK_FIXTURE_CONTROL", s.fixture.Dir)
	s.WithMilvusConfig("dataCoord.import.enableImportV3", strconv.FormatBool(s.protocol == 3))
	s.WithMilvusConfig("dataCoord.compaction.bumpSchemaVersion.enabled", "true")
	s.WithMilvusConfig("dataCoord.import.enableIDRangeMsg", "true")
	// Stop each stage's DN before inspecting its outputs, so those checks do
	// not require slowing down every transition in the import state machine.
	s.WithMilvusConfig("dataCoord.import.checkIntervalHigh", "2")
	s.WithMilvusConfig("dataCoord.import.scheduleInterval", "0.1")
	s.WithMilvusConfig("dataCoord.taskCheckInterval", "1")
	s.SetupRawData(2) // backup input is a real packed-binlog collection
}

func (s *propagationImportSuite) propagationDatabase(ctx context.Context, encrypted bool) (string, int64) {
	name := "propagation_" + funcutil.GenRandomStr()
	var properties []*commonpb.KeyValuePair
	if encrypted {
		properties = []*commonpb.KeyValuePair{
			{Key: common.EncryptionEnabledKey, Value: "true"},
			{Key: common.EncryptionRootKeyKey, Value: "fixture-root-key"},
		}
	}
	status, err := s.Cluster.MilvusClient.CreateDatabase(ctx, &milvuspb.CreateDatabaseRequest{DbName: name, Properties: properties})
	s.Require().NoError(merr.CheckRPCCall(status, err))
	s.T().Cleanup(func() {
		status, err := s.Cluster.MilvusClient.DropDatabase(context.Background(), &milvuspb.DropDatabaseRequest{DbName: name})
		s.NoError(merr.CheckRPCCall(status, err))
	})
	info, err := s.Cluster.MilvusClient.DescribeDatabase(ctx, &milvuspb.DescribeDatabaseRequest{DbName: name})
	s.Require().NoError(merr.CheckRPCCall(info, err))
	if encrypted {
		return name, info.GetDbID()
	}
	s.Require().Empty(cmek.PropertyValue(info.GetProperties(), common.EncryptionEzIDKey))
	return name, 0
}

type propagationImportTask struct {
	id, nodeID, rows int64
	state            datapb.ImportTaskStateV2
	reason           string
}

func importStageStarted(tasks map[int64]propagationImportTask) bool {
	for _, task := range tasks {
		// Completed tasks may already have had their NodeID cleared by cleanup.
		if task.nodeID > 0 || task.state != datapb.ImportTaskStateV2_Pending {
			return true
		}
	}
	return false
}

// Completed task cleanup can erase the worker identity before the test polls.
// In that case check the cipher operation on an eligible process, without
// claiming an exact task-to-process association or cold-node coverage.
func (s *propagationImportSuite) assertStageNativeCipherOperation(tasks map[int64]propagationImportTask, eligible []int64, ezID, collectionID int64, operation string) {
	nodes := make(map[int64]bool)
	for _, task := range tasks {
		if task.nodeID > 0 {
			nodes[task.nodeID] = true
		}
	}
	if len(nodes) == 0 {
		goEvents, cppEvents := s.fixture.Observations(s.T(), "go"), s.fixture.Observations(s.T(), "cpp")
		for _, nodeID := range eligible {
			for _, goEvent := range goEvents {
				if goEvent.NodeID != nodeID || goEvent.Role != "datanode" || goEvent.EZID != ezID || goEvent.Operation != "register" {
					continue
				}
				for _, cppEvent := range cppEvents {
					if cppEvent.NodeID == nodeID && cppEvent.PID == goEvent.PID && cppEvent.EZID == ezID &&
						cppEvent.CollectionID == collectionID && cppEvent.Operation == operation {
						nodes[nodeID] = true
					}
				}
			}
		}
		s.Require().NotEmpty(nodes, "no eligible DataNode ran native %s for EZ=%d collection=%d", operation, ezID, collectionID)
		s.T().Logf("stage=%s task-node=cleared eligible=%v observed=%v cold-coverage=unconfirmed", operation, eligible, nodes)
	}
	for nodeID := range nodes {
		s.fixture.AssertNativeCipherOperation(s.T(), nodeID, ezID, collectionID, operation)
	}
}

func (s *propagationImportSuite) assertStageCppCipherOperation(tasks map[int64]propagationImportTask, eligible []int64, ezID, collectionID int64, operation string) {
	nodes := make(map[int64]bool)
	for _, task := range tasks {
		if task.nodeID > 0 {
			nodes[task.nodeID] = true
		}
	}
	if len(nodes) == 0 {
		cppEvents := s.fixture.Observations(s.T(), "cpp")
		for _, nodeID := range eligible {
			for _, cppEvent := range cppEvents {
				if cppEvent.NodeID == nodeID && cppEvent.EZID == ezID &&
					cppEvent.CollectionID == collectionID && cppEvent.Operation == operation {
					nodes[nodeID] = true
				}
			}
		}
		s.Require().NotEmpty(nodes, "no eligible DataNode ran C++ %s for EZ=%d collection=%d", operation, ezID, collectionID)
		s.T().Logf("stage=%s task-node=cleared eligible=%v observed=%v cold-coverage=unconfirmed", operation, eligible, nodes)
	}
	for nodeID := range nodes {
		s.fixture.AssertCppCipherOperation(s.T(), nodeID, ezID, collectionID, operation)
	}
}

func (s *propagationImportSuite) stageTasks(ctx context.Context, jobID int64, stage string) map[int64]propagationImportTask {
	tasks := make(map[int64]propagationImportTask)
	add := func(job, id, node, rows int64, state datapb.ImportTaskStateV2, reason string) {
		if job == jobID {
			tasks[id] = propagationImportTask{id, node, rows, state, reason}
		}
	}
	switch {
	case stage == "preimport" && s.protocol == 2:
		for _, task := range cmek.ReadPropagationRecords(ctx, &s.RawDataSuite, "datacoord-meta/preimport-task", func() *datapb.PreImportTask { return &datapb.PreImportTask{} }) {
			var rows int64
			for _, stats := range task.GetFileStats() {
				rows += stats.GetTotalRows()
			}
			add(task.GetJobID(), task.GetTaskID(), task.GetNodeID(), rows, task.GetState(), task.GetReason())
		}
	case stage == "preimport":
		for _, task := range cmek.ReadPropagationRecords(ctx, &s.RawDataSuite, "datacoord-meta/preimport-v3-task", func() *datapb.PreImportTaskV3 { return &datapb.PreImportTaskV3{} }) {
			var rows int64
			for _, stats := range task.GetFileStats() {
				rows += stats.GetTotalRows()
			}
			add(task.GetJobId(), task.GetTaskId(), task.GetNodeId(), rows, task.GetState(), task.GetReason())
		}
	case stage == "reshard":
		for _, task := range cmek.ReadPropagationRecords(ctx, &s.RawDataSuite, "datacoord-meta/reshard-task", func() *datapb.ReshardTask { return &datapb.ReshardTask{} }) {
			add(task.GetJobId(), task.GetTaskId(), task.GetNodeId(), 0, task.GetState(), task.GetReason())
		}
	case s.protocol == 2:
		for _, task := range cmek.ReadPropagationRecords(ctx, &s.RawDataSuite, "datacoord-meta/import-task", func() *datapb.ImportTaskV2 { return &datapb.ImportTaskV2{} }) {
			add(task.GetJobID(), task.GetTaskID(), task.GetNodeID(), 0, task.GetState(), task.GetReason())
		}
	default:
		for _, task := range cmek.ReadPropagationRecords(ctx, &s.RawDataSuite, "datacoord-meta/import-task-v3", func() *datapb.ImportTaskV3 { return &datapb.ImportTaskV3{} }) {
			add(task.GetJobId(), task.GetTaskId(), task.GetNodeId(), task.GetRows(), task.GetState(), task.GetReason())
		}
	}
	return tasks
}

func (s *propagationImportSuite) TestBackup() {
	ctx, cancel := context.WithTimeout(s.Cluster.GetContext(), 9*time.Minute)
	defer cancel()
	defer s.fixture.Restore(s.T())
	originalDB, originalEZ := s.DBName, s.EZID
	defer func() { s.DBName, s.EZID = originalDB, originalEZ }()
	s.DBName, s.EZID = s.propagationDatabase(ctx, s.sourceEncrypted)
	sourceDB, sourceEZ := s.DBName, s.EZID
	source := s.PrepareRawDataCollection(ctx, cmek.ConsumerCampaign("source"))
	fields, expected := cmek.ConsumerBatch(0, 128, 1)
	s.InsertRawDataBatch(ctx, source, fields, len(expected))
	sourceSegments := s.FlushConsumerCollection(ctx, source)
	s.WaitForIndexBuiltWithDB(ctx, sourceDB, source.GetCollectionName(), "float_vector")
	s.inspectPropagationV2(ctx, sourceSegments, source.GetCollectionID(), sourceEZ)
	options := []*commonpb.KeyValuePair{{Key: "backup", Value: "true"}, {Key: importutilv2.StorageVersion, Value: "2"}}
	if s.sourceEncrypted {
		backup, err := s.Cluster.MixCoordClient.BackupEzk(ctx, &internalpb.BackupEzkRequest{DbName: sourceDB})
		s.Require().NoError(merr.CheckRPCCall(backup, err))
		s.Require().NotEmpty(backup.GetEzk())
		options = append(options, &commonpb.KeyValuePair{Key: importutilv2.EZK, Value: backup.GetEzk()})
	}
	s.DBName, s.EZID = s.propagationDatabase(ctx, s.targetEncrypted)
	target := s.PrepareRawDataCollection(ctx, cmek.ConsumerCampaign("target"))
	collectionID := target.GetCollectionID()
	files := make([]*internalpb.ImportFile, 0, len(sourceSegments))
	for _, segment := range sourceSegments {
		files = append(files, &internalpb.ImportFile{Paths: []string{path.Join(s.Cluster.RootPath(), "insert_log",
			strconv.FormatInt(source.GetCollectionID(), 10), strconv.FormatInt(segment.GetPartitionID(), 10), strconv.FormatInt(segment.GetID(), 10))}})
	}
	nodeID := s.ColdDataNode(s.fixture)
	callers := map[string]string{"preimport": "assemblePreImportRequest", "import": "AssembleImportRequest", "reshard": "(*reshardTask).CreateTaskOnWorker"}
	if s.protocol == 3 {
		callers["import"] = "(*importTaskV3).CreateTaskOnWorker"
	}
	fault := cmek.KeyFaultControl{Role: "mixcoord", EZID: s.EZID, CollectionID: collectionID, Operation: "unsafe", Caller: callers[s.faultStage]}
	if s.faultStage != "none" {
		s.fixture.SetFault(s.T(), fault)
	}
	response, err := s.Cluster.ProxyClient.ImportV2(ctx, &internalpb.ImportRequest{
		DbName: s.DBName, CollectionName: target.GetCollectionName(),
		PartitionName: paramtable.Get().CommonCfg.DefaultPartitionName.GetValue(),
		Files:         files, Options: options,
	})
	s.Require().NoError(merr.CheckRPCCall(response, err))
	jobID, err := strconv.ParseInt(response.GetJobID(), 10, 64)
	s.Require().NoError(err)
	prefixes := []string{fmt.Sprintf("insert_log/%d", collectionID), fmt.Sprintf("stats_log/%d", collectionID), fmt.Sprintf("import_v3/%d", jobID)}
	before := s.ObjectSnapshot(ctx, prefixes...)
	stages := []string{"preimport", "import"}
	if s.protocol == 3 {
		stages = []string{"preimport", "reshard", "import"}
	}
	eligibleNodes := []int64{nodeID}
	startColdNode := false
	for i, stage := range stages {
		if startColdNode {
			// A dispatch may race the previous Stop. Keep that worker eligible
			// for completed tasks; unfinished tasks can retry on this new worker.
			nodeID = s.Cluster.AddDataNode().GetNodeID()
			eligibleNodes = append(eligibleNodes, nodeID)
		}
		stageNodes := eligibleNodes
		var blocked map[int64]propagationImportTask
		if stage == s.faultStage {
			before = s.ObjectSnapshot(ctx, prefixes...)
			s.fixture.WaitForRetry(s.T(), fault, func() {
				s.Require().True(maps.Equal(before, s.ObjectSnapshot(ctx, prefixes...)), "unavailable key produced target output")
				s.fixture.AssertNotRegistered(s.T(), nodeID, s.EZID)
				blocked = s.stageTasks(ctx, jobID, stage)
				for _, task := range blocked {
					s.Require().LessOrEqual(task.nodeID, int64(0))
					s.Require().NotEqual(datapb.ImportTaskStateV2_Completed, task.state)
				}
			})
			s.Require().NotEmpty(blocked)
			s.fixture.Restore(s.T())
		}
		var completed map[int64]propagationImportTask
		s.Require().Eventually(func() bool {
			completed = s.stageTasks(ctx, jobID, stage)
			if len(completed) == 0 {
				return false
			}
			for _, task := range completed {
				s.Require().NotEqual(datapb.ImportTaskStateV2_Failed, task.state, "stage=%s reason=%s", stage, task.reason)
				if task.state != datapb.ImportTaskStateV2_Completed {
					return false
				}
			}
			return true
		}, 2*time.Minute, 100*time.Millisecond, "job=%d stage=%s", jobID, stage)
		if stage == "reshard" {
			s.inspectReshardFragments(ctx, jobID, collectionID, int64(len(expected)), completed)
		}
		if i+1 < len(stages) {
			nextStage := stages[i+1]
			if s.waitForNextStage {
				s.Require().Eventually(func() bool {
					tasks := s.stageTasks(ctx, jobID, nextStage)
					if len(tasks) == 0 {
						return false
					}
					for _, task := range tasks {
						if task.state != datapb.ImportTaskStateV2_Completed || task.nodeID > 0 {
							return false
						}
					}
					return true
				}, 2*time.Minute, 100*time.Millisecond, "next stage must finish and clear its node before checking replacement")
			}
			startColdNode = !importStageStarted(s.stageTasks(ctx, jobID, nextStage))
			if startColdNode {
				for _, node := range s.Cluster.GetAllDataNodes() {
					s.Require().NoError(node.Stop())
				}
				s.T().Logf("job=%d stage=%s cold-replacement=attempted dispatch-during-stop=%t", jobID, nextStage,
					importStageStarted(s.stageTasks(ctx, jobID, nextStage)))
			} else {
				s.T().Logf("job=%d stage=%s cold-replacement=missed reason=already-dispatched node=%d", jobID, nextStage, nodeID)
			}
		}
		for id, task := range completed {
			if task.nodeID > 0 {
				s.Require().Contains(stageNodes, task.nodeID, "task ran on an unexpected DataNode")
			}
			if blocked != nil {
				s.Require().Contains(blocked, id, "recovery replaced the original task")
				s.Require().True(task.nodeID <= 0 || task.nodeID == nodeID, "blocked task must recover on the cold worker")
			}
			s.T().Logf("job=%d stage=%s task=%d node=%d eligible=%v rows=%d", jobID, stage, id, task.nodeID, stageNodes, task.rows)
		}
		if stage == "preimport" {
			var rows int64
			for _, task := range completed {
				rows += task.rows
			}
			// Import V3 backup preimport is size-only; the reshard stage reads
			// the source and establishes its row count.
			if s.protocol == 2 {
				s.Require().Equal(int64(len(expected)), rows)
			}
		}
		if s.sourceEncrypted && (stage == "preimport" && s.protocol == 2 || stage == "reshard" || stage == "import" && s.protocol == 2) {
			if blocked != nil {
				s.fixture.AssertCppCipherOperation(s.T(), nodeID, sourceEZ, source.GetCollectionID(), "read_keyset")
			} else {
				s.assertStageCppCipherOperation(completed, stageNodes, sourceEZ, source.GetCollectionID(), "read_keyset")
			}
		}
		if s.targetEncrypted && stage != "preimport" {
			if blocked != nil {
				s.fixture.AssertNativeCipherOperation(s.T(), nodeID, s.EZID, collectionID, "write_keyset")
				if stage == "import" && s.protocol == 3 {
					s.fixture.AssertNativeCipherOperation(s.T(), nodeID, s.EZID, collectionID, "read_keyset")
				}
			} else {
				s.assertStageNativeCipherOperation(completed, stageNodes, s.EZID, collectionID, "write_keyset")
				if stage == "import" && s.protocol == 3 {
					s.assertStageNativeCipherOperation(completed, stageNodes, s.EZID, collectionID, "read_keyset")
				}
			}
		}
	}
	s.Require().Eventually(func() bool {
		progress, err := s.Cluster.ProxyClient.GetImportProgress(ctx, &internalpb.GetImportProgressRequest{DbName: s.DBName, JobID: response.GetJobID()})
		s.Require().NoError(merr.CheckRPCCall(progress, err))
		s.Require().NotEqual(internalpb.ImportJobState_Failed, progress.GetState(), progress.GetReason())
		return progress.GetState() == internalpb.ImportJobState_Completed
	}, 2*time.Minute, 200*time.Millisecond)
	segments, err := s.Cluster.ShowSegmentsWithDB(s.DBName, target.GetCollectionName())
	s.Require().NoError(err)
	var outputs []*datapb.SegmentInfo
	var rows int64
	for _, segment := range segments {
		if segment.GetState() == commonpb.SegmentState_Flushed && segment.GetNumOfRows() > 0 {
			outputs = append(outputs, segment)
			rows += segment.GetNumOfRows()
		}
	}
	s.Require().Equal(int64(len(expected)), rows)
	s.inspectPropagationV2(ctx, outputs, collectionID, s.EZID)
	s.WaitForIndexBuiltWithDB(ctx, s.DBName, target.GetCollectionName(), "float_vector")
	status, err := s.Cluster.MilvusClient.ReleaseCollection(ctx, &milvuspb.ReleaseCollectionRequest{DbName: s.DBName, CollectionName: target.GetCollectionName()})
	s.Require().NoError(merr.CheckRPCCall(status, err))
	s.CheckCollectionCacheReleased(collectionID)
	status, err = s.Cluster.MilvusClient.LoadCollection(ctx, &milvuspb.LoadCollectionRequest{DbName: s.DBName, CollectionName: target.GetCollectionName()})
	s.Require().NoError(merr.CheckRPCCall(status, err))
	s.WaitForLoadWithDB(ctx, s.DBName, target.GetCollectionName())
	s.AssertRawLoadedSegments(ctx, collectionID, outputs)
	s.AssertConsumerRows(ctx, target.GetCollectionName(), expected)
}

func (s *propagationImportSuite) inspectPropagationV2(ctx context.Context, segments []*datapb.SegmentInfo, collectionID, ezID int64) {
	objects, err := inspector.LocateRawDataV2(s.Cluster.RootPath(), segments)
	s.Require().NoError(err)
	s.Require().NotEmpty(objects)
	for _, object := range objects {
		s.inspectPropagationParquet(ctx, object.Path, collectionID, ezID)
	}
}

func (s *propagationImportSuite) inspectPropagationParquet(ctx context.Context, object string, collectionID, ezID int64) {
	raw, err := s.Cluster.ChunkManager.Read(ctx, object)
	s.Require().NoError(err)
	if ezID != 0 {
		_, err = inspector.InspectEncryptedParquet(raw, ezID, collectionID)
		s.Require().NoError(err, object)
	} else {
		table, err := inspector.ReadEncryptedParquet(raw, nil)
		s.Require().NoError(err, "plaintext target must be readable without any key: %s", object)
		s.Require().Positive(table.NumRows())
		table.Release()
	}
}

// The completed task's manifest is authoritative for the full fragment set;
// storage enumeration also catches files that were never published there.
func (s *propagationImportSuite) inspectReshardFragments(ctx context.Context, jobID, collectionID, expectedRows int64, completed map[int64]propagationImportTask) {
	objects := s.ObjectSnapshot(ctx, metautil.BuildImportV3JobPath(jobID))
	s.Require().NotEmpty(objects, "snapshot must include reshard outputs in the cluster's storage root")
	fragments := make(map[string]struct{})
	var rows int64
	for _, task := range cmek.ReadPropagationRecords(ctx, &s.RawDataSuite, "datacoord-meta/reshard-task", func() *datapb.ReshardTask { return &datapb.ReshardTask{} }) {
		if task.GetJobId() != jobID {
			continue
		}
		s.Require().Contains(completed, task.GetTaskId())
		s.Require().Positive(task.GetRunId())
		manifestPath := path.Join(s.Cluster.RootPath(), metautil.BuildImportReshardResultPath(jobID, task.GetTaskId(), task.GetRunId()))
		s.Require().Contains(objects, manifestPath)
		data, err := s.Cluster.ChunkManager.Read(ctx, manifestPath)
		s.Require().NoError(err)
		manifest := &importv3pb.ReshardManifest{}
		s.Require().NoError(proto.Unmarshal(data, manifest))
		for _, fragment := range manifest.GetFragments() {
			s.Require().NotContains(fragments, fragment.GetPath())
			s.Require().Contains(objects, fragment.GetPath())
			s.Require().Positive(fragment.GetRows())
			fragments[fragment.GetPath()] = struct{}{}
			rows += fragment.GetRows()
			s.inspectPropagationParquet(ctx, fragment.GetPath(), collectionID, s.EZID)
		}
	}
	s.Require().NotEmpty(fragments)
	s.Require().Equal(expectedRows, rows)
	for object := range objects {
		if strings.HasSuffix(object, ".parquet") {
			s.Require().Contains(fragments, object, "unpublished reshard fragment")
		}
	}
	s.T().Logf("stage=reshard-objects job=%d fragments=%d rows=%d", jobID, len(fragments), rows)
}

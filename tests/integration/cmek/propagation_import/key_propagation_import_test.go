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
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/importv3pb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/tests/integration/cmek"
	"github.com/milvus-io/milvus/tests/integration/cmek/inspector"
)

func TestMain(m *testing.M) { os.Exit(cmek.RunFixtureTestMain(m)) }

func TestKeyPropagationImport(t *testing.T) {
	runImportMatrix(t, prepareImportBackup)
}

type importTarget func(t *testing.T, encrypted bool, stage string)

func runImportMatrix(t *testing.T, prepare func(group, first *testing.T, protocol int, source bool) importTarget) {
	for _, protocol := range []int{2, 3} {
		for _, source := range []bool{false, true} {
			t.Run(fmt.Sprintf("protocol%d/source=%t", protocol, source), func(group *testing.T) {
				// Only the first selected TestBackup starts the shared source.
				// Targets run serially and own their own fault and cleanup state.
				var run importTarget
				runImportTargets(group, protocol, func(t *testing.T, encrypted bool, stage string) {
					if run == nil {
						run = prepare(group, t, protocol, source)
					}
					run(t, encrypted, stage)
				})
			})
		}
	}
}

// Keep TestBackup as a real suite method so both -testify.m and the final
// component of -run select the case before any MiniCluster work.
type importCaseSuite struct {
	suite.Suite
	run       importTarget
	encrypted bool
	stage     string
}

func (s *importCaseSuite) TestBackup() {
	s.run(s.T(), s.encrypted, s.stage)
}

func runImportTargets(t *testing.T, protocol int, run importTarget) {
	for _, target := range []bool{false, true} {
		stages := []string{"none"}
		if target {
			stages = append(stages, "preimport", "import")
			if protocol == 3 {
				stages = append(stages, "reshard")
			}
		}
		for _, stage := range stages {
			t.Run(fmt.Sprintf("target=%t/fault=%s", target, stage), func(t *testing.T) {
				suite.Run(t, &importCaseSuite{run: run, encrypted: target, stage: stage})
			})
		}
	}
}

type propagationImportSuite struct {
	cmek.RawDataSuite
	fixture         cmek.PropagationFixture
	protocol        int
	sourceEncrypted bool
	targetEncrypted bool
}

func (s *propagationImportSuite) setupImport(group *testing.T) {
	s.fixture.Dir = group.TempDir()
	group.Cleanup(func() {
		if s.Cluster != nil {
			s.TearDownSuite()
		}
	})
	s.WithMilvusConfig("MILVUS_CMEK_FIXTURE_CONTROL", s.fixture.Dir)
	s.WithMilvusConfig("dataCoord.import.enableImportV3", strconv.FormatBool(s.protocol == 3))
	s.WithMilvusConfig("dataCoord.compaction.bumpSchemaVersion.enabled", "true")
	s.WithMilvusConfig("dataCoord.import.enableIDRangeMsg", "true")
	// V2 advances one state per tick. Leave time to stop the previous DataNode.
	// V3 also advances on task completion. Cap retry backoff for the stage gates
	// and keep GC from removing reshard objects during inspection.
	s.WithMilvusConfig("dataCoord.import.checkIntervalHigh", "6")
	s.WithMilvusConfig("dataCoord.import.checkIntervalLow", "600")
	s.WithMilvusConfig("dataCoord.import.scheduleInterval", "0.1")
	s.WithMilvusConfig("dataCoord.taskCheckInterval", "1")
	s.WithMilvusConfig("dataCoord.taskRetryBackoffMaxInterval", "2")
	s.SetupRawData(2) // backup input is a real packed-binlog collection
}

type propagationImportTask struct {
	id, nodeID, rows int64
	state            datapb.ImportTaskStateV2
	reason           string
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

type importBackup struct {
	collectionID, ezID int64
	files              []*internalpb.ImportFile
	options            []*commonpb.KeyValuePair
	expected           map[int64]cmek.ConsumerRow
}

func prepareImportBackup(group, first *testing.T, protocol int, sourceEncrypted bool) importTarget {
	// Report setup failures on the running leaf, but keep the source database,
	// collection and cluster alive until all selected siblings finish.
	s := &propagationImportSuite{protocol: protocol, sourceEncrypted: sourceEncrypted}
	s.SetT(first)
	defer s.SetT(group)
	s.setupImport(group)
	backup := s.makeBackup(group)
	return func(t *testing.T, encrypted bool, stage string) {
		s.SetT(t)
		t.Cleanup(func() { s.SetT(group) })
		s.targetEncrypted = encrypted
		s.importBackup(backup, stage)
	}
}

func (s *propagationImportSuite) makeBackup(group *testing.T) importBackup {
	ctx, cancel := context.WithTimeout(s.Cluster.GetContext(), 9*time.Minute)
	defer cancel()
	originalDB, originalEZ := s.DBName, s.EZID
	defer func() { s.DBName, s.EZID = originalDB, originalEZ }()
	s.DBName, s.EZID = s.PropagationDatabase(ctx, group, s.sourceEncrypted)
	sourceDB, sourceEZ := s.DBName, s.EZID
	source := s.PrepareRawDataCollectionFor(ctx, group, cmek.ConsumerCampaign("source"))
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
	files := make([]*internalpb.ImportFile, 0, len(sourceSegments))
	for _, segment := range sourceSegments {
		files = append(files, &internalpb.ImportFile{Paths: []string{path.Join(s.Cluster.RootPath(), "insert_log",
			strconv.FormatInt(source.GetCollectionID(), 10), strconv.FormatInt(segment.GetPartitionID(), 10), strconv.FormatInt(segment.GetID(), 10))}})
	}
	return importBackup{collectionID: source.GetCollectionID(), ezID: sourceEZ, files: files, options: options, expected: expected}
}

func (s *propagationImportSuite) importBackup(backup importBackup, faultStage string) {
	ctx, cancel := context.WithTimeout(s.Cluster.GetContext(), 9*time.Minute)
	defer cancel()
	defer s.fixture.Restore(s.T())
	originalDB, originalEZ := s.DBName, s.EZID
	defer func() { s.DBName, s.EZID = originalDB, originalEZ }()
	s.DBName, s.EZID = s.PropagationDatabase(ctx, s.T(), s.targetEncrypted)
	target := s.PrepareRawDataCollection(ctx, cmek.ConsumerCampaign("target"))
	collectionID := target.GetCollectionID()
	nodeID := s.ColdDataNode(s.fixture)
	stages := []string{"preimport", "import"}
	if s.protocol == 3 {
		stages = []string{"preimport", "reshard", "import"}
	}
	callers := map[string]string{"preimport": "assemblePreImportRequest", "import": "AssembleImportRequest", "reshard": "(*reshardTask).CreateTaskOnWorker"}
	if s.protocol == 3 {
		callers["import"] = "(*importTaskV3).CreateTaskOnWorker"
	}
	stageFault := func(stage string) cmek.KeyFaultControl {
		return cmek.KeyFaultControl{Role: "mixcoord", EZID: s.EZID, CollectionID: collectionID, Operation: "unsafe", Caller: callers[stage]}
	}
	// With event-driven Import V3 dispatch, stage i+1 is enqueued immediately
	// once stage i finishes. When target encryption is active, pre-arming the
	// next stage's mixcoord key fault holds stage i+1 Pending (nodeID <= 0)
	// until the test finishes assertions and swaps in a cold DataNode. On
	// protocol 3 with an unencrypted target, no target key is ever registered
	// and only reshard reads the source, so a single cold DataNode suffices.
	replaceBetweenStages := s.targetEncrypted || s.protocol == 2
	armNextStageGate := func(stageIdx int) {
		if !s.targetEncrypted {
			return
		}
		if stageIdx+1 < len(stages) {
			s.fixture.SetFault(s.T(), stageFault(stages[stageIdx+1]))
		} else {
			s.fixture.Restore(s.T())
		}
	}
	if faultStage == "preimport" {
		s.fixture.SetFault(s.T(), stageFault("preimport"))
	} else {
		armNextStageGate(0)
	}
	response, err := s.Cluster.ProxyClient.ImportV2(ctx, &internalpb.ImportRequest{
		DbName: s.DBName, CollectionName: target.GetCollectionName(),
		PartitionName: paramtable.Get().CommonCfg.DefaultPartitionName.GetValue(),
		Files:         backup.files, Options: backup.options,
	})
	s.Require().NoError(merr.CheckRPCCall(response, err))
	jobID, err := strconv.ParseInt(response.GetJobID(), 10, 64)
	s.Require().NoError(err)
	prefixes := []string{fmt.Sprintf("insert_log/%d", collectionID), fmt.Sprintf("stats_log/%d", collectionID), fmt.Sprintf("import_v3/%d", jobID)}
	for i, stage := range stages {
		if i > 0 && replaceBetweenStages {
			s.StopDataNodes()
			for _, task := range s.stageTasks(ctx, jobID, stage) {
				s.Require().LessOrEqual(task.nodeID, int64(0), "stage %s was dispatched before cold-node replacement", stage)
				s.Require().NotEqual(datapb.ImportTaskStateV2_Completed, task.state)
			}
			nodeID = s.StartColdDataNode(s.fixture)
			if stage != faultStage {
				armNextStageGate(i)
			}
		}
		var blocked map[int64]propagationImportTask
		if stage == faultStage {
			before := s.ObjectSnapshot(ctx, prefixes...)
			s.fixture.WaitForRetry(s.T(), stageFault(stage), func() {
				s.Require().True(maps.Equal(before, s.ObjectSnapshot(ctx, prefixes...)), "unavailable key produced target output")
				s.fixture.AssertNotRegistered(s.T(), nodeID, s.EZID)
				blocked = s.stageTasks(ctx, jobID, stage)
				for _, task := range blocked {
					s.Require().LessOrEqual(task.nodeID, int64(0))
					s.Require().NotEqual(datapb.ImportTaskStateV2_Completed, task.state)
				}
			})
			s.Require().NotEmpty(blocked)
			armNextStageGate(i)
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
		for id, task := range completed {
			// Completed task cleanup may clear NodeID. Registration still
			// identifies the only eligible process for this isolated stage.
			s.Require().True(task.nodeID <= 0 || task.nodeID == nodeID)
			if blocked != nil {
				s.Require().Contains(blocked, id, "recovery replaced the original task")
			}
			s.T().Logf("job=%d stage=%s task=%d node=%d rows=%d", jobID, stage, id, nodeID, task.rows)
		}
		if stage == "preimport" {
			var rows int64
			for _, task := range completed {
				rows += task.rows
			}
			// Import V3 backup preimport is size-only; the reshard stage reads
			// the source and establishes its row count.
			if s.protocol == 2 {
				s.Require().Equal(int64(len(backup.expected)), rows)
			}
		}
		if s.sourceEncrypted && (stage == "preimport" && s.protocol == 2 || stage == "reshard" || stage == "import" && s.protocol == 2) {
			s.fixture.AssertCppCipherOperation(s.T(), nodeID, backup.ezID, backup.collectionID, "read_keyset")
			if backup.ezID != s.EZID {
				s.fixture.AssertNotRegistered(s.T(), nodeID, backup.ezID)
			}
		}
		if s.targetEncrypted && stage != "preimport" {
			s.fixture.AssertNativeCipherOperation(s.T(), nodeID, s.EZID, collectionID, "write_keyset")
			if stage == "import" && s.protocol == 3 {
				// The final writer also opens encrypted reshard fragments with
				// the target keyset in this same cold DataNode process.
				s.fixture.AssertNativeCipherOperation(s.T(), nodeID, s.EZID, collectionID, "read_keyset")
			}
		}
		if stage == "reshard" {
			s.inspectReshardFragments(ctx, jobID, collectionID, int64(len(backup.expected)), completed)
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
	s.Require().Equal(int64(len(backup.expected)), rows)
	s.inspectPropagationV2(ctx, outputs, collectionID, s.EZID)
	s.WaitForIndexBuiltWithDB(ctx, s.DBName, target.GetCollectionName(), "float_vector")
	status, err := s.Cluster.MilvusClient.ReleaseCollection(ctx, &milvuspb.ReleaseCollectionRequest{DbName: s.DBName, CollectionName: target.GetCollectionName()})
	s.Require().NoError(merr.CheckRPCCall(status, err))
	s.CheckCollectionCacheReleased(collectionID)
	status, err = s.Cluster.MilvusClient.LoadCollection(ctx, &milvuspb.LoadCollectionRequest{DbName: s.DBName, CollectionName: target.GetCollectionName()})
	s.Require().NoError(merr.CheckRPCCall(status, err))
	s.WaitForLoadWithDB(ctx, s.DBName, target.GetCollectionName())
	s.AssertRawLoadedSegments(ctx, collectionID, outputs)
	s.AssertConsumerRows(ctx, target.GetCollectionName(), backup.expected)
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

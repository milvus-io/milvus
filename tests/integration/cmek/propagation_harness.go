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
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/tests/integration/cmek/inspector"
)

type KeyFaultControl struct {
	Role         string `json:"role"`
	EZID         int64  `json:"ez_id"`
	CollectionID int64  `json:"collection_id"`
	Operation    string `json:"operation"`
	Caller       string `json:"caller,omitempty"`
}

type keyObservation struct {
	PID          int      `json:"pid"`
	NodeID       int64    `json:"node_id"`
	Role         string   `json:"role"`
	EZID         int64    `json:"ez_id"`
	CollectionID int64    `json:"collection_id"`
	Operation    string   `json:"operation"`
	Outcome      string   `json:"outcome"`
	Stack        []string `json:"stack"`
}

type PropagationFixture struct {
	Dir string
}

func (f PropagationFixture) SetFault(t *testing.T, fault KeyFaultControl) {
	t.Helper()
	data, err := json.Marshal(fault)
	require.NoError(t, err)
	temporary := filepath.Join(f.Dir, "fault.pending")
	require.NoError(t, os.WriteFile(temporary, data, 0o600))
	require.NoError(t, os.Rename(temporary, filepath.Join(f.Dir, "fault.json")))
	t.Cleanup(func() {
		err := os.Remove(filepath.Join(f.Dir, "fault.json"))
		require.True(t, err == nil || os.IsNotExist(err), "%v", err)
	})
}

func (f PropagationFixture) Restore(t *testing.T) {
	t.Helper()
	err := os.Remove(filepath.Join(f.Dir, "fault.json"))
	require.True(t, err == nil || os.IsNotExist(err), "%v", err)
}

func (f PropagationFixture) Observations(t *testing.T, language string) []keyObservation {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(f.Dir, language+"-*.jsonl"))
	require.NoError(t, err)
	var events []keyObservation
	for _, file := range files {
		data, err := os.ReadFile(file)
		require.NoError(t, err)
		lines := bytes.Split(data, []byte{'\n'})
		// A writer may be appending the last line. Only complete records count.
		for _, line := range lines[:len(lines)-1] {
			var event keyObservation
			require.NoError(t, json.Unmarshal(line, &event))
			events = append(events, event)
		}
	}
	return events
}

func (f PropagationFixture) FaultHits(t *testing.T, fault KeyFaultControl) []keyObservation {
	t.Helper()
	var hits []keyObservation
	for _, event := range f.Observations(t, "go") {
		if (fault.Role == "*" || event.Role == fault.Role) && event.EZID == fault.EZID && event.CollectionID == fault.CollectionID &&
			event.Operation == fault.Operation && event.Outcome == "unavailable" {
			if fault.Caller != "" {
				found := false
				for _, frame := range event.Stack {
					found = found || strings.Contains(frame, fault.Caller)
				}
				if !found {
					continue
				}
			}
			hits = append(hits, event)
		}
	}
	return hits
}

func (f PropagationFixture) WaitForRetry(t *testing.T, fault KeyFaultControl, assertBlocked func()) {
	t.Helper()
	require.Eventually(t, func() bool {
		assertBlocked()
		return len(f.FaultHits(t, fault)) >= 3
	}, 90*time.Second, 250*time.Millisecond, "writer key fault did not cause repeated attempts: %+v", fault)
	assertBlocked()
	hits := f.FaultHits(t, fault)
	t.Logf("stage=writer-key-blocked role=%s ez=%d collection=%d caller=%s attempts=%d pid=%d node=%d",
		fault.Role, fault.EZID, fault.CollectionID, fault.Caller, len(hits), hits[0].PID, hits[0].NodeID)
}

func (f PropagationFixture) AssertRegistration(t *testing.T, nodeID, ezID, collectionID int64) {
	t.Helper()
	f.AssertNativeCipherOperation(t, nodeID, ezID, collectionID, "register")
}

func (f PropagationFixture) AssertNativeCipherOperation(t *testing.T, nodeID, ezID, collectionID int64, operation string) {
	t.Helper()
	var goPID int
	for _, event := range f.Observations(t, "go") {
		if event.NodeID == nodeID && event.Role == "datanode" && event.EZID == ezID && event.Operation == "register" {
			goPID = event.PID
		}
	}
	require.Positive(t, goPID, "cold DataNode did not receive EZ %d", ezID)
	var cppPID int
	for _, event := range f.Observations(t, "cpp") {
		if event.NodeID == nodeID && event.EZID == ezID && event.CollectionID == collectionID && event.Operation == operation {
			cppPID = event.PID
		}
	}
	require.Equal(t, goPID, cppPID, "C++ %s must run in the executing DataNode process", operation)
	t.Logf("operation=%s node=%d pid=%d ez=%d collection=%d", operation, nodeID, cppPID, ezID, collectionID)
}

func (f PropagationFixture) AssertCppCipherOperation(t *testing.T, nodeID, ezID, collectionID int64, operation string) {
	t.Helper()
	var cppPID int
	for _, event := range f.Observations(t, "cpp") {
		if event.NodeID == nodeID && event.EZID == ezID && event.CollectionID == collectionID && event.Operation == operation {
			cppPID = event.PID
		}
	}
	require.Positive(t, cppPID, "C++ %s did not run on DataNode %d for EZ %d collection %d", operation, nodeID, ezID, collectionID)
	t.Logf("operation=%s node=%d pid=%d ez=%d collection=%d", operation, nodeID, cppPID, ezID, collectionID)
}

func (f PropagationFixture) AssertNotRegistered(t *testing.T, nodeID, ezID int64) {
	t.Helper()
	for _, event := range f.Observations(t, "go") {
		require.False(t, event.NodeID == nodeID && event.EZID == ezID && event.Operation == "register",
			"cold DataNode received the blocked task's EZ")
	}
}

func (s *RawDataSuite) PropagationDatabase(ctx context.Context, owner *testing.T, encrypted bool) (string, int64) {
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
	owner.Cleanup(func() {
		status, err := s.Cluster.MilvusClient.DropDatabase(context.Background(), &milvuspb.DropDatabaseRequest{DbName: name})
		s.NoError(merr.CheckRPCCall(status, err))
	})
	info, err := s.Cluster.MilvusClient.DescribeDatabase(ctx, &milvuspb.DescribeDatabaseRequest{DbName: name})
	s.Require().NoError(merr.CheckRPCCall(info, err))
	if encrypted {
		return name, info.GetDbID()
	}
	s.Require().Empty(PropertyValue(info.GetProperties(), common.EncryptionEzIDKey))
	return name, 0
}

func (s *RawDataSuite) ColdDataNode(f PropagationFixture) int64 {
	s.StopDataNodes()
	return s.StartColdDataNode(f)
}

func (s *RawDataSuite) StopDataNodes() {
	for _, node := range s.Cluster.GetAllDataNodes() {
		s.Require().NoError(node.Stop())
	}
}

func (s *RawDataSuite) StartColdDataNode(f PropagationFixture) int64 {
	nodeID := s.Cluster.AddDataNode().GetNodeID()
	for _, event := range f.Observations(s.T(), "go") {
		s.Require().False(event.NodeID == nodeID && event.EZID == s.EZID && event.Operation == "register",
			"new DataNode was warmed before the target task")
	}
	s.T().Logf("stage=cold-datanode node=%d ez=%d", nodeID, s.EZID)
	return nodeID
}

// Enumerate storage itself, including objects not published in task metadata.
// Hash existing bytes as well: a failed writer must not overwrite source data.
func (s *RawDataSuite) ObjectSnapshot(ctx context.Context, relativePrefixes ...string) map[string][sha256.Size]byte {
	objects := make(map[string][sha256.Size]byte)
	for _, prefix := range relativePrefixes {
		err := s.Cluster.ChunkManager.WalkWithPrefix(ctx, path.Join(s.Cluster.RootPath(), prefix)+"/", true,
			func(object *storage.ChunkObjectInfo) bool {
				data, err := s.Cluster.ChunkManager.Read(ctx, object.FilePath)
				s.Require().NoError(err)
				objects[object.FilePath] = sha256.Sum256(data)
				return true
			})
		s.Require().NoError(err)
	}
	return objects
}

func (s *RawDataSuite) ConfigurePropagationCompaction() {
	s.enableCompaction = true
	s.WithMilvusConfig("dataCoord.compaction.enableAutoCompaction", "false")
	// This setting is forbidden from runtime updates. Pause compaction after
	// startup instead, once the real trigger loops have been initialized.
	s.WithMilvusConfig("dataCoord.sortCompaction.enable", "true")
	s.WithMilvusConfig("dataCoord.segmentPKReadyPolicy", "sorted")
	s.WithMilvusConfig("dataCoord.compaction.mix.triggerInterval", "1")
	s.WithMilvusConfig("dataCoord.compaction.bumpSchemaVersion.triggerInterval", "1")
	s.WithMilvusConfig("dataCoord.compaction.bumpSchemaVersion.enabled", "false")
	s.WithMilvusConfig("dataCoord.taskCheckInterval", "1")
	s.WithMilvusConfig("indexCoord.scheduler.interval", "100")
	s.WithMilvusConfig("dataCoord.statsTaskPendingLimit", "-1")
	s.WithMilvusConfig("common.enabledJSONShredding", "false")
}

func (s *RawDataSuite) PropagationSegments(ctx context.Context, collection string) []*datapb.SegmentInfo {
	all, err := s.Cluster.ShowSegmentsWithDB(s.DBName, collection)
	s.Require().NoError(err)
	var live []*datapb.SegmentInfo
	for _, segment := range all {
		if segment.GetState() == commonpb.SegmentState_Flushed && segment.GetNumOfRows() > 0 && !segment.GetIsInvisible() {
			live = append(live, segment)
		}
	}
	return live
}

// Sort preparation is observed through authoritative segment metadata. Small
// fixtures cannot satisfy the automatic merge fill-rate gate.
func (s *RawDataSuite) SortPropagationInputs(ctx context.Context, collection string, count int) []*datapb.SegmentInfo {
	revert := s.Cluster.MustModifyMilvusConfig(map[string]string{
		"dataCoord.enableCompaction": "true", "dataCoord.compaction.enableAutoCompaction": "true",
	})
	defer revert()
	var segments []*datapb.SegmentInfo
	s.Require().Eventually(func() bool {
		segments = s.PropagationSegments(ctx, collection)
		if len(segments) != count {
			return false
		}
		for _, segment := range segments {
			if !segment.GetIsSorted() {
				return false
			}
		}
		return true
	}, 2*time.Minute, 100*time.Millisecond)
	return segments
}

func (s *RawDataSuite) InspectPropagationRaw(ctx context.Context, segments []*datapb.SegmentInfo, collectionID int64) {
	s.Require().NotEmpty(segments)
	if segments[0].GetStorageVersion() == 3 {
		s.InspectRawDataV3(ctx, segments, collectionID, "")
	} else {
		s.InspectRawObjects(ctx, segments, collectionID)
	}
}

func (s *RawDataSuite) ReloadPropagation(ctx context.Context, description *milvuspb.DescribeCollectionResponse, segments []*datapb.SegmentInfo) {
	collection := description.GetCollectionName()
	s.WaitForIndexBuiltWithDB(ctx, s.DBName, collection, "float_vector")
	status, err := s.Cluster.MilvusClient.ReleaseCollection(ctx, &milvuspb.ReleaseCollectionRequest{DbName: s.DBName, CollectionName: collection})
	s.Require().NoError(merr.CheckRPCCall(status, err))
	s.CheckCollectionCacheReleased(description.GetCollectionID())
	status, err = s.Cluster.MilvusClient.LoadCollection(ctx, &milvuspb.LoadCollectionRequest{DbName: s.DBName, CollectionName: collection})
	s.Require().NoError(merr.CheckRPCCall(status, err))
	s.WaitForLoadWithDB(ctx, s.DBName, collection)
	s.AssertRawLoadedSegments(ctx, description.GetCollectionID(), segments)
	if segments[0].GetStorageVersion() == 3 {
		expected := s.manifestIdentity(segments)
		s.Require().Eventually(func() bool {
			return s.parquetReadSnapshot(ctx, description.GetCollectionID()).matches(expected, s.manifestIdentity(s.currentParquetSegments(ctx, description.GetCollectionID())))
		}, time.Minute, 200*time.Millisecond)
	}
}

func (s *RawDataSuite) AssertPropagationQuery(ctx context.Context, collection, expr string, expected []int64) {
	response, err := s.Cluster.MilvusClient.Query(ctx, &milvuspb.QueryRequest{
		DbName: s.DBName, CollectionName: collection, Expr: expr, OutputFields: []string{FixturePrimaryKey}, ConsistencyLevel: commonpb.ConsistencyLevel_Strong,
	})
	s.Require().NoError(merr.CheckRPCCall(response, err))
	s.Require().Len(response.GetFieldsData(), 1)
	actual := response.GetFieldsData()[0].GetScalars().GetLongData().GetData()
	s.Require().ElementsMatch(expected, actual)
}

func ReadPropagationRecords[T proto.Message](ctx context.Context, s *RawDataSuite, prefix string, newRecord func() T) []T {
	response, err := s.Cluster.EtcdCli.Get(ctx, path.Join(s.Cluster.RootPath(), "meta", prefix)+"/", clientv3.WithPrefix())
	s.Require().NoError(err)
	records := make([]T, 0, len(response.Kvs))
	for _, item := range response.Kvs {
		record := newRecord()
		s.Require().NoError(proto.Unmarshal(item.Value, record))
		records = append(records, record)
	}
	return records
}

func (s *RawDataSuite) propagationStatsTasks(ctx context.Context, collectionID int64, kind indexpb.StatsSubJob) map[int64]*indexpb.StatsTask {
	tasks := make(map[int64]*indexpb.StatsTask)
	for _, task := range ReadPropagationRecords(ctx, s, "datacoord-meta/stats-task", func() *indexpb.StatsTask { return &indexpb.StatsTask{} }) {
		if task.GetCollectionID() == collectionID && task.GetSubJobType() == kind {
			tasks[task.GetTaskID()] = task
		}
	}
	return tasks
}

func (s *RawDataSuite) RunPropagationStats(ctx context.Context, fixture PropagationFixture, collectionID, nodeID int64, kind indexpb.StatsSubJob, failKey bool) map[int64]*indexpb.StatsTask {
	prefixes := []string{fmt.Sprintf("insert_log/%d", collectionID), "text_log", "json_stats"}
	before := s.ObjectSnapshot(ctx, prefixes...)
	s.Require().NotEmpty(before, "snapshot must include the existing raw input objects")
	fault := KeyFaultControl{Role: "mixcoord", EZID: s.EZID, CollectionID: collectionID, Operation: "unsafe", Caller: "(*StatsTask).prepareJobRequest"}
	if failKey {
		fixture.SetFault(s.T(), fault)
	}
	configuration := map[string]string{"dataCoord.statsTaskPendingLimit": "100"}
	if kind == indexpb.StatsSubJob_JsonKeyIndexJob {
		configuration["common.enabledJSONShredding"] = "true"
	}
	revert := s.Cluster.MustModifyMilvusConfig(configuration)
	s.T().Cleanup(revert)
	var blocked map[int64]*indexpb.StatsTask
	if failKey {
		fixture.WaitForRetry(s.T(), fault, func() {
			s.Require().True(maps.Equal(before, s.ObjectSnapshot(ctx, prefixes...)))
			blocked = s.propagationStatsTasks(ctx, collectionID, kind)
			for _, task := range blocked {
				s.Require().NotEqual(indexpb.JobState_JobStateFinished, task.GetState())
			}
			fixture.AssertNotRegistered(s.T(), nodeID, s.EZID)
		})
		s.Require().NotEmpty(blocked)
		fixture.Restore(s.T())
	}
	var finished map[int64]*indexpb.StatsTask
	s.Require().Eventually(func() bool {
		finished = s.propagationStatsTasks(ctx, collectionID, kind)
		if len(finished) == 0 {
			return false
		}
		for _, task := range finished {
			s.Require().NotEqual(indexpb.JobState_JobStateFailed, task.GetState(), task.GetFailReason())
			if task.GetState() != indexpb.JobState_JobStateFinished {
				return false
			}
		}
		return true
	}, 2*time.Minute, 100*time.Millisecond)
	for id, task := range finished {
		if blocked != nil {
			s.Require().Contains(blocked, id)
		}
		s.Require().True(task.GetNodeID() <= 0 || task.GetNodeID() == nodeID)
		s.T().Logf("stage=stats kind=%s task=%d segment=%d node=%d version=%d", kind, id, task.GetSegmentID(), nodeID, task.GetVersion())
	}
	fixture.AssertRegistration(s.T(), nodeID, s.EZID, collectionID)
	return finished
}

func (s *RawDataSuite) InspectPropagationParquet(ctx context.Context, object string, collectionID, ezID int64) {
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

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

package cmek

import (
	"context"
	"fmt"
	"path"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/importutilv2"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/snapshotio"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
	"github.com/milvus-io/milvus/tests/integration/cmek/inspector"
)

type snapshotImportSource struct {
	db, uri, ezk       string
	collectionID, ezID int64
	textFieldID        int64
	expected           map[int64]ConsumerRow
}

func TestSnapshotImportV3(t *testing.T) {
	runSnapshotImportV3(t, false)
}

// Cover the same source and target combinations with actual LOB references.
// The VarChar baseline does not pass through the TEXT decoder.
func TestCMEKTextSnapshotV3(t *testing.T) {
	runSnapshotImportV3(t, true)
}

func runSnapshotImportV3(t *testing.T, text bool) {
	s := &RawDataSuite{}
	s.SetT(t)
	fixture := PropagationFixture{Dir: t.TempDir()}
	s.WithMilvusConfig("MILVUS_CMEK_FIXTURE_CONTROL", fixture.Dir)
	s.WithMilvusConfig("dataCoord.import.checkIntervalHigh", "1")
	s.WithMilvusConfig("dataCoord.import.scheduleInterval", "0.1")
	t.Cleanup(func() {
		if s.Cluster != nil {
			s.TearDownSuite()
		}
	})
	if text {
		s.WithMilvusConfig("dataNode.text.inlineThreshold", strconv.Itoa(textInlineThreshold))
	}
	s.SetupRawData(3)
	ctx := s.Cluster.GetContext()
	plain := s.exportImportSource(ctx, false, text)
	cmek := s.exportImportSource(ctx, true, text)

	// Each subtest owns its target. Only same_db reuses the encrypted
	// source DB created by SetupRawData, always with a fresh collection.
	useTarget := func(t *testing.T, encrypted, sameDB bool) {
		prevDB, prevEZ := s.DBName, s.EZID
		parent := s.T()
		s.SetT(t)
		t.Cleanup(func() {
			s.DBName, s.EZID = prevDB, prevEZ
			s.SetT(parent)
		})
		if sameDB {
			s.DBName, s.EZID = cmek.db, cmek.ezID
		} else {
			s.DBName, s.EZID = s.PropagationDatabase(ctx, t, encrypted)
		}
	}

	for _, tc := range []struct {
		name              string
		source            snapshotImportSource
		encrypted, sameDB bool
	}{
		{"source=plain/target=plain", plain, false, false},
		{"source=plain/target=cmek", plain, true, false},
		{"source=cmek/target=plain", cmek, false, false},
		{"source=cmek/target=cmek/same_db", cmek, true, true},
		{"source=cmek/target=cmek/cross_db", cmek, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			useTarget(t, tc.encrypted, tc.sameDB)
			if tc.source.ezID != 0 && !tc.sameDB {
				s.Require().NotEqual(tc.source.ezID, s.EZID)
			}
			s.importSnapshotAndVerify(ctx, fixture, tc.source)
		})
	}

	t.Run("negative/import_invalid_ezk", func(t *testing.T) {
		for _, tc := range []struct{ name, reason string }{
			{"missing", "requires ezk"},
			{"malformed", "invalid ezk"},
			{"wrong_zone", "belongs to encryption zone"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				useTarget(t, tc.name == "wrong_zone", false)
				target := s.PrepareRawDataCollection(ctx, v3ConsumerCampaign("invalid_ezk", text))
				var ezk string
				switch tc.name {
				case "malformed":
					ezk = "invalid-base64!"
				case "wrong_zone":
					s.Require().NotEqual(cmek.ezID, s.EZID)
					ezk = s.backupSnapshotEZK(ctx)
				}
				resp, err := s.Cluster.ProxyClient.ImportV2(ctx, snapshotImportRequest(s.DBName, target.GetCollectionName(), cmek.uri, ezk))
				s.Require().NoError(err)
				s.Require().ErrorIs(merr.Error(resp.GetStatus()), merr.ErrImportFailed)
				s.Require().Contains(resp.GetStatus().GetReason(), tc.reason)
				s.Require().Empty(resp.GetJobID())
			})
		}
	})

	t.Run("negative/restore_external_snapshot", func(t *testing.T) {
		for _, name := range []string{"same_db", "cross_db"} {
			t.Run(name, func(t *testing.T) {
				useTarget(t, true, name == "same_db")
				target := "rejected_" + funcutil.GenRandomStr()
				resp, err := s.Cluster.MilvusClient.RestoreExternalSnapshot(ctx, &milvuspb.RestoreExternalSnapshotRequest{
					DbName: s.DBName, TargetCollectionName: target, SnapshotMetadataUri: cmek.uri,
				})
				s.Require().NoError(err)
				s.assertSnapshotRestoreRejected(ctx, target, resp.GetStatus(), resp.GetJobId())
			})
		}
	})
}

func (s *RawDataSuite) assertSnapshotRestoreRejected(ctx context.Context, target string, status *commonpb.Status, jobID int64) {
	s.T().Helper()
	s.Require().ErrorIs(merr.Error(status), merr.ErrOperationNotSupported)
	s.Require().Contains(status.GetReason(), "source_type=snapshot")
	s.Require().Zero(jobID)
	has, err := s.Cluster.MilvusClient.HasCollection(ctx, &milvuspb.HasCollectionRequest{DbName: s.DBName, CollectionName: target})
	s.Require().NoError(merr.CheckRPCCall(has, err))
	s.Require().False(has.GetValue())
}

func (s *RawDataSuite) backupSnapshotEZK(ctx context.Context) string {
	backup, err := s.Cluster.MixCoordClient.BackupEzk(ctx, &internalpb.BackupEzkRequest{DbName: s.DBName})
	s.Require().NoError(merr.CheckRPCCall(backup, err))
	s.Require().NotEmpty(backup.GetEzk())
	return backup.GetEzk()
}

func (s *RawDataSuite) exportImportSource(ctx context.Context, encrypted, text bool) snapshotImportSource {
	originalDB, originalEZ := s.DBName, s.EZID
	defer func() { s.DBName, s.EZID = originalDB, originalEZ }()
	if !encrypted {
		s.DBName, s.EZID = s.PropagationDatabase(ctx, s.T(), false)
	}
	client := s.Cluster.MilvusClient
	source := s.PrepareRawDataCollection(ctx, v3ConsumerCampaign("snapshot_source", text))
	collection := source.GetCollectionName()
	fields, expected := v3ConsumerBatch(128, text)
	s.InsertRawDataBatch(ctx, source, fields, len(expected))
	s.FlushConsumerCollection(ctx, source)
	deleted, err := client.Delete(ctx, &milvuspb.DeleteRequest{
		DbName: s.DBName, CollectionName: collection, Expr: FixturePrimaryKey + " in [3, 117]",
	})
	s.Require().NoError(merr.CheckRPCCall(deleted, err))
	s.Require().Equal(int64(2), deleted.GetDeleteCnt())
	delete(expected, 3)
	delete(expected, 117)
	// AckSyncUp completes L0 before returning and can report a zero flush timestamp.
	flush, err := client.Flush(ctx, &milvuspb.FlushRequest{DbName: s.DBName, CollectionNames: []string{collection}})
	s.Require().NoError(merr.CheckRPCCall(flush, err))
	s.Require().Contains(flush.GetCollFlushTs(), collection)
	s.WaitForFlush(ctx, flush.GetFlushCollSegIDs()[collection].GetData(), flush.GetCollFlushTs()[collection], s.DBName, collection)

	name := "snap_" + funcutil.GenRandomStr()
	status, err := client.CreateSnapshot(ctx, &milvuspb.CreateSnapshotRequest{
		DbName: s.DBName, CollectionName: collection, Name: name,
	})
	s.Require().NoError(merr.CheckRPCCall(status, err))
	req := &milvuspb.DropSnapshotRequest{DbName: s.DBName, CollectionName: collection, Name: name}
	dropped := false
	drop := func() {
		if dropped {
			return
		}
		// Completed is visible before the export worker releases its pin.
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		err := retry.Handle(ctx, func() (bool, error) {
			err := merr.CheckRPCCall(client.DropSnapshot(ctx, req))
			return errors.Is(err, merr.ErrSnapshotPinned), err
		}, retry.AttemptAlways(), retry.MaxSleepTime(time.Second))
		s.Require().NoError(err)
		dropped = true
	}
	s.T().Cleanup(drop)

	result := snapshotImportSource{db: s.DBName, ezID: s.EZID, collectionID: source.GetCollectionID(), expected: expected}
	if text {
		ids := RequestedFieldIDs(source.GetSchema(), []string{"payload"})
		s.Require().Len(ids, 1)
		result.textFieldID = ids[0]
	}
	if encrypted {
		result.ezk = s.backupSnapshotEZK(ctx)
	}
	bucket := paramtable.Get().MinioCfg.BucketName.GetValue()
	prefix := path.Join(s.Cluster.RootPath(), "export_"+name)
	s.T().Cleanup(func() {
		s.NoError(s.Cluster.ChunkManager.RemoveWithPrefix(context.Background(), prefix+"/"))
	})
	export, err := client.ExportSnapshot(ctx, &milvuspb.ExportSnapshotRequest{
		DbName: s.DBName, CollectionName: collection, Name: name, TargetS3Path: fmt.Sprintf("s3://%s/%s", bucket, prefix),
	})
	s.Require().NoError(merr.CheckRPCCall(export, err))
	s.Require().Positive(export.GetJobId())
	var info *milvuspb.ExportSnapshotInfo
	s.Require().Eventually(func() bool {
		state, rpcErr := client.GetExportSnapshotState(ctx, &milvuspb.GetExportSnapshotStateRequest{JobId: export.GetJobId()})
		err = merr.CheckRPCCall(state, rpcErr)
		info = state.GetInfo()
		return err != nil || info.GetState() == milvuspb.ExportSnapshotState_ExportSnapshotFailed ||
			info.GetState() == milvuspb.ExportSnapshotState_ExportSnapshotCompleted
	}, 2*time.Minute, 200*time.Millisecond, "export job %d", export.GetJobId())
	s.Require().NoError(err)
	s.Require().Equal(milvuspb.ExportSnapshotState_ExportSnapshotCompleted, info.GetState(), info.GetReason())
	result.uri = info.GetSnapshotMetadataUri()
	gotBucket, key, _, err := snapshotstorage.ParseForeignURI(result.uri)
	s.Require().NoError(err)
	s.Require().Equal(bucket, gotBucket)
	s.Require().True(strings.HasPrefix(key, prefix+"/"), "unexpected exported metadata location %s", key)
	s.checkSnapshotBundle(ctx, result, prefix)
	if encrypted {
		// Exercise the named snapshot before dropping it. The same export
		// must still import successfully into this database.
		s.Run("negative/restore_snapshot/same_db", func() {
			target := "rejected_" + funcutil.GenRandomStr()
			resp, err := client.RestoreSnapshot(ctx, &milvuspb.RestoreSnapshotRequest{
				DbName: s.DBName, CollectionName: collection, Name: name,
				TargetDbName: s.DBName, TargetCollectionName: target,
			})
			s.Require().NoError(err)
			s.assertSnapshotRestoreRejected(ctx, target, resp.GetStatus(), resp.GetJobId())
		})
	}
	drop()
	return result
}

// Check the exported objects before import. A successful query alone would
// also pass if compaction had folded away the deletes before snapshot capture.
func (s *RawDataSuite) checkSnapshotBundle(ctx context.Context, source snapshotImportSource, prefix string) {
	cm := s.Cluster.ChunkManager
	snap, err := snapshotstorage.NewSnapshotReader(cm).ReadSnapshot(ctx, source.uri, true)
	s.Require().NoError(err)
	s.Require().Equal(datapb.SnapshotLayout_SnapshotLayoutSelfContained, snap.Layout)
	s.Require().Equal(source.collectionID, snap.SnapshotInfo.GetCollectionId())
	s.Require().NoError(snapshotstorage.ValidateExternalSnapshotDataFiles(ctx, source.uri, snap))

	objectKey := func(ref string) string {
		key := snapshotstorage.NormalizeSnapshotObjectPath(ref)
		s.Require().True(strings.HasPrefix(key, prefix+"/"), "reference outside export %s: %s", prefix, ref)
		return key
	}
	for _, manifest := range snap.ManifestPaths {
		objectKey(manifest)
	}
	var data, deletes []*datapb.SegmentDescription
	var lobRows int64
	for _, segment := range snap.Segments {
		isL0 := segment.GetSegmentLevel() == datapb.SegmentLevel_L0
		if !isL0 {
			s.Require().EqualValues(storage.StorageV3, segment.GetStorageVersion())
			s.Require().Positive(segment.GetNumOfRows())
			data = append(data, segment)
		}
		var deltaPaths []string
		if segment.GetStorageVersion() == storage.StorageV3 {
			locator, err := inspector.ParseManifestLocatorV3(segment.GetManifestPath())
			s.Require().NoError(err)
			locator.BasePath = objectKey(locator.BasePath)
			raw, err := cm.Read(ctx, locator.ObjectPath())
			s.Require().NoError(err)
			files, err := snapshotio.DecodeManifest(raw, locator.BasePath)
			s.Require().NoError(err)
			if !isL0 {
				s.Require().NotEmpty(files.ColumnFiles)
				if source.textFieldID != 0 {
					for _, lob := range files.LobFiles {
						objectKey(lob.Path)
					}
					inventory := s.inspectV3Files(ctx, raw, locator.BasePath, "parquet", source.collectionID, source.textFieldID)
					lobRows += inventory.LOBRows()
				}
			}
			for _, file := range files.ColumnFiles {
				objectKey(file)
			}
			if files.DeltaNumRows > 0 {
				deltaPaths = files.DeltaFiles
			}
		} else {
			for _, field := range segment.GetDeltalogs() {
				for _, log := range field.GetBinlogs() {
					if log.GetEntriesNum() > 0 {
						deltaPaths = append(deltaPaths, log.GetLogPath())
					}
				}
			}
		}
		for _, file := range deltaPaths {
			size, err := cm.Size(ctx, objectKey(file))
			s.Require().NoError(err)
			s.Require().Positive(size)
		}
		if isL0 && len(deltaPaths) != 0 {
			deletes = append(deletes, segment)
		}
	}
	if source.textFieldID != 0 {
		// A self-contained export retains LOBs for the two rows masked by L0 deletes.
		s.Require().Equal(int64(64), lobRows)
	}
	s.Require().NotEmpty(data)
	for _, segment := range data {
		s.Require().NotEmpty(segment.GetChannelName())
		for _, delta := range deletes {
			if delta.GetChannelName() == segment.GetChannelName() &&
				(delta.GetPartitionId() == common.AllPartitionsID || delta.GetPartitionId() == segment.GetPartitionId()) {
				s.T().Logf("export collection=%d data=%d L0=%d", source.collectionID, segment.GetSegmentId(), delta.GetSegmentId())
				return
			}
		}
	}
	s.T().Fatal("export has no non-empty L0 matching a data segment's source channel and partition")
}

func snapshotImportRequest(db, collection, uri, ezk string) *internalpb.ImportRequest {
	options := []*commonpb.KeyValuePair{
		{Key: importutilv2.BackupFlag, Value: "true"},
		{Key: importutilv2.SourceType, Value: importutilv2.SourceTypeSnapshot},
	}
	if ezk != "" {
		options = append(options, &commonpb.KeyValuePair{Key: importutilv2.EZK, Value: ezk})
	}
	return &internalpb.ImportRequest{
		DbName: db, CollectionName: collection, Options: options,
		Files: []*internalpb.ImportFile{{Paths: []string{uri}}},
	}
}

func (s *RawDataSuite) importSnapshotAndVerify(ctx context.Context, fixture PropagationFixture, source snapshotImportSource) {
	target := s.PrepareRawDataCollection(ctx, v3ConsumerCampaign("snapshot_target", source.textFieldID != 0))
	collection, id := target.GetCollectionName(), target.GetCollectionID()
	s.Require().NotEqual(source.collectionID, id)
	nodeID := s.ColdDataNode(fixture)
	ezk := source.ezk
	if source.ezID == 0 && s.EZID != 0 {
		ezk = "redundant-invalid-ezk!"
	}
	resp, err := s.Cluster.ProxyClient.ImportV2(ctx, snapshotImportRequest(s.DBName, collection, source.uri, ezk))
	s.Require().NoError(merr.CheckRPCCall(resp, err))
	s.Require().NotEmpty(resp.GetJobID())
	if source.ezID == 0 && ezk != "" {
		// Verify removal before persistence, even if a worker could simply
		// ignore an unnecessary credential when reading plaintext.
		jobs := ReadPropagationRecords(ctx, s, "datacoord-meta/import-job", func() *datapb.ImportJob { return &datapb.ImportJob{} })
		found := false
		for _, job := range jobs {
			if strconv.FormatInt(job.GetJobID(), 10) == resp.GetJobID() {
				found = true
				for _, option := range job.GetOptions() {
					s.Require().NotEqual(importutilv2.EZK, option.GetKey())
				}
			}
		}
		s.Require().True(found, "missing persisted import job %s", resp.GetJobID())
	}
	var progress *internalpb.GetImportProgressResponse
	s.Require().Eventually(func() bool {
		var rpcErr error
		progress, rpcErr = s.Cluster.ProxyClient.GetImportProgress(ctx, &internalpb.GetImportProgressRequest{
			DbName: s.DBName, JobID: resp.GetJobID(),
		})
		err = merr.CheckRPCCall(progress, rpcErr)
		return err != nil || progress.GetState() == internalpb.ImportJobState_Failed || progress.GetState() == internalpb.ImportJobState_Completed
	}, 2*time.Minute, 200*time.Millisecond, "import job %s", resp.GetJobID())
	s.Require().NoError(err)
	s.Require().Equal(internalpb.ImportJobState_Completed, progress.GetState(), progress.GetReason())

	if source.ezID != 0 {
		fixture.AssertCppCipherOperation(s.T(), nodeID, source.ezID, source.collectionID, "read_keyset")
		if source.ezID != s.EZID {
			fixture.AssertNotRegistered(s.T(), nodeID, source.ezID)
			for _, event := range fixture.Observations(s.T(), "cpp") {
				s.Require().False(event.NodeID == nodeID && event.EZID == source.ezID && event.Operation == "register",
					"source EZ %d entered the ordinary C++ registry on DataNode %d", source.ezID, nodeID)
			}
		}
	}
	if s.EZID != 0 {
		fixture.AssertNativeCipherOperation(s.T(), nodeID, s.EZID, id, "write_keyset")
	}
	segments := s.PropagationSegments(ctx, collection)
	var rows int64
	for _, segment := range segments {
		rows += segment.GetNumOfRows()
	}
	s.Require().Equal(int64(len(source.expected)), rows)
	var textFieldID int64
	if source.textFieldID != 0 {
		ids := RequestedFieldIDs(target.GetSchema(), []string{"payload"})
		s.Require().Len(ids, 1)
		textFieldID = ids[0]
	}
	s.inspectPropagationV3(ctx, segments, id, textFieldID)
	s.verifySnapshotReload(ctx, collection, source.expected)
}

func (s *RawDataSuite) inspectPropagationV3(ctx context.Context, segments []*datapb.SegmentInfo, collectionID, textFieldID int64) {
	references, err := inspector.LocateManifestsV3(segments, collectionID)
	s.Require().NoError(err)
	s.Require().NotEmpty(references)
	var lobRows int64
	for _, ref := range references {
		raw, err := s.Cluster.ChunkManager.Read(ctx, ref.Locator.ObjectPath())
		s.Require().NoError(err)
		files := s.inspectV3Files(ctx, raw, ref.Locator.BasePath, "parquet", collectionID, textFieldID)
		lobRows += files.LOBRows()
	}
	if textFieldID != 0 {
		// Import rewrites the surviving rows. Both deleted IDs (3 and 117) were external.
		s.Require().Equal(int64(62), lobRows)
	}
}

func (s *RawDataSuite) verifySnapshotReload(ctx context.Context, collection string, expected map[int64]ConsumerRow) {
	client := s.Cluster.MilvusClient
	s.WaitForIndexBuiltWithDB(ctx, s.DBName, collection, "float_vector")
	loadAndCheck := func() {
		status, err := client.LoadCollection(ctx, &milvuspb.LoadCollectionRequest{DbName: s.DBName, CollectionName: collection})
		s.Require().NoError(merr.CheckRPCCall(status, err))
		s.WaitForLoadWithDB(ctx, s.DBName, collection)
		s.AssertConsumerRows(ctx, collection, expected)
	}
	loadAndCheck()
	status, err := client.ReleaseCollection(ctx, &milvuspb.ReleaseCollectionRequest{DbName: s.DBName, CollectionName: collection})
	s.Require().NoError(merr.CheckRPCCall(status, err))
	s.Require().Eventually(func() bool {
		state, err := client.GetLoadState(ctx, &milvuspb.GetLoadStateRequest{DbName: s.DBName, CollectionName: collection})
		return merr.CheckRPCCall(state, err) == nil && state.GetState() == commonpb.LoadState_LoadStateNotLoad
	}, time.Minute, 200*time.Millisecond, "collection %s was not released", collection)
	loadAndCheck()
}

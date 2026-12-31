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

package levelzero

import (
	"context"
	"fmt"
	"path"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/tests/integration"
	"github.com/milvus-io/milvus/tests/integration/cluster"
)

const rolloutDim = 8

// Each cluster has a separate WAL, catalog and object prefix. Only the
// exported snapshot bundle is shared. The destination never enables writes.
func rolloutCluster(t *testing.T, ctx context.Context, destination bool) *cluster.MiniClusterV3 {
	t.Helper()
	env := map[string]string{
		"PROXY_PORT":                                     strconv.Itoa(funcutil.GetAvailablePort()),
		"PROXY_INTERNALPORT":                             strconv.Itoa(funcutil.GetAvailablePort()),
		"ROOTCOORD_PORT":                                 strconv.Itoa(funcutil.GetAvailablePort()),
		"COMMON_STORAGE_USELOONFFI":                      "true",
		"DATACOORD_SORTCOMPACTION_ENABLE":                "false",
		"DATACOORD_COMPACTION_LEVELZERO_TRIGGERINTERVAL": "1",
		"DATACOORD_COMPACTION_LEVELZERO_FORCETRIGGER_DELTALOGMINNUM":        "1",
		"DATACOORD_COMPACTION_MIX_TRIGGERINTERVAL":                          "3600",
		"DATACOORD_COMPACTION_SINGLE_RATIO_THRESHOLD":                       "1.0",
		"COMMON_SESSION_TTL":                                                "10",
		"STREAMING_WALBALANCER_BALANCEPOLICY_MINREBALANCEINTERVALTHRESHOLD": "1ms",
	}
	opts := []cluster.MiniClusterV3Option{cluster.WithMetricsPorts(), cluster.WithExtraEnv(env)}
	if destination {
		env["COMMON_STORAGE_ENABLEPACKEDL0DELTALOG"] = "false"
		env["DATACOORD_COMPACTION_ENABLEAUTOCOMPACTION"] = "false"
		opts = append(opts, cluster.WithQueryAndStreamingOnProxy())
	} else {
		// Force-merge requires a target at least as large as segment.maxSize
		// and a ready PK index on unsorted streaming segments.
		env["DATACOORD_SEGMENT_MAXSIZE"] = "1"
		env["DATACOORD_SEGMENTPKREADYPOLICY"] = "either"
	}
	c := cluster.NewMiniClusterV3(ctx, opts...)
	t.Cleanup(c.Stop)
	return c
}

func flushRollout(t *testing.T, ctx context.Context, c *cluster.MiniClusterV3, name string) {
	t.Helper()
	res, err := c.MilvusClient.Flush(ctx, &milvuspb.FlushRequest{CollectionNames: []string{name}})
	require.NoError(t, merr.CheckRPCCall(res, err))
	req := &milvuspb.GetFlushStateRequest{CollectionName: name, SegmentIDs: res.GetFlushCollSegIDs()[name].GetData(), FlushTs: res.GetCollFlushTs()[name]}
	require.Eventually(t, func() bool {
		result, err := c.MilvusClient.GetFlushState(ctx, req)
		return merr.CheckRPCCall(result, err) == nil && result.GetFlushed()
	}, time.Minute, 200*time.Millisecond)
}

func checkRolloutFiles(t *testing.T, ctx context.Context, c *cluster.MiniClusterV3, name string, legacy, packed int64) {
	t.Helper()
	segments, err := c.ShowSegments(name)
	require.NoError(t, err)
	var oldRows, newRows int64
	for _, segment := range segments {
		if segment.GetLevel() != datapb.SegmentLevel_L0 || segment.GetState() != commonpb.SegmentState_Flushed {
			continue
		}
		require.Empty(t, segment.GetManifestPath())
		for _, field := range segment.GetDeltalogs() {
			require.Empty(t, field.GetFormat())
			for _, file := range field.GetBinlogs() {
				key := metautil.BuildDeltaLogPath(c.RootPath(), segment.CollectionID, segment.PartitionID, segment.ID, file.LogID)
				header, err := c.ChunkManager.ReadAt(ctx, key, 0, 4)
				require.NoError(t, err)
				if string(header) == "PAR1" {
					newRows += file.EntriesNum
				} else {
					require.Equal(t, uint32(storage.MagicNumber), common.Endian.Uint32(header))
					oldRows += file.EntriesNum
				}
			}
		}
	}
	require.Equal(t, legacy, oldRows)
	require.Equal(t, packed, newRows)
}

func exportMixedL0(t *testing.T, ctx context.Context, c *cluster.MiniClusterV3, name string) string {
	t.Helper()
	snapshot := "snapshot_" + funcutil.GenRandomStr()
	status, err := c.MilvusClient.CreateSnapshot(ctx, &milvuspb.CreateSnapshotRequest{CollectionName: name, Name: snapshot})
	require.NoError(t, merr.CheckRPCCall(status, err))
	prefix := path.Join(c.RootPath(), "export_"+snapshot)
	bucket := paramtable.Get().MinioCfg.BucketName.GetValue()
	export, err := c.MilvusClient.ExportSnapshot(ctx, &milvuspb.ExportSnapshotRequest{
		CollectionName: name, Name: snapshot, TargetS3Path: fmt.Sprintf("s3://%s/%s", bucket, prefix),
	})
	require.NoError(t, merr.CheckRPCCall(export, err))
	var info *milvuspb.ExportSnapshotInfo
	require.Eventually(t, func() bool {
		state, err := c.MilvusClient.GetExportSnapshotState(ctx, &milvuspb.GetExportSnapshotStateRequest{JobId: export.GetJobId()})
		if merr.CheckRPCCall(state, err) != nil {
			return false
		}
		info = state.GetInfo()
		return info.GetState() == milvuspb.ExportSnapshotState_ExportSnapshotFailed || info.GetState() == milvuspb.ExportSnapshotState_ExportSnapshotCompleted
	}, 3*time.Minute, time.Second)
	require.Equal(t, milvuspb.ExportSnapshotState_ExportSnapshotCompleted, info.GetState(), "%s", info.GetReason())
	uri := info.GetSnapshotMetadataUri()
	bundle, err := snapshotstorage.NewSnapshotReader(c.ChunkManager).ReadSnapshot(ctx, uri, true)
	require.NoError(t, err)
	require.Equal(t, datapb.SnapshotLayout_SnapshotLayoutSelfContained, bundle.Layout)
	require.NoError(t, snapshotstorage.ValidateExternalSnapshotDataFiles(ctx, uri, bundle))
	var legacy, standalone int64
	for _, seg := range bundle.Segments {
		if seg.GetSegmentLevel() != datapb.SegmentLevel_L0 {
			continue
		}
		require.Empty(t, seg.GetManifestPath())
		for _, field := range seg.GetDeltalogs() {
			for _, file := range field.GetBinlogs() {
				header, err := c.ChunkManager.ReadAt(ctx, snapshotstorage.NormalizeSnapshotObjectPath(file.GetLogPath()), 0, 4)
				require.NoError(t, err)
				if string(header) == "PAR1" {
					standalone += file.GetEntriesNum()
				} else {
					require.Equal(t, uint32(storage.MagicNumber), common.Endian.Uint32(header))
					legacy += file.GetEntriesNum()
				}
			}
		}
	}
	require.EqualValues(t, 3, legacy)
	require.EqualValues(t, 2, standalone)
	return uri
}

func assertRolloutRows(t *testing.T, ctx context.Context, c *cluster.MiniClusterV3, name string, original []int64) {
	t.Helper()
	client := c.MilvusClient
	for i := 0; i < 2; i++ {
		status, err := client.LoadCollection(ctx, &milvuspb.LoadCollectionRequest{CollectionName: name})
		require.NoError(t, merr.CheckRPCCall(status, err))
		require.Eventually(t, func() bool {
			progress, err := client.GetLoadingProgress(ctx, &milvuspb.GetLoadingProgressRequest{CollectionName: name})
			return merr.CheckRPCCall(progress, err) == nil && progress.GetProgress() == 100
		}, 2*time.Minute, time.Second)
		for generation, want := range [][]int64{original, {2, 5}} {
			res, err := client.Query(ctx, &milvuspb.QueryRequest{
				CollectionName: name, Expr: fmt.Sprintf("generation == %d", generation),
				OutputFields: []string{integration.Int64Field}, ConsistencyLevel: commonpb.ConsistencyLevel_Strong,
			})
			require.NoError(t, merr.CheckRPCCall(res, err))
			require.ElementsMatch(t, want, res.GetFieldsData()[0].GetScalars().GetLongData().GetData())
		}
		status, err = client.ReleaseCollection(ctx, &milvuspb.ReleaseCollectionRequest{CollectionName: name})
		require.NoError(t, merr.CheckRPCCall(status, err))
	}
}

// This exercises replacement order and gate transitions with the current
// binary. The mixed-version deployment check uses separate release images.
func TestPackedL0SwitchAndExternalRestore(t *testing.T) {
	paramtable.Init()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	src := rolloutCluster(t, ctx, false)
	client := src.MilvusClient
	p := paramtable.Get()
	resume := src.MustModifyMilvusConfig(map[string]string{p.DataCoordCfg.EnableAutoCompaction.Key: "false"})
	name := "L0Roll_" + funcutil.GenRandomStr()
	schema := integration.ConstructSchema(name, rolloutDim, false)
	schema.Fields = append(schema.Fields, &schemapb.FieldSchema{FieldID: 102, Name: "generation", DataType: schemapb.DataType_Int64})
	raw, err := proto.Marshal(schema)
	require.NoError(t, err)
	status, err := client.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{CollectionName: name, Schema: raw, ShardsNum: 1})
	require.NoError(t, merr.CheckRPCCall(status, err))
	status, err = client.CreateIndex(ctx, &milvuspb.CreateIndexRequest{
		CollectionName: name, FieldName: integration.FloatVecField,
		IndexName: "vec", ExtraParams: integration.ConstructIndexParam(rolloutDim, "FLAT", "L2"),
	})
	require.NoError(t, merr.CheckRPCCall(status, err))
	data := func(start int64, count int, gen int64) []*schemapb.FieldData {
		return []*schemapb.FieldData{
			integration.NewInt64FieldDataWithStart(integration.Int64Field, count, start),
			integration.NewFloatVectorFieldData(integration.FloatVecField, count, rolloutDim),
			integration.NewInt64SameFieldData("generation", count, gen),
		}
	}
	ins, err := client.Insert(ctx, &milvuspb.InsertRequest{CollectionName: name, FieldsData: data(1, 8, 0), NumRows: 8})
	require.NoError(t, merr.CheckRPCCall(ins, err))
	flushRollout(t, ctx, src, name)
	erase := func(pk int64) {
		res, err := client.Delete(ctx, &milvuspb.DeleteRequest{CollectionName: name, Expr: fmt.Sprintf("%s in [%d]", integration.Int64Field, pk)})
		require.NoError(t, merr.CheckRPCCall(res, err))
		require.EqualValues(t, 1, res.GetDeleteCnt())
		flushRollout(t, ctx, src, name)
	}
	replace := func(pk int64) {
		res, err := client.Upsert(ctx, &milvuspb.UpsertRequest{CollectionName: name, FieldsData: data(pk, 1, 1), NumRows: 1})
		require.NoError(t, merr.CheckRPCCall(res, err))
		flushRollout(t, ctx, src, name)
	}
	erase(1)
	src.AddDataNode()
	require.NoError(t, src.DefaultDataNode().Stop())
	erase(3)
	src.AddStreamingNode()
	require.NoError(t, src.DefaultStreamingNode().Stop())
	replace(2)
	checkRolloutFiles(t, ctx, src, name, 3, 0)
	stopPacked := src.MustModifyMilvusConfig(map[string]string{p.CommonCfg.EnablePackedL0Deltalog.Key: "true"})
	erase(4)
	replace(5)
	checkRolloutFiles(t, ctx, src, name, 3, 2)
	uri := exportMixedL0(t, ctx, src, name)
	stopPacked()
	erase(6)
	checkRolloutFiles(t, ctx, src, name, 4, 2)

	dst := rolloutCluster(t, ctx, true)
	require.NotEqual(t, src.RootPath(), dst.RootPath())
	const restored = "restored_mixed_l0"
	restore, err := dst.MilvusClient.RestoreExternalSnapshot(ctx, &milvuspb.RestoreExternalSnapshotRequest{
		DbName: "default", TargetCollectionName: restored, SnapshotMetadataUri: uri,
	})
	require.NoError(t, merr.CheckRPCCall(restore, err))
	var job *milvuspb.RestoreSnapshotInfo
	require.Eventually(t, func() bool {
		res, err := dst.MilvusClient.GetRestoreSnapshotState(ctx, &milvuspb.GetRestoreSnapshotStateRequest{JobId: restore.GetJobId()})
		if merr.CheckRPCCall(res, err) != nil {
			return false
		}
		job = res.GetInfo()
		return job.GetState() == milvuspb.RestoreSnapshotState_RestoreSnapshotCompleted || job.GetState() == milvuspb.RestoreSnapshotState_RestoreSnapshotFailed
	}, 3*time.Minute, time.Second)
	require.Equal(t, milvuspb.RestoreSnapshotState_RestoreSnapshotCompleted, job.GetState(), "%s", job.GetReason())
	// Master materializes the overlays during restore. An online source
	// deletion after export cannot affect this copy.
	checkRolloutFiles(t, ctx, dst, restored, 0, 0)
	assertRolloutRows(t, ctx, dst, restored, []int64{6, 7, 8})

	require.NoError(t, src.DefaultMixCoord().Stop())
	resume()
	src.AddMixCoord()
	var collectionID int64
	require.Eventually(t, func() bool {
		segments, err := src.ShowSegments(name)
		if err != nil {
			return false
		}
		var retired int
		for _, seg := range segments {
			collectionID = seg.CollectionID
			if seg.GetLevel() == datapb.SegmentLevel_L0 {
				if !seg.GetCompacted() {
					return false
				}
				retired++
			}
		}
		return retired > 0
	}, 3*time.Minute, time.Second)
	assertRolloutRows(t, ctx, src, name, []int64{7, 8})
	verifyRolloutMerge(t, ctx, src, name, collectionID)
	assertRolloutRows(t, ctx, src, name, []int64{7, 8})
}

// Query results alone cannot establish that the base rows were rewritten.
// Check that every plan completed and the output covers the input segments.
func verifyRolloutMerge(t *testing.T, ctx context.Context, src *cluster.MiniClusterV3, name string, collectionID int64) {
	t.Helper()
	before, err := src.ShowSegments(name)
	require.NoError(t, err)
	var parents []int64
	for _, segment := range before {
		if segment.GetLevel() == datapb.SegmentLevel_L1 && segment.GetState() == commonpb.SegmentState_Flushed && !segment.GetIsInvisible() {
			parents = append(parents, segment.GetID())
		}
	}
	require.GreaterOrEqual(t, len(parents), 2)
	client := src.MilvusClient
	plan, err := client.ManualCompaction(ctx, &milvuspb.ManualCompactionRequest{CollectionID: collectionID, TargetSize: 1})
	require.NoError(t, merr.CheckRPCCall(plan, err))
	require.Positive(t, plan.GetCompactionID())
	require.Positive(t, plan.GetCompactionPlanCount())
	var state *milvuspb.GetCompactionStateResponse
	require.Eventually(t, func() bool {
		state, err = client.GetCompactionState(ctx, &milvuspb.GetCompactionStateRequest{CompactionID: plan.GetCompactionID()})
		return merr.CheckRPCCall(state, err) == nil && state.GetState() == commonpb.CompactionState_Completed
	}, 3*time.Minute, time.Second)
	require.Zero(t, state.GetFailedPlanNo())
	require.Zero(t, state.GetTimeoutPlanNo())
	require.EqualValues(t, plan.GetCompactionPlanCount(), state.GetCompletedPlanNo())
	// The ten physical rows fit into one target. Six old versions must
	// disappear, leaving both new versions and two unaffected rows.
	var output *datapb.SegmentInfo
	require.Eventually(t, func() bool {
		after, err := src.ShowSegments(name)
		if err != nil {
			return false
		}
		for _, segment := range after {
			if segment.GetState() == commonpb.SegmentState_Flushed && !segment.GetIsInvisible() &&
				len(segment.GetCompactionFrom()) == len(parents) {
				output = segment
				return true
			}
		}
		return false
	}, 2*time.Minute, time.Second, "wait for the visible merge output")
	require.ElementsMatch(t, parents, output.GetCompactionFrom())
	require.EqualValues(t, 4, output.GetNumOfRows())
}

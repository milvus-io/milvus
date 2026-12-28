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

package shardsplit

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"path"
	"strconv"
	"testing"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/client/v3/milvusclient"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func splitImportRow(id, version int) object {
	r := row(id, version, false)
	delete(r, "document")
	return r
}

func uploadSplitImport(t *testing.T, c *cluster, rows []object) string {
	t.Helper()
	return uploadSplitImportNamed(t, c, "rows.json", rows)
}

func uploadSplitImportNamed(t *testing.T, c *cluster, fileName string, rows []object) string {
	t.Helper()
	ctx := t.Context()
	// Use the same object store settings as the test server (MILVUSCONF).
	// The object belongs only to this newly-created collection.
	paramtable.Init()
	cfg := &paramtable.Get().MinioCfg
	store, err := minio.New(cfg.Address.GetValue(), &minio.Options{Creds: credentials.NewStaticV4(cfg.AccessKeyID.GetValue(), cfg.SecretAccessKey.GetValue(), ""), Secure: cfg.UseSSL.GetAsBool()})
	require.NoError(t, err)
	key := path.Join("shardsplit-live-import", c.collection, fileName)
	payload, err := json.Marshal(object{"rows": rows})
	require.NoError(t, err)
	_, err = store.PutObject(ctx, cfg.BucketName.GetValue(), key, bytes.NewReader(payload), int64(len(payload)), minio.PutObjectOptions{})
	require.NoError(t, err)
	t.Cleanup(func() {
		clean, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		require.NoError(t, store.RemoveObject(clean, cfg.BucketName.GetValue(), key, minio.RemoveObjectOptions{}))
	})
	return key
}

func waitForPrewarmingSplit(t *testing.T, c *cluster) *datapb.ShardSplitTaskInfo {
	t.Helper()
	ctx := t.Context()
	var prewarming *datapb.ShardSplitTaskInfo
	require.Eventually(t, func() bool {
		tasks, err := c.tasks(ctx)
		if err != nil {
			return false
		}
		for _, task := range tasks {
			if task.State == datapb.ShardSplitTaskState_ShardSplitPrewarming {
				prewarming = task
				return true
			}
		}
		return false
	}, 2*time.Minute, 10*time.Millisecond)
	return prewarming
}

func TestLiveSplitDDLImportAndDrop(t *testing.T) {
	c := connect(t, false, false)
	ctx := t.Context()
	_, err := c.do(ctx, "partitions/create", object{"partitionName": "before_split"}, "")
	require.NoError(t, err)
	// Create an uncommitted hold import before triggering the split so
	// ShardSplitPrewarming deterministically parks while testing post-Prepare
	// import ShardRouting pinning and DDL admission.
	holdKey := uploadSplitImportNamed(t, c, "hold.json", []object{})
	holdResult, err := c.do(ctx, "jobs/import/create", object{"files": [][]string{{holdKey}}, "options": object{"auto_commit": "false"}}, "")
	require.NoError(t, err)
	var holdJob struct {
		ID string `json:"jobId"`
	}
	require.NoError(t, json.Unmarshal(holdResult, &holdJob))
	require.NotEmpty(t, holdJob.ID)

	key := uploadSplitImport(t, c, []object{splitImportRow(c.threshold*8+1, 1), splitImportRow(c.threshold*8+2, 1)})
	rowCount := max(c.threshold+c.threshold/2, 1024)
	var rows []object
	for id := 0; id < rowCount; id++ {
		rows = append(rows, splitImportRow(id, 1))
	}
	_, err = c.do(ctx, "entities/insert", object{"data": rows}, "")
	require.NoError(t, err)
	c.flush(t)

	prepared := waitForPrewarmingSplit(t, c)
	state := func(label string) *datapb.ShardSplitTaskInfo {
		t.Helper()
		tasks, err := c.tasks(ctx)
		require.NoError(t, err)
		for _, task := range tasks {
			if task.TaskId == prepared.TaskId {
				t.Logf("%s task=%d stage=%s switch=%d", label, task.TaskId, task.State, task.GetSwitchTimeTick())
				require.Zero(t, task.GetSwitchTimeTick())
				require.GreaterOrEqual(t, int(task.State), int(datapb.ShardSplitTaskState_ShardSplitCompacting))
				require.Less(t, int(task.State), int(datapb.ShardSplitTaskState_ShardSplitSwitching))
				return task
			}
		}
		t.Fatal("prepared split task disappeared before drop")
		return nil
	}
	state("before import")
	result, err := c.do(ctx, "jobs/import/create", object{"files": [][]string{{key}}, "options": object{"auto_commit": "false"}}, "")
	require.NoError(t, err)
	var job struct {
		ID string `json:"jobId"`
	}
	require.NoError(t, json.Unmarshal(result, &job))
	require.NotEmpty(t, job.ID)
	state("after import")
	var record datapb.ImportJob
	require.Eventually(t, func() bool {
		r, err := c.etcd.Get(ctx, path.Join(c.root, "datacoord-meta/import-job", job.ID))
		return err == nil && len(r.Kvs) == 1 && proto.Unmarshal(r.Kvs[0].Value, &record) == nil
	}, 15*time.Second, 30*time.Millisecond)
	require.Equal(t, c.id, record.CollectionID)
	require.ElementsMatch(t, prepared.TargetVchannels, record.GetShardRouting().GetLogicalVchannels())
	require.Equal(t, []string{prepared.SourceVchannel, prepared.SourceVchannel}, record.GetShardRouting().GetPhysicalVchannels())
	t.Logf("import %s pinned logical %v to physical %v", job.ID, record.GetShardRouting().GetLogicalVchannels(), record.GetShardRouting().GetPhysicalVchannels())
	_, err = c.do(ctx, "collections/alter_properties", object{"properties": object{"collection.ttl.seconds": "86400"}}, "")
	require.ErrorContains(t, err, "is splitting")
	_, err = c.do(ctx, "partitions/drop", object{"partitionName": "before_split"}, "")
	require.ErrorContains(t, err, "is splitting")
	state("after rejected alter and drop-partition")
	_, err = c.do(ctx, "partitions/create", object{"partitionName": "during_split"}, "")
	require.NoError(t, err)
	partitions, err := c.sdk.ListPartitions(ctx, milvusclient.NewListPartitionOption(c.collection))
	require.NoError(t, err)
	require.Contains(t, partitions, "during_split")
	require.Contains(t, partitions, "before_split")
	_, err = c.do(ctx, "indexes/create", object{"indexParams": []object{indexParams()}}, "")
	require.NoError(t, err)
	indexes, err := c.do(ctx, "indexes/list", object{}, "")
	require.NoError(t, err)
	require.Contains(t, string(indexes), "vec")
	require.Eventually(t, func() bool {
		result, err := c.do(ctx, "jobs/import/describe", object{"jobId": job.ID}, "")
		if err != nil {
			return false
		}
		var progress struct {
			State string      `json:"state"`
			Rows  json.Number `json:"totalRows"`
		}
		return json.Unmarshal(result, &progress) == nil && progress.State == "Uncommitted" && progress.Rows.String() == "2"
	}, time.Minute, 100*time.Millisecond)
	state("before drop of active split")
	_, err = c.do(ctx, "collections/drop", object{}, "")
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		found, err := c.sdk.HasCollection(ctx, milvusclient.NewHasCollectionOption(c.collection))
		if err != nil || found {
			return false
		}
		tasks, err := c.tasks(ctx)
		if err != nil || len(tasks) > 0 {
			return false
		}
		collectionID := strconv.FormatInt(c.id, 10)
		for _, key := range []string{
			path.Join(c.root, "datacoord-meta/shard-split-active", collectionID),
			path.Join(c.root, "coord/dv", collectionID) + "/",
		} {
			r, err := c.etcd.Get(ctx, key, clientv3.WithPrefix(), clientv3.WithCountOnly())
			if err != nil || r.Count != 0 {
				return false
			}
		}
		rows, err := c.etcd.Get(ctx, path.Join(c.root, "datacoord-meta/s", collectionID)+"/", clientv3.WithPrefix())
		if err != nil {
			return false
		}
		for _, raw := range rows.Kvs {
			var segment datapb.SegmentInfo
			if proto.Unmarshal(raw.Value, &segment) != nil || segment.GetState() != commonpb.SegmentState_Dropped {
				return false
			}
		}
		for _, channel := range append([]string{prepared.SourceVchannel}, prepared.TargetVchannels...) {
			key := path.Join(c.root, "streamingnode-meta/wal", funcutil.ToPhysicalChannel(channel), "vchannel", channel)
			r, err := c.etcd.Get(ctx, key)
			if err != nil {
				return false
			}
			if len(r.Kvs) > 0 {
				var v streamingpb.VChannelMeta
				if proto.Unmarshal(r.Kvs[0].Value, &v) != nil || v.GetState() != streamingpb.VChannelState_VCHANNEL_STATE_TOMBSTONED {
					return false
				}
			}
		}
		t.Logf("drop retired source and both targets; remaining segment rows marked Dropped: %d", len(rows.Kvs))
		return true
	}, 45*time.Second, 100*time.Millisecond)
}

func TestLivePreparingImportCommitsOnBothSplitTargets(t *testing.T) {
	c := connect(t, false, false)
	ctx := t.Context()
	_, err := c.do(ctx, "indexes/create", object{"indexParams": []object{indexParams()}}, "")
	require.NoError(t, err)
	_, err = c.do(ctx, "collections/load", object{}, "")
	require.NoError(t, err)
	// Park the upcoming split in ShardSplitPrewarming with an uncommitted 0-row
	// hold import so the post-PrepareShardSplit 2-row import below is guaranteed
	// to be admitted and reach Uncommitted before SwitchShardSplit can fire.
	holdKey := uploadSplitImportNamed(t, c, "hold.json", []object{})
	holdResult, err := c.do(ctx, "jobs/import/create", object{"files": [][]string{{holdKey}}, "options": object{"auto_commit": "false"}}, "")
	require.NoError(t, err)
	var holdJob struct {
		ID string `json:"jobId"`
	}
	require.NoError(t, json.Unmarshal(holdResult, &holdJob))
	require.NotEmpty(t, holdJob.ID)

	// A one-shard collection's first split owns residues 0 and 1.
	keys := make(map[uint32]int, 2)
	for pk := c.threshold * 8; len(keys) < 2; pk++ {
		hash, err := typeutil.Hash32Int64(int64(pk))
		require.NoError(t, err)
		keys[hash%2] = pk
	}
	key := uploadSplitImport(t, c, []object{splitImportRow(keys[0], 81), splitImportRow(keys[1], 82)})
	n := max(c.threshold+c.threshold/2, 1024)
	preexisting := make([]object, 0, n)
	for pk := 0; pk < n; pk++ {
		preexisting = append(preexisting, splitImportRow(pk, 0))
	}
	_, err = c.do(ctx, "entities/insert", object{"data": preexisting}, "")
	require.NoError(t, err)
	c.flush(t)
	split := waitForPrewarmingSplit(t, c)
	require.Zero(t, split.GetSwitchTimeTick())
	modulus, _ := c.collectionRouting(t)
	require.EqualValues(t, 2, modulus)
	response, err := c.do(ctx, "jobs/import/create", object{"files": [][]string{{key}}, "options": object{"auto_commit": "false"}}, "")
	require.NoError(t, err)
	var job struct {
		ID string `json:"jobId"`
	}
	require.NoError(t, json.Unmarshal(response, &job))
	require.NotEmpty(t, job.ID)
	awaitState := func(want string) {
		t.Helper()
		require.EventuallyWithT(t, func(check *assert.CollectT) {
			response, err := c.do(ctx, "jobs/import/describe", object{"jobId": job.ID}, "")
			require.NoError(check, err)
			var progress struct {
				State  string      `json:"state"`
				Rows   json.Number `json:"totalRows"`
				Reason string      `json:"reason"`
			}
			require.NoError(check, json.Unmarshal(response, &progress))
			require.Equal(check, want, progress.State, progress.Reason)
			require.Equal(check, "2", progress.Rows.String())
		}, 2*time.Minute, 150*time.Millisecond)
	}
	awaitState("Uncommitted")
	// Release the 0-row hold import now that the 2-row post-Prepare import is
	// Uncommitted (and holding Prewarming itself until committed below).
	_, err = c.do(ctx, "jobs/import/abort", object{"jobId": holdJob.ID}, "")
	require.NoError(t, err)
	require.EventuallyWithT(t, func(check *assert.CollectT) {
		raw, descErr := c.do(ctx, "jobs/import/describe", object{"jobId": holdJob.ID}, "")
		require.NoError(check, descErr)
		var progress struct {
			State string `json:"state"`
		}
		require.NoError(check, json.Unmarshal(raw, &progress))
		require.Equal(check, "Failed", progress.State)
	}, 30*time.Second, 100*time.Millisecond)
	record, err := c.etcd.Get(ctx, path.Join(c.root, "datacoord-meta/import-job", job.ID))
	require.NoError(t, err)
	require.Len(t, record.Kvs, 1)
	var pinned datapb.ImportJob
	require.NoError(t, proto.Unmarshal(record.Kvs[0].Value, &pinned))
	require.ElementsMatch(t, split.TargetVchannels, pinned.GetShardRouting().GetLogicalVchannels())
	require.Equal(t, []string{split.SourceVchannel, split.SourceVchannel}, pinned.GetShardRouting().GetPhysicalVchannels())
	// The test's only import writes one row per target. Before commit its
	// sorted segments must still belong to S, and each must identify a child.
	segments, err := c.etcd.Get(ctx, path.Join(c.root, "datacoord-meta/s", strconv.FormatInt(c.id, 10))+"/", clientv3.WithPrefix())
	require.NoError(t, err)
	var tagged []string
	for _, value := range segments.Kvs {
		var seg datapb.SegmentInfo
		require.NoError(t, proto.Unmarshal(value.Value, &seg))
		if seg.GetNumOfRows() == 1 && seg.GetIsImporting() && seg.GetState() != commonpb.SegmentState_Dropped {
			require.Equal(t, split.SourceVchannel, seg.GetInsertChannel())
			tagged = append(tagged, seg.GetSplitTargetVchannel())
		}
	}
	require.ElementsMatch(t, split.TargetVchannels, tagged)
	t.Logf("uncommitted job %s produced one row for each target %v on source %s, task %d", job.ID, tagged, split.SourceVchannel, split.TaskId)
	_, err = c.do(ctx, "jobs/import/commit", object{"jobId": job.ID}, "")
	require.NoError(t, err)
	awaitState("Completed")
	done := c.await(t, 1, nil)[0]
	require.Equal(t, split.TaskId, done.TaskId)
	_, residuesByShard := c.collectionRouting(t)
	for _, target := range done.TargetVchannels {
		residues := residuesByShard[target]
		require.Len(t, residues, 1)
		residue := residues[0]
		pk, ok := keys[residue]
		require.True(t, ok)
		result, err := c.query(ctx, fmt.Sprintf("id == %d", pk), "id", "version")
		require.NoError(t, err)
		require.Len(t, result, 1)
		require.Equal(t, strconv.Itoa(pk), fmt.Sprint(result[0]["id"]))
		require.Equal(t, strconv.Itoa(81+int(residue)), fmt.Sprint(result[0]["version"]))
		t.Logf("completed job %s Strong query read PK %d on published target %s after Done", job.ID, pk, target)
	}
	count, err := c.query(ctx, "id >= 0", "count(*)")
	require.NoError(t, err)
	require.Len(t, count, 1)
	require.Equal(t, strconv.Itoa(n+2), fmt.Sprint(count[0]["count(*)"]))
}

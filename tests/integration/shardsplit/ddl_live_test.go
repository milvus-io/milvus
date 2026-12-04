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
	"path"
	"strconv"
	"testing"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/client/v3/milvusclient"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestLiveSplitDDLImportAndDrop(t *testing.T) {
	c := connect(t, false, false)
	ctx := t.Context()
	_, err := c.do(ctx, "partitions/create", object{"partitionName": "before_split"}, "")
	require.NoError(t, err)
	dataRow := func(id int) object {
		r := row(id, 1, false)
		delete(r, "document")
		return r
	}
	// Use the same object store settings as the test server (MILVUSCONF).
	// The object belongs only to this newly-created collection.
	paramtable.Init()
	cfg := &paramtable.Get().MinioCfg
	store, err := minio.New(cfg.Address.GetValue(), &minio.Options{Creds: credentials.NewStaticV4(cfg.AccessKeyID.GetValue(), cfg.SecretAccessKey.GetValue(), ""), Secure: cfg.UseSSL.GetAsBool()})
	require.NoError(t, err)
	key := path.Join("shardsplit-live-import", c.collection, "rows.json")
	payload, err := json.Marshal(object{"rows": []object{dataRow(c.threshold*8 + 1), dataRow(c.threshold*8 + 2)}})
	require.NoError(t, err)
	_, err = store.PutObject(ctx, cfg.BucketName.GetValue(), key, bytes.NewReader(payload), int64(len(payload)), minio.PutObjectOptions{})
	require.NoError(t, err)
	t.Cleanup(func() {
		clean, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		require.NoError(t, store.RemoveObject(clean, cfg.BucketName.GetValue(), key, minio.RemoveObjectOptions{}))
	})
	var rows []object
	for id := 0; id < c.threshold+c.threshold/2; id++ {
		rows = append(rows, dataRow(id))
	}
	_, err = c.do(ctx, "entities/insert", object{"data": rows}, "")
	require.NoError(t, err)
	c.flush(t)

	var prepared *datapb.ShardSplitTaskInfo
	require.Eventually(t, func() bool {
		tasks, err := c.tasks(ctx)
		if err != nil {
			return false
		}
		for _, task := range tasks {
			if task.GetPrepareTimeTick() != 0 && (task.State == datapb.ShardSplitTaskState_ShardSplitPreSplitCompacting || task.State == datapb.ShardSplitTaskState_ShardSplitPrewarming) {
				prepared = task
				return true
			}
		}
		return false
	}, 2*time.Minute, 25*time.Millisecond)
	state := func(label string) *datapb.ShardSplitTaskInfo {
		t.Helper()
		tasks, err := c.tasks(ctx)
		require.NoError(t, err)
		for _, task := range tasks {
			if task.TaskId == prepared.TaskId {
				t.Logf("%s task=%d stage=%s prepare=%d fence=%d", label, task.TaskId, task.State, task.GetPrepareTimeTick(), task.GetFenceTimeTick())
				require.Zero(t, task.GetFenceTimeTick())
				require.GreaterOrEqual(t, int(task.State), int(datapb.ShardSplitTaskState_ShardSplitPreSplitCompacting))
				require.Less(t, int(task.State), int(datapb.ShardSplitTaskState_ShardSplitFencing))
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

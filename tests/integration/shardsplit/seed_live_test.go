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
	"fmt"
	"net/http"
	"os"
	"path"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Run with a dedicated standalone configured for a short seed TTL, frequent
// datastore GC, and at least three distinct physical channels.
func TestLiveInheritedSeedTTLAcrossRestart(t *testing.T) {
	binary := os.Getenv("MILVUS_SPLIT_SEED_BINARY")
	if binary == "" {
		t.Skip("set MILVUS_SPLIT_SEED_BINARY and a dedicated short-TTL standalone configuration")
	}
	start, crash, healthy := startDedicatedStandalone(t, binary)
	c := connect(t, true, false)
	ctx := t.Context()
	bucket := os.Getenv("MILVUS_SPLIT_SEED_BUCKET")
	require.NotEmpty(t, bucket)
	cm, err := minio.New(os.Getenv("MINIO_ADDRESS"), &minio.Options{Creds: credentials.NewStaticV4(os.Getenv("MINIO_ACCESS_KEY_ID"), os.Getenv("MINIO_SECRET_ACCESS_KEY"), "")})
	require.NoError(t, err)
	saved := c.keyedAutoIDs(t, "_before_split", 1)
	c.write(t, 0, c.threshold+c.threshold/2, true)
	c.flush(t)
	task := c.await(t, 1, nil)[0]
	require.Len(t, task.TargetVchannels, 2)
	key := path.Join(os.Getenv("MILVUS_SPLIT_SEED_ROOT"), "idempotency_seed", strconv.FormatInt(c.id, 10), strconv.FormatInt(task.TaskId, 10)+".pb")
	exists := func() bool {
		_, err := cm.StatObject(ctx, bucket, key, minio.StatObjectOptions{})
		if err == nil {
			return true
		}
		require.Equal(t, http.StatusNotFound, minio.ToErrorResponse(err).StatusCode, "%v", err)
		return false
	}
	refs := func() []*streamingpb.IdempotencySeedRef {
		var out []*streamingpb.IdempotencySeedRef
		for _, vc := range task.TargetVchannels {
			k := path.Join(c.root, "streamingnode-meta/wal", funcutil.ToPhysicalChannel(vc), "vchannel", vc)
			res, err := c.etcd.Get(ctx, k)
			require.NoError(t, err)
			require.Len(t, res.Kvs, 1)
			var meta streamingpb.VChannelMeta
			require.NoError(t, proto.Unmarshal(res.Kvs[0].Value, &meta))
			out = append(out, meta.IdempotencySeedRef)
		}
		return out
	}
	current := refs()
	require.Equal(t, task.TaskId, current[0].GetTaskId())
	require.Equal(t, task.TaskId, current[1].GetTaskId())
	require.True(t, exists())
	t.Logf("source task %d produced seed %s on both targets; expires at %s", task.TaskId, key, tsoutil.PhysicalTime(current[0].ExpireTs))
	deadline := tsoutil.PhysicalTime(current[0].ExpireTs).Add(time.Second)
	delay := time.Until(deadline)
	require.Less(t, delay, 2*time.Minute, "configure a short streaming.idempotency.ttlPerPChannel for this test")
	if delay > 0 {
		time.Sleep(delay)
	}
	crash()
	start()
	healthy()
	// The new owner's wall clock and PChannel barrier are past TTL, but both
	// target-local write frontiers have stayed below the expiry.
	require.Equal(t, saved, c.keyedAutoIDs(t, "_before_split", 1))
	require.True(t, exists())
	current = refs()
	for _, ref := range current {
		require.Equal(t, task.TaskId, ref.GetTaskId())
	}
	t.Logf("post-expiry owner restart returned original AutoID %s with both target refs live", saved[0])
	for i, vc := range task.TargetVchannels {
		// Route a single delete by PK to exactly this shard.
		var pk int64
		for ; ; pk++ {
			h, err := typeutil.Hash32Int64(pk)
			require.NoError(t, err)
			if slices.Contains(task.TargetResidues[vc].Values, h%task.NewShardModulus) {
				break
			}
		}
		_, err = c.do(ctx, "entities/delete", object{"filter": fmt.Sprintf("id == %d", pk)}, "")
		require.NoError(t, err)
		require.Eventually(t, func() bool { return refs()[i] == nil }, 90*time.Second, 150*time.Millisecond)
		if i == 0 {
			require.Equal(t, task.TaskId, refs()[1].GetTaskId())
			require.True(t, exists(), "the other target still references the same object")
			t.Logf("first write advanced %s; sibling ref and object survived", vc)
		}
	}
	require.Eventually(t, func() bool { return !exists() }, 90*time.Second, 250*time.Millisecond)
	t.Log("both target references cleared and the local object was reclaimed")
}

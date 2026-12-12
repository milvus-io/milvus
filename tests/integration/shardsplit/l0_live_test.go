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
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"path"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
)

// Start this test with a dedicated server whose S3 address is the relay
// listener. Only PUTs of this collection's delete artifacts can be held.
func startSplitL0Relay(t *testing.T) (*atomic.Int64, <-chan string, func()) {
	t.Helper()
	listen := os.Getenv("MILVUS_SPLIT_L0_RELAY")
	if listen == "" {
		t.Skip("set MILVUS_SPLIT_L0_RELAY for a dedicated server using this S3 endpoint")
	}
	upstream, err := url.Parse(os.Getenv("MILVUS_SPLIT_L0_UPSTREAM"))
	require.NoError(t, err)
	require.NotEmpty(t, upstream.Host)
	listener, err := net.Listen("tcp", listen)
	require.NoError(t, err)
	proxy := httputil.NewSingleHostReverseProxy(upstream) //nolint:gosec // test S3 relay targets dedicated local test endpoint
	var collection atomic.Int64
	blocked := make(chan string, 1)
	released := make(chan struct{})
	release := sync.OnceFunc(func() { close(released) })
	relay := &http.Server{
		ReadHeaderTimeout: 10 * time.Second,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			object := r.URL.Path
			id := collection.Load()
			if id != 0 && r.Method == http.MethodPut && strings.Contains(object, "/"+strconv.FormatInt(id, 10)+"/") &&
				(strings.Contains(object, "/delta_log/") || strings.Contains(object, "/_delta/")) {
				select {
				case blocked <- object:
				default:
				}
				select {
				case <-released:
				case <-r.Context().Done():
					return
				}
			}
			proxy.ServeHTTP(w, r)
		}),
	}
	go func() { _ = relay.Serve(listener) }()
	t.Cleanup(func() { release(); _ = relay.Close() })
	t.Logf("S3 relay listening on %s", listen)
	uri := os.Getenv("MILVUS_SPLIT_URI")
	require.Eventually(t, func() bool {
		cl := http.Client{Timeout: time.Second}
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, uri+"/v2/vectordb/collections/list", strings.NewReader("{}")) //nolint:gosec // test probes dedicated local Milvus endpoint
		if err != nil {
			return false
		}
		req.Header.Set("Content-Type", "application/json")
		if token := os.Getenv("MILVUS_SPLIT_TOKEN"); token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		resp, err := cl.Do(req) //nolint:gosec // test probes dedicated local Milvus endpoint
		if err != nil {
			return false
		}
		defer resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	}, 90*time.Second, 200*time.Millisecond)
	return &collection, blocked, release
}

func TestLiveSplitWaitsForLastL0(t *testing.T) {
	collection, blocked, release := startSplitL0Relay(t)
	c := connect(t, false, true)
	// Let cleanup DropCollection pass even when an assertion fails while held.
	t.Cleanup(release)
	collection.Store(c.id)
	ctx := t.Context()
	prefix := path.Join(c.root, metautil.ShardSplitTaskPrefix, strconv.FormatInt(c.id, 10)) + "/"
	start, err := c.etcd.Get(ctx, prefix, clientv3.WithPrefix(), clientv3.WithCountOnly())
	require.NoError(t, err)
	n := c.threshold + c.threshold/2
	c.write(t, 0, n, false)
	c.flush(t)
	filter := "id == 0"
	before, err := c.query(ctx, filter, "id")
	require.NoError(t, err)
	require.Len(t, before, 1)
	watch, cancel := context.WithTimeout(ctx, 4*time.Minute)
	defer cancel()
	events := c.etcd.Watch(watch, prefix, clientv3.WithPrefix(), clientv3.WithRev(start.Header.Revision+1))
	var task *datapb.ShardSplitTaskInfo
waitPreflush:
	for batch := range events {
		require.NoError(t, batch.Err())
		for _, e := range batch.Events {
			if e.Type != mvccpb.PUT || strings.Contains(strings.TrimPrefix(string(e.Kv.Key), prefix), "/") {
				continue
			}
			var current datapb.ShardSplitTaskInfo
			require.NoError(t, proto.Unmarshal(e.Kv.Value, &current))
			if current.State == datapb.ShardSplitTaskState_ShardSplitSyncingSecondary && current.GetPreflushCount() > 0 {
				task = &current
				break waitPreflush
			}
		}
	}
	require.NotNil(t, task, "did not observe acknowledged source preflush")
	begin := time.Now()
	_, err = c.do(ctx, "entities/delete", object{"filter": filter}, "")
	require.NoError(t, err)
	t.Logf("delete after preflush completed in %s for task %d", time.Since(begin), task.TaskId)
	select {
	case object := <-blocked:
		t.Logf("holding source L0 PUT %s", object)
	case <-time.After(25 * time.Second):
		t.Fatal("no delete artifact reached the relay")
	}
	key := path.Join(c.root, metautil.ShardSplitTaskKey(c.id, task.TaskId))
	var now datapb.ShardSplitTaskInfo
	getTask := func() bool {
		r, err := c.etcd.Get(ctx, key)
		return err == nil && len(r.Kvs) == 1 && proto.Unmarshal(r.Kvs[0].Value, &now) == nil
	}
	require.Eventually(t, func() bool {
		return getTask() && now.State == datapb.ShardSplitTaskState_ShardSplitFencing && now.FenceTimeTick > 0
	}, 20*time.Second, 100*time.Millisecond)
	fence := now.FenceTimeTick
	walKey := path.Join(c.root, "streamingnode-meta/wal", funcutil.ToPhysicalChannel(task.SourceVchannel), "vchannel", task.SourceVchannel)
	var minCursor, maxCursor, watermark uint64
	for i := 0; i < 8; i++ {
		require.True(t, getTask())
		require.Equal(t, datapb.ShardSplitTaskState_ShardSplitFencing, now.State)
		require.Zero(t, now.AdoptChunkCount)
		require.Empty(t, now.AdoptManifestChecksum)
		r, err := c.etcd.Get(ctx, walKey)
		require.NoError(t, err)
		require.Len(t, r.Kvs, 1)
		var source streamingpb.VChannelMeta
		require.NoError(t, proto.Unmarshal(r.Kvs[0].Value, &source))
		require.Equal(t, fence, source.GetSplit().GetFenceTimeTick())
		watermark = source.TransformMaterializedTimeTick
		require.Less(t, watermark, fence)
		r, err = c.etcd.Get(ctx, path.Join(c.root, "datacoord-meta/s", strconv.FormatInt(c.id, 10))+"/", clientv3.WithPrefix())
		require.NoError(t, err)
		minCursor, maxCursor = fence, 0
		segments := 0
		for _, kv := range r.Kvs {
			var s datapb.SegmentInfo
			require.NoError(t, proto.Unmarshal(kv.Value, &s))
			if s.InsertChannel != task.SourceVchannel || s.State == commonpb.SegmentState_Dropped || s.Level == datapb.SegmentLevel_L0 {
				continue
			}
			require.Contains(t, task.TargetVchannels, s.GetSplitTargetVchannel())
			require.Less(t, s.GetTransformStartAfterTimetick(), fence)
			minCursor = min(minCursor, s.GetTransformStartAfterTimetick())
			maxCursor = max(maxCursor, s.GetTransformStartAfterTimetick())
			segments++
		}
		require.Positive(t, segments)
		time.Sleep(250 * time.Millisecond)
	}
	t.Logf("while PUT held task %d stayed Fencing, W=%d fence=%d source cursors=[%d,%d]", task.TaskId, watermark, fence, minCursor, maxCursor)
	release()
	done := c.await(t, 1, nil)[0]
	require.Equal(t, task.TaskId, done.TaskId)
	require.Equal(t, fence, done.FenceTimeTick)
	rows, err := c.query(ctx, filter, "id")
	require.NoError(t, err)
	require.Empty(t, rows)
	rows, err = c.query(ctx, fmt.Sprintf("id == %d", n-1), "id")
	require.NoError(t, err)
	require.Len(t, rows, 1)
	t.Logf("after release task %d reached Done, Strong query hid PK 0 and retained PK %d", task.TaskId, n-1)
}

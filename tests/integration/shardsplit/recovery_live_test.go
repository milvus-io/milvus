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
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
)

// startDedicatedStandalone gives a crash test control over its own child only.
func startDedicatedStandalone(t *testing.T, binary string) (start, crash, waitHealthy func()) {
	t.Helper()
	uri, err := url.Parse(os.Getenv("MILVUS_SPLIT_URI"))
	require.NoError(t, err)
	addr := net.ParseIP(uri.Hostname())
	require.True(t, addr.IsLoopback(), "a dedicated local standalone is required")
	require.NotEmpty(t, os.Getenv("MILVUSCONF"))
	port, err := strconv.ParseUint(os.Getenv("METRICS_PORT"), 10, 16)
	require.NoError(t, err)
	health := "http://" + net.JoinHostPort(uri.Hostname(), strconv.FormatUint(port, 10)) + "/healthz"
	conn, err := net.DialTimeout("tcp", uri.Host, 200*time.Millisecond) //nolint:gosec //uri.Hostname() verified loopback above
	if err == nil {
		conn.Close()
		t.Fatal("dedicated standalone port is already in use")
	}
	logs := os.Getenv("MILVUS_SPLIT_RECOVERY_LOG_DIR")
	if logs == "" {
		logs = t.TempDir()
	} else {
		require.NoError(t, os.MkdirAll(logs, 0o700)) //nolint:gosec // test log dir from test harness env
	}
	var cmd *exec.Cmd
	var log *os.File
	var boot int
	start = func() {
		t.Helper()
		boot++
		var err error
		log, err = os.Create(filepath.Join(logs, fmt.Sprintf("boot-%d.log", boot))) //nolint:gosec // test log file under test log dir
		require.NoError(t, err)
		cmd = exec.Command(binary, "run", "standalone", "-alias", fmt.Sprintf("split-recovery-%d", os.Getpid())) //nolint:gosec // test launches local standalone binary
		cmd.Stdout = log
		cmd.Stderr = log
		require.NoError(t, cmd.Start())
	}
	crash = func() {
		t.Helper()
		if cmd == nil {
			return
		}
		err := cmd.Process.Kill()
		if err != nil && !errors.Is(err, os.ErrProcessDone) {
			t.Error(err)
		}
		_ = cmd.Wait()
		require.NoError(t, log.Close())
		cmd = nil
	}
	waitHealthy = func() {
		t.Helper()
		client := http.Client{Timeout: 2 * time.Second}
		require.Eventually(t, func() bool {
			resp, err := client.Get(health) //nolint:gosec // health URL uses verified loopback host and numeric port
			if err != nil {
				return false
			}
			defer resp.Body.Close()
			body, _ := io.ReadAll(resp.Body)
			return resp.StatusCode == http.StatusOK && strings.TrimSpace(string(body)) == "OK"
		}, 2*time.Minute, 200*time.Millisecond)
	}
	start()
	t.Cleanup(crash)
	waitHealthy()
	return start, crash, waitHealthy
}

// Start a dedicated, stopped local standalone using MILVUSCONF. Read its
// durable split state and kill only the subprocess created by this test.
func TestLiveSplitRecoversAtEveryStage(t *testing.T) {
	binary := os.Getenv("MILVUS_SPLIT_RECOVERY_BINARY")
	if binary == "" {
		t.Skip("set MILVUS_SPLIT_RECOVERY_BINARY and dedicated standalone configuration for crash injection")
	}
	start, crash, waitHealthy := startDedicatedStandalone(t, binary)
	c := connect(t, false, true)
	rows := c.threshold + c.threshold/2
	// The acknowledged relative update must survive each boot. The separate
	// keyed Insert is retried after target recovery within its original TTL.
	c.write(t, 0, 16, false)
	_, err := c.do(t.Context(), "entities/upsert", object{
		"partialUpdate": true,
		"data":          []object{{"id": 7, "tags": []int{42}}},
		"fieldOps":      []object{{"fieldName": "tags", "op": "ARRAY_APPEND"}},
	}, "")
	require.NoError(t, err)
	_, err = c.do(t.Context(), "entities/insert", object{
		"data": []object{row(rows+1, 0, false)},
	}, "")
	require.NoError(t, err)
	c.write(t, 16, rows, false)
	_, err = c.do(t.Context(), "entities/delete", object{"filter": "id == 1"}, "")
	require.NoError(t, err)
	c.flush(t)
	states := []datapb.ShardSplitTaskState{
		datapb.ShardSplitTaskState_ShardSplitPreparing, datapb.ShardSplitTaskState_ShardSplitCompacting,
		datapb.ShardSplitTaskState_ShardSplitPrewarming, datapb.ShardSplitTaskState_ShardSplitSwitching,
		datapb.ShardSplitTaskState_ShardSplitDraining, datapb.ShardSplitTaskState_ShardSplitRetiringSource,
	}
	var taskID int64
	var postSwitchInsert []byte
	keyedPostSwitch := func() []byte {
		t.Helper()
		raw, err := c.do(t.Context(), "entities/insert", object{
			"data": []object{row(rows+2, 0, false)},
		}, c.collection+"_post_switch_crash_insert")
		require.NoError(t, err)
		return raw
	}
	var lastCapturedState datapb.ShardSplitTaskState
	for _, state := range states {
		if lastCapturedState >= state {
			continue
		}
		task := waitSplitForCrash(t, c, state, taskID)
		taskID = task.TaskId
		if state == datapb.ShardSplitTaskState_ShardSplitRetiringSource {
			waitHealthy()
			postSwitchInsert = keyedPostSwitch()
		}
		crash()
		tasks, err := c.tasks(t.Context())
		require.NoError(t, err)
		require.Len(t, tasks, 1)
		require.GreaterOrEqual(t, tasks[0].State, state, "durable stage regressed before process death")
		require.Equal(t, taskID, tasks[0].TaskId)
		lastCapturedState = tasks[0].State
		t.Logf("killed standalone at durable %s (target %s) for task %d, switch %d", tasks[0].State, state, taskID, tasks[0].SwitchTimeTick)
		start()
	}
	if len(postSwitchInsert) == 0 {
		waitHealthy()
		postSwitchInsert = keyedPostSwitch()
	}
	waitHealthy()
	completed := c.await(t, 1, nil)
	require.Equal(t, taskID, completed[0].TaskId)
	require.JSONEq(t, string(postSwitchInsert), string(keyedPostSwitch()))
	tagged, err := c.query(t.Context(), "id == 7", "tags")
	require.NoError(t, err)
	require.Len(t, tagged, 1)
	require.Equal(t, "[42]", fmt.Sprint(tagged[0]["tags"]))
	count, err := c.query(t.Context(), "id >= 0", "count(*)")
	require.NoError(t, err)
	require.Len(t, count, 1)
	require.Equal(t, strconv.Itoa(rows+1), fmt.Sprint(count[0]["count(*)"]))
	deleted, err := c.query(t.Context(), "id == 1", "id")
	require.NoError(t, err)
	require.Empty(t, deleted)
	c.search(t)
}

func waitSplitForCrash(t *testing.T, c *cluster, state datapb.ShardSplitTaskState, id int64) *datapb.ShardSplitTaskInfo {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	defer cancel()
	prefix := path.Join(c.root, metautil.ShardSplitTaskPrefix, strconv.FormatInt(c.id, 10)) + "/"
	find := func(record *mvccpb.KeyValue) *datapb.ShardSplitTaskInfo {
		if strings.Contains(strings.TrimPrefix(string(record.Key), prefix), "/") {
			return nil
		}
		var task datapb.ShardSplitTaskInfo
		require.NoError(t, proto.Unmarshal(record.Value, &task))
		if id != 0 && task.TaskId != id {
			return nil
		}
		require.LessOrEqual(t, int(task.State), int(state), "missed durable crash stage %s", state)
		if task.State != state || (state == datapb.ShardSplitTaskState_ShardSplitDraining && task.SwitchTimeTick == 0) {
			return nil
		}
		return &task
	}
	cur, err := c.etcd.Get(ctx, prefix, clientv3.WithPrefix())
	require.NoError(t, err)
	for _, r := range cur.Kvs {
		if task := find(r); task != nil {
			return task
		}
	}
	stream := c.etcd.Watch(ctx, prefix, clientv3.WithPrefix(), clientv3.WithRev(cur.Header.Revision+1))
	for batch := range stream {
		require.NoError(t, batch.Err())
		for _, e := range batch.Events {
			if e.Type == mvccpb.PUT {
				if task := find(e.Kv); task != nil {
					return task
				}
			}
		}
	}
	t.Fatalf("timed out waiting for durable %s", state)
	return nil
}

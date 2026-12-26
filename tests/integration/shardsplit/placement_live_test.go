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
	"os"
	"path"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	mvccpb "go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// The source and target placements are read from persisted Up QueryViews. Use
// a dedicated two-QN cluster so an explicit segment handoff cannot interfere
// with another test's automatic balancing.
func TestLiveSplitDeletesOnReusedAndMigratedQueryNodes(t *testing.T) {
	if os.Getenv("MILVUS_SPLIT_TWO_QN") != "1" {
		t.Skip("set MILVUS_SPLIT_TWO_QN=1 for a dedicated two-QN cluster")
	}
	c := connect(t, false, true)
	ctx := t.Context()
	sessions, err := c.etcd.Get(ctx, path.Join(c.root, "session", "querynode-"), clientv3.WithPrefix())
	require.NoError(t, err)
	require.Len(t, sessions.Kvs, 2)
	var nodes []int64
	for _, r := range sessions.Kvs {
		name := path.Base(string(r.Key))
		id, err := strconv.ParseInt(name[len("querynode-"):], 10, 64)
		require.NoError(t, err)
		nodes = append(nodes, id)
	}
	prefix := path.Join(c.root, "coord/qv", strconv.FormatInt(c.id, 10)) + "/"
	initial, err := c.etcd.Get(ctx, prefix, clientv3.WithPrefix(), clientv3.WithCountOnly())
	require.NoError(t, err)
	n := c.threshold + c.threshold/2
	c.write(t, 0, n, false)
	c.flush(t)
	task := c.await(t, 1, nil)[0]
	readUp := func(r *mvccpb.KeyValue) *viewpb.QueryViewOfShard {
		var v viewpb.QueryViewOfShard
		require.NoError(t, proto.Unmarshal(r.Value, &v))
		if v.GetMeta().GetState() != viewpb.QueryViewState_QueryViewStateUp || (v.GetMeta().GetSplitSource() != nil && v.GetMeta().GetSplitSource().GetSwitchTimetick() == 0) {
			return nil
		}
		return &v
	}
	assignments := func(v *viewpb.QueryViewOfShard) map[int64]int64 {
		result := map[int64]int64{}
		for _, qn := range v.QueryNode {
			for _, part := range qn.Partitions {
				for _, id := range part.SegmentIds {
					result[id] = qn.NodeId
				}
			}
		}
		return result
	}
	targets := func() map[string]map[int64]int64 {
		res, err := c.etcd.Get(ctx, prefix, clientv3.WithPrefix(), clientv3.WithSort(clientv3.SortByModRevision, clientv3.SortAscend))
		require.NoError(t, err)
		result := map[string]map[int64]int64{}
		for _, r := range res.Kvs {
			if v := readUp(r); v != nil && slices.Contains(task.TargetVchannels, v.Meta.Vchannel) {
				result[v.Meta.Vchannel] = assignments(v)
			}
		}
		return result
	}
	after := targets()
	var count int
	for _, name := range task.TargetVchannels {
		require.NotEmpty(t, after[name])
		count += len(after[name])
	}
	before := map[int64]int64{}
	// Replay recorded source Up transitions even after source retirement has
	// deleted the corresponding QueryView keys.
	history, stop := context.WithTimeout(ctx, 15*time.Second)
	defer stop()
	taskKey := path.Join(c.root, metautil.ShardSplitTaskKey(c.id, task.TaskId))
	events := c.etcd.Watch(history, c.root+"/", clientv3.WithPrefix(), clientv3.WithRev(initial.Header.Revision+1))
capture:
	for batch := range events {
		require.NoError(t, batch.Err())
		for _, event := range batch.Events {
			if event.Type != mvccpb.PUT {
				continue
			}
			key := string(event.Kv.Key)
			if key == taskKey {
				var marker datapb.ShardSplitTaskInfo
				require.NoError(t, proto.Unmarshal(event.Kv.Value, &marker))
				if marker.State == datapb.ShardSplitTaskState_ShardSplitDone {
					break capture
				}
			}
			if !strings.HasPrefix(key, prefix) {
				continue
			}
			v := readUp(event.Kv)
			if v == nil || v.Meta.Vchannel != task.SourceVchannel {
				continue
			}
			for id, node := range assignments(v) {
				for _, s := range after {
					if _, found := s[id]; found {
						before[id] = node
					}
				}
			}
		}
	}
	require.Len(t, before, count, "every adopted segment must first have served on the source")
	// The public LoadBalance RPC waits for the handoff. Choose an owner per
	// segment, independent of which QN the automatic balancer picked.
	expected := map[int64]int64{}
	moves := map[[2]int64][]int64{}
	for ordinal, name := range task.TargetVchannels {
		for id, current := range after[name] {
			want := before[id]
			require.Contains(t, nodes, want)
			if ordinal == 1 {
				if want == nodes[0] {
					want = nodes[1]
				} else {
					want = nodes[0]
				}
			}
			expected[id] = want
			if want != current {
				key := [2]int64{current, want}
				moves[key] = append(moves[key], id)
			}
		}
	}
	for pair, ids := range moves {
		resp, err := c.sdk.GetService().LoadBalance(ctx, &milvuspb.LoadBalanceRequest{CollectionName: c.collection, SrcNodeID: pair[0], DstNodeIDs: []int64{pair[1]}, SealedSegmentIDs: ids})
		require.NoError(t, merr.CheckRPCCall(resp, err))
	}
	confirmed := targets()
	for _, name := range task.TargetVchannels {
		require.Len(t, confirmed[name], len(after[name]))
		for id, node := range confirmed[name] {
			require.Equal(t, expected[id], node)
		}
	}
	t.Logf("source placements %v, first target %v, second target %v", before, confirmed[task.TargetVchannels[0]], confirmed[task.TargetVchannels[1]])
	modulus, residuesByShard := c.collectionRouting(t)
	for _, target := range task.TargetVchannels {
		pk := -1
		for i := 0; i < n; i++ {
			h, err := typeutil.Hash32Int64(int64(i))
			require.NoError(t, err)
			if slices.Contains(residuesByShard[target], h%modulus) {
				pk = i
				break
			}
		}
		require.NotEqual(t, -1, pk)
		filter := fmt.Sprintf("id == %d", pk)
		rows, err := c.query(ctx, filter, "id")
		require.NoError(t, err)
		require.Len(t, rows, 1)
		_, err = c.do(ctx, "entities/delete", object{"filter": filter}, "")
		require.NoError(t, err)
		rows, err = c.query(ctx, filter, "id")
		require.NoError(t, err)
		require.Empty(t, rows)
		t.Logf("strong query after deleting adopted PK %d on %s returned zero rows", pk, target)
	}
}

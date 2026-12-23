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

//go:build test

package contextneighbors

import (
	"context"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/distributed/streaming"
	"github.com/milvus-io/milvus/internal/proxy"
	querynodehandler "github.com/milvus-io/milvus/internal/querynodev2/client/handler"
	"github.com/milvus-io/milvus/internal/util/dependency"
	kvfactory "github.com/milvus-io/milvus/internal/util/dependency/kv"
	"github.com/milvus-io/milvus/internal/util/queryutil/neighbors"
	"github.com/milvus-io/milvus/internal/util/streamingutil/cchannel"
	"github.com/milvus-io/milvus/internal/views/queryclient"
	"github.com/milvus-io/milvus/internal/views/queryclient/resolver"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/tests/integration"
	"github.com/milvus-io/milvus/tests/integration/cluster"
)

// Use an in-process Proxy so the ordered snapshot context survives. The
// coordinators, streaming node and both QueryNodes are separate processes.
func TestContextNeighborsE2E(t *testing.T) {
	paramtable.Init()
	root := "integration-" + uuid.NewString()
	params := paramtable.Get()
	kvfactory.CloseEtcdClient()
	defer kvfactory.CloseEtcdClient()
	for _, item := range []*paramtable.ParamItem{&params.EtcdCfg.RootPath, &params.CommonCfg.ClusterPrefix} {
		old := item.SwapTempValue(root)
		defer item.SwapTempValue(old)
	}
	s := &contextSuite{check: checkReader, large: os.Getenv("MILVUS_NEIGHBOR_SCALE") != ""}
	s.WithClusterOptions(cluster.WithRootPath(root))
	suite.Run(t, s)
}

func checkReader(ctx context.Context, s *contextSuite, name string, expected []int64) {
	t := s.T()
	meta, closeMeta, err := kvfactory.OpenMetaKV()
	require.NoError(t, err)
	defer closeMeta()
	stop := cchannel.Register(ctx, meta)
	defer stop()
	streaming.Init()
	defer streaming.Release()
	node, err := proxy.NewProxy(ctx, dependency.NewDefaultFactory(false))
	require.NoError(t, err)
	node.SetMixCoordClient(s.Cluster.MixCoordClient)
	require.NoError(t, node.Init())
	defer node.Stop()
	sn := streaming.WAL().QueryViewClient()
	qn := querynodehandler.NewClient(s.Cluster.EtcdCli)
	defer qn.Close()
	shards := resolver.NewShardResolverImpl(node)
	defer shards.Close()
	view := queryclient.NewLegacyViewQueryClient(queryclient.ViewQueryClientConfig{LoadInfoClient: s.Cluster.MixCoordClient}, sn, queryclient.NewCompositeViewQueryServiceClient(sn, qn.QueryViewClient()), shards)
	defer view.Close()
	node.SetViewQueryClient(view)
	require.NoError(t, node.Start())
	if s.large {
		runScale(ctx, s, node, name)
		return
	}
	mid := len(expected) / 2
	ids := []int64{expected[mid], expected[mid+1], expected[0], expected[len(expected)-1], expected[mid], 42, 999999}
	var reference *neighbors.Result[int64]
	for _, mode := range []string{"bounded", "serial", "parallel", "auto"} {
		result, projection, stats, err := node.ReadNeighborsForTest(ctx, name, integration.Int64Field, ids, mode, nil)
		require.NoError(t, err)
		require.NotZero(t, projection.GetSessionTs())
		if mode != "bounded" {
			require.Equal(t, map[string]int{"auto": 2, "serial": 10, "parallel": 10}[mode], stats.Calls)
			require.Equal(t, reference, result)
		} else {
			require.Equal(t, 1, stats.Calls)
			reference = result
		}
		require.Len(t, result.Slots, len(ids))
		fields := map[string][]int64{}
		for _, f := range projection.GetFieldsData() {
			fields[f.FieldName] = f.GetScalars().GetLongData().Data
		}
		require.Equal(t, result.Rows, fields[integration.Int64Field])
		for i, id := range result.Rows {
			require.Equal(t, id%2, fields["topic"][i])
			require.Equal(t, id%11, fields["stamp"][i])
			require.Equal(t, id%3, fields["priority"][i])
		}
		for i, slot := range result.Slots {
			require.Equal(t, ids[i], slot.ID)
			pos := slices.Index(expected, ids[i])
			require.Equal(t, pos >= 0, slot.Found)
			if pos < 0 {
				require.Empty(t, slot.Before)
				require.Empty(t, slot.After)
				continue
			}
			check := func(refs []int, want []int64) {
				require.Len(t, refs, len(want))
				for j, ref := range refs {
					require.Equal(t, want[j], result.Rows[ref])
				}
			}
			check(slot.Before, expected[max(0, pos-7):pos])
			check(slot.After, expected[pos+1:min(len(expected), pos+8)])
		}
	}
	checkStringReader(ctx, s, node, name+"str")
	if os.Getenv("MILVUS_NEIGHBOR_BENCH") == "1" {
		benchmarkReader(t, ctx, node, name, expected)
	}
	checkSnapshot(ctx, s, node, name, expected[len(expected)-1])
}

// Interleave the paths and alternate the first reader to limit cache bias.
func benchmarkReader(t *testing.T, ctx context.Context, node *proxy.Proxy, name string, expected []int64) {
	defer mlog.SetLevel(mlog.GetLevel())
	mlog.SetLevel(mlog.WarnLevel)
	const samples = 30
	for _, count := range []int{1, 4, 8} {
		ids := make([]int64, count)
		for i := range ids {
			ids[i] = expected[(i+1)*len(expected)/(count+1)]
		}
		modes := [...]string{"bounded", "serial", "parallel", "auto"}
		var timings [4][]time.Duration
		var stats [4]proxy.NeighborReadStats
		for i := -3; i < samples; i++ {
			var first *neighbors.Result[int64]
			for j := 0; j < len(modes); j++ {
				path := (i + j + len(modes)) % len(modes)
				start := time.Now()
				result, _, m, err := node.ReadNeighborsForTest(ctx, name, integration.Int64Field, ids, modes[path], nil)
				elapsed := time.Since(start)
				require.NoError(t, err)
				if j == 0 {
					first = result
				} else {
					require.Equal(t, first, result)
				}
				if i >= 0 {
					timings[path] = append(timings[path], elapsed)
					stats[path].Calls += m.Calls
					stats[path].Rows += m.Rows
					stats[path].Bytes += m.Bytes
				}
			}
		}
		for path, d := range timings {
			slices.Sort(d)
			t.Logf("anchors=%d mode=%s n=%d p50=%v p95=%v calls/op=%d rows/op=%d bytes/op=%d", count, modes[path], samples, d[(samples-1)/2], d[(samples*95+99)/100-1], stats[path].Calls/samples, stats[path].Rows/samples, stats[path].Bytes/samples)
		}
	}
}

// Insert a new immediate successor after anchor resolution. Ensure a fresh
// Strong read sees it before allowing the old range and fetch to continue.
func checkSnapshot(ctx context.Context, s *contextSuite, node *proxy.Proxy, name string, last int64) {
	t := s.T()
	const pk = integration.Int64Field
	const added = 5000
	var inserted bool
	write := func() {
		client := s.Cluster.MilvusClient
		res, err := client.Insert(ctx, &milvuspb.InsertRequest{CollectionName: name, NumRows: 1, HashKeys: integration.GenerateHashKeys(1),
			FieldsData: []*schemapb.FieldData{
				integration.NewInt64FieldDataWithStart(pk, 1, added),
				integration.NewInt64FieldDataWithStart("topic", 1, 0),
				integration.NewInt64FieldDataWithStart("stamp", 1, last%11),
				integration.NewInt64FieldDataWithStart("priority", 1, last%3),
				integration.NewFloatVectorFieldData(integration.FloatVecField, 1, 16),
			}})
		require.NoError(t, merr.CheckRPCCall(res, err))
		fresh, err := client.Query(ctx, &milvuspb.QueryRequest{CollectionName: name, Expr: pk + " == 5000", OutputFields: []string{pk}, ConsistencyLevel: commonpb.ConsistencyLevel_Strong})
		require.NoError(t, merr.CheckRPCCall(fresh, err))
		require.Len(t, fresh.FieldsData, 1)
		require.Equal(t, []int64{added}, fresh.FieldsData[0].GetScalars().GetLongData().GetData())
		inserted = true
	}
	old, projection, _, err := node.ReadNeighborsForTest(ctx, name, pk, []int64{last}, "auto", write)
	require.NoError(t, err)
	require.True(t, inserted)
	require.True(t, old.Slots[0].Found)
	require.Empty(t, old.Slots[0].After)
	fresh, next, _, err := node.ReadNeighborsForTest(ctx, name, pk, []int64{last}, "auto", nil)
	require.NoError(t, err)
	require.Greater(t, next.SessionTs, projection.SessionTs)
	require.Len(t, fresh.Slots[0].After, 1)
	require.Equal(t, int64(added), fresh.Rows[fresh.Slots[0].After[0]])
}

func checkStringReader(ctx context.Context, s *contextSuite, node *proxy.Proxy, name string) {
	t := s.T()
	schema := integration.ConstructSchema(name, 16, false)
	schema.Fields[0].Name = "uid"
	schema.Fields = append(schema.Fields, &schemapb.FieldSchema{Name: "topic"}, &schemapb.FieldSchema{Name: "stamp"})
	for _, f := range schema.Fields {
		if f.Name == integration.FloatVecField {
			continue
		}
		f.DataType = schemapb.DataType_VarChar
		f.TypeParams = []*commonpb.KeyValuePair{{Key: "max_length", Value: "128"}}
	}
	data, err := proto.Marshal(schema)
	require.NoError(t, err)
	client := s.Cluster.MilvusClient
	require.NoError(t, merr.CheckRPCCall(client.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{CollectionName: name, Schema: data, ShardsNum: 2})))
	require.NoError(t, merr.CheckRPCCall(client.CreateIndex(ctx, &milvuspb.CreateIndexRequest{CollectionName: name, FieldName: integration.FloatVecField, IndexName: "_default", ExtraParams: integration.ConstructIndexParam(16, integration.IndexFaissIvfFlat, metric.IP)})))
	s.WaitForIndexBuilt(ctx, name, integration.FloatVecField)
	require.NoError(t, merr.CheckRPCCall(client.LoadCollection(ctx, &milvuspb.LoadCollectionRequest{CollectionName: name})))
	s.WaitForLoad(ctx, name)
	column := func(field string, values ...string) *schemapb.FieldData {
		return &schemapb.FieldData{FieldName: field, Type: schemapb.DataType_VarChar, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: values}}}}}
	}
	const key = "b\" or true or \""
	const topic = "topic\\\""
	require.NoError(t, merr.CheckRPCCall(client.Insert(ctx, &milvuspb.InsertRequest{CollectionName: name, NumRows: 4, HashKeys: integration.GenerateHashKeys(4),
		FieldsData: []*schemapb.FieldData{column("uid", "a", key, "c", "d"), column("topic", topic, topic, topic, "other"), column("stamp", "x", "x", "y", "x"), integration.NewFloatVectorFieldData(integration.FloatVecField, 4, 16)}})))
	result, calls, err := node.ReadStringNeighborsForTest(ctx, name, []string{key, key, "missing"})
	require.NoError(t, err)
	require.Equal(t, 4, calls)
	require.Equal(t, []string{"a", "c"}, result.Rows)
	require.Equal(t, result.Slots[0], result.Slots[1])
	require.False(t, result.Slots[2].Found)
}

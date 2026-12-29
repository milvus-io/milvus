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
	"cmp"
	"context"
	"os"
	"os/exec"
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
	"github.com/milvus-io/milvus/internal/util/streamingutil/cchannel"
	"github.com/milvus-io/milvus/internal/views/queryclient"
	"github.com/milvus-io/milvus/internal/views/queryclient/resolver"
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
	if os.Getenv("MILVUS_NEIGHBOR_SCALE") == "trace" {
		s.trace = traceFixture
	}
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
	if s.trace != nil {
		runAgentTrace(ctx, s, node, name)
		return
	}
	if s.large {
		runScale(ctx, s, node, name)
		return
	}
	checkContextRPC(ctx, s, name, expected)
	mid := len(expected) / 2
	ids := []int64{expected[mid], expected[mid+1], expected[0], expected[len(expected)-1], expected[mid], 42, 999999}
	// Move a second sealed segment after resolving the anchors. The range
	// and projection reads must survive the change in physical ownership.
	move := func() {
		source := s.Cluster.DefaultQueryNode().GetNodeID()
		for _, qn := range s.Cluster.GetAllQueryNodes() {
			if target := qn.GetNodeID(); target != source {
				s.moveTraceSegment(ctx, source, target)
				return
			}
		}
		t.Fatal("missing second QueryNode")
	}
	result, projection, stats, err := node.ReadNeighborsForTest(ctx, name, integration.Int64Field, ids, move)
	require.NoError(t, err)
	require.NotZero(t, projection.GetSessionTs())
	require.Equal(t, 1+4*2+1, stats.Calls)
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
	checkStringReader(ctx, s, name+"str")
	// Exercise the single-sequence native plan as well as the mixed-order ranges.
	ordered := slices.Clone(expected)
	slices.SortFunc(ordered, func(a, b int64) int { return cmp.Or(cmp.Compare(a%11, b%11), cmp.Compare(a, b)) })
	anchors := ordered[mid : mid+2]
	batch, _, stats, err := node.ReadNativeNeighborsForTest(ctx, name, integration.Int64Field, anchors)
	require.NoError(t, err)
	require.Equal(t, 3, stats.Calls)
	require.Len(t, batch.Slots, 2)
	for i, slot := range batch.Slots {
		pos := mid + i
		require.True(t, slot.Found)
		require.Equal(t, anchors[i], slot.ID)
		require.Len(t, slot.Before, 7)
		require.Len(t, slot.After, 7)
		for j := range 7 {
			require.Equal(t, ordered[pos-7+j], batch.Rows[slot.Before[j]])
			require.Equal(t, ordered[pos+1+j], batch.Rows[slot.After[j]])
		}
	}
	checkSnapshot(ctx, s, node, name, expected[len(expected)-1])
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
		res, err := client.Insert(ctx, &milvuspb.InsertRequest{
			CollectionName: name, NumRows: 1, HashKeys: integration.GenerateHashKeys(1),
			FieldsData: []*schemapb.FieldData{
				integration.NewInt64FieldDataWithStart(pk, 1, added),
				integration.NewInt64FieldDataWithStart("topic", 1, 0),
				integration.NewInt64FieldDataWithStart("stamp", 1, last%11),
				integration.NewInt64FieldDataWithStart("priority", 1, last%3),
				integration.NewFloatVectorFieldData(integration.FloatVecField, 1, 16),
			},
		})
		require.NoError(t, merr.CheckRPCCall(res, err))
		fresh, err := client.Query(ctx, &milvuspb.QueryRequest{CollectionName: name, Expr: pk + " == 5000", OutputFields: []string{pk}, ConsistencyLevel: commonpb.ConsistencyLevel_Strong})
		require.NoError(t, merr.CheckRPCCall(fresh, err))
		require.Len(t, fresh.FieldsData, 1)
		require.Equal(t, []int64{added}, fresh.FieldsData[0].GetScalars().GetLongData().GetData())
		inserted = true
	}
	old, projection, _, err := node.ReadNeighborsForTest(ctx, name, pk, []int64{last}, write)
	require.NoError(t, err)
	require.True(t, inserted)
	require.True(t, old.Slots[0].Found)
	require.Empty(t, old.Slots[0].After)
	fresh, next, _, err := node.ReadNeighborsForTest(ctx, name, pk, []int64{last}, nil)
	require.NoError(t, err)
	require.Greater(t, next.SessionTs, projection.SessionTs)
	require.Len(t, fresh.Slots[0].After, 1)
	require.Equal(t, int64(added), fresh.Rows[fresh.Slots[0].After[0]])

	// The old snapshot must still return the deleted row, including its
	// projected fields, even after a flush and a fresh Strong read.
	remove := func() {
		client := s.Cluster.MilvusClient
		expr := pk + " == 5000"
		deleted, err := client.Delete(ctx, &milvuspb.DeleteRequest{CollectionName: name, Expr: expr})
		require.NoError(t, merr.CheckRPCCall(deleted, err))
		require.EqualValues(t, 1, deleted.GetDeleteCnt())
		f, err := client.Flush(ctx, &milvuspb.FlushRequest{CollectionNames: []string{name}})
		require.NoError(t, merr.CheckRPCCall(f, err))
		s.WaitForFlush(ctx, f.GetFlushCollSegIDs()[name].GetData(), f.GetCollFlushTs()[name], "", name)
		visible, err := client.Query(ctx, &milvuspb.QueryRequest{CollectionName: name, Expr: expr, OutputFields: []string{pk}, ConsistencyLevel: commonpb.ConsistencyLevel_Strong})
		require.NoError(t, merr.CheckRPCCall(visible, err))
		require.Len(t, visible.FieldsData, 1)
		require.Empty(t, visible.FieldsData[0].GetScalars().GetLongData().GetData())
	}
	pinned, prior, _, err := node.ReadNeighborsForTest(ctx, name, pk, []int64{last}, remove)
	require.NoError(t, err)
	require.Equal(t, fresh, pinned)
	require.Equal(t, next.FieldsData[0].GetScalars().GetLongData().Data, prior.FieldsData[0].GetScalars().GetLongData().Data)
	current, after, _, err := node.ReadNeighborsForTest(ctx, name, pk, []int64{last}, nil)
	require.NoError(t, err)
	require.Greater(t, after.SessionTs, prior.SessionTs)
	require.Equal(t, old, current)

	compact := func() {
		client := s.Cluster.MilvusClient
		desc, err := client.DescribeCollection(ctx, &milvuspb.DescribeCollectionRequest{CollectionName: name})
		require.NoError(t, merr.CheckRPCCall(desc, err))
		job, err := client.ManualCompaction(ctx, &milvuspb.ManualCompactionRequest{CollectionID: desc.GetCollectionID(), TargetSize: paramtable.Get().DataCoordCfg.SegmentMaxSize.GetAsInt64()})
		require.NoError(t, merr.CheckRPCCall(job, err))
		require.Eventually(t, func() bool {
			state, err := client.GetCompactionState(ctx, &milvuspb.GetCompactionStateRequest{CompactionID: job.GetCompactionID()})
			return merr.CheckRPCCall(state, err) == nil && state.GetState() == commonpb.CompactionState_Completed && state.GetCompletedPlanNo() > 0
		}, 90*time.Second, time.Second)
	}
	compacted, _, _, err := node.ReadNeighborsForTest(ctx, name, pk, []int64{last}, compact)
	require.NoError(t, err)
	require.Equal(t, current, compacted)

	// End the fixture with a worker loss. An error must not expose partial rows.
	bounded, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	crashed := false
	recovered, fields, _, err := node.ReadNeighborsForTest(bounded, name, pk, []int64{last}, func() {
		var exitErr *exec.ExitError
		require.ErrorAs(t, s.Cluster.DefaultQueryNode().Kill(), &exitErr)
		crashed = true
	})
	require.True(t, crashed)
	if err != nil {
		require.Nil(t, recovered)
		require.Nil(t, fields)
		t.Logf("atomic failure after worker loss: %v", err)
		return
	}
	require.Equal(t, current, recovered)
	require.NotNil(t, fields)
}

func checkStringReader(ctx context.Context, s *contextSuite, name string) {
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
	require.NoError(t, merr.CheckRPCCall(client.Insert(ctx, &milvuspb.InsertRequest{
		CollectionName: name, NumRows: 4, HashKeys: integration.GenerateHashKeys(4),
		FieldsData: []*schemapb.FieldData{column("uid", "a", key, "c", "d"), column("topic", topic, topic, topic, "other"), column("stamp", "x", "x", "y", "x"), integration.NewFloatVectorFieldData(integration.FloatVecField, 4, 16)},
	})))
	checkStringContextRPC(ctx, s, name, key, topic)
}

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
	"fmt"
	"net"
	"runtime/metrics"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/proxy"
	"github.com/milvus-io/milvus/internal/proxy/dql"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
	"github.com/milvus-io/milvus/tests/integration"
)

const (
	tracePK    = integration.Int64Field
	traceWidth = 200
)

// Interleave two tenants, 50 sessions each, and two agents per session.
// Primary keys break sequence ties. There is a gap between successive pairs.
type traceStep struct {
	id, tenant, session, agent, seq int64
	status, name                    string
}

func traceAt(id int64) traceStep {
	group, pos := id%traceWidth, id/traceWidth
	status, name := "success", "call"
	switch pos % 5 {
	case 4:
		status, name = "failed", "tool_error"
	case 0:
		name = "retry"
	}
	return traceStep{id, group / 100, group % 100 / 2, group % 2, pos / 2 * 10, status, name}
}

func traceFixture(ctx context.Context, s *contextSuite, name string) {
	client := s.Cluster.MilvusClient
	t := s.T()
	schema := integration.ConstructSchema(name, 16, false)
	for _, f := range []string{"tenant_id", "session_id", "agent_id", "seq"} {
		schema.Fields = append(schema.Fields, &schemapb.FieldSchema{Name: f, DataType: schemapb.DataType_Int64})
	}
	for _, f := range []string{"status", "name"} {
		schema.Fields = append(schema.Fields, &schemapb.FieldSchema{Name: f, DataType: schemapb.DataType_VarChar, TypeParams: []*commonpb.KeyValuePair{{Key: "max_length", Value: "64"}}})
	}
	data, err := proto.Marshal(schema)
	require.NoError(t, err)
	require.NoError(t, merr.CheckRPCCall(client.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{CollectionName: name, Schema: data, ShardsNum: 2, Properties: []*commonpb.KeyValuePair{{Key: common.CollectionAutoCompactionKey, Value: "false"}}})))
	insert := func(start, end int) {
		n := (end - start) * traceWidth
		ids := integration.NewInt64FieldDataWithStart(tracePK, n, int64(start*traceWidth))
		cols := []*schemapb.FieldData{ids}
		for _, f := range []string{"tenant_id", "session_id", "agent_id", "seq"} {
			cols = append(cols, integration.NewInt64FieldData(f, n))
		}
		status, names := make([]string, n), make([]string, n)
		for i, id := range ids.GetScalars().GetLongData().Data {
			x := traceAt(id)
			for j, v := range []int64{x.tenant, x.session, x.agent, x.seq} {
				cols[j+1].GetScalars().GetLongData().Data[i] = v
			}
			status[i], names[i] = x.status, x.name
		}
		for f, values := range map[string][]string{"status": status, "name": names} {
			cols = append(cols, &schemapb.FieldData{FieldName: f, Type: schemapb.DataType_VarChar, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: values}}}}})
		}
		cols = append(cols, integration.NewFloatVectorFieldData(integration.FloatVecField, n, 16))
		require.NoError(t, merr.CheckRPCCall(client.Insert(ctx, &milvuspb.InsertRequest{CollectionName: name, NumRows: uint32(n), HashKeys: integration.GenerateHashKeys(n), FieldsData: cols})))
	}
	for _, span := range [][2]int{{0, 200}, {200, 400}, {400, 500}} {
		insert(span[0], span[1])
		f, err := client.Flush(ctx, &milvuspb.FlushRequest{CollectionNames: []string{name}})
		require.NoError(t, merr.CheckRPCCall(f, err))
		s.WaitForFlush(ctx, f.GetFlushCollSegIDs()[name].GetData(), f.GetCollFlushTs()[name], "", name)
	}
	require.NoError(t, merr.CheckRPCCall(client.CreateIndex(ctx, &milvuspb.CreateIndexRequest{CollectionName: name, FieldName: integration.FloatVecField, IndexName: "_default", ExtraParams: integration.ConstructIndexParam(16, integration.IndexFaissIvfFlat, metric.IP)})))
	s.WaitForIndexBuilt(ctx, name, integration.FloatVecField)
	require.NoError(t, merr.CheckRPCCall(client.LoadCollection(ctx, &milvuspb.LoadCollectionRequest{CollectionName: name})))
	s.WaitForLoad(ctx, name)
	s.splitTraceSegments(ctx, name)
	insert(500, 512)
	require.NoError(t, merr.CheckRPCCall(client.Delete(ctx, &milvuspb.DeleteRequest{CollectionName: name, Expr: tracePK + " in [99600,100200]"})))
	s.check(ctx, s, name, nil)
}

// The test-only Query adapter pins the independent reads to the exact T
// returned by QueryContext. A plain Strong Query would pick a newer T.
type traceService struct{ *proxy.Proxy }

func (s *traceService) Query(ctx context.Context, q *milvuspb.QueryRequest) (*milvuspb.QueryResults, error) {
	ctx, err := proxy.PrivilegeInterceptorWithMetaCache(s.GetMetaCache)(ctx, q)
	if err != nil {
		return nil, err
	}
	ctx = dql.WithQuerySnapshot(ctx, q.GuaranteeTimestamp)
	if q.QueryParams[0].Key != dql.OrderByFieldsKey {
		ctx = dql.WithCompleteShardRead(ctx)
	}
	return s.Proxy.Query(ctx, q)
}

type traceTraffic struct{ calls, up, down atomic.Int64 }

func (*traceTraffic) TagRPC(c context.Context, _ *stats.RPCTagInfo) context.Context   { return c }
func (*traceTraffic) TagConn(c context.Context, _ *stats.ConnTagInfo) context.Context { return c }
func (*traceTraffic) HandleConn(context.Context, stats.ConnStats)                     {}
func (m *traceTraffic) HandleRPC(_ context.Context, event stats.RPCStats) {
	switch e := event.(type) {
	case *stats.OutPayload:
		m.calls.Add(1)
		m.up.Add(int64(e.WireLength))
	case *stats.InPayload:
		m.down.Add(int64(e.WireLength))
	}
}

func traceClient(s *contextSuite, node *proxy.Proxy) (milvuspb.MilvusServiceClient, *traceTraffic, func()) {
	listener := bufconn.Listen(1 << 20)
	server := grpc.NewServer()
	milvuspb.RegisterMilvusServiceServer(server, &traceService{node})
	go func() { _ = server.Serve(listener) }()
	meter := &traceTraffic{}
	conn, err := grpc.NewClient("passthrough:///trace", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithStatsHandler(meter), grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
	require.NoError(s.T(), err)
	return milvuspb.NewMilvusServiceClient(conn), meter, func() { conn.Close(); server.Stop(); listener.Close() }
}

func traceLong(cols []*schemapb.FieldData, name string) []int64 {
	for _, c := range cols {
		if c.FieldName == name {
			return c.GetScalars().GetLongData().GetData()
		}
	}
	return nil
}

func traceValues(cols []*schemapb.FieldData) ([]traceStep, error) {
	ids := traceLong(cols, tracePK)
	seq := traceLong(cols, "seq")
	var status, names []string
	for _, c := range cols {
		switch c.FieldName {
		case "name":
			names = c.GetScalars().GetStringData().GetData()
		case "status":
			status = c.GetScalars().GetStringData().GetData()
		}
	}
	if len(cols) != 4 || len(seq) != len(ids) || len(status) != len(ids) || len(names) != len(ids) {
		return nil, fmt.Errorf("incomplete trace projection")
	}
	out := make([]traceStep, len(ids))
	for i, id := range ids {
		x := traceAt(id)
		x.seq, x.status, x.name = seq[i], status[i], names[i]
		out[i] = x
	}
	return out, nil
}

type traceWindows [][2][]traceStep

func traceBatch(ctx context.Context, client milvuspb.MilvusServiceClient, req *milvuspb.QueryContextRequest) (traceWindows, uint64, int, error) {
	res, err := client.QueryContext(ctx, req)
	if err = merr.CheckRPCCall(res, err); err != nil {
		return nil, 0, 0, err
	}
	if res.SessionTs == 0 || !proto.Equal(res.AnchorIds, req.AnchorIds) || len(res.Windows) != len(req.AnchorIds.GetIntId().Data) {
		return nil, 0, 0, fmt.Errorf("bad envelope")
	}
	rows, err := traceValues(res.FieldsData)
	if err != nil {
		return nil, 0, 0, err
	}
	out := make(traceWindows, len(res.Windows))
	for i, w := range res.Windows {
		if !w.Found {
			return nil, 0, 0, fmt.Errorf("anchor %d missing", i)
		}
		for j, refs := range [][]uint32{w.Before, w.After} {
			for _, ref := range refs {
				if int(ref) >= len(rows) {
					return nil, 0, 0, fmt.Errorf("bad row index")
				}
				out[i][j] = append(out[i][j], rows[ref])
			}
		}
	}
	return out, res.SessionTs, len(rows), nil
}

// Resolve the same primary keys once, then read two independent ordered
// projections per anchor. Do not reuse the implementation's seek builder.
func traceBaseline(ctx context.Context, client milvuspb.MilvusServiceClient, req *milvuspb.QueryContextRequest, ts uint64, whole bool) (traceWindows, int, error) {
	ids := req.AnchorIds.GetIntId().Data
	values := make([]string, len(ids))
	for i, id := range ids {
		values[i] = fmt.Sprint(id)
	}
	base := &milvuspb.QueryRequest{DbName: "default", CollectionName: req.CollectionName, ConsistencyLevel: commonpb.ConsistencyLevel_Strong, GuaranteeTimestamp: ts, ExprTemplateValues: req.ExprTemplateValues}
	lookup := proto.Clone(base).(*milvuspb.QueryRequest)
	lookup.Expr = req.ScopeFilter + " and " + tracePK + " in [" + strings.Join(values, ",") + "]"
	lookup.OutputFields = []string{tracePK, "session_id", "agent_id", "seq", "tenant_id"}
	lookup.QueryParams = []*commonpb.KeyValuePair{{Key: "limit", Value: "8193"}}
	anchors, err := client.Query(ctx, lookup)
	if err = merr.CheckRPCCall(anchors, err); err != nil {
		return nil, 0, err
	}
	index := map[int64]int{}
	for i, id := range traceLong(anchors.FieldsData, tracePK) {
		index[id] = i
	}
	if len(index) != len(ids) {
		return nil, 0, fmt.Errorf("anchor mismatch")
	}
	out := make(traceWindows, len(ids))
	g, ctx := errgroup.WithContext(ctx)
	g.SetLimit(4)
	if whole {
		// Diagnostic only: bounded full projections once per distinct timeline.
		// Neither production routing nor a fused QueryNode scan is used here.
		groups := map[[2]int64][]int{}
		for i, id := range ids {
			j, ok := index[id]
			if !ok {
				return nil, 0, fmt.Errorf("unknown anchor")
			}
			k := [2]int64{traceLong(anchors.FieldsData, "session_id")[j], traceLong(anchors.FieldsData, "agent_id")[j]}
			groups[k] = append(groups[k], i)
		}
		var returned atomic.Int64
		for key, positions := range groups {
			g.Go(func() error {
				q := proto.Clone(base).(*milvuspb.QueryRequest)
				q.Expr = fmt.Sprintf("%s and session_id == %d and agent_id == %d", req.ScopeFilter, key[0], key[1])
				q.QueryParams = []*commonpb.KeyValuePair{{Key: "limit", Value: "8193"}}
				q.OutputFields = req.OutputFields
				result, err := client.Query(ctx, q)
				if err = merr.CheckRPCCall(result, err); err != nil {
					return err
				}
				rows, err := traceValues(result.FieldsData)
				if err != nil {
					return err
				}
				if len(rows) > 8192 {
					return fmt.Errorf("group exceeds scan budget")
				}
				returned.Add(int64(len(rows)))
				slices.SortFunc(rows, func(a, b traceStep) int {
					if a.seq != b.seq {
						return int(a.seq - b.seq)
					}
					return int(a.id - b.id)
				})
				offsets := map[int64]int{}
				for j, x := range rows {
					offsets[x.id] = j
				}
				for _, i := range positions {
					j, ok := offsets[ids[i]]
					if !ok {
						return fmt.Errorf("missing anchor")
					}
					out[i] = [2][]traceStep{slices.Clone(rows[max(0, j-3):j]), slices.Clone(rows[j+1 : min(len(rows), j+4)])}
				}
				return nil
			})
		}
		if err := g.Wait(); err != nil {
			return nil, 0, err
		}
		return out, len(ids) + int(returned.Load()), nil
	}
	for i, id := range ids {
		for side := 0; side < 2; side++ {
			g.Go(func() error {
				j, ok := index[id]
				if !ok {
					return fmt.Errorf("unknown anchor")
				}
				seq := traceLong(anchors.FieldsData, "seq")[j]
				session := traceLong(anchors.FieldsData, "session_id")[j]
				agent := traceLong(anchors.FieldsData, "agent_id")[j]
				op, dir := ">", ":asc"
				if side == 0 {
					op, dir = "<", ":desc"
				}
				q := proto.Clone(base).(*milvuspb.QueryRequest)
				q.Expr = fmt.Sprintf("%s and session_id == %d and agent_id == %d and (seq %s %d or (seq == %d and %s %s %d))", req.ScopeFilter, session, agent, op, seq, seq, tracePK, op, id)
				q.QueryParams = []*commonpb.KeyValuePair{{Key: dql.OrderByFieldsKey, Value: "seq" + dir + "," + tracePK + dir}, {Key: "limit", Value: "3"}}
				q.OutputFields = req.OutputFields
				result, err := client.Query(ctx, q)
				if err = merr.CheckRPCCall(result, err); err != nil {
					return err
				}
				rows, err := traceValues(result.FieldsData)
				if err != nil {
					return err
				}
				if side == 0 {
					slices.Reverse(rows)
				}
				out[i][side] = rows
				return nil
			})
		}
	}
	if err := g.Wait(); err != nil {
		return nil, 0, err
	}
	count := len(ids)
	for _, w := range out {
		count += len(w[0]) + len(w[1])
	}
	return out, count, nil
}

func traceCase(name string, n int, clustered bool) (*milvuspb.QueryContextRequest, traceWindows) {
	ids := make([]int64, n)
	want := make(traceWindows, n)
	for i := range ids {
		group, pos := i, 499
		if clustered {
			group, pos = 0, 499-i*5
		}
		ids[i] = int64(pos*traceWidth + group)
		var visible []traceStep
		for k := 0; k < 512; k++ {
			id := int64(k*traceWidth + group)
			if id != 99600 && id != 100200 {
				visible = append(visible, traceAt(id))
			}
		}
		slices.SortFunc(visible, func(a, b traceStep) int {
			if a.seq != b.seq {
				return int(a.seq - b.seq)
			}
			return int(a.id - b.id)
		})
		j := slices.IndexFunc(visible, func(x traceStep) bool { return x.id == ids[i] && x.status == "failed" })
		want[i] = [2][]traceStep{visible[j-3 : j], visible[j+1 : j+4]}
	}
	req := &milvuspb.QueryContextRequest{
		DbName: "default", CollectionName: name, ConsistencyLevel: commonpb.ConsistencyLevel_Strong.Enum(),
		AnchorIds:   &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: ids}}},
		ScopeFilter: "tenant_id == {tenant}", ExprTemplateValues: map[string]*schemapb.TemplateValue{"tenant": {Val: &schemapb.TemplateValue_Int64Val{Int64Val: 0}}},
		PartitionBy: []string{"tenant_id", "session_id", "agent_id"},
		OrderBy:     []*milvuspb.ContextOrderKey{{Field: "seq"}, {Field: tracePK}},
		Before:      3, After: 3, OutputFields: []string{tracePK, "seq", "name", "status"},
	}
	return req, want
}

// Sample the Go heap of the combined client/Proxy process. This deliberately
// excludes native segment memory and remote nodes.
func traceHeap() func() uint64 {
	sample := []metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}}
	metrics.Read(sample)
	peak := sample[0].Value.Uint64()
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		tick := time.NewTicker(5 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-tick.C:
				metrics.Read(sample)
				peak = max(peak, sample[0].Value.Uint64())
			case <-stop:
				return
			}
		}
	}()
	return func() uint64 { close(stop); <-done; metrics.Read(sample); return max(peak, sample[0].Value.Uint64()) }
}

func runAgentTrace(ctx context.Context, s *contextSuite, node *proxy.Proxy, name string) {
	t := s.T()
	defer mlog.SetLevel(mlog.GetLevel())
	mlog.SetLevel(mlog.WarnLevel)
	client, meter, closeClient := traceClient(s, node)
	defer closeClient()
	type scenario struct {
		n         int
		clustered bool
	}
	cases := []scenario{{1, true}, {10, true}, {10, false}, {100, true}, {100, false}}
	for round := 0; round <= 30; round++ {
		if round > 0 {
			slices.Reverse(cases)
		}
		for _, c := range cases {
			req, want := traceCase(name, c.n, c.clustered)
			var ts uint64
			modes := []string{"batch", "independent", "whole"}
			if round%2 == 0 {
				slices.Reverse(modes[1:])
			}
			for _, mode := range modes {
				meter.calls.Store(0)
				meter.up.Store(0)
				meter.down.Store(0)
				var got traceWindows
				var count int
				var err error
				stop := traceHeap()
				start := time.Now()
				if mode == "batch" {
					got, ts, count, err = traceBatch(ctx, client, req)
				} else {
					got, count, err = traceBaseline(ctx, client, req, ts, mode == "whole")
				}
				elapsed := time.Since(start)
				peak := stop()
				require.NoError(t, err)
				require.Equal(t, want, got)
				calls := int64(1)
				switch mode {
				case "independent":
					calls += int64(c.n * 2)
				case "whole":
					if c.clustered {
						calls++
					} else {
						calls += int64(c.n)
					}
				}
				require.Equal(t, calls, meter.calls.Load())
				t.Logf("AGENT round=%d n=%d clustered=%t mode=%s ts=%d ns=%d calls=%d up=%d down=%d rows=%d heap=%d", round, c.n, c.clustered, mode, ts, elapsed.Nanoseconds(), calls, meter.up.Load(), meter.down.Load(), count, peak)
			}
		}
	}
}

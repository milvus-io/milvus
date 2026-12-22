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

package pklookup

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/metadata"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/tests/integration"
)

func (s *dispatchSuite) TestReadBaseline() { s.runReads(true) }

func (s *dispatchSuite) TestReadTransition() { s.runReads(false) }

func (s *dispatchSuite) runReads(baseline bool) {
	for _, pk := range []schemapb.DataType{schemapb.DataType_Int64, schemapb.DataType_VarChar} {
		for _, rows := range []int{3, 1} {
			s.Run(fmt.Sprintf("%s_%d", pk, rows), func() {
				s.runCase(dispatchCase{rows: rows, baseline: baseline, read: &readCase{pk: pk, rows: rows}})
			})
		}
	}
}

type readCase struct {
	pk    schemapb.DataType
	rows  int
	stage mutationStage
}

func varchar(name string) *schemapb.FieldSchema {
	return &schemapb.FieldSchema{
		Name: name, DataType: schemapb.DataType_VarChar,
		TypeParams: []*commonpb.KeyValuePair{{Key: "max_length", Value: "32"}},
	}
}

func (r *readCase) schema(name string) *schemapb.CollectionSchema {
	schema := integration.ConstructSchema(name, 8, false)
	if r.pk == schemapb.DataType_VarChar {
		schema.Fields[0] = varchar("pk")
		schema.Fields[0].IsPrimaryKey = true
	}
	schema.Fields[0].Name = "pk"
	schema.Fields = append(schema.Fields,
		&schemapb.FieldSchema{Name: "token", DataType: schemapb.DataType_Int64},
		&schemapb.FieldSchema{Name: "revision", DataType: schemapb.DataType_Int64}, varchar("color"))
	for i, f := range schema.Fields {
		f.FieldID = int64(100 + i)
	}
	return schema
}

func vector(key int64) []float32 {
	v := float32(key)
	return []float32{v, -v, v + 1, v + 2, v + 3, v + 4, v + 5, v + 6}
}

func (r *readCase) fields() []*schemapb.FieldData {
	ids := []int64{30, 10, 20}[:r.rows]
	keys := integration.NewInt64FieldData("pk", r.rows)
	copy(keys.GetScalars().GetLongData().Data, ids)
	if r.pk == schemapb.DataType_VarChar {
		keys = integration.NewVarCharSameFieldData("pk", r.rows, "")
		keys.Type = r.pk
		for i, id := range ids {
			keys.GetScalars().GetStringData().Data[i] = strconv.FormatInt(id, 10)
		}
	}
	tok := integration.NewInt64FieldData("token", r.rows)
	rev := integration.NewInt64FieldData("revision", r.rows)
	color := integration.NewVarCharSameFieldData("color", r.rows, "red")
	color.Type = schemapb.DataType_VarChar
	color.GetScalars().GetStringData().Data[0] = "green"
	vec := integration.NewFloatVectorFieldData(integration.FloatVecField, r.rows, 8)
	for i, id := range ids {
		tok.GetScalars().GetLongData().Data[i] = id * 101
		rev.GetScalars().GetLongData().Data[i] = 1
		copy(vec.GetVectors().GetFloatVector().Data[i*8:], vector(id))
	}
	return []*schemapb.FieldData{keys, vec, tok, rev, color}
}

func (s *dispatchSuite) load(ctx context.Context, name string) {
	status, err := s.Cluster.MilvusClient.LoadCollection(ctx, &milvuspb.LoadCollectionRequest{CollectionName: name})
	s.Require().NoError(merr.CheckRPCCall(status, err))
	s.WaitForLoad(ctx, name)
}

func (s *dispatchSuite) setupRead(ctx context.Context, name string) {
	status, err := s.Cluster.MilvusClient.CreateIndex(ctx, &milvuspb.CreateIndexRequest{
		CollectionName: name, FieldName: integration.FloatVecField, IndexName: "vec_flat",
		ExtraParams: integration.ConstructIndexParam(8, integration.IndexFaissIDMap, "L2"),
	})
	s.Require().NoError(merr.CheckRPCCall(status, err))
	s.WaitForIndexBuilt(ctx, name, integration.FloatVecField)
	s.load(ctx, name)
}

const fullReadLimit = 10

// Query through Proxy. The scalar predicate forces a bitmap retrieve and
// leaves PK selection to FindFirstN. Check every row even during convergence.
func (s *dispatchSuite) queryRows(ctx context.Context, name string, r *readCase, limit int) string {
	trace := strings.ReplaceAll(uuid.NewString(), "-", "")
	ctx = metadata.AppendToOutgoingContext(ctx, "traceparent", "00-"+trace+"-0123456789abcdef-01", "client_request_id", trace)
	expr := "revision == 1"
	if r.stage != originalRows {
		expr = "revision >= 1"
	}
	res, err := s.Cluster.MilvusClient.Query(ctx, &milvuspb.QueryRequest{
		CollectionName: name, ConsistencyLevel: commonpb.ConsistencyLevel_Strong,
		Expr: expr, OutputFields: []string{"pk", "token", "revision", "color", integration.FloatVecField},
		QueryParams: []*commonpb.KeyValuePair{{Key: "limit", Value: strconv.Itoa(limit)}},
	})
	s.Require().NoError(merr.CheckRPCCall(res, err))
	fields := make(map[string]*schemapb.FieldData)
	for _, f := range res.GetFieldsData() {
		fields[f.GetFieldName()] = f
	}
	ids := []int64{10, 20, 30}
	if r.stage == deleted {
		ids = []int64{10, 30}
	}
	if r.rows == 1 {
		ids = []int64{30}
	}
	ids = ids[:min(limit, len(ids))]
	var tokens, revs []int64
	var keys, colors []string
	var vectors []float32
	for _, id := range ids {
		keys = append(keys, strconv.FormatInt(id, 10))
		if id == 10 && r.stage >= updated {
			tokens = append(tokens, 1011)
			revs = append(revs, 2)
			colors = append(colors, "blue")
			vectors = append(vectors, vector(110)...)
			continue
		}
		tokens = append(tokens, id*101)
		revs = append(revs, 1)
		if id == 30 {
			colors = append(colors, "green")
		} else {
			colors = append(colors, "red")
		}
		vectors = append(vectors, vector(id)...)
	}
	if r.pk == schemapb.DataType_Int64 {
		s.Require().Equal(ids, fields["pk"].GetScalars().GetLongData().GetData(), trace)
	} else {
		s.Require().Equal(keys, fields["pk"].GetScalars().GetStringData().GetData(), trace)
	}
	s.Require().Equal(tokens, fields["token"].GetScalars().GetLongData().GetData(), trace)
	s.Require().Equal(revs, fields["revision"].GetScalars().GetLongData().GetData(), trace)
	s.Require().Equal(colors, fields["color"].GetScalars().GetStringData().GetData(), trace)
	s.Require().Equal(vectors, fields[integration.FloatVecField].GetVectors().GetFloatVector().GetData(), trace)
	return trace
}

func (s *dispatchSuite) verifyRead(ctx context.Context, name string, r *readCase, seg *datapb.SegmentInfo, phase, path string, peers ...int64) {
	id := seg.GetID()
	var manifest struct {
		Version int64 `json:"ver"`
	}
	s.Require().NoError(json.Unmarshal([]byte(seg.GetManifestPath()), &manifest))
	s.Require().Positive(manifest.Version)
	expected := append([]int64{id}, peers...)
	s.Require().Eventually(func() bool {
		info, err := s.Cluster.MilvusClient.GetQuerySegmentInfo(ctx, &milvuspb.GetQuerySegmentInfoRequest{CollectionName: name})
		return merr.CheckRPCCall(info, err) == nil && allSealed(info.GetInfos(), expected)
	}, 45*time.Second, 300*time.Millisecond, "unsorted segments %v unavailable for %s", expected, phase)
	s.verifyProbe(ctx, name, r, seg, phase, path, manifest.Version, fullReadLimit)
	if r.rows == 3 && r.stage == originalRows {
		// The first two physical keys are 30 and 10. Both readers must
		// truncate in PK order and return 10 and 20 with their own fields.
		s.verifyProbe(ctx, name, r, seg, phase, path, manifest.Version, 2)
	}
}

func (s *dispatchSuite) verifyProbe(ctx context.Context, name string, r *readCase, seg *datapb.SegmentInfo, phase, path string, version int64, limit int) {
	id := seg.GetID()
	streams := s.Cluster.GetAllStreamingNodes()
	s.Require().Len(streams, 1)
	deadline := time.Now().Add(time.Minute)
	for {
		trace := s.queryRows(ctx, name, r, limit)
		wait, cancel := context.WithTimeout(ctx, 15*time.Second)
		obs, err := s.reads.await(wait, trace, id)
		cancel()
		// The old growing view may still serve a request after the coordinator
		// reports a sealed segment. Allow the full export window for any QN span.
		// Retry only a confirmed SN-only call, never missing or ambiguous traces.
		if err != nil && (phase == "F" || phase == "Baseline") && time.Now().Before(deadline) &&
			s.reads.fromStreamingOnly(trace, streams[0].GetNodeID()) {
			s.T().Logf("handoff trace=%s SN=%d rows verified, waiting for sealed read", trace, streams[0].GetNodeID())
			continue
		}
		s.Require().NoError(err)
		s.T().Logf("%s trace=%s limit=%d DataCoord dataVersion=%d manifest=%d FindFirstN=%+v", phase, trace, limit, seg.GetDataVersion(), version, obs)
		nodes := s.Cluster.GetAllQueryNodes()
		s.Require().Len(nodes, 1)
		s.Require().Equal(nodes[0].GetNodeID(), obs.Node)
		s.Require().Positive(obs.Manifest)
		if limit < r.rows {
			// Proxy also truncates results, so check the native result before reduction.
			s.Require().EqualValues(limit, obs.Returned, trace)
		}
		if obs.Path == path && obs.Manifest == version {
			return
		}
		// Only the old F view is admissible while the published manifest
		// propagates. Never let a reload supply the first proof of I.
		s.Require().True((phase == "I" || phase == "Baseline") && obs.Path == "pk2offset" && obs.Manifest < version && time.Now().Before(deadline),
			"wanted %s at manifest %d, observed %+v", path, version, obs)
	}
}

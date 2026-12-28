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
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/metadata"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/storagev2"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/tests/integration"
	"github.com/milvus-io/milvus/tests/integration/pklookup/observation"
)

func (s *basicSuite) TestReadBaseline() { s.runReads(true) }

func (s *basicSuite) TestReadTransition() { s.runReads(false) }

func (s *dispatchSuite) runReads(baseline bool) {
	for _, pk := range []schemapb.DataType{schemapb.DataType_Int64, schemapb.DataType_VarChar} {
		for _, rows := range []int{3, 1} {
			s.Run(fmt.Sprintf("%s_%d", pk, rows), func() {
				s.runCase(dispatchCase{rows: rows, baseline: baseline, read: &readCase{pk: pk, rows: rows}})
			})
		}
	}
	s.Run("VarChar_lexical", func() {
		s.runCase(dispatchCase{rows: 3, baseline: baseline, read: &readCase{pk: schemapb.DataType_VarChar, rows: 3, lexical: true}})
	})
}

type readCase struct {
	visibleIDs        []int64 // optional live subset, independent of the physical L1 keys
	replay            bool
	lexical           bool
	growingID         int64
	pkField           int64
	flatField, flatID int64
	omitTen, restored bool
	pk                schemapb.DataType
	rows              int
	stage             mutationStage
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

func (r *readCase) orderedIDs() []int64 {
	if r.rows > 3 {
		ids := integration.GenerateInt64Array(r.rows, 0)
		if r.pk == schemapb.DataType_VarChar {
			slices.SortFunc(ids, func(a, b int64) int { return strings.Compare(strconv.FormatInt(a, 10), strconv.FormatInt(b, 10)) })
		}
		return ids
	}
	if r.lexical {
		return []int64{100, 2, 20}
	}
	if r.rows == 1 {
		return []int64{30}
	}
	if r.stage == deleted {
		return []int64{10, 30}
	}
	return []int64{10, 20, 30}
}

func (r *readCase) fields() []*schemapb.FieldData {
	ids := []int64{30, 10, 20}[:min(3, r.rows)]
	if r.rows > 3 {
		ids = integration.GenerateInt64Array(r.rows, 0)
		slices.Reverse(ids)
	}
	if r.lexical {
		ids = []int64{20, 2, 100}
	}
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

const fullReadLimit = 4096

// Query through Proxy. The scalar predicate forces a bitmap retrieve and
// leaves PK selection to FindFirstN. Check every row even during convergence.
func (s *dispatchSuite) queryRows(ctx context.Context, name string, r *readCase, limit int) string {
	trace := strings.ReplaceAll(uuid.NewString(), "-", "")
	res, err := s.fetchRows(ctx, name, r, limit, trace)
	s.Require().NoError(merr.CheckRPCCall(res, err))
	s.assertRows(res, r, limit, trace)
	return trace
}

func (s *dispatchSuite) fetchRows(ctx context.Context, name string, r *readCase, limit int, trace string) (*milvuspb.QueryResults, error) {
	ctx = metadata.AppendToOutgoingContext(ctx, "traceparent", "00-"+trace+"-0123456789abcdef-01", "client_request_id", trace)
	expr := "revision == 1"
	if r.stage != originalRows {
		expr = "revision >= 1"
	}
	return s.Cluster.MilvusClient.Query(ctx, &milvuspb.QueryRequest{
		CollectionName: name, ConsistencyLevel: commonpb.ConsistencyLevel_Strong,
		Expr: expr, OutputFields: []string{"pk", "token", "revision", "color", integration.FloatVecField},
		QueryParams: []*commonpb.KeyValuePair{{Key: "limit", Value: strconv.Itoa(limit)}},
	})
}

func (s *dispatchSuite) assertRows(res *milvuspb.QueryResults, r *readCase, limit int, trace string) {
	fields := make(map[string]*schemapb.FieldData)
	for _, f := range res.GetFieldsData() {
		fields[f.GetFieldName()] = f
	}
	ids := r.orderedIDs()
	if r.visibleIDs != nil {
		ids = r.visibleIDs
	}
	if r.omitTen {
		ids = slices.DeleteFunc(ids, func(id int64) bool { return id == 10 })
	}
	ids = ids[:min(limit, len(ids))]
	var tokens, revs []int64
	var keys, colors []string
	var vectors []float32
	for _, id := range ids {
		keys = append(keys, strconv.FormatInt(id, 10))
		if id == 20 && r.restored {
			tokens = append(tokens, 2022)
			revs = append(revs, 3)
			colors = append(colors, "green")
			vectors = append(vectors, vector(220)...)
			continue
		}
		if id == 10 && r.stage >= updated {
			tokens = append(tokens, 1011)
			revs = append(revs, 2)
			colors = append(colors, "blue")
			vectors = append(vectors, vector(110)...)
			continue
		}
		tokens = append(tokens, id*101)
		revs = append(revs, 1)
		if (r.rows > 3 && id == int64(r.rows-1)) || (r.rows <= 3 && (id == 30 || (r.lexical && id == 20))) {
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
}

func (s *dispatchSuite) verifyGrowing(ctx context.Context, name string, r *readCase) {
	streams := s.Cluster.GetAllStreamingNodes()
	s.Require().Len(streams, 1)
	trace := s.queryRows(ctx, name, r, fullReadLimit)
	wait, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	got, err := s.reads.AwaitGrowing(wait, trace, streams[0].GetNodeID(), int64(r.rows))
	s.Require().NoError(err)
	r.growingID = got.Segment
	if meta := s.segment(name, got.Segment); meta != nil {
		s.T().Logf("G original segment=%d DataCoord dataVersion=%d", got.Segment, meta.GetDataVersion())
	}
	s.T().Logf("G trace=%s limit=%d FindFirstN=[%+v]", trace, fullReadLimit, got)
}

func (s *dispatchSuite) verifyRead(ctx context.Context, name string, r *readCase, seg *datapb.SegmentInfo, phase, path string, peers ...*datapb.SegmentInfo) {
	s.Require().Equal(r.growingID, seg.GetID(), "original growing segment replaced before %s", phase)
	s.T().Logf("%s original segment=%d DataCoord dataVersion=%d manifest=%d", phase, seg.GetID(), seg.GetDataVersion(), manifestVersion(seg))
	nodes := s.Cluster.GetAllQueryNodes()
	s.Require().Len(nodes, 1)
	var ids []int64
	var want []observation.Read
	for i, current := range append([]*datapb.SegmentInfo{seg}, peers...) {
		manifest, err := storagev2.ParseManifestPath(current.GetManifestPath())
		s.Require().NoError(err)
		s.Require().Positive(manifest.ManifestVersion, current.GetManifestPath())
		reader := path
		if i > 0 {
			// The replacement lookup publishes independently of the held build.
			reader = "system_reader"
		}
		rows := int64(r.rows)
		if r.visibleIDs != nil {
			rows = int64(len(r.visibleIDs))
		}
		if r.omitTen {
			rows--
		}
		if r.stage == deleted || r.restored {
			// Key 30 survives on the original L1. Separate L1s own
			// updated key 10 and, after SN replay, restored key 20.
			rows = 1
		}
		ids = append(ids, current.GetID())
		var indexID int64
		if reader == "system_reader" {
			s.Require().Positive(r.pkField)
			indexID = -r.pkField
		}
		want = append(want, observation.Read{
			Node: nodes[0].GetNodeID(), Segment: current.GetID(),
			Manifest: manifest.ManifestVersion, IndexID: indexID, Path: reader, Returned: rows,
		})
	}
	s.Require().Eventually(func() bool {
		info, err := s.Cluster.MilvusClient.GetQuerySegmentInfo(ctx, &milvuspb.GetQuerySegmentInfoRequest{CollectionName: name})
		return merr.CheckRPCCall(info, err) == nil && observation.AllSealed(info.GetInfos(), ids)
	}, remaining(ctx, 45*time.Second), 300*time.Millisecond, "unsorted segments %v unavailable for %s", ids, phase)
	s.verifyProbe(ctx, name, r, phase, want, fullReadLimit)
	if r.rows == 3 && r.stage == originalRows && r.visibleIDs == nil {
		// Check native truncation before Proxy reduction as well as the first two ordered keys.
		want[0].Returned = 2
		s.verifyProbe(ctx, name, r, phase, want, 2)
	}
}

func (s *dispatchSuite) verifyProbe(ctx context.Context, name string, r *readCase, phase string, want []observation.Read, limit int) {
	if phase == "CatalogSwitch" {
		s.Require().Len(want, 1)
	}
	streams := s.Cluster.GetAllStreamingNodes()
	s.Require().Len(streams, 1)
	ctx, cancelProbe := context.WithTimeout(ctx, time.Minute)
	defer cancelProbe()
	deadline, _ := ctx.Deadline()
	for {
		trace := s.queryRows(ctx, name, r, limit)
		wait, cancel := context.WithTimeout(ctx, 15*time.Second)
		if phase == "CatalogSwitch" {
			got, err := s.reads.AwaitCatalogRead(wait, trace, want[0])
			cancel()
			s.Require().NoError(err)
			s.T().Logf("CatalogSwitch trace=%s limit=%d FindFirstN=%+v", trace, limit, got)
			return
		}
		got, ready, err := s.reads.AwaitProbe(wait, trace, want, phase != "Reload")
		cancel()
		// A single growing segment can still serve the initial query during
		// propagation. Never retry a missing segment on a two-segment probe.
		if err != nil && len(want) == 1 && (phase == "F" || phase == "Baseline") && time.Now().Before(deadline) &&
			s.reads.FromStreamingOnly(trace, streams[0].GetNodeID(), want[0].Segment, want[0].Returned) {
			s.T().Logf("handoff trace=%s SN=%d rows verified, waiting for sealed read", trace, streams[0].GetNodeID())
			continue
		}
		s.Require().NoError(err, "phase=%s limit=%d trace=%s expected=%+v", phase, limit, trace, want)
		s.T().Logf("%s trace=%s limit=%d FindFirstN=%+v ready=%t", phase, trace, limit, got, ready)
		if ready {
			return
		}
		s.Require().True(time.Now().Before(deadline), "waiting for %+v, observed %+v", want, got)
	}
}

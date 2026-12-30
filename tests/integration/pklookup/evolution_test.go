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
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/pklookupfixture"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/tests/integration/pklookup/observation"
)

func (s *readSuite) TestPinnedRead() {
	for _, pk := range []schemapb.DataType{schemapb.DataType_Int64, schemapb.DataType_VarChar} {
		s.Run(pk.String(), func() {
			s.runCase(dispatchCase{rows: 3, read: &readCase{pk: pk, rows: 3}, pin: true})
		})
	}
}

func (s *dispatchSuite) startPinned(ctx context.Context, name string, r *readCase, seg *datapb.SegmentInfo, parents ...observation.Read) func() {
	return s.startPinnedFor(ctx, 90*time.Second, name, r, seg, parents...)
}

func (s *dispatchSuite) startPinnedFor(ctx context.Context, timeout time.Duration, name string, r *readCase, seg *datapb.SegmentInfo, parents ...observation.Read) func() {
	// The live expectation changes when a concurrent delete becomes visible.
	snapshot := *r
	r = &snapshot
	dir, err := os.MkdirTemp(s.root, "reader-")
	s.Require().NoError(err)
	trace := strings.ReplaceAll(uuid.NewString(), "-", "")
	req, cancel := context.WithTimeout(ctx, timeout)
	deadline, _ := req.Deadline()
	pin := pklookupfixture.Pin{Dir: dir, Trace: trace, Segment: seg.GetID(), Manifest: manifestVersion(seg), Deadline: deadline}
	path := filepath.Join(s.root, "pin.json")
	s.Require().NoError(pin.Arm(path))
	var res *milvuspb.QueryResults
	var queryErr error
	done := make(chan struct{})
	s.T().Cleanup(func() {
		cancel()
		s.NoError(pin.Release())
		<-done
		s.NoError(os.Remove(path))
	})
	go func() {
		defer close(done)
		res, queryErr = s.fetchRows(req, name, r, fullReadLimit, trace)
	}()
	var h pklookupfixture.Handle
	s.Require().Eventually(func() bool {
		var ok bool
		h, ok = pin.Captured()
		return ok
	}, remaining(req, 20*time.Second), 50*time.Millisecond, "old read was not pinned: %s", trace)
	node := s.Cluster.GetAllQueryNodes()[0]
	s.Require().Equal(node.PID(), h.PID)
	s.Require().Equal(trace, h.Trace)
	s.Require().Equal(pin.Manifest, h.Manifest)
	s.Require().Equal(pin.Segment, h.Segment)
	s.Require().NotEmpty(h.View)
	s.Require().Positive(h.Timestamp)
	s.T().Logf("pinned request %+v", h)
	return func() {
		select {
		case <-done:
			s.FailNow("old query finished before release")
		default:
		}
		s.Require().NoError(req.Err())
		s.verifyManifest(req, seg)
		s.Require().NoError(pin.Release())
		select {
		case <-req.Done():
			s.FailNow("pinned request expired")
			return
		case <-done:
		}
		s.Require().NoError(merr.CheckRPCCall(res, queryErr))
		s.assertRows(res, r, fullReadLimit, trace)
		if len(parents) == 0 {
			parents = []observation.Read{{Node: node.GetNodeID(), Segment: pin.Segment, Manifest: pin.Manifest, Path: "pk2offset", Returned: int64(r.rows)}}
		}
		s.Require().NoError(s.reads.AwaitPinned(req, trace, parents...))
	}
}

func (s *readSuite) TestReplaceFieldDuringBuild() {
	for _, dtype := range []schemapb.DataType{schemapb.DataType_Int64, schemapb.DataType_VarChar} {
		s.Run(dtype.String(), func() { s.runCase(dispatchCase{rows: 3, read: &readCase{pk: dtype, rows: 3}, evolve: true}) })
	}
}

func (s *dispatchSuite) replaceField(ctx context.Context, name string, r *readCase) {
	c := s.Cluster.MilvusClient
	add := func(def *schemapb.ValueField) int64 {
		field := &schemapb.FieldSchema{Name: "extra", DataType: schemapb.DataType_Int64, Nullable: true, DefaultValue: def}
		data, err := proto.Marshal(field)
		s.Require().NoError(err)
		status, err := c.AddCollectionField(ctx, &milvuspb.AddCollectionFieldRequest{CollectionName: name, Schema: data})
		s.Require().NoError(merr.CheckRPCCall(status, err))
		desc, err := c.DescribeCollection(ctx, &milvuspb.DescribeCollectionRequest{CollectionName: name})
		s.Require().NoError(merr.CheckRPCCall(desc, err))
		for _, f := range desc.GetSchema().GetFields() {
			if f.GetName() == "extra" {
				return f.GetFieldID()
			}
		}
		s.FailNow("added field missing")
		return 0
	}
	old := add(nil)
	s.Require().Positive(old)
	s.checkExtra(ctx, name, r, false)
	result, err := c.AlterCollectionSchema(ctx, &milvuspb.AlterCollectionSchemaRequest{
		CollectionName: name, Action: &milvuspb.AlterCollectionSchemaRequest_Action{
			Op: &milvuspb.AlterCollectionSchemaRequest_Action_DropRequest{DropRequest: &milvuspb.AlterCollectionSchemaRequest_DropRequest{
				Identifier: &milvuspb.AlterCollectionSchemaRequest_DropRequest_FieldName{FieldName: "extra"},
			}},
		},
	})
	s.Require().NoError(err)
	s.Require().NotNil(result.GetAlterStatus())
	s.Require().NoError(merr.Error(result.GetAlterStatus()))
	next := add(&schemapb.ValueField{Data: &schemapb.ValueField_LongData{LongData: 77}})
	s.Require().Greater(next, old)
	s.checkReplacement(ctx, name, r)
}

func (s *dispatchSuite) checkReplacement(ctx context.Context, name string, r *readCase) {
	s.checkExtra(ctx, name, r, true)
	// The old nullable field was NULL. Both predicates must bind to the replacement field ID.
	for _, test := range []struct {
		filter string
		want   int64
	}{{"extra == 77", 1}, {"extra is null", 0}} {
		expr := r.predicate(10) + " and " + test.filter
		s.checkCount(ctx, name, expr, test.want)
		s.checkFilteredSearch(ctx, name, r, 10, "red", expr, test.want)
	}
	s.queryRows(ctx, name, r, fullReadLimit)
}

func (s *dispatchSuite) checkExtra(ctx context.Context, name string, r *readCase, present bool) {
	result, err := s.Cluster.MilvusClient.Query(ctx, &milvuspb.QueryRequest{
		CollectionName: name, ConsistencyLevel: commonpb.ConsistencyLevel_Strong, Expr: r.predicate(10), OutputFields: []string{"extra", "token"},
	})
	s.Require().NoError(merr.CheckRPCCall(result, err))
	fields := map[string]*schemapb.FieldData{}
	for _, f := range result.GetFieldsData() {
		fields[f.GetFieldName()] = f
	}
	s.Require().Equal([]int64{1010}, fields["token"].GetScalars().GetLongData().GetData())
	extra := fields["extra"]
	s.Require().NotNil(extra)
	s.Require().Equal([]bool{present}, extra.GetValidData())
	if present {
		s.Require().Equal([]int64{77}, extra.GetScalars().GetLongData().GetData())
	}
}

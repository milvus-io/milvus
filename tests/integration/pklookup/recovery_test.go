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
	"os/exec"
	"path"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	catalog "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/util/pklookupfixture"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/tests/integration/pklookup/observation"
)

func (tc dispatchCase) crash() bool {
	return tc.fault == pklookupfixture.BeforeUpload || tc.fault == pklookupfixture.Uploaded || tc.fault == pklookupfixture.Retrieved
}

func (tc dispatchCase) redispatch() bool {
	return tc.fault == pklookupfixture.BeforeUpload || tc.fault == pklookupfixture.Uploaded || tc.fault == pklookupfixture.Retry || tc.fault == pklookupfixture.Empty
}

func (s *recoverySuite) TestWorkerRecovery() {
	for _, fault := range []string{
		pklookupfixture.BeforeUpload, pklookupfixture.Uploaded, pklookupfixture.Retrieved,
		pklookupfixture.Retry, pklookupfixture.Empty, pklookupfixture.RejectCommit,
	} {
		s.Run(fault, func() {
			s.runCase(dispatchCase{rows: 3, read: &readCase{pk: schemapb.DataType_Int64, rows: 3}, fault: fault})
		})
	}
}

func (s *readSuite) TestLookupBoundary() {
	for _, dtype := range []schemapb.DataType{schemapb.DataType_Int64, schemapb.DataType_VarChar} {
		for _, n := range []int{1023, 1024, 1025} {
			s.Run(fmt.Sprintf("%s_%d", dtype, n), func() {
				s.runCase(dispatchCase{rows: n, read: &readCase{pk: dtype, rows: n}})
			})
		}
	}
}

func (s *readSuite) TestUserIndexRead() {
	for _, holdUser := range []bool{false, true} {
		s.Run(fmt.Sprintf("hold_user_%t", holdUser), func() {
			s.runCase(dispatchCase{rows: 4096, read: &readCase{pk: schemapb.DataType_Int64, rows: 4096}, withUser: true, holdUser: holdUser})
		})
	}
}

func (s *dispatchSuite) exerciseFault(ctx context.Context, name string, pk int64, r *readCase, before *datapb.SegmentInfo, initial physicalData, target pklookupfixture.Target, hit pklookupfixture.Receipt) {
	if target.Fault != pklookupfixture.BeforeUpload && target.Fault != pklookupfixture.Uploaded {
		s.Require().NoError(target.Unmask())
		s.Require().Eventually(target.Injected, remaining(ctx, 30*time.Second), 100*time.Millisecond, "missed %s build=%d", target.Fault, hit.BuildID)
	}
	s.T().Logf("fault=%s pid=%d worker=%d build=%d version=%d", target.Fault, hit.PID, hit.WorkerID, hit.BuildID, hit.IndexVersion)
	if target.Fault == pklookupfixture.RejectCommit {
		current := s.segment(name, hit.SegmentID)
		s.Require().Equal(before.GetManifestPath(), current.GetManifestPath())
		s.Require().Equal(initial, s.verifyL1(ctx, r, pk, current, r.orderedIDs(), &hit))
		s.verifyRead(ctx, name, r, current, "F", "pk2offset")
		return
	}
	if !(dispatchCase{fault: target.Fault}).crash() {
		return
	}
	for _, w := range s.Cluster.GetAllDataNodes() {
		if w.GetNodeID() != hit.WorkerID {
			continue
		}
		s.Require().Equal(hit.PID, w.PID())
		var exit *exec.ExitError
		s.Require().ErrorAs(w.Kill(), &exit)
		s.Require().False(exit.Success())
		survivors := s.Cluster.GetAllDataNodes()
		s.Require().Len(survivors, 1)
		s.Require().NotEqual(hit.WorkerID, survivors[0].GetNodeID())
		s.queryRows(ctx, name, r, fullReadLimit)
		return
	}
	s.FailNow("target DataNode disappeared before crash")
}

func (s *dispatchSuite) dropUserAndVerify(ctx context.Context, name string, r *readCase, pk int64, seg *datapb.SegmentInfo, ids []int64, prior physicalData) {
	c := s.Cluster.MilvusClient
	status, err := c.ReleaseCollection(ctx, &milvuspb.ReleaseCollectionRequest{CollectionName: name})
	s.Require().NoError(merr.CheckRPCCall(status, err))
	status, err = c.DropIndex(ctx, &milvuspb.DropIndexRequest{CollectionName: name, FieldName: "pk", IndexName: "user_sort"})
	s.Require().NoError(merr.CheckRPCCall(status, err))
	indexes, err := c.DescribeIndex(ctx, &milvuspb.DescribeIndexRequest{CollectionName: name})
	s.Require().NoError(merr.CheckRPCCall(indexes, err))
	s.Require().Len(indexes.GetIndexDescriptions(), 1)
	s.Require().Equal("vec_flat", indexes.GetIndexDescriptions()[0].GetIndexName())
	s.load(ctx, name)
	current := s.segment(name, seg.GetID())
	s.Require().NotNil(current)
	s.Require().Equal(summary(seg, -pk).GetBuildId(), summary(current, -pk).GetBuildId())
	s.verifyRead(ctx, name, r, current, "Reload", "system_reader")
	// A dropped user index may still have a physical summary until GC.
	var retained []int64
	for _, idx := range current.GetIndexSummaries() {
		if idx.GetFieldId() == pk && idx.GetIndexId() > 0 {
			s.Require().Contains(prior.indexes, idx.GetIndexId())
			retained = append(retained, idx.GetIndexId())
		}
	}
	now := s.verifyL1(ctx, r, pk, current, ids, nil, retained...)
	for id, index := range prior.indexes {
		if id > 0 && index.entry.FieldID == pk && summary(current, id) == nil {
			delete(prior.indexes, id)
			delete(prior.summaries, id)
		}
	}
	s.Require().Equal(prior, now)
}

func (s *recoverySuite) TestTerminalFailure() {
	const policy = "dataCoord.segmentPKReadyPolicy"
	for _, mode := range []string{"either", "pk_indexed"} {
		s.Run(mode, func() {
			restore := s.Cluster.MustModifyMilvusConfig(map[string]string{policy: mode})
			defer restore()
			previous := s.config[policy]
			defer func() { s.config[policy] = previous }()
			s.config[policy] = mode
			s.runCase(dispatchCase{rows: 3, read: &readCase{pk: schemapb.DataType_Int64, rows: 3}, fault: pklookupfixture.Failed})
		})
	}
}

func (s *dispatchSuite) verifyTerminalFailure(ctx context.Context, name string, pk int64, r *readCase, before *datapb.SegmentInfo, initial physicalData, hit pklookupfixture.Receipt) {
	key := path.Join(s.Cluster.RootPath(), "meta", catalog.BuildSegmentIndexKey(hit.CollectionID, before.GetPartitionID(), hit.SegmentID, hit.BuildID))
	var task indexpb.SegmentIndex
	s.Require().Eventually(func() bool {
		result, err := s.Cluster.EtcdCli.Get(ctx, key)
		return err == nil && len(result.Kvs) == 1 && proto.Unmarshal(result.Kvs[0].Value, &task) == nil && task.GetState() == commonpb.IndexState_Failed
	}, remaining(ctx, 20*time.Second), 100*time.Millisecond, "terminal status missing for build %d", hit.BuildID)
	s.Require().Equal(hit.IndexVersion, task.GetIndexVersion())
	s.verifyTaskIdentity(&task, before, hit)
	s.Require().Contains(task.GetFailReason(), "injected")
	s.Require().Empty(task.GetIndexFileKeys())
	if s.config["dataCoord.segmentPKReadyPolicy"] == "pk_indexed" {
		s.verifyRead(ctx, name, r, before, "F", "pk2offset")
		current := s.segment(name, hit.SegmentID)
		s.Require().Equal(before.GetManifestPath(), current.GetManifestPath())
		s.Require().False(current.GetIsSorted())
		s.Require().Nil(summary(current, -pk))
		s.Require().Equal(initial, s.verifyPhysicalL1(ctx, r, pk, current, r.orderedIDs(), nil, nil))
		s.checkFilters(ctx, name, r)
		return
	}
	var replacement *datapb.SegmentInfo
	s.Require().Eventually(func() bool {
		all, err := s.Cluster.ShowSegmentsWithDB("", name)
		if err != nil {
			return false
		}
		for _, seg := range all {
			if seg.GetIsSorted() && seg.GetState() == commonpb.SegmentState_Flushed && !seg.GetIsInvisible() && seg.GetID() != hit.SegmentID {
				// Sorting can publish the segment before its metadata-only FLAT
				// summary. Snapshot the same replacement only after both are visible.
				if replacement == nil || replacement.GetID() == seg.GetID() {
					replacement = seg
					return r.flatReady(seg)
				}
			}
		}
		return false
	}, remaining(ctx, 90*time.Second), 300*time.Millisecond, "missing sorted replacement or FLAT summary for source %d, index %d", hit.SegmentID, r.flatID)
	s.Require().Equal([]int64{hit.SegmentID}, replacement.GetCompactionFrom())
	physical := s.verifyPhysicalL1(ctx, r, pk, replacement, r.orderedIDs(), nil, nil)
	c := s.Cluster.MilvusClient
	// Verify online takeover before ReleaseCollection can repair a stale view.
	s.Require().Eventually(func() bool {
		view, err := c.GetQuerySegmentInfo(ctx, &milvuspb.GetQuerySegmentInfoRequest{CollectionName: name})
		if merr.CheckRPCCall(view, err) != nil || len(view.GetInfos()) != 1 {
			return false
		}
		seg := view.GetInfos()[0]
		return seg.GetSegmentID() == replacement.GetID() && seg.GetIsSorted() &&
			seg.GetNumRows() == replacement.GetNumOfRows() && seg.GetState() == commonpb.SegmentState_Sealed
	}, remaining(ctx, 45*time.Second), 250*time.Millisecond, "QueryView did not replace %d with %d", hit.SegmentID, replacement.GetID())
	want := []observation.Read{{
		Node: s.Cluster.GetAllQueryNodes()[0].GetNodeID(), Segment: replacement.GetID(), Manifest: manifestVersion(replacement),
		Path: "sorted", Returned: int64(r.rows),
	}}
	s.verifyProbe(ctx, name, r, "SortPublished", want, fullReadLimit)
	s.checkFilters(ctx, name, r)
	status, err := c.ReleaseCollection(ctx, &milvuspb.ReleaseCollectionRequest{CollectionName: name})
	s.Require().NoError(merr.CheckRPCCall(status, err))
	s.load(ctx, name)
	s.verifyProbe(ctx, name, r, "Reload", want, fullReadLimit)
	s.checkFilters(ctx, name, r)
	current := s.segment(name, replacement.GetID())
	s.Require().True(current.GetIsSorted())
	s.Require().Equal(physical, s.verifyPhysicalL1(ctx, r, pk, current, r.orderedIDs(), nil, nil))
}

func (s *readSuite) TestLoadFailure() {
	s.runCase(dispatchCase{rows: 3, read: &readCase{pk: schemapb.DataType_Int64, rows: 3}, rejectLoad: true})
}

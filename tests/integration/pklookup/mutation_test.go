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
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/pklookupfixture"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/tests/integration"
	"github.com/milvus-io/milvus/tests/integration/pklookup/observation"
)

type mutationStage int

const (
	originalRows mutationStage = iota
	updated
	deleted
)

func (s *restartSuite) TestVersionReplay() {
	for _, pk := range []schemapb.DataType{schemapb.DataType_Int64, schemapb.DataType_VarChar} {
		s.Run(pk.String(), func() {
			s.runCase(dispatchCase{rows: 3, read: &readCase{pk: pk, rows: 3, replay: true}, mutation: true})
		})
	}
}

func (s *basicSuite) TestUpdateDeleteDuringBuild() {
	for _, pk := range []schemapb.DataType{schemapb.DataType_Int64, schemapb.DataType_VarChar} {
		for _, mode := range []string{"baseline", "held"} {
			s.Run(pk.String()+"_"+mode, func() {
				s.runCase(dispatchCase{rows: 3, read: &readCase{pk: pk, rows: 3}, mutation: true, baseline: mode == "baseline"})
			})
		}
	}
}

func (r *readCase) key(id int64) any {
	if r.pk == schemapb.DataType_VarChar {
		return strconv.FormatInt(id, 10)
	}
	return id
}

func (r *readCase) predicate(id int64) string { return fmt.Sprintf("pk in [%#v]", r.key(id)) }

func (s *dispatchSuite) checkFilters(ctx context.Context, name string, r *readCase) {
	count := func(expr string, want int64) {
		s.checkCount(ctx, name, expr, want)
	}
	s.T().Logf("checking Strong counts and filtered Search stage=%d collection=%s", r.stage, name)
	total, old, blue, neighbor := int64(r.rows), int64(1), int64(0), int64(1)
	if r.stage >= updated {
		old, blue = 0, 1
	}
	if r.stage == deleted {
		total, neighbor = 2, 0
	}
	count("", total)
	for _, filter := range []string{"token == 1010", "revision == 1", `color == "red"`} {
		count(r.predicate(10)+" and "+filter, old)
	}
	count(r.predicate(20), neighbor)
	search := func(id int64, color string, want int64) {
		expr := r.predicate(id) + fmt.Sprintf(" and color == %q", color)
		s.checkFilteredSearch(ctx, name, r, id, color, expr, want)
	}
	search(10, "red", old)
	search(10, "blue", blue)
	search(20, "red", neighbor)
}

func (s *dispatchSuite) checkCount(ctx context.Context, name, expr string, want int64) {
	s.T().Helper()
	res, err := s.Cluster.MilvusClient.Query(ctx, &milvuspb.QueryRequest{CollectionName: name, ConsistencyLevel: commonpb.ConsistencyLevel_Strong, Expr: expr, OutputFields: []string{"count(*)"}})
	s.Require().NoError(merr.CheckRPCCall(res, err), expr)
	s.Require().Len(res.GetFieldsData(), 1)
	s.Require().Equal([]int64{want}, res.GetFieldsData()[0].GetScalars().GetLongData().GetData(), expr)
}

func (s *dispatchSuite) checkFilteredSearch(ctx context.Context, name string, r *readCase, id int64, color, expr string, want int64) {
	s.T().Helper()
	req := integration.ConstructSearchRequestWithConsistencyLevel("", name, expr, integration.FloatVecField, schemapb.DataType_FloatVector, []string{"token", "revision", "color"}, "L2", map[string]any{}, 1, 8, 5, -1, false, commonpb.ConsistencyLevel_Strong)
	// Query the exact expected vector, including the upserted version.
	vectorID := id
	if color == "blue" {
		vectorID = 110
	}
	payload, err := proto.Marshal(funcutil.Float32VectorsToPlaceholderGroup([][]float32{vector(vectorID)}))
	s.Require().NoError(err)
	req.SearchInput = &milvuspb.SearchRequest_PlaceholderGroup{PlaceholderGroup: payload}
	res, err := s.Cluster.MilvusClient.Search(ctx, req)
	s.Require().NoError(merr.CheckRPCCall(res, err), expr)
	out := res.GetResults()
	s.Require().NotNil(out)
	s.Require().Equal([]int64{want}, out.GetTopks(), expr)
	s.Require().Len(out.GetScores(), int(want), expr)
	ints, strs := out.GetIds().GetIntId().GetData(), out.GetIds().GetStrId().GetData()
	s.Require().EqualValues(want, len(ints)+len(strs), expr)
	if want == 0 {
		return
	}
	s.Require().InDelta(0, out.GetScores()[0], 1e-5, expr)
	if r.pk == schemapb.DataType_Int64 {
		s.Require().Equal([]int64{id}, ints)
	} else {
		s.Require().Equal([]string{strconv.FormatInt(id, 10)}, strs)
	}
	fields := map[string]*schemapb.FieldData{}
	for _, f := range out.GetFieldsData() {
		fields[f.GetFieldName()] = f
	}
	token, rev := id*101, int64(1)
	if color == "blue" {
		token, rev = 1011, 2
	}
	s.Require().Equal([]int64{token}, fields["token"].GetScalars().GetLongData().GetData())
	s.Require().Equal([]int64{rev}, fields["revision"].GetScalars().GetLongData().GetData())
	s.Require().Equal([]string{color}, fields["color"].GetScalars().GetStringData().GetData())
}

func (r *readCase) updatedFields() []*schemapb.FieldData {
	fields := (&readCase{pk: r.pk, rows: 1}).fields()
	if r.pk == schemapb.DataType_Int64 {
		fields[0].GetScalars().GetLongData().Data[0] = 10
	} else {
		fields[0].GetScalars().GetStringData().Data[0] = "10"
	}
	copy(fields[1].GetVectors().GetFloatVector().Data, vector(110))
	fields[2].GetScalars().GetLongData().Data[0] = 1011
	fields[3].GetScalars().GetLongData().Data[0] = 2
	fields[4].GetScalars().GetStringData().Data[0] = "blue"
	return fields
}

func (s *dispatchSuite) mutate(ctx context.Context, name string, r *readCase) map[any]uint64 {
	c := s.Cluster.MilvusClient
	fields := r.updatedFields()
	var times map[any]uint64
	if r.replay {
		// Keep both live keys in the same request as the missing one.
		expr := fmt.Sprintf("pk in [%#v, %#v, %#v]", r.key(10), r.key(10010), r.key(20))
		removed, err := c.Delete(ctx, &milvuspb.DeleteRequest{CollectionName: name, Expr: expr})
		s.Require().NoError(merr.CheckRPCCall(removed, err))
		s.Require().EqualValues(3, removed.GetDeleteCnt())
		s.Require().Positive(removed.GetTimestamp())
		empty, err := c.Query(ctx, &milvuspb.QueryRequest{CollectionName: name, ConsistencyLevel: commonpb.ConsistencyLevel_Strong, Expr: r.predicate(10), OutputFields: []string{"token"}})
		s.Require().NoError(merr.CheckRPCCall(empty, err))
		for _, f := range empty.GetFieldsData() {
			s.Require().Empty(f.GetScalars().GetLongData().GetData())
		}
		inserted, err := c.Insert(ctx, &milvuspb.InsertRequest{CollectionName: name, FieldsData: fields, NumRows: 1, HashKeys: integration.GenerateHashKeys(1)})
		s.Require().NoError(merr.CheckRPCCall(inserted, err))
		s.Require().Greater(inserted.GetTimestamp(), removed.GetTimestamp())
		s.Require().EqualValues(1, inserted.GetInsertCnt())
		r.stage = deleted
		s.queryRows(ctx, name, r, fullReadLimit)
		s.checkFilters(ctx, name, r)
		times = map[any]uint64{r.key(10): removed.GetTimestamp(), r.key(20): removed.GetTimestamp(), r.key(10010): removed.GetTimestamp()}
	} else {
		up, err := c.Upsert(ctx, &milvuspb.UpsertRequest{CollectionName: name, FieldsData: fields, NumRows: 1, HashKeys: integration.GenerateHashKeys(1)})
		s.Require().NoError(merr.CheckRPCCall(up, err))
		s.Require().EqualValues(1, up.GetUpsertCnt())
		r.stage = updated
		s.queryRows(ctx, name, r, fullReadLimit)
		s.checkFilters(ctx, name, r)
		del, err := c.Delete(ctx, &milvuspb.DeleteRequest{CollectionName: name, Expr: r.predicate(20)})
		s.Require().NoError(merr.CheckRPCCall(del, err))
		s.Require().EqualValues(1, del.GetDeleteCnt())
		s.Require().Positive(up.GetTimestamp())
		s.Require().Greater(del.GetTimestamp(), up.GetTimestamp())
		r.stage = deleted
		s.queryRows(ctx, name, r, fullReadLimit)
		s.checkFilters(ctx, name, r)
		times = map[any]uint64{r.key(10): up.GetTimestamp(), r.key(20): del.GetTimestamp()}
	}
	flushed, err := c.Flush(ctx, &milvuspb.FlushRequest{CollectionNames: []string{name}})
	s.Require().NoError(merr.CheckRPCCall(flushed, err))
	s.WaitForFlush(ctx, flushed.GetFlushCollSegIDs()[name].GetData(), flushed.GetCollFlushTs()[name], "", name)
	return times
}

func (r *readCase) flatReady(seg *datapb.SegmentInfo) bool {
	return r.flatID == 0 || summary(seg, r.flatID) != nil
}

func (s *dispatchSuite) waitLookup(ctx context.Context, name string, r *readCase, exclude int64) *datapb.SegmentInfo {
	var match *datapb.SegmentInfo
	s.Require().Eventually(func() bool {
		if ctx.Err() != nil {
			return false
		}
		segs, err := s.Cluster.ShowSegmentsWithDB("", name)
		if err != nil {
			return false
		}
		for _, seg := range segs {
			if seg.GetID() != exclude && seg.GetLevel() == datapb.SegmentLevel_L1 && summary(seg, -r.pkField).GetHasArtifact() && r.flatReady(seg) {
				match = seg
				return true
			}
		}
		return false
	}, remaining(ctx, time.Minute), 200*time.Millisecond, "missing published L1 lookup in %s excluding %d", name, exclude)
	return match
}

func (s *dispatchSuite) exerciseMutation(ctx, heldCtx context.Context, name string, pk int64, r *readCase, before *datapb.SegmentInfo, target *pklookupfixture.Target, hit *pklookupfixture.Receipt) {
	id := before.GetID()
	initial := s.verifyL1(heldCtx, r, pk, before, []int64{10, 20, 30}, hit)
	times := s.mutate(heldCtx, name, r)
	live, deltas := s.checkDeltas(heldCtx, name, r, before.GetCollectionID(), times)
	s.Require().Equal(before.GetManifestPath(), live[id].GetManifestPath())
	// The old segment alone can still be reported while the second flush is
	// changing the shard view. Wait for both IDs in one coordinator response.
	// The new lookup must publish independently of the held build.
	next := s.waitLookup(heldCtx, name, r, id)
	s.Require().Contains(live, next.GetID())
	replacementBefore := s.verifyL1(heldCtx, r, pk, next, []int64{10}, nil)
	if target != nil {
		s.verifyRead(heldCtx, name, r, before, "F", "pk2offset", next)
		s.checkFilters(heldCtx, name, r)
		s.Require().Equal(initial, s.verifyL1(heldCtx, r, pk, s.segment(name, id), []int64{10, 20, 30}, hit))
		s.Require().NoError(heldCtx.Err(), "expired before manual release")
		s.Require().NoError(target.Release())
		s.Require().Eventually(func() bool { return summary(s.segment(name, id), -pk).GetHasArtifact() }, time.Minute, 200*time.Millisecond)
	}
	old := s.segment(name, id)
	s.Require().NotNil(old)
	if hit != nil {
		got := summary(old, -pk)
		s.Require().Equal(hit.BuildID, got.GetBuildId())
		s.Require().Equal(hit.IndexVersion, got.GetIndexVersion())
		s.Require().Greater(manifestVersion(old), manifestVersion(before))
	} else {
		s.Require().Equal(before.GetManifestPath(), old.GetManifestPath())
	}
	var persisted mutationSnapshot
	phases := []string{"I", "Reload"}
	if r.replay {
		phases = append(phases, "restart_QN", "restart_SN")
	}
	for _, phase := range phases {
		if phase == "restart_QN" {
			node := s.Cluster.GetAllQueryNodes()[0]
			var exit *exec.ExitError
			s.Require().ErrorAs(node.Kill(), &exit)
			s.Require().False(exit.Success())
			nextNode := s.Cluster.AddQueryNode()
			s.Require().NotEqual(node.GetNodeID(), nextNode.GetNodeID())
		}
		if phase == "restart_SN" {
			node := s.Cluster.GetAllStreamingNodes()[0]
			var exit *exec.ExitError
			s.Require().ErrorAs(node.Kill(), &exit)
			s.Require().False(exit.Success())
			nextNode := s.Cluster.AddStreamingNode()
			s.Require().Len(s.Cluster.GetAllStreamingNodes(), 1)
			s.Require().NotEqual(node.GetNodeID(), nextNode.GetNodeID())
		}
		if phase == "restart_QN" || phase == "restart_SN" {
			s.awaitRestart(ctx, name, r, old.GetID(), next.GetID())
		}
		if phase == "Reload" {
			status, err := s.Cluster.MilvusClient.ReleaseCollection(ctx, &milvuspb.ReleaseCollectionRequest{CollectionName: name})
			s.Require().NoError(merr.CheckRPCCall(status, err))
			s.load(ctx, name)
		}
		s.verifyRead(ctx, name, r, old, phase, "system_reader", next)
		s.checkFilters(ctx, name, r)
		snapshot := s.verifyMutationStorage(ctx, name, r, pk, old, next, times)
		s.Require().Equal(deltas, snapshot.deletes)
		s.Require().Equal(replacementBefore, snapshot.replacement, "publishing original lookup changed replacement objects")
		if hit != nil {
			s.verifyPublication(initial, snapshot.original, hit.IndexID)
		} else {
			s.Require().Equal(initial, snapshot.original)
		}
		if phase != "I" {
			s.Require().Equal(persisted, snapshot)
		} else {
			persisted = snapshot
		}
		if phase == "restart_SN" {
			s.verifyReassignedChannel(ctx, name, r, old, next, times[r.key(20)])
		}
	}
}

// A ready process can still be waiting for assignment. In particular, the
// previous QN can remain in the coordinator view until its session expires.
// Never retry a successful query with incorrect rows.
func (s *dispatchSuite) awaitRestart(ctx context.Context, name string, r *readCase, ids ...int64) {
	node := s.Cluster.GetAllQueryNodes()[0].GetNodeID()
	wait, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	var last error
	for wait.Err() == nil {
		res, err := s.Cluster.MilvusClient.GetQuerySegmentInfo(wait, &milvuspb.GetQuerySegmentInfoRequest{CollectionName: name})
		last = merr.CheckRPCCall(res, err)
		if last == nil {
			assigned := map[int64]bool{}
			for _, info := range res.GetInfos() {
				if slices.Contains(info.GetNodeIds(), node) {
					assigned[info.GetSegmentID()] = true
				}
			}
			if !slices.ContainsFunc(ids, func(id int64) bool { return !assigned[id] }) {
				trace := strings.ReplaceAll(uuid.NewString(), "-", "")
				rows, err := s.fetchRows(wait, name, r, fullReadLimit, trace)
				last = merr.CheckRPCCall(rows, err)
				if last == nil {
					s.assertRows(rows, r, fullReadLimit, trace)
					return
				}
			}
		}
		select {
		case <-wait.Done():
		case <-time.After(300 * time.Millisecond):
		}
	}
	s.FailNowf("restart did not converge", "node=%d segments=%v last error=%v", node, ids, last)
}

// A Strong read of sealed data alone can succeed before WAL reassignment.
// Reuse the deleted key on this single shard, trace its new growing reader,
// then verify the same segment crossed the flush watermark on that channel.
func (s *dispatchSuite) verifyReassignedChannel(ctx context.Context, name string, r *readCase, old, next *datapb.SegmentInfo, deletedAt uint64) {
	c := s.Cluster.MilvusClient
	node := s.Cluster.GetAllStreamingNodes()[0].GetNodeID()
	fields := (&readCase{pk: r.pk, rows: 1}).fields()
	if r.pk == schemapb.DataType_Int64 {
		fields[0].GetScalars().GetLongData().Data[0] = 20
	} else {
		fields[0].GetScalars().GetStringData().Data[0] = "20"
	}
	copy(fields[1].GetVectors().GetFloatVector().Data, vector(220))
	fields[2].GetScalars().GetLongData().Data[0] = 2022
	fields[3].GetScalars().GetLongData().Data[0] = 3
	result, err := c.Insert(ctx, &milvuspb.InsertRequest{CollectionName: name, FieldsData: fields, NumRows: 1, HashKeys: integration.GenerateHashKeys(1)})
	s.Require().NoError(merr.CheckRPCCall(result, err))
	s.Require().EqualValues(1, result.GetInsertCnt())
	s.Require().Greater(result.GetTimestamp(), deletedAt)
	r.stage, r.restored = updated, true
	trace := s.queryRows(ctx, name, r, fullReadLimit)
	flushed, err := c.Flush(ctx, &milvuspb.FlushRequest{CollectionNames: []string{name}})
	s.Require().NoError(merr.CheckRPCCall(flushed, err))
	// AckSyncUp completes the flush before this RPC returns. Its channel
	// checkpoints were sampled before sealing. Verify the acknowledged
	// segment and its own persisted DML position instead.
	watermark := result.GetTimestamp()
	all, err := s.Cluster.ShowSegmentsWithDB("", name)
	s.Require().NoError(err)
	var fresh []*datapb.SegmentInfo
	for _, seg := range all {
		if seg.GetID() != old.GetID() && seg.GetID() != next.GetID() && seg.GetLevel() == datapb.SegmentLevel_L1 && seg.GetState() == commonpb.SegmentState_Flushed {
			fresh = append(fresh, seg)
		}
	}
	s.Require().Len(fresh, 1)
	seg := fresh[0]
	s.Require().Contains(flushed.GetFlushCollSegIDs()[name].GetData(), seg.GetID())
	s.Require().NotEmpty(old.GetInsertChannel())
	s.Require().Equal(old.GetInsertChannel(), seg.GetInsertChannel())
	s.Require().GreaterOrEqual(seg.GetDmlPosition().GetTimestamp(), watermark)
	s.Require().EqualValues(1, seg.GetNumOfRows())
	want := []observation.Read{{Node: node, Segment: seg.GetID(), Returned: 1, Path: "growing_pk2offset"}}
	for _, peer := range []*datapb.SegmentInfo{old, next} {
		want = append(want, observation.Read{Node: s.Cluster.GetAllQueryNodes()[0].GetNodeID(), Segment: peer.GetID(), Path: "system_reader", IndexID: -r.pkField, Manifest: manifestVersion(peer), Returned: 1})
	}
	wait, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	got, ready, err := s.reads.AwaitProbe(wait, trace, want, false)
	s.Require().NoError(err)
	s.Require().True(ready)
	s.T().Logf("reassigned channel=%s insert=%d persisted=%d trace=%s reads=%+v", seg.GetInsertChannel(), watermark, seg.GetDmlPosition().GetTimestamp(), trace, got)
	// The trace above precedes Flush. A successful query alone could
	// still be served by the SN or by a fallback map on the new L1.
	var published *datapb.SegmentInfo
	s.Require().Eventually(func() bool {
		published = s.segment(name, seg.GetID())
		return summary(published, -r.pkField).GetHasArtifact() && r.flatReady(published)
	}, remaining(ctx, time.Minute), 200*time.Millisecond, "missing lookup after SN restart for %d", seg.GetID())
	s.verifyL1(ctx, r, r.pkField, published, []int64{20}, nil)
	s.verifyRead(ctx, name, r, old, "ReplaySealed", "system_reader", next, published)
}

// Track the same L1 through Growing, sealed fallback and system lookup.
// A missing key outside the fixture range accompanies each live key.
func (s *basicSuite) TestMixedDeleteAcrossReaders() {
	for _, pk := range []schemapb.DataType{schemapb.DataType_Int64, schemapb.DataType_VarChar} {
		s.Run(pk.String(), func() {
			s.runCase(dispatchCase{rows: 3, read: &readCase{pk: pk, rows: 3}, mixedDelete: true})
		})
	}
}

func (s *dispatchSuite) deleteMixed(ctx context.Context, name string, r *readCase, key int64) uint64 {
	s.T().Helper()
	expr := fmt.Sprintf("pk in [%#v, %#v]", r.key(10000+key), r.key(key))
	res, err := s.Cluster.MilvusClient.Delete(ctx, &milvuspb.DeleteRequest{CollectionName: name, Expr: expr})
	s.Require().NoError(merr.CheckRPCCall(res, err))
	s.Require().EqualValues(2, res.GetDeleteCnt())
	s.Require().Positive(res.GetTimestamp())
	s.checkCount(ctx, name, expr, 0)
	return res.GetTimestamp()
}

func (s *dispatchSuite) exerciseMixedDelete(ctx, held context.Context, name string, r *readCase, before *datapb.SegmentInfo, target pklookupfixture.Target, hit pklookupfixture.Receipt, growingDelete uint64) {
	pk := r.pkField
	initial := s.verifyL1(held, r, pk, before, r.orderedIDs(), &hit)
	fallbackDelete := s.deleteMixed(held, name, r, 20)
	s.Require().Greater(fallbackDelete, growingDelete)
	r.visibleIDs = []int64{30}
	s.verifyRead(held, name, r, before, "F", "pk2offset")
	s.Require().Nil(summary(s.segment(name, before.GetID()), -pk))
	s.Require().NoError(held.Err())
	s.Require().NoError(target.Release())
	var published *datapb.SegmentInfo
	s.Require().Eventually(func() bool {
		published = s.segment(name, before.GetID())
		return summary(published, -pk).GetHasArtifact()
	}, remaining(ctx, time.Minute), 200*time.Millisecond)
	s.verifyPipelineDispatch(published, -pk, hit)
	s.verifyRead(ctx, name, r, published, "I", "system_reader")
	indexedDelete := s.deleteMixed(ctx, name, r, 30)
	s.Require().Greater(indexedDelete, fallbackDelete)
	s.checkCount(ctx, name, "", 0)

	c := s.Cluster.MilvusClient
	inserted, err := c.Insert(ctx, &milvuspb.InsertRequest{CollectionName: name, FieldsData: r.updatedFields(), NumRows: 1, HashKeys: integration.GenerateHashKeys(1)})
	s.Require().NoError(merr.CheckRPCCall(inserted, err))
	s.Require().EqualValues(1, inserted.GetInsertCnt())
	s.Require().Greater(inserted.GetTimestamp(), indexedDelete)
	r.stage, r.visibleIDs = updated, []int64{10}
	check := func() {
		s.checkCount(ctx, name, "", 1)
		s.queryRows(ctx, name, r, fullReadLimit)
		s.checkFilteredSearch(ctx, name, r, 10, "blue", r.predicate(10), 1)
	}
	check()
	flushed, err := c.Flush(ctx, &milvuspb.FlushRequest{CollectionNames: []string{name}})
	s.Require().NoError(merr.CheckRPCCall(flushed, err))
	s.WaitForFlush(ctx, flushed.GetFlushCollSegIDs()[name].GetData(), flushed.GetCollFlushTs()[name], "", name)
	next := s.waitLookup(ctx, name, r, before.GetID())
	// Simple PK deletes log tombstones even for keys that do not exist.
	times := make(map[any]uint64)
	for key, ts := range map[int64]uint64{10: growingDelete, 20: fallbackDelete, 30: indexedDelete} {
		times[r.key(key)], times[r.key(10000+key)] = ts, ts
	}
	snapshot := s.verifyMutationStorage(ctx, name, r, pk, published, next, times)
	s.verifyPublication(initial, snapshot.original, -pk)
	status, err := c.ReleaseCollection(ctx, &milvuspb.ReleaseCollectionRequest{CollectionName: name})
	s.Require().NoError(merr.CheckRPCCall(status, err))
	s.load(ctx, name)
	check()
	s.Require().Equal(snapshot, s.verifyMutationStorage(ctx, name, r, pk, published, next, times))
}

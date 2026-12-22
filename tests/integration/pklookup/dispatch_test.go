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
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storagecommon"
	"github.com/milvus-io/milvus/internal/util/pklookupfixture"
	"github.com/milvus-io/milvus/internal/util/pklookupfixture/observation"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/tests/integration"
	"github.com/milvus-io/milvus/tests/integration/cluster"
	fixture "github.com/milvus-io/milvus/tests/integration/failpoint"
)

func TestMain(m *testing.M) { os.Exit(fixture.Run(m)) }

type dispatchSuite struct {
	integration.MiniClusterSuite
	root   string
	config map[string]string
	reads  observation.Collector
}

func TestPKLookupBasic(t *testing.T) { suite.Run(t, new(dispatchSuite)) }

func (s *dispatchSuite) SetupSuite() {
	s.root = s.T().TempDir()
	path := filepath.Join(s.root, "active.json")
	s.WithClusterOptions(cluster.WithProcessEnv(func(role string, _ int64) map[string]string {
		env := map[string]string{"GO_FAILPOINTS": "", "GO_FAILPOINTS_HTTP": ""}
		switch role {
		case "mixcoord":
			env["GO_FAILPOINTS"] = fmt.Sprintf("%s=return(%q)", pklookupfixture.BindPoint, path)
		case "datanode":
			env["GO_FAILPOINTS"] = fmt.Sprintf("%s=return(%q);%s=return(true)", pklookupfixture.AcceptPoint, path, pklookupfixture.HoldPoint)
		}
		return env
	}))
	// auto resolves to none if global compaction is disabled. Keep the
	// lookup scheduler active while excluding background segment replacement.
	s.config = map[string]string{
		"dataCoord.enableCompaction":                        "true",
		"dataCoord.compaction.enableAutoCompaction":         "false",
		"dataCoord.sortCompaction.enable":                   "true",
		"dataCoord.segmentPKReadyPolicy":                    "auto",
		"dataCoord.segmentChange.enabled":                   "false",
		"dataCoord.index.writeSegmentIndexToManifest":       "true",
		"indexCoord.segment.minSegmentNumRowsToEnableIndex": "1024",
	}
	for k, v := range s.config {
		s.WithMilvusConfig(k, v)
	}
	s.WithMilvusConfig("quotaAndLimits.flushRate.enabled", "false")
	// Isolate index publication from random routing to an older growing
	// view during linear handoff, including after the second flush.
	s.WithMilvusConfig("queryView.handoffPolicy.type", "immediate")
	s.WithMilvusConfig("trace.exporter", "otlp")
	s.WithMilvusConfig("trace.otlp.endpoint", s.reads.Serve(s.T()))
	s.WithMilvusConfig("trace.otlp.method", "http")
	s.WithMilvusConfig("trace.otlp.secure", "false")
	s.WithMilvusConfig("trace.sampleFraction", "1")
	s.WithOptions(integration.WithDropAllCollectionsWhenTestTearDown())
	s.MiniClusterSuite.SetupSuite()
}

// Two physical STL_SORTs have the same field and type. Only their index IDs
// distinguish them. The three-row case also exercises the small-segment bypass.
func (s *dispatchSuite) TestTinyLookup()     { s.runCase(dispatchCase{rows: 3}) }
func (s *dispatchSuite) TestHoldSystemOnly() { s.runCase(dispatchCase{rows: 4096, withUser: true}) }
func (s *dispatchSuite) TestHoldUserOnly() {
	s.runCase(dispatchCase{rows: 4096, withUser: true, holdUser: true})
}

type dispatchCase struct {
	rows               int
	withUser, holdUser bool
	read               *readCase
	mutation, baseline bool
}

func remaining(ctx context.Context, maxWait time.Duration) time.Duration {
	if deadline, ok := ctx.Deadline(); ok {
		return min(maxWait, time.Until(deadline))
	}
	return maxWait
}

func (s *dispatchSuite) runCase(tc dispatchCase) {
	rows, withUser, holdUser := tc.rows, tc.withUser, tc.holdUser
	ctx, cancel := context.WithTimeout(s.T().Context(), 6*time.Minute)
	defer cancel()
	c := s.Cluster.MilvusClient
	name := "lookup_" + funcutil.GenRandomStr()
	schema := integration.ConstructSchema(name, 8, false)
	if tc.read != nil {
		schema = tc.read.schema(name)
	}
	data, err := proto.Marshal(schema)
	s.Require().NoError(err)
	status, err := c.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{CollectionName: name, Schema: data, ShardsNum: 1, ConsistencyLevel: commonpb.ConsistencyLevel_Strong})
	s.Require().NoError(merr.CheckRPCCall(status, err))
	desc, err := c.DescribeCollection(ctx, &milvuspb.DescribeCollectionRequest{CollectionName: name})
	s.Require().NoError(merr.CheckRPCCall(desc, err))
	var pk int64
	for _, field := range desc.GetSchema().GetFields() {
		if field.GetIsPrimaryKey() {
			pk = field.GetFieldID()
		}
	}
	s.Require().Positive(pk)
	if tc.read != nil {
		s.setupRead(ctx, name)
	}
	var userID int64
	if withUser {
		const indexName = "user_sort"
		status, err = c.CreateIndex(ctx, &milvuspb.CreateIndexRequest{
			CollectionName: name, FieldName: integration.Int64Field, IndexName: indexName,
			ExtraParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: common.PKIndexTypeSTLSort}},
		})
		s.Require().NoError(merr.CheckRPCCall(status, err))
		indexes, err := c.DescribeIndex(ctx, &milvuspb.DescribeIndexRequest{CollectionName: name, FieldName: integration.Int64Field, IndexName: indexName})
		s.Require().NoError(merr.CheckRPCCall(indexes, err))
		s.Require().Len(indexes.GetIndexDescriptions(), 1)
		userID = indexes.GetIndexDescriptions()[0].GetIndexID()
		s.Require().Positive(userID)
	}
	selected, other := -pk, userID
	if holdUser {
		selected, other = other, selected
	}
	workers := s.Cluster.GetAllDataNodes()
	s.Require().Len(workers, 1)
	dir, err := os.MkdirTemp(s.root, "dispatch-")
	s.Require().NoError(err)
	target := pklookupfixture.Target{
		Dir: dir, CollectionID: desc.GetCollectionID(), FieldID: pk, IndexID: selected,
		WorkerID: workers[0].GetNodeID(), PID: workers[0].PID(),
		BindDeadline: time.Now().Add(2 * time.Minute), HoldFor: 3 * time.Minute,
	}
	path := filepath.Join(s.root, "active.json")
	if tc.baseline {
		_, err := os.Lstat(path)
		s.Require().ErrorIs(err, os.ErrNotExist)
	} else {
		s.Require().NoError(target.Arm(path))
		defer func() {
			s.NoError(target.Release())
			s.NoError(os.Remove(path))
			if s.T().Failed() {
				for _, marker := range []string{"claim/dispatch.json", "claim/config.json", "accepted", "hit.json", "held.json"} {
					if info, err := os.Stat(filepath.Join(dir, marker)); err == nil {
						s.T().Logf("observed %s at %v", marker, info.ModTime())
					}
				}
			}
		}()
	}
	var fields []*schemapb.FieldData
	if tc.read != nil {
		fields = tc.read.fields()
	} else {
		keys := integration.NewInt64FieldData(integration.Int64Field, rows)
		ids := keys.GetScalars().GetLongData().GetData()
		slices.Reverse(ids)
		if rows == 3 {
			copy(ids, []int64{30, 10, 20})
		}
		fields = []*schemapb.FieldData{keys, integration.NewFloatVectorFieldData(integration.FloatVecField, rows, 8)}
	}
	inserted, err := c.Insert(ctx, &milvuspb.InsertRequest{
		CollectionName: name, NumRows: uint32(rows), HashKeys: integration.GenerateHashKeys(rows),
		FieldsData: fields,
	})
	s.Require().NoError(merr.CheckRPCCall(inserted, err))
	s.Require().EqualValues(rows, inserted.GetInsertCnt())
	if tc.read != nil {
		s.verifyGrowing(ctx, name, tc.read)
		if tc.mutation {
			s.checkFilters(ctx, name, tc.read)
		}
	}
	flushed, err := c.Flush(ctx, &milvuspb.FlushRequest{CollectionNames: []string{name}})
	s.Require().NoError(merr.CheckRPCCall(flushed, err))

	reader := tc.read
	if reader == nil {
		reader = &readCase{pk: schemapb.DataType_Int64, rows: rows}
	}
	ids := integration.GenerateInt64Array(rows, 0)
	switch rows {
	case 1:
		ids = []int64{30}
	case 3:
		ids = reader.orderedIDs()
	}
	if tc.baseline {
		original := s.waitLookup(ctx, name, pk, 0)
		s.verifyRead(ctx, name, tc.read, original, "Baseline", "system_reader")
		if tc.mutation {
			s.exerciseMutation(ctx, ctx, name, pk, tc.read, original, nil, nil)
		} else {
			data := s.verifyL1(ctx, reader, pk, original, ids, nil)
			s.verifyStaticReload(ctx, name, reader, pk, original, ids, data)
		}
		return
	}
	var hit pklookupfixture.Receipt
	s.Require().Eventually(func() bool {
		var ok bool
		hit, ok = target.Hit()
		return ok
	}, time.Until(target.BindDeadline), 100*time.Millisecond, "no first masked result for %+v", target)
	heldCtx, stopHold := context.WithDeadline(ctx, hit.HoldDeadline)
	defer stopHold()
	s.Require().Eventually(func() bool {
		second, ok := target.Held()
		return ok && second.Dispatch == hit.Dispatch && second.HoldDeadline.Equal(hit.HoldDeadline)
	}, remaining(heldCtx, 30*time.Second), 100*time.Millisecond, "no repeated masked poll for %+v", hit)
	defer func() {
		if s.T().Failed() {
			s.T().Logf("build=%d segment=%d hold deadline=%s remaining=%s", hit.BuildID, hit.SegmentID, hit.HoldDeadline, time.Until(hit.HoldDeadline))
		}
	}()
	s.T().Logf("masked index dispatch: %+v, config: %v", hit, target.Config())
	s.Require().Equal(s.config, target.Config())
	s.Require().Equal(target.CollectionID, hit.CollectionID)
	s.Require().Equal(pk, hit.FieldID)
	s.Require().Equal(selected, hit.IndexID)
	s.Require().Equal(target.WorkerID, hit.WorkerID)
	s.Require().Equal(target.PID, hit.PID)
	s.Require().Positive(hit.BuildID)
	s.Require().Positive(hit.IndexVersion)
	s.Require().Positive(hit.SegmentID)

	// Observe actual persisted summaries rather than user-facing DescribeIndex.
	// Keep the peer's BuildID to ensure releasing the target preserves it.
	var peerBuild int64
	s.Require().Eventually(func() bool {
		segment := s.segment(name, hit.SegmentID)
		if segment == nil {
			return false
		}
		peer := summary(segment, other)
		if withUser && !peer.GetHasArtifact() {
			return false
		}
		peerBuild = peer.GetBuildId()
		return true
	}, remaining(heldCtx, 20*time.Second), 200*time.Millisecond, "peer index did not finish independently")
	before := s.segment(name, hit.SegmentID)
	s.Require().NotNil(before)
	s.Require().Equal(storagecommon.StorageV3, before.GetStorageVersion())
	s.Require().NotEmpty(before.GetManifestPath())
	s.Require().False(before.GetIsSorted())
	s.Require().EqualValues(rows, before.GetNumOfRows())
	s.Require().Equal(datapb.SegmentLevel_L1, before.GetLevel())
	s.Require().Nil(summary(before, selected))
	if withUser {
		s.Require().Positive(peerBuild)
		s.Require().NotEqual(hit.BuildID, peerBuild)
		s.Require().Equal(pk, summary(before, other).GetFieldId())
	}
	if tc.read != nil {
		s.verifyRead(heldCtx, name, tc.read, before, "F", "pk2offset")
		current := s.segment(name, hit.SegmentID)
		s.Require().NotNil(current)
		s.Require().Nil(summary(current, selected))
	}
	if tc.mutation {
		s.exerciseMutation(ctx, heldCtx, name, pk, tc.read, before, &target, &hit)
		return
	}
	initial := s.verifyL1(heldCtx, reader, pk, before, ids, &hit, userID)
	s.Require().NoError(heldCtx.Err(), "expired before manual release")
	s.Require().NoError(target.Release())
	s.Require().Eventually(func() bool {
		return summary(s.segment(name, hit.SegmentID), selected).GetHasArtifact()
	}, time.Minute, 200*time.Millisecond, "released result not published")
	after := s.segment(name, hit.SegmentID)
	s.Require().NotNil(after)
	s.Require().NotEmpty(after.GetManifestPath())
	s.Require().NotEqual(before.GetManifestPath(), after.GetManifestPath())
	s.Require().False(after.GetIsSorted())
	got := summary(after, selected)
	s.T().Logf("published build %d, peer build %d, segment %d, manifest %s -> %s", got.GetBuildId(), peerBuild, hit.SegmentID, before.GetManifestPath(), after.GetManifestPath())
	s.Require().Equal(pk, got.GetFieldId())
	s.Require().Equal(hit.BuildID, got.GetBuildId())
	s.Require().Equal(hit.IndexVersion, got.GetIndexVersion())
	s.Require().Equal(common.PKIndexTypeSTLSort, got.GetIndexType())
	s.Require().Greater(manifestVersion(after), manifestVersion(before))
	published := s.verifyL1(ctx, reader, pk, after, ids, nil, userID)
	s.verifyPublication(initial, published, selected)
	if tc.read != nil {
		s.verifyRead(ctx, name, tc.read, after, "I", "system_reader")
		s.verifyStaticReload(ctx, name, reader, pk, after, ids, published)
	}
	if withUser {
		s.Require().Equal(peerBuild, summary(after, other).GetBuildId())
		s.Require().True(summary(after, other).GetHasArtifact())
	}
}

func (s *dispatchSuite) segment(name string, id int64) *datapb.SegmentInfo {
	segments, err := s.Cluster.ShowSegmentsWithDB("", name)
	if err != nil {
		return nil
	}
	for _, seg := range segments {
		if seg.GetID() == id {
			return seg
		}
	}
	return nil
}

func summary(seg *datapb.SegmentInfo, id int64) *datapb.SegmentIndexSummary {
	for _, idx := range seg.GetIndexSummaries() {
		if idx.GetIndexId() == id {
			return idx
		}
	}
	return nil
}

func (s *dispatchSuite) verifyStaticReload(ctx context.Context, name string, reader *readCase, pk int64, after *datapb.SegmentInfo, ids []int64, initial physicalData) {
	status, err := s.Cluster.MilvusClient.ReleaseCollection(ctx, &milvuspb.ReleaseCollectionRequest{CollectionName: name})
	s.Require().NoError(merr.CheckRPCCall(status, err))
	s.load(ctx, name)
	s.verifyRead(ctx, name, reader, after, "Reload", "system_reader")
	reloaded := s.segment(name, after.GetID())
	s.Require().Equal(after.GetManifestPath(), reloaded.GetManifestPath())
	s.Require().True(proto.Equal(summary(after, -pk), summary(reloaded, -pk)))
	s.Require().Equal(initial, s.verifyL1(ctx, reader, pk, reloaded, ids, nil))
}

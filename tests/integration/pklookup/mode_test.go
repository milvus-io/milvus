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
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
)

const writeModeKey = "dataCoord.index.writeSegmentIndexToManifest"

// Run both directions on the same binary and catalog. The next dispatch
// captures the effective configuration of the new process.
func (s *restartSuite) TestWriteModeSwitch() {
	defer func() {
		if s.config[writeModeKey] != "true" {
			s.restartCoordinator("true")
		}
	}()
	for _, mode := range []string{"true", "false"} {
		s.Require().Equal(mode, s.config[writeModeKey])
		s.runCase(dispatchCase{rows: 3, switchMode: true, read: &readCase{pk: schemapb.DataType_Int64, rows: 3}})
	}
	s.runCase(dispatchCase{rows: 1, read: &readCase{pk: schemapb.DataType_Int64, rows: 1}})
}

func (s *dispatchSuite) restartCoordinator(value string) {
	previous := s.coord
	s.Require().NoError(previous.Stop(45 * time.Second))
	s.config[writeModeKey] = value
	s.coord = s.Cluster.AddMixCoord()
	s.Require().NotEqual(previous.GetNodeID(), s.coord.GetNodeID())
}

func (s *dispatchSuite) switchMode(ctx context.Context, name string, r *readCase, pk int64, before *datapb.SegmentInfo, initial physicalData, target pklookupfixture.Target, hit pklookupfixture.Receipt) {
	root := s.Cluster.RootPath()
	key := path.Join(root, "meta", catalog.BuildSegmentIndexKey(hit.CollectionID, before.GetPartitionID(), hit.SegmentID, hit.BuildID))
	readTask := func() *indexpb.SegmentIndex {
		res, err := s.Cluster.EtcdCli.Get(ctx, key)
		if err != nil || len(res.Kvs) != 1 {
			return nil
		}
		var task indexpb.SegmentIndex
		if proto.Unmarshal(res.Kvs[0].Value, &task) != nil {
			return nil
		}
		return &task
	}
	old := readTask()
	s.Require().NotNil(old)
	manifest := s.config[writeModeKey] == "true"
	s.Require().Equal(manifest, metautil.IsSegmentRooted(old.GetIndexStorePathVersion()))
	if manifest {
		s.restartCoordinator("false")
	} else {
		s.restartCoordinator("true")
	}
	s.Require().NoError(ctx.Err())
	s.Require().NoError(target.Release())
	var after *datapb.SegmentInfo
	var persisted *indexpb.SegmentIndex
	s.Require().Eventually(func() bool {
		after = s.segment(name, hit.SegmentID)
		if after == nil {
			return false
		}
		if manifest {
			return summary(after, -pk).GetHasArtifact()
		}
		persisted = readTask()
		return persisted != nil && persisted.GetState() == commonpb.IndexState_Finished
	}, remaining(ctx, 90*time.Second), 300*time.Millisecond, "old task was not recovered: %s", key)
	verifyLive := func(phase string) {
		s.awaitRestart(ctx, name, r, hit.SegmentID)
		s.verifyRead(ctx, name, r, after, phase, "system_reader")
		s.checkFilters(ctx, name, r)
	}
	if manifest {
		got := summary(after, -pk)
		s.Require().Equal(hit.BuildID, got.GetBuildId())
		s.Require().GreaterOrEqual(got.GetIndexVersion(), hit.IndexVersion)
		published := s.verifyL1(ctx, r, pk, after, r.orderedIDs(), nil)
		s.verifyPublication(initial, published, -pk)
		s.Require().Equal(old.GetIndexStorePathVersion(), published.indexes[-pk].entry.IndexStorePathVersion)
		verifyLive("ManifestSwitch")
		s.verifyStaticReload(ctx, name, r, pk, after, r.orderedIDs(), published)
		s.checkFilters(ctx, name, r)
		return
	}
	s.verifyTaskIdentity(persisted, before, hit)
	s.Require().Equal(old.GetIndexStorePathVersion(), persisted.GetIndexStorePathVersion())
	s.Require().GreaterOrEqual(persisted.GetIndexVersion(), hit.IndexVersion)
	s.Require().NotEmpty(persisted.GetIndexFileKeys())
	files := metautil.NewIndexPathBuilder(root, persisted.GetIndexStorePathVersion(), hit.CollectionID, before.GetPartitionID(), hit.SegmentID, hit.BuildID, persisted.GetIndexVersion()).BuildFilePaths(persisted.GetIndexFileKeys())
	digests := s.verifyIndexFiles(ctx, files, persisted.GetSerializeSize())
	s.Require().Equal(before.GetManifestPath(), after.GetManifestPath())
	s.Require().Nil(summary(after, -pk))
	s.Require().Equal(initial, s.verifyPhysicalL1(ctx, r, pk, after, r.orderedIDs(), nil, nil))
	verifyLive("CatalogSwitch")
	status, err := s.Cluster.MilvusClient.ReleaseCollection(ctx, &milvuspb.ReleaseCollectionRequest{CollectionName: name})
	s.Require().NoError(merr.CheckRPCCall(status, err))
	s.load(ctx, name)
	s.verifyRead(ctx, name, r, after, "Reload", "system_reader")
	s.checkFilters(ctx, name, r)
	s.Require().True(proto.Equal(persisted, readTask()))
	s.Require().Equal(digests, s.verifyIndexFiles(ctx, files, persisted.GetSerializeSize()))
	s.Require().Equal(initial, s.verifyPhysicalL1(ctx, r, pk, s.segment(name, hit.SegmentID), r.orderedIDs(), nil, nil))
}

func (s *restartSuite) TestCommittedBeforeNotify() {
	s.runCase(dispatchCase{rows: 3, fault: pklookupfixture.Committed, read: &readCase{pk: schemapb.DataType_Int64, rows: 3}})
}

func (s *dispatchSuite) restartBeforeNotify(ctx, hold context.Context, name string, r *readCase, pk int64, before *datapb.SegmentInfo, initial physicalData, target pklookupfixture.Target, hit pklookupfixture.Receipt) {
	s.Require().NoError(target.Unmask())
	var receipt pklookupfixture.CommitReceipt
	s.Require().Eventually(func() bool {
		var ok bool
		receipt, ok = target.CommittedHit()
		return ok
	}, remaining(hold, 30*time.Second), 100*time.Millisecond, "commit notification gate missed")
	previous := s.coord
	s.Require().Equal(previous.PID(), receipt.PID)
	s.Require().Equal(hit.SegmentID, receipt.SegmentID)
	// Read the committed catalog before killing the coordinator. The QN must
	// still serve the old snapshot, even though the task has been retired.
	committed := s.segment(name, hit.SegmentID)
	s.Require().Equal(receipt.Manifest, committed.GetManifestPath())
	s.Require().Greater(manifestVersion(committed), manifestVersion(before))
	idx := summary(committed, -pk)
	s.Require().Equal(hit.BuildID, idx.GetBuildId())
	s.Require().Equal(hit.IndexVersion, idx.GetIndexVersion())
	published := s.verifyL1(hold, r, pk, committed, r.orderedIDs(), nil)
	s.verifyPublication(initial, published, -pk)
	s.verifyRead(hold, name, r, before, "BeforeNotify", "pk2offset")
	s.Require().NoError(hold.Err())
	s.T().Logf("crashing MixCoord before notification: %+v build=%d version=%d", receipt, hit.BuildID, hit.IndexVersion)
	var exit *exec.ExitError
	s.Require().ErrorAs(previous.Kill(), &exit)
	s.Require().False(exit.Success())
	s.Require().NoError(target.Release())
	// GetAddress resolves the singleton MixCoord key once. After SIGKILL
	// the dead address is still discoverable until its lease expires.
	session := path.Join(s.Cluster.RootPath(), "meta/session/mixcoord")
	s.Require().Eventually(func() bool {
		res, err := s.Cluster.EtcdCli.Get(ctx, session)
		return err == nil && len(res.Kvs) == 0
	}, remaining(ctx, time.Minute), 200*time.Millisecond, "old MixCoord session still registered")
	s.coord = s.Cluster.AddMixCoord()
	s.Require().NotEqual(previous.GetNodeID(), s.coord.GetNodeID())
	s.awaitRestart(ctx, name, r, hit.SegmentID)
	s.verifyRead(ctx, name, r, committed, "Recovered", "system_reader")
	s.verifyStaticReload(ctx, name, r, pk, committed, r.orderedIDs(), published)
	retry, ok := target.Redispatch()
	s.Require().False(ok, "committed segment dispatched again: %+v", retry)
}

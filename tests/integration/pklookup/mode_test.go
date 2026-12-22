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
	if manifest {
		got := summary(after, -pk)
		s.Require().Equal(hit.BuildID, got.GetBuildId())
		s.Require().GreaterOrEqual(got.GetIndexVersion(), hit.IndexVersion)
		published := s.verifyL1(ctx, r, pk, after, r.orderedIDs(), nil)
		s.verifyPublication(initial, published, -pk)
		s.verifyStaticReload(ctx, name, r, pk, after, r.orderedIDs(), published)
		return
	}
	s.Require().Equal(hit.BuildID, persisted.GetBuildID())
	s.Require().Equal(old.GetIndexStorePathVersion(), persisted.GetIndexStorePathVersion())
	s.Require().GreaterOrEqual(persisted.GetIndexVersion(), hit.IndexVersion)
	s.Require().NotEmpty(persisted.GetIndexFileKeys())
	files := metautil.NewIndexPathBuilder(root, persisted.GetIndexStorePathVersion(), hit.CollectionID, before.GetPartitionID(), hit.SegmentID, hit.BuildID, persisted.GetIndexVersion()).BuildFilePaths(persisted.GetIndexFileKeys())
	var size int64
	for _, file := range files {
		size += s.objectSize(ctx, file)
	}
	s.Require().EqualValues(persisted.GetSerializeSize(), size)
	s.Require().Equal(before.GetManifestPath(), after.GetManifestPath())
	s.Require().Nil(summary(after, -pk))
	s.verifyManifest(ctx, after)
	status, err := s.Cluster.MilvusClient.ReleaseCollection(ctx, &milvuspb.ReleaseCollectionRequest{CollectionName: name})
	s.Require().NoError(merr.CheckRPCCall(status, err))
	s.load(ctx, name)
	s.verifyRead(ctx, name, r, after, "Reload", "system_reader")
	s.Require().True(proto.Equal(persisted, readTask()))
}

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

package importv2

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/util/importutilv2"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type snapshotPKSuite struct{ importTestBase }

func TestSnapshotPKCommit(t *testing.T) {
	t.Skip("https://github.com/milvus-io/milvus/issues/57579 - import commit does not enqueue eligible PK builds")
	suite.Run(t, new(snapshotPKSuite))
}

func (s *snapshotPKSuite) SetupSuite() {
	cfg := &paramtable.Get().DataCoordCfg
	s.WithMilvusConfig(cfg.SegmentPKReadyPolicy.Key, "pk_indexed")
	s.WithMilvusConfig(cfg.SegmentChangeEnabled.Key, "false")
	s.WithMilvusConfig(cfg.EnableAutoCompaction.Key, "false")
	s.WithMilvusConfig(cfg.EnableSortCompaction.Key, "false")
	s.WithMilvusConfig(cfg.ImportCheckIntervalHigh.Key, "0.1")
	s.WithMilvusConfig(cfg.ImportScheduleInterval.Key, "0.1")
	s.WithMilvusConfig(paramtable.Get().CommonCfg.UseLoonFFI.Key, "true")
	s.WithMilvusConfig("dataCoord.index.writeSegmentIndexToManifest", "true")
	// Reconcile runs every ten task intervals. Leave it outside the entire
	// test window, including source preparation, without changing the binary.
	s.WithMilvusConfig(cfg.TaskCheckInterval.Key, "60")
	s.importTestBase.SetupSuite()
}

func (s *snapshotPKSuite) TestPreloadedTarget() {
	ctx, cancel := context.WithTimeout(s.Cluster.GetContext(), 5*time.Minute)
	defer cancel()
	const src, dst = "pk_commit_source", "pk_commit_target"
	for _, name := range []string{src, dst} {
		s.enCreate(ctx, enSchema(name, enBaseChildren))
		s.sebiDropCleanup(name)
		s.enCreateIndexes(ctx, name)
		s.enLoad(ctx, name)
	}
	c := s.Cluster.MilvusClient
	desc, err := c.DescribeCollection(ctx, &milvuspb.DescribeCollectionRequest{CollectionName: dst})
	s.Require().NoError(merr.CheckRPCCall(desc, err))
	pk, err := typeutil.GetPrimaryFieldSchema(desc.GetSchema())
	s.Require().NoError(err)
	pkID := pk.GetFieldID()
	s.Require().Positive(pkID)
	rows := enBatch(1, 128, false)
	s.enInsert(ctx, src, rows, enBaseChildren)
	s.enFlush(ctx, src)
	want := enExpectedRows(rows, enBaseChildren)
	s.Require().Equal(want, s.enQueryAll(ctx, src))
	location := s.sebiSnapshot(ctx, src)
	s.sebiImport(ctx, dst, []*internalpb.ImportFile{{Paths: []string{location}}},
		[]*commonpb.KeyValuePair{enKV(importutilv2.SourceType, importutilv2.SourceTypeSnapshot)})
	// Completed does not guarantee that the preloaded QueryView has switched.
	// Do not refresh, reload or issue DDL while waiting for the PK artifact.
	segments, err := s.Cluster.ShowSegments(dst)
	s.Require().NoError(err)
	var id int64
	for _, seg := range segments {
		if seg.GetLevel() == datapb.SegmentLevel_L1 && seg.GetState() == commonpb.SegmentState_Flushed && !seg.GetIsInvisible() && !seg.GetIsImporting() {
			s.Require().Zero(id)
			s.Require().EqualValues(len(rows), seg.GetNumOfRows())
			id = seg.GetID()
			s.T().Logf("committed segment %d sorted=%t", id, seg.GetIsSorted())
		}
	}
	s.Require().Positive(id)
	s.Require().Eventually(func() bool {
		current, err := s.Cluster.ShowSegments(dst)
		if err != nil {
			return false
		}
		for _, seg := range current {
			if seg.GetID() != id {
				continue
			}
			for _, idx := range seg.GetIndexSummaries() {
				if idx.GetIndexId() == -pkID && idx.GetFieldId() == pkID && idx.GetHasArtifact() && idx.GetBuildId() > 0 {
					return true
				}
			}
		}
		return false
	}, 90*time.Second, time.Second, "no PK artifact on committed segment %d before reconciliation", id)
	// Reload would mask a stalled handoff on the already loaded target.
	s.Require().Eventually(func() bool {
		info, err := c.GetQuerySegmentInfo(ctx, &milvuspb.GetQuerySegmentInfoRequest{CollectionName: dst})
		if merr.CheckRPCCall(info, err) != nil {
			return false
		}
		for _, seg := range info.GetInfos() {
			if seg.GetSegmentID() == id && len(seg.GetNodeIds()) > 0 {
				return true
			}
		}
		return false
	}, 60*time.Second, time.Second, "preloaded QueryView did not serve committed segment %d", id)
	s.Require().Equal(want, s.enQueryAll(ctx, dst))
	s.enRelease(ctx, dst)
	s.enLoad(ctx, dst)
	s.Require().Equal(want, s.enQueryAll(ctx, dst))
}

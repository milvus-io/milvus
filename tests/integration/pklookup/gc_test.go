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
	"crypto/sha256"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/storagev2"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/tests/integration/pklookup/observation"
)

// Keep both GC intervals short enough for waitReclaimed to observe cleanup after unpinning.
type gcSuite struct{ dispatchSuite }

func TestPKLookupGC(t *testing.T) { suite.Run(t, new(gcSuite)) }

func (s *gcSuite) SetupSuite() {
	s.WithMilvusConfig("dataCoord.enableGarbageCollection", "true")
	s.WithMilvusConfig("dataCoord.gc.interval", "2")
	s.WithMilvusConfig("dataCoord.gc.dataViewInterval", "2")
	s.WithMilvusConfig("dataCoord.gc.dropTolerance", "8")
	s.WithMilvusConfig("streaming.walRecovery.flush.messageThreshold", "1")
	s.dispatchSuite.SetupSuite()
}

func (s *gcSuite) TestPinnedMixAcrossGC() {
	for _, pk := range []schemapb.DataType{schemapb.DataType_Int64, schemapb.DataType_VarChar} {
		s.Run(pk.String(), func() { s.checkPinnedMixAcrossGC(pk) })
	}
}

func (s *gcSuite) checkPinnedMixAcrossGC(pk schemapb.DataType) {
	ctx, cancel := context.WithTimeout(s.T().Context(), 5*time.Minute)
	defer cancel()
	target, control := s.newTypedPipeline(ctx, false, pk), s.newTypedPipeline(ctx, false, pk)
	parents, ids, readers := s.prepareMix(ctx, target, false)
	peers, peerIDs, _ := s.prepareMix(ctx, control, false)
	before := s.parentObjects(ctx, target.pk, parents)
	// Keep a full minute for release, query completion and its trace even
	// when setup has consumed most of the case deadline.
	const pinGrace = time.Minute
	caseDeadline, _ := ctx.Deadline()
	workDeadline := time.Now().Add(3 * time.Minute)
	if latest := caseDeadline.Add(-pinGrace); latest.Before(workDeadline) {
		workDeadline = latest
	}
	checkBudget := func() {
		left := time.Until(workDeadline)
		s.Require().Positivef(left, "work budget exhausted, remaining=%s", left)
	}
	checkBudget()
	work, stop := context.WithDeadline(ctx, workDeadline)
	defer stop()
	// An inner Eventually or RPC can fail before the pre-release check.
	defer func() {
		if work.Err() == context.DeadlineExceeded {
			s.T().Logf("work budget exhausted, remaining=%s", time.Until(workDeadline))
		}
	}()
	finish := s.startPinnedFor(ctx, time.Until(workDeadline.Add(pinGrace)), target.name, target.reader, parents[ids[0]], readers...)
	output := s.mergeParents(work, target, ids)
	live := s.verifyL1(work, target.reader, target.pk, output, target.reader.orderedIDs(), nil)

	// Require a later retirement to be collected. Sleeping a fixed number of
	// seconds alone says nothing about checkpoint progress or a stopped GC.
	s.mergeParents(work, control, peerIDs)
	s.waitReclaimed(work, control.name, peers)
	s.Require().Equal(before, s.parentObjects(work, target.pk, parents), "pinned parent objects changed")
	// A retired parent may already be Dropped, but its catalog record must
	// outlive the pinned read even when all its objects are still intact.
	current, err := s.Cluster.ShowSegments(target.name)
	s.Require().NoError(err)
	var retained []int64
	for _, seg := range current {
		if parents[seg.GetID()] != nil {
			retained = append(retained, seg.GetID())
		}
	}
	s.Require().ElementsMatch(ids, retained, "pinned parent metadata was reclaimed")
	checkBudget()
	stop()
	finish()
	s.waitReclaimed(ctx, target.name, parents)
	s.verifyStaticReload(ctx, target.name, target.reader, target.pk, output, target.reader.orderedIDs(), live)
}

// Read the exact pinned revision and its objects directly from storage.
// A warm reader can still answer after a premature physical deletion.
func (s *gcSuite) parentObjects(ctx context.Context, pk int64, parents map[int64]*datapb.SegmentInfo) map[string][32]byte {
	cfg := compaction.CreateStorageConfig()
	cfg.RootPath = s.Cluster.RootPath()
	objects := make(map[string][32]byte)
	capture := func(key string) {
		data, err := s.Cluster.ChunkManager.Read(ctx, key)
		s.Require().NoError(err, key)
		s.Require().NotEmpty(data, key)
		objects[key] = sha256.Sum256(data)
	}
	for _, parent := range parents {
		manifest := parent.GetManifestPath()
		m, err := storagev2.ParseManifestPath(manifest)
		s.Require().NoError(err)
		capture(storagev2.ManifestObjectPath(m.BasePath, m.ManifestVersion))
		groups, err := packed.ReadManifestColumnGroups(manifest, cfg)
		s.Require().NoError(err)
		s.Require().NotEmpty(groups)
		for _, group := range groups {
			s.Require().NotEmpty(group.Files)
			for _, file := range group.Files {
				capture(file.Path)
			}
		}
		stats, err := packed.GetManifestStats(manifest, cfg)
		s.Require().NoError(err)
		s.Require().NotEmpty(stats[fmt.Sprintf("bloom_filter.%d", pk)].Paths)
		for _, stat := range stats {
			for _, key := range stat.Paths {
				capture(key)
			}
		}
		entries, err := packed.GetManifestIndexInfos(manifest, cfg)
		s.Require().NoError(err)
		s.Require().NoError(observation.CheckIndexes(parent, entries, pk, []int64{-pk}))
		for _, entry := range entries {
			index := s.verifyLookup(ctx, parent, entry.FieldID, entry.IndexID, entries, nil)
			for key, digest := range index.files {
				objects[key] = digest
			}
		}
	}
	return objects
}

func (s *gcSuite) mergeParents(ctx context.Context, table pipelineTable, ids []int64) *datapb.SegmentInfo {
	c := s.Cluster.MilvusClient
	job, err := c.ManualCompaction(ctx, &milvuspb.ManualCompactionRequest{CollectionID: table.collection})
	s.Require().NoError(merr.CheckRPCCall(job, err))
	s.Require().Positive(job.GetCompactionPlanCount())
	var out *datapb.SegmentInfo
	s.Require().Eventually(func() bool {
		state, err := c.GetCompactionState(ctx, &milvuspb.GetCompactionStateRequest{CompactionID: job.GetCompactionID()})
		if merr.CheckRPCCall(state, err) != nil || state.GetState() != commonpb.CompactionState_Completed {
			return false
		}
		info, err := c.GetQuerySegmentInfo(ctx, &milvuspb.GetQuerySegmentInfoRequest{CollectionName: table.name})
		if merr.CheckRPCCall(info, err) != nil || len(info.GetInfos()) != 1 {
			return false
		}
		out = s.segment(table.name, info.GetInfos()[0].GetSegmentID())
		return out != nil && len(out.GetCompactionFrom()) == len(ids) && table.indexesReady(out) && observation.AllSealed(info.GetInfos(), []int64{out.GetID()})
	}, remaining(ctx, 45*time.Second), 300*time.Millisecond, "Mix did not hand off %v", ids)
	s.Require().ElementsMatch(ids, out.GetCompactionFrom())
	table.reader.growingID = out.GetID()
	s.verifyRead(ctx, table.name, table.reader, out, "I", "system_reader")
	return out
}

func (s *gcSuite) waitReclaimed(ctx context.Context, name string, parents map[int64]*datapb.SegmentInfo) {
	var prefixes []string
	for _, parent := range parents {
		m, err := storagev2.ParseManifestPath(parent.GetManifestPath())
		s.Require().NoError(err)
		prefixes = append(prefixes, m.BasePath+"/")
	}
	s.Require().Eventually(func() bool {
		segments, err := s.Cluster.ShowSegments(name)
		if err != nil {
			return false
		}
		for _, seg := range segments {
			if parents[seg.GetID()] != nil {
				return false
			}
		}
		for _, prefix := range prefixes {
			found := false
			err := s.Cluster.ChunkManager.WalkWithPrefix(ctx, prefix, true, func(*storage.ChunkObjectInfo) bool { found = true; return false })
			if err != nil || found {
				return false
			}
		}
		return true
	}, remaining(ctx, 45*time.Second), 500*time.Millisecond, "GC left segment metadata or objects under %v", prefixes)
}

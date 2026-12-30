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

package cmek

import (
	"context"
	"fmt"
	"maps"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/tests/integration/cmek/inspector"
)

func TestKeyPropagationFlush(t *testing.T) {
	for _, version := range []int64{2, 3} {
		for _, fault := range []bool{false, true} {
			t.Run(fmt.Sprintf("v%d/key_unavailable=%t", version, fault), func(t *testing.T) {
				suite.Run(t, &propagationFlushSuite{version: version, fault: fault})
			})
		}
	}
}

type propagationFlushSuite struct {
	RawDataSuite
	fixture PropagationFixture
	version int64
	fault   bool
}

func (s *propagationFlushSuite) SetupSuite() {
	s.fixture.Dir = s.T().TempDir()
	s.WithMilvusConfig("MILVUS_CMEK_FIXTURE_CONTROL", s.fixture.Dir)
	s.SetupRawData(s.version)
}

func (s *propagationFlushSuite) TestFlush() {
	defer s.fixture.Restore(s.T())
	ctx, cancel := context.WithTimeout(s.Cluster.GetContext(), 5*time.Minute)
	defer cancel()
	campaign := ConsumerCampaign("propagation_flush")
	description := s.PrepareRawDataCollection(ctx, campaign)
	collection, collectionID := description.GetCollectionName(), description.GetCollectionID()
	prefixes := []string{
		fmt.Sprintf("insert_log/%d", collectionID),
		fmt.Sprintf("stats_log/%d", collectionID),
		fmt.Sprintf("delta_log/%d", collectionID),
	}
	before := s.ObjectSnapshot(ctx, prefixes...)
	s.Require().Empty(before)
	fault := KeyFaultControl{
		Role: "streamingnode", EZID: s.EZID, CollectionID: collectionID,
		Operation: "unsafe", Caller: "(*BulkPackWriterV2).getPluginContext",
	}
	if s.fault {
		s.fixture.SetFault(s.T(), fault)
	}
	fields, expected := ConsumerBatch(0, 128, 1)
	insert := s.InsertRawDataBatch(ctx, description, fields, len(expected))
	type flushResult struct {
		response *milvuspb.FlushResponse
		err      error
	}
	flushed := make(chan flushResult, 1)
	// Flush now waits for consuming-side L1/L0 completion. Observe the fault
	// while that same request is in flight, then let it finish after recovery.
	go func() {
		response, err := s.Cluster.MilvusClient.Flush(ctx, &milvuspb.FlushRequest{
			DbName: s.DBName, CollectionNames: []string{collection},
		})
		flushed <- flushResult{response, err}
	}()
	if s.fault {
		s.fixture.WaitForRetry(s.T(), fault, func() {
			s.Require().True(maps.Equal(before, s.ObjectSnapshot(ctx, prefixes...)),
				"key-unavailable flush created or overwrote target objects, including unpublished files")
			select {
			case result := <-flushed:
				s.T().Fatalf("original Flush returned while writer key was unavailable: response=%v err=%v", result.response, result.err)
			default:
			}
			state, err := s.Cluster.MixCoordClient.GetFlushState(ctx, &datapb.GetFlushStateRequest{
				FlushTs: insert.GetTimestamp(), CollectionID: collectionID,
			})
			s.Require().NoError(merr.CheckRPCCall(state, err))
			s.Require().False(state.GetFlushed(), "original batch completed while writer key was unavailable")
			segments, err := s.Cluster.ShowSegmentsWithDB(s.DBName, collection)
			s.Require().NoError(err)
			ids := make([]int64, 0, len(segments))
			for _, segment := range segments {
				ids = append(ids, segment.GetID())
			}
			if len(ids) == 0 {
				return // Segment allocation may not yet have reached DataCoord.
			}
			info, err := s.Cluster.MixCoordClient.GetSegmentInfo(ctx, &datapb.GetSegmentInfoRequest{
				SegmentIDs: ids, IncludeUnHealthy: true,
			})
			if err = merr.CheckRPCCall(info, err); err != nil {
				// A newly allocated segment may not yet have been reported.
				s.Require().ErrorIs(err, merr.ErrSegmentNotFound)
				return
			}
			for _, position := range info.GetChannelCheckpoint() {
				if position != nil {
					s.Require().Less(position.GetTimestamp(), insert.GetTimestamp(),
						"flush checkpoint passed the blocked input batch")
				}
			}
			for _, segment := range info.GetInfos() {
				s.Require().NotEqual(commonpb.SegmentState_Flushed, segment.GetState())
			}
		})
		// No new insert or flush request: recovery must finish this exact batch.
		s.fixture.Restore(s.T())
	}
	var flush *milvuspb.FlushResponse
	select {
	case result := <-flushed:
		s.Require().NoError(merr.CheckRPCCall(result.response, result.err))
		flush = result.response
	case <-ctx.Done():
		s.T().Fatalf("original Flush did not finish after key recovery: %v", ctx.Err())
	}
	ids := flush.GetFlushCollSegIDs()[collection].GetData()
	s.Require().NotEmpty(ids)
	flushTs := flush.GetCollFlushTs()[collection]
	s.WaitForFlush(ctx, ids, flushTs, s.DBName, collection)
	segments := s.rawFlushedSegments(collection, ids)
	var rows int64
	for _, segment := range segments {
		rows += segment.GetNumOfRows()
		s.Require().Equal(s.version, segment.GetStorageVersion())
	}
	s.Require().Equal(int64(len(expected)), rows)
	var manifests map[int64]inspector.ManifestLocatorV3
	if s.version == 3 {
		manifests, _ = s.InspectRawDataV3(ctx, segments, collectionID, "")
	} else {
		objects, err := inspector.LocateRawDataV2(s.Cluster.RootPath(), segments)
		s.Require().NoError(err)
		s.Require().NotEmpty(objects)
		for _, object := range objects {
			raw, err := s.Cluster.ChunkManager.Read(ctx, object.Path)
			s.Require().NoError(err)
			_, err = inspector.InspectEncryptedParquet(raw, s.EZID, collectionID)
			s.Require().NoError(err, "object=%s", object.Path)
		}
	}
	status, err := s.Cluster.MilvusClient.ReleaseCollection(ctx, &milvuspb.ReleaseCollectionRequest{
		DbName: s.DBName, CollectionName: collection,
	})
	s.Require().NoError(merr.CheckRPCCall(status, err))
	s.CheckCollectionCacheReleased(collectionID)
	status, err = s.Cluster.MilvusClient.LoadCollection(ctx, &milvuspb.LoadCollectionRequest{
		DbName: s.DBName, CollectionName: collection, ReplicaNumber: 1, LoadFields: campaign.LoadFields,
	})
	s.Require().NoError(merr.CheckRPCCall(status, err))
	s.WaitForLoadWithDB(ctx, s.DBName, collection)
	if s.version == 3 {
		s.waitParquetReadSnapshot(ctx, collectionID, manifests)
	} else {
		s.AssertRawLoadedSegments(ctx, collectionID, segments)
	}
	s.AssertConsumerRows(ctx, collection, expected)
	s.T().Logf("stage=flush-recovered storage=%d ez=%d collection=%d segments=%v rows=%d fault=%t",
		s.version, s.EZID, collectionID, ids, rows, s.fault)
}

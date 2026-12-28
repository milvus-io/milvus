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
	"crypto/sha256"
	"fmt"
	"maps"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
	"github.com/milvus-io/milvus/tests/integration"
	"github.com/milvus-io/milvus/tests/integration/cmek/inspector"
)

type RawDataV3ConsumerSuite struct{ RawDataSuite }

func (s *RawDataV3ConsumerSuite) SetupSuite() {
	s.PhysicalIndexThreshold = 256
	s.SetupRawData(3)
}

func TestRawDataV3ConsumerSuite(t *testing.T) {
	suite.Run(t, new(RawDataV3ConsumerSuite))
}

func (s *RawDataV3ConsumerSuite) TestV3EncryptedManifestBuildIndex() {
	s.runV3EncryptedManifestBuildIndex()
}

func (s *RawDataSuite) sealedV3ObjectDigests(ctx context.Context, segments []*datapb.SegmentInfo, collectionID int64) (map[int64]inspector.ManifestLocatorV3, map[string][sha256.Size]byte) {
	locators, _ := s.InspectRawDataV3(ctx, segments, collectionID, "")
	digests := make(map[string][sha256.Size]byte)
	for _, locator := range locators {
		raw, err := s.Cluster.ChunkManager.Read(ctx, locator.ObjectPath())
		s.Require().NoError(err)
		digests[locator.ObjectPath()] = sha256.Sum256(raw)
		objects, err := inspector.ParseParquetObjectsV3(raw, locator.BasePath)
		s.Require().NoError(err)
		for _, object := range objects {
			data, err := s.Cluster.ChunkManager.Read(ctx, object.Path)
			s.Require().NoError(err)
			digests[object.Path] = sha256.Sum256(data)
		}
	}
	return locators, digests
}

func (s *RawDataSuite) waitPhysicalHNSW(ctx context.Context, description *milvuspb.DescribeCollectionResponse,
	segments []*datapb.SegmentInfo, fieldID, indexID int64,
) map[int64]int64 {
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	ids := make([]int64, 0, len(segments))
	for _, segment := range segments {
		ids = append(ids, segment.GetID())
	}
	var last string
	for {
		response, err := s.Cluster.MixCoordClient.GetIndexInfos(ctx, &indexpb.GetIndexInfoRequest{
			CollectionID: description.GetCollectionID(), SegmentIDs: ids,
		})
		if err = merr.CheckRPCCall(response, err); err == nil {
			builds := make(map[int64]int64)
			for _, segment := range segments {
				info := response.GetSegmentInfo()[segment.GetID()]
				if info == nil {
					break
				}
				for _, index := range info.GetIndexInfos() {
					if index.GetFieldID() == fieldID && index.GetIndexID() == indexID && index.GetBuildID() > 0 && len(index.GetIndexFilePaths()) > 0 {
						builds[segment.GetID()] = index.GetBuildID()
						for _, object := range index.GetIndexFilePaths() {
							s.Require().NotEmpty(object)
						}
					}
				}
			}
			if len(builds) == len(segments) {
				return builds
			}
			last = fmt.Sprintf("physical builds=%v want=%v", builds, ids)
		} else {
			last = err.Error()
		}
		select {
		case <-ctx.Done():
			s.T().Fatalf("HNSW physical index not built: %s: %v", last, ctx.Err())
		case <-ticker.C:
		}
	}
}

func (s *RawDataSuite) runV3EncryptedManifestBuildIndex() {
	ctx, cancel := context.WithTimeout(s.Cluster.GetContext(), 8*time.Minute)
	defer cancel()
	name := "canonical_hnsw"
	total := 512
	campaign := ConsumerCampaign(name)
	description := s.PrepareRawDataCollection(ctx, campaign)
	fields, expected := ConsumerBatch(0, total, 1)
	campaign.fields = fields
	s.InsertRawDataBatch(ctx, description, fields, total)
	segments := s.FlushConsumerCollection(ctx, description)
	var indexed *datapb.SegmentInfo
	for _, segment := range segments {
		if segment.GetNumOfRows() > int64(s.PhysicalIndexThreshold) || (s.PhysicalIndexThreshold == 0 && segment.GetNumOfRows() > 1024) {
			indexed = segment
		}
	}
	s.Require().NotNil(indexed, "no segment exceeds physical index threshold")
	beforeLocators, beforeDigests := s.sealedV3ObjectDigests(ctx, segments, description.GetCollectionID())
	collection := description.GetCollectionName()
	release, err := s.Cluster.MilvusClient.ReleaseCollection(ctx, &milvuspb.ReleaseCollectionRequest{DbName: s.DBName, CollectionName: collection})
	s.Require().NoError(merr.CheckRPCCall(release, err))
	s.waitParquetReleased(ctx, description.GetCollectionID())
	dropped, err := s.Cluster.MilvusClient.DropIndex(ctx, &milvuspb.DropIndexRequest{
		DbName: s.DBName, CollectionName: collection, IndexName: "raw_float_vector",
	})
	s.Require().NoError(merr.CheckRPCCall(dropped, err))
	created, err := s.Cluster.MilvusClient.CreateIndex(ctx, &milvuspb.CreateIndexRequest{
		DbName: s.DBName, CollectionName: collection, FieldName: "float_vector", IndexName: "cmek_hnsw",
		ExtraParams: integration.ConstructIndexParam(RawDataDim, integration.IndexHNSW, metric.L2),
	})
	s.Require().NoError(merr.CheckRPCCall(created, err))
	s.WaitForIndexBuiltWithDB(ctx, s.DBName, collection, "float_vector")
	indexDescription, err := s.Cluster.MilvusClient.DescribeIndex(ctx, &milvuspb.DescribeIndexRequest{
		DbName: s.DBName, CollectionName: collection, FieldName: "float_vector", IndexName: "cmek_hnsw",
	})
	s.Require().NoError(merr.CheckRPCCall(indexDescription, err))
	s.Require().Len(indexDescription.GetIndexDescriptions(), 1)
	index := indexDescription.GetIndexDescriptions()[0]
	s.Require().Equal(commonpb.IndexState_Finished, index.GetState())
	s.Require().Equal(integration.IndexHNSW, PropertyValue(index.GetParams(), common.IndexTypeKey))
	s.Require().Positive(index.GetIndexID())
	fieldIDs := RequestedFieldIDs(description.GetSchema(), []string{"float_vector"})
	s.Require().Len(fieldIDs, 1)
	builds := s.waitPhysicalHNSW(ctx, description, segments, fieldIDs[0], index.GetIndexID())
	s.Require().Contains(builds, indexed.GetID(), "above-threshold segment lacks physical HNSW")
	afterSegments := s.currentParquetSegments(ctx, description.GetCollectionID())
	afterLocators, afterDigests := s.sealedV3ObjectDigests(ctx, afterSegments, description.GetCollectionID())
	s.Require().Len(afterLocators, len(beforeLocators))
	for segmentID, before := range beforeLocators {
		s.Require().Contains(afterLocators, segmentID)
		after := afterLocators[segmentID]
		s.Require().Equal(before.BasePath, after.BasePath, "index publication must preserve the source segment lineage")
		s.Require().Greater(after.Version, before.Version, "physical HNSW publication must advance the manifest")
		// The source revision remains immutable. Only the new index metadata
		// belongs in a new revision; its encrypted raw-data objects stay exact.
		raw, err := s.Cluster.ChunkManager.Read(ctx, before.ObjectPath())
		s.Require().NoError(err)
		s.Require().Equal(beforeDigests[before.ObjectPath()], sha256.Sum256(raw), "index build changed its source manifest bytes")
		delete(beforeDigests, before.ObjectPath())
		delete(afterDigests, after.ObjectPath())
	}
	s.Require().True(maps.Equal(beforeDigests, afterDigests), "encrypted raw-data objects changed during HNSW build")
	load, err := s.Cluster.MilvusClient.LoadCollection(ctx, &milvuspb.LoadCollectionRequest{
		DbName: s.DBName, CollectionName: collection, ReplicaNumber: 1, LoadFields: campaign.LoadFields,
	})
	s.Require().NoError(merr.CheckRPCCall(load, err))
	s.WaitForLoadWithDB(ctx, s.DBName, collection)
	s.WaitLoadedHNSW(ctx, description, builds, fieldIDs[0], index.GetIndexID())
	s.waitParquetReadSnapshot(ctx, description.GetCollectionID(), afterLocators)
	s.AssertConsumerRows(ctx, collection, expected)
	s.AssertHNSWSearch(ctx, collection, 0)
	s.AssertHNSWSearch(ctx, collection, int64(total-1))
	s.T().Logf("stage=hnsw-complete source=%s collection=%d index=%d buildIDs=%v rows=%d", name, description.GetCollectionID(), index.GetIndexID(), builds, total)
}

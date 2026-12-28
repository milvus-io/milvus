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
	"testing"
	"time"

	"github.com/stretchr/testify/suite"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type RawDataV2Suite struct {
	RawDataSuite
}

func (s *RawDataV2Suite) SetupSuite() {
	s.SetupRawData(2)
}

func (s *RawDataV2Suite) TestNullDefaultAndEmptyValues() {
	s.runRawDataCampaign(newRawValuesCampaign())
}

func (s *RawDataV2Suite) TestRawScalar() {
	s.runRawDataCampaign(newRawScalarCampaign())
}

func (s *RawDataV2Suite) TestRawVector() {
	s.runRawDataCampaign(newRawVectorCampaign())
}

func (s *RawDataV2Suite) TestStructArray() {
	s.runRawDataCampaign(newStructArrayCampaign())
}

func TestRawDataV2Suite(t *testing.T) {
	suite.Run(t, new(RawDataV2Suite))
}

func (s *RawDataV2Suite) runRawDataCampaign(c RawDataCampaign) {
	ctx, cancel := context.WithTimeout(s.Cluster.GetContext(), 3*time.Minute)
	defer cancel()
	description, segments := s.prepareRawDataCampaign(ctx, c)
	collection, collectionID := description.GetCollectionName(), description.GetCollectionID()
	s.InspectRawObjects(ctx, segments, collectionID)
	s.assertNoPhysicalVectorIndex(ctx, segments, description.GetSchema())
	release, err := s.Cluster.MilvusClient.ReleaseCollection(ctx, &milvuspb.ReleaseCollectionRequest{DbName: s.DBName, CollectionName: collection})
	s.Require().NoError(merr.CheckRPCCall(release, err))
	s.CheckCollectionCacheReleased(collectionID)
	load, err := s.Cluster.MilvusClient.LoadCollection(ctx, &milvuspb.LoadCollectionRequest{DbName: s.DBName, CollectionName: collection, ReplicaNumber: 1, LoadFields: c.LoadFields})
	s.Require().NoError(merr.CheckRPCCall(load, err))
	s.WaitForLoadWithDB(ctx, s.DBName, collection)
	s.assertLoadedFields(ctx, collectionID, RequestedFieldIDs(description.GetSchema(), c.LoadFields))
	s.AssertRawLoadedSegments(ctx, collectionID, segments)
	s.assertRawDataOracle(ctx, collection, c)
	s.assertNoPhysicalVectorIndex(ctx, segments, description.GetSchema())
}

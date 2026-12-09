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
	"sort"
	"time"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func (s *RawDataSuite) assertNoPhysicalVectorIndex(ctx context.Context, segments []*datapb.SegmentInfo, schema *schemapb.CollectionSchema) {
	ids := make([]int64, 0, len(segments))
	idSet := make(map[int64]struct{}, len(segments))
	for _, segment := range segments {
		ids = append(ids, segment.GetID())
		idSet[segment.GetID()] = struct{}{}
	}
	vectorIDs := make(map[int64]struct{})
	fields := append([]*schemapb.FieldSchema(nil), schema.GetFields()...)
	for _, field := range schema.GetStructArrayFields() {
		fields = append(fields, field.GetFields()...)
	}
	for _, field := range fields {
		if typeutil.IsVectorType(field.GetDataType()) {
			vectorIDs[field.GetFieldID()] = struct{}{}
		}
	}
	s.Require().NotEmpty(ids)
	s.Require().NotEmpty(vectorIDs)
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		response, err := s.Cluster.MixCoordClient.GetIndexInfos(ctx, &indexpb.GetIndexInfoRequest{CollectionID: segments[0].GetCollectionID(), SegmentIDs: ids})
		s.Require().NoError(merr.CheckRPCCall(response, err))
		liveAll, err := s.Cluster.ShowSegmentsWithDB(s.DBName, schema.GetName())
		s.Require().NoError(err)
		live := make([]*datapb.SegmentInfo, 0, len(segments))
		for _, segment := range liveAll {
			if _, ok := idSet[segment.GetID()]; ok {
				live = append(live, segment)
			}
		}
		if len(live) == len(segments) && completeVectorIndexMetadata(response, live, vectorIDs) {
			for _, segment := range live {
				for _, info := range response.GetSegmentInfo()[segment.GetID()].GetIndexInfos() {
					if _, ok := vectorIDs[info.GetFieldID()]; ok {
						s.Require().Empty(info.GetIndexFilePaths(), "raw vector segment %d has a physical index", segment.GetID())
					}
				}
				for _, summary := range segment.GetIndexSummaries() {
					if _, ok := vectorIDs[summary.GetFieldId()]; ok {
						s.Require().False(summary.GetHasArtifact(), "raw vector segment %d has a physical index summary", segment.GetID())
					}
				}
			}
			return
		}
		select {
		case <-ctx.Done():
			s.T().Fatal(ctx.Err())
		case <-ticker.C:
		}
	}
}

func completeVectorIndexMetadata(response *indexpb.GetIndexInfoResponse, segments []*datapb.SegmentInfo, vectorFieldIDs map[int64]struct{}) bool {
	if response == nil {
		return false
	}
	for _, segment := range segments {
		seen := make(map[int64]int, len(vectorFieldIDs))
		seenBuilds := make(map[int64]map[int64]struct{}, len(vectorFieldIDs))
		record := func(fieldID, buildID int64) {
			if _, target := vectorFieldIDs[fieldID]; !target {
				return
			}
			if buildID > 0 {
				if seenBuilds[fieldID] == nil {
					seenBuilds[fieldID] = make(map[int64]struct{})
				}
				if _, dup := seenBuilds[fieldID][buildID]; dup {
					return
				}
				seenBuilds[fieldID][buildID] = struct{}{}
			}
			seen[fieldID]++
		}
		for _, info := range response.GetSegmentInfo()[segment.GetID()].GetIndexInfos() {
			record(info.GetFieldID(), info.GetBuildID())
		}
		for _, summary := range segment.GetIndexSummaries() {
			record(summary.GetFieldId(), summary.GetBuildId())
		}
		for fieldID := range vectorFieldIDs {
			if seen[fieldID] != 1 {
				return false
			}
		}
	}
	return true
}

func (s *RawDataSuite) assertLoadedFields(ctx context.Context, collectionID int64, expected []int64) {
	response, err := s.Cluster.MixCoordClient.ShowLoadCollections(ctx, &querypb.ShowCollectionsRequest{CollectionIDs: []int64{collectionID}})
	s.Require().NoError(merr.CheckRPCCall(response, err))
	s.Require().Equal([]int64{collectionID}, response.GetCollectionIDs())
	s.Require().Len(response.GetLoadFields(), 1)
	actual := append([]int64(nil), response.GetLoadFields()[0].GetData()...)
	sort.Slice(actual, func(i, j int) bool { return actual[i] < actual[j] })
	sort.Slice(expected, func(i, j int) bool { return expected[i] < expected[j] })
	s.Require().Equal(expected, actual)
}

func (s *RawDataSuite) cleanupRawCollection(collection string) {
	s.cleanupRawCollectionInDB(s.DBName, collection)
}

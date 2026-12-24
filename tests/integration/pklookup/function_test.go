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
	"strconv"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/pklookupfixture"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/tests/integration"
)

func (s *pipelineSuite) TestFunctionMaterialization() {
	for _, order := range []string{"lookup_first", "function_first"} {
		s.Run(order, func() {
			ctx, cancel := context.WithTimeout(s.T().Context(), 5*time.Minute)
			defer cancel()
			restore := s.Cluster.MustModifyMilvusConfig(map[string]string{"dataCoord.compaction.bumpSchemaVersion.enabled": "true"})
			defer restore()
			table := s.newPipeline(ctx, false)
			target := s.armPipeline(table, table.pk, -table.pk, "")
			s.writePipeline(ctx, table, 1)
			var hit pklookupfixture.Receipt
			s.Require().Eventually(func() bool {
				var ok bool
				hit, ok = target.Held()
				if !ok {
					return false
				}
				seg := s.segment(table.name, hit.SegmentID)
				return summary(seg, table.scalar).GetHasArtifact() && summary(seg, table.vector).GetHasArtifact()
			}, remaining(ctx, time.Minute), 200*time.Millisecond)
			original := s.segment(table.name, hit.SegmentID)
			r := table.reader
			r.growingID = hit.SegmentID
			s.verifyRead(ctx, table.name, r, original, "F", "pk2offset")
			initial := s.verifyL1(ctx, r, table.pk, original, r.orderedIDs(), &hit)
			if order == "lookup_first" {
				s.Require().NoError(target.Release())
				s.Require().Eventually(func() bool { return table.indexesReady(s.segment(table.name, hit.SegmentID)) }, remaining(ctx, time.Minute), 250*time.Millisecond)
				original = s.segment(table.name, hit.SegmentID)
				s.verifyPipelineDispatch(original, -table.pk, hit)
				published := s.verifyL1(ctx, r, table.pk, original, r.orderedIDs(), nil)
				s.verifyPublication(initial, published, -table.pk)
				initial = published
			}
			c := s.Cluster.MilvusClient
			added, err := c.AlterCollectionSchema(ctx, &milvuspb.AlterCollectionSchemaRequest{
				CollectionName: table.name,
				Action: &milvuspb.AlterCollectionSchemaRequest_Action{Op: &milvuspb.AlterCollectionSchemaRequest_Action_AddRequest{
					AddRequest: &milvuspb.AlterCollectionSchemaRequest_AddRequest{
						FieldInfos: []*milvuspb.AlterCollectionSchemaRequest_FieldInfo{{
							FieldSchema: &schemapb.FieldSchema{Name: "sparse", DataType: schemapb.DataType_SparseFloatVector},
							IndexName:   "sparse", ExtraParams: []*commonpb.KeyValuePair{{Key: "index_type", Value: "SPARSE_INVERTED_INDEX"}, {Key: "metric_type", Value: "BM25"}},
						}},
						FuncSchema: []*schemapb.FunctionSchema{{Name: "lookup_bm25", Type: schemapb.FunctionType_BM25, InputFieldNames: []string{"color"}, OutputFieldNames: []string{"sparse"}}},
					},
				}},
			})
			s.Require().NoError(err)
			s.Require().NotNil(added.GetAlterStatus())
			s.Require().NoError(merr.Error(added.GetAlterStatus()))
			desc, err := c.DescribeCollection(ctx, &milvuspb.DescribeCollectionRequest{CollectionName: table.name})
			s.Require().NoError(merr.CheckRPCCall(desc, err))
			var sparse int64
			for _, field := range desc.GetSchema().GetFields() {
				if field.GetName() == "sparse" {
					sparse = field.GetFieldID()
				}
			}
			s.Require().Positive(sparse)
			s.Require().Eventually(func() bool {
				now := s.segment(table.name, hit.SegmentID)
				return now.GetSchemaVersion() >= desc.GetSchema().GetVersion() && manifestVersion(now) > manifestVersion(original)
			}, remaining(ctx, time.Minute), 250*time.Millisecond)
			// Finish the peer index before releasing PK publication so any
			// subsequent manifest change can be attributed to the held task.
			s.WaitForIndexBuilt(ctx, table.name, "sparse")
			indexes, err := c.DescribeIndex(ctx, &milvuspb.DescribeIndexRequest{CollectionName: table.name, IndexName: "sparse"})
			s.Require().NoError(merr.CheckRPCCall(indexes, err))
			s.Require().Len(indexes.GetIndexDescriptions(), 1)
			index := indexes.GetIndexDescriptions()[0]
			s.Require().Equal("sparse", index.GetFieldName())
			sparseID := index.GetIndexID()
			s.Require().Positive(sparseID)
			var materialized physicalData
			if order == "function_first" {
				current := s.segment(table.name, hit.SegmentID)
				s.Require().Nil(summary(current, -table.pk))
				materialized = s.verifyL1(ctx, r, table.pk, current, r.orderedIDs(), &hit)
				s.verifyBM25(ctx, materialized, sparse, sparseID, r.rows)
				s.Require().NoError(target.Release())
			}
			s.Require().Eventually(func() bool { return table.indexesReady(s.segment(table.name, hit.SegmentID)) }, remaining(ctx, time.Minute), 250*time.Millisecond)
			after := s.segment(table.name, hit.SegmentID)
			s.verifyPipelineDispatch(after, -table.pk, hit)
			data := s.verifyL1(ctx, r, table.pk, after, r.orderedIDs(), nil)
			s.verifyBM25(ctx, data, sparse, sparseID, r.rows)
			if order == "function_first" {
				s.verifyPublication(materialized, data, -table.pk)
			}
			for id, snapshot := range initial.indexes {
				s.Require().Equal(snapshot, data.indexes[id], "materialization changed index %d", id)
			}
			for key, snapshot := range initial.stats {
				s.Require().Equal(snapshot, data.stats[key], "materialization changed stats %s", key)
			}
			for file, digest := range initial.dataDigests {
				s.Require().Equal(digest, data.dataDigests[file])
			}
			checkBM25Search := func() {
				for _, term := range []string{"green", "red"} {
					req := integration.ConstructSearchRequestWithConsistencyLevel("", table.name, "pk == 4095", "sparse", schemapb.DataType_SparseFloatVector, []string{"token"}, "BM25", map[string]any{}, 1, 8, 5, -1, false, commonpb.ConsistencyLevel_Strong)
					ph, err := proto.Marshal(&commonpb.PlaceholderGroup{Placeholders: []*commonpb.PlaceholderValue{{Tag: "$0", Type: commonpb.PlaceholderType_VarChar, Values: [][]byte{[]byte(term)}}}})
					s.Require().NoError(err)
					req.SearchInput = &milvuspb.SearchRequest_PlaceholderGroup{PlaceholderGroup: ph}
					result, err := c.Search(ctx, req)
					s.Require().NoError(merr.CheckRPCCall(result, err))
					keys := result.GetResults().GetIds().GetIntId().GetData()
					if term == "green" {
						s.Require().Equal([]int64{4095}, keys)
					} else {
						s.Require().Empty(keys)
					}
				}
			}
			// Reload can repair a stale binding. Check the published revision and the
			// new sparse field on the existing loaded collection first.
			s.verifyRead(ctx, table.name, r, after, "BM25Published", "system_reader")
			checkBM25Search()
			s.verifyStaticReload(ctx, table.name, r, table.pk, after, r.orderedIDs(), data)
			checkBM25Search()
			dropped, err := c.AlterCollectionSchema(ctx, &milvuspb.AlterCollectionSchemaRequest{
				CollectionName: table.name, Action: &milvuspb.AlterCollectionSchemaRequest_Action{
					Op: &milvuspb.AlterCollectionSchemaRequest_Action_DropRequest{DropRequest: &milvuspb.AlterCollectionSchemaRequest_DropRequest{
						DropFunctionOutputFields: true,
						Identifier:               &milvuspb.AlterCollectionSchemaRequest_DropRequest_FunctionName{FunctionName: "lookup_bm25"},
					}},
				},
			})
			s.Require().NoError(err)
			s.Require().NotNil(dropped.GetAlterStatus())
			s.Require().NoError(merr.Error(dropped.GetAlterStatus()))
			current, err := c.DescribeCollection(ctx, &milvuspb.DescribeCollectionRequest{CollectionName: table.name})
			s.Require().NoError(merr.CheckRPCCall(current, err))
			s.Require().Empty(current.GetSchema().GetFunctions())
			for _, field := range current.GetSchema().GetFields() {
				s.Require().NotEqual(sparse, field.GetFieldID())
				s.Require().NotEqual("sparse", field.GetName())
			}
			var replacement *datapb.SegmentInfo
			s.Require().Eventually(func() bool {
				all, err := s.Cluster.ShowSegmentsWithDB("", table.name)
				if err != nil {
					return false
				}
				for _, seg := range all {
					if seg.GetID() != hit.SegmentID && seg.GetLevel() == datapb.SegmentLevel_L1 && !seg.GetIsInvisible() && seg.GetState() == commonpb.SegmentState_Flushed && table.indexesReady(seg) {
						replacement = seg
						return true
					}
				}
				return false
			}, remaining(ctx, 90*time.Second), time.Second, "missing physical rewrite after dropping function")
			s.Require().Contains(replacement.GetCompactionFrom(), hit.SegmentID)
			s.Require().NotEqual(hit.BuildID, summary(replacement, -table.pk).GetBuildId())
			rewritten := s.verifyL1(ctx, r, table.pk, replacement, r.orderedIDs(), nil)
			s.Require().False(hasColumn(rewritten, sparse))
			s.Require().NotContains(rewritten.stats, fmt.Sprintf("bm25.%d", sparse))
			s.Require().NotContains(rewritten.indexes, sparseID)
			for _, idx := range replacement.GetIndexSummaries() {
				s.Require().NotEqual(sparse, idx.GetFieldId())
				s.Require().NotEqual(sparseID, idx.GetIndexId())
			}
			s.Require().Equal(current.GetSchema().GetVersion(), replacement.GetSchemaVersion())
			for file := range rewritten.dataDigests {
				s.Require().NotContains(data.dataDigests, file)
			}
			r.growingID = replacement.GetID()
			s.verifyRead(ctx, table.name, r, replacement, "BM25Dropped", "system_reader")
			s.verifyStaticReload(ctx, table.name, r, table.pk, replacement, r.orderedIDs(), rewritten)
		})
	}
}

func (s *pipelineSuite) verifyBM25(ctx context.Context, data physicalData, field, index int64, rows int) {
	s.T().Helper()
	s.Require().True(hasColumn(data, field))
	s.Require().Contains(data.indexes, index)
	artifact := data.indexes[index]
	s.Require().Equal(field, artifact.entry.FieldID)
	s.Require().Equal("SPARSE_INVERTED_INDEX", artifact.entry.IndexType)
	s.Require().NotEmpty(artifact.files)
	key := fmt.Sprintf("bm25.%d", field)
	s.Require().Contains(data.stats, key)
	stat := data.stats[key]
	s.Require().NotEmpty(stat.files)
	var documents, tokens int64
	for file := range stat.files {
		blob, err := s.Cluster.ChunkManager.Read(ctx, file)
		s.Require().NoError(err, file)
		stats := storage.NewBM25Stats()
		s.Require().NoError(stats.Deserialize(blob), file)
		documents += stats.NumRow()
		tokens += stats.NumToken()
	}
	// Each color is exactly one token, either "red" or "green".
	s.Require().EqualValues(rows, documents)
	s.Require().EqualValues(rows, tokens)
}

func hasColumn(data physicalData, id int64) bool {
	for _, group := range data.groups {
		for _, column := range group.Columns {
			if column == strconv.FormatInt(id, 10) {
				return true
			}
		}
	}
	return false
}

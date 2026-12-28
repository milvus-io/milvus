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
	"math"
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
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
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
				for _, probe := range []struct {
					term   string
					id, df int64
				}{
					{"green", 4095, 1},
					{"red", 4095, 0}, // no match
					{"red", 4094, int64(r.rows) - 1},
				} {
					req := integration.ConstructSearchRequestWithConsistencyLevel("", table.name, r.predicate(probe.id), "sparse", schemapb.DataType_SparseFloatVector, []string{"token"}, "BM25", map[string]any{}, 1, 8, 5, -1, false, commonpb.ConsistencyLevel_Strong)
					ph, err := proto.Marshal(&commonpb.PlaceholderGroup{Placeholders: []*commonpb.PlaceholderValue{{Tag: "$0", Type: commonpb.PlaceholderType_VarChar, Values: [][]byte{[]byte(probe.term)}}}})
					s.Require().NoError(err)
					req.SearchInput = &milvuspb.SearchRequest_PlaceholderGroup{PlaceholderGroup: ph}
					result, err := c.Search(ctx, req)
					s.Require().NoError(merr.CheckRPCCall(result, err))
					out := result.GetResults()
					s.Require().NotNil(out)
					keys := out.GetIds().GetIntId().GetData()
					if probe.df == 0 {
						s.Require().Equal([]int64{0}, out.GetTopks())
						s.Require().Empty(keys)
						s.Require().Empty(out.GetScores())
						continue
					}
					s.Require().Equal([]int64{1}, out.GetTopks())
					s.Require().Equal([]int64{probe.id}, keys)
					s.Require().Len(out.GetFieldsData(), 1)
					token := out.GetFieldsData()[0]
					s.Require().Equal("token", token.GetFieldName())
					s.Require().Equal([]int64{probe.id * 101}, token.GetScalars().GetLongData().GetData())
					// One token per document and query, so TF=1 and DL=avgDL.
					s.Require().Len(out.GetScores(), 1)
					s.Require().InDelta(colorIDF(int64(r.rows), probe.df), out.GetScores()[0], 1e-6, probe.term)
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
			// The function output was appended as its own group. Dropping it
			// must restore the original data objects without rebuilding the PK.
			var projected *datapb.SegmentInfo
			s.Require().Eventually(func() bool {
				projected = s.segment(table.name, hit.SegmentID)
				return projected.GetState() == commonpb.SegmentState_Flushed &&
					!projected.GetIsInvisible() && table.indexesReady(projected) &&
					projected.GetSchemaVersion() == current.GetSchema().GetVersion() &&
					manifestVersion(projected) > manifestVersion(after)
			}, remaining(ctx, 90*time.Second), time.Second, "missing in-place publication after dropping function")
			s.Require().Equal(hit.BuildID, summary(projected, -table.pk).GetBuildId())
			remainingData := s.verifyL1(ctx, r, table.pk, projected, r.orderedIDs(), nil)
			s.Require().False(hasColumn(remainingData, sparse))
			s.Require().Equal(initial.dataDigests, remainingData.dataDigests)
			s.Require().Equal(initial.stats, remainingData.stats)
			s.Require().NotContains(remainingData.stats, fmt.Sprintf("bm25.%d", sparse))
			s.Require().NotContains(remainingData.indexes, sparseID)
			for id, snapshot := range data.indexes {
				if id != sparseID {
					s.Require().Equal(snapshot, remainingData.indexes[id], "drop changed index %d", id)
				}
			}
			for _, idx := range projected.GetIndexSummaries() {
				s.Require().NotEqual(sparse, idx.GetFieldId())
				s.Require().NotEqual(sparseID, idx.GetIndexId())
			}
			s.verifyRead(ctx, table.name, r, projected, "BM25Dropped", "system_reader")
			s.verifyStaticReload(ctx, table.name, r, table.pk, projected, r.orderedIDs(), remainingData)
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
	stats := storage.NewBM25Stats()
	for file := range stat.files {
		blob, err := s.Cluster.ChunkManager.Read(ctx, file)
		s.Require().NoError(err, file)
		// Deserialize accumulates counts across the segment's files.
		s.Require().NoError(stats.Deserialize(blob), file)
	}
	s.Require().NoError(checkColorStats(stats, int64(rows)))
}

func colorIDF(rows, df int64) float64 {
	return math.Log1p((float64(rows-df) + 0.5) / (float64(df) + 0.5))
}

// The reversed fixture contains one green row and all remaining rows are red.
// Check the per-term document frequencies independently of the aggregate header.
func checkColorStats(stats *storage.BM25Stats, rows int64) error {
	if stats.NumRow() != rows || stats.NumToken() != rows {
		return fmt.Errorf("expected %d color documents and tokens, got %d and %d", rows, stats.NumRow(), stats.NumToken())
	}
	for term, df := range map[string]int64{"green": 1, "red": rows - 1} {
		tf := make([]byte, 8)
		typeutil.SparseFloatRowSetAt(tf, 0, typeutil.HashString2LessUint32(term), 1)
		got := typeutil.SparseFloatRowValueAt(stats.BuildIDF(tf), 0)
		want := colorIDF(rows, df)
		if math.IsNaN(float64(got)) || math.Abs(float64(got)-want) > 1e-6 {
			return fmt.Errorf("BM25 %s DF=%d expected IDF=%g, got %g", term, df, want, got)
		}
	}
	return nil
}

func (s *pipelineSuite) TestBM25StatsIntegrity() {
	red := map[uint32]float32{typeutil.HashString2LessUint32("red"): 1}
	green := map[uint32]float32{typeutil.HashString2LessUint32("green"): 1}
	original := storage.NewBM25Stats()
	original.Append(red, red, green)
	s.Require().NoError(checkColorStats(original, 3))
	blob, err := original.Serialize()
	s.Require().NoError(err)
	// Keep the version and both int64 counts but remove the entire DF table.
	header, err := storage.NewBM25StatsWithBytes(blob[:4+8+8])
	s.Require().NoError(err)
	s.Require().ErrorContains(checkColorStats(header, 3), "DF=")
	swapped := storage.NewBM25Stats()
	swapped.Append(red, green, green)
	s.Require().ErrorContains(checkColorStats(swapped, 3), "DF=")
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

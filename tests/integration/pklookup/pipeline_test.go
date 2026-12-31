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
	"os"
	"path/filepath"
	"strconv"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/pklookupfixture"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
	"github.com/milvus-io/milvus/tests/integration"
	"github.com/milvus-io/milvus/tests/integration/pklookup/observation"
)

type pipelineTable struct {
	name                                               string
	collection, pk, body, attrs, token, vector, scalar int64
	reader                                             *readCase
}

func (s *dispatchSuite) newPipeline(ctx context.Context, stats bool) pipelineTable {
	return s.newTypedPipeline(ctx, stats, schemapb.DataType_Int64)
}

func (s *dispatchSuite) newTypedPipeline(ctx context.Context, stats bool, pk schemapb.DataType) pipelineTable {
	c := s.Cluster.MilvusClient
	table := pipelineTable{name: "pipeline_" + funcutil.GenRandomStr(), reader: &readCase{rows: 4096, pk: pk}}
	schema := table.reader.schema(table.name)
	for _, field := range schema.Fields {
		if field.Name == "color" {
			field.TypeParams = append(field.TypeParams, &commonpb.KeyValuePair{Key: "enable_analyzer", Value: "true"})
		}
	}
	if stats {
		text := varchar("body")
		text.TypeParams = append(text.TypeParams, &commonpb.KeyValuePair{Key: "enable_analyzer", Value: "true"}, &commonpb.KeyValuePair{Key: "enable_match", Value: "true"})
		schema.Fields = append(schema.Fields, text, &schemapb.FieldSchema{Name: "attrs", DataType: schemapb.DataType_JSON})
	}
	data, err := proto.Marshal(schema)
	s.Require().NoError(err)
	status, err := c.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{CollectionName: table.name, Schema: data, ShardsNum: 1, ConsistencyLevel: commonpb.ConsistencyLevel_Strong})
	s.Require().NoError(merr.CheckRPCCall(status, err))
	desc, err := c.DescribeCollection(ctx, &milvuspb.DescribeCollectionRequest{CollectionName: table.name})
	s.Require().NoError(merr.CheckRPCCall(desc, err))
	table.collection = desc.GetCollectionID()
	for _, f := range desc.GetSchema().GetFields() {
		switch f.GetName() {
		case "pk":
			table.pk = f.GetFieldID()
		case "body":
			table.body = f.GetFieldID()
		case "token":
			table.token = f.GetFieldID()
		case "attrs":
			table.attrs = f.GetFieldID()
		}
	}
	s.Require().Positive(table.pk)
	table.reader.pkField = table.pk
	for _, spec := range []struct {
		name, field string
		params      []*commonpb.KeyValuePair
		id          *int64
	}{
		{"vec_hnsw", integration.FloatVecField, integration.ConstructIndexParam(8, integration.IndexHNSW, "L2"), &table.vector},
		{"token_sort", "token", []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: common.PKIndexTypeSTLSort}}, &table.scalar},
	} {
		status, err = c.CreateIndex(ctx, &milvuspb.CreateIndexRequest{CollectionName: table.name, FieldName: spec.field, IndexName: spec.name, ExtraParams: spec.params})
		s.Require().NoError(merr.CheckRPCCall(status, err))
		indexes, err := c.DescribeIndex(ctx, &milvuspb.DescribeIndexRequest{CollectionName: table.name, IndexName: spec.name})
		s.Require().NoError(merr.CheckRPCCall(indexes, err))
		s.Require().Len(indexes.GetIndexDescriptions(), 1)
		*spec.id = indexes.GetIndexDescriptions()[0].GetIndexID()
		s.Require().Positive(*spec.id)
	}
	s.load(ctx, table.name)
	return table
}

func (s *dispatchSuite) writePipeline(ctx context.Context, table pipelineTable, parts int) {
	c := s.Cluster.MilvusClient
	all := table.reader.fields()
	n := table.reader.rows
	if table.body > 0 {
		body := integration.NewVarCharSameFieldData("body", n, "orange")
		body.Type = schemapb.DataType_VarChar
		values := make([][]byte, n)
		for i, id := range all[0].GetScalars().GetLongData().GetData() {
			if id%2 == 0 {
				body.GetScalars().GetStringData().Data[i] = "apple"
			}
			values[i] = []byte(fmt.Sprintf("{\"bucket\":%d}", id%3))
		}
		all = append(all, body, &schemapb.FieldData{Type: schemapb.DataType_JSON, FieldName: "attrs", Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
			Data: &schemapb.ScalarField_JsonData{JsonData: &schemapb.JSONArray{Data: values}},
		}}})
	}
	for part := 0; part < parts; part++ {
		fields := all
		if parts > 1 {
			fields = make([]*schemapb.FieldData, len(all))
			for i := part; i < n; i += parts {
				typeutil.AppendFieldData(fields, all, int64(i))
			}
		}
		inserted, err := c.Insert(ctx, &milvuspb.InsertRequest{CollectionName: table.name, NumRows: uint32(n / parts), HashKeys: integration.GenerateHashKeys(n / parts), FieldsData: fields})
		s.Require().NoError(merr.CheckRPCCall(inserted, err))
		s.Require().EqualValues(n/parts, inserted.GetInsertCnt())
		flushed, err := c.Flush(ctx, &milvuspb.FlushRequest{CollectionNames: []string{table.name}})
		s.Require().NoError(merr.CheckRPCCall(flushed, err))
	}
}

func (s *dispatchSuite) armPipeline(table pipelineTable, field, index int64, kind string) pklookupfixture.Target {
	dir, err := os.MkdirTemp(s.root, "pipeline-")
	s.Require().NoError(err)
	workers := s.Cluster.GetAllDataNodes()
	s.Require().Len(workers, 1)
	target := pklookupfixture.Target{
		Dir: dir, CollectionID: table.collection, FieldID: field, IndexID: index, Fault: kind,
		WorkerID: workers[0].GetNodeID(), PID: workers[0].PID(), BindDeadline: time.Now().Add(3 * time.Minute), HoldFor: 3 * time.Minute,
	}
	path := filepath.Join(s.root, "active.json")
	s.Require().NoError(target.Arm(path))
	s.T().Cleanup(func() {
		s.NoError(target.Release())
		s.NoError(os.Remove(path))
	})
	return target
}

func (s *pipelineSuite) TestStatsCoexistence() {
	for _, job := range []indexpb.StatsSubJob{indexpb.StatsSubJob_TextIndexJob, indexpb.StatsSubJob_JsonKeyIndexJob} {
		s.Run(job.String(), func() {
			ctx, cancel := context.WithTimeout(s.T().Context(), 4*time.Minute)
			defer cancel()
			table := s.newPipeline(ctx, true)
			field := table.body
			if job == indexpb.StatsSubJob_JsonKeyIndexJob {
				field = table.attrs
			}
			s.Require().Positive(field)
			target := s.armPipeline(table, field, 0, job.String())
			s.writePipeline(ctx, table, 1)
			var hit pklookupfixture.StatsReceipt
			var before *datapb.SegmentInfo
			s.Require().Eventually(func() bool {
				var ok bool
				hit, ok = target.StatsHit()
				if !ok {
					return false
				}
				before = s.segment(table.name, hit.Segment)
				if !table.indexesReady(before) {
					return false
				}
				if field == table.body {
					return before.GetJsonKeyStats()[table.attrs] != nil
				}
				return before.GetTextStatsLogs()[table.body] != nil
			}, remaining(ctx, 100*time.Second), 500*time.Millisecond, "independent stats/index jobs did not finish: %s", job)
			s.T().Logf("held stats %+v", hit)
			s.Require().Equal(target.WorkerID, hit.Worker)
			s.Require().Equal(field, hit.Field)
			s.Require().Positive(hit.Task)
			s.Require().Positive(hit.Build)
			s.checkStats(ctx, table, before, hit, false)
			initial := s.verifyL1(ctx, table.reader, table.pk, before, table.reader.orderedIDs(), nil)
			s.Require().NoError(target.Release())
			var after *datapb.SegmentInfo
			s.Require().Eventually(func() bool {
				after = s.segment(table.name, hit.Segment)
				return after.GetJsonKeyStats()[table.attrs] != nil && after.GetTextStatsLogs()[table.body] != nil
			}, remaining(ctx, time.Minute), 250*time.Millisecond)
			s.Require().Greater(manifestVersion(after), manifestVersion(before))
			s.checkStats(ctx, table, after, hit, true)
			published := s.verifyL1(ctx, table.reader, table.pk, after, table.reader.orderedIDs(), nil)
			s.verifyStatsPublication(initial, published, table, hit.Field)
			table.reader.growingID = hit.Segment
			s.verifyRead(ctx, table.name, table.reader, after, "StatsPublished", "system_reader")
			s.checkStatsQuery(ctx, table)
			s.verifyStaticReload(ctx, table.name, table.reader, table.pk, after, table.reader.orderedIDs(), published)
			s.checkStats(ctx, table, s.segment(table.name, after.GetID()), hit, true)
			s.checkStatsQuery(ctx, table)
		})
	}
}

// Releasing a held pipeline result must publish the exact attempt we observed.
func (s *dispatchSuite) verifyPipelineDispatch(seg *datapb.SegmentInfo, indexID int64, hit pklookupfixture.Receipt) {
	s.T().Helper()
	s.Require().Equal(hit.SegmentID, seg.GetID())
	s.Require().Equal(hit.IndexID, indexID)
	idx := summary(seg, indexID)
	s.Require().Equal(hit.BuildID, idx.GetBuildId())
	s.Require().Equal(hit.IndexVersion, idx.GetIndexVersion())
}

func (t pipelineTable) indexesReady(seg *datapb.SegmentInfo) bool {
	return summary(seg, -t.pk).GetHasArtifact() && summary(seg, t.scalar).GetHasArtifact() && summary(seg, t.vector).GetHasArtifact()
}

func (s *dispatchSuite) checkStats(ctx context.Context, t pipelineTable, seg *datapb.SegmentInfo, hit pklookupfixture.StatsReceipt, released bool) {
	if hit.Kind != "" {
		s.Require().NoError(hit.CheckCatalog(seg, released))
	}
	cfg := compaction.CreateStorageConfig()
	cfg.RootPath = s.Cluster.RootPath()
	stats, err := packed.GetManifestStats(seg.GetManifestPath(), cfg)
	s.Require().NoError(err)
	for _, item := range []struct {
		prefix       string
		field, build int64
	}{
		{"text_index", t.body, seg.GetTextStatsLogs()[t.body].GetBuildID()},
		{"json_stats", t.attrs, seg.GetJsonKeyStats()[t.attrs].GetBuildID()},
	} {
		key := fmt.Sprintf("%s.%d", item.prefix, item.field)
		entry, ok := stats[key]
		if hit.Field == item.field && !released {
			s.Require().False(ok)
			continue
		}
		s.Require().True(ok, key)
		s.Require().Positive(item.build)
		var size int64
		for _, file := range entry.Paths {
			size += s.objectSize(ctx, file)
		}
		s.Require().NoError(observation.CheckStats(seg, item.prefix, item.field, entry.Metadata, entry.Paths, size))
	}
}

func (s *pipelineSuite) TestEmptyFlush() {
	for _, dtype := range []schemapb.DataType{schemapb.DataType_Int64, schemapb.DataType_VarChar} {
		s.Run(dtype.String(), func() {
			ctx, cancel := context.WithTimeout(s.T().Context(), time.Minute)
			defer cancel()
			c := s.Cluster.MilvusClient
			name := "empty_" + funcutil.GenRandomStr()
			reader := readCase{pk: dtype}
			schema, err := proto.Marshal(reader.schema(name))
			s.Require().NoError(err)
			status, err := c.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{CollectionName: name, Schema: schema, ShardsNum: 1})
			s.Require().NoError(merr.CheckRPCCall(status, err))
			flushed, err := c.Flush(ctx, &milvuspb.FlushRequest{CollectionNames: []string{name}})
			s.Require().NoError(merr.CheckRPCCall(flushed, err))
			s.Require().Empty(flushed.GetCollSegIDs()[name].GetData())
			s.setupRead(ctx, name)
			result, err := c.Query(ctx, &milvuspb.QueryRequest{CollectionName: name, ConsistencyLevel: commonpb.ConsistencyLevel_Strong, OutputFields: []string{"count(*)"}})
			s.Require().NoError(merr.CheckRPCCall(result, err))
			s.Require().Len(result.GetFieldsData(), 1)
			s.Require().Equal([]int64{0}, result.GetFieldsData()[0].GetScalars().GetLongData().GetData())
			segments, err := s.Cluster.ShowSegmentsWithDB("", name)
			s.Require().NoError(err)
			for _, seg := range segments {
				s.Require().Zero(seg.GetNumOfRows())
				s.Require().Empty(seg.GetIndexSummaries())
				s.Require().False(seg.GetManifestHasIndex())
			}
		})
	}
}

func (s *pipelineSuite) TestMixPublication() {
	for _, mode := range []string{"ordinary", "staged", "sorted_inputs"} {
		s.Run(mode, func() {
			ctx, cancel := context.WithTimeout(s.T().Context(), 6*time.Minute)
			defer cancel()
			config := map[string]string{"dataCoord.segmentChange.enabled": strconv.FormatBool(mode == "staged")}
			if mode == "sorted_inputs" {
				config["dataCoord.segmentPKReadyPolicy"] = "sorted"
			}
			restore := s.Cluster.MustModifyMilvusConfig(config)
			s.T().Cleanup(restore)
			table := s.newPipeline(ctx, false)
			parents, ids, want := s.prepareMix(ctx, table, mode == "sorted_inputs")
			c := s.Cluster.MilvusClient
			target := s.armPipeline(table, table.pk, -table.pk, "")
			compact, err := c.ManualCompaction(ctx, &milvuspb.ManualCompactionRequest{CollectionID: table.collection})
			s.Require().NoError(merr.CheckRPCCall(compact, err))
			s.Require().Positive(compact.GetCompactionPlanCount())
			var hit pklookupfixture.Receipt
			var output *datapb.SegmentInfo
			s.Require().Eventually(func() bool {
				var ok bool
				hit, ok = target.Held()
				if !ok {
					return false
				}
				output = s.segment(table.name, hit.SegmentID)
				return summary(output, table.vector).GetHasArtifact() && summary(output, table.scalar).GetHasArtifact()
			}, remaining(ctx, 120*time.Second), 300*time.Millisecond, "no held mix output with both user indexes")
			s.Require().Equal(strconv.FormatBool(mode == "staged"), target.Config()["dataCoord.segmentChange.enabled"])
			s.Require().ElementsMatch(ids, output.GetCompactionFrom())
			s.Require().NotContains(parents, output.GetID())
			s.Require().Equal(mode == "staged", output.GetIsInvisible())
			initial := s.verifyL1(ctx, table.reader, table.pk, output, table.reader.orderedIDs(), &hit)
			s.verifyProbe(ctx, table.name, table.reader, "MixHeld", want, fullReadLimit)
			// Hold a real pre-delete query across the parent-to-output handoff.
			// Both parent readers and their original rows must survive it.
			var finishPinned func()
			if mode == "ordinary" {
				finishPinned = s.startPinned(ctx, table.name, table.reader, parents[ids[0]], want...)
			}
			// Keep the original sealed-only variant for sorted parents.
			verifyLive := func() { s.queryRows(ctx, table.name, table.reader, fullReadLimit) }
			if mode != "sorted_inputs" {
				live := *table.reader
				s.checkFilters(ctx, table.name, &live)
				removedAt := s.deleteMixed(ctx, table.name, &live, 10)
				table.reader.omitTen = true
				s.queryRows(ctx, table.name, table.reader, fullReadLimit)
				inserted, err := c.Insert(ctx, &milvuspb.InsertRequest{CollectionName: table.name, FieldsData: live.updatedFields(), NumRows: 1, HashKeys: integration.GenerateHashKeys(1)})
				s.Require().NoError(merr.CheckRPCCall(inserted, err))
				s.Require().EqualValues(1, inserted.GetInsertCnt())
				s.Require().Greater(inserted.GetTimestamp(), removedAt)
				live.stage = updated
				verifyLive = func() {
					s.queryRows(ctx, table.name, &live, fullReadLimit)
					s.checkFilters(ctx, table.name, &live)
				}
			}
			for range 3 {
				verifyLive()
			}
			s.Require().True(time.Now().Before(hit.HoldDeadline))
			s.Require().NoError(target.Release())
			var after *datapb.SegmentInfo
			s.waitForMix(ctx, verifyLive, func() bool {
				state, err := c.GetCompactionState(ctx, &milvuspb.GetCompactionStateRequest{CompactionID: compact.GetCompactionID()})
				if merr.CheckRPCCall(state, err) != nil || state.GetState() != commonpb.CompactionState_Completed {
					return false
				}
				after = s.segment(table.name, hit.SegmentID)
				if !table.indexesReady(after) || after.GetIsInvisible() {
					return false
				}
				info, err := c.GetQuerySegmentInfo(ctx, &milvuspb.GetQuerySegmentInfoRequest{CollectionName: table.name})
				if merr.CheckRPCCall(info, err) != nil || !observation.AllSealed(info.GetInfos(), []int64{hit.SegmentID}) {
					return false
				}
				for _, q := range info.GetInfos() {
					if _, old := parents[q.GetSegmentID()]; old {
						return false
					}
				}
				return true
			})
			s.verifyPipelineDispatch(after, -table.pk, hit)
			published := s.verifyL1(ctx, table.reader, table.pk, after, table.reader.orderedIDs(), nil)
			s.verifyPublication(initial, published, -table.pk)
			table.reader.growingID = hit.SegmentID
			verifyLive()
			s.verifyRead(ctx, table.name, table.reader, after, "I", "system_reader")
			if finishPinned != nil {
				for _, parent := range parents {
					s.verifyManifest(ctx, parent)
				}
				finishPinned()
			}
			s.verifyStaticReload(ctx, table.name, table.reader, table.pk, after, table.reader.orderedIDs(), published)
			verifyLive()
		})
	}
}

// An in-progress lookup may occupy a scheduler slot. It must not prevent
// other indexes, another collection or a forced merge from making progress.
func (s *pipelineSuite) TestForceMergeWhileHeld() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 5*time.Minute)
	defer cancel()
	blocked := s.newPipeline(ctx, false)
	target := s.armPipeline(blocked, blocked.pk, -blocked.pk, "")
	s.writePipeline(ctx, blocked, 1)
	var hit pklookupfixture.Receipt
	s.Require().Eventually(func() bool {
		var ok bool
		hit, ok = target.Held()
		return ok
	}, remaining(ctx, time.Minute), 250*time.Millisecond)
	hold, stop := context.WithDeadline(ctx, hit.HoldDeadline)
	defer stop()
	control := s.newPipeline(hold, false)
	s.writePipeline(hold, control, 2)
	parents := make(map[int64]*datapb.SegmentInfo)
	s.Require().Eventually(func() bool {
		all, err := s.Cluster.ShowSegmentsWithDB("", control.name)
		if err != nil {
			return false
		}
		clear(parents)
		for _, seg := range all {
			if seg.GetState() == commonpb.SegmentState_Flushed && !seg.GetIsInvisible() && control.indexesReady(seg) {
				parents[seg.GetID()] = seg
			}
		}
		return len(parents) == 2
	}, remaining(hold, time.Minute), 250*time.Millisecond)
	var inputs []int64
	for id, seg := range parents {
		s.Require().False(seg.GetIsSorted())
		s.Require().EqualValues(control.reader.rows/2, seg.GetNumOfRows())
		s.verifyManifest(hold, seg)
		inputs = append(inputs, id)
	}
	c := s.Cluster.MilvusClient
	s.queryRows(hold, control.name, control.reader, fullReadLimit)
	request, err := c.ManualCompaction(hold, &milvuspb.ManualCompactionRequest{CollectionID: control.collection, TargetSize: 2048})
	s.Require().NoError(merr.CheckRPCCall(request, err))
	s.Require().Positive(request.GetCompactionPlanCount())
	var output *datapb.SegmentInfo
	s.Require().Eventually(func() bool {
		state, err := c.GetCompactionState(hold, &milvuspb.GetCompactionStateRequest{CompactionID: request.GetCompactionID()})
		if merr.CheckRPCCall(state, err) != nil || state.GetState() != commonpb.CompactionState_Completed {
			return false
		}
		all, err := s.Cluster.ShowSegmentsWithDB("", control.name)
		if err != nil {
			return false
		}
		output = nil
		for _, seg := range all {
			if seg.GetState() != commonpb.SegmentState_Flushed || seg.GetIsInvisible() || seg.GetLevel() != datapb.SegmentLevel_L1 {
				continue
			}
			if output != nil || parents[seg.GetID()] != nil || !control.indexesReady(seg) {
				return false
			}
			output = seg
		}
		return output != nil
	}, remaining(hold, 90*time.Second), 300*time.Millisecond, "control collection did not merge during hold")
	s.Require().ElementsMatch(inputs, output.GetCompactionFrom())
	control.reader.growingID = output.GetID()
	s.verifyL1(hold, control.reader, control.pk, output, control.reader.orderedIDs(), nil)
	s.verifyRead(hold, control.name, control.reader, output, "I", "system_reader")
	before := s.segment(blocked.name, hit.SegmentID)
	s.Require().True(summary(before, blocked.vector).GetHasArtifact())
	s.Require().True(summary(before, blocked.scalar).GetHasArtifact())
	blocked.reader.growingID = hit.SegmentID
	s.verifyRead(hold, blocked.name, blocked.reader, before, "F", "pk2offset")
	initial := s.verifyL1(hold, blocked.reader, blocked.pk, before, blocked.reader.orderedIDs(), &hit)
	s.Require().NoError(hold.Err())
	s.Require().NoError(target.Release())
	s.Require().Eventually(func() bool { return blocked.indexesReady(s.segment(blocked.name, hit.SegmentID)) }, remaining(ctx, time.Minute), 200*time.Millisecond)
	after := s.segment(blocked.name, hit.SegmentID)
	s.verifyPipelineDispatch(after, -blocked.pk, hit)
	s.verifyPublication(initial, s.verifyL1(ctx, blocked.reader, blocked.pk, after, blocked.reader.orderedIDs(), nil), -blocked.pk)
	s.verifyRead(ctx, blocked.name, blocked.reader, after, "I", "system_reader")
}

func (s *dispatchSuite) checkStatsQuery(ctx context.Context, table pipelineTable) {
	result, err := s.Cluster.MilvusClient.Query(ctx, &milvuspb.QueryRequest{
		CollectionName:   table.name,
		ConsistencyLevel: commonpb.ConsistencyLevel_Strong, Expr: "pk in [1, 2, 4, 10, 12] and text_match(body, \"apple\") and attrs[\"bucket\"] == 1", OutputFields: []string{"token"},
	})
	s.Require().NoError(merr.CheckRPCCall(result, err))
	var tokens []int64
	for _, f := range result.GetFieldsData() {
		if f.GetFieldName() == "token" {
			tokens = f.GetScalars().GetLongData().GetData()
		}
	}
	s.Require().ElementsMatch([]int64{404, 1010}, tokens)
}

func (s *dispatchSuite) prepareMix(ctx context.Context, table pipelineTable, sorted bool) (map[int64]*datapb.SegmentInfo, []int64, []observation.Read) {
	s.writePipeline(ctx, table, 2)
	parents := map[int64]*datapb.SegmentInfo{}
	s.Require().Eventually(func() bool {
		all, err := s.Cluster.ShowSegmentsWithDB("", table.name)
		if err != nil {
			return false
		}
		clear(parents)
		for _, seg := range all {
			if seg.GetState() != commonpb.SegmentState_Flushed || seg.GetIsInvisible() || seg.GetLevel() != datapb.SegmentLevel_L1 {
				continue
			}
			if !summary(seg, table.vector).GetHasArtifact() || !summary(seg, table.scalar).GetHasArtifact() {
				return false
			}
			if sorted {
				if !seg.GetIsSorted() {
					return false
				}
			} else if !table.indexesReady(seg) {
				return false
			}
			if table.body > 0 && (seg.GetTextStatsLogs()[table.body] == nil || seg.GetJsonKeyStats()[table.attrs] == nil) {
				return false
			}
			parents[seg.GetID()] = seg
		}
		return len(parents) == 2
	}, remaining(ctx, 90*time.Second), 500*time.Millisecond, "missing ready mix parents")
	node := s.Cluster.GetAllQueryNodes()[0].GetNodeID()
	var ids []int64
	var want []observation.Read
	for id, parent := range parents {
		s.verifyManifest(ctx, parent)
		s.Require().EqualValues(table.reader.rows/2, parent.GetNumOfRows())
		ids = append(ids, id)
		path := "system_reader"
		indexID := -table.pk
		if sorted {
			path = "sorted"
			indexID = 0
		}
		want = append(want, observation.Read{Node: node, Segment: id, Manifest: manifestVersion(parent), IndexID: indexID, Path: path, Returned: parent.GetNumOfRows()})
	}
	if sorted {
		reset := s.Cluster.MustModifyMilvusConfig(map[string]string{"dataCoord.segmentPKReadyPolicy": "either"})
		s.T().Cleanup(reset)
	}
	c := s.Cluster.MilvusClient
	status, err := c.ReleaseCollection(ctx, &milvuspb.ReleaseCollectionRequest{CollectionName: table.name})
	s.Require().NoError(merr.CheckRPCCall(status, err))
	s.load(ctx, table.name)
	s.verifyProbe(ctx, table.name, table.reader, "Reload", want, fullReadLimit)
	return parents, ids, want
}

func (s *pipelineSuite) TestMixPrerequisites() {
	for _, tc := range []struct {
		name              string
		staging, optional bool
		stats             indexpb.StatsSubJob
	}{
		{name: "ordinary_scalar"},
		{name: "staged_scalar", staging: true},
		{name: "optional_scalar", staging: true, optional: true},
		{name: "staged_text", staging: true, stats: indexpb.StatsSubJob_TextIndexJob},
		{name: "staged_json", staging: true, stats: indexpb.StatsSubJob_JsonKeyIndexJob},
	} {
		s.Run(tc.name, func() {
			ctx, cancel := context.WithTimeout(s.T().Context(), 6*time.Minute)
			defer cancel()
			restore := s.Cluster.MustModifyMilvusConfig(map[string]string{
				"dataCoord.segmentChange.enabled":       strconv.FormatBool(tc.staging),
				"dataCoord.dataview.forceAllIndexReady": strconv.FormatBool(!tc.optional),
			})
			defer restore()
			table := s.newPipeline(ctx, true)
			parents, ids, want := s.prepareMix(ctx, table, false)
			field, index, kind := table.token, table.scalar, ""
			switch tc.stats {
			case indexpb.StatsSubJob_TextIndexJob:
				field, index, kind = table.body, 0, tc.stats.String()
			case indexpb.StatsSubJob_JsonKeyIndexJob:
				field, index, kind = table.attrs, 0, tc.stats.String()
			}
			s.Require().Positive(field)
			target := s.armPipeline(table, field, index, kind)
			c := s.Cluster.MilvusClient
			compact, err := c.ManualCompaction(ctx, &milvuspb.ManualCompactionRequest{CollectionID: table.collection})
			s.Require().NoError(merr.CheckRPCCall(compact, err))
			s.Require().Positive(compact.GetCompactionPlanCount())
			var hit pklookupfixture.Receipt
			var stats pklookupfixture.StatsReceipt
			var before *datapb.SegmentInfo
			s.Require().Eventually(func() bool {
				var ok bool
				var segment int64
				if kind == "" {
					hit, ok = target.Held()
					segment = hit.SegmentID
				} else {
					stats, ok = target.StatsHit()
					segment = stats.Segment
				}
				if !ok {
					return false
				}
				before = s.segment(table.name, segment)
				return summary(before, -table.pk).GetHasArtifact() && summary(before, table.vector).GetHasArtifact() &&
					(field == table.token || summary(before, table.scalar).GetHasArtifact()) &&
					(field == table.attrs || before.GetJsonKeyStats()[table.attrs] != nil) &&
					(field == table.body || before.GetTextStatsLogs()[table.body] != nil) &&
					(!tc.optional || !before.GetIsInvisible())
			}, remaining(ctx, 100*time.Second), 300*time.Millisecond, "missing held result or peer prerequisites")
			s.Require().ElementsMatch(ids, before.GetCompactionFrom())
			s.Require().Equal(tc.staging && !tc.optional, before.GetIsInvisible())
			if kind == "" {
				s.Require().Equal(table.scalar, hit.IndexID)
				s.Require().Nil(summary(before, table.scalar))
			} else {
				s.Require().Equal(field, stats.Field)
				s.Require().Equal(target.WorkerID, stats.Worker)
			}
			s.checkStats(ctx, table, before, stats, false)
			r := table.reader
			r.growingID = before.GetID()
			initial := s.verifyL1(ctx, r, table.pk, before, r.orderedIDs(), nil)
			if tc.optional {
				s.verifyRead(ctx, table.name, r, before, "I", "system_reader")
			} else {
				s.verifyProbe(ctx, table.name, r, "MixHeld", want, fullReadLimit)
			}
			s.checkStatsQuery(ctx, table)
			s.Require().True(time.Now().Before(target.BindDeadline))
			s.Require().NoError(target.Release())
			var after *datapb.SegmentInfo
			s.Require().Eventually(func() bool {
				after = s.segment(table.name, before.GetID())
				if !table.indexesReady(after) || after.GetIsInvisible() || after.GetTextStatsLogs()[table.body] == nil || after.GetJsonKeyStats()[table.attrs] == nil {
					return false
				}
				info, err := c.GetQuerySegmentInfo(ctx, &milvuspb.GetQuerySegmentInfoRequest{CollectionName: table.name})
				if merr.CheckRPCCall(info, err) != nil || !observation.AllSealed(info.GetInfos(), []int64{after.GetID()}) {
					return false
				}
				for _, serving := range info.GetInfos() {
					if parents[serving.GetSegmentID()] != nil {
						return false
					}
				}
				state, err := c.GetCompactionState(ctx, &milvuspb.GetCompactionStateRequest{CompactionID: compact.GetCompactionID()})
				return merr.CheckRPCCall(state, err) == nil && state.GetState() == commonpb.CompactionState_Completed
			}, remaining(ctx, 90*time.Second), 300*time.Millisecond, "no complete view after release")
			if kind == "" {
				s.verifyPipelineDispatch(after, table.scalar, hit)
			}
			s.Require().Greater(manifestVersion(after), manifestVersion(before))
			s.checkStats(ctx, table, after, stats, true)
			published := s.verifyL1(ctx, r, table.pk, after, r.orderedIDs(), nil)
			if kind == "" {
				s.verifyPublication(initial, published, table.scalar)
			} else {
				s.verifyStatsPublication(initial, published, table, stats.Field)
			}
			// A reload can repair stale readers. First verify the live takeover.
			s.verifyRead(ctx, table.name, r, after, "MixPublished", "system_reader")
			s.checkStatsQuery(ctx, table)
			s.verifyStaticReload(ctx, table.name, r, table.pk, after, r.orderedIDs(), published)
			s.checkStats(ctx, table, s.segment(table.name, after.GetID()), stats, true)
			s.checkStatsQuery(ctx, table)
		})
	}
}

// Keep assertions on the suite goroutine. Check the complete logical state
// during convergence, even if the first metadata poll already sees takeover.
func (s *dispatchSuite) waitForMix(ctx context.Context, verify func(), ready func() bool) {
	wait, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	for {
		verify()
		if ready() {
			return
		}
		select {
		case <-wait.Done():
			s.FailNow("mix did not replace its parents")
		case <-time.After(250 * time.Millisecond):
		}
	}
}

func (s *pipelineSuite) TestPublicPKSegmentIndex() {
	s.T().Skip("https://github.com/milvus-io/milvus/issues/57189 - verify public index selection after system PK load")
	ctx, cancel := context.WithTimeout(s.T().Context(), 3*time.Minute)
	defer cancel()
	table := s.newPipeline(ctx, false)
	// Reload both sealed segments and prove that their negative system
	// indexes are actually serving reads before checking the public API.
	_, ids, _ := s.prepareMix(ctx, table, false)
	s.Require().Less(table.vector, table.scalar)
	for range 32 {
		info, err := s.Cluster.MilvusClient.GetQuerySegmentInfo(ctx, &milvuspb.GetQuerySegmentInfoRequest{CollectionName: table.name})
		s.Require().NoError(merr.CheckRPCCall(info, err))
		var seen []int64
		for _, segment := range info.GetInfos() {
			seen = append(seen, segment.GetSegmentID())
			s.Require().Equal(table.vector, segment.GetIndexID())
			// QueryView reports the artifact type for a materialized index.
			s.Require().Equal(integration.IndexHNSW, segment.GetIndexName())
		}
		s.Require().ElementsMatch(ids, seen)
	}
}

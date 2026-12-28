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

package compaction

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/tests/integration"
)

type MixTextLOBSuite struct {
	integration.MiniClusterSuite
}

func TestMixTextLOB(t *testing.T) {
	suite.Run(t, new(MixTextLOBSuite))
}

func (s *MixTextLOBSuite) SetupSuite() {
	p := paramtable.Get()
	s.WithMilvusConfig(p.CommonCfg.UseLoonFFI.Key, "true")
	s.WithMilvusConfig(p.QuotaConfig.FlushLimitEnabled.Key, "false")
	s.WithMilvusConfig(p.DataNodeCfg.TextInlineThreshold.Key, "8")
	// The merge-sort path requires physically sorted inputs, even with a PK lookup index available.
	s.WithMilvusConfig(p.DataCoordCfg.SegmentPKReadyPolicy.Key, "sorted")
	s.WithMilvusConfig(p.DataNodeCfg.UseMergeSort.Key, "true")
	s.WithMilvusConfig(p.DataNodeCfg.BinLogMaxSize.Key, "65536")
	s.WithMilvusConfig(p.DataCoordCfg.SegmentMaxSize.Key, "1")
	s.WithMilvusConfig(p.DataCoordCfg.MixCompactionTriggerInterval.Key, "3600")
	s.MiniClusterSuite.SetupSuite()
}

// Each flush fits under 1 MiB but the combined rows exceed the target.
// Every row is external, so each manifest's reference count must equal
// its own row count. Across outputs each original file must be conserved.
func (s *MixTextLOBSuite) TestSplitAndReload() {
	const batch, dim = 1350, 128
	ctx, cancel := context.WithTimeout(s.Cluster.GetContext(), 6*time.Minute)
	defer cancel()
	c := s.Cluster.MilvusClient
	name := "MixTextLOB_" + funcutil.GenRandomStr()
	schema := integration.ConstructSchemaOfVecDataType(name, dim, false, schemapb.DataType_FloatVector)
	schema.Fields = append(schema.Fields, &schemapb.FieldSchema{FieldID: 102, Name: "body", DataType: schemapb.DataType_Text})
	encoded, err := proto.Marshal(schema)
	s.Require().NoError(err)
	status, err := c.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{CollectionName: name, Schema: encoded, ShardsNum: 1})
	s.Require().NoError(merr.CheckRPCCall(status, err))
	defer func() {
		status, err := c.DropCollection(ctx, &milvuspb.DropCollectionRequest{CollectionName: name})
		s.Require().NoError(merr.CheckRPCCall(status, err))
	}()
	status, err = c.CreateIndex(ctx, &milvuspb.CreateIndexRequest{
		CollectionName: name, FieldName: integration.FloatVecField, IndexName: "vec",
		ExtraParams: integration.ConstructIndexParam(dim, "FLAT", "L2"),
	})
	s.Require().NoError(merr.CheckRPCCall(status, err))

	text := func(pk int64) string { return fmt.Sprintf("external-value-%d", pk) }
	for start := int64(0); start < 2*batch; start += batch {
		body := integration.NewVarCharSameFieldData("body", batch, "")
		body.Type = schemapb.DataType_Text
		values := body.GetScalars().GetStringData().GetData()
		for i := range values {
			values[i] = text(start + int64(i))
		}
		inserted, err := c.Insert(ctx, &milvuspb.InsertRequest{
			CollectionName: name, NumRows: batch, HashKeys: integration.GenerateHashKeys(batch),
			FieldsData: []*schemapb.FieldData{
				integration.NewInt64FieldDataWithStart(integration.Int64Field, batch, start),
				integration.NewFloatVectorFieldData(integration.FloatVecField, batch, dim), body,
			},
		})
		s.Require().NoError(merr.CheckRPCCall(inserted, err))
		flushed, err := c.Flush(ctx, &milvuspb.FlushRequest{CollectionNames: []string{name}})
		s.Require().NoError(merr.CheckRPCCall(flushed, err))
		s.WaitForFlush(ctx, flushed.GetFlushCollSegIDs()[name].GetData(), flushed.GetCollFlushTs()[name], "", name)
	}

	flushedSegments := func() []*datapb.SegmentInfo {
		all, err := s.Cluster.ShowSegments(name)
		if err != nil {
			return nil
		}
		var segments []*datapb.SegmentInfo
		for _, seg := range all {
			if seg.GetState() == commonpb.SegmentState_Flushed {
				segments = append(segments, seg)
			}
		}
		return segments
	}
	s.Require().Eventually(func() bool {
		var rows int64
		for _, seg := range flushedSegments() {
			if !seg.GetIsSorted() {
				return false
			}
			rows += seg.GetNumOfRows()
		}
		return rows == 2*batch
	}, 2*time.Minute, time.Second)
	cfg := compaction.CreateStorageConfig()
	cfg.RootPath = s.Cluster.RootPath()
	counts := func(segments []*datapb.SegmentInfo) map[string]int64 {
		byPath := make(map[string]int64)
		for _, seg := range segments {
			files, err := packed.GetManifestLobFiles(seg.GetManifestPath(), cfg)
			s.Require().NoError(err)
			var refs int64
			for _, file := range files {
				s.Require().Positive(file.ValidRows)
				byPath[file.Path] += file.ValidRows
				refs += file.ValidRows
			}
			s.Require().Equal(seg.GetNumOfRows(), refs)
			s.T().Logf("segment=%d rows=%d files=%d valid_rows=%d", seg.GetID(), seg.GetNumOfRows(), len(files), refs)
		}
		return byPath
	}
	load := func() {
		s.WaitForIndexBuilt(ctx, name, integration.FloatVecField)
		status, err := c.LoadCollection(ctx, &milvuspb.LoadCollectionRequest{CollectionName: name})
		s.Require().NoError(merr.CheckRPCCall(status, err))
		s.WaitForLoad(ctx, name)
	}
	load()
	inputs := flushedSegments()
	s.Require().GreaterOrEqual(len(inputs), 2)
	before := counts(inputs)
	compacted, err := c.ManualCompaction(ctx, &milvuspb.ManualCompactionRequest{CollectionID: inputs[0].GetCollectionID(), TargetSize: 1})
	s.Require().NoError(merr.CheckRPCCall(compacted, err))
	s.Require().Eventually(func() bool {
		state, err := c.GetCompactionState(ctx, &milvuspb.GetCompactionStateRequest{CompactionID: compacted.GetCompactionID()})
		return err == nil && state.GetState() == commonpb.CompactionState_Completed && state.GetCompletedPlanNo() > 0
	}, 2*time.Minute, time.Second)
	outputs := flushedSegments()
	s.Require().GreaterOrEqual(len(outputs), 2)
	for _, out := range outputs {
		s.Require().True(out.GetIsSorted())
		s.Require().GreaterOrEqual(len(out.GetCompactionFrom()), 2)
	}
	s.Require().Equal(before, counts(outputs))

	status, err = c.ReleaseCollection(ctx, &milvuspb.ReleaseCollectionRequest{CollectionName: name})
	s.Require().NoError(merr.CheckRPCCall(status, err))
	load()
	result, err := c.Query(ctx, &milvuspb.QueryRequest{
		CollectionName: name, Expr: integration.Int64Field + " >= 0",
		OutputFields: []string{integration.Int64Field, "body"}, ConsistencyLevel: commonpb.ConsistencyLevel_Strong,
	})
	s.Require().NoError(merr.CheckRPCCall(result, err))
	var ids []int64
	var bodies []string
	for _, field := range result.GetFieldsData() {
		if field.GetFieldName() == "body" {
			bodies = field.GetScalars().GetStringData().GetData()
		} else if field.GetFieldName() == integration.Int64Field {
			ids = field.GetScalars().GetLongData().GetData()
		}
	}
	s.Require().Len(ids, 2*batch)
	s.Require().Len(bodies, len(ids))
	for i, pk := range ids {
		s.Require().Equal(text(pk), bodies[i])
	}
	s.Require().ElementsMatch(integration.GenerateInt64Array(2*batch, 0), ids)
}

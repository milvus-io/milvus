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
	"fmt"
	"path"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/importutilv2"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/tests/integration"
)

type MixedL0SnapshotSuite struct{ importTestBase }

func TestMixedL0SnapshotImport(t *testing.T) {
	suite.Run(t, new(MixedL0SnapshotSuite))
}

func (s *MixedL0SnapshotSuite) SetupSuite() {
	p := paramtable.Get()
	s.WithMilvusConfig(p.CommonCfg.UseLoonFFI.Key, "true")
	s.WithMilvusConfig(p.DataCoordCfg.EnableAutoCompaction.Key, "false")
	s.WithMilvusConfig(p.DataCoordCfg.EnableSortCompaction.Key, "false")
	s.WithMilvusConfig(p.DataCoordCfg.EnableImportV3.Key, "false")
	s.WithMilvusConfig(p.DataCoordCfg.ImportCheckIntervalHigh.Key, "0.1")
	s.WithMilvusConfig(p.DataCoordCfg.ImportScheduleInterval.Key, "0.1")
	s.importTestBase.SetupSuite()
}

func (s *MixedL0SnapshotSuite) TestRecoverExplicitPlan() {
	ctx, cancel := context.WithTimeout(s.Cluster.GetContext(), 8*time.Minute)
	defer cancel()
	const dim = 16
	c := s.Cluster
	client := c.MilvusClient
	create := func() string {
		name := "MixedSnapshot_" + funcutil.GenRandomStr()
		schema := integration.ConstructSchema(name, dim, false)
		schema.Fields = append(schema.Fields, &schemapb.FieldSchema{FieldID: 102, Name: "generation", DataType: schemapb.DataType_Int64})
		s.enCreate(ctx, schema)
		s.sebiDropCleanup(name)
		return name
	}
	source, target := create(), create()
	insert := func(start int64, count int, generation int64) {
		response, err := client.Insert(ctx, &milvuspb.InsertRequest{
			CollectionName: source, NumRows: uint32(count), FieldsData: []*schemapb.FieldData{
				integration.NewInt64FieldDataWithStart(integration.Int64Field, count, start),
				integration.NewFloatVectorFieldData(integration.FloatVecField, count, dim),
				integration.NewInt64SameFieldData("generation", count, generation),
			},
		})
		s.Require().NoError(merr.CheckRPCCall(response, err))
		s.enFlush(ctx, source)
	}
	insert(1, 4, 0)
	for _, pk := range []int{1, 2} {
		deleted, err := client.Delete(ctx, &milvuspb.DeleteRequest{
			CollectionName: source, Expr: fmt.Sprintf("%s in [%d]", integration.Int64Field, pk),
		})
		s.Require().NoError(merr.CheckRPCCall(deleted, err))
		s.Require().EqualValues(1, deleted.GetDeleteCnt())
		flushed, err := client.Flush(ctx, &milvuspb.FlushRequest{CollectionNames: []string{source}})
		s.Require().NoError(merr.CheckRPCCall(flushed, err))
		s.WaitForFlush(ctx, flushed.GetFlushCollSegIDs()[source].GetData(), flushed.GetCollFlushTs()[source], "", source)
	}
	insert(2, 1, 1)
	var inputs []*datapb.SegmentInfo
	s.Require().Eventually(func() bool {
		segments, err := c.ShowSegments(source)
		if err != nil {
			return false
		}
		inputs = inputs[:0]
		for _, seg := range segments {
			if seg.GetLevel() == datapb.SegmentLevel_L0 && seg.GetState() == commonpb.SegmentState_Flushed {
				inputs = append(inputs, seg)
			}
		}
		return len(inputs) == 2
	}, time.Minute, time.Second)
	s.RepackTestL0(ctx, inputs[1])
	location := s.sebiSnapshot(ctx, source)

	// Keep the workers offline until DataCoord has durably expanded the
	// snapshot. Both import phases must use this plan after leader recovery.
	s.Require().NoError(c.DefaultDataNode().Stop())
	resp, err := c.ProxyClient.ImportV2(ctx, &internalpb.ImportRequest{
		CollectionName: target, Files: []*internalpb.ImportFile{{Paths: []string{location}}},
		Options: []*commonpb.KeyValuePair{enKV(importutilv2.BackupFlag, "true"), enKV(importutilv2.SourceType, importutilv2.SourceTypeSnapshot)},
	})
	s.Require().NoError(merr.CheckRPCCall(resp, err))
	key := path.Join(c.RootPath(), "meta/datacoord-meta/import-job", resp.GetJobID())
	job := &datapb.ImportJob{}
	s.Require().Eventually(func() bool {
		got, err := c.EtcdCli.Get(ctx, key)
		return err == nil && len(got.Kvs) == 1 && proto.Unmarshal(got.Kvs[0].Value, job) == nil &&
			(len(job.GetSnapshotL0Sources()) != 0 || job.GetState() == internalpb.ImportJobState_Failed)
	}, time.Minute, 100*time.Millisecond)
	s.Require().NotEqual(internalpb.ImportJobState_Failed, job.GetState(), "%s", job.GetReason())
	var explicit []string
	for _, scope := range job.GetSnapshotL0Sources() {
		s.Require().Empty(scope.ManifestL0Paths)
		explicit = append(explicit, scope.LegacyL0Deltalogs...)
	}
	s.Require().Len(explicit, 2)
	s.Require().NotEqual(explicit[0], explicit[1])
	s.Require().NoError(c.DefaultMixCoord().Stop())
	c.AddMixCoord()
	c.AddDataNode()
	var progress *internalpb.GetImportProgressResponse
	s.Require().Eventually(func() bool {
		var err error
		progress, err = c.ProxyClient.GetImportProgress(ctx, &internalpb.GetImportProgressRequest{JobID: resp.JobID})
		return err == nil && merr.Ok(progress.GetStatus()) &&
			(progress.GetState() == internalpb.ImportJobState_Completed || progress.GetState() == internalpb.ImportJobState_Failed)
	}, 3*time.Minute, time.Second)
	s.Require().Equal(internalpb.ImportJobState_Completed, progress.GetState(), "%s", progress.GetReason())
	s.Require().EqualValues(3, progress.GetTotalRows())
	s.Require().EqualValues(3, progress.GetImportedRows())
	status, err := client.CreateIndex(ctx, &milvuspb.CreateIndexRequest{
		CollectionName: target, FieldName: integration.FloatVecField, IndexName: "vec",
		ExtraParams: integration.ConstructIndexParam(dim, "FLAT", "L2"),
	})
	s.Require().NoError(merr.CheckRPCCall(status, err))
	s.WaitForIndexBuilt(ctx, target, integration.FloatVecField)
	status, err = client.LoadCollection(ctx, &milvuspb.LoadCollectionRequest{CollectionName: target})
	s.Require().NoError(merr.CheckRPCCall(status, err))
	s.WaitForLoad(ctx, target)
	for gen, expected := range [][]int64{{3, 4}, {2}} {
		res, err := client.Query(ctx, &milvuspb.QueryRequest{
			CollectionName: target, Expr: fmt.Sprintf("generation == %d", gen), OutputFields: []string{integration.Int64Field},
			ConsistencyLevel: commonpb.ConsistencyLevel_Strong,
		})
		s.Require().NoError(merr.CheckRPCCall(res, err))
		s.Require().ElementsMatch(expected, res.GetFieldsData()[0].GetScalars().GetLongData().GetData())
	}
}

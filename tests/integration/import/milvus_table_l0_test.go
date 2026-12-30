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
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/tests/integration"
)

type MilvusTableL0Suite struct{ importTestBase }

func TestMilvusTableMixedL0(t *testing.T) {
	suite.Run(t, new(MilvusTableL0Suite))
}

func (s *MilvusTableL0Suite) SetupSuite() {
	p := paramtable.Get()
	s.WithMilvusConfig(p.CommonCfg.UseLoonFFI.Key, "true")
	s.WithMilvusConfig(p.QuotaConfig.FlushLimitEnabled.Key, "false")
	s.WithMilvusConfig(p.DataCoordCfg.EnableSortCompaction.Key, "false")
	s.WithMilvusConfig(p.DataCoordCfg.L0CompactionTriggerInterval.Key, "1")
	s.WithMilvusConfig(p.DataCoordCfg.LevelZeroCompactionTriggerDeltalogMinNum.Key, "1")
	s.WithMilvusConfig(p.DataCoordCfg.SingleCompactionRatioThreshold.Key, "1.0")
	s.WithMilvusConfig(p.DataCoordCfg.TaskCheckInterval.Key, "1")
	s.importTestBase.SetupSuite()
}

// A real primary key keeps the source references for QueryNode. A virtual
// primary key requires DataNode to translate the same deletes during refresh.
func (s *MilvusTableL0Suite) TestRefreshAndReload() {
	ctx, cancel := context.WithTimeout(s.Cluster.GetContext(), 8*time.Minute)
	defer cancel()
	const dim = 16
	c := s.Cluster
	client := c.MilvusClient
	source := "TableL0_" + funcutil.GenRandomStr()
	schema := integration.ConstructSchema(source, dim, false)
	schema.Fields = append(schema.Fields, &schemapb.FieldSchema{FieldID: 102, Name: "generation", DataType: schemapb.DataType_Int64})
	s.enCreate(ctx, schema)
	s.sebiDropCleanup(source)
	insert := func(start int64, count int, generation int64) {
		r, err := client.Insert(ctx, &milvuspb.InsertRequest{
			CollectionName: source, NumRows: uint32(count), FieldsData: []*schemapb.FieldData{
				integration.NewInt64FieldDataWithStart(integration.Int64Field, count, start),
				integration.NewFloatVectorFieldData(integration.FloatVecField, count, dim),
				integration.NewInt64SameFieldData("generation", count, generation),
			},
		})
		s.Require().NoError(merr.CheckRPCCall(r, err))
		s.enFlush(ctx, source)
	}
	erase := func(key int) {
		r, err := client.Delete(ctx, &milvuspb.DeleteRequest{
			CollectionName: source, Expr: fmt.Sprintf("%s in [%d]", integration.Int64Field, key),
		})
		s.Require().NoError(merr.CheckRPCCall(r, err))
		s.Require().EqualValues(1, r.GetDeleteCnt())
		flush, err := client.Flush(ctx, &milvuspb.FlushRequest{CollectionNames: []string{source}})
		s.Require().NoError(merr.CheckRPCCall(flush, err))
		s.WaitForFlush(ctx, flush.GetFlushCollSegIDs()[source].GetData(), flush.GetCollFlushTs()[source], "", source)
	}
	insert(1, 6, 0)
	erase(1)
	s.Require().Eventually(func() bool {
		segments, err := c.ShowSegments(source)
		if err != nil {
			return false
		}
		for _, seg := range segments {
			if seg.GetLevel() == datapb.SegmentLevel_L1 && seg.GetState() == commonpb.SegmentState_Flushed &&
				seg.GetManifestPath() != "" && seg.GetStats().GetDeleteNumRows() == 1 {
				return true
			}
		}
		return false
	}, 2*time.Minute, time.Second, "native manifest must contain the first deletion")
	initial := s.sebiSnapshot(ctx, source)
	defer c.MustModifyMilvusConfig(map[string]string{paramtable.Get().DataCoordCfg.EnableAutoCompaction.Key: "false"})()
	erase(2)
	erase(3)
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
	insert(3, 1, 1)
	mixed := s.sebiSnapshot(ctx, source)
	cfg := &paramtable.Get().MinioCfg
	spec, err := json.Marshal(map[string]any{"format": "milvus-table", "extfs": map[string]string{
		"cloud_provider": "minio", "access_key_id": cfg.AccessKeyID.GetValue(), "access_key_value": cfg.SecretAccessKey.GetValue(),
	}})
	s.Require().NoError(err)
	for _, real := range []bool{true, false} {
		s.Run(fmt.Sprintf("real_pk=%t", real), func() {
			target := "Overlay_" + funcutil.GenRandomStr()
			external := proto.Clone(schema).(*schemapb.CollectionSchema)
			external.Name, external.ExternalSource, external.ExternalSpec = target, initial, string(spec)
			for _, field := range external.Fields {
				field.ExternalField = field.Name
				field.IsPrimaryKey = real && field.IsPrimaryKey
			}
			s.enCreate(ctx, external)
			s.sebiDropCleanup(target)
			s.refreshTable(ctx, &milvuspb.RefreshExternalCollectionRequest{CollectionName: target})
			status, err := client.CreateIndex(ctx, &milvuspb.CreateIndexRequest{
				CollectionName: target, FieldName: integration.FloatVecField, IndexName: "vec",
				ExtraParams: integration.ConstructIndexParam(dim, "FLAT", "L2"),
			})
			s.Require().NoError(merr.CheckRPCCall(status, err))
			s.WaitForIndexBuilt(ctx, target, integration.FloatVecField)
			load := func() {
				status, err := client.LoadCollection(ctx, &milvuspb.LoadCollectionRequest{CollectionName: target})
				s.Require().NoError(merr.CheckRPCCall(status, err))
				s.WaitForLoad(ctx, target)
			}
			check := func(gen int, want ...int64) {
				result, err := client.Query(ctx, &milvuspb.QueryRequest{
					CollectionName: target, Expr: fmt.Sprintf("generation == %d", gen), OutputFields: []string{integration.Int64Field},
					ConsistencyLevel: commonpb.ConsistencyLevel_Strong,
				})
				s.Require().NoError(merr.CheckRPCCall(result, err))
				s.Require().NotEmpty(result.GetFieldsData())
				s.Require().ElementsMatch(want, result.GetFieldsData()[0].GetScalars().GetLongData().GetData())
			}
			load()
			check(0, 2, 3, 4, 5, 6)
			s.refreshTable(ctx, &milvuspb.RefreshExternalCollectionRequest{CollectionName: target, ExternalSource: mixed, ExternalSpec: string(spec)})
			check(0, 4, 5, 6)
			check(1, 3)
			s.enRelease(ctx, target)
			load()
			check(0, 4, 5, 6)
			check(1, 3)
		})
	}
}

func (s *MilvusTableL0Suite) refreshTable(ctx context.Context, request *milvuspb.RefreshExternalCollectionRequest) {
	client := s.Cluster.MilvusClient
	job, err := client.RefreshExternalCollection(ctx, request)
	s.Require().NoError(merr.CheckRPCCall(job, err))
	var state milvuspb.RefreshExternalCollectionState
	var reason string
	s.Require().Eventually(func() bool {
		response, err := client.GetRefreshExternalCollectionProgress(ctx, &milvuspb.GetRefreshExternalCollectionProgressRequest{JobId: job.GetJobId()})
		if merr.CheckRPCCall(response, err) != nil {
			return false
		}
		state, reason = response.GetJobInfo().GetState(), response.GetJobInfo().GetReason()
		return state == milvuspb.RefreshExternalCollectionState_RefreshCompleted || state == milvuspb.RefreshExternalCollectionState_RefreshFailed
	}, 2*time.Minute, time.Second)
	s.Require().Equal(milvuspb.RefreshExternalCollectionState_RefreshCompleted, state, reason)
}

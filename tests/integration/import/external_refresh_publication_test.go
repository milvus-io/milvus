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
	"path"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/tests/integration"
)

type ExternalRefreshPublicationSuite struct {
	integration.MiniClusterSuite
}

func (s *ExternalRefreshPublicationSuite) SetupSuite() {
	s.WithMilvusConfig(paramtable.Get().DataCoordCfg.SegmentChangeEnabled.Key, "true")
	s.WithMilvusConfig(paramtable.Get().DataCoordCfg.TaskCheckInterval.Key, "1")
	s.MiniClusterSuite.SetupSuite()
}

func TestExternalRefreshPublication(t *testing.T) {
	suite.Run(t, new(ExternalRefreshPublicationSuite))
}

func (s *ExternalRefreshPublicationSuite) TestPublishesBeforeCompleted() {
	for _, loaded := range []bool{false, true} {
		s.Run(fmt.Sprintf("loaded=%t", loaded), func() { s.checkRefreshPublication(loaded) })
	}
}

func (s *ExternalRefreshPublicationSuite) checkRefreshPublication(loaded bool) {
	ctx, cancel := context.WithTimeout(s.Cluster.GetContext(), 2*time.Minute)
	defer cancel()
	c := s.Cluster.MilvusClient
	name := "refresh_publication_" + funcutil.RandomString(8)
	schema := integration.ConstructSchema(name, 8, false)
	file, err := GenerateParquetFile(s.Cluster, schema, 100)
	s.Require().NoError(err)
	data, err := s.Cluster.ChunkManager.Read(ctx, file)
	s.Require().NoError(err)
	file = path.Join(s.Cluster.RootPath(), name, "data.parquet")
	s.Require().NoError(s.Cluster.ChunkManager.Write(ctx, file, data))
	cfg := &paramtable.Get().MinioCfg
	spec, err := json.Marshal(map[string]any{"format": "parquet", "extfs": map[string]any{
		"cloud_provider": "minio", "access_key_id": cfg.AccessKeyID.GetValue(), "access_key_value": cfg.SecretAccessKey.GetValue(),
	}})
	s.Require().NoError(err)
	schema.ExternalSource = fmt.Sprintf("minio://%s/%s/%s", cfg.Address.GetValue(), cfg.BucketName.GetValue(), path.Dir(file))
	schema.ExternalSpec = string(spec)
	for _, field := range schema.Fields {
		// External collections supply their own virtual primary key.
		field.IsPrimaryKey = false
		field.AutoID = false
		field.ExternalField = field.Name
	}
	blob, err := proto.Marshal(schema)
	s.Require().NoError(err)
	status, err := c.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{CollectionName: name, Schema: blob, ShardsNum: 1})
	s.Require().NoError(merr.CheckRPCCall(status, err))
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		status, err := c.DropCollection(cleanup, &milvuspb.DropCollectionRequest{CollectionName: name})
		s.NoError(merr.CheckRPCCall(status, err))
	}()
	status, err = c.CreateIndex(ctx, &milvuspb.CreateIndexRequest{
		CollectionName: name, FieldName: integration.FloatVecField,
		ExtraParams: integration.ConstructIndexParam(8, integration.IndexFaissIvfFlat, metric.L2),
	})
	s.Require().NoError(merr.CheckRPCCall(status, err))
	if loaded {
		s.WaitForIndexBuilt(ctx, name, integration.FloatVecField)
		status, err = c.LoadCollection(ctx, &milvuspb.LoadCollectionRequest{CollectionName: name})
		s.Require().NoError(merr.CheckRPCCall(status, err))
		s.WaitForLoad(ctx, name)
	}
	job, err := c.RefreshExternalCollection(ctx, &milvuspb.RefreshExternalCollectionRequest{CollectionName: name})
	s.Require().NoError(merr.CheckRPCCall(job, err))
	var state milvuspb.RefreshExternalCollectionState
	var reason string
	s.Require().Eventually(func() bool {
		response, err := c.GetRefreshExternalCollectionProgress(ctx, &milvuspb.GetRefreshExternalCollectionProgressRequest{JobId: job.GetJobId()})
		s.Require().NoError(merr.CheckRPCCall(response, err))
		state, reason = response.GetJobInfo().GetState(), response.GetJobInfo().GetReason()
		return state == milvuspb.RefreshExternalCollectionState_RefreshCompleted || state == milvuspb.RefreshExternalCollectionState_RefreshFailed
	}, time.Minute, 100*time.Millisecond)
	s.Require().Equal(milvuspb.RefreshExternalCollectionState_RefreshCompleted, state, reason)
	// Completion promises published membership, including for an unloaded collection.
	stats, err := c.GetCollectionStatistics(ctx, &milvuspb.GetCollectionStatisticsRequest{CollectionName: name})
	s.Require().NoError(merr.CheckRPCCall(stats, err))
	values := make(map[string]string)
	for _, kv := range stats.GetStats() {
		values[kv.GetKey()] = kv.GetValue()
	}
	s.Require().Equal("100", values["row_count"])
	s.WaitForIndexBuilt(ctx, name, integration.FloatVecField)
	if !loaded {
		status, err = c.LoadCollection(ctx, &milvuspb.LoadCollectionRequest{CollectionName: name})
		s.Require().NoError(merr.CheckRPCCall(status, err))
		s.WaitForLoad(ctx, name)
	}
	result, err := c.Query(ctx, &milvuspb.QueryRequest{CollectionName: name, OutputFields: []string{"count(*)"}, ConsistencyLevel: commonpb.ConsistencyLevel_Strong})
	s.Require().NoError(merr.CheckRPCCall(result, err))
	s.Require().Len(result.GetFieldsData(), 1)
	s.Require().Equal([]int64{100}, result.GetFieldsData()[0].GetScalars().GetLongData().GetData())
}

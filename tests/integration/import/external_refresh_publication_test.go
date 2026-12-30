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
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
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
	s.createIndexedExternal(ctx, schema, path.Dir(file), "parquet")
	if loaded {
		s.WaitForIndexBuilt(ctx, name, integration.FloatVecField)
		status, err := c.LoadCollection(ctx, &milvuspb.LoadCollectionRequest{CollectionName: name})
		s.Require().NoError(merr.CheckRPCCall(status, err))
		s.WaitForLoad(ctx, name)
	}
	s.refreshAndWait(ctx, name)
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
		status, err := c.LoadCollection(ctx, &milvuspb.LoadCollectionRequest{CollectionName: name})
		s.Require().NoError(merr.CheckRPCCall(status, err))
		s.WaitForLoad(ctx, name)
	}
	result, err := c.Query(ctx, &milvuspb.QueryRequest{CollectionName: name, OutputFields: []string{"count(*)"}, ConsistencyLevel: commonpb.ConsistencyLevel_Strong})
	s.Require().NoError(merr.CheckRPCCall(result, err))
	s.Require().Len(result.GetFieldsData(), 1)
	s.Require().Equal([]int64{100}, result.GetFieldsData()[0].GetScalars().GetLongData().GetData())
}

func (s *ExternalRefreshPublicationSuite) createIndexedExternal(ctx context.Context, schema *schemapb.CollectionSchema, root, format string) {
	c, name := s.Cluster.MilvusClient, schema.GetName()
	cfg := &paramtable.Get().MinioCfg
	spec, err := json.Marshal(map[string]any{"format": format, "extfs": map[string]any{
		"cloud_provider": "minio", "access_key_id": cfg.AccessKeyID.GetValue(), "access_key_value": cfg.SecretAccessKey.GetValue(),
	}})
	s.Require().NoError(err)
	schema.ExternalSource = fmt.Sprintf("minio://%s/%s/%s", cfg.Address.GetValue(), cfg.BucketName.GetValue(), root)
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
	s.T().Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		status, err := c.DropCollection(cleanup, &milvuspb.DropCollectionRequest{CollectionName: name})
		s.NoError(merr.CheckRPCCall(status, err))
	})
	status, err = c.CreateIndex(ctx, &milvuspb.CreateIndexRequest{
		CollectionName: name, FieldName: integration.FloatVecField,
		ExtraParams: integration.ConstructIndexParam(8, integration.IndexFaissIvfFlat, metric.L2),
	})
	s.Require().NoError(merr.CheckRPCCall(status, err))
}

func (s *ExternalRefreshPublicationSuite) refreshAndWait(ctx context.Context, name string) {
	c := s.Cluster.MilvusClient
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
}

func (s *ExternalRefreshPublicationSuite) TestIndexedDeltaSnapshotRefresh() {
	ctx, cancel := context.WithTimeout(s.Cluster.GetContext(), 3*time.Minute)
	defer cancel()
	c := s.Cluster.MilvusClient
	name := "refresh_index_" + funcutil.RandomString(8)
	root := path.Join(s.Cluster.RootPath(), name)
	schema := integration.ConstructSchema(name, 8, false)
	// Exceed the small-segment threshold so this builds a physical index.
	const rows = 4096
	file, err := GenerateParquetFile(s.Cluster, schema, rows)
	s.Require().NoError(err)
	data, err := s.Cluster.ChunkManager.Read(ctx, file)
	s.Require().NoError(err)
	s.Require().NoError(s.Cluster.ChunkManager.Write(ctx, path.Join(root, "data.parquet"), data))
	writeLog := func(version int, actions string) {
		key := path.Join(root, "_delta_log", fmt.Sprintf("%020d.json", version))
		s.Require().NoError(s.Cluster.ChunkManager.Write(ctx, key, []byte(actions)))
	}
	const deltaSchema = `{"type":"struct","fields":[{"name":"int64Field","type":"long","nullable":false,"metadata":{}},{"name":"floatVecField","type":{"type":"array","elementType":"float","containsNull":true},"nullable":false,"metadata":{}}]}`
	writeLog(0, fmt.Sprintf(`{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}
{"metaData":{"id":"00000000-0000-0000-0000-000000000001","format":{"provider":"parquet","options":{}},"schemaString":%q,"partitionColumns":[],"configuration":{},"createdTime":0}}
{"add":{"path":"data.parquet","partitionValues":{},"size":%d,"modificationTime":0,"dataChange":true,"stats":"{\"numRecords\":%d}"}}
`, deltaSchema, len(data), rows))
	s.createIndexedExternal(ctx, schema, root, "deltalake-table")
	s.refreshAndWait(ctx, name)
	s.WaitForIndexBuilt(ctx, name, integration.FloatVecField)
	load := func() {
		status, err := c.LoadCollection(ctx, &milvuspb.LoadCollectionRequest{CollectionName: name})
		s.Require().NoError(merr.CheckRPCCall(status, err))
		s.WaitForLoad(ctx, name)
	}
	load()
	search := integration.ConstructSearchRequest("", name, "", integration.FloatVecField, schemapb.DataType_FloatVector, nil, metric.L2, map[string]any{"nprobe": 16}, 1, 8, 5, -1)
	var expectedIDs []int64
	check := func() (int64, int64, string) {
		s.T().Helper()
		result, err := c.Search(ctx, search)
		s.Require().NoError(merr.CheckRPCCall(result, err))
		ids := result.GetResults().GetIds().GetIntId().GetData()
		s.Require().Len(ids, 5)
		if expectedIDs == nil {
			expectedIDs = ids
		} else {
			s.Require().Equal(expectedIDs, ids)
		}
		segments, err := s.Cluster.ShowSegments(name)
		s.Require().NoError(err)
		s.Require().Len(segments, 1)
		seg := segments[0]
		s.Require().EqualValues(rows, seg.GetNumOfRows())
		info, err := s.Cluster.MixCoordClient.GetIndexInfos(ctx, &indexpb.GetIndexInfoRequest{CollectionID: seg.GetCollectionID(), SegmentIDs: []int64{seg.GetID()}})
		s.Require().NoError(merr.CheckRPCCall(info, err))
		for _, idx := range info.GetSegmentInfo()[seg.GetID()].GetIndexInfos() {
			if len(idx.GetIndexFilePaths()) > 0 {
				return seg.GetID(), idx.GetBuildID(), seg.GetManifestPath()
			}
		}
		for _, idx := range seg.GetIndexSummaries() {
			if idx.GetHasArtifact() {
				return seg.GetID(), idx.GetBuildId(), seg.GetManifestPath()
			}
		}
		s.T().Fatal("missing physical vector index")
		return 0, 0, ""
	}
	id, build, base := check()
	s.Require().Positive(build)
	s.T().Logf("segment %d, IVF_FLAT build %d, original manifest %s", id, build, base)
	// Advance the table version without changing any data files.
	writeLog(1, `{"commitInfo":{"timestamp":1,"operation":"SET TBLPROPERTIES"}}`)
	s.refreshAndWait(ctx, name)
	s.WaitForIndexBuilt(ctx, name, integration.FloatVecField)
	afterID, afterBuild, updated := check()
	s.Require().Equal(id, afterID)
	s.Require().Equal(build, afterBuild)
	s.Require().NotEqual(base, updated)
	s.T().Logf("refreshed manifest %s", updated)
	status, err := c.ReleaseCollection(ctx, &milvuspb.ReleaseCollectionRequest{CollectionName: name})
	s.Require().NoError(merr.CheckRPCCall(status, err))
	load()
	reloadedID, reloadedBuild, reloaded := check()
	s.Require().Equal(id, reloadedID)
	s.Require().Equal(build, reloadedBuild)
	s.Require().Equal(updated, reloaded)
}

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
	"io/fs"
	"os"
	"path"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/importutilv2"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
	"github.com/milvus-io/milvus/tests/integration"
)

// lanceDataset has three versions: the ids [0, 1200), then the ids [1200, 2400) appended,
// then the ids below 100 deleted. pylance 6.0.0 wrote it with
//
//	generate_lance_import_data.py small.lance --rows 1200 --deleted 100
//
// from tests/go_client/testcases.
const (
	lanceDataset    = "testdata/small.lance"
	lanceDatasetDim = 8
)

func (s *ImportV3FeatureSuite) TestImportLanceV3() {
	s.Run("before_delete", func() {
		s.runImportLance("2", 0, 2400)
	})
	s.Run("after_delete", func() {
		s.runImportLance("3", 100, 2400)
	})
}

// runImportLance imports a version of lanceDataset that has the ids [begin, end), and
// compares every row.
func (s *ImportV3FeatureSuite) runImportLance(version string, begin, end int64) {
	c := s.Cluster
	ctx, cancel := context.WithTimeout(c.GetContext(), 240*time.Second)
	defer cancel()

	key := path.Join(c.RootPath(), "lance", uuid.NewString()+".lance")
	dataset := os.DirFS(lanceDataset)
	s.Require().NoError(fs.WalkDir(dataset, ".", func(file string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		data, err := fs.ReadFile(dataset, file)
		if err != nil {
			return err
		}
		return c.ChunkManager.Write(ctx, path.Join(key, file), data)
	}))

	name := "TestImportLance" + funcutil.RandomString(8)
	schema := integration.ConstructSchema(name, lanceDatasetDim, false,
		&schemapb.FieldSchema{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		&schemapb.FieldSchema{FieldID: 101, Name: "tag", DataType: schemapb.DataType_VarChar, Nullable: true, TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: "16"}}},
		&schemapb.FieldSchema{FieldID: 102, Name: "embedding", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: fmt.Sprint(lanceDatasetDim)}}},
	)
	marshaledSchema, err := proto.Marshal(schema)
	s.Require().NoError(err)
	status, err := c.MilvusClient.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{
		CollectionName: name, Schema: marshaledSchema, ShardsNum: common.DefaultShardsNum,
	})
	s.Require().NoError(merr.CheckRPCCall(status, err))

	importResp, err := c.ProxyClient.ImportV2(ctx, &internalpb.ImportRequest{
		CollectionName: name,
		Files:          []*internalpb.ImportFile{{Paths: []string{key}}},
		Options:        []*commonpb.KeyValuePair{{Key: importutilv2.LanceVersion, Value: version}},
	})
	s.Require().NoError(merr.CheckRPCCall(importResp, err))
	s.Require().NoError(WaitForImportDone(ctx, c, importResp.GetJobID()))
	segments, err := c.ShowSegments(name)
	s.Require().NoError(err)
	for _, segment := range segments {
		s.assertImportedSegmentMetadata(segment, 100)
	}

	status, err = c.MilvusClient.CreateIndex(ctx, &milvuspb.CreateIndexRequest{
		CollectionName: name, FieldName: "embedding", IndexName: "_default",
		ExtraParams: integration.ConstructIndexParam(lanceDatasetDim, integration.IndexFaissIDMap, metric.L2),
	})
	s.Require().NoError(merr.CheckRPCCall(status, err))
	s.WaitForIndexBuilt(ctx, name, "embedding")
	status, err = c.MilvusClient.LoadCollection(ctx, &milvuspb.LoadCollectionRequest{CollectionName: name})
	s.Require().NoError(merr.CheckRPCCall(status, err))
	s.WaitForLoad(ctx, name)

	result, err := c.MilvusClient.Query(ctx, &milvuspb.QueryRequest{
		CollectionName: name, Expr: "id >= 0", OutputFields: []string{"id", "tag", "embedding"},
		ConsistencyLevel: commonpb.ConsistencyLevel_Strong,
	})
	s.Require().NoError(merr.CheckRPCCall(result, err))
	var ids []int64
	var tags []string
	var hasTag []bool
	var vectors []float32
	for _, field := range result.GetFieldsData() {
		switch field.GetFieldName() {
		case "id":
			ids = field.GetScalars().GetLongData().GetData()
		case "tag":
			tags, hasTag = field.GetScalars().GetStringData().GetData(), field.GetValidData()
		case "embedding":
			vectors = field.GetVectors().GetFloatVector().GetData()
		}
	}
	s.Require().Len(ids, int(end-begin))
	s.Require().Len(vectors, len(ids)*lanceDatasetDim)
	seen := make(map[int64]bool, len(ids))
	for i, id := range ids {
		s.Require().False(seen[id], "id %d is stored twice", id)
		s.Require().True(begin <= id && id < end, "id %d is not in version %s", id, version)
		seen[id] = true
		s.Require().Equal(id%5 != 0, hasTag[i], "tag of id %d", id)
		if hasTag[i] {
			s.Require().Equal(fmt.Sprintf("t%d", id%100), tags[i], "tag of id %d", id)
		}
		for j, value := range vectors[i*lanceDatasetDim : (i+1)*lanceDatasetDim] {
			s.Require().Equal(float32(id+int64(j)), value, "embedding of id %d", id)
		}
	}
}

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
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/importutilv2"
	"github.com/milvus-io/milvus/internal/util/indexparamcheck"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/tests/integration"
)

type importTestBase struct {
	integration.MiniClusterSuite

	failed       bool
	failedReason string

	pkType   schemapb.DataType
	fileType importutilv2.FileType

	vecType    schemapb.DataType
	indexType  indexparamcheck.IndexType
	metricType metric.MetricType
	expr       string
	testType   schemapb.DataType
}

type BulkInsertSuite struct {
	importTestBase
}

type MultiFileTypeImportSuite struct {
	importTestBase
}

func (s *importTestBase) SetupSuite() {
	s.WithMilvusConfig(paramtable.Get().RootCoordCfg.DmlChannelNum.Key, "4")
	s.MiniClusterSuite.SetupSuite()
}

func (s *importTestBase) SetupTest() {
	s.failed = false
	s.fileType = importutilv2.FileTypeParquet
	s.pkType = schemapb.DataType_Int64

	s.vecType = schemapb.DataType_FloatVector
	s.indexType = "HNSW"
	s.metricType = metric.L2
	s.expr = ""
	s.testType = schemapb.DataType_None
}

func (s *importTestBase) run() {
	const (
		rowCount = 100
	)

	c := s.Cluster
	ctx, cancel := context.WithTimeout(c.GetContext(), 240*time.Second)
	defer cancel()

	collectionName := "TestBulkInsert" + funcutil.RandomString(8)

	var schema *schemapb.CollectionSchema
	fieldSchema1 := &schemapb.FieldSchema{FieldID: 100, Name: "id", DataType: s.pkType, TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: "128"}}, IsPrimaryKey: true, AutoID: false}
	fieldSchema2 := &schemapb.FieldSchema{FieldID: 101, Name: "image_path", DataType: schemapb.DataType_VarChar, TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: "65535"}}}
	fieldSchema3 := &schemapb.FieldSchema{FieldID: 102, Name: "embeddings", DataType: s.vecType, TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "128"}}}
	fieldSchema4 := &schemapb.FieldSchema{FieldID: 103, Name: "embeddings", DataType: s.vecType, TypeParams: []*commonpb.KeyValuePair{}}

	fields := []*schemapb.FieldSchema{fieldSchema1, fieldSchema2}
	if s.vecType != schemapb.DataType_SparseFloatVector {
		fields = append(fields, fieldSchema3)
	} else {
		fields = append(fields, fieldSchema4)
	}

	// Append extra test field (e.g., Geometry) when specified
	if s.testType != schemapb.DataType_None {
		testFieldName := "testField" + schemapb.DataType_name[int32(s.testType)]
		extraField := &schemapb.FieldSchema{FieldID: 104, Name: testFieldName, DataType: s.testType}
		fields = append(fields, extraField)
	}

	schema = integration.ConstructSchema(collectionName, dim, false, fields...)

	marshaledSchema, err := proto.Marshal(schema)
	s.NoError(err)

	createCollectionStatus, err := c.MilvusClient.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{
		CollectionName: collectionName,
		Schema:         marshaledSchema,
		ShardsNum:      common.DefaultShardsNum,
	})
	s.NoError(err)
	s.Equal(commonpb.ErrorCode_Success, createCollectionStatus.GetErrorCode())

	var files []*internalpb.ImportFile

	options := []*commonpb.KeyValuePair{}

	switch s.fileType {
	case importutilv2.FileTypeNumpy:
		importFile, err := GenerateNumpyFiles(c, schema, rowCount)
		s.NoError(err)
		files = []*internalpb.ImportFile{importFile}
	case importutilv2.FileTypeJSON:
		rowBasedFile := GenerateJSONFile(s.T(), c, schema, rowCount)
		files = []*internalpb.ImportFile{
			{
				Paths: []string{
					rowBasedFile,
				},
			},
		}
	case importutilv2.FileTypeParquet:
		filePath, err := GenerateParquetFile(s.Cluster, schema, rowCount)
		s.NoError(err)
		files = []*internalpb.ImportFile{
			{
				Paths: []string{
					filePath,
				},
			},
		}
	case importutilv2.FileTypeCsv:
		filePath, sep := GenerateCSVFile(s.T(), s.Cluster, schema, rowCount)
		options = []*commonpb.KeyValuePair{{Key: "sep", Value: string(sep)}}
		s.NoError(err)
		files = []*internalpb.ImportFile{
			{
				Paths: []string{
					filePath,
				},
			},
		}
	}

	importResp, err := c.ProxyClient.ImportV2(ctx, &internalpb.ImportRequest{
		CollectionName: collectionName,
		Files:          files,
		Options:        options,
	})
	s.NoError(err)
	s.Equal(int32(0), importResp.GetStatus().GetCode())
	mlog.Info(context.TODO(), "Import result", mlog.Any("importResp", importResp))

	jobID := importResp.GetJobID()
	err = WaitForImportDone(ctx, c, jobID)
	if s.failed {
		s.T().Logf("expect failed import, err=%s", err)
		s.Require().Error(err)
		s.Contains(err.Error(), s.failedReason)
		return
	}
	s.NoError(err)

	segments, err := c.ShowSegments(collectionName)
	s.NoError(err)
	s.NotEmpty(segments)
	for _, segment := range segments {
		s.assertImportedSegmentMetadata(segment, fieldSchema1.GetFieldID())
	}

	// create index
	createIndexStatus, err := c.MilvusClient.CreateIndex(ctx, &milvuspb.CreateIndexRequest{
		CollectionName: collectionName,
		FieldName:      "embeddings",
		IndexName:      "_default",
		ExtraParams:    integration.ConstructIndexParam(dim, s.indexType, s.metricType),
	})
	s.NoError(err)
	s.Equal(commonpb.ErrorCode_Success, createIndexStatus.GetErrorCode())

	s.WaitForIndexBuilt(ctx, collectionName, "embeddings")

	// load
	loadStatus, err := c.MilvusClient.LoadCollection(ctx, &milvuspb.LoadCollectionRequest{
		CollectionName: collectionName,
	})
	s.NoError(err)
	s.Equal(commonpb.ErrorCode_Success, loadStatus.GetErrorCode())
	s.WaitForLoad(ctx, collectionName)

	// search
	expr := s.expr
	nq := 10
	topk := 10
	roundDecimal := -1

	params := integration.GetSearchParams(s.indexType, s.metricType)
	searchReq := integration.ConstructSearchRequest("", collectionName, expr,
		"embeddings", s.vecType, nil, s.metricType, params, nq, dim, topk, roundDecimal)
	searchReq.ConsistencyLevel = commonpb.ConsistencyLevel_Eventually

	searchResult, err := c.MilvusClient.Search(ctx, searchReq)
	s.NoError(err)
	s.Equal(commonpb.ErrorCode_Success, searchResult.GetStatus().GetErrorCode())
	// s.Equal(nq*topk, len(searchResult.GetResults().GetScores()))
}

func (s *BulkInsertSuite) TestGeometryTypes() {
	s.testType = schemapb.DataType_Geometry
	s.expr = "st_equals(" + "testField" + schemapb.DataType_name[int32(s.testType)] + ",'POINT (-84.036 39.997)')"
	s.run()
}

func (s *MultiFileTypeImportSuite) TestMultiFileTypes() {
	fileTypeArr := []importutilv2.FileType{importutilv2.FileTypeJSON, importutilv2.FileTypeNumpy, importutilv2.FileTypeParquet, importutilv2.FileTypeCsv}
	vectorTypes := []struct {
		vecType    schemapb.DataType
		indexType  indexparamcheck.IndexType
		metricType metric.MetricType
	}{
		{schemapb.DataType_BinaryVector, "BIN_IVF_FLAT", metric.HAMMING},
		{schemapb.DataType_FloatVector, "HNSW", metric.L2},
		{schemapb.DataType_Float16Vector, "HNSW", metric.L2},
		{schemapb.DataType_BFloat16Vector, "HNSW", metric.L2},
		{schemapb.DataType_Int8Vector, "HNSW", metric.L2},
		{schemapb.DataType_SparseFloatVector, "SPARSE_WAND", metric.IP},
	}

	for _, fileType := range fileTypeArr {
		for _, vectorType := range vectorTypes {
			// Numpy does not support sparse vectors.
			if fileType == importutilv2.FileTypeNumpy && vectorType.vecType == schemapb.DataType_SparseFloatVector {
				continue
			}
			s.Run(fmt.Sprintf("%s/%s", fileType, vectorType.vecType), func() {
				s.fileType = fileType
				s.vecType = vectorType.vecType
				s.indexType = vectorType.indexType
				s.metricType = vectorType.metricType
				s.run()
			})
		}
	}
}

func (s *BulkInsertSuite) TestPK() {
	s.pkType = schemapb.DataType_Int64
	s.run()

	s.pkType = schemapb.DataType_VarChar
	s.run()
}

func (s *BulkInsertSuite) TestZeroRowCount() {
	s.runZeroRowCountTest(true)
}

// runZeroRowCountTest is shared by the V2 and V3 suites. A zero-row ordinary job
// short-circuits to Completed under auto_commit, or parks in Uncommitted without
// it, and produces no segments either way.
func (s *importTestBase) runZeroRowCountTest(autoCommit bool) {
	const (
		rowCount = 0
	)

	c := s.Cluster
	ctx, cancel := context.WithTimeout(c.GetContext(), 60*time.Second)
	defer cancel()

	collectionName := "TestBulkInsert_" + funcutil.RandomString(8)

	schema := integration.ConstructSchema(collectionName, dim, true,
		&schemapb.FieldSchema{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true, AutoID: true},
		&schemapb.FieldSchema{FieldID: 101, Name: "image_path", DataType: schemapb.DataType_VarChar, TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: "65535"}}},
		&schemapb.FieldSchema{FieldID: 102, Name: "embeddings", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "128"}}},
	)
	marshaledSchema, err := proto.Marshal(schema)
	s.NoError(err)

	createCollectionStatus, err := c.MilvusClient.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{
		CollectionName: collectionName,
		Schema:         marshaledSchema,
		ShardsNum:      common.DefaultShardsNum,
	})
	s.NoError(err)
	s.Equal(commonpb.ErrorCode_Success, createCollectionStatus.GetErrorCode())

	var files []*internalpb.ImportFile
	filePath, err := GenerateParquetFile(s.Cluster, schema, rowCount)
	s.NoError(err)
	files = []*internalpb.ImportFile{
		{
			Paths: []string{
				filePath,
			},
		},
	}

	importResp, err := c.ProxyClient.ImportV2(ctx, &internalpb.ImportRequest{
		CollectionName: collectionName,
		Files:          files,
		Options:        zeroRowOptions(autoCommit),
	})
	s.NoError(err)
	mlog.Info(context.TODO(), "Import result", mlog.Any("importResp", importResp))

	jobID := importResp.GetJobID()
	if autoCommit {
		s.NoError(WaitForImportDone(ctx, c, jobID))
	} else {
		s.NoError(WaitForImportState(ctx, c, jobID, internalpb.ImportJobState_Uncommitted))
	}

	segments, err := c.ShowSegments(collectionName)
	s.NoError(err)
	s.Empty(segments)
}

// zeroRowOptions keeps the auto_commit default (true) when requested; an explicit
// auto_commit=false parks the job in Uncommitted.
func zeroRowOptions(autoCommit bool) []*commonpb.KeyValuePair {
	if autoCommit {
		return nil
	}
	return []*commonpb.KeyValuePair{{Key: "auto_commit", Value: "false"}}
}

func (s *BulkInsertSuite) TestImportFixedSizeListParquet() {
	const (
		rowCount  = 100
		arraySize = 3
		vectorDim = 4
	)

	c := s.Cluster
	ctx, cancel := context.WithTimeout(c.GetContext(), 240*time.Second)
	defer cancel()

	collectionName := "TestBulkInsert_FixedSizeList_" + funcutil.RandomString(8)
	arrayFieldName := "fsl_array"

	schema := integration.ConstructSchema(collectionName, vectorDim, true,
		&schemapb.FieldSchema{
			FieldID:      100,
			Name:         integration.Int64Field,
			IsPrimaryKey: true,
			DataType:     schemapb.DataType_Int64,
			AutoID:       true,
		},
		&schemapb.FieldSchema{
			FieldID:     101,
			Name:        arrayFieldName,
			DataType:    schemapb.DataType_Array,
			ElementType: schemapb.DataType_Int32,
			TypeParams: []*commonpb.KeyValuePair{
				{Key: common.MaxCapacityKey, Value: fmt.Sprintf("%d", arraySize)},
			},
		},
		&schemapb.FieldSchema{
			FieldID:  102,
			Name:     integration.FloatVecField,
			DataType: schemapb.DataType_FloatVector,
			TypeParams: []*commonpb.KeyValuePair{
				{Key: common.DimKey, Value: fmt.Sprintf("%d", vectorDim)},
			},
		},
	)
	marshaledSchema, err := proto.Marshal(schema)
	s.NoError(err)

	createCollectionStatus, err := c.MilvusClient.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{
		CollectionName: collectionName,
		Schema:         marshaledSchema,
		ShardsNum:      common.DefaultShardsNum,
	})
	s.NoError(err)
	s.Equal(commonpb.ErrorCode_Success, createCollectionStatus.GetErrorCode())

	filePath, err := generateFixedSizeListParquetFile(c, arrayFieldName, integration.FloatVecField, rowCount, arraySize, vectorDim)
	s.NoError(err)

	importResp, err := c.ProxyClient.ImportV2(ctx, &internalpb.ImportRequest{
		CollectionName: collectionName,
		Files: []*internalpb.ImportFile{
			{
				Paths: []string{filePath},
			},
		},
	})
	s.NoError(err)
	s.Equal(int32(0), importResp.GetStatus().GetCode())
	s.NoError(WaitForImportDone(ctx, c, importResp.GetJobID()))

	segments, err := c.ShowSegments(collectionName)
	s.NoError(err)
	s.NotEmpty(segments)
	for _, segment := range segments {
		s.assertImportedSegmentMetadata(segment, schema.GetFields()[0].GetFieldID())
	}

	createIndexStatus, err := c.MilvusClient.CreateIndex(ctx, &milvuspb.CreateIndexRequest{
		CollectionName: collectionName,
		FieldName:      integration.FloatVecField,
		IndexName:      "_default",
		ExtraParams:    integration.ConstructIndexParam(vectorDim, s.indexType, s.metricType),
	})
	s.NoError(err)
	s.Equal(commonpb.ErrorCode_Success, createIndexStatus.GetErrorCode(), createIndexStatus.GetReason())
	s.WaitForIndexBuilt(ctx, collectionName, integration.FloatVecField)

	loadStatus, err := c.MilvusClient.LoadCollection(ctx, &milvuspb.LoadCollectionRequest{
		CollectionName: collectionName,
	})
	s.NoError(err)
	s.Equal(commonpb.ErrorCode_Success, loadStatus.GetErrorCode(), loadStatus.GetReason())
	s.WaitForLoad(ctx, collectionName)

	queryResult, err := c.MilvusClient.Query(ctx, &milvuspb.QueryRequest{
		CollectionName:   collectionName,
		Expr:             fmt.Sprintf("%s >= 0", integration.Int64Field),
		OutputFields:     []string{arrayFieldName, integration.FloatVecField},
		ConsistencyLevel: commonpb.ConsistencyLevel_Strong,
	})
	s.NoError(err)
	s.Equal(commonpb.ErrorCode_Success, queryResult.GetStatus().GetErrorCode(), queryResult.GetStatus().GetReason())

	var arrayData []*schemapb.ScalarField
	var vectorData []float32
	for _, fieldData := range queryResult.GetFieldsData() {
		switch fieldData.GetFieldName() {
		case arrayFieldName:
			arrayData = fieldData.GetScalars().GetArrayData().GetData()
		case integration.FloatVecField:
			vectorData = fieldData.GetVectors().GetFloatVector().GetData()
		}
	}
	s.Len(arrayData, rowCount)
	s.Len(vectorData, rowCount*vectorDim)

	seenRows := make(map[int32]struct{}, rowCount)
	for i, row := range arrayData {
		values := row.GetIntData().GetData()
		s.Len(values, arraySize)
		expectedRow := values[0]
		s.EqualValues([]int32{expectedRow, expectedRow + 1, expectedRow + 2}, values)
		s.Equal(float32(int(expectedRow)*vectorDim), vectorData[i*vectorDim])
		for col := 1; col < vectorDim; col++ {
			s.Equal(vectorData[i*vectorDim]+float32(col), vectorData[i*vectorDim+col])
		}
		seenRows[expectedRow] = struct{}{}
	}
	s.Len(seenRows, rowCount)
	for row := 0; row < rowCount; row++ {
		_, ok := seenRows[int32(row)]
		s.True(ok)
	}
}

func (s *BulkInsertSuite) TestDiskQuotaExceeded() {
	// Etcd writes only schedule a configuration refresh. Observe the MixCoord
	// process before submitting a job whose result depends on the new quota.
	waitForQuota := func(quota string) {
		ctx, cancel := context.WithTimeout(s.Cluster.GetContext(), 10*time.Second)
		defer cancel()
		s.Require().Eventually(func() bool {
			response, err := s.Cluster.MixCoordClient.ShowConfigurations(ctx, &internalpb.ShowConfigurationsRequest{Pattern: "diskprotection"})
			if merr.CheckRPCCall(response, err) != nil {
				return false
			}
			values := make(map[string]string)
			for _, kv := range response.GetConfiguations() {
				values[strings.ToLower(kv.GetKey())] = kv.GetValue()
			}
			params := &paramtable.Get().QuotaConfig
			return values[strings.ToLower(params.DiskProtectionEnabled.Key)] == "true" &&
				values[strings.ToLower(params.DiskQuota.Key)] == quota
		}, 10*time.Second, 100*time.Millisecond, "MixCoord must apply disk quota %s before import", quota)
	}
	revertGuard := s.Cluster.MustModifyMilvusConfig(map[string]string{
		paramtable.Get().QuotaConfig.DiskProtectionEnabled.Key: "true",
		paramtable.Get().QuotaConfig.DiskQuota.Key:             "100",
	})
	defer revertGuard()
	waitForQuota("100")

	s.failed = false
	s.run()

	revertGuard2 := s.Cluster.MustModifyMilvusConfig(map[string]string{
		paramtable.Get().QuotaConfig.DiskQuota.Key: "0.01",
	})
	defer revertGuard2()
	waitForQuota("0.01")

	s.failed = true
	s.failedReason = "disk quota exceeded"
	s.run()
}

// The format matrix has its own MiniCluster lifetime so it does not exhaust
// BulkInsertSuite's deadline before the remaining import scenarios run.
func TestMultiFileTypeImport(t *testing.T) {
	suite.Run(t, new(MultiFileTypeImportSuite))
}

func TestBulkInsert(t *testing.T) {
	suite.Run(t, new(BulkInsertSuite))
}

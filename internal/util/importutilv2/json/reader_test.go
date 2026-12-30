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

package json

import (
	"context"
	"encoding/json"
	"io"
	"math"
	"strconv"
	"strings"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/storage"
	importcommon "github.com/milvus-io/milvus/internal/util/importutilv2/common"
	"github.com/milvus-io/milvus/internal/util/nullutil"
	"github.com/milvus-io/milvus/internal/util/testutil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func init() {
	paramtable.Init()
}

type ReaderSuite struct {
	suite.Suite

	numRows     int
	pkDataType  schemapb.DataType
	vecDataType schemapb.DataType
}

func (suite *ReaderSuite) SetupTest() {
	// default suite params
	suite.numRows = 100
	suite.pkDataType = schemapb.DataType_Int64
	suite.vecDataType = schemapb.DataType_FloatVector
}

func (suite *ReaderSuite) run(dataType schemapb.DataType, elemType schemapb.DataType, nullable bool, nullPercent int) {
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{
				FieldID:      100,
				Name:         "pk",
				IsPrimaryKey: true,
				DataType:     suite.pkDataType,
				TypeParams: []*commonpb.KeyValuePair{
					{
						Key:   common.MaxLengthKey,
						Value: "128",
					},
				},
			},
			{
				FieldID:  101,
				Name:     "vec",
				DataType: suite.vecDataType,
				TypeParams: []*commonpb.KeyValuePair{
					{
						Key:   common.DimKey,
						Value: "8",
					},
				},
				Nullable: nullable,
			},
			{
				FieldID:     102,
				Name:        dataType.String(),
				DataType:    dataType,
				ElementType: elemType,
				TypeParams: []*commonpb.KeyValuePair{
					{
						Key:   common.MaxLengthKey,
						Value: "128",
					},
					{
						Key:   common.MaxCapacityKey,
						Value: "128",
					},
				},
				Nullable: nullable,
			},
		},
	}

	if dataType == schemapb.DataType_VarChar {
		// Add a BM25 function if data type is VarChar
		schema.Fields = append(schema.Fields, &schemapb.FieldSchema{
			FieldID:          103,
			Name:             "sparse",
			DataType:         schemapb.DataType_SparseFloatVector,
			IsFunctionOutput: true,
		})
		schema.Functions = append(schema.Functions, &schemapb.FunctionSchema{
			Id:               1000,
			Name:             "bm25",
			Type:             schemapb.FunctionType_BM25,
			InputFieldIds:    []int64{102},
			InputFieldNames:  []string{dataType.String()},
			OutputFieldIds:   []int64{103},
			OutputFieldNames: []string{"sparse"},
		})
	}

	insertData, err := testutil.CreateInsertData(schema, suite.numRows, nullPercent)
	suite.NoError(err)

	rows, err := testutil.CreateInsertDataRowsForJSON(schema, insertData)
	suite.NoError(err)

	jsonBytes, err := json.Marshal(rows)
	suite.NoError(err)

	cm := mocks.NewChunkManager(suite.T())
	cm.EXPECT().Reader(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, s string) (storage.FileReader, error) {
		r := importcommon.NewMockReader(string(jsonBytes))
		return r, nil
	})
	cm.EXPECT().Size(mock.Anything, "mockPath").Return(128, nil)
	reader, err := NewReader(context.Background(), cm, schema, "mockPath", math.MaxInt)
	suite.NoError(err)
	suite.NotNil(reader)
	defer reader.Close()

	size, err := reader.Size()
	suite.NoError(err)
	suite.Equal(int64(128), size)
	size2, err := reader.Size() // size is cached
	suite.NoError(err)
	suite.Equal(size, size2)

	checkFn := func(actualInsertData *storage.InsertData, offsetBegin, expectRows int) {
		expectInsertData := insertData
		for fieldID, data := range actualInsertData.Data {
			suite.Equal(expectRows, data.RowNum())
			if text, ok := data.(*storage.StringFieldData); ok {
				scanned := &storage.StringFieldData{Data: text.Data, ValidData: text.ValidData, Nullable: text.Nullable}
				suite.Equal(scanned.GetMemorySize(), text.GetMemorySize())
			}
			for i := 0; i < expectRows; i++ {
				expect := expectInsertData.Data[fieldID].GetRow(i + offsetBegin)
				actual := data.GetRow(i)
				suite.Equal(expect, actual)
			}
		}
	}

	res, err := reader.Read()
	suite.NoError(err)
	checkFn(res, 0, suite.numRows)
}

func (suite *ReaderSuite) runWithDefaultValue(dataType schemapb.DataType, elemType schemapb.DataType, oldFormat bool) {
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{
				FieldID:      100,
				Name:         "pk",
				IsPrimaryKey: true,
				DataType:     suite.pkDataType,
				TypeParams: []*commonpb.KeyValuePair{
					{
						Key:   common.MaxLengthKey,
						Value: "128",
					},
				},
			},
			{
				FieldID:  101,
				Name:     "vec",
				DataType: suite.vecDataType,
				TypeParams: []*commonpb.KeyValuePair{
					{
						Key:   common.DimKey,
						Value: "8",
					},
				},
			},
		},
	}
	// here always set nullable==true just for test, insertData will store validData only nullable==true
	// jsonBytes Marshal from rows, if expectInsertData is nulls and set default value
	// actualData will be default_value
	fieldSchema, err := testutil.CreateFieldWithDefaultValue(dataType, 102, true)
	suite.NoError(err)
	schema.Fields = append(schema.Fields, fieldSchema)

	insertData, err := testutil.CreateInsertData(schema, suite.numRows)
	suite.NoError(err)

	rows, err := testutil.CreateInsertDataRowsForJSON(schema, insertData)
	suite.NoError(err)

	var jsonBytes []byte
	if oldFormat {
		oldRows := make(map[string]any)
		oldRows["rows"] = rows
		jsonBytes, err = json.Marshal(oldRows)
		suite.NoError(err)
	} else {
		jsonBytes, err = json.Marshal(rows)
		suite.NoError(err)
	}

	cm := mocks.NewChunkManager(suite.T())
	cm.EXPECT().Reader(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, s string) (storage.FileReader, error) {
		r := importcommon.NewMockReader(string(jsonBytes))
		return r, nil
	})
	reader, err := NewReader(context.Background(), cm, schema, "mockPath", math.MaxInt)
	suite.NoError(err)

	checkFn := func(actualInsertData *storage.InsertData, offsetBegin, expectRows int) {
		expectInsertData := insertData
		for fieldID, data := range actualInsertData.Data {
			suite.Equal(expectRows, data.RowNum())
			for i := 0; i < expectRows; i++ {
				expect := expectInsertData.Data[fieldID].GetRow(i + offsetBegin)
				actual := data.GetRow(i)
				if expect == nil {
					expect, err = nullutil.GetDefaultValue(fieldSchema)
					suite.NoError(err)
				}
				suite.Equal(expect, actual)
			}
		}
	}
	res, err := reader.Read()
	suite.NoError(err)
	checkFn(res, 0, suite.numRows)
}

func (suite *ReaderSuite) TestReadScalarFields() {
	elementTypes := []schemapb.DataType{
		schemapb.DataType_Bool,
		schemapb.DataType_Int8,
		schemapb.DataType_Int16,
		schemapb.DataType_Int32,
		schemapb.DataType_Int64,
		schemapb.DataType_Float,
		schemapb.DataType_Double,
		schemapb.DataType_VarChar,
	}
	scalarTypes := append(elementTypes, []schemapb.DataType{schemapb.DataType_JSON, schemapb.DataType_Array}...)

	for _, dataType := range scalarTypes {
		if dataType == schemapb.DataType_Array {
			for _, elementType := range elementTypes {
				suite.run(dataType, elementType, false, 0)
				for _, nullPercent := range []int{0, 50, 100} {
					suite.run(dataType, elementType, true, nullPercent)
				}
			}
		} else {
			suite.run(dataType, schemapb.DataType_None, false, 0)
			for _, nullPercent := range []int{0, 50, 100} {
				suite.run(dataType, schemapb.DataType_None, true, nullPercent)
			}
		}
	}
}

func (suite *ReaderSuite) TestReadScalarFieldsWithDefaultValue() {
	scalarTypes := []schemapb.DataType{
		schemapb.DataType_Bool,
		schemapb.DataType_Int8,
		schemapb.DataType_Int16,
		schemapb.DataType_Int32,
		schemapb.DataType_Int64,
		schemapb.DataType_Float,
		schemapb.DataType_Double,
		schemapb.DataType_VarChar,
	}

	for _, dataType := range scalarTypes {
		suite.runWithDefaultValue(dataType, schemapb.DataType_None, false)
		suite.runWithDefaultValue(dataType, schemapb.DataType_None, true)
	}
}

func (suite *ReaderSuite) TestStringPK() {
	suite.pkDataType = schemapb.DataType_VarChar
	suite.run(schemapb.DataType_Int32, schemapb.DataType_None, false, 0)
	for _, nullPercent := range []int{0, 50, 100} {
		suite.run(schemapb.DataType_Int32, schemapb.DataType_None, true, nullPercent)
	}
}

func (suite *ReaderSuite) TestVector() {
	dataTypes := []schemapb.DataType{
		schemapb.DataType_BinaryVector,
		schemapb.DataType_FloatVector,
		schemapb.DataType_Float16Vector,
		schemapb.DataType_BFloat16Vector,
		schemapb.DataType_SparseFloatVector,
		schemapb.DataType_Int8Vector,
	}

	for _, dataType := range dataTypes {
		suite.vecDataType = dataType
		suite.run(schemapb.DataType_Int32, schemapb.DataType_None, false, 0)
		for _, nullPercent := range []int{0, 50, 100} {
			suite.run(schemapb.DataType_Int32, schemapb.DataType_None, true, nullPercent)
		}
	}
}

func (suite *ReaderSuite) TestDecodeError() {
	testDecode := func(jsonContent string, isLinesFormat bool, isOldFormat bool, ioErr error, initErr bool, decodeErr bool) {
		schema := &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{
					FieldID:      100,
					Name:         "pk",
					IsPrimaryKey: true,
					DataType:     schemapb.DataType_Int64,
				},
			},
		}

		cm := mocks.NewChunkManager(suite.T())
		cm.EXPECT().Reader(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, s string) (storage.FileReader, error) {
			r := importcommon.NewMockReader(jsonContent)
			return r, nil
		})
		cm.EXPECT().Size(mock.Anything, "mockPath").Return(int64(len(jsonContent)), nil).Maybe()
		var reader *reader
		var err error
		if isLinesFormat {
			reader, err = NewLinesReader(context.Background(), cm, schema, "mockPath", math.MaxInt)
		} else {
			reader, err = NewReader(context.Background(), cm, schema, "mockPath", math.MaxInt)
		}

		if initErr {
			suite.Error(err)
		} else {
			suite.NoError(err)
		}

		if err == nil {
			reader.isLinesFormat = isLinesFormat
			reader.isOldFormat = isOldFormat
			_, err = reader.Read()
			if decodeErr {
				suite.Error(err)
			} else {
				suite.NoError(err)
			}
		}
	}

	testOldFormatDecode := func(jsonContent string, ioErr error, initErr bool, decodeErr bool) {
		testDecode(jsonContent, false, true, ioErr, initErr, decodeErr)
	}

	testListFormatDecode := func(jsonContent string, decodeErr bool) {
		testDecode(jsonContent, false, false, nil, false, decodeErr)
	}

	testLinesDecode := func(jsonContent string, decodeErr bool) {
		testDecode(jsonContent, true, false, nil, false, decodeErr)
	}

	// illegal formats
	testOldFormatDecode("", merr.WrapErrImportFailed("error"), true, true)
	testOldFormatDecode("", nil, true, true)
	testOldFormatDecode("a", nil, true, true)
	testOldFormatDecode("2", nil, true, true)
	testOldFormatDecode("{", nil, false, true)
	testOldFormatDecode("{}", nil, false, true) // return EOF
	testOldFormatDecode("{a", nil, false, true)
	testOldFormatDecode("{\"a\":2}", nil, false, true)
	testOldFormatDecode("{\"rows\"a}", nil, false, true)
	testOldFormatDecode("{\"rows\":{}}", nil, false, true)
	testOldFormatDecode("{\"rows\":[a]}", nil, false, true)
	testOldFormatDecode("{\"rows\":[{\"dummy\": 3}]}", nil, false, true)
	testOldFormatDecode("{\"rows\":[{\"pk\": 3}", nil, false, true)

	// old format
	testOldFormatDecode("{\"rows\":[]}", nil, false, false)
	testOldFormatDecode("{\"rows\":[{\"pk\": 3}]}", nil, false, false)
	testOldFormatDecode("{\n\"rows\":\n[\n{\"pk\": 3},\n{\"pk\": 4}\n]\n}\n", nil, false, false)

	// new format
	testListFormatDecode("[]", true) // return EOF
	testListFormatDecode("[{\"pk\": 3}]", false)
	testListFormatDecode("[\n{\"pk\": 3},\n{\"pk\": 4}\n]", false)

	// JSONL/NDJSON format
	testLinesDecode("", true) // return EOF
	testLinesDecode("{\"pk\": 3}", false)
	testLinesDecode("{\"pk\": 3}\n{\"pk\": 4}\n", false)
}

func (suite *ReaderSuite) TestReadLinesBoundsGeneratedVectors() {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
		{
			FieldID: 101, Name: "text", DataType: schemapb.DataType_VarChar,
			TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: "128"}},
		},
		{
			FieldID: 102, Name: "vec", DataType: schemapb.DataType_FloatVector, IsFunctionOutput: true,
			TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "1536"}},
		},
	}}
	cm := mocks.NewChunkManager(suite.T())
	cm.EXPECT().Reader(mock.Anything, mock.Anything).Return(importcommon.NewMockReader(`{"pk":1,"text":"a"}
{"pk":2,"text":"b"}
{"pk":3,"text":"c"}`), nil)
	reader, err := NewLinesReader(context.Background(), cm, schema, "vectors.jsonl", 10<<10)
	suite.Require().NoError(err)
	defer reader.Close()
	for _, keys := range [][]int64{{1, 2}, {3}} {
		data, err := reader.Read()
		suite.Require().NoError(err)
		suite.Equal(keys, data.Data[100].(*storage.Int64FieldData).Data)
		suite.NotContains(data.Data, int64(102))
	}
	_, err = reader.Read()
	suite.ErrorIs(err, io.EOF)
}

func (suite *ReaderSuite) TestReadCount() {
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{
				FieldID:      100,
				Name:         "pk",
				IsPrimaryKey: true,
				DataType:     schemapb.DataType_Int64,
			},
		},
	}

	rows := make([]any, 0, 100)
	for i := 0; i < 100; i++ {
		row := make(map[string]any)
		row["pk"] = int64(i)
		rows = append(rows, row)
	}
	jsonBytes, err := json.Marshal(rows)
	suite.NoError(err)

	cm := mocks.NewChunkManager(suite.T())
	cm.EXPECT().Reader(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, s string) (storage.FileReader, error) {
		r := importcommon.NewMockReader(string(jsonBytes))
		return r, nil
	})

	// there are 100 rows to be parsed, each read batch is 40 rows
	// buffer size is 320 bytes, each read batch is 40 rows
	// Read() is called for 3 times, 40 + 40 + 20
	reader, err := NewReader(context.Background(), cm, schema, "mockPath", 320)
	suite.NoError(err)

	data, err := reader.Read()
	suite.NoError(err)
	suite.Equal(40, data.GetRowNum())

	data, err = reader.Read()
	suite.NoError(err)
	suite.Equal(40, data.GetRowNum())

	data, err = reader.Read()
	suite.NoError(err)
	suite.Equal(20, data.GetRowNum())
}

func (suite *ReaderSuite) TestReadRecoversFromPrematureEOF() {
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{
				FieldID:      100,
				Name:         "pk",
				IsPrimaryKey: true,
				DataType:     schemapb.DataType_Int64,
			},
		},
	}
	jsonContent := `[{"pk":1},{"pk":2},{"pk":3}]`
	openCount := 0

	cm := mocks.NewChunkManager(suite.T())
	cm.EXPECT().Reader(mock.Anything, "mockPath").RunAndReturn(func(ctx context.Context, path string) (storage.FileReader, error) {
		openCount++
		if openCount == 1 {
			return importcommon.NewPrematureEOFReader(jsonContent, 10), nil
		}
		return importcommon.NewMockReader(jsonContent), nil
	})

	reader, err := NewReader(context.Background(), cm, schema, "mockPath", math.MaxInt)
	suite.NoError(err)
	defer reader.Close()

	data, err := reader.Read()
	suite.NoError(err)
	suite.Equal(3, data.GetRowNum())
	suite.GreaterOrEqual(openCount, 2)
}

func TestJsonReader(t *testing.T) {
	suite.Run(t, new(ReaderSuite))
}

func (suite *ReaderSuite) TestAllowInsertAutoID_KeepUserPK() {
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{
				FieldID:      100,
				Name:         "pk",
				IsPrimaryKey: true,
				DataType:     schemapb.DataType_Int64,
				AutoID:       true,
			},
			{
				FieldID:  101,
				Name:     "vec",
				DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.DimKey, Value: "8"},
				},
			},
		},
	}

	// build rows that explicitly include pk and a valid vec of dim 8
	rows := make([]any, 0, suite.numRows)
	for i := 0; i < suite.numRows; i++ {
		row := make(map[string]any)
		row["pk"] = int64(i + 1)
		vec := make([]float64, 8)
		for j := 0; j < 8; j++ {
			vec[j] = float64(j)
		}
		row["vec"] = vec
		rows = append(rows, row)
	}
	jsonBytes, err := json.Marshal(rows)
	suite.NoError(err)

	// allow_insert_autoid=false, providing PK should error
	{
		cm := mocks.NewChunkManager(suite.T())
		cm.EXPECT().Reader(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, s string) (storage.FileReader, error) {
			r := importcommon.NewMockReader(string(jsonBytes))
			return r, nil
		})
		reader, err := NewReader(context.Background(), cm, schema, "mockPath", math.MaxInt)
		suite.NoError(err)
		_, err = reader.Read()
		suite.Error(err)
		suite.Contains(err.Error(), "is auto-generated, no need to provide")
	}

	// allow_insert_autoid=true, providing PK should be allowed
	{
		schema.Properties = []*commonpb.KeyValuePair{{Key: common.AllowInsertAutoIDKey, Value: "true"}}
		cm := mocks.NewChunkManager(suite.T())
		cm.EXPECT().Reader(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, s string) (storage.FileReader, error) {
			r := importcommon.NewMockReader(string(jsonBytes))
			return r, nil
		})
		reader, err := NewReader(context.Background(), cm, schema, "mockPath", math.MaxInt)
		suite.NoError(err)
		_, err = reader.Read()
		suite.NoError(err)
	}
}

// failingReader serves data, then a hard error instead of io.EOF.
type failingReader struct {
	data []byte
	off  int
	err  error
}

func (r *failingReader) Read(p []byte) (int, error) {
	if r.off >= len(r.data) {
		return 0, r.err
	}
	n := copy(p, r.data[r.off:])
	r.off += n
	return n, nil
}

// TestReadSurfacesReaderErrorInsteadOfEOF pins that a read failure at a record
// boundary is reported (and classified) rather than mistaken for a clean end of
// file, which would silently import only the prefix.
func TestReadSurfacesReaderErrorInsteadOfEOF(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{{
			FieldID:      100,
			Name:         "pk",
			IsPrimaryKey: true,
			DataType:     schemapb.DataType_Int64,
		}},
	}
	content := []byte(`{"rows":[{"pk": 1},`)
	r := &reader{
		ctx:        context.Background(),
		schema:     schema,
		dec:        json.NewDecoder(&failingReader{data: content, err: io.ErrUnexpectedEOF}),
		bufferSize: math.MaxInt,
	}
	var err error
	r.parser, err = NewRowParser(schema)
	require.NoError(t, err)
	require.NoError(t, r.Init())

	_, err = r.Read()
	require.Error(t, err)
	require.False(t, errors.Is(err, io.EOF), "a broken tail must not look like a clean end: %v", err)
	require.Equal(t, merr.Code(merr.ErrImportFailed), merr.Code(err),
		"a truncated file must fail the job: %v", err)
}

func (suite *ReaderSuite) TestReadDynamicIntegerPrecision() {
	schema := &schemapb.CollectionSchema{
		EnableDynamicField: true,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
			{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "2"}}},
			{FieldID: 102, Name: "$meta", IsDynamic: true, DataType: schemapb.DataType_JSON},
		},
	}

	document := `{"event_id":9007199254740993,"details":{"ids":[-9007199254740993,9223372036854775807,-9223372036854775808,18446744073709551615]},"count":42,"price":12.5,"whole_decimal":1.0,"scientific":1e2,"active":true,"missing":null,"label":"9007199254740993"}`
	objectRow := `{"pk":1,"vec":[1,2],"extra":43,"$meta":` + document + "}"
	stringRow := `{"pk":1,"vec":[1,2],"extra":43,"$meta":` + strconv.Quote(document) + "}"

	for _, tc := range []struct {
		name    string
		content string
		lines   bool
	}{
		{name: "object", content: "[" + objectRow + "]"},
		{name: "string", content: "[" + stringRow + "]"},
		{name: "object JSONL", content: objectRow + "\n", lines: true},
		{name: "string JSONL", content: stringRow + "\n", lines: true},
	} {
		suite.Run(tc.name, func() {
			cm := mocks.NewChunkManager(suite.T())
			cm.EXPECT().Reader(mock.Anything, "events").Return(importcommon.NewMockReader(tc.content), nil)

			var r *reader
			var err error
			if tc.lines {
				r, err = NewLinesReader(context.Background(), cm, schema, "events", 64*1024*1024)
			} else {
				r, err = NewReader(context.Background(), cm, schema, "events", 64*1024*1024)
			}
			suite.Require().NoError(err)
			defer r.Close()

			data, err := r.Read()
			suite.Require().NoError(err)
			suite.Require().Equal(1, data.GetRowNum())
			row := data.Data[102].(*storage.JSONFieldData).Data[0]

			var expected, actual map[string]any
			dec := json.NewDecoder(strings.NewReader(document))
			dec.UseNumber()
			suite.Require().NoError(dec.Decode(&expected))
			expected["extra"] = json.Number("43")
			// The existing object-form parser preserves floating-point literals.
			// Only the encoded string form normalizes them.
			if strings.HasPrefix(tc.name, "string") {
				expected["whole_decimal"] = json.Number("1")
				expected["scientific"] = json.Number("100")
			}

			dec = json.NewDecoder(strings.NewReader(string(row)))
			dec.UseNumber()
			suite.Require().NoError(dec.Decode(&actual))
			suite.Equal(expected, actual)
		})
	}
}

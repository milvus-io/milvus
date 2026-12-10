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

package importutilv2

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/importutilv2/lance"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestGetFileType_Lance(t *testing.T) {
	for _, path := range []string{"data/ds.lance", "data/ds.lance/"} {
		fileType, err := GetFileType(&internalpb.ImportFile{Paths: []string{path}})
		assert.NoError(t, err, path)
		assert.Equal(t, FileTypeLance, fileType, path)
	}

	// A Lance source is exactly one dataset directory.
	_, err := GetFileType(&internalpb.ImportFile{Paths: []string{"a.lance", "b.lance/"}})
	assert.ErrorIs(t, err, merr.ErrImportFailed)

	// Mixed with another format.
	_, err = GetFileType(&internalpb.ImportFile{Paths: []string{"a.lance", "b.parquet"}})
	assert.ErrorIs(t, err, merr.ErrImportFailed)

	// A dataset directory without the .lance suffix is not detected as Lance.
	_, err = GetFileType(&internalpb.ImportFile{Paths: []string{"data/ds/"}})
	assert.ErrorIs(t, err, merr.ErrImportFailed)

	// The trailing "/" handling is Lance-only: other formats keep the file extension.
	_, err = GetFileType(&internalpb.ImportFile{Paths: []string{"data/a.parquet/"}})
	assert.ErrorIs(t, err, merr.ErrImportFailed)
}

func TestFileType_String(t *testing.T) {
	assert.Equal(t, "Lance", FileTypeLance.String())
}

func TestImportNewReader_Lance(t *testing.T) {
	ctx := context.Background()
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
		},
	}
	file := &internalpb.ImportFile{Paths: []string{"data/ds.lance/"}}

	// Missing or invalid version is rejected as an input error.
	for _, options := range []Options{
		{},
		{{Key: LanceVersion, Value: "0"}},
		{{Key: LanceVersion, Value: "abc"}},
	} {
		_, err := NewReader(ctx, nil, schema, file, options, 1024, &indexpb.StorageConfig{}, 0)
		assert.ErrorIs(t, err, merr.ErrImportFailed)
	}

	// A valid version dispatches to the Lance reader, which rejects a field
	// type it cannot import before it touches storage.
	jsonSchema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
			{FieldID: 101, Name: "meta", DataType: schemapb.DataType_JSON},
		},
	}
	_, err := NewReader(ctx, nil, jsonSchema, file,
		Options{{Key: LanceVersion, Value: "1"}}, 1024, &indexpb.StorageConfig{}, 0)
	assert.ErrorIs(t, err, merr.ErrImportFailed)
	assert.Contains(t, err.Error(), "lance import does not support data type JSON")
}

func TestValidateFileTypeOptions(t *testing.T) {
	assert.NoError(t, ValidateFileTypeOptions(FileTypeParquet, nil))
	assert.ErrorIs(t, ValidateFileTypeOptions(FileTypeLance, nil), merr.ErrImportFailed)
	assert.ErrorIs(t, ValidateFileTypeOptions(FileTypeLance,
		[]*commonpb.KeyValuePair{{Key: LanceVersion, Value: "0"}}), merr.ErrImportFailed)
	assert.NoError(t, ValidateFileTypeOptions(FileTypeLance,
		[]*commonpb.KeyValuePair{{Key: LanceVersion, Value: "2"}}))

	// An external storage.* source is accepted; the version is still required.
	external := []*commonpb.KeyValuePair{
		{Key: LanceVersion, Value: "2"},
		{Key: StorageBucket, Value: "other-bucket"},
	}
	assert.NoError(t, ValidateFileTypeOptions(FileTypeLance, external))
	assert.NoError(t, ValidateFileTypeOptions(FileTypeParquet, external))
	assert.ErrorIs(t, ValidateFileTypeOptions(FileTypeLance, external[1:]), merr.ErrImportFailed)
}

func TestLanceExternalSource(t *testing.T) {
	source, err := LanceExternalSource([]*commonpb.KeyValuePair{{Key: LanceVersion, Value: "2"}})
	require.NoError(t, err)
	assert.Nil(t, source, "no storage.* options: the dataset is in Milvus's storage")

	source, err = LanceExternalSource([]*commonpb.KeyValuePair{
		{Key: StorageEndpoint, Value: "minio.example.com:9000"},
		{Key: StorageBucket, Value: "lake"},
		{Key: StorageAccessKeyID, Value: "ak"},
		{Key: StorageSecretAccessKey, Value: "sk"},
		{Key: StorageUseSSL, Value: "false"},
		{Key: StorageRegion, Value: "us-west-2"},
	})
	require.NoError(t, err)
	assert.Equal(t, &lance.ExternalSource{
		Endpoint: "minio.example.com:9000", Bucket: "lake", AccessKeyID: "ak", SecretAccessKey: "sk",
		Region: "us-west-2", UseSSL: false,
	}, source)

	_, err = LanceExternalSource([]*commonpb.KeyValuePair{{Key: StorageBucket, Value: "lake"}})
	assert.Error(t, err, "an incomplete external source is rejected")
}

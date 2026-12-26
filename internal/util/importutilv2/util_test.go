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
	"io"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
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

	// The path must name the key that is opened: a URL parser must not change it.
	for _, path := range []string{
		"dt=2026-01-01/a+b@v1.0(2)/ds_1-2.lance", "a/b:c,d;e/~x!.lance/", "/data/lake:1/ds.lance", "..a/.b/c../ds.lance", "ds.lance//",
	} {
		fileType, err := GetFileType(&internalpb.ImportFile{Paths: []string{path}})
		assert.NoError(t, err, path)
		assert.Equal(t, FileTypeLance, fileType, path)
	}
	for _, path := range []string{
		"v1#2.lance", "v1?2.lance", "v%41.lance", "a b.lance", "a b/ds.lance", "数据.lance", "a\\b.lance", "a[1].lance", "a\nb.lance",
		// Dot segments are resolved: these two open files/insert_log/ds.lance.
		"other/../files/insert_log/ds.lance", "files//../insert_log/ds.lance",
		"./ds.lance", "a/./ds.lance", "../ds.lance", "/a/../ds.lance", "a//ds.lance", "//ds.lance",
		// The first segment would be a URL scheme.
		"run:1/ds.lance", "run:1.lance",
	} {
		_, err := GetFileType(&internalpb.ImportFile{Paths: []string{path}})
		assert.ErrorIs(t, err, merr.ErrImportFailed, path)
		assert.ErrorContains(t, err, "invalid Lance dataset path", path)
	}
	// Other formats put the key into no URL.
	_, err = GetFileType(&internalpb.ImportFile{Paths: []string{"数据/a b#1.parquet"}})
	assert.NoError(t, err)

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

	// A valid version dispatches to the Lance reader, which rejects a collection
	// it cannot import into before it touches storage.
	structSchema := &schemapb.CollectionSchema{
		Fields:            schema.GetFields(),
		StructArrayFields: []*schemapb.StructArrayFieldSchema{{FieldID: 101, Name: "clips"}},
	}
	_, err := NewReader(ctx, nil, structSchema, file,
		Options{{Key: LanceVersion, Value: "1"}}, 1024, &indexpb.StorageConfig{}, 0)
	assert.ErrorIs(t, err, merr.ErrImportFailed)
	assert.Contains(t, err.Error(), "lance import does not support struct array fields")

	// It reads the part of the dataset that is assigned to the file.
	read := mockey.Mock(packed.ReadLanceFragments).To(func(manifest string, r packed.RowRange, version uint64,
		_ *indexpb.StorageConfig,
	) ([]packed.Fragment, error) {
		assert.Equal(t, "manifest", manifest)
		assert.Equal(t, packed.RowRange{Begin: 2, End: 5}, r)
		assert.EqualValues(t, 3, version)
		return nil, nil
	}).Build()
	defer read.UnPatch()
	file = &internalpb.ImportFile{LanceSource: &internalpb.LanceImportSource{
		DatasetPath: "data/ds.lance", ExploreManifestPath: "manifest", RowBegin: 2, RowEnd: 5,
	}}
	reader, err := NewReader(ctx, nil, schema, file, Options{{Key: LanceVersion, Value: "3"}}, 1024, &indexpb.StorageConfig{}, 0)
	require.NoError(t, err)
	assert.Equal(t, 1, read.Times())
	_, err = reader.Read()
	assert.ErrorIs(t, err, io.EOF)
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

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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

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
		"run:1/ds.lance", "run:1.lance", "/run:1/ds.lance",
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

func TestPreImportV3LanceMetadata(t *testing.T) {
	files := []*internalpb.ImportFile{{LanceSource: &internalpb.LanceImportSource{RowEnd: 100}}}
	metadataOnly, parquet := PreImportV3Metadata(files, nil)
	assert.True(t, metadataOnly)
	assert.False(t, parquet)
}

func TestGetLanceOptions(t *testing.T) {
	version, source, err := GetLanceOptions(Options{{Key: LanceVersion, Value: "2"}})
	require.NoError(t, err)
	assert.EqualValues(t, 2, version)
	assert.Nil(t, source, "no storage.* options: the dataset is in Milvus's storage")

	_, source, err = GetLanceOptions(Options{
		{Key: LanceVersion, Value: "2"},
		{Key: StorageEndpoint, Value: "minio.example.com:9000"},
		{Key: StorageBucket, Value: "lake"},
		{Key: StorageAccessKeyID, Value: "ak"},
		{Key: StorageSecretAccessKey, Value: "sk"},
		{Key: StorageUseSSL, Value: "false"},
		{Key: StorageRegion, Value: "us-west-2"},
	})
	require.NoError(t, err)
	assert.Equal(t, &SourceStorageConfig{
		Endpoint: "minio.example.com:9000", Bucket: "lake", AccessKeyID: "ak", SecretAccessKey: "sk",
		Region: "us-west-2", UseSSL: false,
	}, source)

	_, _, err = GetLanceOptions(Options{{Key: LanceVersion, Value: "2"}, {Key: StorageBucket, Value: "lake"}})
	assert.Error(t, err, "an incomplete external source is rejected")
}

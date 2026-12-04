// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package meta

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
)

func TestManifestIndexFileKeysRejectPathTraversal(t *testing.T) {
	_, ok := packed.ManifestIndexFilePathInfo(3, packed.ManifestIndexInfo{
		IndexName:             "index",
		IndexType:             "HNSW",
		Path:                  "index_v1/1/2/3/102/4",
		IndexStorePathVersion: indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_COLLECTION_ROOTED,
		IndexFileKeys:         []string{"../other-build/file"},
	})
	require.False(t, ok)
}

// validateManifestIndexPublishable must apply exactly the reader predicate.
func TestValidateManifestIndexPublishable(t *testing.T) {
	good := packed.ManifestIndexInfo{
		IndexID:               500,
		BuildID:               5100,
		IndexName:             "idx",
		IndexType:             "HNSW",
		Path:                  "/tmp/test-reload/index_files/5100/1/10/5001",
		IndexFileKeys:         []string{"0"},
		IndexStorePathVersion: indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_COLLECTION_ROOTED,
	}
	require.NoError(t, ValidateManifestIndexPublishable(5001, good))

	nameless := good
	nameless.IndexName = ""
	require.Error(t, ValidateManifestIndexPublishable(5001, nameless))

	pathless := good
	pathless.Path = ""
	require.Error(t, ValidateManifestIndexPublishable(5001, pathless))
}

func TestSkippedManifestIndexRequiresAnExplicitMarkerAndNoFiles(t *testing.T) {
	entry := packed.ManifestIndexInfo{
		ColumnName: "vec", IndexName: "index", IndexType: "HNSW",
		IndexID: 1, BuildID: 2, Path: "2/0",
		IndexStorePathVersion: indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_SEGMENT_ROOTED,
	}
	require.Error(t, ValidateManifestIndexPublishable(3, entry))

	entry.Properties = map[string]string{packed.ManifestIndexSkippedProperty: "true"}
	require.NoError(t, ValidateManifestIndexPublishable(3, entry))
	info, ok := packed.ManifestIndexFilePathInfo(3, entry)
	require.True(t, ok)
	require.Nil(t, info)

	entry.IndexFileKeys = []string{"file"}
	require.Error(t, ValidateManifestIndexPublishable(3, entry))
}

func TestManifestIndexFilePathInfoIgnoresLegacyProperties(t *testing.T) {
	info, ok := packed.ManifestIndexFilePathInfo(3, packed.ManifestIndexInfo{
		IndexName: "index", IndexType: "FLAT",
		Path:                  "files/insert_log/1/2/3/_index/102/4",
		IndexStorePathVersion: indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_SEGMENT_ROOTED,
		IndexFileKeys:         []string{"index.bin"},
		Properties:            map[string]string{common.IndexTypeKey: "HNSW", "M": "16", common.DimKey: "8"},
	})
	require.True(t, ok)
	require.Equal(t, []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "FLAT"}}, info.IndexParams)
}

func TestManifestIndexFilePathInfoPreservesIndexType(t *testing.T) {
	info, ok := packed.ManifestIndexFilePathInfo(3, packed.ManifestIndexInfo{
		IndexName: "custom_vector", IndexType: "HNSW_SQ",
		Path: "index_v1/1/2/3/102/4", IndexFileKeys: []string{"index.bin"},
		IndexStorePathVersion: indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_COLLECTION_ROOTED,
		Properties:            map[string]string{common.IndexTypeKey: "HNSW"},
	})
	require.True(t, ok)
	require.Equal(t, "HNSW_SQ", info.GetIndexType())
	require.Equal(t, "HNSW_SQ", GetIndexType(info.GetIndexParams()))
	require.Equal(t, "custom_vector", info.GetIndexName())
}

func TestManifestIndexFilePathInfoPreservesEncryption(t *testing.T) {
	for _, state := range []indexpb.IndexEncryptionState{indexpb.IndexEncryptionState_INDEX_ENCRYPTION_UNKNOWN, indexpb.IndexEncryptionState_INDEX_ENCRYPTION_PLAIN, indexpb.IndexEncryptionState_INDEX_ENCRYPTION_ENCRYPTED} {
		info, ok := packed.ManifestIndexFilePathInfo(3, packed.ManifestIndexInfo{IndexName: "index", IndexType: "STL_SORT", Path: "files/insert_log/1/2/3/_index/102/4", IndexStorePathVersion: indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_SEGMENT_ROOTED, IndexFileKeys: []string{"index.bin"}, Properties: packed.IndexEncryptionProperties(state)})
		require.True(t, ok)
		require.Equal(t, state, info.GetEncryptionState())
	}
}

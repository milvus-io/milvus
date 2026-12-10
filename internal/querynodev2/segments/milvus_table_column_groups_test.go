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

package segments

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks/util/mock_segcore"
	"github.com/milvus-io/milvus/internal/querynodev2/segments/state"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// A target imported before the import checked source paths may record column
// group files that segcore would read through this cluster's own storage.
var milvusTableColumnGroupCases = []struct {
	name     string
	format   string
	path     string
	rejected bool
}{
	// The forms the import records for a file of the external source.
	{name: "uri with address", format: "parquet", path: "s3://minio:9000/source-bucket/files/insert_log/1/2/3/0.parquet"},
	{name: "uri", format: "vortex", path: "s3://source-bucket/files/insert_log/1/2/3/0.vortex"},
	{name: "absolute path", format: "parquet", path: "/files/insert_log/1/2/3/0.parquet", rejected: true},
	{name: "key starting with slash", format: "parquet", path: "s3://source-bucket//files/insert_log/1/2/3/0.parquet", rejected: true},
	// milvus-storage reads a relative or empty path under the target's _data/
	// directory.
	{name: "relative path", format: "parquet", path: "files/insert_log/1/2/3/0.parquet", rejected: true},
	{name: "empty path", format: "parquet", path: "", rejected: true},
	// Readers of some formats, such as Iceberg, open more files that a file's
	// properties name.
	{name: "other format", format: "iceberg-table", path: "s3://source-bucket/files/insert_log/1/2/3/0.parquet", rejected: true},
}

func milvusTableColumnGroupTestSchema(format string) *schemapb.CollectionSchema {
	schema := milvusTableCollectionSchema(false)
	schema.ExternalSource = "s3://source-bucket/snapshots/100/metadata/200.json"
	if format != "" {
		schema.ExternalSpec = fmt.Sprintf(`{"format":%q}`, format)
	}
	return schema
}

// commitMilvusTableTarget commits, in a local storage that the QueryNode
// reads, a target manifest whose files carry the properties the import writes:
// the source manifest each file was imported from, which a refresh reads. The
// first column group and the first file of the second are valid; the second
// group is in format and its second file is at path.
func commitMilvusTableTarget(t *testing.T, format, path string) string {
	t.Helper()
	params := paramtable.Get()
	root := t.TempDir()
	params.Save(params.CommonCfg.StorageType.Key, "local")
	params.Save(params.LocalStorageCfg.Path.Key, root)
	t.Cleanup(func() {
		params.Reset(params.CommonCfg.StorageType.Key)
		params.Reset(params.LocalStorageCfg.Path.Key)
	})
	properties := map[string]string{
		"milvus_table.source_manifest_path": packed.MarshalManifestPath("s3://source-bucket/files/insert_log/1/2/3", 1),
		"milvus_table.source_row_count":     "2",
	}
	valid := "s3://source-bucket/files/insert_log/1/2/3/_data/"
	manifest, err := packed.CommitManifestUpdates(
		packed.MarshalManifestPath(filepath.Join(root, "insert_log/1000/2000/3000"), packed.ManifestEarliest),
		createStorageConfig(),
		&packed.ManifestUpdates{ColumnGroups: []packed.ColumnGroupEntry{
			{Columns: []string{"100"}, Format: "parquet", Files: []packed.ColumnGroupFileEntry{
				{Path: valid + "1.parquet", EndIndex: 2, Properties: properties},
			}},
			{Columns: []string{"101"}, Format: format, Files: []packed.ColumnGroupFileEntry{
				{Path: valid + "2.parquet", EndIndex: 1, Properties: properties},
				{Path: path, StartIndex: 1, EndIndex: 2, Properties: properties},
			}},
		}})
	require.NoError(t, err)
	return manifest
}

func milvusTableTargetLoadInfo(manifestPath string) *querypb.SegmentLoadInfo {
	return &querypb.SegmentLoadInfo{
		CollectionID:  1000,
		SegmentID:     3000,
		InsertChannel: "by-dev-rootcoord-dml_0_1000v0",
		ManifestPath:  manifestPath,
	}
}

func TestNewSegmentChecksMilvusTableColumnGroups(t *testing.T) {
	paramtable.Init()
	reachedSegcore := errors.New("load info reached segcore")
	for _, tc := range milvusTableColumnGroupCases {
		t.Run(tc.name, func(t *testing.T) {
			manifest := commitMilvusTableTarget(t, tc.format, tc.path)
			create := mockey.Mock((*Collection).CreateCSegment).Return(nil, reachedSegcore).Build()
			defer create.UnPatch()

			collection := NewCollectionWithoutSegcoreForTest(1000, milvusTableColumnGroupTestSchema(""))
			_, err := NewSegment(context.Background(), collection, nil, SegmentTypeSealed, 0, milvusTableTargetLoadInfo(manifest))

			if tc.rejected {
				assert.ErrorIs(t, err, merr.ErrParameterInvalid)
				assert.Zero(t, create.Times())
			} else {
				assert.ErrorIs(t, err, reachedSegcore)
				assert.EqualValues(t, 1, create.Times())
			}
		})
	}
}

// Other collections are unaffected, including external collections of other
// formats.
func TestNewSegmentChecksColumnGroupsOnlyForMilvusTable(t *testing.T) {
	paramtable.Init()
	reachedSegcore := errors.New("load info reached segcore")
	for name, schema := range map[string]*schemapb.CollectionSchema{
		"internal": mock_segcore.GenTestCollectionSchema("internal", schemapb.DataType_Int64, false),
		"parquet":  milvusTableColumnGroupTestSchema("parquet"),
	} {
		t.Run(name, func(t *testing.T) {
			manifest := commitMilvusTableTarget(t, "parquet", "/files/insert_log/1/2/3/0.parquet")
			create := mockey.Mock((*Collection).CreateCSegment).Return(nil, reachedSegcore).Build()
			defer create.UnPatch()

			collection := NewCollectionWithoutSegcoreForTest(1000, schema)
			_, err := NewSegment(context.Background(), collection, nil, SegmentTypeSealed, 0, milvusTableTargetLoadInfo(manifest))

			assert.ErrorIs(t, err, reachedSegcore)
		})
	}
}

func TestLocalSegmentReopenChecksMilvusTableColumnGroups(t *testing.T) {
	paramtable.Init()
	for _, tc := range milvusTableColumnGroupCases {
		t.Run(tc.name, func(t *testing.T) {
			manifest := commitMilvusTableTarget(t, tc.format, tc.path)
			csegment := mock_segcore.NewMockCSegment(t)
			if !tc.rejected {
				csegment.EXPECT().Reopen(mock.Anything, mock.Anything).Return(nil)
			}
			oldInfo := &querypb.SegmentLoadInfo{CollectionID: 1000, SegmentID: 3000}
			segment := &LocalSegment{
				baseSegment: baseSegment{
					collection:         NewCollectionWithoutSegcoreForTest(1000, milvusTableColumnGroupTestSchema("")),
					loadInfo:           atomic.NewPointer(oldInfo),
					version:            atomic.NewInt64(0),
					resourceUsageCache: atomic.NewPointer[ResourceUsage](nil),
					needUpdatedVersion: atomic.NewInt64(0),
				},
				ptrLock:        state.NewLoadStateLock(state.LoadStateDataLoaded),
				csegment:       csegment,
				fieldIndexes:   typeutil.NewConcurrentMap[int64, *IndexedFieldInfo](),
				fieldJSONStats: make(map[int64]*querypb.JsonStatsInfo),
			}

			err := segment.Reopen(context.Background(), milvusTableTargetLoadInfo(manifest))

			if tc.rejected {
				assert.ErrorIs(t, err, merr.ErrParameterInvalid)
				assert.Same(t, oldInfo, segment.LoadInfo())
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func TestPrepareReadStateChecksMilvusTableColumnGroups(t *testing.T) {
	paramtable.Init()
	manifest := commitMilvusTableTarget(t, "parquet", "/files/insert_log/1/2/3/0.parquet")
	pinned := errors.New("segment pinned")
	pin := mockey.Mock((*LocalSegment).PinIfNotReleased).Return(pinned).Build()
	defer pin.UnPatch()

	collection := NewCollectionWithoutSegcoreForTest(1000, milvusTableColumnGroupTestSchema(""))
	segment := &LocalSegment{baseSegment: baseSegment{collection: collection}}
	read, err := segment.PrepareReadState(context.Background(), nil, milvusTableTargetLoadInfo(manifest), collection)

	assert.ErrorIs(t, err, merr.ErrParameterInvalid)
	assert.Nil(t, read)
	assert.Zero(t, pin.Times())
}

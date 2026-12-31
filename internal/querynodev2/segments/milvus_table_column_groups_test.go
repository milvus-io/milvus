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
	"strings"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks/util/mock_segcore"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// A target imported before the import checked source paths may record column
// group files that segcore would read through this cluster's own storage.
var milvusTableColumnGroupCases = []struct {
	name   string
	format string
	path   string
	// own marks a file that Milvus wrote for the segment itself, which does
	// not carry the properties the import writes.
	own      bool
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
	// Milvus writes some column groups of a target into the segment's own
	// _data/ directory ({base} is the segment's manifest base path), such as
	// the column groups of function output fields that a refresh wrote before
	// such fields were rejected.
	{name: "file in the segment's _data", format: "parquet", path: "{base}/_data/0.parquet", own: true},
	{name: "file name", format: "parquet", path: "0.parquet", own: true},
	{name: "file in another segment's _data", format: "parquet", path: "{base}/../3001/_data/0.parquet", own: true, rejected: true},
	{name: "file in the segment's _stats", format: "parquet", path: "{base}/_stats/bm25.102/0", own: true, rejected: true},
	// A file that the import wrote must be in the external source storage,
	// even in the segment's _data/ directory.
	{name: "imported file in the segment's _data", format: "parquet", path: "{base}/_data/0.parquet", rejected: true},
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
// group is in format and its second file is at path, with {base} replaced by
// the segment's manifest base path.
func commitMilvusTableTarget(t *testing.T, format, path string) string {
	t.Helper()
	return commitMilvusTableTargetFile(t, format, path, false)
}

// commitMilvusTableTargetFile is commitMilvusTableTarget with the file at path
// written by Milvus for the segment itself when own is set: that file does not
// carry the import's properties.
func commitMilvusTableTargetFile(t *testing.T, format, path string, own bool) string {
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
	basePath := filepath.Join(root, "insert_log/1000/2000/3000")
	path = strings.ReplaceAll(path, "{base}", basePath)
	pathProperties := properties
	if own {
		pathProperties = nil
	}
	manifest, err := packed.CommitManifestUpdates(
		packed.MarshalManifestPath(basePath, packed.ManifestEarliest),
		packed.CreateStorageConfig(),
		&packed.ManifestUpdates{ColumnGroups: []packed.ColumnGroupEntry{
			{Columns: []string{"100"}, Format: "parquet", Files: []packed.ColumnGroupFileEntry{
				{Path: valid + "1.parquet", EndIndex: 2, Properties: properties},
			}},
			{Columns: []string{"101"}, Format: format, Files: []packed.ColumnGroupFileEntry{
				{Path: valid + "2.parquet", EndIndex: 1, Properties: properties},
				{Path: path, StartIndex: 1, EndIndex: 2, Properties: pathProperties},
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
			manifest := commitMilvusTableTargetFile(t, tc.format, tc.path, tc.own)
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

// An incremental read of a loaded segment brings its own load info, so the
// check runs again before the segment is pinned.
func TestPrepareReadLoadChecksMilvusTableColumnGroups(t *testing.T) {
	paramtable.Init()
	pinned := errors.New("segment pinned")
	for _, tc := range milvusTableColumnGroupCases {
		t.Run(tc.name, func(t *testing.T) {
			manifest := commitMilvusTableTargetFile(t, tc.format, tc.path, tc.own)
			pin := mockey.Mock((*LocalSegment).PinIfNotReleased).Return(pinned).Build()
			defer pin.UnPatch()

			collection := NewCollectionWithoutSegcoreForTest(1000, milvusTableColumnGroupTestSchema(""))
			segment := &LocalSegment{baseSegment: baseSegment{collection: collection, segmentType: SegmentTypeSealed}}
			load, err := segment.PrepareReadLoad(context.Background(), nil, milvusTableTargetLoadInfo(manifest), collection)

			assert.Nil(t, load)
			if tc.rejected {
				assert.ErrorIs(t, err, merr.ErrParameterInvalid)
				assert.Zero(t, pin.Times())
			} else {
				assert.ErrorIs(t, err, pinned)
				assert.EqualValues(t, 1, pin.Times())
			}
		})
	}
}

// The check reads the manifest with the load's context, so a canceled load
// stops before segcore sees the load info or the segment is pinned.
func TestMilvusTableColumnGroupsCheckUsesLoadContext(t *testing.T) {
	paramtable.Init()
	manifest := commitMilvusTableTarget(t, "parquet", "s3://source-bucket/files/insert_log/1/2/3/0.parquet")
	create := mockey.Mock((*Collection).CreateCSegment).Return(nil, errors.New("load info reached segcore")).Build()
	defer create.UnPatch()
	pin := mockey.Mock((*LocalSegment).PinIfNotReleased).Return(errors.New("segment pinned")).Build()
	defer pin.UnPatch()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	collection := NewCollectionWithoutSegcoreForTest(1000, milvusTableColumnGroupTestSchema(""))
	_, err := NewSegment(ctx, collection, nil, SegmentTypeSealed, 0, milvusTableTargetLoadInfo(manifest))
	assert.ErrorIs(t, err, context.Canceled)
	assert.Zero(t, create.Times())

	segment := &LocalSegment{baseSegment: baseSegment{collection: collection, segmentType: SegmentTypeSealed}}
	_, err = segment.PrepareReadLoad(ctx, nil, milvusTableTargetLoadInfo(manifest), collection)
	assert.ErrorIs(t, err, context.Canceled)
	assert.Zero(t, pin.Times())
}

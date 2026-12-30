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

package snapshotio

import (
	"bytes"
	"context"
	"testing"

	"github.com/iskorotkov/avro/v2/ocf"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/snapshotio/format"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const manifestV11AvroSchema = `{
	"type": "record", "name": "Manifest", "namespace": "milvus_storage",
	"fields": [
		{"name": "column_groups", "type": {"type": "array", "items": {
			"type": "record", "name": "ColumnGroup", "fields": [
				{"name": "columns", "type": {"type": "array", "items": "string"}},
				{"name": "files", "type": {"type": "array", "items": {
					"type": "record", "name": "ColumnGroupFile", "fields": [
						{"name": "path", "type": "string"},
						{"name": "start_index", "type": "long", "default": 0},
						{"name": "end_index", "type": "long", "default": 0},
						{"name": "properties", "type": {"type": "map", "values": "string"}, "default": {}}
					]
				}}},
				{"name": "format", "type": "string"},
				{"name": "footer_bundles", "type": {"type": "array", "items": {
					"type": "record", "name": "FooterBundleInfo", "fields": [
						{"name": "path", "type": "string"},
						{"name": "file_size", "type": "long", "default": 0},
						{"name": "min_path", "type": "string", "default": ""},
						{"name": "max_path", "type": "string", "default": ""},
						{"name": "format_version", "type": "string", "default": ""},
						{"name": "encoding", "type": "string", "default": ""}
					]
				}}, "default": []}
			]
		}}},
		{"name": "delta_logs", "type": {"type": "array", "items": {
			"type": "record", "name": "DeltaLog", "fields": [
				{"name": "path", "type": "string"}, {"name": "type", "type": "int"}, {"name": "num_entries", "type": "long"}
			]
		}}},
		{"name": "stats", "type": {"type": "map", "values": {
			"type": "record", "name": "Statistics", "fields": [
				{"name": "paths", "type": {"type": "array", "items": "string"}},
				{"name": "metadata", "type": {"type": "map", "values": "string"}, "default": {}}
			]
		}}},
		{"name": "indexes", "type": {"type": "array", "items": {
			"type": "record", "name": "Index", "fields": [
				{"name": "column_name", "type": "string"}, {"name": "index_type", "type": "string"},
				{"name": "path", "type": "string"}, {"name": "properties", "type": {"type": "map", "values": "string"}, "default": {}}
			]
		}}, "default": []},
		{"name": "lob_files", "type": {"type": "array", "items": {
			"type": "record", "name": "LobFileInfo", "fields": [
				{"name": "path", "type": "string"}, {"name": "field_id", "type": "long"},
				{"name": "total_rows", "type": "long"}, {"name": "valid_rows", "type": "long"},
				{"name": "file_size_bytes", "type": "long"}, {"name": "total_bytes", "type": "long", "default": 0},
				{"name": "properties", "type": {"type": "map", "values": "string"}, "default": {}}
			]
		}}, "default": []}
	]
}`

type testBundleDesc struct {
	Path          string `avro:"path"`
	FileSize      int64  `avro:"file_size"`
	MinPath       string `avro:"min_path"`
	MaxPath       string `avro:"max_path"`
	FormatVersion string `avro:"format_version"`
	Encoding      string `avro:"encoding"`
}

func encodeTestManifestV11(t *testing.T, dataPaths []string, bundles []testBundleDesc) []byte {
	t.Helper()
	type cgFile struct {
		Path       string            `avro:"path"`
		StartIndex int64             `avro:"start_index"`
		EndIndex   int64             `avro:"end_index"`
		Properties map[string]string `avro:"properties"`
	}
	type colGroup struct {
		Columns       []string         `avro:"columns"`
		Files         []cgFile         `avro:"files"`
		Format        string           `avro:"format"`
		FooterBundles []testBundleDesc `avro:"footer_bundles"`
	}
	type manifestV11 struct {
		ColumnGroups []colGroup          `avro:"column_groups"`
		DeltaLogs    []struct{}          `avro:"delta_logs"`
		Stats        map[string]struct{} `avro:"stats"`
		Indexes      []struct{}          `avro:"indexes"`
		LobFiles     []struct{}          `avro:"lob_files"`
	}
	files := make([]cgFile, len(dataPaths))
	for i, p := range dataPaths {
		files[i] = cgFile{Path: p, StartIndex: 0, EndIndex: 100}
	}
	var buf bytes.Buffer
	enc, err := ocf.NewEncoder(manifestV11AvroSchema, &buf)
	require.NoError(t, err)
	require.NoError(t, enc.Encode(manifestV11{
		ColumnGroups: []colGroup{{
			Columns:       []string{"id", "text"},
			Format:        "parquet",
			Files:         files,
			FooterBundles: bundles,
		}},
		DeltaLogs: []struct{}{},
		Stats:     map[string]struct{}{},
		Indexes:   []struct{}{},
		LobFiles:  []struct{}{},
	}))
	require.NoError(t, enc.Flush())
	return buf.Bytes()
}

// TestF6_DecodeManifestAndEnumerateSegmentFiles_FooterBundles verifies the raw
// manifest bytes path (DecodeManifest + EnumerateSegmentFiles) on Manifest v11:
// - Resolves segment-relative footer bundle paths under <base>/_metadata/;
// - Filters upstream unusable descriptors (e.g. file_size=0 or min_path>max_path);
// - Emits unique refs with exact Type and SegmentID;
// - Does NOT pollute NativeManifestFiles.ColumnFiles or ColumnGroups[].Files;
// - Preserves external source URIs in ColumnFiles unchanged.
func TestF6_DecodeManifestAndEnumerateSegmentFiles_FooterBundles(t *testing.T) {
	raw := encodeTestManifestV11(t,
		[]string{"s3://lake/table/part-0.parquet", "s3://lake/table/part-1.parquet"},
		[]testBundleDesc{
			{Path: "footers-shard-0.vortex", FileSize: 512, MinPath: "s3://lake/table/part-0.parquet", MaxPath: "s3://lake/table/part-0.parquet", FormatVersion: "1", Encoding: "raw_tail_v1"},
			{Path: "footers-shard-1.vortex", FileSize: 768, MinPath: "s3://lake/table/part-1.parquet", MaxPath: "s3://lake/table/part-1.parquet", FormatVersion: "1", Encoding: "raw_tail_v1"},
			// Unusable descriptors must still be skipped per upstream filtering.
			{Path: "footers-empty.vortex", FileSize: 0, MinPath: "a", MaxPath: "b", FormatVersion: "1", Encoding: "raw_tail_v1"},
			{Path: "footers-inverted.vortex", FileSize: 128, MinPath: "z", MaxPath: "a", FormatVersion: "1", Encoding: "raw_tail_v1"},
		},
	)

	const base = "root/insert_log/100/10/1"
	decoded, err := DecodeManifest(raw, base)
	require.NoError(t, err)
	decoded.ManifestFile = base + "/_metadata/manifest-1.avro"

	require.Equal(t, []string{
		"s3://lake/table/part-0.parquet",
		"s3://lake/table/part-1.parquet",
	}, decoded.ColumnFiles, "footer bundles must not pollute NativeManifestFiles.ColumnFiles")
	require.Len(t, decoded.ColumnGroups, 1)
	require.Equal(t, decoded.ColumnFiles, decoded.ColumnGroups[0].Files)
	require.Equal(t, []string{
		base + "/_metadata/footers-shard-0.vortex",
		base + "/_metadata/footers-shard-1.vortex",
	}, decoded.FooterBundleFiles)

	seg := &datapb.SegmentDescription{
		SegmentId:      1,
		StorageVersion: storageV3,
		NumOfRows:      300,
		ManifestPath:   `{"ver":1,"base_path":"` + base + `"}`,
	}
	inv, err := EnumerateSegmentFiles(context.Background(), seg, func(context.Context, string) (*format.NativeManifestFiles, error) {
		return decoded, nil
	})
	require.NoError(t, err)

	wantRefs := map[string]SnapshotFileType{
		base + "/_metadata/manifest-1.avro":        SnapshotFileTypeStorageV3ManifestFile,
		base + "/_metadata/footers-shard-0.vortex": SnapshotFileTypeStorageV3ManifestObject,
		base + "/_metadata/footers-shard-1.vortex": SnapshotFileTypeStorageV3ManifestObject,
		"s3://lake/table/part-0.parquet":           SnapshotFileTypeStorageV3ManifestObject,
		"s3://lake/table/part-1.parquet":           SnapshotFileTypeStorageV3ManifestObject,
	}
	require.Len(t, inv.Files, len(wantRefs), "enumerated refs must have exact count without duplicates")
	seen := make(map[string]struct{}, len(inv.Files))
	for _, ref := range inv.Files {
		require.Equal(t, int64(1), ref.SegmentID, "ref %q must preserve SegmentID", ref.Path)
		_, dup := seen[ref.Path]
		require.False(t, dup, "duplicate ref path %q", ref.Path)
		seen[ref.Path] = struct{}{}
		wantType, ok := wantRefs[ref.Path]
		require.True(t, ok, "unexpected enumerated ref %q", ref.Path)
		require.Equal(t, wantType, ref.Type, "unexpected ref type for %q", ref.Path)
	}
}

// TestF6_DecodeManifestRejectsOutOfOwnershipFooterBundles verifies the raw
// DecodeManifest path enforces segment _metadata/<plain-file> ownership:
// valid plain filename succeeds; parent traversal, nested subdir, absolute path,
// and foreign URI are rejected with ErrDataIntegrity.
func TestF6_DecodeManifestRejectsOutOfOwnershipFooterBundles(t *testing.T) {
	const base = "root/insert_log/100/10/1"
	const dataURI = "s3://lake/table/part-0.parquet"

	// Positive control: plain filename inside _metadata succeeds.
	t.Run("valid_same_segment_bundle", func(t *testing.T) {
		raw := encodeTestManifestV11(t, []string{dataURI}, []testBundleDesc{{
			Path: "footers-owned.vortex", FileSize: 256, MinPath: dataURI, MaxPath: dataURI, FormatVersion: "1", Encoding: "raw_tail_v1",
		}})
		decoded, err := DecodeManifest(raw, base)
		require.NoError(t, err)
		require.Equal(t, []string{base + "/_metadata/footers-owned.vortex"}, decoded.FooterBundleFiles)
	})

	for _, tc := range []struct {
		name string
		path string
	}{
		{name: "cross_segment_traversal", path: "../../../../999/10/99/_metadata/footers-foreign.vortex"},
		{name: "nested_subdirectory", path: "sub/footers-nested.vortex"},
		{name: "absolute_path", path: "/etc/footers-abs.vortex"},
		{name: "foreign_uri", path: "s3://other-bucket/footers-foreign.vortex"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw := encodeTestManifestV11(t, []string{dataURI}, []testBundleDesc{{
				Path: tc.path, FileSize: 256, MinPath: dataURI, MaxPath: dataURI, FormatVersion: "1", Encoding: "raw_tail_v1",
			}})
			decoded, err := DecodeManifest(raw, base)
			require.ErrorIs(t, err, merr.ErrDataIntegrity, "raw DecodeManifest must reject out-of-ownership bundle %q", tc.path)
			require.Nil(t, decoded)
		})
	}
}

// TestF6_ExternalCollectionExportRemainsUnsupported verifies that existing
// external collection export rejection rules remain unchanged even with
// footer-bundle-enabled segments.
func TestF6_ExternalCollectionExportRemainsUnsupported(t *testing.T) {
	snapshot := &snapshotData{
		SnapshotInfo: &datapb.SnapshotInfo{Id: 1, CollectionId: 100},
		Collection: &datapb.CollectionDescription{
			Schema: &schemapb.CollectionSchema{
				Name:           "ext_coll",
				ExternalSource: "s3://lake/table/",
				ExternalSpec:   `{"format":"parquet"}`,
				Fields: []*schemapb.FieldSchema{
					{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true, ExternalField: "id"},
				},
			},
		},
		Segments: []*datapb.SegmentDescription{{
			SegmentId:      1,
			StorageVersion: storageV3,
			NumOfRows:      10,
			ManifestPath:   `{"ver":1,"base_path":"root/insert_log/100/10/1"}`,
		}},
		ManifestPaths: []string{"seg1.avro"},
	}
	_, _, _, err := planSnapshotExportFiles(
		context.Background(),
		&objectStoreIO{root: "root", bucket: "src-bucket"},
		&objectStoreIO{root: "dst", bucket: "dst-bucket"},
		snapshot,
		"s3://dst-bucket/export",
		make(chan struct{}, 1),
		nil,
		nil,
	)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.ErrorContains(t, err, "exporting external collections is not supported")
}

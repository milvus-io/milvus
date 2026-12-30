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
	"type": "record",
	"name": "Manifest",
	"namespace": "milvus_storage",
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
				{"name": "path", "type": "string"},
				{"name": "type", "type": "int"},
				{"name": "num_entries", "type": "long"}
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
				{"name": "column_name", "type": "string"},
				{"name": "index_type", "type": "string"},
				{"name": "path", "type": "string"},
				{"name": "properties", "type": {"type": "map", "values": "string"}, "default": {}}
			]
		}}, "default": []},
		{"name": "lob_files", "type": {"type": "array", "items": {
			"type": "record", "name": "LobFileInfo", "fields": [
				{"name": "path", "type": "string"},
				{"name": "field_id", "type": "long"},
				{"name": "total_rows", "type": "long"},
				{"name": "valid_rows", "type": "long"},
				{"name": "file_size_bytes", "type": "long"},
				{"name": "total_bytes", "type": "long", "default": 0},
				{"name": "properties", "type": {"type": "map", "values": "string"}, "default": {}}
			]
		}}, "default": []}
	]
}`

// TestF6_DecodeManifestAndEnumerateSegmentFiles_FooterBundles verifies the raw
// manifest bytes path (DecodeManifest + EnumerateSegmentFiles) on Manifest v11:
// - Resolves segment-relative footer bundle paths under <base>/_metadata/;
// - Includes footer bundles in EnumerateSegmentFiles so snapshot restore copies them;
// - Does NOT pollute NativeManifestFiles.ColumnFiles or ColumnGroups[].Files;
// - Preserves external source URIs in ColumnFiles unchanged.
func TestF6_DecodeManifestAndEnumerateSegmentFiles_FooterBundles(t *testing.T) {
	type cgFile struct {
		Path       string            `avro:"path"`
		StartIndex int64             `avro:"start_index"`
		EndIndex   int64             `avro:"end_index"`
		Properties map[string]string `avro:"properties"`
	}
	type bundleInfo struct {
		Path          string `avro:"path"`
		FileSize      int64  `avro:"file_size"`
		MinPath       string `avro:"min_path"`
		MaxPath       string `avro:"max_path"`
		FormatVersion string `avro:"format_version"`
		Encoding      string `avro:"encoding"`
	}
	type colGroup struct {
		Columns       []string     `avro:"columns"`
		Files         []cgFile     `avro:"files"`
		Format        string       `avro:"format"`
		FooterBundles []bundleInfo `avro:"footer_bundles"`
	}
	type deltaLog struct {
		Path       string `avro:"path"`
		Type       int32  `avro:"type"`
		NumEntries int64  `avro:"num_entries"`
	}
	type statRec struct {
		Paths    []string          `avro:"paths"`
		Metadata map[string]string `avro:"metadata"`
	}
	type idxRec struct {
		ColumnName string            `avro:"column_name"`
		IndexType  string            `avro:"index_type"`
		Path       string            `avro:"path"`
		Properties map[string]string `avro:"properties"`
	}
	type lobRec struct {
		Path          string            `avro:"path"`
		FieldID       int64             `avro:"field_id"`
		TotalRows     int64             `avro:"total_rows"`
		ValidRows     int64             `avro:"valid_rows"`
		FileSizeBytes int64             `avro:"file_size_bytes"`
		TotalBytes    int64             `avro:"total_bytes"`
		Properties    map[string]string `avro:"properties"`
	}
	type manifestV11 struct {
		ColumnGroups []colGroup         `avro:"column_groups"`
		DeltaLogs    []deltaLog         `avro:"delta_logs"`
		Stats        map[string]statRec `avro:"stats"`
		Indexes      []idxRec           `avro:"indexes"`
		LobFiles     []lobRec           `avro:"lob_files"`
	}

	var buf bytes.Buffer
	enc, err := ocf.NewEncoder(manifestV11AvroSchema, &buf)
	require.NoError(t, err)
	require.NoError(t, enc.Encode(manifestV11{
		ColumnGroups: []colGroup{{
			Columns: []string{"id", "text"},
			Format:  "parquet",
			Files: []cgFile{
				{Path: "s3://lake/table/part-0.parquet", StartIndex: 0, EndIndex: 100},
				{Path: "s3://lake/table/part-1.parquet", StartIndex: 0, EndIndex: 200},
			},
			FooterBundles: []bundleInfo{
				{
					Path:          "footers-shard-0.vortex",
					FileSize:      512,
					MinPath:       "s3://lake/table/part-0.parquet",
					MaxPath:       "s3://lake/table/part-0.parquet",
					FormatVersion: "1",
					Encoding:      "raw_tail_v1",
				},
				{
					Path:          "footers-shard-1.vortex",
					FileSize:      768,
					MinPath:       "s3://lake/table/part-1.parquet",
					MaxPath:       "s3://lake/table/part-1.parquet",
					FormatVersion: "1",
					Encoding:      "raw_tail_v1",
				},
			},
		}},
		DeltaLogs: []deltaLog{},
		Stats:     map[string]statRec{},
		Indexes:   []idxRec{},
		LobFiles:  []lobRec{},
	}))
	require.NoError(t, enc.Flush())

	const base = "root/insert_log/100/10/1"
	decoded, err := DecodeManifest(buf.Bytes(), base)
	require.NoError(t, err)
	decoded.ManifestFile = base + "/_metadata/manifest-1.avro"

	// ColumnFiles must ONLY contain the 2 data files, never the footer bundles.
	require.Equal(t, []string{
		"s3://lake/table/part-0.parquet",
		"s3://lake/table/part-1.parquet",
	}, decoded.ColumnFiles, "footer bundles must not pollute NativeManifestFiles.ColumnFiles")
	require.Len(t, decoded.ColumnGroups, 1)
	require.Equal(t, decoded.ColumnFiles, decoded.ColumnGroups[0].Files,
		"footer bundles must not pollute NativeColumnGroupInfo.Files")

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

	var enumeratedPaths []string
	for _, ref := range inv.Files {
		enumeratedPaths = append(enumeratedPaths, ref.Path)
	}
	require.Contains(t, enumeratedPaths, base+"/_metadata/footers-shard-0.vortex",
		"EnumerateSegmentFiles must include resolved footer bundle shard 0")
	require.Contains(t, enumeratedPaths, base+"/_metadata/footers-shard-1.vortex",
		"EnumerateSegmentFiles must include resolved footer bundle shard 1")
	require.Contains(t, enumeratedPaths, base+"/_metadata/manifest-1.avro")
	require.Contains(t, enumeratedPaths, "s3://lake/table/part-0.parquet")
	require.Contains(t, enumeratedPaths, "s3://lake/table/part-1.parquet")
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

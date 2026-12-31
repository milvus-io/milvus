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

	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/snapshotio/format"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const manifestV11AvroSchema = `{"type":"record","name":"Manifest","namespace":"milvus_storage","fields":[` +
	`{"name":"column_groups","type":{"type":"array","items":{"type":"record","name":"ColumnGroup","fields":[` +
	`{"name":"columns","type":{"type":"array","items":"string"}},` +
	`{"name":"files","type":{"type":"array","items":{"type":"record","name":"ColumnGroupFile","fields":[` +
	`{"name":"path","type":"string"},{"name":"start_index","type":"long","default":0},{"name":"end_index","type":"long","default":0},` +
	`{"name":"properties","type":{"type":"map","values":"string"},"default":{}}]}}},` +
	`{"name":"format","type":"string"},` +
	`{"name":"footer_bundles","type":{"type":"array","items":{"type":"record","name":"FooterBundleInfo","fields":[` +
	`{"name":"path","type":"string"},{"name":"file_size","type":"long","default":0},` +
	`{"name":"min_path","type":"string","default":""},{"name":"max_path","type":"string","default":""},` +
	`{"name":"format_version","type":"string","default":""},{"name":"encoding","type":"string","default":""}]}},"default":[]}]}}},` +
	`{"name":"delta_logs","type":{"type":"array","items":{"type":"record","name":"DeltaLog","fields":[{"name":"path","type":"string"},{"name":"type","type":"int"},{"name":"num_entries","type":"long"}]}}},` +
	`{"name":"stats","type":{"type":"map","values":{"type":"record","name":"Statistics","fields":[{"name":"paths","type":{"type":"array","items":"string"}},{"name":"metadata","type":{"type":"map","values":"string"},"default":{}}]}}},` +
	`{"name":"indexes","type":{"type":"array","items":{"type":"record","name":"Index","fields":[{"name":"column_name","type":"string"},{"name":"index_type","type":"string"},{"name":"path","type":"string"},{"name":"properties","type":{"type":"map","values":"string"},"default":{}}]}},"default":[]},` +
	`{"name":"lob_files","type":{"type":"array","items":{"type":"record","name":"LobFileInfo","fields":[{"name":"path","type":"string"},{"name":"field_id","type":"long"},{"name":"total_rows","type":"long"},{"name":"valid_rows","type":"long"},{"name":"file_size_bytes","type":"long"},{"name":"total_bytes","type":"long","default":0},{"name":"properties","type":{"type":"map","values":"string"},"default":{}}]}},"default":[]}]}`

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
	files := make([]cgFile, len(dataPaths))
	for i, p := range dataPaths {
		files[i] = cgFile{Path: p, EndIndex: 100}
	}
	var buf bytes.Buffer
	enc, err := ocf.NewEncoder(manifestV11AvroSchema, &buf)
	require.NoError(t, err)
	require.NoError(t, enc.Encode(struct {
		ColumnGroups []colGroup          `avro:"column_groups"`
		DeltaLogs    []struct{}          `avro:"delta_logs"`
		Stats        map[string]struct{} `avro:"stats"`
		Indexes      []struct{}          `avro:"indexes"`
		LobFiles     []struct{}          `avro:"lob_files"`
	}{
		ColumnGroups: []colGroup{{Columns: []string{"id", "text"}, Format: "parquet", Files: files, FooterBundles: bundles}},
		DeltaLogs:    []struct{}{}, Stats: map[string]struct{}{}, Indexes: []struct{}{}, LobFiles: []struct{}{},
	}))
	require.NoError(t, enc.Flush())
	return buf.Bytes()
}

func TestDecodeManifestAndEnumerateFooterBundles(t *testing.T) {
	const base = "root/insert_log/100/10/1"
	raw := encodeTestManifestV11(t,
		[]string{"s3://lake/table/part-0.parquet", "s3://lake/table/part-1.parquet"},
		[]testBundleDesc{
			{Path: "footers-shard-0.vortex", FileSize: 512, MinPath: "s3://lake/table/part-0.parquet", MaxPath: "s3://lake/table/part-1.parquet", FormatVersion: "1", Encoding: "raw_tail_v1"},
			{Path: "footers-empty.vortex", FileSize: 0, MinPath: "a", MaxPath: "b"},
			{Path: "footers-inverted.vortex", FileSize: 128, MinPath: "z", MaxPath: "a"},
		},
	)
	decoded, err := DecodeManifest(raw, base)
	require.NoError(t, err)
	decoded.ManifestFile = base + "/_metadata/manifest-1.avro"
	require.Equal(t, []string{"s3://lake/table/part-0.parquet", "s3://lake/table/part-1.parquet"}, decoded.ColumnFiles)
	require.Equal(t, []string{base + "/_metadata/footers-shard-0.vortex"}, decoded.FooterBundleFiles)

	inv, err := EnumerateSegmentFiles(context.Background(), &datapb.SegmentDescription{
		SegmentId: 1, StorageVersion: storageV3, NumOfRows: 100, ManifestPath: `{"ver":1,"base_path":"` + base + `"}`,
	}, func(context.Context, string) (*format.NativeManifestFiles, error) { return decoded, nil })
	require.NoError(t, err)
	got := make(map[string]SnapshotFileType, len(inv.Files))
	for _, ref := range inv.Files {
		got[ref.Path] = ref.Type
	}
	require.Equal(t, map[string]SnapshotFileType{
		base + "/_metadata/manifest-1.avro":        SnapshotFileTypeStorageV3ManifestFile,
		base + "/_metadata/footers-shard-0.vortex": SnapshotFileTypeStorageV3ManifestObject,
		"s3://lake/table/part-0.parquet":           SnapshotFileTypeStorageV3ManifestObject,
		"s3://lake/table/part-1.parquet":           SnapshotFileTypeStorageV3ManifestObject,
	}, got)
}

func TestDecodeManifestRejectsInvalidFooterBundles(t *testing.T) {
	const base = "root/insert_log/100/10/1"
	const dataURI = "s3://lake/table/part-0.parquet"
	for _, tc := range []struct{ name, path string }{
		{"cross_segment", "../../../../999/10/99/_metadata/footers-foreign.vortex"},
		{"nested_dir", "sub/footers-nested.vortex"},
		{"absolute_path", "/" + base + "/_metadata/footers-owned.vortex"},
		{"foreign_uri", "s3://other-bucket/footers-foreign.vortex"},
		{"non_bundle", "manifest-2.avro"},
		{"empty_id", "footers-.vortex"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw := encodeTestManifestV11(t, []string{dataURI}, []testBundleDesc{{
				Path: tc.path, FileSize: 256, MinPath: dataURI, MaxPath: dataURI, FormatVersion: "1", Encoding: "raw_tail_v1",
			}})
			_, err := DecodeManifest(raw, base)
			require.ErrorIs(t, err, merr.ErrDataIntegrity)
		})
	}
}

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

package inspector

import (
	"bytes"
	"strings"
	"testing"

	"github.com/iskorotkov/avro/v2/ocf"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
)

func TestManifestLocatorV3RejectsAmbiguousRevision(t *testing.T) {
	for _, input := range []string{
		`{}`, `null`, `{"base_path":"root/segment"}`,
		`{"base_path":"root/segment","ver":0}`,
		`{"base_path":"root/segment","ver":-1}`,
		`{"base_path":"root/segment","ver":2} {}`,
	} {
		t.Run(input, func(t *testing.T) {
			_, err := ParseManifestLocatorV3(input)
			require.Error(t, err)
		})
	}
	locator, err := ParseManifestLocatorV3(`{"base_path":"root/segment","ver":7,"future_field":"value"}`)
	require.NoError(t, err)
	require.Equal(t, "root/segment/_metadata/manifest-7.avro", locator.ObjectPath())
}

func TestLocateManifestsV3PreservesEverySegment(t *testing.T) {
	segments := []*datapb.SegmentInfo{
		{ID: 11, CollectionID: 7, NumOfRows: 4, StorageVersion: 3, ManifestPath: `{"base_path":"root/11","ver":3}`},
		{ID: 12, CollectionID: 7, NumOfRows: 4, StorageVersion: 3, ManifestPath: `{"base_path":"root/12","ver":9}`},
	}
	references, err := LocateManifestsV3(segments, 7)
	require.NoError(t, err)
	require.Len(t, references, 2)
	require.Equal(t, "root/11/_metadata/manifest-3.avro", references[0].Locator.ObjectPath())
	require.Equal(t, "root/12/_metadata/manifest-9.avro", references[1].Locator.ObjectPath())
	for _, input := range [][]*datapb.SegmentInfo{
		nil,
		{nil},
		{segments[0], segments[0]},
		{{ID: 11, CollectionID: 8, NumOfRows: 4, StorageVersion: 3, ManifestPath: segments[0].ManifestPath}},
		{{ID: 11, CollectionID: 7, NumOfRows: 4, StorageVersion: 2, ManifestPath: segments[0].ManifestPath}},
		{{ID: 11, CollectionID: 7, StorageVersion: 3, ManifestPath: segments[0].ManifestPath}},
	} {
		_, err := LocateManifestsV3(input, 7)
		require.Error(t, err)
	}
}

const manifestV3TestSchema = `{"type":"record","name":"Manifest","fields":[
 {"name":"column_groups","type":{"type":"array","items":{"type":"record","name":"ColumnGroup","fields":[
 {"name":"columns","type":{"type":"array","items":"string"}},
 {"name":"format","type":"string"},
 {"name":"files","type":{"type":"array","items":{"type":"record","name":"File","fields":[
 {"name":"path","type":"string"},{"name":"start_index","type":"long"},{"name":"end_index","type":"long"},
 {"name":"properties","type":{"type":"map","values":"string"}}]}}}]}}},
 {"name":"stats","type":{"type":"map","values":{"type":"record","name":"Statistics","fields":[
 {"name":"paths","type":{"type":"array","items":"string"}},{"name":"metadata","type":{"type":"map","values":"string"}}]}}},
 {"name":"lob_files","type":{"type":"array","items":{"type":"record","name":"LobFileInfo","fields":[
 {"name":"path","type":"string"},{"name":"field_id","type":"long"},
 {"name":"total_rows","type":"long"},{"name":"valid_rows","type":"long"},{"name":"file_size_bytes","type":"long"}]}}}
 ]}`

func manifestV3Fixture() map[string]any {
	return map[string]any{
		"column_groups": []any{
			map[string]any{"columns": []string{"0", "1", "100"}, "format": "parquet", "files": []any{
				map[string]any{"path": "a.parquet", "start_index": int64(0), "end_index": int64(2), "properties": map[string]string{"file_size": "1024", "footer_size": "512"}},
				map[string]any{"path": "b.parquet", "start_index": int64(2), "end_index": int64(4), "properties": map[string]string{}},
			}},
			map[string]any{"columns": []string{"101"}, "format": "parquet", "files": []any{
				map[string]any{"path": "c.parquet", "start_index": int64(0), "end_index": int64(2), "properties": map[string]string{}},
				map[string]any{"path": "d.parquet", "start_index": int64(2), "end_index": int64(4), "properties": map[string]string{}},
			}},
		},
		"stats":     map[string]any{"bloom_filter.100": map[string]any{"paths": []string{"_stats/bloom_filter.100/7"}, "metadata": map[string]string{}}},
		"lob_files": []any{},
	}
}

func encodeManifestV3(t *testing.T, schema string, records ...map[string]any) []byte {
	t.Helper()
	var output bytes.Buffer
	encoder, err := ocf.NewEncoder(schema, &output)
	require.NoError(t, err)
	for _, record := range records {
		require.NoError(t, encoder.Encode(record))
	}
	require.NoError(t, encoder.Close())
	return output.Bytes()
}

func TestManifestV3PreservesEveryColumnGroupAndFile(t *testing.T) {
	objects, err := ParseParquetObjectsV3(encodeManifestV3(t, manifestV3TestSchema, manifestV3Fixture()), "root/11")
	require.NoError(t, err)
	require.Equal(t, []ColumnGroupObjectV3{
		{Path: "root/11/_data/a.parquet", Columns: []string{"0", "1", "100"}, Start: 0, End: 2, Rows: 2},
		{Path: "root/11/_data/b.parquet", Columns: []string{"0", "1", "100"}, Start: 2, End: 4, Rows: 2},
		{Path: "root/11/_data/c.parquet", Columns: []string{"101"}, Start: 0, End: 2, Rows: 2},
		{Path: "root/11/_data/d.parquet", Columns: []string{"101"}, Start: 2, End: 4, Rows: 2},
	}, objects)
}

func TestManifestV3EnumeratesAllObjectsAcrossSegments(t *testing.T) {
	segments := []*datapb.SegmentInfo{
		{ID: 11, CollectionID: 7, NumOfRows: 4, StorageVersion: 3, ManifestPath: `{"base_path":"root/11","ver":3}`},
		{ID: 12, CollectionID: 7, NumOfRows: 4, StorageVersion: 3, ManifestPath: `{"base_path":"root/12","ver":9}`},
	}
	references, err := LocateManifestsV3(segments, 7)
	require.NoError(t, err)
	var paths []string
	for _, reference := range references {
		objects, err := ParseParquetObjectsV3(encodeManifestV3(t, manifestV3TestSchema, manifestV3Fixture()), reference.Locator.BasePath)
		require.NoError(t, err)
		for _, object := range objects {
			paths = append(paths, object.Path)
			require.EqualValues(t, 2, object.Rows)
		}
	}
	require.Equal(t, []string{
		"root/11/_data/a.parquet", "root/11/_data/b.parquet", "root/11/_data/c.parquet", "root/11/_data/d.parquet",
		"root/12/_data/a.parquet", "root/12/_data/b.parquet", "root/12/_data/c.parquet", "root/12/_data/d.parquet",
	}, paths)
}

func TestManifestV3IgnoresUnrelatedMetadata(t *testing.T) {
	expected, err := ParseParquetObjectsV3(encodeManifestV3(t, manifestV3TestSchema, manifestV3Fixture()), "root/11")
	require.NoError(t, err)
	record := manifestV3Fixture()
	// New keys in declared metadata containers are unrelated to the raw
	// inventory. The same extension at record level must be classified.
	record["delta_logs"] = []any{map[string]any{"path": "_delta/1"}}
	record["indexes"] = []any{map[string]any{"path": "_index/1"}}
	record["column_groups"].([]any)[0].(map[string]any)["files"].([]any)[0].(map[string]any)["properties"] = map[string]string{"file_size": "2048", "footer_size": "256"}
	record["stats"] = map[string]any{"future_stats": map[string]any{"paths": []string{"_stats/1"}, "metadata": map[string]string{"future_property": "value"}}}
	schema := strings.Replace(manifestV3TestSchema, `"fields":[`, `"fields":[
		{"name":"delta_logs","type":{"type":"array","items":{"type":"record","name":"DeltaLog","fields":[{"name":"path","type":"string"}]}}},
		{"name":"indexes","type":{"type":"array","items":{"type":"record","name":"Index","fields":[{"name":"path","type":"string"}]}}},`, 1)
	var output bytes.Buffer
	encoder, err := ocf.NewEncoder(schema, &output, ocf.WithMetadata(map[string][]byte{"future_metadata": []byte("value"), "future_field": []byte("future value")}))
	require.NoError(t, err)
	require.NoError(t, encoder.Encode(record))
	require.NoError(t, encoder.Close())
	objects, err := ParseParquetObjectsV3(output.Bytes(), "root/11")
	require.NoError(t, err)
	require.Equal(t, expected, objects)
}

func TestManifestV3RejectsUnknownData(t *testing.T) {
	for _, tc := range []struct {
		level, name, schema string
		value               any
	}{
		// Avro accepts these names alongside the canonical lower-case fields.
		{"Manifest", "Stats", `"string"`, "uninspected"},
		{"ColumnGroup", "Format", `"string"`, "uninspected"},
		{"ColumnGroup", "Footer_Bundles", `{"type":"array","items":"string"}`, []string{}},
		{"File", "Path", `"string"`, "other.parquet"},
		{"Manifest", "future_field", `"string"`, "future value"},
		{"File", "inline_value", `"string"`, "sensitive"},
		{"Manifest", "external_blob_ref", `"string"`, "opaqueRef"},
		{"ColumnGroup", "extension_id", `"long"`, int64(31)},
		{"Manifest", "sidecars", `{"type":"array","items":"string"}`, []string{"other.parquet"}},
		{"ColumnGroup", "auxiliary", `{"type":"map","values":"string"}`, map[string]string{"path": "other.bin"}},
		{"File", "contents", `"bytes"`, []byte("inline data")},
		{"File", "overflow_path", `"string"`, "opaqueRef"},
		{"ColumnGroup", "extension", `"string"`, "_data/other.parquet"},
		{"Manifest", "inline_payload", `"string"`, "uninspected"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			record := manifestV3Fixture()
			anchor := `"name":"` + tc.level + `","fields":[`
			schema := strings.Replace(manifestV3TestSchema, anchor, anchor+`{"name":"`+tc.name+`","type":`+tc.schema+`},`, 1)
			require.NotEqual(t, manifestV3TestSchema, schema)
			nodes := []any{record}
			if tc.level != "Manifest" {
				nodes = record["column_groups"].([]any)
			}
			for _, node := range nodes {
				group := node.(map[string]any)
				if tc.level == "File" {
					for _, file := range group["files"].([]any) {
						file.(map[string]any)[tc.name] = tc.value
					}
				} else {
					group[tc.name] = tc.value
				}
			}
			objects, err := ParseParquetObjectsV3(encodeManifestV3(t, schema, record), "root/11")
			require.ErrorContains(t, err, tc.name)
			require.Empty(t, objects)
		})
	}
}

func TestManifestV3RejectsUnclassifiedFileProperties(t *testing.T) {
	for name, value := range map[string]string{
		"overflow_path":                     "_data/other.parquet",
		"milvus_table.source_manifest_path": "opaqueRef",
		"File_Size":                         "17",
		"future_property":                   "value",
	} {
		t.Run(name, func(t *testing.T) {
			record := manifestV3Fixture()
			group := record["column_groups"].([]any)[1].(map[string]any)
			file := group["files"].([]any)[1].(map[string]any)
			file["properties"].(map[string]string)[name] = value
			raw := encodeManifestV3(t, manifestV3TestSchema, record)
			objects, err := ParseParquetObjectsV3(raw, "root/11")
			require.ErrorContains(t, err, name)
			require.Empty(t, objects)
		})
	}
}

func TestManifestV3ChecksColumnSizes(t *testing.T) {
	record := manifestV3Fixture()
	group := record["column_groups"].([]any)[0].(map[string]any)
	props := group["files"].([]any)[0].(map[string]any)["properties"].(map[string]string)
	const key = "column_uncompressed_sizes"
	props[key] = `{"0":0,"1":8,"100":1024}`
	objects, err := ParseParquetObjectsV3(encodeManifestV3(t, manifestV3TestSchema, record), "root/11")
	require.NoError(t, err)
	require.Len(t, objects, 4)
	for _, value := range []string{
		"other.parquet", `{"0":0,"1":8,"100":"other.parquet"}`,
		`{"0":0,"1":8,"other.parquet":1024}`, `{"0":0,"1":8,"100":null}`,
	} {
		props[key] = value
		objects, err := ParseParquetObjectsV3(encodeManifestV3(t, manifestV3TestSchema, record), "root/11")
		require.ErrorContains(t, err, key)
		require.Empty(t, objects)
	}
}

func TestManifestV3RejectsNonParquetColumnGroups(t *testing.T) {
	for _, format := range []string{"", "vortex", "future-format"} {
		t.Run(format, func(t *testing.T) {
			record := manifestV3Fixture()
			// A later group must not be silently omitted from the Parquet inventory.
			record["column_groups"].([]any)[1].(map[string]any)["format"] = format
			objects, err := ParseParquetObjectsV3(encodeManifestV3(t, manifestV3TestSchema, record), "root/11")
			require.ErrorContains(t, err, "expected parquet column group")
			require.Nil(t, objects, "format mismatch must not yield a partial inventory")
		})
	}
}

func TestManifestV3RejectsLOBObjects(t *testing.T) {
	record := manifestV3Fixture()
	record["lob_files"] = []any{map[string]any{
		"path": "_lob/7", "field_id": int64(101), "total_rows": int64(4),
		"valid_rows": int64(4), "file_size_bytes": int64(1024),
	}}
	objects, err := ParseParquetObjectsV3(encodeManifestV3(t, manifestV3TestSchema, record), "root/11")
	require.ErrorContains(t, err, "unexpected LOB objects in non-TEXT manifest")
	require.Nil(t, objects, "LOB data must not be silently omitted from the inventory")
}

func TestManifestV3AcceptsSummaryAndEmptyVOEGroup(t *testing.T) {
	const v10Extra = `{"name":"voe_group","type":{"type":"array","items":{"type":"record","name":"VoeGroup","fields":[{"name":"group_id","type":"long"}]}}},` +
		`{"name":"summary","type":{"type":"record","name":"ManifestSummary","fields":[` +
		`{"name":"file_size","type":"long"},{"name":"memory_size","type":"long"},` +
		`{"name":"file_size_missing_mask","type":"int"},{"name":"memory_size_missing_mask","type":"int"}]}},`
	anchor := `"name":"Manifest","fields":[`
	schema := strings.Replace(manifestV3TestSchema, anchor, anchor+v10Extra, 1)
	record := manifestV3Fixture()
	record["voe_group"] = []any{}
	record["summary"] = map[string]any{
		"file_size":                int64(1024),
		"memory_size":              int64(2048),
		"file_size_missing_mask":   int32(0),
		"memory_size_missing_mask": int32(0),
	}
	objects, err := ParseParquetObjectsV3(encodeManifestV3(t, schema, record), "root/11")
	require.NoError(t, err)
	require.Len(t, objects, 4)

	record["voe_group"] = []any{map[string]any{"group_id": int64(1)}}
	objects, err = ParseParquetObjectsV3(encodeManifestV3(t, schema, record), "root/11")
	require.ErrorContains(t, err, "unexpected VOE objects in manifest")
	require.Nil(t, objects)
}

func TestManifestV3FooterBundles(t *testing.T) {
	const anchor = `"name":"ColumnGroup","fields":[`
	const bundles = `{"name":"footer_bundles","type":{"type":"array","items":{
		"type":"record","name":"FooterBundleInfo","fields":[
		{"name":"path","type":"string"},{"name":"file_size","type":"long","default":0},
		{"name":"min_path","type":"string","default":""},{"name":"max_path","type":"string","default":""},
		{"name":"format_version","type":"string","default":""},{"name":"encoding","type":"string","default":""}
	]}}, "default":[]},`
	schema := strings.Replace(manifestV3TestSchema, anchor, anchor+bundles, 1)
	record := manifestV3Fixture()
	expected, err := ParseParquetObjectsV3(encodeManifestV3(t, manifestV3TestSchema, record), "root/11")
	require.NoError(t, err)
	groups := record["column_groups"].([]any)
	for _, group := range groups {
		group.(map[string]any)["footer_bundles"] = []any{}
	}
	objects, err := ParseParquetObjectsV3(encodeManifestV3(t, schema, record), "root/11")
	require.NoError(t, err)
	require.Equal(t, expected, objects)

	groups[1].(map[string]any)["footer_bundles"] = []any{map[string]any{
		"path": "footers-test.vortex", "file_size": int64(128),
		"min_path": "c.parquet", "max_path": "d.parquet", "format_version": "1", "encoding": "raw_tail_v1",
	}}
	objects, err = ParseParquetObjectsV3(encodeManifestV3(t, schema, record), "root/11")
	require.ErrorContains(t, err, "unexpected footer_bundles")
	require.Nil(t, objects)

	schema = strings.Replace(manifestV3TestSchema, anchor, anchor+`{"name":"footer_bundles","type":"null"},`, 1)
	for _, group := range groups {
		group.(map[string]any)["footer_bundles"] = nil
	}
	objects, err = ParseParquetObjectsV3(encodeManifestV3(t, schema, record), "root/11")
	require.ErrorContains(t, err, "unexpected footer_bundles")
	require.Nil(t, objects)
}

func TestManifestV3RejectsIncompleteAndMalformedObjects(t *testing.T) {
	for _, test := range []struct {
		name   string
		mutate func(map[string]any)
	}{
		{"empty groups", func(r map[string]any) { r["column_groups"] = []any{} }},
		{"empty files", func(r map[string]any) { r["column_groups"].([]any)[0].(map[string]any)["files"] = []any{} }},
		{"invalid columns", func(r map[string]any) {
			r["column_groups"].([]any)[0].(map[string]any)["columns"] = []string{"user-value"}
		}},
		{"negative range", func(r map[string]any) {
			r["column_groups"].([]any)[0].(map[string]any)["files"].([]any)[0].(map[string]any)["start_index"] = int64(-1)
		}},
		{"empty range", func(r map[string]any) {
			r["column_groups"].([]any)[0].(map[string]any)["files"].([]any)[0].(map[string]any)["end_index"] = int64(0)
		}},
		{"duplicate object", func(r map[string]any) {
			r["column_groups"].([]any)[0].(map[string]any)["files"].([]any)[1].(map[string]any)["path"] = "a.parquet"
		}},
		{"duplicate resolved object", func(r map[string]any) {
			r["column_groups"].([]any)[0].(map[string]any)["files"].([]any)[1].(map[string]any)["path"] = "root/11/_data/a.parquet"
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			record := manifestV3Fixture()
			test.mutate(record)
			_, err := ParseParquetObjectsV3(encodeManifestV3(t, manifestV3TestSchema, record), "root/11")
			require.Error(t, err)
		})
	}
	raw := encodeManifestV3(t, manifestV3TestSchema, manifestV3Fixture())
	_, err := ParseParquetObjectsV3(raw[:len(raw)-4], "root/11")
	require.Error(t, err)
	_, err = ParseParquetObjectsV3(encodeManifestV3(t, manifestV3TestSchema, manifestV3Fixture(), manifestV3Fixture()), "root/11")
	require.ErrorContains(t, err, "multiple records")
}

func TestManifestLocatorV3RejectsMalformedJSON(t *testing.T) {
	for _, input := range []string{
		`{"base_path":7,"ver":1}`,
		`{"base_path":"root/11","ver":"1"}`,
		`{"base_path":"root/11","ver":1,]}`,
		`{"base_path":"root/11","ver":1`,
	} {
		t.Run(input, func(t *testing.T) {
			_, err := ParseManifestLocatorV3(input)
			require.Error(t, err)
		})
	}
}

func TestLocateManifestsV3RejectsInvalidOrSharedLocator(t *testing.T) {
	for _, locator := range []string{`{}`, `{"base_path":"root/11","ver":3}`} {
		segments := []*datapb.SegmentInfo{
			{ID: 11, CollectionID: 7, NumOfRows: 4, StorageVersion: 3, ManifestPath: `{"base_path":"root/11","ver":3}`},
			{ID: 12, CollectionID: 7, NumOfRows: 4, StorageVersion: 3, ManifestPath: locator},
		}
		references, err := LocateManifestsV3(segments, 7)
		require.Error(t, err)
		require.Nil(t, references, "invalid segment metadata must not yield a partial object inventory")
	}
}

func TestManifestV3RejectsInvalidContainer(t *testing.T) {
	t.Run("invalid base path", func(t *testing.T) {
		raw := encodeManifestV3(t, manifestV3TestSchema, manifestV3Fixture())
		_, err := ParseParquetObjectsV3(raw, "")
		require.ErrorContains(t, err, "invalid manifest base path")
	})
	t.Run("invalid OCF header", func(t *testing.T) {
		_, err := ParseParquetObjectsV3([]byte("not an Avro container"), "root/11")
		require.Error(t, err)
	})
	t.Run("no records", func(t *testing.T) {
		_, err := ParseParquetObjectsV3(encodeManifestV3(t, manifestV3TestSchema), "root/11")
		require.ErrorContains(t, err, "no record")
	})
}

func TestManifestV3VortexAndLOBInventory(t *testing.T) {
	record := manifestV3Fixture()
	for _, group := range record["column_groups"].([]any) {
		group.(map[string]any)["format"] = "vortex"
	}
	lob := func(name string) map[string]any {
		return map[string]any{
			"path": name, "field_id": int64(101), "total_rows": int64(1),
			"valid_rows": int64(1), "file_size_bytes": int64(1024),
		}
	}
	read := func(names ...string) (*RawObjectsV3, error) {
		files := []any{}
		for _, name := range names {
			files = append(files, lob(name))
		}
		record["lob_files"] = files
		return ParseRawObjectsV3(encodeManifestV3(t, manifestV3TestSchema, record), "root/partition/11", "vortex", 101)
	}
	objects, err := read()
	require.NoError(t, err)
	require.Empty(t, objects.LOBs, "inline-only TEXT")
	objects, err = read("101/_data/a.vx", "101/_data/b.vx")
	require.NoError(t, err)
	require.Len(t, objects.Groups, 4)
	require.Len(t, objects.LOBs, 2)
	require.Equal(t, "root/partition/lobs/101/_data/a.vx", objects.LOBs[0].Path)
	require.Equal(t, "root/partition/lobs/101/_data/b.vx", objects.LOBs[1].Path)
	for _, bad := range []string{"101/_data/a.vx", "102/_data/b.vx", "../11/_data/c.vx", "101/_data/../_data/b.vx", ""} {
		objects, err := read("101/_data/a.vx", bad)
		require.Error(t, err)
		require.Nil(t, objects)
	}
	for _, tc := range []struct {
		key   string
		value int64
	}{
		{"field_id", 102}, {"total_rows", 0}, {"valid_rows", 2}, {"file_size_bytes", 0},
	} {
		bad := lob("101/_data/a.vx")
		bad[tc.key] = tc.value
		record["lob_files"] = []any{bad}
		objects, err = ParseRawObjectsV3(encodeManifestV3(t, manifestV3TestSchema, record), "root/partition/11", "vortex", 101)
		require.ErrorContains(t, err, "invalid LOB", tc.key)
		require.Nil(t, objects)
	}
	record["column_groups"].([]any)[1].(map[string]any)["format"] = "parquet"
	objects, err = read()
	require.ErrorContains(t, err, "expected vortex column group")
	require.Nil(t, objects)
}

func TestManifestV3LOBProperties(t *testing.T) {
	schema := strings.Replace(manifestV3TestSchema, `"name":"LobFileInfo","fields":[`, `"name":"LobFileInfo","fields":[
        {"name":"total_bytes","type":"long"},{"name":"properties","type":{"type":"map","values":"string"}},`, 1)
	record := manifestV3Fixture()
	props := map[string]string{}
	record["lob_files"] = []any{map[string]any{
		"path": "101/_data/a.vx", "field_id": int64(101), "total_rows": int64(2),
		"valid_rows": int64(2), "file_size_bytes": int64(512), "total_bytes": int64(1024), "properties": props,
	}}
	read := func() (*RawObjectsV3, error) {
		return ParseRawObjectsV3(encodeManifestV3(t, schema, record), "root/partition/11", "parquet", 101)
	}
	objects, err := read()
	require.NoError(t, err)
	require.Len(t, objects.LOBs, 1)
	require.EqualValues(t, 1024, objects.LOBs[0].TotalBytes)
	props["redirect"] = "other.vx"
	_, err = read()
	require.ErrorContains(t, err, "redirect")
}

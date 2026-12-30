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

//go:build dynamic

package packed

import (
	"context"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/semaphore"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storagecommon"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/externalspec"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func testSampleSchema(source, spec string) *schemapb.CollectionSchema {
	return &schemapb.CollectionSchema{
		Name:           "footer_bundle_ext_test",
		ExternalSource: source,
		ExternalSpec:   spec,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true, ExternalField: "id"},
			{FieldID: 101, Name: "text", DataType: schemapb.DataType_VarChar, ExternalField: "text"},
			{FieldID: 102, Name: "val", DataType: schemapb.DataType_Float, ExternalField: "val"},
		},
	}
}

// TestF1_MilvusStorageVersionPinAndExploreABI verifies:
//   - milvus-storage CMake pin is upgraded to exact commit 7eb4f9af15e2eff92127a296e13f9a042d1e9153;
//   - ExploreFilesReturnManifestPath works through the #955 Explore ABI, preserving
//     lexicographic sort, format extension filtering, row-count probing, and non-Parquet
//     external behavior;
//   - Temporary Explore does NOT build footer bundles even when writeEnabled=true.
func TestF1_MilvusStorageVersionPinAndExploreABI(t *testing.T) {
	_, thisFile, _, ok := runtime.Caller(0)
	require.True(t, ok)
	repoRoot := filepath.Clean(filepath.Join(filepath.Dir(thisFile), "..", "..", ".."))
	cmakePath := filepath.Join(repoRoot, "internal", "core", "thirdparty", "milvus-storage", "CMakeLists.txt")
	cmakeBytes, err := os.ReadFile(cmakePath)
	require.NoError(t, err)

	pinPattern := regexp.MustCompile(`set\(\s*milvus-storage_VERSION\s+([0-9a-fA-F]+)\s*\)`)
	match := pinPattern.FindSubmatch(cmakeBytes)
	require.Len(t, match, 2, "milvus-storage_VERSION declaration not found in %s", cmakePath)
	require.Equal(t, "7eb4f9af15e2eff92127a296e13f9a042d1e9153", string(match[1]),
		"milvus-storage must be pinned to 7eb4f9af15e2eff92127a296e13f9a042d1e9153")

	setFooterBundleConfig(t, true, true)

	root := t.TempDir()
	exploreDir := filepath.Join(root, "source_parquet")
	baseDir := filepath.Join(root, "__explore_temp__", "job_1")
	require.NoError(t, os.MkdirAll(exploreDir, 0o755))
	require.NoError(t, os.MkdirAll(baseDir, 0o755))

	// Write unsorted parquet files plus stray non-parquet artifacts.
	writeTestParquetFile(t, filepath.Join(exploreDir, "z_part.parquet"), []testParquetRow{
		{ID: 30, Text: "z0", Val: 3.0},
	})
	writeTestParquetFile(t, filepath.Join(exploreDir, "a_part.parquet"), []testParquetRow{
		{ID: 10, Text: "a0", Val: 1.0},
		{ID: 11, Text: "a1", Val: 1.5},
	})
	writeTestParquetFile(t, filepath.Join(exploreDir, "m_part.parquet"), []testParquetRow{
		{ID: 20, Text: "m0", Val: 2.0},
		{ID: 21, Text: "m1", Val: 2.5},
		{ID: 22, Text: "m2", Val: 2.75},
	})
	require.NoError(t, os.WriteFile(filepath.Join(exploreDir, "_SUCCESS"), []byte("ok"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(exploreDir, "README.txt"), []byte("ignore"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(exploreDir, ".a_part.parquet.crc"), []byte("crc"), 0o600))

	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: root, BucketName: root}
	fileInfos, manifestPath, err := ExploreFilesReturnManifestPath(
		[]string{"id", "text", "val"},
		externalspec.FormatParquet,
		baseDir,
		exploreDir,
		cfg,
		ExternalSpecContext{},
	)
	require.NoError(t, err)
	require.NotEmpty(t, manifestPath)

	wantPaths := []string{
		filepath.Join(exploreDir, "a_part.parquet"),
		filepath.Join(exploreDir, "m_part.parquet"),
		filepath.Join(exploreDir, "z_part.parquet"),
	}
	gotPaths := make([]string, len(fileInfos))
	for i, fi := range fileInfos {
		gotPaths[i] = fi.FilePath
	}
	require.Equal(t, wantPaths, gotPaths, "Explore must sort lexicographically and filter to .parquet only")

	// Temporary Explore must NOT build footer bundles even when writeEnabled=true.
	require.Empty(t, listFooterBundleFiles(t, baseDir),
		"temporary Explore directory must not contain footer bundle files")

	// Row-count probing through FetchFragmentsFromExternalSourceWithRange must work.
	fragments, err := FetchFragmentsFromExternalSourceWithRange(
		context.Background(),
		externalspec.FormatParquet,
		[]string{"id", "text", "val"},
		"",
		cfg,
		0, int64(len(wantPaths)),
		manifestPath,
		ExternalFetchOptions{RowLimit: 100},
	)
	require.NoError(t, err)
	require.Len(t, fragments, 3)
	require.Equal(t, []int64{2, 3, 1}, []int64{fragments[0].RowCount, fragments[1].RowCount, fragments[2].RowCount})

	// Explicit snapshot selector (including Delta version 0) stays intact.
	props, err := MakePropertiesFromStorageConfig(cfg, nil)
	require.NoError(t, err)
	defer FreeProperties(props)
	require.NoError(t, injectExternalSpecProperties(props, 77, "s3://lake/delta_tbl", `{"format":"deltalake-table","snapshot_id":0}`))
	require.Equal(t, "0", loonPropertyString(props, "reader.exttable.snapshot_id"))
}

// TestF2_F3_F4_EndToEndBundleBuildReadHitAndFallbacks exercises real HTTP S3
// external Parquet storage (extfs.*) + primary local storage (fs.*) across:
//   - F2: writeEnabled/readEnabled independence across Go sampling and FFI reader;
//   - F3: bundle created only for bare Parquet external segments at
//     <basePath>/_metadata/footers-*.vortex, Manifest v11 references + size hints +
//     exact paths/order/row ranges + Struct bindings + multi-fragment same file;
//     non-Parquet and internal tables do NOT build bundles;
//   - F4: positive bundle hit proven BOTH by 0 HEAD / 0 tail GET on HTTP S3 AND by
//     physically zeroing the Parquet file tail while reading exact rows; kill-switch
//     bypass, missing/corrupt/old-manifest fallback, real data-source error propagation.
func TestF2_F3_F4_EndToEndBundleBuildReadHitAndFallbacks(t *testing.T) {
	setFooterBundleConfig(t, false, true)

	s3Srv := newTestExternalS3Server(t, "ext-lake")
	rowsA := []testParquetRow{
		{ID: 1, Text: "alpha-0", Val: 1.25},
		{ID: 2, Text: "alpha-1", Val: 2.25},
		{ID: 3, Text: "alpha-2", Val: 3.25},
		{ID: 4, Text: "alpha-3", Val: 4.25},
		{ID: 5, Text: "alpha-4", Val: 5.25},
		{ID: 6, Text: "alpha-5", Val: 6.25},
	}
	rowsB := []testParquetRow{
		{ID: 101, Text: "beta-0", Val: 10.5},
		{ID: 102, Text: "beta-1", Val: 11.5},
	}
	rowsC := []testParquetRow{
		{ID: 201, Text: "gamma-0", Val: 20.5},
		{ID: 202, Text: "gamma-1", Val: 21.5},
		{ID: 203, Text: "gamma-2", Val: 22.5},
	}
	bytesA := writeTestParquetBytes(t, rowsA)
	bytesB := writeTestParquetBytes(t, rowsB)
	bytesC := writeTestParquetBytes(t, rowsC)

	keyA := "tbl/part-a.parquet"
	keyB := "tbl/part-b.parquet"
	keyC := "tbl/part-c.parquet"
	s3Srv.Put(keyA, bytesA)
	s3Srv.Put(keyB, bytesB)
	s3Srv.Put(keyC, bytesC)

	uriA := s3Srv.ObjectURI(keyA)
	uriB := s3Srv.ObjectURI(keyB)
	uriC := s3Srv.ObjectURI(keyC)

	root := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: root, BucketName: root}
	columns := []string{"id", "text", "val"}
	structBindings := map[string]string{"201": "items[a]", "202": "items[b]"}
	extCtx := ExternalSpecContext{
		CollectionID:   1001,
		Source:         s3Srv.SourceURI("tbl"),
		Spec:           s3Srv.ExternalSpec(externalspec.FormatParquet),
		StructBindings: structBindings,
	}
	schema := testSampleSchema(extCtx.Source, extCtx.Spec)

	// Deliberately non-lexicographic order AND two fragments from the same file (uriA).
	fragments := []Fragment{
		{FragmentID: 0, FilePath: uriC, StartRow: 0, EndRow: 3, RowCount: 3},
		{FragmentID: 1, FilePath: uriA, StartRow: 0, EndRow: 3, RowCount: 3},
		{FragmentID: 2, FilePath: uriB, StartRow: 0, EndRow: 2, RowCount: 2},
		{FragmentID: 3, FilePath: uriA, StartRow: 3, EndRow: 6, RowCount: 3},
	}
	wantRows := make([]testParquetRow, 0, 11)
	wantRows = append(wantRows, rowsC...)
	wantRows = append(wantRows, rowsA[0:3]...)
	wantRows = append(wantRows, rowsB...)
	wantRows = append(wantRows, rowsA[3:6]...)

	// 1) F2: writeEnabled=false must produce NO footer bundle (old-style manifest).
	oldBase := filepath.Join(root, "insert_log", "1001", "10", "5001")
	oldManifest, err := CreateSegmentManifestWithBasePathAndExtfs(
		context.Background(), oldBase, externalspec.FormatParquet, columns, fragments, cfg, extCtx,
	)
	require.NoError(t, err)
	require.Empty(t, listFooterBundleFiles(t, oldBase), "writeEnabled=false must not create footer bundle files")
	oldAvro, _ := inspectManifestV11Avro(t, oldManifest)
	require.Len(t, oldAvro.ColumnGroups, 1)
	require.Empty(t, oldAvro.ColumnGroups[0].FooterBundles)

	// Old manifest without footer bundles still reads cleanly with readEnabled=true.
	gotOldRows, err := readAllParquetRowsFromManifest(t, oldManifest, cfg, extCtx)
	require.NoError(t, err)
	require.Equal(t, wantRows, gotOldRows)

	// 2) F2 independence: writeEnabled=true, readEnabled=false MUST STILL build a bundle.
	updateFooterBundleWriteSwitch(t, true)
	updateFooterBundleReadSwitch(t, false)
	bundledBase := filepath.Join(root, "insert_log", "1001", "10", "5002")
	bundledManifest, err := CreateSegmentManifestWithBasePathAndExtfs(
		context.Background(), bundledBase, externalspec.FormatParquet, columns, fragments, cfg, extCtx,
	)
	require.NoError(t, err)

	// 3) F3: verify bundle location, Manifest v11 contents, size hints, exact order/ranges, Struct bindings.
	bundleFiles := listFooterBundleFiles(t, bundledBase)
	require.NotEmpty(t, bundleFiles, "writeEnabled=true must create _metadata/footers-*.vortex under segment basePath")
	avroManifest, _ := inspectManifestV11Avro(t, bundledManifest)
	require.Len(t, avroManifest.ColumnGroups, 1)
	cg := avroManifest.ColumnGroups[0]
	require.Equal(t, externalspec.FormatParquet, cg.Format)
	require.NotEmpty(t, cg.FooterBundles, "Manifest v11 must reference created footer bundle(s)")
	for _, b := range cg.FooterBundles {
		require.Equal(t, "1", b.FormatVersion)
		require.Equal(t, "raw_tail_v1", b.Encoding)
		require.Positive(t, b.FileSize)
		require.NotEmpty(t, b.MinPath)
		require.LessOrEqual(t, b.MinPath, b.MaxPath)
		diskPath := filepath.Join(bundledBase, ManifestDir, filepath.Base(b.Path))
		stat, statErr := os.Stat(diskPath)
		require.NoError(t, statErr, "referenced bundle %q must exist under segment _metadata/", b.Path)
		require.Equal(t, b.FileSize, stat.Size())
	}

	// Verify exact original paths, fragment order, row ranges, and upstream size hints.
	require.Len(t, cg.Files, len(fragments))
	expectedSizes := map[string]int64{
		uriA: int64(len(bytesA)),
		uriB: int64(len(bytesB)),
		uriC: int64(len(bytesC)),
	}
	for i, f := range cg.Files {
		require.Equal(t, fragments[i].FilePath, f.Path, "fragment %d path must stay verbatim", i)
		require.Equal(t, fragments[i].StartRow, f.StartIndex, "fragment %d start_index must stay verbatim", i)
		require.Equal(t, fragments[i].EndRow, f.EndIndex, "fragment %d end_index must stay verbatim", i)
		require.Equal(t, strconv.FormatInt(expectedSizes[f.Path], 10), f.Properties["file_size"],
			"upstream file_size hint must be persisted for fragment %d", i)
		footerSizeHint, convErr := strconv.ParseInt(f.Properties["footer_size"], 10, 64)
		require.NoError(t, convErr, "upstream footer_size hint must be persisted for fragment %d", i)
		require.Positive(t, footerSizeHint)
	}

	// Verify Struct bindings persisted in manifest stats.
	_, missingBindings, err := ManifestMissingColumnsAndStructBindings(
		context.Background(), bundledManifest, cfg, columns, structBindings, true,
	)
	require.NoError(t, err)
	require.False(t, missingBindings, "Struct bindings must be preserved alongside footer bundles")

	// 4) F4 POSITIVE BUNDLE HIT PROOF (BOTH HTTP I/O evidence AND physical tail-scramble oracle!):
	// First verify with intact Parquet files + readEnabled=true: 0 HEAD and 0 tail GET!
	footerStartA, _ := parquetFooterByteRange(t, bytesA)
	footerStartB, _ := parquetFooterByteRange(t, bytesB)
	footerStartC, _ := parquetFooterByteRange(t, bytesC)

	updateFooterBundleReadSwitch(t, true)
	// Also confirm writeEnabled=false does NOT disable reading an existing bundle (F2 independence).
	updateFooterBundleWriteSwitch(t, false)

	s3Srv.ResetRequests()
	gotRows, err := readAllParquetRowsFromManifest(t, bundledManifest, cfg, extCtx)
	require.NoError(t, err)
	require.Equal(t, wantRows, gotRows, "multi-fragment same-file group must return exact rows in exact order")

	for _, tc := range []struct {
		key         string
		footerStart int64
		size        int64
	}{
		{keyA, footerStartA, int64(len(bytesA))},
		{keyB, footerStartB, int64(len(bytesB))},
		{keyC, footerStartC, int64(len(bytesC))},
	} {
		heads, tailGets := s3Srv.countHeadAndTailGets(tc.key, tc.footerStart, tc.size)
		require.Zero(t, heads, "bundle hit must issue 0 HEAD requests for %s", tc.key)
		require.Zero(t, tailGets, "bundle hit must issue 0 tail-footer GET requests for %s", tc.key)
	}

	// Now physically zero the Parquet tail footer of ALL three external files on the S3 server!
	s3Srv.Put(keyA, scrambleParquetTailBytes(t, bytesA))
	s3Srv.Put(keyB, scrambleParquetTailBytes(t, bytesB))
	s3Srv.Put(keyC, scrambleParquetTailBytes(t, bytesC))

	// With readEnabled=true: BOTH FFI packed reader AND Go sampling MUST SUCCEED with exact data!
	s3Srv.ResetRequests()
	gotScrambledHit, err := readAllParquetRowsFromManifest(t, bundledManifest, cfg, extCtx)
	require.NoError(t, err, "FFI reader must hit footer bundle and ignore zeroed Parquet tail")
	require.Equal(t, wantRows, gotScrambledHit)

	sizesHit, err := SampleExternalFieldSizes(bundledManifest, 5, extCtx.CollectionID, extCtx.Source, extCtx.Spec, schema, cfg)
	require.NoError(t, err, "Go SampleExternalFieldSizes must hit footer bundle and ignore zeroed Parquet tail")
	require.Positive(t, sizesHit["id"])
	require.Positive(t, sizesHit["text"])
	require.Positive(t, sizesHit["val"])

	// 5) F2 & F4 KILL-SWITCH BYPASS: with readEnabled=false, NEW readers MUST completely bypass
	// the footer bundle and fail on the tail-scrambled Parquet files!
	updateFooterBundleReadSwitch(t, false)

	_, err = SampleExternalFieldSizes(bundledManifest, 5, extCtx.CollectionID, extCtx.Source, extCtx.Spec, schema, cfg)
	require.Error(t, err, "readEnabled=false must bypass footer bundle in Go SampleExternalFieldSizes")

	_, err = readAllParquetRowsFromManifest(t, bundledManifest, cfg, extCtx)
	require.Error(t, err, "readEnabled=false must bypass footer bundle in FFI packed reader")

	// Restore intact external files: readEnabled=false must succeed via native tail read.
	s3Srv.Put(keyA, bytesA)
	s3Srv.Put(keyB, bytesB)
	s3Srv.Put(keyC, bytesC)

	s3Srv.ResetRequests()
	gotBypassRows, err := readAllParquetRowsFromManifest(t, bundledManifest, cfg, extCtx)
	require.NoError(t, err)
	require.Equal(t, wantRows, gotBypassRows)
	_, tailGetsBypass := s3Srv.countHeadAndTailGets(keyA, footerStartA, int64(len(bytesA)))
	require.Positive(t, tailGetsBypass, "readEnabled=false must fall back to native tail GET on %s", keyA)

	sizesBypass, err := SampleExternalFieldSizes(bundledManifest, 5, extCtx.CollectionID, extCtx.Source, extCtx.Spec, schema, cfg)
	require.NoError(t, err)
	require.Positive(t, sizesBypass["id"])

	// 6) F4 FALLBACKS: corrupt bundle and missing bundle must fall back cleanly to native reads.
	updateFooterBundleReadSwitch(t, true)
	origBundleBytes := make(map[string][]byte, len(bundleFiles))
	for _, bf := range bundleFiles {
		raw, readErr := os.ReadFile(bf)
		require.NoError(t, readErr)
		origBundleBytes[bf] = raw
	}

	// Corrupt bundle bytes (same length garbage) -> must fall back and return exact rows.
	for _, bf := range bundleFiles {
		corrupt := make([]byte, len(origBundleBytes[bf]))
		for i := range corrupt {
			corrupt[i] = 0xAA
		}
		require.NoError(t, os.WriteFile(bf, corrupt, 0o600))
	}
	gotCorruptFallback, err := readAllParquetRowsFromManifest(t, bundledManifest, cfg, extCtx)
	require.NoError(t, err, "corrupt footer bundle must degrade to native read")
	require.Equal(t, wantRows, gotCorruptFallback)
	_, err = SampleExternalFieldSizes(bundledManifest, 5, extCtx.CollectionID, extCtx.Source, extCtx.Spec, schema, cfg)
	require.NoError(t, err, "SampleExternalFieldSizes must degrade to native read on corrupt bundle")

	// Missing bundle file -> must fall back and return exact rows.
	for _, bf := range bundleFiles {
		require.NoError(t, os.Remove(bf))
	}
	gotMissingFallback, err := readAllParquetRowsFromManifest(t, bundledManifest, cfg, extCtx)
	require.NoError(t, err, "missing footer bundle must degrade to native read")
	require.Equal(t, wantRows, gotMissingFallback)
	_, err = SampleExternalFieldSizes(bundledManifest, 5, extCtx.CollectionID, extCtx.Source, extCtx.Spec, schema, cfg)
	require.NoError(t, err, "SampleExternalFieldSizes must degrade to native read on missing bundle")

	// 7) F4 REAL DATA-SOURCE ERROR PROPAGATION: with intact bundle, deleting or corrupting
	// the underlying Parquet data pages MUST still fail and surface the error.
	for bf, raw := range origBundleBytes {
		require.NoError(t, os.WriteFile(bf, raw, 0o600))
	}
	s3Srv.Put(keyB, scrambleParquetDataPagesBytes(t, bytesB))
	_, err = readAllParquetRowsFromManifest(t, bundledManifest, cfg, extCtx)
	require.Error(t, err, "corrupted Parquet data pages must surface error even with valid footer bundle")

	s3Srv.Put(keyB, bytesB)
	s3Srv.Delete(keyC)
	_, err = readAllParquetRowsFromManifest(t, bundledManifest, cfg, extCtx)
	require.Error(t, err, "missing external Parquet data file must surface error even with valid footer bundle")
}

// TestF3_NonParquetAndInternalTablesDoNotBuildFooterBundles verifies that even with
// writeEnabled=true, non-Parquet external formats and internal StorageV3 tables
// never create _metadata/footers-*.vortex files.
func TestF3_NonParquetAndInternalTablesDoNotBuildFooterBundles(t *testing.T) {
	setFooterBundleConfig(t, true, true)
	root := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: root, BucketName: root}

	// Non-Parquet external formats must skip bundle creation.
	nonParquetCases := []struct {
		name   string
		format string
		props  map[string]string
	}{
		{name: "vortex", format: externalspec.FormatVortex},
		{
			name:   "deltalake",
			format: externalspec.FormatDeltaLakeTable,
			props:  map[string]string{"metadata": `{"version":1,"table_uri":"s3://lake/delta/","snapshot_version":0}`},
		},
		{name: "iceberg", format: externalspec.FormatIcebergTable},
		{
			name:   "paimon",
			format: externalspec.FormatPaimonTable,
			props:  map[string]string{"metadata": `{"version":1,"read_path":"direct-file","snapshot_id":1}`},
		},
	}
	for i, tc := range nonParquetCases {
		t.Run(tc.name, func(t *testing.T) {
			dataFile := writeTestParquetFile(t, filepath.Join(root, "ext", tc.name+".parquet"), []testParquetRow{
				{ID: int64(i + 1), Text: tc.name, Val: 1.0},
			})
			_ = dataFile
			basePath := filepath.Join(root, "insert_log", "2001", "10", strconv.Itoa(7000+i))
			manifest, err := CreateSegmentManifestWithBasePathAndExtfs(
				context.Background(),
				basePath,
				tc.format,
				[]string{"id", "text", "val"},
				[]Fragment{{
					FragmentID: 0,
					FilePath:   filepath.Join(root, "ext", tc.name+".parquet"),
					StartRow:   0,
					EndRow:     1,
					RowCount:   1,
					Properties: tc.props,
				}},
				cfg,
				ExternalSpecContext{
					CollectionID: 2001,
					Source:       "s3://lake/non_parquet/",
					Spec:         `{"format":"` + tc.format + `"}`,
				},
			)
			require.NoError(t, err)
			require.Empty(t, listFooterBundleFiles(t, basePath), "format %s must not build footer bundles", tc.format)
			m, _ := inspectManifestV11Avro(t, manifest)
			for _, cg := range m.ColumnGroups {
				require.Empty(t, cg.FooterBundles)
			}
		})
	}

	// Internal StorageV3 segment written via NewFFIPackedWriter + CommitManifestUpdates
	// must NOT build footer bundles even when writeEnabled=true.
	t.Run("internal_packed_writer", func(t *testing.T) {
		internalBase := filepath.Join(root, "insert_log", "3001", "10", "8001")
		arrowSchema := arrow.NewSchema([]arrow.Field{
			{Name: "100", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		}, nil)
		writer, err := NewFFIPackedWriter(
			internalBase,
			arrowSchema,
			[]storagecommon.ColumnGroup{{Columns: []int{0}}},
			cfg,
			nil,
		)
		require.NoError(t, err)
		defer writer.Destroy()
		b := array.NewRecordBuilder(memory.DefaultAllocator, arrowSchema)
		defer b.Release()
		b.Field(0).(*array.Int64Builder).AppendValues([]int64{1, 2, 3}, nil)
		rec := b.NewRecord()
		defer rec.Release()
		require.NoError(t, writer.WriteRecordBatch(rec))
		cgs, err := writer.Close()
		require.NoError(t, err)
		defer cgs.Destroy()

		manifest, err := CommitManifestUpdates(MarshalManifestPath(internalBase, ManifestEarliest), cfg, &ManifestUpdates{NewFiles: cgs})
		require.NoError(t, err)
		require.Empty(t, listFooterBundleFiles(t, internalBase), "internal table flush must not create footer bundles")
		m, _ := inspectManifestV11Avro(t, manifest)
		for _, cg := range m.ColumnGroups {
			require.Empty(t, cg.FooterBundles)
		}
	})
}

// TestF4_UnextractableAndEncryptedSkipPlusErrorPropagation verifies:
//   - An encrypted ("PARE") or unextractable file in a multi-file group is skipped
//     while valid plaintext peers still bundle and hit;
//   - Unreadable external file during build degrades gracefully without breaking
//     manifest commit or subsequent native read;
//   - Hard FFI errors, pre-canceled context, and commit errors propagate cleanly.
func TestF4_UnextractableAndEncryptedSkipPlusErrorPropagation(t *testing.T) {
	setFooterBundleConfig(t, true, true)

	s3Srv := newTestExternalS3Server(t, "ext-skip")
	rowsGood := []testParquetRow{
		{ID: 1, Text: "good-0", Val: 1.0},
		{ID: 2, Text: "good-1", Val: 2.0},
	}
	goodBytes := writeTestParquetBytes(t, rowsGood)
	encryptedMagicBytes := makeEncryptedMagicParquetBytes(t, writeTestParquetBytes(t, []testParquetRow{
		{ID: 99, Text: "enc", Val: 9.0},
	}))

	s3Srv.Put("mix/good.parquet", goodBytes)
	s3Srv.Put("mix/encrypted.parquet", encryptedMagicBytes)
	s3Srv.Put("mix/corrupt.parquet", []byte("not-a-valid-parquet"))

	root := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: root, BucketName: root}
	extCtx := ExternalSpecContext{
		CollectionID: 4001,
		Source:       s3Srv.SourceURI("mix"),
		Spec:         s3Srv.ExternalSpec(externalspec.FormatParquet),
	}

	// Mixed group: 1 plaintext + 1 PARE encrypted-magic + 1 corrupt-tail file.
	// Build must succeed, bundle the plaintext file, and skip unextractable peers.
	mixBase := filepath.Join(root, "insert_log", "4001", "10", "9001")
	mixManifest, err := CreateSegmentManifestWithBasePathAndExtfs(
		context.Background(),
		mixBase,
		externalspec.FormatParquet,
		[]string{"id", "text", "val"},
		[]Fragment{
			{FragmentID: 0, FilePath: s3Srv.ObjectURI("mix/good.parquet"), StartRow: 0, EndRow: 2, RowCount: 2},
			{FragmentID: 1, FilePath: s3Srv.ObjectURI("mix/encrypted.parquet"), StartRow: 0, EndRow: 1, RowCount: 1},
			{FragmentID: 2, FilePath: s3Srv.ObjectURI("mix/corrupt.parquet"), StartRow: 0, EndRow: 1, RowCount: 1},
		},
		cfg,
		extCtx,
	)
	require.NoError(t, err)
	require.NotEmpty(t, listFooterBundleFiles(t, mixBase), "valid plaintext peer must still be bundled")
	m, _ := inspectManifestV11Avro(t, mixManifest)
	require.Len(t, m.ColumnGroups, 1)
	require.NotEmpty(t, m.ColumnGroups[0].FooterBundles)
	// Encrypted/corrupt files must NOT have been dropped from the column group.
	require.Len(t, m.ColumnGroups[0].Files, 3)

	// Single-file unextractable build failure must not block manifest creation or native read later.
	s3Srv.Delete("mix/later.parquet")
	laterBase := filepath.Join(root, "insert_log", "4001", "10", "9002")
	laterManifest, err := CreateSegmentManifestWithBasePathAndExtfs(
		context.Background(),
		laterBase,
		externalspec.FormatParquet,
		[]string{"id", "text", "val"},
		[]Fragment{
			{FragmentID: 0, FilePath: s3Srv.ObjectURI("mix/later.parquet"), StartRow: 0, EndRow: 2, RowCount: 2},
		},
		cfg,
		extCtx,
	)
	require.NoError(t, err, "best-effort bundle skip must not fail segment manifest commit")
	// Once the file is present, native read must still succeed.
	s3Srv.Put("mix/later.parquet", goodBytes)
	gotLater, err := readAllParquetRowsFromManifest(t, laterManifest, cfg, extCtx)
	require.NoError(t, err)
	require.Equal(t, rowsGood, gotLater)

	// Pre-canceled context MUST propagate context.Canceled (never swallowed).
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = CreateSegmentManifestWithBasePathAndExtfs(
		canceledCtx,
		filepath.Join(root, "insert_log", "4001", "10", "9003"),
		externalspec.FormatParquet,
		[]string{"id", "text", "val"},
		[]Fragment{{FragmentID: 0, FilePath: s3Srv.ObjectURI("mix/good.parquet"), StartRow: 0, EndRow: 2, RowCount: 2}},
		cfg,
		extCtx,
	)
	require.ErrorIs(t, err, context.Canceled)

	// Hard FFI / commit failure: placing a regular file at <basePath>/_metadata blocks manifest commit.
	blockedBase := filepath.Join(root, "insert_log", "4001", "10", "9004")
	require.NoError(t, os.MkdirAll(blockedBase, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(blockedBase, ManifestDir), []byte("not-a-dir"), 0o600))
	_, err = CreateSegmentManifestWithBasePathAndExtfs(
		context.Background(),
		blockedBase,
		externalspec.FormatParquet,
		[]string{"id", "text", "val"},
		[]Fragment{{FragmentID: 0, FilePath: s3Srv.ObjectURI("mix/good.parquet"), StartRow: 0, EndRow: 2, RowCount: 2}},
		cfg,
		extCtx,
	)
	require.Error(t, err, "hard manifest commit error must propagate")
}

// TestF5_ManifestFFIBudgetAndCommitFailureCleanup verifies:
//   - Footer bundle construction runs under the bounded, cancelable, non-nested
//     manifestFFI budget (budget=1 does not deadlock; saturated budget honors ctx cancel);
//   - When manifest commit fails, best-effort cleanup removes ONLY newly created
//     footer bundle files and preserves pre-existing published files in _metadata/.
func TestF5_ManifestFFIBudgetAndCommitFailureCleanup(t *testing.T) {
	setFooterBundleConfig(t, true, true)

	s3Srv := newTestExternalS3Server(t, "ext-budget")
	goodBytes := writeTestParquetBytes(t, []testParquetRow{
		{ID: 1, Text: "b0", Val: 1.0},
		{ID: 2, Text: "b1", Val: 2.0},
	})
	s3Srv.Put("tbl/data.parquet", goodBytes)

	root := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: root, BucketName: root}
	extCtx := ExternalSpecContext{
		CollectionID: 5001,
		Source:       s3Srv.SourceURI("tbl"),
		Spec:         s3Srv.ExternalSpec(externalspec.FormatParquet),
	}
	frags := []Fragment{{FragmentID: 0, FilePath: s3Srv.ObjectURI("tbl/data.parquet"), StartRow: 0, EndRow: 2, RowCount: 2}}

	// 1) Non-nested budget=1 MUST NOT deadlock.
	t.Run("budget_1_non_nested", func(t *testing.T) {
		limiter := &manifestFFILimit{slots: semaphore.NewWeighted(1)}
		prev := manifestFFI
		manifestFFI = limiter
		defer func() { manifestFFI = prev }()

		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		basePath := filepath.Join(root, "insert_log", "5001", "10", "10001")
		manifest, err := CreateSegmentManifestWithBasePathAndExtfs(
			ctx, basePath, externalspec.FormatParquet, []string{"id", "text", "val"}, frags, cfg, extCtx,
		)
		require.NoError(t, err)
		require.NotEmpty(t, manifest)
		require.NotEmpty(t, listFooterBundleFiles(t, basePath))
	})

	// 2) Bounded concurrency under small budget (budget=2, 6 concurrent builds).
	t.Run("bounded_concurrency", func(t *testing.T) {
		limiter := &manifestFFILimit{slots: semaphore.NewWeighted(2)}
		prev := manifestFFI
		manifestFFI = limiter
		defer func() { manifestFFI = prev }()

		var wg sync.WaitGroup
		errs := make([]error, 6)
		for i := range errs {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				basePath := filepath.Join(root, "insert_log", "5001", "10", strconv.Itoa(10100+idx))
				_, errs[idx] = CreateSegmentManifestWithBasePathAndExtfs(
					context.Background(), basePath, externalspec.FormatParquet, []string{"id", "text", "val"}, frags, cfg, extCtx,
				)
			}(i)
		}
		wg.Wait()
		for i, err := range errs {
			require.NoError(t, err, "concurrent build %d failed", i)
			require.NotEmpty(t, listFooterBundleFiles(t, filepath.Join(root, "insert_log", "5001", "10", strconv.Itoa(10100+i))))
		}
	})

	// 3) Saturated budget MUST honor context cancellation without hanging or creating bundles.
	t.Run("saturated_budget_cancelable", func(t *testing.T) {
		limiter := &manifestFFILimit{slots: semaphore.NewWeighted(1)}
		prev := manifestFFI
		manifestFFI = limiter
		defer func() { manifestFFI = prev }()

		require.NoError(t, limiter.acquire(context.Background()))
		released := false
		defer func() {
			if !released {
				limiter.release()
			}
		}()

		ctx, cancel := context.WithCancel(context.Background())
		basePath := filepath.Join(root, "insert_log", "5001", "10", "10002")
		errCh := make(chan error, 1)
		go func() {
			_, err := CreateSegmentManifestWithBasePathAndExtfs(
				ctx, basePath, externalspec.FormatParquet, []string{"id", "text", "val"}, frags, cfg, extCtx,
			)
			errCh <- err
		}()

		time.Sleep(50 * time.Millisecond)
		cancel()

		select {
		case err := <-errCh:
			require.ErrorIs(t, err, context.Canceled)
		case <-time.After(5 * time.Second):
			limiter.release()
			released = true
			t.Fatal("CreateSegmentManifestWithBasePathAndExtfs hung on saturated manifestFFI budget after cancel")
		}
		require.Empty(t, listFooterBundleFiles(t, basePath), "canceled build must not leave bundle files")
	})

	// 4) Commit failure cleans ONLY newly created bundles and preserves pre-existing published files.
	t.Run("commit_failure_cleans_only_new_bundles", func(t *testing.T) {
		basePath := filepath.Join(root, "insert_log", "5001", "10", "10003")
		publishedManifest, err := CreateSegmentManifestWithBasePathAndExtfs(
			context.Background(), basePath, externalspec.FormatParquet, []string{"id", "text", "val"}, frags, cfg, extCtx,
		)
		require.NoError(t, err)
		publishedManifestFile, err := ManifestFilePath(publishedManifest)
		require.NoError(t, err)
		existingBundles := listFooterBundleFiles(t, basePath)
		require.Len(t, existingBundles, 1, "baseline published segment must have 1 footer bundle")
		existingBundleBytes, err := os.ReadFile(existingBundles[0])
		require.NoError(t, err)

		injectedErr := merr.WrapErrServiceUnavailable("injected commit failure")
		patch := mockey.Mock(commitTransaction).Return("", injectedErr).Build()
		defer patch.UnPatch()

		_, err = CreateSegmentManifestWithBasePathAndExtfs(
			context.Background(), basePath, externalspec.FormatParquet, []string{"id", "text", "val"}, frags, cfg, extCtx,
		)
		require.Error(t, err)
		require.ErrorIs(t, err, merr.ErrServiceUnavailable, "original commit failure must propagate")

		// Pre-existing published manifest and bundle MUST remain intact; any newly written
		// bundle from the failed attempt MUST have been cleaned up.
		_, statErr := os.Stat(publishedManifestFile)
		require.NoError(t, statErr, "pre-existing published manifest must not be deleted on failed commit")
		afterBundles := listFooterBundleFiles(t, basePath)
		require.Equal(t, existingBundles, afterBundles,
			"failed commit must clean up newly created bundles while preserving pre-existing published bundle")
		afterBytes, err := os.ReadFile(existingBundles[0])
		require.NoError(t, err)
		require.Equal(t, existingBundleBytes, afterBytes)
	})
}

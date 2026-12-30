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

//go:build dynamic && test

package packed

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"reflect"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/semaphore"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storagecommon"
	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/externalspec"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func isParquetFooterMagicError(err error) bool {
	if err == nil {
		return false
	}
	return strings.Contains(err.Error(), "Parquet magic bytes not found")
}

func isCorruptedDataPageReadError(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "failed to read next record") &&
		(strings.Contains(msg, "Deserializing page header failed") ||
			strings.Contains(msg, "Couldn't deserialize thrift"))
}

func isMissingSourceObjectError(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	hasStage := strings.Contains(msg, "failed to get reader stream") ||
		strings.Contains(msg, "failed to read next record")
	hasNotFound := strings.Contains(msg, "RESOURCE_NOT_FOUND") ||
		strings.Contains(msg, "AwsErrorNotFound") ||
		strings.Contains(msg, "NoSuchKey") ||
		strings.Contains(msg, "Path does not exist") ||
		strings.Contains(msg, "No such file or directory")
	return hasStage && hasNotFound
}

func testSampleSchema(source, spec string) *schemapb.CollectionSchema {
	return &schemapb.CollectionSchema{
		Name:           "footer_bundle_ext_test",
		ExternalSource: source,
		ExternalSpec:   spec,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true, ExternalField: "id"},
			{
				FieldID:       101,
				Name:          "text",
				DataType:      schemapb.DataType_VarChar,
				ExternalField: "text",
				TypeParams:    []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: "1024"}},
			},
			{FieldID: 102, Name: "val", DataType: schemapb.DataType_Float, ExternalField: "val"},
		},
	}
}

func writeDeltaLakeFixtureOnS3(t *testing.T, s3Srv *TestExternalS3Server, prefix string) {
	t.Helper()
	v0Bytes := WriteTestParquetBytes(t, []TestParquetRow{
		{ID: 1, Text: "v0-a", Val: 1.0},
		{ID: 2, Text: "v0-b", Val: 2.0},
	})
	v1Bytes := WriteTestParquetBytes(t, []TestParquetRow{
		{ID: 3, Text: "v1-a", Val: 3.0},
		{ID: 4, Text: "v1-b", Val: 4.0},
		{ID: 5, Text: "v1-c", Val: 5.0},
	})
	s3Srv.Put(path.Join(prefix, "v0.parquet"), v0Bytes)
	s3Srv.Put(path.Join(prefix, "v1.parquet"), v1Bytes)

	schemaStr := `{"type":"struct","fields":[{"name":"id","type":"long","nullable":false,"metadata":{}},{"name":"text","type":"string","nullable":false,"metadata":{}},{"name":"val","type":"float","nullable":false,"metadata":{}}]}`
	commit0 := strings.Join([]string{
		`{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}`,
		fmt.Sprintf(`{"metaData":{"id":"bf692c52-1384-41b8-a8d0-99413a3400bc","format":{"provider":"parquet","options":{}},"schemaString":%q,"partitionColumns":[],"configuration":{}}}`, schemaStr),
		fmt.Sprintf(`{"add":{"path":"v0.parquet","partitionValues":{},"size":%d,"modificationTime":1,"dataChange":true,"stats":"{\"numRecords\":2}"}}`, len(v0Bytes)),
	}, "\n") + "\n"
	commit1 := fmt.Sprintf(`{"add":{"path":"v1.parquet","partitionValues":{},"size":%d,"modificationTime":2,"dataChange":true,"stats":"{\"numRecords\":3}"}}`+"\n", len(v1Bytes))

	s3Srv.Put(path.Join(prefix, "_delta_log/00000000000000000000.json"), []byte(commit0))
	s3Srv.Put(path.Join(prefix, "_delta_log/00000000000000000001.json"), []byte(commit1))
}

// TestF1_MilvusStorageVersionPinAndExploreABI verifies:
//   - milvus-storage CMake pin is upgraded to exact commit 7eb4f9af15e2eff92127a296e13f9a042d1e9153;
//   - ExploreFilesReturnManifestPath works through the #955 Explore ABI on S3 and local sources,
//     preserving lexicographic sort, format extension filtering, row-count probing, and no
//     temporary footer bundles even when writeEnabled=true;
//   - Real Delta Lake explicit snapshot_id=0 vs latest selection flows through Explore ABI.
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

	SaveFooterBundleConfigForTest(t, true, true)

	root := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: root, BucketName: root}
	columns := []string{"id", "text", "val"}

	// 1) S3 extfs Explore + FetchFragmentsFromExternalSourceWithRange with identical source/spec/ID.
	s3Srv := NewTestExternalS3Server(t, "explore-lake")
	s3Srv.Put("src/z_part.parquet", WriteTestParquetBytes(t, []TestParquetRow{{ID: 30, Text: "z0", Val: 3.0}}))
	s3Srv.Put("src/a_part.parquet", WriteTestParquetBytes(t, []TestParquetRow{
		{ID: 10, Text: "a0", Val: 1.0}, {ID: 11, Text: "a1", Val: 1.5},
	}))
	s3Srv.Put("src/m_part.parquet", WriteTestParquetBytes(t, []TestParquetRow{
		{ID: 20, Text: "m0", Val: 2.0}, {ID: 21, Text: "m1", Val: 2.5}, {ID: 22, Text: "m2", Val: 2.75},
	}))
	s3Srv.Put("src/_SUCCESS", []byte("ok"))
	s3Srv.Put("src/README.txt", []byte("ignore"))
	s3Srv.Put("src/.a_part.parquet.crc", []byte("crc"))

	s3BaseDir := filepath.Join(root, "__explore_temp__", "job_s3")
	require.NoError(t, os.MkdirAll(s3BaseDir, 0o755))
	source := s3Srv.SourceURI("src")
	spec := s3Srv.ExternalSpec(externalspec.FormatParquet)
	fileInfos, manifestPath, err := ExploreFilesReturnManifestPath(
		columns, externalspec.FormatParquet, s3BaseDir, source, cfg,
		ExternalSpecContext{CollectionID: 77, Source: source, Spec: spec},
	)
	require.NoError(t, err)
	require.NotEmpty(t, manifestPath)

	gotPaths := make([]string, len(fileInfos))
	for i, fi := range fileInfos {
		gotPaths[i] = fi.FilePath
	}
	wantPaths := []string{
		s3Srv.ObjectURI("src/a_part.parquet"),
		s3Srv.ObjectURI("src/m_part.parquet"),
		s3Srv.ObjectURI("src/z_part.parquet"),
	}
	require.Equal(t, wantPaths, gotPaths, "Explore must sort lexicographically and filter to .parquet only")
	require.Empty(t, ListFooterBundleFiles(t, s3BaseDir), "temporary Explore must not create footer bundles")
	tempAvro, _ := InspectManifestV11Avro(t, MarshalManifestPath(s3BaseDir, 1))
	require.Len(t, tempAvro.ColumnGroups, 1)
	require.Empty(t, tempAvro.ColumnGroups[0].FooterBundles, "temporary Explore manifest must not reference footer bundles")

	fragments, err := FetchFragmentsFromExternalSourceWithRange(
		context.Background(), externalspec.FormatParquet, columns, source, cfg,
		0, int64(len(wantPaths)), manifestPath,
		ExternalFetchOptions{RowLimit: 100, CollectionID: 77, ExternalSpec: spec},
	)
	require.NoError(t, err)
	require.Len(t, fragments, 3)
	require.Equal(t, []int64{2, 3, 1}, []int64{fragments[0].RowCount, fragments[1].RowCount, fragments[2].RowCount})

	// 2) Local Explore returns canonical local:///local/... URIs (matching both old & new pin).
	localSrc := filepath.Join(root, "local_src")
	localBase := filepath.Join(root, "__explore_temp__", "job_local")
	WriteTestParquetFile(t, filepath.Join(localSrc, "b.parquet"), []TestParquetRow{{ID: 2, Text: "b", Val: 2}})
	WriteTestParquetFile(t, filepath.Join(localSrc, "a.parquet"), []TestParquetRow{{ID: 1, Text: "a", Val: 1}})
	require.NoError(t, os.WriteFile(filepath.Join(localSrc, "_SUCCESS"), []byte("ok"), 0o600))
	localInfos, _, err := ExploreFilesReturnManifestPath(
		columns, externalspec.FormatParquet, localBase, localSrc, cfg, ExternalSpecContext{},
	)
	require.NoError(t, err)
	require.Equal(t, []string{
		"local:///local" + filepath.Join(localSrc, "a.parquet"),
		"local:///local" + filepath.Join(localSrc, "b.parquet"),
	}, []string{localInfos[0].FilePath, localInfos[1].FilePath})
	require.Empty(t, ListFooterBundleFiles(t, localBase))

	// 3) Real Delta Lake explicit snapshot_id=0 vs latest through Explore ABI on S3.
	writeDeltaLakeFixtureOnS3(t, s3Srv, "delta_tbl")
	deltaSource := s3Srv.SourceURI("delta_tbl")
	deltaSpecV0 := fmt.Sprintf(
		`{"format":"deltalake-table","snapshot_id":0,"extfs":{"endpoint_url":%q,"cloud_provider":"minio","region":"us-east-1","access_key_id":"test-ak","access_key_value":"test-sk","use_virtual_host":"false"}}`,
		s3Srv.EndpointURL(),
	)
	deltaSpecLatest := s3Srv.ExternalSpec(externalspec.FormatDeltaLakeTable)

	deltaBaseV0 := filepath.Join(root, "__explore_temp__", "job_delta_v0")
	deltaV0Files, _, err := ExploreFilesReturnManifestPath(
		columns, externalspec.FormatDeltaLakeTable, deltaBaseV0, deltaSource, cfg,
		ExternalSpecContext{CollectionID: 78, Source: deltaSource, Spec: deltaSpecV0},
	)
	require.NoError(t, err)
	require.Len(t, deltaV0Files, 1, "snapshot_id=0 must select version 0 only (1 file)")
	require.True(t, strings.HasSuffix(deltaV0Files[0].FilePath, "v0.parquet"), "got %s", deltaV0Files[0].FilePath)
	require.Empty(t, ListFooterBundleFiles(t, deltaBaseV0))

	deltaBaseLatest := filepath.Join(root, "__explore_temp__", "job_delta_latest")
	deltaLatestFiles, _, err := ExploreFilesReturnManifestPath(
		columns, externalspec.FormatDeltaLakeTable, deltaBaseLatest, deltaSource, cfg,
		ExternalSpecContext{CollectionID: 78, Source: deltaSource, Spec: deltaSpecLatest},
	)
	require.NoError(t, err)
	require.Len(t, deltaLatestFiles, 2, "omitting snapshot_id must select latest Delta version (2 files)")
	require.Empty(t, ListFooterBundleFiles(t, deltaBaseLatest))
}

// TestF2_F3_F4_EndToEndBundleBuildReadHitAndFallbacks exercises real HTTP S3
// external Parquet storage (extfs.*) + primary storage across F2, F3, and F4.
func TestF2_F3_F4_EndToEndBundleBuildReadHitAndFallbacks(t *testing.T) {
	SaveFooterBundleConfigForTest(t, false, true)

	s3Srv := NewTestExternalS3Server(t, "ext-lake")
	rowsA := []TestParquetRow{
		{ID: 1, Text: "alpha-0", Val: 1.25}, {ID: 2, Text: "alpha-1", Val: 2.25},
		{ID: 3, Text: "alpha-2", Val: 3.25}, {ID: 4, Text: "alpha-3", Val: 4.25},
		{ID: 5, Text: "alpha-4", Val: 5.25}, {ID: 6, Text: "alpha-5", Val: 6.25},
	}
	rowsB := []TestParquetRow{
		{ID: 101, Text: "beta-0", Val: 10.5}, {ID: 102, Text: "beta-1", Val: 11.5},
	}
	rowsC := []TestParquetRow{
		{ID: 201, Text: "gamma-0", Val: 20.5}, {ID: 202, Text: "gamma-1", Val: 21.5},
		{ID: 203, Text: "gamma-2", Val: 22.5},
	}
	bytesA := WriteTestParquetBytes(t, rowsA)
	bytesB := WriteTestParquetBytes(t, rowsB)
	bytesC := WriteTestParquetBytes(t, rowsC)
	footerStartA, footerSizeA := ParquetFooterByteRange(t, bytesA)
	footerStartB, footerSizeB := ParquetFooterByteRange(t, bytesB)
	footerStartC, footerSizeC := ParquetFooterByteRange(t, bytesC)

	const (
		keyA = "tbl/part-a.parquet"
		keyB = "tbl/part-b.parquet"
		keyC = "tbl/part-c.parquet"
	)
	restoreIntactFiles := func() {
		s3Srv.Put(keyA, bytesA)
		s3Srv.Put(keyB, bytesB)
		s3Srv.Put(keyC, bytesC)
	}
	restoreIntactFiles()

	uriA, uriB, uriC := s3Srv.ObjectURI(keyA), s3Srv.ObjectURI(keyB), s3Srv.ObjectURI(keyC)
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
	wantRows := append(append(append(append([]TestParquetRow{}, rowsC...), rowsA[0:3]...), rowsB...), rowsA[3:6]...)

	// 1) F2: writeEnabled=false produces no bundle; manifest still reads cleanly.
	oldBase := filepath.Join(root, "insert_log", "1001", "10", "5001")
	oldManifest, err := CreateSegmentManifestWithBasePathAndExtfs(
		context.Background(), oldBase, externalspec.FormatParquet, columns, fragments, cfg, extCtx,
	)
	require.NoError(t, err)
	require.Empty(t, ListFooterBundleFiles(t, oldBase))
	oldAvro, _ := InspectManifestV11Avro(t, oldManifest)
	require.Len(t, oldAvro.ColumnGroups, 1)
	require.Empty(t, oldAvro.ColumnGroups[0].FooterBundles)
	gotOldRows, err := ReadParquetRowsFromManifest(t, oldManifest, cfg, extCtx)
	require.NoError(t, err)
	require.Equal(t, wantRows, gotOldRows)

	// 2) F2 independence: writeEnabled=true with readEnabled=false MUST STILL build a bundle.
	pt := paramtable.Get()
	require.NoError(t, pt.Save(FooterBundleWriteEnabledConfigKey, "true"))
	require.NoError(t, pt.Save(FooterBundleReadEnabledConfigKey, "false"))
	bundledBase := filepath.Join(root, "insert_log", "1001", "10", "5002")
	bundledManifest, err := CreateSegmentManifestWithBasePathAndExtfs(
		context.Background(), bundledBase, externalspec.FormatParquet, columns, fragments, cfg, extCtx,
	)
	require.NoError(t, err)

	// 3) F3: verify bundle path (strictly plain _metadata filename), exact file_size/footer_size hints,
	//    exact fragment order/ranges, and Struct bindings.
	bundleFiles := ListFooterBundleFiles(t, bundledBase)
	require.NotEmpty(t, bundleFiles)
	avroManifest, _ := InspectManifestV11Avro(t, bundledManifest)
	require.Len(t, avroManifest.ColumnGroups, 1)
	cg := avroManifest.ColumnGroups[0]
	require.Equal(t, externalspec.FormatParquet, cg.Format)
	require.NotEmpty(t, cg.FooterBundles)
	for _, b := range cg.FooterBundles {
		require.Equal(t, "1", b.FormatVersion)
		require.Equal(t, "raw_tail_v1", b.Encoding)
		require.Positive(t, b.FileSize)
		require.NotEmpty(t, b.MinPath)
		require.LessOrEqual(t, b.MinPath, b.MaxPath)
		require.False(t, strings.Contains(b.Path, "/"), "manifest footer_bundle path must be plain filename under _metadata: %q", b.Path)
		require.True(t, strings.HasPrefix(b.Path, "footers-") && strings.HasSuffix(b.Path, ".vortex"), "unexpected bundle name %q", b.Path)
		stat, statErr := os.Stat(filepath.Join(bundledBase, ManifestDir, b.Path))
		require.NoError(t, statErr)
		require.Equal(t, b.FileSize, stat.Size())
	}

	require.Len(t, cg.Files, len(fragments))
	expectedSizes := map[string]int64{uriA: int64(len(bytesA)), uriB: int64(len(bytesB)), uriC: int64(len(bytesC))}
	expectedFooterSizes := map[string]int64{uriA: footerSizeA, uriB: footerSizeB, uriC: footerSizeC}
	for i, f := range cg.Files {
		require.Equal(t, fragments[i].FilePath, f.Path)
		require.Equal(t, fragments[i].StartRow, f.StartIndex)
		require.Equal(t, fragments[i].EndRow, f.EndIndex)
		require.Equal(t, strconv.FormatInt(expectedSizes[f.Path], 10), f.Properties["file_size"])
		require.Equal(t, strconv.FormatInt(expectedFooterSizes[f.Path], 10), f.Properties["footer_size"])
	}
	_, missingBindings, err := ManifestMissingColumnsAndStructBindings(
		context.Background(), bundledManifest, cfg, columns, structBindings, true,
	)
	require.NoError(t, err)
	require.False(t, missingBindings)

	origBundleBytes := make(map[string][]byte, len(bundleFiles))
	for _, bf := range bundleFiles {
		raw, readErr := os.ReadFile(bf)
		require.NoError(t, readErr)
		origBundleBytes[bf] = raw
	}
	restoreBundles := func() {
		for bf, raw := range origBundleBytes {
			require.NoError(t, os.WriteFile(bf, raw, 0o600))
		}
	}

	// 4) F4 positive bundle hit: 0 HEAD / 0 tail GET + tail-zeroed exact rows across FFI & Go sampling.
	t.Run("positive_hit_ffi_and_sampling", func(t *testing.T) {
		require.NoError(t, pt.Save(FooterBundleReadEnabledConfigKey, "true"))
		require.NoError(t, pt.Save(FooterBundleWriteEnabledConfigKey, "false"))
		restoreIntactFiles()
		restoreBundles()

		s3Srv.ResetRequests()
		gotRows, err := ReadParquetRowsFromManifest(t, bundledManifest, cfg, extCtx)
		require.NoError(t, err)
		require.Equal(t, wantRows, gotRows)
		for _, tc := range []struct {
			key         string
			footerStart int64
			size        int64
		}{
			{keyA, footerStartA, int64(len(bytesA))},
			{keyB, footerStartB, int64(len(bytesB))},
			{keyC, footerStartC, int64(len(bytesC))},
		} {
			heads, tailGets := s3Srv.CountHeadAndTailGets(tc.key, tc.footerStart, tc.size)
			require.Zero(t, heads, "bundle hit must issue 0 HEAD requests for %s", tc.key)
			require.Zero(t, tailGets, "bundle hit must issue 0 tail GET requests for %s", tc.key)
		}

		// Physically zero all 3 Parquet footers: BOTH FFI reader and Go sampling must hit bundle!
		s3Srv.Put(keyA, ScrambleParquetTailBytes(t, bytesA))
		s3Srv.Put(keyB, ScrambleParquetTailBytes(t, bytesB))
		s3Srv.Put(keyC, ScrambleParquetTailBytes(t, bytesC))

		s3Srv.ResetRequests()
		gotScrambled, err := ReadParquetRowsFromManifest(t, bundledManifest, cfg, extCtx)
		require.NoError(t, err)
		require.Equal(t, wantRows, gotScrambled)
		headsA, tailA := s3Srv.CountHeadAndTailGets(keyA, footerStartA, int64(len(bytesA)))
		require.Zero(t, headsA)
		require.Zero(t, tailA)

		s3Srv.ResetRequests()
		sizesHit, err := SampleExternalFieldSizes(bundledManifest, 5, extCtx.CollectionID, extCtx.Source, extCtx.Spec, schema, cfg)
		require.NoError(t, err, "Go SampleExternalFieldSizes must hit footer bundle on tail-zeroed Parquet")
		require.Positive(t, sizesHit["id"])
		require.Positive(t, sizesHit["text"])
		require.Positive(t, sizesHit["val"])
		headsS, tailS := s3Srv.CountHeadAndTailGets(keyA, footerStartA, int64(len(bytesA)))
		require.Zero(t, headsS)
		require.Zero(t, tailS)
	})

	// 5) F2 Go sampling readEnabled=false bypass (Go sampling reads paramtable per call).
	t.Run("go_sampling_read_disabled_bypass", func(t *testing.T) {
		require.NoError(t, pt.Save(FooterBundleReadEnabledConfigKey, "false"))
		t.Cleanup(func() { _ = pt.Save(FooterBundleReadEnabledConfigKey, "true") })
		restoreBundles()

		s3Srv.Put(keyA, ScrambleParquetTailBytes(t, bytesA))
		s3Srv.Put(keyB, ScrambleParquetTailBytes(t, bytesB))
		s3Srv.Put(keyC, ScrambleParquetTailBytes(t, bytesC))
		s3Srv.ResetRequests()
		_, err := SampleExternalFieldSizes(bundledManifest, 5, extCtx.CollectionID, extCtx.Source, extCtx.Spec, schema, cfg)
		require.Error(t, err, "readEnabled=false must bypass footer bundle in Go SampleExternalFieldSizes")
		require.True(t, isParquetFooterMagicError(err), "expected Parquet footer magic error, got: %v", err)
		require.False(t, isCorruptedDataPageReadError(err))
		require.False(t, isMissingSourceObjectError(err))
		_, badTailGets := s3Srv.CountHeadAndTailGets(keyC, footerStartC, int64(len(bytesC)))
		require.Positive(t, badTailGets, "readEnabled=false sampling must attempt native tail GET before failing")

		restoreIntactFiles()
		s3Srv.ResetRequests()
		sizesBypass, err := SampleExternalFieldSizes(bundledManifest, 5, extCtx.CollectionID, extCtx.Source, extCtx.Spec, schema, cfg)
		require.NoError(t, err)
		require.Positive(t, sizesBypass["id"])
		_, tailGets := s3Srv.CountHeadAndTailGets(keyC, footerStartC, int64(len(bytesC)))
		require.Positive(t, tailGets, "readEnabled=false sampling must perform native tail GET")
	})

	// 6) F4 corrupt bundle fallback: must degrade cleanly with observed native tail GETs.
	t.Run("corrupt_bundle_fallback", func(t *testing.T) {
		require.NoError(t, pt.Save(FooterBundleReadEnabledConfigKey, "true"))
		restoreIntactFiles()
		for _, bf := range bundleFiles {
			corrupt := make([]byte, len(origBundleBytes[bf]))
			for i := range corrupt {
				corrupt[i] = 0xAA
			}
			require.NoError(t, os.WriteFile(bf, corrupt, 0o600))
		}
		s3Srv.ResetRequests()
		got, err := ReadParquetRowsFromManifest(t, bundledManifest, cfg, extCtx)
		require.NoError(t, err)
		require.Equal(t, wantRows, got)
		_, tailGets := s3Srv.CountHeadAndTailGets(keyA, footerStartA, int64(len(bytesA)))
		require.Positive(t, tailGets, "corrupt bundle fallback must issue native tail GET")

		s3Srv.ResetRequests()
		_, err = SampleExternalFieldSizes(bundledManifest, 5, extCtx.CollectionID, extCtx.Source, extCtx.Spec, schema, cfg)
		require.NoError(t, err)
		_, sampleTailGets := s3Srv.CountHeadAndTailGets(keyC, footerStartC, int64(len(bytesC)))
		require.Positive(t, sampleTailGets, "corrupt bundle fallback in sampling must issue native tail GET")
	})

	// 7) F4 missing bundle fallback: must degrade cleanly with observed native tail GETs.
	t.Run("missing_bundle_fallback", func(t *testing.T) {
		require.NoError(t, pt.Save(FooterBundleReadEnabledConfigKey, "true"))
		restoreIntactFiles()
		for _, bf := range bundleFiles {
			require.NoError(t, os.Remove(bf))
		}
		s3Srv.ResetRequests()
		got, err := ReadParquetRowsFromManifest(t, bundledManifest, cfg, extCtx)
		require.NoError(t, err)
		require.Equal(t, wantRows, got)
		_, tailGets := s3Srv.CountHeadAndTailGets(keyA, footerStartA, int64(len(bytesA)))
		require.Positive(t, tailGets, "missing bundle fallback must issue native tail GET")

		s3Srv.ResetRequests()
		_, err = SampleExternalFieldSizes(bundledManifest, 5, extCtx.CollectionID, extCtx.Source, extCtx.Spec, schema, cfg)
		require.NoError(t, err)
		_, sampleTailGets := s3Srv.CountHeadAndTailGets(keyC, footerStartC, int64(len(bytesC)))
		require.Positive(t, sampleTailGets, "missing bundle fallback in sampling must issue native tail GET")
	})

	// 8) F4 real data-source error propagation with intact bundle.
	t.Run("real_data_source_errors", func(t *testing.T) {
		require.NoError(t, pt.Save(FooterBundleReadEnabledConfigKey, "true"))
		restoreIntactFiles()
		restoreBundles()

		unrelatedErr := merr.WrapErrStorage(errors.New("unrelated schema mismatch"), "unrelated")
		require.False(t, isParquetFooterMagicError(unrelatedErr))
		require.False(t, isCorruptedDataPageReadError(unrelatedErr))
		require.False(t, isMissingSourceObjectError(unrelatedErr))

		s3Srv.Put(keyB, ScrambleParquetDataPagesBytes(t, bytesB))
		s3Srv.ResetRequests()
		_, err := ReadParquetRowsFromManifest(t, bundledManifest, cfg, extCtx)
		require.Error(t, err, "corrupted Parquet data pages must surface error")
		require.Positive(t, s3Srv.CountPathRequests("/"+keyB), "corrupted data page read must request %s", keyB)
		require.True(t, isCorruptedDataPageReadError(err), "expected batch-read page corruption error, got: %v", err)
		require.False(t, isMissingSourceObjectError(err), "page corruption must not match missing-object oracle: %v", err)
		require.False(t, isParquetFooterMagicError(err), "page corruption must not match footer-magic oracle: %v", err)

		s3Srv.Put(keyB, bytesB)
		s3Srv.Delete(keyC)
		s3Srv.ResetRequests()
		_, err = ReadParquetRowsFromManifest(t, bundledManifest, cfg, extCtx)
		require.Error(t, err, "missing external Parquet file must surface error")
		keyCRequested := false
		for _, req := range s3Srv.Requests() {
			if req.Method == http.MethodGet && req.Path == "/"+s3Srv.Bucket()+"/"+keyC {
				keyCRequested = true
				break
			}
		}
		require.True(t, keyCRequested, "missing external source read must issue GET for absent %s", keyC)
		require.True(t, isMissingSourceObjectError(err), "expected missing-source error for %s, got: %v", keyC, err)
		require.False(t, isCorruptedDataPageReadError(err), "missing-source error must not match page-corruption oracle: %v", err)
		require.False(t, isParquetFooterMagicError(err), "missing-source error must not match footer-magic oracle: %v", err)
	})
}

// TestF2_StartupReadDisabledBypassSubprocess proves startup-only readEnabled=false
// in a fresh process before any storage access: C++ FFI reader issues 0 primary
// footer bundle requests, succeeds via native tail GET on intact external Parquet,
// and fails on tail-zeroed external Parquet.
func TestF2_StartupReadDisabledBypassSubprocess(t *testing.T) {
	const envFlag = "MILVUS_TEST_PACKED_STARTUP_READ_OFF"
	if os.Getenv(envFlag) == "" {
		exe, err := os.Executable()
		require.NoError(t, err)
		cmd := exec.Command(exe, "-test.run=^TestF2_StartupReadDisabledBypassSubprocess$", "-test.v")
		cmd.Env = append(os.Environ(),
			envFlag+"=1",
			"MILVUS_CONF_COMMON_STORAGE_FOOTERBUNDLE_WRITEENABLED=true",
			"MILVUS_CONF_COMMON_STORAGE_FOOTERBUNDLE_READENABLED=false",
		)
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, "subprocess failed:\n%s", string(out))
		return
	}

	paramtable.Init()
	require.NoError(t, initcore.InitStorageRuntime())

	primaryS3 := NewTestExternalS3Server(t, "primary-startup")
	extS3 := NewTestExternalS3Server(t, "ext-startup")
	wantRows := []TestParquetRow{{ID: 42, Text: "startup-off", Val: 4.5}}
	parquetBytes := WriteTestParquetBytes(t, wantRows)
	footerStart, _ := ParquetFooterByteRange(t, parquetBytes)
	const extKey = "tbl/data.parquet"
	extS3.Put(extKey, parquetBytes)

	primaryCfg := primaryS3.StorageConfig("files")
	extCtx := ExternalSpecContext{
		CollectionID: 11,
		Source:       extS3.SourceURI("tbl"),
		Spec:         extS3.ExternalSpec(externalspec.FormatParquet),
	}
	basePath := "files/insert_log/11/12/13"
	manifest, err := CreateSegmentManifestWithBasePathAndExtfs(
		context.Background(), basePath, externalspec.FormatParquet, []string{"id", "text", "val"},
		[]Fragment{{FilePath: extS3.ObjectURI(extKey), StartRow: 0, EndRow: 1, RowCount: 1}},
		primaryCfg, extCtx,
	)
	require.NoError(t, err)
	require.NotEmpty(t, primaryS3.Keys(basePath+"/_metadata/footers-"),
		"writeEnabled=true with readEnabled=false at startup must still build bundle")

	// Intact source: must read via native tail GET with ZERO primary bundle accesses!
	primaryS3.ResetRequests()
	extS3.ResetRequests()
	got, err := ReadParquetRowsFromManifest(t, manifest, primaryCfg, extCtx)
	require.NoError(t, err)
	require.Equal(t, wantRows, got)
	require.Zero(t, primaryS3.CountPathRequests("/footers-"),
		"readEnabled=false at startup must issue 0 requests to primary footer bundle")
	_, tailGets := extS3.CountHeadAndTailGets(extKey, footerStart, int64(len(parquetBytes)))
	require.Positive(t, tailGets, "readEnabled=false at startup must perform native tail GET")

	// Tail-zeroed source: must fail with Parquet footer magic error at stream open
	// while still issuing 0 requests to primary footer bundle.
	extS3.Put(extKey, ScrambleParquetTailBytes(t, parquetBytes))
	primaryS3.ResetRequests()
	extS3.ResetRequests()
	_, err = ReadParquetRowsFromManifest(t, manifest, primaryCfg, extCtx)
	require.Error(t, err, "readEnabled=false at startup must fail on tail-zeroed external Parquet")
	require.True(t, isParquetFooterMagicError(err), "expected Parquet footer magic error, got: %v", err)
	require.Contains(t, err.Error(), "failed to get reader stream")
	require.False(t, isCorruptedDataPageReadError(err))
	require.False(t, isMissingSourceObjectError(err))
	require.Zero(t, primaryS3.CountPathRequests("/footers-"))
	_, badTailGets := extS3.CountHeadAndTailGets(extKey, footerStart, int64(len(parquetBytes)))
	require.Positive(t, badTailGets, "readEnabled=false at startup must attempt native tail GET")
}

// TestF3_NonParquetAndInternalTablesDoNotBuildFooterBundles verifies that even with
// writeEnabled=true, non-Parquet external formats and internal StorageV3 tables
// never create _metadata/footers-*.vortex files.
func TestF3_NonParquetAndInternalTablesDoNotBuildFooterBundles(t *testing.T) {
	SaveFooterBundleConfigForTest(t, true, true)
	root := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: root, BucketName: root}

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
			dataPath := filepath.Join(root, "ext", tc.name+".parquet")
			WriteTestParquetFile(t, dataPath, []TestParquetRow{{ID: int64(i + 1), Text: tc.name, Val: 1.0}})
			basePath := filepath.Join(root, "insert_log", "2001", "10", strconv.Itoa(7000+i))
			manifest, err := CreateSegmentManifestWithBasePathAndExtfs(
				context.Background(), basePath, tc.format, []string{"id", "text", "val"},
				[]Fragment{{FragmentID: 0, FilePath: dataPath, StartRow: 0, EndRow: 1, RowCount: 1, Properties: tc.props}},
				cfg,
				ExternalSpecContext{CollectionID: 2001, Source: "s3://lake/non_parquet/", Spec: `{"format":"` + tc.format + `"}`},
			)
			require.NoError(t, err)
			require.Empty(t, ListFooterBundleFiles(t, basePath), "format %s must not build footer bundles", tc.format)
			m, _ := InspectManifestV11Avro(t, manifest)
			for _, cg := range m.ColumnGroups {
				require.Empty(t, cg.FooterBundles)
			}
		})
	}

	t.Run("internal_packed_writer", func(t *testing.T) {
		internalBase := filepath.Join(root, "insert_log", "3001", "10", "8001")
		arrowSchema := arrow.NewSchema([]arrow.Field{{Name: "100", Type: arrow.PrimitiveTypes.Int64, Nullable: false}}, nil)
		writer, err := NewFFIPackedWriter(internalBase, arrowSchema, []storagecommon.ColumnGroup{{Columns: []int{0}}}, cfg, nil)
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
		require.Empty(t, ListFooterBundleFiles(t, internalBase))
		m, _ := InspectManifestV11Avro(t, manifest)
		for _, cg := range m.ColumnGroups {
			require.Empty(t, cg.FooterBundles)
		}
	})
}

// TestF4_UnextractableAndEncryptedSkipPlusErrorPropagation verifies:
//   - Encrypted ("PARE") / corrupt files are skipped while plaintext peer gets exact
//     file_size & footer_size hints and bundle range [good, good];
//   - Scoped shard write failure (HTTP 500 on PUT footers-*.vortex ONLY) commits
//     manifest cleanly with empty footer_bundles and succeeds natively;
//   - Hard builder FFI errors, pre-canceled context, and commit errors propagate
//     without publishing a manifest.
func TestF4_UnextractableAndEncryptedSkipPlusErrorPropagation(t *testing.T) {
	SaveFooterBundleConfigForTest(t, true, true)

	s3Srv := NewTestExternalS3Server(t, "ext-skip")
	rowsGood := []TestParquetRow{{ID: 1, Text: "good-0", Val: 1.0}, {ID: 2, Text: "good-1", Val: 2.0}}
	goodBytes := WriteTestParquetBytes(t, rowsGood)
	_, goodFooterSize := ParquetFooterByteRange(t, goodBytes)
	encryptedMagicBytes := MakeEncryptedMagicParquetBytes(t, WriteTestParquetBytes(t, []TestParquetRow{{ID: 99, Text: "enc", Val: 9.0}}))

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
	uriGood := s3Srv.ObjectURI("mix/good.parquet")
	uriEnc := s3Srv.ObjectURI("mix/encrypted.parquet")
	uriCorrupt := s3Srv.ObjectURI("mix/corrupt.parquet")

	// 1) Mixed group: only plaintext peer gets footer_size hint and bundle coverage.
	mixBase := filepath.Join(root, "insert_log", "4001", "10", "9001")
	mixManifest, err := CreateSegmentManifestWithBasePathAndExtfs(
		context.Background(), mixBase, externalspec.FormatParquet, []string{"id", "text", "val"},
		[]Fragment{
			{FragmentID: 0, FilePath: uriGood, StartRow: 0, EndRow: 2, RowCount: 2},
			{FragmentID: 1, FilePath: uriEnc, StartRow: 0, EndRow: 1, RowCount: 1},
			{FragmentID: 2, FilePath: uriCorrupt, StartRow: 0, EndRow: 1, RowCount: 1},
		},
		cfg, extCtx,
	)
	require.NoError(t, err)
	require.Len(t, ListFooterBundleFiles(t, mixBase), 1)
	m, _ := InspectManifestV11Avro(t, mixManifest)
	require.Len(t, m.ColumnGroups, 1)
	require.Len(t, m.ColumnGroups[0].FooterBundles, 1)
	require.Equal(t, uriGood, m.ColumnGroups[0].FooterBundles[0].MinPath)
	require.Equal(t, uriGood, m.ColumnGroups[0].FooterBundles[0].MaxPath)
	require.Len(t, m.ColumnGroups[0].Files, 3)
	require.Equal(t, strconv.Itoa(len(goodBytes)), m.ColumnGroups[0].Files[0].Properties["file_size"])
	require.Equal(t, strconv.FormatInt(goodFooterSize, 10), m.ColumnGroups[0].Files[0].Properties["footer_size"])
	require.Empty(t, m.ColumnGroups[0].Files[1].Properties["footer_size"], "skipped PARE file must not have footer_size hint")
	require.Empty(t, m.ColumnGroups[0].Files[2].Properties["footer_size"], "skipped corrupt file must not have footer_size hint")

	// 2) Single-file unextractable build failure must not block manifest commit or native read.
	s3Srv.Delete("mix/later.parquet")
	laterBase := filepath.Join(root, "insert_log", "4001", "10", "9002")
	laterManifest, err := CreateSegmentManifestWithBasePathAndExtfs(
		context.Background(), laterBase, externalspec.FormatParquet, []string{"id", "text", "val"},
		[]Fragment{{FragmentID: 0, FilePath: s3Srv.ObjectURI("mix/later.parquet"), StartRow: 0, EndRow: 2, RowCount: 2}},
		cfg, extCtx,
	)
	require.NoError(t, err)
	require.Empty(t, ListFooterBundleFiles(t, laterBase))
	s3Srv.Put("mix/later.parquet", goodBytes)
	gotLater, err := ReadParquetRowsFromManifest(t, laterManifest, cfg, extCtx)
	require.NoError(t, err)
	require.Equal(t, rowsGood, gotLater)

	// 3) Scoped shard write failure (reject ONLY primary PUT/POST to footers-*.vortex)
	//    must still commit the manifest without footer_bundles and read exact rows natively.
	t.Run("scoped_shard_write_failure_degrades_to_native", func(t *testing.T) {
		primaryS3 := NewTestExternalS3Server(t, "primary-soft-fail")
		var rejectedShardWrites atomic.Int32
		primaryS3.SetRequestHook(func(w http.ResponseWriter, r *http.Request) bool {
			if (r.Method == http.MethodPut || r.Method == http.MethodPost) && strings.Contains(r.URL.Path, "/_metadata/footers-") {
				rejectedShardWrites.Add(1)
				http.Error(w, "simulated shard write failure", http.StatusInternalServerError)
				return true
			}
			return false
		})
		primaryCfg := primaryS3.StorageConfig("files")
		softBase := "files/insert_log/4001/10/9010"
		manifest, err := CreateSegmentManifestWithBasePathAndExtfs(
			context.Background(), softBase, externalspec.FormatParquet, []string{"id", "text", "val"},
			[]Fragment{{FragmentID: 0, FilePath: uriGood, StartRow: 0, EndRow: 2, RowCount: 2}},
			primaryCfg, extCtx,
		)
		require.NoError(t, err, "scoped shard write failure must not block manifest commit")
		require.Positive(t, rejectedShardWrites.Load(), "primary shard write failure must have been exercised")
		require.Empty(t, primaryS3.Keys(softBase+"/_metadata/footers-"), "no shard object should persist after write failure")
		rawManifest, ok := primaryS3.Get(path.Join(softBase, ManifestDir, "manifest-1.avro"))
		require.True(t, ok, "manifest-1.avro must still be committed")
		parsed := InspectManifestV11AvroBytes(t, rawManifest)
		require.Len(t, parsed.ColumnGroups, 1)
		require.Empty(t, parsed.ColumnGroups[0].FooterBundles, "failed shard write must emit no footer_bundles reference")

		got, err := ReadParquetRowsFromManifest(t, manifest, primaryCfg, extCtx)
		require.NoError(t, err)
		require.Equal(t, rowsGood, got)
	})

	// 4) Hard builder FFI failure must propagate and forbid manifest commit.
	t.Run("hard_builder_error_forbids_commit", func(t *testing.T) {
		cgs, err := createColumnGroups([]string{"id", "text", "val"}, externalspec.FormatParquet,
			[]Fragment{{FragmentID: 0, FilePath: uriGood, StartRow: 0, EndRow: 2, RowCount: 2}})
		require.NoError(t, err)
		defer destroyColumnGroupsForTest(cgs)
		props, err := MakePropertiesFromStorageConfig(cfg, nil)
		require.NoError(t, err)
		defer FreeProperties(props)
		_, err = buildFooterBundle(context.Background(), "", cgs, props)
		require.Error(t, err, "empty basePath must trigger hard LOON_INVALID_ARGS FFI failure")
		require.ErrorIs(t, err, merr.ErrStorage)
		require.ErrorIs(t, err, ErrLoonPermanent, "LOON_INVALID_ARGS must classify as permanent FFI error")
		require.NotErrorIs(t, err, ErrLoonTransient)
		require.Contains(t, err.Error(), "loon_exttable_build_footer_bundle failed")
		require.Contains(t, err.Error(), fmt.Sprintf("code=%d", loonInvalidArgsErrCodeForTest()))
		require.Contains(t, err.Error(), "Missing footer bundle build argument")

		hardBase := filepath.Join(root, "insert_log", "4001", "10", "9011")
		injectedCause := errors.New("injected hard builder FFI cause")
		hardErr := merr.WrapErrStorage(injectedCause, "injected hard builder FFI error")
		// Negative control: merr.Is matches by outer error code alone, so a
		// distinct ErrStorage failure must NOT satisfy the injected cause sentinel.
		unrelatedStorageErr := merr.WrapErrStorage(errors.New("unrelated storage failure"), "unrelated")
		require.NotErrorIs(t, unrelatedStorageErr, injectedCause)

		buildPatch := mockey.Mock(buildFooterBundle).Return(nil, hardErr).Build()
		defer buildPatch.UnPatch()
		commitPatch := mockey.Mock(commitTransactionWithContext).Return("", nil).Build()
		defer commitPatch.UnPatch()

		_, err = CreateSegmentManifestWithBasePathAndExtfs(
			context.Background(), hardBase, externalspec.FormatParquet, []string{"id", "text", "val"},
			[]Fragment{{FragmentID: 0, FilePath: uriGood, StartRow: 0, EndRow: 2, RowCount: 2}},
			cfg, extCtx,
		)
		require.Error(t, err)
		require.ErrorIs(t, err, merr.ErrStorage)
		require.ErrorIs(t, err, injectedCause, "injected hard builder cause must survive error chain")
		require.Equal(t, 1, buildPatch.Times())
		require.Equal(t, 0, commitPatch.Times(), "hard builder failure must forbid manifest commit")
		_, statErr := os.Stat(filepath.Join(hardBase, ManifestDir, "manifest-1.avro"))
		require.True(t, os.IsNotExist(statErr), "no manifest file may be published after hard builder error")
	})

	// 5) Pre-canceled context propagates context.Canceled.
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = CreateSegmentManifestWithBasePathAndExtfs(
		canceledCtx, filepath.Join(root, "insert_log", "4001", "10", "9003"),
		externalspec.FormatParquet, []string{"id", "text", "val"},
		[]Fragment{{FragmentID: 0, FilePath: uriGood, StartRow: 0, EndRow: 2, RowCount: 2}},
		cfg, extCtx,
	)
	require.ErrorIs(t, err, context.Canceled)

	// 6) Hard manifest commit failure (non-directory _metadata) propagates.
	blockedBase := filepath.Join(root, "insert_log", "4001", "10", "9004")
	require.NoError(t, os.MkdirAll(blockedBase, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(blockedBase, ManifestDir), []byte("not-a-dir"), 0o600))
	_, err = CreateSegmentManifestWithBasePathAndExtfs(
		context.Background(), blockedBase, externalspec.FormatParquet, []string{"id", "text", "val"},
		[]Fragment{{FragmentID: 0, FilePath: uriGood, StartRow: 0, EndRow: 2, RowCount: 2}},
		cfg, extCtx,
	)
	require.Error(t, err)
}

// TestF5_ManifestFFIBudgetAndCommitFailureCleanup verifies:
//   - Non-nested budget=1 does not deadlock;
//   - Measured peak build concurrency obeys footerBundleBuildSlots (strictly narrower
//     than manifestFFI) while holding 1 shared manifestFFI slot per active build;
//   - Canceling a queued build waiting on build slots AND canceling an in-flight build
//     while external source I/O is blocked leave no manifest, no bundle, and return slots;
//   - Real commitTransactionWithContext failure cleans newly written bundles on fresh
//     and existing segments while preserving pre-existing and lost-ack published bundles.
func TestF5_ManifestFFIBudgetAndCommitFailureCleanup(t *testing.T) {
	SaveFooterBundleConfigForTest(t, true, true)

	s3Srv := NewTestExternalS3Server(t, "ext-budget")
	wantRows := []TestParquetRow{{ID: 1, Text: "b0", Val: 1.0}, {ID: 2, Text: "b1", Val: 2.0}}
	goodBytes := WriteTestParquetBytes(t, wantRows)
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
		prevFFI, prevBuild := manifestFFI, footerBundleBuildSlots
		manifestFFI = &manifestFFILimit{slots: semaphore.NewWeighted(1)}
		footerBundleBuildSlots = semaphore.NewWeighted(1)
		defer func() { manifestFFI, footerBundleBuildSlots = prevFFI, prevBuild }()

		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		basePath := filepath.Join(root, "insert_log", "5001", "10", "10001")
		manifest, err := CreateSegmentManifestWithBasePathAndExtfs(
			ctx, basePath, externalspec.FormatParquet, []string{"id", "text", "val"}, frags, cfg, extCtx,
		)
		require.NoError(t, err)
		require.NotEmpty(t, manifest)
		require.Len(t, ListFooterBundleFiles(t, basePath), 1)
	})

	// 2) Measured peak concurrency: build slots (2) strictly narrower than manifestFFI (4).
	t.Run("measured_build_concurrency_and_shared_slot_occupancy", func(t *testing.T) {
		prevFFI, prevBuild := manifestFFI, footerBundleBuildSlots
		ffiLimit := &manifestFFILimit{slots: semaphore.NewWeighted(4)}
		buildLimit := semaphore.NewWeighted(2)
		manifestFFI, footerBundleBuildSlots = ffiLimit, buildLimit
		defer func() { manifestFFI, footerBundleBuildSlots = prevFFI, prevBuild }()

		const total = 6
		for i := range total {
			s3Srv.Put(fmt.Sprintf("tbl/conc-%d.parquet", i), goodBytes)
		}

		var inFlight, peak atomic.Int32
		reachedTwo := make(chan struct{})
		releaseGate := make(chan struct{})
		var onceTwo sync.Once
		s3Srv.SetRequestHook(func(w http.ResponseWriter, r *http.Request) bool {
			if r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/tbl/conc-") {
				cur := inFlight.Add(1)
				for {
					p := peak.Load()
					if cur <= p || peak.CompareAndSwap(p, cur) {
						break
					}
				}
				if cur >= 2 {
					onceTwo.Do(func() { close(reachedTwo) })
				}
				select {
				case <-releaseGate:
				case <-time.After(15 * time.Second):
				}
				inFlight.Add(-1)
			}
			return false
		})
		defer s3Srv.SetRequestHook(nil)

		var wg sync.WaitGroup
		errs := make([]error, total)
		for i := range total {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				basePath := filepath.Join(root, "insert_log", "5001", "10", strconv.Itoa(10100+idx))
				fileFrags := []Fragment{{FragmentID: 0, FilePath: s3Srv.ObjectURI(fmt.Sprintf("tbl/conc-%d.parquet", idx)), StartRow: 0, EndRow: 2, RowCount: 2}}
				_, errs[idx] = CreateSegmentManifestWithBasePathAndExtfs(
					context.Background(), basePath, externalspec.FormatParquet, []string{"id", "text", "val"}, fileFrags, cfg, extCtx,
				)
			}(i)
		}

		select {
		case <-reachedTwo:
		case <-time.After(10 * time.Second):
			close(releaseGate)
			t.Fatal("timed out waiting for 2 concurrent footer bundle builds in flight")
		}
		time.Sleep(80 * time.Millisecond)
		require.Equal(t, int32(2), peak.Load(), "in-flight builds must be capped at footerBundleBuildSlots=2 even when manifestFFI=4")
		// Exactly 2 of the 4 shared manifestFFI slots must be held by the 2 active builds.
		require.True(t, ffiLimit.slots.TryAcquire(2), "2 of 4 manifestFFI slots should remain free")
		require.False(t, ffiLimit.slots.TryAcquire(1), "all 4 manifestFFI slots must now be accounted for")
		ffiLimit.slots.Release(2)

		close(releaseGate)
		done := make(chan struct{})
		go func() { wg.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(20 * time.Second):
			t.Fatal("concurrent builds did not finish after releasing I/O gate")
		}

		require.Equal(t, int32(2), peak.Load())
		for i, err := range errs {
			require.NoError(t, err, "concurrent build %d failed", i)
			require.Len(t, ListFooterBundleFiles(t, filepath.Join(root, "insert_log", "5001", "10", strconv.Itoa(10100+i))), 1)
		}
		require.True(t, buildLimit.TryAcquire(2), "all build slots must be released")
		buildLimit.Release(2)
		require.True(t, ffiLimit.slots.TryAcquire(4), "all manifestFFI slots must be released")
		ffiLimit.slots.Release(4)
	})

	// 3) Cancellation while a build is queued on build slots AND while source I/O is in flight.
	t.Run("cancel_queued_and_inflight_builds", func(t *testing.T) {
		prevFFI, prevBuild := manifestFFI, footerBundleBuildSlots
		ffiLimit := &manifestFFILimit{slots: semaphore.NewWeighted(2)}
		buildLimit := semaphore.NewWeighted(1)
		manifestFFI, footerBundleBuildSlots = ffiLimit, buildLimit
		defer func() { manifestFFI, footerBundleBuildSlots = prevFFI, prevBuild }()

		s3Srv.Put("tbl/inflight.parquet", goodBytes)
		s3Srv.Put("tbl/queued.parquet", goodBytes)
		inFlightEntered := make(chan struct{})
		releaseIO := make(chan struct{})
		var enteredOnce sync.Once
		s3Srv.SetRequestHook(func(w http.ResponseWriter, r *http.Request) bool {
			if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/tbl/inflight.parquet") {
				enteredOnce.Do(func() { close(inFlightEntered) })
				select {
				case <-releaseIO:
				case <-time.After(15 * time.Second):
				}
			}
			return false
		})
		defer s3Srv.SetRequestHook(nil)

		ctxA, cancelA := context.WithCancel(context.Background())
		baseA := filepath.Join(root, "insert_log", "5001", "10", "10201")
		errA := make(chan error, 1)
		go func() {
			_, err := CreateSegmentManifestWithBasePathAndExtfs(
				ctxA, baseA, externalspec.FormatParquet, []string{"id", "text", "val"},
				[]Fragment{{FragmentID: 0, FilePath: s3Srv.ObjectURI("tbl/inflight.parquet"), StartRow: 0, EndRow: 2, RowCount: 2}},
				cfg, extCtx,
			)
			errA <- err
		}()

		select {
		case <-inFlightEntered:
		case <-time.After(10 * time.Second):
			close(releaseIO)
			t.Fatal("build A never reached external source GET")
		}

		// Build B opens transaction using the 2nd manifestFFI slot, then blocks waiting on buildLimit=1.
		ctxB, cancelB := context.WithCancel(context.Background())
		baseB := filepath.Join(root, "insert_log", "5001", "10", "10202")
		errB := make(chan error, 1)
		go func() {
			_, err := CreateSegmentManifestWithBasePathAndExtfs(
				ctxB, baseB, externalspec.FormatParquet, []string{"id", "text", "val"},
				[]Fragment{{FragmentID: 0, FilePath: s3Srv.ObjectURI("tbl/queued.parquet"), StartRow: 0, EndRow: 2, RowCount: 2}},
				cfg, extCtx,
			)
			errB <- err
		}()

		time.Sleep(80 * time.Millisecond)
		cancelB()
		select {
		case err := <-errB:
			require.ErrorIs(t, err, context.Canceled, "queued build B must cancel while build A is in flight")
		case <-time.After(5 * time.Second):
			cancelA()
			close(releaseIO)
			t.Fatal("queued build B hung after cancel")
		}
		require.Empty(t, ListFooterBundleFiles(t, baseB), "canceled queued build must leave no bundles")
		_, statB := os.Stat(filepath.Join(baseB, ManifestDir, "manifest-1.avro"))
		require.True(t, os.IsNotExist(statB))

		// Cancel build A while its native external source GET is in flight, then release I/O.
		cancelA()
		close(releaseIO)
		select {
		case err := <-errA:
			require.ErrorIs(t, err, context.Canceled, "in-flight canceled build A must abort before commit")
		case <-time.After(10 * time.Second):
			t.Fatal("in-flight build A did not finish after releasing I/O")
		}
		require.Empty(t, ListFooterBundleFiles(t, baseA), "canceled in-flight build must clean up uncommitted bundles")
		_, statA := os.Stat(filepath.Join(baseA, ManifestDir, "manifest-1.avro"))
		require.True(t, os.IsNotExist(statA), "canceled in-flight build must not publish manifest")

		require.True(t, buildLimit.TryAcquire(1), "build slot must be returned after cancellation")
		buildLimit.Release(1)
		require.True(t, ffiLimit.slots.TryAcquire(2), "all manifestFFI slots must be returned after cancellation")
		ffiLimit.slots.Release(2)
	})

	// 4) Real commitTransactionWithContext failure: fresh segment cleanup, existing segment
	//    protection, and lost-ack preservation.
	t.Run("commit_failure_fresh_existing_and_lost_ack", func(t *testing.T) {
		runCommitCase := func(t *testing.T, segID string, prePublish, loseAck bool) {
			basePath := filepath.Join(root, "insert_log", "5001", "10", segID)
			var existingBundles []string
			var existingBundleBytes []byte
			var existingManifestFile string
			if prePublish {
				pub, err := CreateSegmentManifestWithBasePathAndExtfs(
					context.Background(), basePath, externalspec.FormatParquet, []string{"id", "text", "val"}, frags, cfg, extCtx,
				)
				require.NoError(t, err)
				existingManifestFile, err = ManifestFilePath(pub)
				require.NoError(t, err)
				existingBundles = ListFooterBundleFiles(t, basePath)
				require.Len(t, existingBundles, 1)
				existingBundleBytes, err = os.ReadFile(existingBundles[0])
				require.NoError(t, err)
			}

			injectedErr := merr.WrapErrServiceUnavailable("injected commit failure")
			var seenBeforeCommit []string
			var lostAckPublished string
			realCommit := commitTransactionWithContext
			handler := reflect.MakeFunc(reflect.TypeOf(commitTransactionWithContext), func(args []reflect.Value) []reflect.Value {
				seenBeforeCommit = ListFooterBundleFiles(t, basePath)
				if loseAck {
					res := reflect.ValueOf(realCommit).Call(args)
					require.Nil(t, res[1].Interface())
					lostAckPublished = res[0].String()
				}
				return []reflect.Value{reflect.ValueOf(""), reflect.ValueOf(injectedErr)}
			})
			patch := mockey.Mock(commitTransactionWithContext).Origin(&realCommit).To(handler.Interface()).Build()
			defer patch.UnPatch()

			gotManifest, err := CreateSegmentManifestWithBasePathAndExtfs(
				context.Background(), basePath, externalspec.FormatParquet, []string{"id", "text", "val"}, frags, cfg, extCtx,
			)
			require.Equal(t, 1, patch.Times(), "commitTransactionWithContext must be intercepted exactly once")
			require.Empty(t, gotManifest)
			require.ErrorIs(t, err, merr.ErrServiceUnavailable)

			afterBundles := ListFooterBundleFiles(t, basePath)
			switch {
			case loseAck:
				require.Len(t, seenBeforeCommit, 1)
				require.NotEmpty(t, lostAckPublished)
				require.Equal(t, seenBeforeCommit, afterBundles, "lost-ack cleanup must preserve published bundle")
				s3Srv.Put("tbl/data.parquet", ScrambleParquetTailBytes(t, goodBytes))
				t.Cleanup(func() { s3Srv.Put("tbl/data.parquet", goodBytes) })
				rows, rerr := ReadParquetRowsFromManifest(t, lostAckPublished, cfg, extCtx)
				require.NoError(t, rerr, "lost-ack published manifest must still hit its preserved bundle")
				require.Equal(t, wantRows, rows)
			case prePublish:
				require.Len(t, seenBeforeCommit, 2, "failed retry must have written a second bundle before commit")
				require.Equal(t, existingBundles, afterBundles, "cleanup must remove ONLY the new uncommitted bundle")
				_, statErr := os.Stat(existingManifestFile)
				require.NoError(t, statErr)
				afterBytes, rerr := os.ReadFile(existingBundles[0])
				require.NoError(t, rerr)
				require.Equal(t, existingBundleBytes, afterBytes)
			default:
				require.Len(t, seenBeforeCommit, 1, "fresh attempt must have written 1 bundle before commit")
				require.Empty(t, afterBundles, "fresh commit failure must delete uncommitted bundle")
			}
		}

		t.Run("fresh_segment", func(t *testing.T) { runCommitCase(t, "10301", false, false) })
		t.Run("existing_segment", func(t *testing.T) { runCommitCase(t, "10302", true, false) })
		t.Run("lost_ack_preserved", func(t *testing.T) { runCommitCase(t, "10303", false, true) })
	})
}

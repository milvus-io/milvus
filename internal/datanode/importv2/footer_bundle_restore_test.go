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

package importv2

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/apache/arrow/go/v17/parquet"
	"github.com/apache/arrow/go/v17/parquet/pqarrow"
	"github.com/bytedance/mockey"
	"github.com/iskorotkov/avro/v2/ocf"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/externalspec"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

const (
	restoreWriteKey = "common.storage.footerBundle.writeEnabled"
	restoreReadKey  = "common.storage.footerBundle.readEnabled"
)

type restoreParquetRow struct {
	ID   int64
	Name string
}

func makeRestoreParquetBytes(t *testing.T, rows []restoreParquetRow) []byte {
	t.Helper()
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "name", Type: arrow.BinaryTypes.String, Nullable: false},
	}, nil)
	b := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer b.Release()
	for _, r := range rows {
		b.Field(0).(*array.Int64Builder).Append(r.ID)
		b.Field(1).(*array.StringBuilder).Append(r.Name)
	}
	rec := b.NewRecord()
	defer rec.Release()
	var buf bytes.Buffer
	w, err := pqarrow.NewFileWriter(schema, &buf, parquet.NewWriterProperties(), pqarrow.DefaultWriterProps())
	require.NoError(t, err)
	require.NoError(t, w.Write(rec))
	require.NoError(t, w.Close())
	return buf.Bytes()
}

func restoreParquetFooterStart(t *testing.T, data []byte) int64 {
	t.Helper()
	require.GreaterOrEqual(t, len(data), 12)
	require.Equal(t, "PAR1", string(data[len(data)-4:]))
	footerLen := int64(binary.LittleEndian.Uint32(data[len(data)-8 : len(data)-4]))
	return int64(len(data)) - (footerLen + 8)
}

func zeroRestoreParquetTail(t *testing.T, data []byte) []byte {
	t.Helper()
	footerStart := restoreParquetFooterStart(t, data)
	out := append([]byte(nil), data...)
	for i := footerStart; i < int64(len(out)); i++ {
		out[i] = 0
	}
	return out
}

type restoreS3Req struct {
	method string
	path   string
	rng    string
}

type restoreExtS3 struct {
	srv     *httptest.Server
	bucket  string
	mu      sync.Mutex
	objects map[string][]byte
	reqs    []restoreS3Req
}

func newRestoreExtS3(t *testing.T, bucket string) *restoreExtS3 {
	t.Helper()
	s := &restoreExtS3{bucket: bucket, objects: make(map[string][]byte)}
	s.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		s.reqs = append(s.reqs, restoreS3Req{r.Method, r.URL.Path, r.Header.Get("Range")})
		key := strings.TrimPrefix(r.URL.Path, "/"+s.bucket+"/")
		data, ok := s.objects[key]
		if ok {
			data = append([]byte(nil), data...)
		}
		s.mu.Unlock()
		if r.URL.Path == "/"+s.bucket || r.URL.Path == "/"+s.bucket+"/" {
			w.WriteHeader(http.StatusOK)
			return
		}
		if !ok {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("ETag", fmt.Sprintf(`"%x"`, len(data)))
		http.ServeContent(w, r, path.Base(key), time.Unix(1700000000, 0), bytes.NewReader(data))
	}))
	t.Cleanup(s.srv.Close)
	return s
}

func (s *restoreExtS3) Put(key string, data []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.objects[strings.TrimPrefix(key, "/")] = append([]byte(nil), data...)
}

func (s *restoreExtS3) ResetReqs() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reqs = nil
}

func (s *restoreExtS3) CountHeadAndTailGets(key string, footerStart, fileSize int64) (heads, tailGets int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	target := "/" + s.bucket + "/" + strings.TrimPrefix(key, "/")
	for _, r := range s.reqs {
		if r.path != target {
			continue
		}
		if r.method == http.MethodHead {
			heads++
			continue
		}
		if r.method != http.MethodGet {
			continue
		}
		if r.rng == "" {
			tailGets++
			continue
		}
		spec := strings.TrimPrefix(r.rng, "bytes=")
		parts := strings.SplitN(spec, "-", 2)
		if len(parts) != 2 || parts[0] == "" {
			tailGets++
			continue
		}
		start, err1 := strconv.ParseInt(parts[0], 10, 64)
		end := fileSize - 1
		if parts[1] != "" {
			if parsed, err2 := strconv.ParseInt(parts[1], 10, 64); err2 == nil {
				end = parsed
			}
		}
		if err1 != nil || start >= footerStart || end >= footerStart {
			tailGets++
		}
	}
	return heads, tailGets
}

func (s *restoreExtS3) HostPort() string { return strings.TrimPrefix(s.srv.URL, "http://") }
func (s *restoreExtS3) SourceURI(prefix string) string {
	return fmt.Sprintf("s3://%s/%s/", s.bucket, strings.Trim(prefix, "/"))
}
func (s *restoreExtS3) ObjectURI(key string) string {
	return fmt.Sprintf("s3://%s/%s/%s", s.HostPort(), s.bucket, strings.TrimPrefix(key, "/"))
}
func (s *restoreExtS3) Spec() string {
	return fmt.Sprintf(
		`{"format":"parquet","extfs":{"endpoint_url":%q,"cloud_provider":"minio","region":"us-east-1","access_key_id":"ak","access_key_value":"sk","use_virtual_host":"false"}}`,
		s.srv.URL,
	)
}

func listRestoreBundles(t *testing.T, basePath string) []string {
	t.Helper()
	entries, err := os.ReadDir(filepath.Join(basePath, packed.ManifestDir))
	if os.IsNotExist(err) {
		return nil
	}
	require.NoError(t, err)
	var out []string
	for _, e := range entries {
		if !e.IsDir() && strings.HasPrefix(e.Name(), "footers-") && strings.HasSuffix(e.Name(), ".vortex") {
			out = append(out, filepath.Join(basePath, packed.ManifestDir, e.Name()))
		}
	}
	sort.Strings(out)
	return out
}

func readRestoredRows(
	t *testing.T,
	manifestPath string,
	cfg *indexpb.StorageConfig,
	ext packed.ExternalReaderContext,
) ([]restoreParquetRow, error) {
	t.Helper()
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "name", Type: arrow.BinaryTypes.String, Nullable: false},
	}, nil)
	reader, err := packed.NewFFIPackedReader(manifestPath, schema, []string{"id", "name"}, 64*1024*1024, cfg, nil, ext)
	if err != nil {
		return nil, err
	}
	defer reader.Close()
	var rows []restoreParquetRow
	for {
		rec, rerr := reader.ReadNext()
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			return nil, rerr
		}
		if rec == nil {
			break
		}
		ids := rec.Column(0).(*array.Int64)
		names := rec.Column(1).(*array.String)
		for i := 0; i < int(rec.NumRows()); i++ {
			rows = append(rows, restoreParquetRow{ID: ids.Value(i), Name: names.Value(i)})
		}
		rec.Release()
	}
	return rows, nil
}

// TestF6_RestoreExternalPinnedManifestCopiesBundleAndPreservesOptimization verifies:
//   - Snapshot restore enumerates the pinned revision through the native handle path
//     (packed.ReadManifestFiles) and copies segment-owned _metadata/footers-*.vortex
//     to the target segment base path;
//   - External source URIs are NEVER copied and remain intact in the target manifest;
//   - ColumnFiles and buildCopiedV3SegmentStats are NOT polluted by footer bundles;
//   - After deleting the source segment and zeroing the external Parquet file's tail,
//     reading the restored target segment succeeds with exact rows and 0 HEAD / 0 tail GET
//     (positive optimization preservation proof), while readEnabled=false bypasses it;
//   - Copy failure policy and path ownership validation remain strictly enforced.
func TestF6_RestoreExternalPinnedManifestCopiesBundleAndPreservesOptimization(t *testing.T) {
	paramtable.Init()
	pt := paramtable.Get()
	require.NoError(t, initcore.InitStorageRuntime())
	initcore.SetupCoreConfigChangelCallback()
	initcore.RegisterArrowReaderConfigWatchers(pt, "restore-footer-bundle-test")
	initcore.RegisterLoonReaderConfigWatchers(pt, "restore-footer-bundle-test")
	origWrite := pt.GetWithDefault(restoreWriteKey, "")
	origRead := pt.GetWithDefault(restoreReadKey, "")
	t.Cleanup(func() {
		if origWrite == "" {
			_ = pt.Reset(restoreWriteKey)
		} else {
			_ = pt.Save(restoreWriteKey, origWrite)
		}
		if origRead == "" {
			_ = pt.Reset(restoreReadKey)
		} else {
			_ = pt.Save(restoreReadKey, origRead)
		}
		_ = initcore.InitArrowReaderConfig(pt)
	})
	require.NoError(t, pt.Save(restoreWriteKey, "true"))
	require.NoError(t, pt.Save(restoreReadKey, "true"))
	require.NoError(t, initcore.InitArrowReaderConfig(pt))

	ctx := context.Background()
	s3Srv := newRestoreExtS3(t, "restore-lake")
	wantRows := []restoreParquetRow{
		{ID: 10, Name: "restore-row-0"},
		{ID: 20, Name: "restore-row-1"},
		{ID: 30, Name: "restore-row-2"},
	}
	parquetBytes := makeRestoreParquetBytes(t, wantRows)
	const dataKey = "ext/part-0.parquet"
	s3Srv.Put(dataKey, parquetBytes)
	externalURI := s3Srv.ObjectURI(dataKey)
	footerStart := restoreParquetFooterStart(t, parquetBytes)

	root := t.TempDir()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: root, BucketName: root}
	sourceBase := path.Join(root, "insert_log/100/10/1")
	sourceExt := packed.ExternalSpecContext{
		CollectionID: 100,
		Source:       s3Srv.SourceURI("ext"),
		Spec:         s3Srv.Spec(),
	}

	pinnedManifest, err := packed.CreateSegmentManifestWithBasePathAndExtfs(
		ctx,
		sourceBase,
		externalspec.FormatParquet,
		[]string{"id", "name"},
		[]packed.Fragment{{FragmentID: 0, FilePath: externalURI, StartRow: 0, EndRow: 3, RowCount: 3}},
		cfg,
		sourceExt,
	)
	require.NoError(t, err)
	sourceBundles := listRestoreBundles(t, sourceBase)
	require.Len(t, sourceBundles, 1, "source external segment must have 1 footer bundle")
	sourceBundleName := filepath.Base(sourceBundles[0])
	sourceBundleBytes, err := os.ReadFile(sourceBundles[0])
	require.NoError(t, err)

	// Advance source segment to revision 2 with an unreferenced file to prove Restore
	// reads ONLY the pinned revision (ver=1) and never walks the segment directory.
	orphanStat := path.Join(sourceBase, "_stats/unreferenced")
	require.NoError(t, cm.Write(ctx, orphanStat, []byte("unreferenced-v2")))
	_, err = packed.CommitManifestUpdates(pinnedManifest, cfg, &packed.ManifestUpdates{
		Stats: []packed.StatEntry{{Key: "text_index.100", Files: []string{orphanStat}}},
	})
	require.NoError(t, err)

	// Block WalkWithPrefix to guarantee pinned manifest enumeration (no LIST fallback).
	defer mockey.Mock((*storage.LocalChunkManager).WalkWithPrefix).Return(merr.ErrServiceInternal).Build().UnPatch()

	var copiedSources []string
	targetStore := newCopySegmentStoreMock(t, func(ctx context.Context, _, src, _, dst string) error {
		copiedSources = append(copiedSources, src)
		data, rerr := cm.Read(ctx, src)
		if rerr != nil {
			return rerr
		}
		return cm.Write(ctx, dst, data)
	})

	source := &datapb.CopySegmentSource{
		CollectionId:         100,
		PartitionId:          10,
		SegmentId:            1,
		StorageVersion:       storage.StorageV3,
		ManifestPath:         pinnedManifest,
		IsExternalCollection: true,
		NumOfRows:            3,
		InsertBinlogs:        []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{EntriesNum: 3}}}},
	}
	target := &datapb.CopySegmentTarget{
		CollectionId:   200,
		PartitionId:    20,
		SegmentId:      2,
		TargetRootPath: root,
	}

	result, copied, err := CopySegmentAndIndexFiles(ctx, make(chan struct{}, 2), cm, cfg, cfg, targetStore, "", "", source, target, nil)
	require.NoError(t, err)
	assert.Nil(t, result.GetStats(), "external collection restore must not synthesize native V3 stats")

	targetBase := path.Join(root, "insert_log/200/20/2")
	targetManifestObj, err := packed.ManifestFilePath(result.GetManifestPath())
	require.NoError(t, err)
	targetBundleObj := path.Join(targetBase, packed.ManifestDir, sourceBundleName)

	// Verify exact copied objects: manifest + footer bundle ONLY (no external URI, no v2 orphan).
	require.ElementsMatch(t, []string{targetManifestObj, targetBundleObj}, copied,
		"restore must copy pinned manifest and segment-owned footer bundle only")
	for _, src := range copiedSources {
		require.NotEqual(t, externalURI, src, "restore must never copy external source URIs")
		require.False(t, strings.Contains(src, "://"), "restore must not copy scheme-bearing external URIs: %s", src)
	}

	gotTargetBundleBytes, err := os.ReadFile(targetBundleObj)
	require.NoError(t, err)
	require.Equal(t, sourceBundleBytes, gotTargetBundleBytes)

	// Verify native handle inventory (packed.ReadManifestFiles) on restored segment does NOT pollute ColumnFiles/stats.
	restoredInv, err := packed.ReadManifestFiles(ctx, result.GetManifestPath(), cfg)
	require.NoError(t, err)
	require.Equal(t, []string{externalURI}, restoredInv.ColumnFiles,
		"restored manifest ColumnFiles must contain only external data file, not footer bundle")
	v3Stats := buildCopiedV3SegmentStats(restoredInv, map[string]int64{
		externalURI:     int64(len(parquetBytes)),
		targetBundleObj: int64(len(sourceBundleBytes)),
	})
	require.NotNil(t, v3Stats)
	require.Equal(t, int64(1), v3Stats.GetInsertBinlogCount(),
		"footer bundle must not pollute InsertBinlogCount")

	// Remove the entire source segment directory and tail-scramble the external Parquet file on S3!
	require.NoError(t, os.RemoveAll(sourceBase))
	s3Srv.Put(dataKey, zeroRestoreParquetTail(t, parquetBytes))
	s3Srv.ResetReqs()

	targetExt := packed.ExternalReaderContext{
		CollectionID: 200,
		Source:       s3Srv.SourceURI("ext"),
		Spec:         s3Srv.Spec(),
	}
	gotRows, err := readRestoredRows(t, result.GetManifestPath(), cfg, targetExt)
	require.NoError(t, err, "restored target segment must hit its copied footer bundle even with source deleted and tail scrambled")
	require.Equal(t, wantRows, gotRows)

	heads, tailGets := s3Srv.CountHeadAndTailGets(dataKey, footerStart, int64(len(parquetBytes)))
	require.Zero(t, heads, "restored target bundle hit must issue 0 HEAD requests")
	require.Zero(t, tailGets, "restored target bundle hit must issue 0 tail-footer GET requests")

	targetSchema := &schemapb.CollectionSchema{
		Name:           "restored_ext",
		ExternalSource: targetExt.Source,
		ExternalSpec:   targetExt.Spec,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true, ExternalField: "id"},
			{FieldID: 101, Name: "name", DataType: schemapb.DataType_VarChar, ExternalField: "name"},
		},
	}
	sizes, err := packed.SampleExternalFieldSizes(result.GetManifestPath(), 3, 200, targetExt.Source, targetExt.Spec, targetSchema, cfg)
	require.NoError(t, err, "sampling restored target segment must hit copied footer bundle")
	require.Positive(t, sizes["id"])

	// Kill-switch bypass on restored segment must fail on the tail-scrambled file.
	require.NoError(t, pt.Save(restoreReadKey, "false"))
	require.NoError(t, initcore.InitArrowReaderConfig(pt))
	_, err = readRestoredRows(t, result.GetManifestPath(), cfg, targetExt)
	require.Error(t, err, "readEnabled=false must bypass copied footer bundle on restored segment")
}

// TestF6_RestoreFooterBundleCopyFailureAndPathOwnership verifies:
//   - Copy failure on a segment-owned footer bundle fails the segment restore
//     (preserving existing copy failure policy);
//   - Out-of-ownership / traversal footer bundle paths are rejected with ErrDataIntegrity.
func TestF6_RestoreFooterBundleCopyFailureAndPathOwnership(t *testing.T) {
	paramtable.Init()
	pt := paramtable.Get()
	origWrite := pt.GetWithDefault(restoreWriteKey, "")
	t.Cleanup(func() {
		if origWrite == "" {
			_ = pt.Reset(restoreWriteKey)
		} else {
			_ = pt.Save(restoreWriteKey, origWrite)
		}
	})
	require.NoError(t, pt.Save(restoreWriteKey, "true"))

	ctx := context.Background()
	root := t.TempDir()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: root, BucketName: root}

	// 1) Copy failure on footer bundle must fail CopySegmentAndIndexFiles.
	t.Run("bundle_copy_error_fails_restore", func(t *testing.T) {
		s3Srv := newRestoreExtS3(t, "fail-lake")
		s3Srv.Put("ext/a.parquet", makeRestoreParquetBytes(t, []restoreParquetRow{{ID: 1, Name: "a"}}))
		sourceBase := path.Join(root, "insert_log/100/10/11")
		manifest, err := packed.CreateSegmentManifestWithBasePathAndExtfs(
			ctx, sourceBase, externalspec.FormatParquet, []string{"id", "name"},
			[]packed.Fragment{{FragmentID: 0, FilePath: s3Srv.ObjectURI("ext/a.parquet"), StartRow: 0, EndRow: 1, RowCount: 1}},
			cfg,
			packed.ExternalSpecContext{CollectionID: 100, Source: s3Srv.SourceURI("ext"), Spec: s3Srv.Spec()},
		)
		require.NoError(t, err)
		require.Len(t, listRestoreBundles(t, sourceBase), 1)

		failingStore := newCopySegmentStoreMock(t, func(ctx context.Context, _, src, _, dst string) error {
			if strings.Contains(filepath.Base(src), "footers-") {
				return merr.ErrServiceUnavailable
			}
			data, rerr := cm.Read(ctx, src)
			if rerr != nil {
				return rerr
			}
			return cm.Write(ctx, dst, data)
		})
		source := &datapb.CopySegmentSource{
			CollectionId: 100, PartitionId: 10, SegmentId: 11,
			StorageVersion: storage.StorageV3, ManifestPath: manifest, IsExternalCollection: true, NumOfRows: 1,
		}
		target := &datapb.CopySegmentTarget{CollectionId: 200, PartitionId: 20, SegmentId: 22, TargetRootPath: root}
		_, _, err = CopySegmentAndIndexFiles(ctx, make(chan struct{}, 2), cm, cfg, cfg, failingStore, "", "", source, target, nil)
		require.ErrorIs(t, err, merr.ErrServiceUnavailable,
			"failure copying segment-owned footer bundle must propagate under existing copy failure policy")
	})

	// 2) Path ownership: a manifest referencing a footer bundle outside segment ownership
	//    (parent traversal escaping basePath) must be rejected with ErrDataIntegrity.
	t.Run("out_of_ownership_bundle_path_rejected", func(t *testing.T) {
		const schemaV11 = `{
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
		type emptyManifest struct {
			ColumnGroups []colGroup          `avro:"column_groups"`
			DeltaLogs    []struct{}          `avro:"delta_logs"`
			Stats        map[string]struct{} `avro:"stats"`
			Indexes      []struct{}          `avro:"indexes"`
			LobFiles     []struct{}          `avro:"lob_files"`
		}
		badBase := path.Join(root, "insert_log/100/10/12")
		manifestObj := path.Join(badBase, packed.ManifestDir, "manifest-1.avro")
		var buf bytes.Buffer
		enc, err := ocf.NewEncoder(schemaV11, &buf)
		require.NoError(t, err)
		require.NoError(t, enc.Encode(emptyManifest{
			ColumnGroups: []colGroup{{
				Columns: []string{"id"},
				Format:  "parquet",
				Files:   []cgFile{{Path: "s3://lake/table/part-0.parquet", StartIndex: 0, EndIndex: 1}},
				FooterBundles: []bundleInfo{{
					Path:          "../../../../999/10/99/_metadata/footers-foreign.vortex",
					FileSize:      128,
					MinPath:       "s3://lake/table/part-0.parquet",
					MaxPath:       "s3://lake/table/part-0.parquet",
					FormatVersion: "1",
					Encoding:      "raw_tail_v1",
				}},
			}},
			DeltaLogs: []struct{}{},
			Stats:     map[string]struct{}{},
			Indexes:   []struct{}{},
			LobFiles:  []struct{}{},
		}))
		require.NoError(t, enc.Flush())
		require.NoError(t, cm.Write(ctx, manifestObj, buf.Bytes()))

		source := &datapb.CopySegmentSource{
			CollectionId: 100, PartitionId: 10, SegmentId: 12,
			StorageVersion: storage.StorageV3, ManifestPath: packed.MarshalManifestPath(badBase, 1),
			IsExternalCollection: true, NumOfRows: 1,
		}
		target := &datapb.CopySegmentTarget{CollectionId: 200, PartitionId: 20, SegmentId: 23, TargetRootPath: root}
		plan, err := prepareSegmentCopy(ctx, cm, cfg, source, target)
		require.Error(t, err, "out-of-ownership footer bundle path must be rejected")
		require.Nil(t, plan)
	})
}

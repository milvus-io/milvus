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

package external

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/xml"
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
	"github.com/iskorotkov/avro/v2/ocf"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/externalspec"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

const (
	extFooterBundleWriteKey = "common.storage.footerBundle.writeEnabled"
	extFooterBundleReadKey  = "common.storage.footerBundle.readEnabled"
)

type extAvroManifestV11 struct {
	ColumnGroups []extAvroColumnGroupV11 `avro:"column_groups"`
}

type extAvroColumnGroupV11 struct {
	Columns       []string                 `avro:"columns"`
	Format        string                   `avro:"format"`
	FooterBundles []extAvroFooterBundleV11 `avro:"footer_bundles"`
}

type extAvroFooterBundleV11 struct {
	Path          string `avro:"path"`
	FileSize      int64  `avro:"file_size"`
	MinPath       string `avro:"min_path"`
	MaxPath       string `avro:"max_path"`
	FormatVersion string `avro:"format_version"`
	Encoding      string `avro:"encoding"`
}

func decodeExtManifestV11(t *testing.T, manifestPath string) extAvroManifestV11 {
	t.Helper()
	objPath, err := packed.ManifestFilePath(manifestPath)
	require.NoError(t, err)
	raw, err := os.ReadFile(objPath)
	require.NoError(t, err)
	dec, err := ocf.NewDecoder(bytes.NewReader(raw))
	require.NoError(t, err)
	var m extAvroManifestV11
	require.True(t, dec.HasNext())
	require.NoError(t, dec.Decode(&m))
	return m
}

func findSegmentFooterBundles(t *testing.T, basePath string) []string {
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

func configureFooterBundleSwitches(t *testing.T, writeEnabled, readEnabled bool) {
	t.Helper()
	paramtable.Init()
	pt := paramtable.Get()
	require.NoError(t, initcore.InitStorageRuntime())
	initcore.SetupCoreConfigChangelCallback()
	initcore.RegisterArrowReaderConfigWatchers(pt, "datanode-external-footer-bundle-test")
	initcore.RegisterLoonReaderConfigWatchers(pt, "datanode-external-footer-bundle-test")

	origWrite := pt.GetWithDefault(extFooterBundleWriteKey, "")
	origRead := pt.GetWithDefault(extFooterBundleReadKey, "")
	t.Cleanup(func() {
		if origWrite == "" {
			_ = pt.Reset(extFooterBundleWriteKey)
		} else {
			_ = pt.Save(extFooterBundleWriteKey, origWrite)
		}
		if origRead == "" {
			_ = pt.Reset(extFooterBundleReadKey)
		} else {
			_ = pt.Save(extFooterBundleReadKey, origRead)
		}
		_ = initcore.InitArrowReaderConfig(pt)
	})
	require.NoError(t, pt.Save(extFooterBundleWriteKey, strconv.FormatBool(writeEnabled)))
	require.NoError(t, pt.Save(extFooterBundleReadKey, strconv.FormatBool(readEnabled)))
	require.NoError(t, initcore.InitArrowReaderConfig(pt))
}

type extRow struct {
	ID    int64
	Title string
	Extra int64
}

func buildExtParquetBytes(t *testing.T, rows []extRow) []byte {
	t.Helper()
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "title", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "extra", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
	}, nil)
	b := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer b.Release()
	for _, r := range rows {
		b.Field(0).(*array.Int64Builder).Append(r.ID)
		b.Field(1).(*array.StringBuilder).Append(r.Title)
		b.Field(2).(*array.Int64Builder).Append(r.Extra)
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

func zeroExtParquetTail(t *testing.T, data []byte) []byte {
	t.Helper()
	require.GreaterOrEqual(t, len(data), 12)
	require.Equal(t, "PAR1", string(data[len(data)-4:]))
	footerLen := int64(binary.LittleEndian.Uint32(data[len(data)-8 : len(data)-4]))
	footerStart := int64(len(data)) - (footerLen + 8)
	out := append([]byte(nil), data...)
	for i := footerStart; i < int64(len(out)); i++ {
		out[i] = 0
	}
	return out
}

type extS3Server struct {
	srv     *httptest.Server
	bucket  string
	mu      sync.Mutex
	objects map[string][]byte
	reqs    []struct{ method, path, rng string }
}

func newExtS3Server(t *testing.T, bucket string) *extS3Server {
	t.Helper()
	s := &extS3Server{bucket: bucket, objects: make(map[string][]byte)}
	s.srv = httptest.NewServer(http.HandlerFunc(s.serve))
	t.Cleanup(s.srv.Close)
	return s
}

func (s *extS3Server) Put(key string, data []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.objects[strings.TrimPrefix(key, "/")] = append([]byte(nil), data...)
}

func (s *extS3Server) HostPort() string {
	return strings.TrimPrefix(s.srv.URL, "http://")
}

func (s *extS3Server) SourceURI(prefix string) string {
	return fmt.Sprintf("s3://%s/%s/", s.bucket, strings.Trim(prefix, "/"))
}

func (s *extS3Server) ObjectURI(key string) string {
	return fmt.Sprintf("s3://%s/%s/%s", s.HostPort(), s.bucket, strings.TrimPrefix(key, "/"))
}

func (s *extS3Server) Spec() string {
	return fmt.Sprintf(
		`{"format":"parquet","extfs":{"endpoint_url":%q,"cloud_provider":"minio","region":"us-east-1","access_key_id":"ak","access_key_value":"sk","use_virtual_host":"false"}}`,
		s.srv.URL,
	)
}

func (s *extS3Server) serve(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	s.reqs = append(s.reqs, struct{ method, path, rng string }{r.Method, r.URL.Path, r.Header.Get("Range")})
	s.mu.Unlock()

	bucketPath := "/" + s.bucket
	if r.URL.Path == bucketPath || r.URL.Path == bucketPath+"/" {
		if r.Method == http.MethodHead {
			w.WriteHeader(http.StatusOK)
			return
		}
		prefix := r.URL.Query().Get("prefix")
		type contentItem struct {
			Key          string `xml:"Key"`
			LastModified string `xml:"LastModified"`
			ETag         string `xml:"ETag"`
			Size         int    `xml:"Size"`
			StorageClass string `xml:"StorageClass"`
		}
		type listResult struct {
			XMLName     xml.Name      `xml:"ListBucketResult"`
			Xmlns       string        `xml:"xmlns,attr"`
			Name        string        `xml:"Name"`
			Prefix      string        `xml:"Prefix"`
			KeyCount    int           `xml:"KeyCount"`
			MaxKeys     int           `xml:"MaxKeys"`
			IsTruncated bool          `xml:"IsTruncated"`
			Contents    []contentItem `xml:"Contents"`
		}
		s.mu.Lock()
		var keys []string
		for k := range s.objects {
			if strings.HasPrefix(k, prefix) {
				keys = append(keys, k)
			}
		}
		sort.Strings(keys)
		res := listResult{
			Xmlns:    "http://s3.amazonaws.com/doc/2006-03-01/",
			Name:     s.bucket,
			Prefix:   prefix,
			KeyCount: len(keys),
			MaxKeys:  1000,
		}
		for _, k := range keys {
			res.Contents = append(res.Contents, contentItem{
				Key:          k,
				LastModified: "2026-01-01T00:00:00.000Z",
				ETag:         `"00000000000000000000000000000000"`,
				Size:         len(s.objects[k]),
				StorageClass: "STANDARD",
			})
		}
		s.mu.Unlock()
		w.Header().Set("Content-Type", "application/xml")
		_ = xml.NewEncoder(w).Encode(res)
		return
	}
	if !strings.HasPrefix(r.URL.Path, bucketPath+"/") {
		http.NotFound(w, r)
		return
	}
	key := strings.TrimPrefix(r.URL.Path, bucketPath+"/")
	s.mu.Lock()
	data, ok := s.objects[key]
	if ok {
		data = append([]byte(nil), data...)
	}
	s.mu.Unlock()
	if !ok {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("ETag", fmt.Sprintf(`"%x"`, len(data)))
	http.ServeContent(w, r, path.Base(key), time.Unix(1700000000, 0), bytes.NewReader(data))
}

func makeRefreshSchema(source, spec string, withExtra bool) *schemapb.CollectionSchema {
	fields := []*schemapb.FieldSchema{
		{FieldID: 100, Name: common.VirtualPKFieldName, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "id", DataType: schemapb.DataType_Int64, ExternalField: "id"},
		{FieldID: 102, Name: "title", DataType: schemapb.DataType_VarChar, ExternalField: "title",
			TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: "1024"}}},
	}
	if withExtra {
		fields = append(fields, &schemapb.FieldSchema{
			FieldID: 103, Name: "extra", DataType: schemapb.DataType_Int64, ExternalField: "extra",
		})
	}
	return &schemapb.CollectionSchema{
		Name:           "ext_refresh_footer_bundle",
		ExternalSource: source,
		ExternalSpec:   spec,
		Fields:         fields,
	}
}

func runRefreshTask(
	t *testing.T,
	ctx context.Context,
	taskID, collID, partID int64,
	source, spec string,
	schema *schemapb.CollectionSchema,
	cfg *indexpb.StorageConfig,
	exploreManifestPath string,
	fileCount int64,
	currentSegments []*datapb.SegmentInfo,
	allocBegin int64,
) *RefreshExternalCollectionTask {
	t.Helper()
	req := &datapb.RefreshExternalCollectionTaskRequest{
		TaskID:                 taskID,
		CollectionID:           collID,
		PartitionID:            partID,
		ExternalSource:         source,
		ExternalSpec:           spec,
		Schema:                 schema,
		StorageConfig:          cfg,
		ExploreManifestPath:    exploreManifestPath,
		FileIndexBegin:         0,
		FileIndexEnd:           fileCount,
		CurrentSegments:        currentSegments,
		TargetRowsPerSegment:   2,
		PreAllocatedSegmentIds: &datapb.IDRange{Begin: allocBegin, End: allocBegin + 100},
	}
	task := NewRefreshExternalCollectionTask(ctx, req)
	require.NoError(t, task.PreExecute(ctx))
	require.NoError(t, task.Execute(ctx))
	require.NoError(t, task.PostExecute(ctx))
	return task
}

// TestF3_F5_IncrementalRefreshReuseNoBackfillAndPreserveBundles verifies:
//   - F3: DataNode refresh builds footer bundles ONLY when writeEnabled=true, using
//     the request's ExternalSource/ExternalSpec/CollectionID;
//   - F5: Incremental refresh keeps unchanged old segments WITHOUT backfilling bundles;
//     newly added files get segments WITH bundles; subsequent refreshes keep bundled
//     segments WITHOUT duplicate-building bundles;
//   - F5: Appending columns / updating index & stats preserves existing footer bundles.
func TestF3_F5_IncrementalRefreshReuseNoBackfillAndPreserveBundles(t *testing.T) {
	ctx := context.Background()
	configureFooterBundleSwitches(t, false, true)

	s3Srv := newExtS3Server(t, "refresh-lake")
	file1Bytes := buildExtParquetBytes(t, []extRow{
		{ID: 1, Title: "hello world one", Extra: 11},
		{ID: 2, Title: "hello world two", Extra: 22},
	})
	file2Bytes := buildExtParquetBytes(t, []extRow{
		{ID: 3, Title: "footer bundle three", Extra: 33},
		{ID: 4, Title: "footer bundle four", Extra: 44},
	})
	s3Srv.Put("ds/file1.parquet", file1Bytes)

	root := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: root, BucketName: root}
	const (
		collID = int64(2001)
		partID = int64(20)
	)
	source := s3Srv.SourceURI("ds")
	spec := s3Srv.Spec()

	// Step 1: Initial refresh with writeEnabled=false -> seg1 has NO footer bundle.
	exploreDir1 := filepath.Join(root, "__explore_temp__", "job1")
	require.NoError(t, os.MkdirAll(exploreDir1, 0o755))
	files1, exploreManifest1, err := packed.ExploreFilesReturnManifestPath(
		[]string{"id", "title"}, externalspec.FormatParquet, exploreDir1, source, cfg,
		packed.ExternalSpecContext{CollectionID: collID, Source: source, Spec: spec},
	)
	require.NoError(t, err)
	require.Len(t, files1, 1)

	// Intentionally pass empty schema ExternalSource/ExternalSpec to verify request source/spec win (F3).
	schemaNoSource := makeRefreshSchema("", "", false)
	task1 := runRefreshTask(t, ctx, 1, collID, partID, source, spec, schemaNoSource, cfg, exploreManifest1, 1, nil, 1000)
	require.Len(t, task1.GetUpdatedSegments(), 1)
	seg1 := task1.GetUpdatedSegments()[0]
	seg1Base, _, err := packed.UnmarshalManifestPath(seg1.GetManifestPath())
	require.NoError(t, err)
	require.Empty(t, findSegmentFooterBundles(t, seg1Base), "writeEnabled=false must not build bundle on seg1")

	// Step 2: Enable writeEnabled=true, add file2.parquet, run incremental refresh.
	require.NoError(t, paramtable.Get().Save(extFooterBundleWriteKey, "true"))
	s3Srv.Put("ds/file2.parquet", file2Bytes)
	exploreDir2 := filepath.Join(root, "__explore_temp__", "job2")
	require.NoError(t, os.MkdirAll(exploreDir2, 0o755))
	files2, exploreManifest2, err := packed.ExploreFilesReturnManifestPath(
		[]string{"id", "title"}, externalspec.FormatParquet, exploreDir2, source, cfg,
		packed.ExternalSpecContext{CollectionID: collID, Source: source, Spec: spec},
	)
	require.NoError(t, err)
	require.Len(t, files2, 2)
	require.Empty(t, findSegmentFooterBundles(t, exploreDir2), "temporary explore must never build bundles")

	task2 := runRefreshTask(t, ctx, 2, collID, partID, source, spec, makeRefreshSchema(source, spec, false), cfg, exploreManifest2, 2, []*datapb.SegmentInfo{seg1}, 2000)
	require.Equal(t, []int64{seg1.GetID()}, task2.GetKeptSegmentIDs(), "unchanged seg1 must be reused")
	require.Empty(t, findSegmentFooterBundles(t, seg1Base), "unchanged old seg1 must NOT be backfilled")

	require.Len(t, task2.GetUpdatedSegments(), 1)
	seg2 := task2.GetUpdatedSegments()[0]
	seg2Base, _, err := packed.UnmarshalManifestPath(seg2.GetManifestPath())
	require.NoError(t, err)
	seg2Bundles := findSegmentFooterBundles(t, seg2Base)
	require.Len(t, seg2Bundles, 1, "new seg2 must build a footer bundle when writeEnabled=true")
	seg2ManifestV11 := decodeExtManifestV11(t, seg2.GetManifestPath())
	require.Len(t, seg2ManifestV11.ColumnGroups, 1)
	require.Len(t, seg2ManifestV11.ColumnGroups[0].FooterBundles, 1)
	origBundleInfo := seg2ManifestV11.ColumnGroups[0].FooterBundles[0]

	// Step 3: Repeat incremental refresh with no file changes -> seg2 kept and NOT rebuilt.
	task3 := runRefreshTask(t, ctx, 3, collID, partID, source, spec, makeRefreshSchema(source, spec, false), cfg, exploreManifest2, 2, []*datapb.SegmentInfo{seg1, seg2}, 3000)
	require.ElementsMatch(t, []int64{seg1.GetID(), seg2.GetID()}, task3.GetKeptSegmentIDs())
	require.Empty(t, task3.GetUpdatedSegments())
	require.Equal(t, seg2Bundles, findSegmentFooterBundles(t, seg2Base),
		"reused seg2 must not duplicate-build footer bundles")

	// Step 4: Append an added external field ("extra") -> existing bundle reference must survive.
	frags2, err := packed.ReadFragmentsFromManifest(seg2.GetManifestPath(), cfg, nil)
	require.NoError(t, err)
	patchedManifest, err := packed.AppendSegmentManifestColumns(ctx, seg2.GetManifestPath(), externalspec.FormatParquet, []string{"extra"}, frags2, cfg)
	require.NoError(t, err)
	afterAppend := decodeExtManifestV11(t, patchedManifest)
	foundOrigBundle := false
	for _, cg := range afterAppend.ColumnGroups {
		for _, b := range cg.FooterBundles {
			if b.Path == origBundleInfo.Path {
				foundOrigBundle = true
			}
		}
	}
	require.True(t, foundOrigBundle, "appending external column must preserve existing footer bundle reference")

	// Step 5: Index & stats update via CommitManifestUpdates -> existing bundle reference must survive.
	statFile := filepath.Join(seg2Base, "_stats", "bloom_filter.101", "0")
	require.NoError(t, os.MkdirAll(filepath.Dir(statFile), 0o755))
	require.NoError(t, os.WriteFile(statFile, []byte("bloom"), 0o600))
	idxFile := filepath.Join(seg2Base, "_index", "9001", "1", "index.bin")
	require.NoError(t, os.MkdirAll(filepath.Dir(idxFile), 0o755))
	require.NoError(t, os.WriteFile(idxFile, []byte("idx"), 0o600))

	afterMetaManifest, err := packed.CommitManifestUpdates(patchedManifest, cfg, &packed.ManifestUpdates{
		Stats: []packed.StatEntry{{Key: "bloom_filter.101", Files: []string{statFile}}},
		Indexes: []packed.ManifestIndexInfo{{
			ColumnName: "id",
			IndexType:  "STL_SORT",
			Path:       idxFile,
			Properties: map[string]string{"build_id": "9001"},
		}},
	})
	require.NoError(t, err)
	afterMeta := decodeExtManifestV11(t, afterMetaManifest)
	foundAfterMeta := false
	for _, cg := range afterMeta.ColumnGroups {
		for _, b := range cg.FooterBundles {
			if b.Path == origBundleInfo.Path {
				foundAfterMeta = true
			}
		}
	}
	require.True(t, foundAfterMeta, "index and stats updates must preserve existing footer bundle reference")
	require.Equal(t, seg2Bundles, findSegmentFooterBundles(t, seg2Base),
		"metadata updates must not duplicate-build footer bundles")

	// Verify tail-scrambled read of seg2 STILL hits the preserved bundle after append + index/stats updates!
	s3Srv.Put("ds/file2.parquet", zeroExtParquetTail(t, file2Bytes))
	sizes, err := packed.SampleExternalFieldSizes(afterMetaManifest, 2, collID, source, spec, makeRefreshSchema(source, spec, false), cfg)
	require.NoError(t, err, "preserved footer bundle must still be hit after column append and index/stats updates")
	require.Positive(t, sizes["id"])
}

// TestF3_F5_ExecuteFunctionsForSegmentBuildsAndPreservesFooterBundle verifies:
//   - F3: ExecuteFunctionsForSegment builds a footer bundle for bare Parquet input
//     when writeEnabled=true;
//   - F5: Committing function output column group + BM25 stats preserves the input
//     column group's footer bundle reference;
//   - F2/F4: Function input reader & final segment reader hit the bundle (proven via
//     tail-scramble oracle) and obey readEnabled=false bypass.
func TestF3_F5_ExecuteFunctionsForSegmentBuildsAndPreservesFooterBundle(t *testing.T) {
	ctx := context.Background()
	configureFooterBundleSwitches(t, true, true)

	s3Srv := newExtS3Server(t, "fn-lake")
	dataBytes := buildExtParquetBytes(t, []extRow{
		{ID: 1, Title: "milvus footer bundle aggregation", Extra: 10},
		{ID: 2, Title: "parquet vortex metadata cache", Extra: 20},
		{ID: 3, Title: "external table bm25 function", Extra: 30},
	})
	s3Srv.Put("docs/part-0.parquet", dataBytes)

	root := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: root, BucketName: root}
	const (
		collID = int64(3001)
		partID = int64(30)
		segID  = int64(30001)
	)
	source := s3Srv.SourceURI("docs")
	spec := s3Srv.Spec()

	schema := &schemapb.CollectionSchema{
		Name:           "ext_bm25_footer_bundle",
		ExternalSource: source,
		ExternalSpec:   spec,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: common.VirtualPKFieldName, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "id", DataType: schemapb.DataType_Int64, ExternalField: "id"},
			{
				FieldID:       102,
				Name:          "title",
				DataType:      schemapb.DataType_VarChar,
				ExternalField: "title",
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.MaxLengthKey, Value: "1024"},
					{Key: "enable_analyzer", Value: "true"},
				},
			},
			{
				FieldID:          103,
				Name:             "title_bm25",
				DataType:         schemapb.DataType_SparseFloatVector,
				IsFunctionOutput: true,
			},
		},
		Functions: []*schemapb.FunctionSchema{
			{
				Name:             "bm25_title",
				Type:             schemapb.FunctionType_BM25,
				InputFieldIds:    []int64{102},
				InputFieldNames:  []string{"title"},
				OutputFieldIds:   []int64{103},
				OutputFieldNames: []string{"title_bm25"},
			},
		},
	}

	basePath := storage.SegmentManifestBasePath(root, collID, partID, segID)
	frags := []packed.Fragment{{
		FragmentID: 0,
		FilePath:   s3Srv.ObjectURI("docs/part-0.parquet"),
		StartRow:   0,
		EndRow:     3,
		RowCount:   3,
	}}

	finalManifest, err := ExecuteFunctionsForSegment(
		ctx, schema, frags, externalspec.FormatParquet, cfg, collID, segID, basePath, "cluster-test",
	)
	require.NoError(t, err)

	bundleFiles := findSegmentFooterBundles(t, basePath)
	require.Len(t, bundleFiles, 1, "function input manifest must build footer bundle under segment basePath")

	m := decodeExtManifestV11(t, finalManifest)
	require.GreaterOrEqual(t, len(m.ColumnGroups), 2, "final manifest must contain input and function-output column groups")
	var inputGroupBundles []extAvroFooterBundleV11
	for _, cg := range m.ColumnGroups {
		for _, col := range cg.Columns {
			if col == "title" {
				inputGroupBundles = cg.FooterBundles
				break
			}
		}
	}
	require.Len(t, inputGroupBundles, 1, "committing function output + BM25 stats must preserve input footer_bundles")

	// Tail-scramble external Parquet file on S3 and prove openInputReader hits the preserved bundle!
	s3Srv.Put("docs/part-0.parquet", zeroExtParquetTail(t, dataBytes))
	inputSchema, _, _, err := buildFunctionExecutionSchema(schema)
	require.NoError(t, err)
	reader, err := openInputReader(ctx, schema, finalManifest, inputSchema, cfg, collID)
	require.NoError(t, err, "function input reader must hit preserved footer bundle on tail-scrambled Parquet")
	defer reader.Close()

	var totalRows int
	for {
		rec, rerr := reader.Next()
		if rerr == io.EOF {
			break
		}
		require.NoError(t, rerr)
		totalRows += rec.Len()
		rec.Release()
	}
	require.Equal(t, 3, totalRows)

	// Disabling readEnabled must cause a new function input reader to bypass the bundle and fail!
	require.NoError(t, paramtable.Get().Save(extFooterBundleReadKey, "false"))
	require.NoError(t, initcore.InitArrowReaderConfig(paramtable.Get()))
	bypassReader, bypassErr := openInputReader(ctx, schema, finalManifest, inputSchema, cfg, collID)
	if bypassErr == nil {
		defer bypassReader.Close()
		_, bypassErr = bypassReader.Next()
	}
	require.Error(t, bypassErr, "readEnabled=false must bypass footer bundle in function input reader")
}

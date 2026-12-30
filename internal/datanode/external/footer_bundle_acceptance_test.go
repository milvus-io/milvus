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

package external

import (
	"context"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/externalspec"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func makeRefreshSchema(source, spec string, withVal bool) *schemapb.CollectionSchema {
	fields := []*schemapb.FieldSchema{
		{FieldID: 100, Name: common.VirtualPKFieldName, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "id", DataType: schemapb.DataType_Int64, ExternalField: "id"},
		{
			FieldID:       102,
			Name:          "text",
			DataType:      schemapb.DataType_VarChar,
			ExternalField: "text",
			TypeParams:    []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: "1024"}},
		},
	}
	if withVal {
		fields = append(fields, &schemapb.FieldSchema{
			FieldID: 103, Name: "val", DataType: schemapb.DataType_Float, ExternalField: "val",
		})
	}
	return &schemapb.CollectionSchema{
		Name:           "ext_refresh_footer_bundle",
		ExternalSource: source,
		ExternalSpec:   spec,
		Fields:         fields,
	}
}

func makeBM25RefreshSchema(source, spec string) *schemapb.CollectionSchema {
	return &schemapb.CollectionSchema{
		Name:           "ext_bm25_footer_bundle",
		ExternalSource: source,
		ExternalSpec:   spec,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: common.VirtualPKFieldName, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "id", DataType: schemapb.DataType_Int64, ExternalField: "id"},
			{
				FieldID:       102,
				Name:          "text",
				DataType:      schemapb.DataType_VarChar,
				ExternalField: "text",
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.MaxLengthKey, Value: "1024"},
					{Key: "enable_analyzer", Value: "true"},
				},
			},
			{
				FieldID:          103,
				Name:             "text_bm25",
				DataType:         schemapb.DataType_SparseFloatVector,
				IsFunctionOutput: true,
			},
		},
		Functions: []*schemapb.FunctionSchema{
			{
				Name:             "bm25_text",
				Type:             schemapb.FunctionType_BM25,
				InputFieldIds:    []int64{102},
				InputFieldNames:  []string{"text"},
				OutputFieldIds:   []int64{103},
				OutputFieldNames: []string{"text_bm25"},
			},
		},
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

// readFunctionInputTexts reads the exact input "text" field values through
// openInputReader. Borrowed records from reader.Next() are owned by the reader
// and must not be released by the caller; strings are cloned while alive.
func readFunctionInputTexts(
	ctx context.Context,
	schema *schemapb.CollectionSchema,
	manifestPath string,
	cfg *indexpb.StorageConfig,
	collID int64,
) ([]string, error) {
	inputSchema, _, _, err := buildFunctionExecutionSchema(schema)
	if err != nil {
		return nil, err
	}
	reader, err := openInputReader(ctx, schema, manifestPath, inputSchema, cfg, collID)
	if err != nil {
		return nil, err
	}
	defer reader.Close()

	var texts []string
	for {
		rec, rerr := reader.Next()
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			return nil, rerr
		}
		col := rec.Column(102).(*array.String)
		for i := 0; i < col.Len(); i++ {
			texts = append(texts, strings.Clone(col.Value(i)))
		}
	}
	return texts, nil
}

// TestF3_F5_IncrementalRefreshReuseNoBackfillAndPreserveBundles verifies:
//   - F3: DataNode refresh builds footer bundles ONLY when writeEnabled=true,
//     overriding a stale non-empty schema source/spec with the request's source/spec
//     and collection ID (0 requests to stale endpoint);
//   - F5: Incremental refresh keeps unchanged old segments WITHOUT backfilling bundles;
//     newly added files get segments WITH bundles; repeated refresh keeps bundled
//     segments WITHOUT duplicate-building bundles;
//   - F5: Appending columns and committing valid relative index + stats updates write
//     real index/stats metadata while preserving existing footer_bundles and bundle hits.
func TestF3_F5_IncrementalRefreshReuseNoBackfillAndPreserveBundles(t *testing.T) {
	ctx := context.Background()
	packed.SaveFooterBundleConfigForTest(t, false, true)

	staleS3 := packed.NewTestExternalS3Server(t, "stale-lake")
	reqS3 := packed.NewTestExternalS3Server(t, "refresh-lake")
	file1Bytes := packed.WriteTestParquetBytes(t, []packed.TestParquetRow{
		{ID: 1, Text: "hello world one", Val: 11},
		{ID: 2, Text: "hello world two", Val: 22},
	})
	file2Bytes := packed.WriteTestParquetBytes(t, []packed.TestParquetRow{
		{ID: 3, Text: "footer bundle three", Val: 33},
		{ID: 4, Text: "footer bundle four", Val: 44},
	})
	footerStart2, _ := packed.ParquetFooterByteRange(t, file2Bytes)
	reqS3.Put("ds/file1.parquet", file1Bytes)

	root := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: root, BucketName: root}
	const (
		collID = int64(2001)
		partID = int64(20)
	)
	source := reqS3.SourceURI("ds")
	spec := reqS3.ExternalSpec(externalspec.FormatParquet)
	staleSource := staleS3.SourceURI("stale-ds")
	staleSpec := staleS3.ExternalSpec(externalspec.FormatParquet)

	// Step 1: Initial refresh with writeEnabled=false and stale non-empty schema -> seg1 has NO bundle.
	exploreDir1 := filepath.Join(root, "__explore_temp__", "job1")
	require.NoError(t, os.MkdirAll(exploreDir1, 0o755))
	files1, exploreManifest1, err := packed.ExploreFilesReturnManifestPath(
		[]string{"id", "text"}, externalspec.FormatParquet, exploreDir1, source, cfg,
		packed.ExternalSpecContext{CollectionID: collID, Source: source, Spec: spec},
	)
	require.NoError(t, err)
	require.Len(t, files1, 1)

	task1 := runRefreshTask(t, ctx, 1, collID, partID, source, spec, makeRefreshSchema(staleSource, staleSpec, false), cfg, exploreManifest1, 1, nil, 1000)
	require.Empty(t, staleS3.Requests(), "refresh must use request source/spec and never touch stale schema endpoint")
	require.Len(t, task1.GetUpdatedSegments(), 1)
	seg1 := task1.GetUpdatedSegments()[0]
	seg1Base, _, err := packed.UnmarshalManifestPath(seg1.GetManifestPath())
	require.NoError(t, err)
	require.Empty(t, packed.ListFooterBundleFiles(t, seg1Base))

	// Step 2: Enable writeEnabled=true, add file2.parquet, run incremental refresh with stale non-empty schema.
	require.NoError(t, paramtable.Get().Save(packed.FooterBundleWriteEnabledConfigKey, "true"))
	reqS3.Put("ds/file2.parquet", file2Bytes)
	exploreDir2 := filepath.Join(root, "__explore_temp__", "job2")
	require.NoError(t, os.MkdirAll(exploreDir2, 0o755))
	files2, exploreManifest2, err := packed.ExploreFilesReturnManifestPath(
		[]string{"id", "text"}, externalspec.FormatParquet, exploreDir2, source, cfg,
		packed.ExternalSpecContext{CollectionID: collID, Source: source, Spec: spec},
	)
	require.NoError(t, err)
	require.Len(t, files2, 2)
	require.Empty(t, packed.ListFooterBundleFiles(t, exploreDir2), "temporary explore must never build bundles")

	staleS3.ResetRequests()
	task2 := runRefreshTask(t, ctx, 2, collID, partID, source, spec, makeRefreshSchema(staleSource, staleSpec, false), cfg, exploreManifest2, 2, []*datapb.SegmentInfo{seg1}, 2000)
	require.Empty(t, staleS3.Requests(), "writeEnabled=true refresh must override stale non-empty schema with request source/spec")
	require.Equal(t, []int64{seg1.GetID()}, task2.GetKeptSegmentIDs(), "unchanged seg1 must be reused")
	require.Empty(t, packed.ListFooterBundleFiles(t, seg1Base), "unchanged old seg1 must NOT be backfilled")

	require.Len(t, task2.GetUpdatedSegments(), 1)
	seg2 := task2.GetUpdatedSegments()[0]
	seg2Base, _, err := packed.UnmarshalManifestPath(seg2.GetManifestPath())
	require.NoError(t, err)
	seg2Bundles := packed.ListFooterBundleFiles(t, seg2Base)
	require.Len(t, seg2Bundles, 1, "new seg2 must build a footer bundle when writeEnabled=true")
	seg2ManifestV11, _ := packed.InspectManifestV11Avro(t, seg2.GetManifestPath())
	require.Len(t, seg2ManifestV11.ColumnGroups, 1)
	require.Len(t, seg2ManifestV11.ColumnGroups[0].FooterBundles, 1)
	origBundleInfo := seg2ManifestV11.ColumnGroups[0].FooterBundles[0]
	require.Equal(t, reqS3.ObjectURI("ds/file2.parquet"), origBundleInfo.MinPath)

	// Step 3: Repeat incremental refresh with no file changes -> seg2 kept and NOT rebuilt.
	task3 := runRefreshTask(t, ctx, 3, collID, partID, source, spec, makeRefreshSchema(source, spec, false), cfg, exploreManifest2, 2, []*datapb.SegmentInfo{seg1, seg2}, 3000)
	require.ElementsMatch(t, []int64{seg1.GetID(), seg2.GetID()}, task3.GetKeptSegmentIDs())
	require.Empty(t, task3.GetUpdatedSegments())
	require.Equal(t, seg2Bundles, packed.ListFooterBundleFiles(t, seg2Base))

	// Step 4: Append an added external field ("val") -> existing bundle reference must survive.
	frags2, err := packed.ReadFragmentsFromManifest(seg2.GetManifestPath(), cfg, nil)
	require.NoError(t, err)
	patchedManifest, err := packed.AppendSegmentManifestColumns(ctx, seg2.GetManifestPath(), externalspec.FormatParquet, []string{"val"}, frags2, cfg)
	require.NoError(t, err)
	afterAppend, _ := packed.InspectManifestV11Avro(t, patchedManifest)
	foundOrigBundle := false
	for _, cg := range afterAppend.ColumnGroups {
		for _, b := range cg.FooterBundles {
			if b.Path == origBundleInfo.Path {
				foundOrigBundle = true
			}
		}
	}
	require.True(t, foundOrigBundle, "appending external column must preserve existing footer bundle reference")

	// Step 5: Index & stats update with valid relative index path -> verify index, stats, and bundle preserved.
	statFile := filepath.Join(seg2Base, "_stats", "bloom_filter.101", "0")
	require.NoError(t, os.MkdirAll(filepath.Dir(statFile), 0o755))
	require.NoError(t, os.WriteFile(statFile, []byte("bloom"), 0o600))
	idxFile := filepath.Join(seg2Base, "_index", "9001", "1", "index.bin")
	require.NoError(t, os.MkdirAll(filepath.Dir(idxFile), 0o755))
	require.NoError(t, os.WriteFile(idxFile, []byte("idx"), 0o600))

	afterMetaManifest, err := packed.CommitManifestUpdates(patchedManifest, cfg, &packed.ManifestUpdates{
		Stats: []packed.StatEntry{{Key: "bloom_filter.101", Files: []string{statFile}}},
		Indexes: []packed.ManifestIndexInfo{{
			ColumnName:    "id",
			IndexType:     "STL_SORT",
			Path:          "9001/1",
			IndexFileKeys: []string{"index.bin"},
			IndexID:       99,
			FieldID:       101,
			BuildID:       9001,
			IndexVersion:  1,
			IndexName:     "id_idx",
			Properties:    map[string]string{"build_id": "9001"},
		}},
	})
	require.NoError(t, err)
	afterMeta, _ := packed.InspectManifestV11Avro(t, afterMetaManifest)
	require.Contains(t, afterMeta.Stats, "bloom_filter.101", "stats entry must be committed to manifest")
	require.NotEmpty(t, afterMeta.Indexes, "index entry must be committed to manifest")
	require.Equal(t, "id", afterMeta.Indexes[0].ColumnName)
	require.Equal(t, "STL_SORT", afterMeta.Indexes[0].IndexType)
	foundAfterMeta := false
	for _, cg := range afterMeta.ColumnGroups {
		for _, b := range cg.FooterBundles {
			if b.Path == origBundleInfo.Path {
				foundAfterMeta = true
			}
		}
	}
	require.True(t, foundAfterMeta, "index and stats updates must preserve existing footer bundle reference")
	require.Equal(t, seg2Bundles, packed.ListFooterBundleFiles(t, seg2Base))

	// Tail-zero file2.parquet on S3 and prove preserved bundle is still hit with 0 HEAD / 0 tail GET!
	reqS3.Put("ds/file2.parquet", packed.ScrambleParquetTailBytes(t, file2Bytes))
	reqS3.ResetRequests()
	sizes, err := packed.SampleExternalFieldSizes(afterMetaManifest, 2, collID, source, spec, makeRefreshSchema(source, spec, false), cfg)
	require.NoError(t, err, "preserved footer bundle must still be hit after column append and index/stats updates")
	require.Positive(t, sizes["id"])
	require.Positive(t, sizes["text"])
	heads, tailGets := reqS3.CountHeadAndTailGets("ds/file2.parquet", footerStart2, int64(len(file2Bytes)))
	require.Zero(t, heads)
	require.Zero(t, tailGets)
}

// TestF3_F5_ExecuteFunctionsForSegmentBuildsAndPreservesFooterBundle verifies through
// the real RefreshExternalCollectionTask (PreExecute/Execute/PostExecute) with BM25:
//   - Request source/spec override a non-empty stale schema (0 requests to stale endpoint);
//   - Function input manifest builds a footer bundle and preserves it alongside the
//     function output column group and BM25 stats;
//   - openInputReader hits the preserved bundle on tail-zeroed Parquet, returning exact
//     input text values with 0 HEAD / 0 tail GET.
func TestF3_F5_ExecuteFunctionsForSegmentBuildsAndPreservesFooterBundle(t *testing.T) {
	ctx := context.Background()
	packed.SaveFooterBundleConfigForTest(t, true, true)

	staleS3 := packed.NewTestExternalS3Server(t, "stale-fn-lake")
	reqS3 := packed.NewTestExternalS3Server(t, "fn-lake")
	wantTexts := []string{
		"milvus footer bundle aggregation",
		"parquet vortex metadata cache",
		"external table bm25 function",
	}
	dataBytes := packed.WriteTestParquetBytes(t, []packed.TestParquetRow{
		{ID: 1, Text: wantTexts[0], Val: 10},
		{ID: 2, Text: wantTexts[1], Val: 20},
		{ID: 3, Text: wantTexts[2], Val: 30},
	})
	footerStart, _ := packed.ParquetFooterByteRange(t, dataBytes)
	const dataKey = "docs/part-0.parquet"
	reqS3.Put(dataKey, dataBytes)

	root := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: root, BucketName: root}
	const (
		collID = int64(3001)
		partID = int64(30)
	)
	source := reqS3.SourceURI("docs")
	spec := reqS3.ExternalSpec(externalspec.FormatParquet)
	staleSchema := makeBM25RefreshSchema(staleS3.SourceURI("old-docs"), staleS3.ExternalSpec(externalspec.FormatParquet))

	exploreDir := filepath.Join(root, "__explore_temp__", "job_bm25")
	require.NoError(t, os.MkdirAll(exploreDir, 0o755))
	files, exploreManifest, err := packed.ExploreFilesReturnManifestPath(
		[]string{"id", "text"}, externalspec.FormatParquet, exploreDir, source, cfg,
		packed.ExternalSpecContext{CollectionID: collID, Source: source, Spec: spec},
	)
	require.NoError(t, err)
	require.Len(t, files, 1)

	// Run real RefreshExternalCollectionTask with stale non-empty schema -> PreExecute must
	// override schema.ExternalSource & schema.ExternalSpec with the request values before ExecuteFunctionsForSegment.
	req := &datapb.RefreshExternalCollectionTaskRequest{
		TaskID:                 10,
		CollectionID:           collID,
		PartitionID:            partID,
		ExternalSource:         source,
		ExternalSpec:           spec,
		Schema:                 staleSchema,
		StorageConfig:          cfg,
		ExploreManifestPath:    exploreManifest,
		FileIndexBegin:         0,
		FileIndexEnd:           1,
		TargetRowsPerSegment:   10,
		PreAllocatedSegmentIds: &datapb.IDRange{Begin: 30001, End: 30100},
	}
	task := NewRefreshExternalCollectionTask(ctx, req)
	require.NoError(t, task.PreExecute(ctx))
	require.NoError(t, task.Execute(ctx))
	require.NoError(t, task.PostExecute(ctx))

	require.Empty(t, staleS3.Requests(), "BM25 refresh must override stale non-empty schema and never contact stale endpoint")
	require.Len(t, task.GetUpdatedSegments(), 1)
	finalManifest := task.GetUpdatedSegments()[0].GetManifestPath()
	segBase, _, err := packed.UnmarshalManifestPath(finalManifest)
	require.NoError(t, err)
	require.Len(t, packed.ListFooterBundleFiles(t, segBase), 1)

	m, _ := packed.InspectManifestV11Avro(t, finalManifest)
	require.GreaterOrEqual(t, len(m.ColumnGroups), 2, "final manifest must contain input and function-output column groups")
	var inputGroupBundles []packed.AvroFooterBundleV11
	foundOutputGroup := false
	for _, cg := range m.ColumnGroups {
		for _, col := range cg.Columns {
			if col == "text" {
				inputGroupBundles = cg.FooterBundles
			}
			if col == "103" {
				foundOutputGroup = true
			}
		}
	}
	require.True(t, foundOutputGroup, "final manifest must include BM25 output column group (field 103)")
	require.Len(t, inputGroupBundles, 1, "committing function output + BM25 stats must preserve input footer_bundles")
	require.Equal(t, reqS3.ObjectURI(dataKey), inputGroupBundles[0].MinPath)
	require.Contains(t, m.Stats, "bm25.103", "final manifest must include BM25 stats")

	// Tail-zero external Parquet file on S3 and prove openInputReader hits the preserved bundle
	// with 0 HEAD / 0 tail GET and returns exact input strings!
	reqS3.Put(dataKey, packed.ScrambleParquetTailBytes(t, dataBytes))
	reqS3.ResetRequests()
	effectiveSchema := makeBM25RefreshSchema(source, spec)
	gotTexts, err := readFunctionInputTexts(ctx, effectiveSchema, finalManifest, cfg, collID)
	require.NoError(t, err, "function input reader must hit preserved footer bundle on tail-zeroed Parquet")
	require.Equal(t, wantTexts, gotTexts, "function input reader must return exact input strings")
	heads, tailGets := reqS3.CountHeadAndTailGets(dataKey, footerStart, int64(len(dataBytes)))
	require.Zero(t, heads)
	require.Zero(t, tailGets)
}

// TestF2_FunctionInputReaderStartupReadDisabledSubprocess verifies in a fresh process
// started with readEnabled=false (before InitStorageRuntime) that DataNode's
// openInputReader completely bypasses footer bundles (0 primary bundle requests,
// intact source reads natively via tail GET with exact text values, tail-zeroed fails).
func TestF2_FunctionInputReaderStartupReadDisabledSubprocess(t *testing.T) {
	const envFlag = "MILVUS_TEST_EXT_FN_STARTUP_READ_OFF"
	if os.Getenv(envFlag) == "" {
		exe, err := os.Executable()
		require.NoError(t, err)
		cmd := exec.Command(exe, "-test.run=^TestF2_FunctionInputReaderStartupReadDisabledSubprocess$", "-test.v")
		cmd.Env = append(os.Environ(),
			envFlag+"=1",
			"MILVUS_CONF_COMMON_STORAGE_FOOTERBUNDLE_WRITEENABLED=true",
			"MILVUS_CONF_COMMON_STORAGE_FOOTERBUNDLE_READENABLED=false",
		)
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, "subprocess failed:\n%s", string(out))
		return
	}

	ctx := context.Background()
	paramtable.Init()
	require.NoError(t, initcore.InitStorageRuntime())

	primaryS3 := packed.NewTestExternalS3Server(t, "fn-primary-off")
	extS3 := packed.NewTestExternalS3Server(t, "fn-ext-off")
	wantTexts := []string{"startup disabled one", "startup disabled two"}
	dataBytes := packed.WriteTestParquetBytes(t, []packed.TestParquetRow{
		{ID: 1, Text: wantTexts[0], Val: 1},
		{ID: 2, Text: wantTexts[1], Val: 2},
	})
	footerStart, _ := packed.ParquetFooterByteRange(t, dataBytes)
	const dataKey = "docs/part-0.parquet"
	extS3.Put(dataKey, dataBytes)

	primaryCfg := primaryS3.StorageConfig("files")
	source := extS3.SourceURI("docs")
	spec := extS3.ExternalSpec(externalspec.FormatParquet)
	schema := makeBM25RefreshSchema(source, spec)
	basePath := "files/insert_log/3002/30/30002"
	finalManifest, err := ExecuteFunctionsForSegment(
		ctx, schema,
		[]packed.Fragment{{FragmentID: 0, FilePath: extS3.ObjectURI(dataKey), StartRow: 0, EndRow: 2, RowCount: 2}},
		externalspec.FormatParquet, primaryCfg, 3002, 30002, basePath, "cluster-test",
	)
	require.NoError(t, err)
	require.NotEmpty(t, primaryS3.Keys(basePath+"/_metadata/footers-"), "writeEnabled=true must still build bundle when readEnabled=false")

	// Intact source: openInputReader must read natively via tail GET with 0 primary bundle requests.
	primaryS3.ResetRequests()
	extS3.ResetRequests()
	gotTexts, err := readFunctionInputTexts(ctx, schema, finalManifest, primaryCfg, 3002)
	require.NoError(t, err)
	require.Equal(t, wantTexts, gotTexts)
	require.Zero(t, primaryS3.CountPathRequests("/footers-"), "readEnabled=false must issue 0 primary bundle requests")
	_, tailGets := extS3.CountHeadAndTailGets(dataKey, footerStart, int64(len(dataBytes)))
	require.Positive(t, tailGets, "readEnabled=false must perform native tail GET")

	// Tail-zeroed source: openInputReader must fail and still issue 0 primary bundle requests.
	extS3.Put(dataKey, packed.ScrambleParquetTailBytes(t, dataBytes))
	primaryS3.ResetRequests()
	_, err = readFunctionInputTexts(ctx, schema, finalManifest, primaryCfg, 3002)
	require.Error(t, err, "readEnabled=false must fail on tail-zeroed external Parquet")
	require.Zero(t, primaryS3.CountPathRequests("/footers-"))
}

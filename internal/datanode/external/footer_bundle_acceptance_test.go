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
	"path/filepath"
	"strings"
	"testing"

	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/externalspec"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func makeRefreshSchema(source, spec string, withBM25 bool) *schemapb.CollectionSchema {
	textParams := []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: "1024"}}
	if withBM25 {
		textParams = append(textParams, &commonpb.KeyValuePair{Key: "enable_analyzer", Value: "true"})
	}
	schema := &schemapb.CollectionSchema{
		Name: "ext_refresh_fb", ExternalSource: source, ExternalSpec: spec,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: common.VirtualPKFieldName, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "id", DataType: schemapb.DataType_Int64, ExternalField: "id"},
			{FieldID: 102, Name: "text", DataType: schemapb.DataType_VarChar, ExternalField: "text", TypeParams: textParams},
		},
	}
	if withBM25 {
		schema.Fields = append(schema.Fields, &schemapb.FieldSchema{
			FieldID: 103, Name: "text_bm25", DataType: schemapb.DataType_SparseFloatVector, IsFunctionOutput: true,
		})
		schema.Functions = []*schemapb.FunctionSchema{{
			Name: "bm25_text", Type: schemapb.FunctionType_BM25,
			InputFieldIds: []int64{102}, InputFieldNames: []string{"text"},
			OutputFieldIds: []int64{103}, OutputFieldNames: []string{"text_bm25"},
		}}
	}
	return schema
}

func runRefreshTask(
	t *testing.T, ctx context.Context, taskID, collID int64, source, spec string,
	schema *schemapb.CollectionSchema, cfg *indexpb.StorageConfig, exploreManifest string,
	fileCount int64, currentSegments []*datapb.SegmentInfo, allocBegin int64,
) *RefreshExternalCollectionTask {
	t.Helper()
	task := NewRefreshExternalCollectionTask(ctx, &datapb.RefreshExternalCollectionTaskRequest{
		TaskID: taskID, CollectionID: collID, PartitionID: 20,
		ExternalSource: source, ExternalSpec: spec, Schema: schema, StorageConfig: cfg,
		ExploreManifestPath: exploreManifest, FileIndexEnd: fileCount, CurrentSegments: currentSegments,
		TargetRowsPerSegment: 2, PreAllocatedSegmentIds: &datapb.IDRange{Begin: allocBegin, End: allocBegin + 100},
	})
	require.NoError(t, task.PreExecute(ctx))
	require.NoError(t, task.Execute(ctx))
	require.NoError(t, task.PostExecute(ctx))
	return task
}

// TestRefreshFooterBundleRequestOverrideAndBM25 verifies that refresh overrides
// a stale schema source/spec with the request's values, does not backfill reused
// segments, and builds/preserves footer bundles for BM25 function segments.
func TestRefreshFooterBundleRequestOverrideAndBM25(t *testing.T) {
	ctx := context.Background()
	packed.SaveFooterBundleConfigForTest(t, false, true)

	staleS3 := packed.NewTestExternalS3Server(t, "stale-lake")
	reqS3 := packed.NewTestExternalS3Server(t, "refresh-lake")
	file1 := packed.WriteTestParquetBytes(t, []packed.TestParquetRow{{ID: 1, Text: "one", Val: 1}, {ID: 2, Text: "two", Val: 2}})
	file2 := packed.WriteTestParquetBytes(t, []packed.TestParquetRow{{ID: 3, Text: "milvus footer", Val: 3}, {ID: 4, Text: "vortex bundle", Val: 4}})
	reqS3.Put("ds/file1.parquet", file1)

	root := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: root, BucketName: root}
	const collID = int64(2001)
	source, spec := reqS3.SourceURI("ds"), reqS3.ExternalSpec(externalspec.FormatParquet)
	staleSource, staleSpec := staleS3.SourceURI("stale"), staleS3.ExternalSpec(externalspec.FormatParquet)

	explore := func(job string) string {
		dir := filepath.Join(root, "__explore_temp__", job)
		require.NoError(t, os.MkdirAll(dir, 0o755))
		_, m, err := packed.ExploreFilesReturnManifestPath(
			[]string{"id", "text"}, externalspec.FormatParquet, dir, source, cfg,
			packed.ExternalSpecContext{CollectionID: collID, Source: source, Spec: spec},
		)
		require.NoError(t, err)
		return m
	}

	// 1) Initial refresh with writeEnabled=false -> seg1 has no bundle.
	task1 := runRefreshTask(t, ctx, 1, collID, source, spec, makeRefreshSchema(staleSource, staleSpec, false), cfg, explore("job1"), 1, nil, 1000)
	require.Zero(t, staleS3.RequestCount())
	seg1 := task1.GetUpdatedSegments()[0]
	seg1Base, _, err := packed.UnmarshalManifestPath(seg1.GetManifestPath())
	require.NoError(t, err)
	require.Empty(t, packed.ListFooterBundleFiles(t, seg1Base))

	// 2) Enable writeEnabled=true + add file2 -> seg1 kept without backfill, seg2 builds bundle.
	require.NoError(t, paramtable.Get().Save(packed.FooterBundleWriteEnabledConfigKey, "true"))
	reqS3.Put("ds/file2.parquet", file2)
	task2 := runRefreshTask(t, ctx, 2, collID, source, spec, makeRefreshSchema(staleSource, staleSpec, false), cfg, explore("job2"), 2, []*datapb.SegmentInfo{seg1}, 2000)
	require.Zero(t, staleS3.RequestCount())
	require.Equal(t, []int64{seg1.GetID()}, task2.GetKeptSegmentIDs())
	require.Empty(t, packed.ListFooterBundleFiles(t, seg1Base))
	seg2Base, _, err := packed.UnmarshalManifestPath(task2.GetUpdatedSegments()[0].GetManifestPath())
	require.NoError(t, err)
	require.Len(t, packed.ListFooterBundleFiles(t, seg2Base), 1)

	// 3) BM25 function refresh overrides stale schema, preserves input bundle, and hits it on tail-zeroed Parquet.
	reqS3.Put("docs/part.parquet", file2)
	docSource := reqS3.SourceURI("docs")
	bm25Dir := filepath.Join(root, "__explore_temp__", "job_bm25")
	require.NoError(t, os.MkdirAll(bm25Dir, 0o755))
	_, bm25Explore, err := packed.ExploreFilesReturnManifestPath(
		[]string{"id", "text"}, externalspec.FormatParquet, bm25Dir, docSource, cfg,
		packed.ExternalSpecContext{CollectionID: 3001, Source: docSource, Spec: spec},
	)
	require.NoError(t, err)
	bm25Task := runRefreshTask(t, ctx, 3, 3001, docSource, spec, makeRefreshSchema(staleSource, staleSpec, true), cfg, bm25Explore, 1, nil, 3000)
	require.Zero(t, staleS3.RequestCount())
	finalManifest := bm25Task.GetUpdatedSegments()[0].GetManifestPath()
	inv, err := packed.ReadManifestFiles(ctx, finalManifest, cfg)
	require.NoError(t, err)
	require.Len(t, inv.FooterBundleFiles, 1)

	reqS3.Put("docs/part.parquet", packed.ScrambleParquetTailBytes(t, file2))
	effective := makeRefreshSchema(docSource, spec, true)
	inputSchema, _, _, err := buildFunctionExecutionSchema(effective)
	require.NoError(t, err)
	reader, err := openInputReader(ctx, effective, finalManifest, inputSchema, cfg, 3001)
	require.NoError(t, err)
	defer reader.Close()
	var gotTexts []string
	for {
		rec, rerr := reader.Next()
		if rerr == io.EOF {
			break
		}
		require.NoError(t, rerr)
		col := rec.Column(102).(*array.String)
		for i := range col.Len() {
			gotTexts = append(gotTexts, strings.Clone(col.Value(i)))
		}
	}
	require.Equal(t, []string{"milvus footer", "vortex bundle"}, gotTexts)
}

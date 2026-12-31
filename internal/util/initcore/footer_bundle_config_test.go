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

package initcore_test

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/externalspec"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func loadQueryNodeSegment(t *testing.T, ctx context.Context, schema *schemapb.CollectionSchema, manifestPath string, segID int64) error {
	t.Helper()
	coll, err := segcore.CreateCCollection(&segcore.CreateCCollectionRequest{CollectionID: 1, Schema: schema})
	if err != nil {
		return err
	}
	defer coll.Release()
	seg, err := segcore.CreateCSegmentWithContext(ctx, &segcore.CreateCSegmentRequest{
		Collection: coll, SegmentID: segID, SegmentType: segcore.SegmentTypeSealed,
		LoadInfo: &querypb.SegmentLoadInfo{
			SegmentID: segID, CollectionID: 1, PartitionID: 1, NumOfRows: 2,
			StorageVersion: storage.StorageV3, ManifestPath: manifestPath,
		},
	})
	if err != nil {
		return err
	}
	defer seg.Release()
	return seg.Load(ctx)
}

// TestInitCoreFooterBundleStartupBehavior verifies in fresh subprocesses that
// InitQueryNode -> InitStorageRuntime -> C.InitFooterBundleConfig propagates
// footerBundle.readEnabled to both QueryNode and FFI Packed Reader.
func TestInitCoreFooterBundleStartupBehavior(t *testing.T) {
	const scenarioEnv = "MILVUS_TEST_INITCORE_FOOTER_BUNDLE_SCENARIO"
	scenario := os.Getenv(scenarioEnv)
	paramtable.Init()
	if scenario == "" {
		exe, err := os.Executable()
		require.NoError(t, err)
		for _, tc := range []struct{ name, write, read string }{
			{name: "default_read_enabled"},
			{name: "startup_write_on_read_disabled", write: "true", read: "false"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				cmd := exec.Command(exe, "-test.run=^TestInitCoreFooterBundleStartupBehavior$", "-test.v")
				env := append(os.Environ(),
					scenarioEnv+"="+tc.name,
					"MILVUS_CONF_COMMON_STORAGETYPE=local",
					"MILVUS_CONF_LOCALSTORAGE_PATH="+t.TempDir(),
				)
				if tc.write != "" {
					env = append(env, "MILVUS_CONF_COMMON_STORAGE_FOOTERBUNDLE_WRITEENABLED="+tc.write)
				}
				if tc.read != "" {
					env = append(env, "MILVUS_CONF_COMMON_STORAGE_FOOTERBUNDLE_READENABLED="+tc.read)
				}
				cmd.Env = env
				out, err := cmd.CombinedOutput()
				require.NoError(t, err, "subprocess %s failed:\n%s", tc.name, string(out))
			})
		}
		return
	}

	ctx := context.Background()
	pt := paramtable.Get()
	root := pt.LocalStorageCfg.Path.GetValue()
	require.NoError(t, initcore.InitQueryNode(ctx))
	require.NoError(t, initcore.InitLocalArrowFileSystem(root))
	require.NoError(t, initcore.InitLocalChunkManager(root))
	require.NoError(t, initcore.InitMmapManager(pt, 1))

	wantRows := []packed.TestParquetRow{{ID: 10, Text: "qn-0", Val: 1.5}, {ID: 20, Text: "qn-1", Val: 2.5}}
	parquetPath := filepath.Join(root, "ext", "part-0.parquet")
	parquetBytes := packed.WriteTestParquetFile(t, parquetPath, wantRows)
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: root, BucketName: root}
	extCtx := packed.ExternalSpecContext{CollectionID: 1, Source: "s3://lake/tbl/", Spec: `{"format":"parquet"}`}
	schema := &schemapb.CollectionSchema{
		Name: "initcore_fb", ExternalSource: extCtx.Source, ExternalSpec: extCtx.Spec,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: common.VirtualPKFieldName, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "id", DataType: schemapb.DataType_Int64, ExternalField: "id"},
			{
				FieldID: 102, Name: "text", DataType: schemapb.DataType_VarChar, ExternalField: "text",
				TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: "1024"}},
			},
			{FieldID: 103, Name: "val", DataType: schemapb.DataType_Float, ExternalField: "val"},
		},
	}

	if scenario == "default_read_enabled" {
		require.NoError(t, pt.Save(packed.FooterBundleWriteEnabledConfigKey, "true"))
	}
	basePath := filepath.Join(root, "insert_log", "1", "1", "101")
	manifest, err := packed.CreateSegmentManifestWithBasePathAndExtfs(
		ctx, basePath, externalspec.FormatParquet, []string{"id", "text", "val"},
		[]packed.Fragment{{FilePath: parquetPath, StartRow: 0, EndRow: 2, RowCount: 2}}, cfg, extCtx,
	)
	require.NoError(t, err)
	require.Len(t, packed.ListFooterBundleFiles(t, basePath), 1)

	// Zero source Parquet footer tail: hit proves bundle read, failure proves bypass.
	require.NoError(t, os.WriteFile(parquetPath, packed.ScrambleParquetTailBytes(t, parquetBytes), 0o600))
	if scenario == "default_read_enabled" {
		require.NoError(t, loadQueryNodeSegment(t, ctx, schema, manifest, 101))
		got, err := packed.ReadParquetRowsFromManifest(t, manifest, cfg, extCtx)
		require.NoError(t, err)
		require.Equal(t, wantRows, got)
		return
	}

	require.Error(t, loadQueryNodeSegment(t, ctx, schema, manifest, 102))
	_, err = packed.ReadParquetRowsFromManifest(t, manifest, cfg, extCtx)
	require.ErrorContains(t, err, "Parquet magic bytes not found")

	// Intact Parquet succeeds natively when readEnabled=false.
	require.NoError(t, os.WriteFile(parquetPath, parquetBytes, 0o600))
	require.NoError(t, loadQueryNodeSegment(t, ctx, schema, manifest, 103))
	got, err := packed.ReadParquetRowsFromManifest(t, manifest, cfg, extCtx)
	require.NoError(t, err)
	require.Equal(t, wantRows, got)
}

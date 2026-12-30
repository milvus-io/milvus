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

func buildInitCoreExternalSchema(source, spec string) *schemapb.CollectionSchema {
	return &schemapb.CollectionSchema{
		Name:           "initcore_footer_bundle_ext",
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
				TypeParams:    []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: "1024"}},
			},
			{FieldID: 103, Name: "val", DataType: schemapb.DataType_Float, ExternalField: "val"},
		},
	}
}

func loadQueryNodeSegment(
	t *testing.T,
	ctx context.Context,
	schema *schemapb.CollectionSchema,
	manifestPath string,
	segID int64,
	numRows int64,
) error {
	t.Helper()
	coll, err := segcore.CreateCCollection(&segcore.CreateCCollectionRequest{
		CollectionID: 1,
		Schema:       schema,
	})
	if err != nil {
		return err
	}
	defer coll.Release()

	seg, err := segcore.CreateCSegmentWithContext(ctx, &segcore.CreateCSegmentRequest{
		Collection:  coll,
		SegmentID:   segID,
		SegmentType: segcore.SegmentTypeSealed,
		LoadInfo: &querypb.SegmentLoadInfo{
			SegmentID:      segID,
			CollectionID:   1,
			PartitionID:    1,
			NumOfRows:      numRows,
			StorageVersion: storage.StorageV3,
			ManifestPath:   manifestPath,
		},
	})
	if err != nil {
		return err
	}
	defer seg.Release()
	return seg.Load(ctx)
}

// TestF2_InitCoreFooterBundleStartupBehavior verifies in fresh subprocesses
// (before any storage access) that InitQueryNode -> InitStorageRuntime ->
// C.InitFooterBundleConfig actually propagates common.storage.footerBundle.*
// into BOTH C++ QueryNode (ChunkedSegmentSealedImpl via LoonFFIPropertiesSingleton)
// and C++ FFI Packed Reader (NewPackedFFIReaderWithManifest via MakeStorageProperties).
// Disconnecting C.InitFooterBundleConfig in initcore/util.go fails the read_disabled case.
func TestF2_InitCoreFooterBundleStartupBehavior(t *testing.T) {
	const scenarioEnv = "MILVUS_TEST_INITCORE_FOOTER_BUNDLE_SCENARIO"
	scenario := os.Getenv(scenarioEnv)
	if scenario == "" {
		exe, err := os.Executable()
		require.NoError(t, err)
		for _, tc := range []struct {
			name  string
			write string
			read  string
		}{
			{name: "default_read_enabled", write: "", read: ""},
			{name: "startup_read_disabled", write: "false", read: "false"},
			{name: "startup_write_on_read_disabled", write: "true", read: "false"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				subRoot := t.TempDir()
				cmd := exec.Command(exe, "-test.run=^TestF2_InitCoreFooterBundleStartupBehavior$", "-test.v")
				env := append(os.Environ(),
					scenarioEnv+"="+tc.name,
					"MILVUS_CONF_COMMON_STORAGETYPE=local",
					"MILVUS_CONF_LOCALSTORAGE_PATH="+subRoot,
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
	paramtable.Init()
	pt := paramtable.Get()
	root := pt.LocalStorageCfg.Path.GetValue()
	require.NotEmpty(t, root)

	switch scenario {
	case "default_read_enabled":
		require.False(t, pt.CommonCfg.FooterBundleWriteEnabled.GetAsBool(), "writeEnabled must default to false")
		require.True(t, pt.CommonCfg.FooterBundleReadEnabled.GetAsBool(), "readEnabled must default to true")
	case "startup_read_disabled":
		require.False(t, pt.CommonCfg.FooterBundleWriteEnabled.GetAsBool())
		require.False(t, pt.CommonCfg.FooterBundleReadEnabled.GetAsBool())
	case "startup_write_on_read_disabled":
		require.True(t, pt.CommonCfg.FooterBundleWriteEnabled.GetAsBool())
		require.False(t, pt.CommonCfg.FooterBundleReadEnabled.GetAsBool())
	default:
		t.Fatalf("unknown scenario %q", scenario)
	}

	// Real QueryNode startup order: InitQueryNode (calls InitStorageRuntime ->
	// InitFooterBundleConfig) BEFORE InitLocalArrowFileSystem (initializes
	// LoonFFIPropertiesSingleton::GetInstance()).
	require.NoError(t, initcore.InitQueryNode(ctx))
	require.NoError(t, initcore.InitLocalArrowFileSystem(root))
	require.NoError(t, initcore.InitLocalChunkManager(root))
	require.NoError(t, initcore.InitMmapManager(pt, 1))

	extS3 := packed.NewTestExternalS3Server(t, "initcore-ext")
	wantRows := []packed.TestParquetRow{
		{ID: 10, Text: "qn-0", Val: 1.5},
		{ID: 20, Text: "qn-1", Val: 2.5},
	}
	parquetBytes := packed.WriteTestParquetBytes(t, wantRows)
	footerStart, _ := packed.ParquetFooterByteRange(t, parquetBytes)
	const extKey = "tbl/part-0.parquet"
	extS3.Put(extKey, parquetBytes)

	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: root, BucketName: root}
	extCtx := packed.ExternalSpecContext{
		CollectionID: 1,
		Source:       extS3.SourceURI("tbl"),
		Spec:         extS3.ExternalSpec(externalspec.FormatParquet),
	}
	schema := buildInitCoreExternalSchema(extCtx.Source, extCtx.Spec)

	// Build a bundled segment (enabling write in Go paramtable temporarily only if needed).
	prevWrite := pt.CommonCfg.FooterBundleWriteEnabled.GetValue()
	require.NoError(t, pt.Save(packed.FooterBundleWriteEnabledConfigKey, "true"))
	basePath := filepath.Join(root, "insert_log", "1", "1", "101")
	manifest, err := packed.CreateSegmentManifestWithBasePathAndExtfs(
		ctx, basePath, externalspec.FormatParquet, []string{"id", "text", "val"},
		[]packed.Fragment{{FilePath: extS3.ObjectURI(extKey), StartRow: 0, EndRow: 2, RowCount: 2}},
		cfg, extCtx,
	)
	require.NoError(t, err)
	require.Len(t, packed.ListFooterBundleFiles(t, basePath), 1)
	require.NoError(t, pt.Save(packed.FooterBundleWriteEnabledConfigKey, prevWrite))

	if scenario == "default_read_enabled" {
		// Tail-zeroed external Parquet: BOTH QueryNode and FFI Packed Reader MUST hit bundle!
		extS3.Put(extKey, packed.ScrambleParquetTailBytes(t, parquetBytes))
		extS3.ResetRequests()
		require.NoError(t, loadQueryNodeSegment(t, ctx, schema, manifest, 101, 2),
			"QueryNode with startup readEnabled=true must hit bundle on tail-zeroed Parquet")
		heads, tailGets := extS3.CountHeadAndTailGets(extKey, footerStart, int64(len(parquetBytes)))
		require.Zero(t, heads)
		require.Zero(t, tailGets)

		extS3.ResetRequests()
		got, err := packed.ReadParquetRowsFromManifest(t, manifest, cfg, extCtx)
		require.NoError(t, err, "FFI Packed Reader with startup readEnabled=true must hit bundle")
		require.Equal(t, wantRows, got)
		heads, tailGets = extS3.CountHeadAndTailGets(extKey, footerStart, int64(len(parquetBytes)))
		require.Zero(t, heads)
		require.Zero(t, tailGets)
		return
	}

	// Startup readEnabled=false: BOTH QueryNode and FFI Packed Reader MUST bypass bundle!
	// 1) Tail-zeroed external Parquet MUST FAIL on both readers.
	extS3.Put(extKey, packed.ScrambleParquetTailBytes(t, parquetBytes))
	require.Error(t, loadQueryNodeSegment(t, ctx, schema, manifest, 102, 2),
		"QueryNode with startup readEnabled=false must bypass bundle and fail on tail-zeroed Parquet")
	_, err = packed.ReadParquetRowsFromManifest(t, manifest, cfg, extCtx)
	require.Error(t, err,
		"FFI Packed Reader with startup readEnabled=false must bypass bundle and fail on tail-zeroed Parquet")

	// 2) Intact external Parquet MUST SUCCEED via native tail GET on both readers.
	extS3.Put(extKey, parquetBytes)
	extS3.ResetRequests()
	require.NoError(t, loadQueryNodeSegment(t, ctx, schema, manifest, 103, 2),
		"QueryNode with startup readEnabled=false must read intact Parquet natively")
	_, qnTailGets := extS3.CountHeadAndTailGets(extKey, footerStart, int64(len(parquetBytes)))
	require.Positive(t, qnTailGets, "QueryNode with startup readEnabled=false must issue native tail GET")

	extS3.ResetRequests()
	got, err := packed.ReadParquetRowsFromManifest(t, manifest, cfg, extCtx)
	require.NoError(t, err)
	require.Equal(t, wantRows, got)
	_, ffiTailGets := extS3.CountHeadAndTailGets(extKey, footerStart, int64(len(parquetBytes)))
	require.Positive(t, ffiTailGets, "FFI Packed Reader with startup readEnabled=false must issue native tail GET")
}

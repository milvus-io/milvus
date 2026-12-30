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

package importv2

import (
	"context"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/externalspec"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func makeRestoreSampleSchema(source, spec string) *schemapb.CollectionSchema {
	return &schemapb.CollectionSchema{
		Name:           "restored_ext",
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

// TestF6_RestoreExternalPinnedManifestCopiesBundleAndPreservesOptimization verifies:
//   - Pinned revision v1 enumeration via native handle (packed.ReadManifestFiles)
//     copies segment-owned _metadata/footers-*.vortex once without touching distractor
//     v2 artifacts or calling WalkWithPrefix;
//   - External source URIs are excluded from copy and retained in the target manifest;
//   - ColumnFiles, InsertBinlogCount, and InsertDataSize are not polluted by footer bundles;
//   - After deleting the source segment and tail-zeroing external Parquet, both FFI
//     packed reader and Go sampling hit the copied bundle (0 HEAD / 0 tail GET, exact rows);
//   - Go sampling obeys readEnabled=false bypass cleanly.
func TestF6_RestoreExternalPinnedManifestCopiesBundleAndPreservesOptimization(t *testing.T) {
	packed.SaveFooterBundleConfigForTest(t, true, true)

	ctx := context.Background()
	s3Srv := packed.NewTestExternalS3Server(t, "restore-lake")
	wantRows := []packed.TestParquetRow{
		{ID: 10, Text: "restore-row-0", Val: 1.5},
		{ID: 20, Text: "restore-row-1", Val: 2.5},
		{ID: 30, Text: "restore-row-2", Val: 3.5},
	}
	parquetBytes := packed.WriteTestParquetBytes(t, wantRows)
	footerStart, _ := packed.ParquetFooterByteRange(t, parquetBytes)
	const dataKey = "ext/part-0.parquet"
	s3Srv.Put(dataKey, parquetBytes)
	externalURI := s3Srv.ObjectURI(dataKey)

	root := t.TempDir()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: root, BucketName: root}
	sourceBase := path.Join(root, "insert_log/100/10/1")
	sourceExt := packed.ExternalSpecContext{
		CollectionID: 100,
		Source:       s3Srv.SourceURI("ext"),
		Spec:         s3Srv.ExternalSpec(externalspec.FormatParquet),
	}

	pinnedManifest, err := packed.CreateSegmentManifestWithBasePathAndExtfs(
		ctx, sourceBase, externalspec.FormatParquet, []string{"id", "text", "val"},
		[]packed.Fragment{{FragmentID: 0, FilePath: externalURI, StartRow: 0, EndRow: 3, RowCount: 3}},
		cfg, sourceExt,
	)
	require.NoError(t, err)
	sourceBundles := packed.ListFooterBundleFiles(t, sourceBase)
	require.Len(t, sourceBundles, 1)
	sourceBundleName := filepath.Base(sourceBundles[0])
	sourceBundleBytes, err := os.ReadFile(sourceBundles[0])
	require.NoError(t, err)
	sourceManifestObj, err := packed.ManifestFilePath(pinnedManifest)
	require.NoError(t, err)

	// Advance source segment to revision 2 with an unreferenced stat AND a distractor v2
	// bundle file under _metadata/ to prove Restore copies ONLY pinned v1 references.
	orphanStat := path.Join(sourceBase, "_stats/unreferenced")
	require.NoError(t, cm.Write(ctx, orphanStat, []byte("unreferenced-v2")))
	require.NoError(t, cm.Write(ctx, path.Join(sourceBase, packed.ManifestDir, "footers-v2-distractor.vortex"), []byte("distractor-v2")))
	_, err = packed.CommitManifestUpdates(pinnedManifest, cfg, &packed.ManifestUpdates{
		Stats: []packed.StatEntry{{Key: "text_index.100", Files: []string{orphanStat}}},
	})
	require.NoError(t, err)

	var walkCalls atomic.Int32
	walkPatch := mockey.Mock((*storage.LocalChunkManager).WalkWithPrefix).To(func(_ *storage.LocalChunkManager, _ context.Context, _ string, _ bool, _ storage.ChunkObjectWalkFunc) error {
		walkCalls.Add(1)
		return merr.ErrServiceInternal
	}).Build()
	defer walkPatch.UnPatch()

	var copyMu sync.Mutex
	var copiedSources []string
	targetStore := newCopySegmentStoreMock(t, func(ctx context.Context, _, src, _, dst string) error {
		copyMu.Lock()
		copiedSources = append(copiedSources, src)
		copyMu.Unlock()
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
	target := &datapb.CopySegmentTarget{CollectionId: 200, PartitionId: 20, SegmentId: 2, TargetRootPath: root}

	result, copied, err := CopySegmentAndIndexFiles(ctx, make(chan struct{}, 2), cm, cfg, cfg, targetStore, "", "", source, target, nil)
	require.NoError(t, err)
	require.Zero(t, walkCalls.Load(), "restore must enumerate pinned manifest without calling WalkWithPrefix")
	assert.Nil(t, result.GetStats(), "external collection restore must not synthesize native V3 stats")

	targetBase := path.Join(root, "insert_log/200/20/2")
	targetManifestObj, err := packed.ManifestFilePath(result.GetManifestPath())
	require.NoError(t, err)
	targetBundleObj := path.Join(targetBase, packed.ManifestDir, sourceBundleName)

	// Exact source and target sets: pinned v1 manifest + v1 bundle copied ONCE each.
	require.ElementsMatch(t, []string{sourceManifestObj, sourceBundles[0]}, copiedSources,
		"restore must copy ONLY pinned v1 manifest and v1 footer bundle")
	require.ElementsMatch(t, []string{targetManifestObj, targetBundleObj}, copied)
	gotTargetBundleBytes, err := os.ReadFile(targetBundleObj)
	require.NoError(t, err)
	require.Equal(t, sourceBundleBytes, gotTargetBundleBytes)

	// Native handle inventory and V3 stats must not be polluted by footer bundles.
	restoredInv, err := packed.ReadManifestFiles(ctx, result.GetManifestPath(), cfg)
	require.NoError(t, err)
	require.Equal(t, []string{externalURI}, restoredInv.ColumnFiles)
	v3Stats := buildCopiedV3SegmentStats(restoredInv, map[string]int64{
		externalURI:     int64(len(parquetBytes)),
		targetBundleObj: int64(len(sourceBundleBytes)),
	})
	require.NotNil(t, v3Stats)
	require.Equal(t, int64(1), v3Stats.GetInsertBinlogCount(), "footer bundle must not pollute InsertBinlogCount")
	require.Equal(t, int64(len(parquetBytes)), v3Stats.GetInsertBinlogSize(), "footer bundle must not pollute InsertBinlogSize")

	// Delete entire source segment and tail-zero external Parquet on S3!
	require.NoError(t, os.RemoveAll(sourceBase))
	s3Srv.Put(dataKey, packed.ScrambleParquetTailBytes(t, parquetBytes))
	targetExt := packed.ExternalReaderContext{
		CollectionID: 200,
		Source:       s3Srv.SourceURI("ext"),
		Spec:         s3Srv.ExternalSpec(externalspec.FormatParquet),
	}

	s3Srv.ResetRequests()
	gotRows, err := packed.ReadParquetRowsFromManifest(t, result.GetManifestPath(), cfg, targetExt)
	require.NoError(t, err, "restored segment must hit copied footer bundle with source deleted and tail zeroed")
	require.Equal(t, wantRows, gotRows)
	heads, tailGets := s3Srv.CountHeadAndTailGets(dataKey, footerStart, int64(len(parquetBytes)))
	require.Zero(t, heads)
	require.Zero(t, tailGets)

	targetSchema := makeRestoreSampleSchema(targetExt.Source, targetExt.Spec)
	s3Srv.ResetRequests()
	sizes, err := packed.SampleExternalFieldSizes(result.GetManifestPath(), 3, 200, targetExt.Source, targetExt.Spec, targetSchema, cfg)
	require.NoError(t, err, "Go sampling on restored segment must hit copied footer bundle")
	require.Positive(t, sizes["id"])
	require.Positive(t, sizes["text"])
	require.Positive(t, sizes["val"])
	headsS, tailS := s3Srv.CountHeadAndTailGets(dataKey, footerStart, int64(len(parquetBytes)))
	require.Zero(t, headsS)
	require.Zero(t, tailS)

	// Go sampling readEnabled=false bypass on restored segment.
	pt := paramtable.Get()
	require.NoError(t, pt.Save(packed.FooterBundleReadEnabledConfigKey, "false"))
	_, err = packed.SampleExternalFieldSizes(result.GetManifestPath(), 3, 200, targetExt.Source, targetExt.Spec, targetSchema, cfg)
	require.Error(t, err, "readEnabled=false must bypass copied bundle in Go sampling")

	s3Srv.Put(dataKey, parquetBytes)
	s3Srv.ResetRequests()
	sizesOff, err := packed.SampleExternalFieldSizes(result.GetManifestPath(), 3, 200, targetExt.Source, targetExt.Spec, targetSchema, cfg)
	require.NoError(t, err)
	require.Positive(t, sizesOff["id"])
	_, tailOff := s3Srv.CountHeadAndTailGets(dataKey, footerStart, int64(len(parquetBytes)))
	require.Positive(t, tailOff, "readEnabled=false sampling on restored segment must issue native tail GET")
}

// TestF2_F6_RestoredSegmentStartupReadDisabledSubprocess proves startup-only
// readEnabled=false in a fresh subprocess on a restored external segment:
// C++ FFI reader issues 0 target bundle reads, succeeds via native tail GET on
// intact external Parquet, and fails on tail-zeroed external Parquet.
func TestF2_F6_RestoredSegmentStartupReadDisabledSubprocess(t *testing.T) {
	const envFlag = "MILVUS_TEST_RESTORE_STARTUP_READ_OFF"
	if os.Getenv(envFlag) == "" {
		exe, err := os.Executable()
		require.NoError(t, err)
		cmd := exec.Command(exe, "-test.run=^TestF2_F6_RestoredSegmentStartupReadDisabledSubprocess$", "-test.v")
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

	srcS3 := packed.NewTestExternalS3Server(t, "restore-src-off")
	dstS3 := packed.NewTestExternalS3Server(t, "restore-dst-off")
	extS3 := packed.NewTestExternalS3Server(t, "restore-ext-off")
	wantRows := []packed.TestParquetRow{{ID: 7, Text: "restored-off", Val: 7.5}}
	parquetBytes := packed.WriteTestParquetBytes(t, wantRows)
	footerStart, _ := packed.ParquetFooterByteRange(t, parquetBytes)
	const dataKey = "ext/part.parquet"
	extS3.Put(dataKey, parquetBytes)

	srcCfg := srcS3.StorageConfig("files")
	dstCfg := dstS3.StorageConfig("files")
	sourceBase := "files/insert_log/100/10/1"
	pinnedManifest, err := packed.CreateSegmentManifestWithBasePathAndExtfs(
		ctx, sourceBase, externalspec.FormatParquet, []string{"id", "text", "val"},
		[]packed.Fragment{{FragmentID: 0, FilePath: extS3.ObjectURI(dataKey), StartRow: 0, EndRow: 1, RowCount: 1}},
		srcCfg, packed.ExternalSpecContext{CollectionID: 100, Source: extS3.SourceURI("ext"), Spec: extS3.ExternalSpec(externalspec.FormatParquet)},
	)
	require.NoError(t, err)
	require.Len(t, srcS3.Keys(sourceBase+"/_metadata/footers-"), 1)

	targetStore := newCopySegmentStoreMock(t, func(ctx context.Context, _, src, _, dst string) error {
		data, ok := srcS3.Get(src)
		if !ok {
			return merr.ErrIoKeyNotFound
		}
		dstS3.Put(dst, data)
		return nil
	})
	source := &datapb.CopySegmentSource{
		CollectionId: 100, PartitionId: 10, SegmentId: 1,
		StorageVersion: storage.StorageV3, ManifestPath: pinnedManifest,
		IsExternalCollection: true, NumOfRows: 1,
	}
	target := &datapb.CopySegmentTarget{CollectionId: 200, PartitionId: 20, SegmentId: 2, TargetRootPath: "files"}

	result, _, err := CopySegmentAndIndexFiles(ctx, make(chan struct{}, 2), nil, srcCfg, dstCfg, targetStore, "", "", source, target, nil)
	require.NoError(t, err)
	require.Len(t, dstS3.Keys("files/insert_log/200/20/2/_metadata/footers-"), 1)

	targetExt := packed.ExternalReaderContext{
		CollectionID: 200,
		Source:       extS3.SourceURI("ext"),
		Spec:         extS3.ExternalSpec(externalspec.FormatParquet),
	}

	// Intact external Parquet: native tail GET, 0 target bundle requests.
	dstS3.ResetRequests()
	extS3.ResetRequests()
	got, err := packed.ReadParquetRowsFromManifest(t, result.GetManifestPath(), dstCfg, targetExt)
	require.NoError(t, err)
	require.Equal(t, wantRows, got)
	require.Zero(t, dstS3.CountPathRequests("/footers-"), "startup readEnabled=false must issue 0 target bundle reads")
	_, tailGets := extS3.CountHeadAndTailGets(dataKey, footerStart, int64(len(parquetBytes)))
	require.Positive(t, tailGets)

	// Tail-zeroed external Parquet: fails and still issues 0 target bundle reads.
	extS3.Put(dataKey, packed.ScrambleParquetTailBytes(t, parquetBytes))
	dstS3.ResetRequests()
	_, err = packed.ReadParquetRowsFromManifest(t, result.GetManifestPath(), dstCfg, targetExt)
	require.Error(t, err)
	require.Zero(t, dstS3.CountPathRequests("/footers-"))
}

// TestF6_RestoreRemoteURIDescriptorNormalization verifies F6 on a remote S3
// URI-addressed pinned snapshot descriptor (s3://src-snap/bundle/files/...):
//   - Project SnapshotManifestReadPath normalizes the remote URI descriptor to a
//     remote object key before native handle projection;
//   - Positive control copies ONLY pinned v1 manifest + v1 bundle once (excluding
//     external source URI and distractor v2) and preserves bundle hit after deleting
//     source objects and tail-zeroing external Parquet;
//   - Negative controls (replacing ONLY the shard with a cross-segment path or foreign
//     URI) MUST reject with ErrDataIntegrity BEFORE any copy call is dispatched.
func TestF6_RestoreRemoteURIDescriptorNormalization(t *testing.T) {
	packed.SaveFooterBundleConfigForTest(t, true, true)
	ctx := context.Background()

	srcS3 := packed.NewTestExternalS3Server(t, "src-snap")
	extS3 := packed.NewTestExternalS3Server(t, "ext-snap")
	wantRows := []packed.TestParquetRow{
		{ID: 101, Text: "uri-norm-0", Val: 1.0},
		{ID: 102, Text: "uri-norm-1", Val: 2.0},
	}
	parquetBytes := packed.WriteTestParquetBytes(t, wantRows)
	footerStart, _ := packed.ParquetFooterByteRange(t, parquetBytes)
	const dataKey = "tbl/part-0.parquet"
	extS3.Put(dataKey, parquetBytes)
	externalURI := extS3.ObjectURI(dataKey)

	srcCfg := srcS3.StorageConfig("bundle/files")
	sourceKeyBase := "bundle/files/insert_log/100/10/1"
	_, err := packed.CreateSegmentManifestWithBasePathAndExtfs(
		ctx, sourceKeyBase, externalspec.FormatParquet, []string{"id", "text", "val"},
		[]packed.Fragment{{FragmentID: 0, FilePath: externalURI, StartRow: 0, EndRow: 2, RowCount: 2}},
		srcCfg, packed.ExternalSpecContext{CollectionID: 100, Source: extS3.SourceURI("tbl"), Spec: extS3.ExternalSpec(externalspec.FormatParquet)},
	)
	require.NoError(t, err)
	v1Bundles := srcS3.Keys(sourceKeyBase + "/_metadata/footers-")
	require.Len(t, v1Bundles, 1)
	v1BundleKey := v1Bundles[0]
	v1ManifestKey := sourceKeyBase + "/_metadata/manifest-1.avro"

	// Add distractor v2 manifest and bundle on the same remote segment prefix.
	srcS3.Put(sourceKeyBase+"/_metadata/footers-distractor-v2.vortex", []byte("v2-bundle"))
	srcS3.Put(sourceKeyBase+"/_stats/distractor-v2", []byte("v2-stat"))
	_, err = packed.CommitManifestUpdates(packed.MarshalManifestPath(sourceKeyBase, 1), srcCfg, &packed.ManifestUpdates{
		Stats: []packed.StatEntry{{Key: "text_index.100", Files: []string{sourceKeyBase + "/_stats/distractor-v2"}}},
	})
	require.NoError(t, err)

	uriManifestV1 := packed.MarshalManifestPath("s3://src-snap/"+sourceKeyBase, 1)
	targetRoot := t.TempDir()
	targetCM := storage.NewLocalChunkManager(objectstorage.RootPath(targetRoot))
	targetCfg := &indexpb.StorageConfig{StorageType: "local", RootPath: targetRoot, BucketName: targetRoot}

	t.Run("positive_uri_descriptor_copies_v1_once_and_hits_bundle", func(t *testing.T) {
		var mu sync.Mutex
		var copiedSources []string
		targetStore := newCopySegmentStoreMock(t, func(ctx context.Context, _, src, _, dst string) error {
			mu.Lock()
			copiedSources = append(copiedSources, src)
			mu.Unlock()
			data, ok := srcS3.Get(src)
			if !ok {
				return merr.ErrIoKeyNotFound
			}
			return targetCM.Write(ctx, dst, data)
		})

		source := &datapb.CopySegmentSource{
			CollectionId: 100, PartitionId: 10, SegmentId: 1,
			StorageVersion: storage.StorageV3, ManifestPath: uriManifestV1,
			SourceRootPath: "s3://src-snap/bundle/files", IsExternalCollection: true, NumOfRows: 2,
		}
		target := &datapb.CopySegmentTarget{CollectionId: 200, PartitionId: 20, SegmentId: 2, TargetRootPath: targetRoot}

		result, copied, err := CopySegmentAndIndexFiles(ctx, make(chan struct{}, 2), nil, srcCfg, targetCfg, targetStore, "", "", source, target, nil)
		require.NoError(t, err)
		require.ElementsMatch(t, []string{v1ManifestKey, v1BundleKey}, copiedSources,
			"URI descriptor restore must normalize remote key and copy ONLY pinned v1 manifest and v1 bundle once")
		require.Len(t, copied, 2)

		// Delete all source objects on srcS3 and tail-zero external Parquet on extS3!
		for _, k := range srcS3.Keys(sourceKeyBase) {
			srcS3.Delete(k)
		}
		extS3.Put(dataKey, packed.ScrambleParquetTailBytes(t, parquetBytes))
		extS3.ResetRequests()

		gotRows, err := packed.ReadParquetRowsFromManifest(t, result.GetManifestPath(), targetCfg, packed.ExternalReaderContext{
			CollectionID: 200, Source: extS3.SourceURI("tbl"), Spec: extS3.ExternalSpec(externalspec.FormatParquet),
		})
		require.NoError(t, err, "restored target segment from URI descriptor must hit copied footer bundle")
		require.Equal(t, wantRows, gotRows)
		heads, tailGets := extS3.CountHeadAndTailGets(dataKey, footerStart, int64(len(parquetBytes)))
		require.Zero(t, heads)
		require.Zero(t, tailGets)
	})

	for _, tc := range []struct {
		name       string
		segID      int64
		bundlePath string
	}{
		{name: "negative_uri_descriptor_cross_segment_rejected", segID: 31, bundlePath: "../../../../999/10/99/_metadata/footers-foreign.vortex"},
		{name: "negative_uri_descriptor_foreign_uri_rejected", segID: 32, bundlePath: "s3://other-bucket/footers-foreign.vortex"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			badKeyBase := path.Join("bundle/files/insert_log/100/10", strconv.FormatInt(tc.segID, 10))
			rawOCF := packed.EncodeManifestV11ForTest(t, []string{externalURI}, []string{tc.bundlePath})
			srcS3.Put(badKeyBase+"/_metadata/manifest-1.avro", rawOCF)

			var copyCalls atomic.Int32
			targetStore := newCopySegmentStoreMock(t, func(ctx context.Context, _, src, _, dst string) error {
				copyCalls.Add(1)
				return nil
			})
			source := &datapb.CopySegmentSource{
				CollectionId: 100, PartitionId: 10, SegmentId: tc.segID,
				StorageVersion:       storage.StorageV3,
				ManifestPath:         packed.MarshalManifestPath("s3://src-snap/"+badKeyBase, 1),
				SourceRootPath:       "s3://src-snap/bundle/files",
				IsExternalCollection: true, NumOfRows: 1,
			}
			target := &datapb.CopySegmentTarget{CollectionId: 200, PartitionId: 20, SegmentId: tc.segID + 100, TargetRootPath: targetRoot}
			_, _, err := CopySegmentAndIndexFiles(ctx, make(chan struct{}, 2), nil, srcCfg, targetCfg, targetStore, "", "", source, target, nil)
			require.ErrorIs(t, err, merr.ErrDataIntegrity, "invalid shard reference %q must be rejected with ErrDataIntegrity", tc.bundlePath)
			require.Zero(t, copyCalls.Load(), "rejected segment must dispatch 0 copy calls")
		})
	}
}

// TestF6_RestoreFooterBundleCopyFailureAndPathOwnership verifies:
//   - Copy failure on a segment-owned footer bundle fails CopySegmentAndIndexFiles;
//   - Positive control: valid same-segment OCF footer bundle is accepted;
//   - Negative controls: cross-segment traversal, nested subdirectory, and foreign URI
//     bundle references are rejected with ErrDataIntegrity BEFORE any copy call.
func TestF6_RestoreFooterBundleCopyFailureAndPathOwnership(t *testing.T) {
	packed.SaveFooterBundleConfigForTest(t, true, true)

	ctx := context.Background()
	root := t.TempDir()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: root, BucketName: root}

	// 1) Copy failure on footer bundle must fail CopySegmentAndIndexFiles.
	t.Run("bundle_copy_error_fails_restore", func(t *testing.T) {
		s3Srv := packed.NewTestExternalS3Server(t, "fail-lake")
		s3Srv.Put("ext/a.parquet", packed.WriteTestParquetBytes(t, []packed.TestParquetRow{{ID: 1, Text: "a", Val: 1}}))
		sourceBase := path.Join(root, "insert_log/100/10/11")
		manifest, err := packed.CreateSegmentManifestWithBasePathAndExtfs(
			ctx, sourceBase, externalspec.FormatParquet, []string{"id", "text", "val"},
			[]packed.Fragment{{FragmentID: 0, FilePath: s3Srv.ObjectURI("ext/a.parquet"), StartRow: 0, EndRow: 1, RowCount: 1}},
			cfg, packed.ExternalSpecContext{CollectionID: 100, Source: s3Srv.SourceURI("ext"), Spec: s3Srv.ExternalSpec(externalspec.FormatParquet)},
		)
		require.NoError(t, err)
		require.Len(t, packed.ListFooterBundleFiles(t, sourceBase), 1)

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
		require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	})

	// 2) Positive control: same-segment OCF bundle path succeeds in prepareSegmentCopy.
	t.Run("same_segment_bundle_path_accepted", func(t *testing.T) {
		okBase := path.Join(root, "insert_log/100/10/12")
		rawOCF := packed.EncodeManifestV11ForTest(t, []string{"s3://lake/table/part-0.parquet"}, []string{"footers-owned.vortex"})
		require.NoError(t, cm.Write(ctx, path.Join(okBase, packed.ManifestDir, "manifest-1.avro"), rawOCF))
		require.NoError(t, cm.Write(ctx, path.Join(okBase, packed.ManifestDir, "footers-owned.vortex"), []byte("bundle")))

		source := &datapb.CopySegmentSource{
			CollectionId: 100, PartitionId: 10, SegmentId: 12,
			StorageVersion: storage.StorageV3, ManifestPath: packed.MarshalManifestPath(okBase, 1),
			IsExternalCollection: true, NumOfRows: 1,
		}
		target := &datapb.CopySegmentTarget{CollectionId: 200, PartitionId: 20, SegmentId: 22, TargetRootPath: root}
		plan, err := prepareSegmentCopy(ctx, cm, cfg, source, target)
		require.NoError(t, err)
		require.NotNil(t, plan)
		require.Len(t, plan.mappings, 2, "same-segment manifest + owned bundle must be planned")
	})

	// 3) Negative controls: out-of-ownership bundle references must be rejected with
	//    ErrDataIntegrity BEFORE any copy call is dispatched.
	for _, tc := range []struct {
		name       string
		segID      int64
		bundlePath string
	}{
		{name: "out_of_ownership_bundle_path_rejected", segID: 13, bundlePath: "../../../../999/10/99/_metadata/footers-foreign.vortex"},
		{name: "nested_subdir_bundle_path_rejected", segID: 14, bundlePath: "sub/footers-nested.vortex"},
		{name: "foreign_uri_bundle_path_rejected", segID: 15, bundlePath: "s3://other-bucket/footers-foreign.vortex"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			badBase := path.Join(root, "insert_log/100/10", strconv.FormatInt(tc.segID, 10))
			rawOCF := packed.EncodeManifestV11ForTest(t, []string{"s3://lake/table/part-0.parquet"}, []string{tc.bundlePath})
			require.NoError(t, cm.Write(ctx, path.Join(badBase, packed.ManifestDir, "manifest-1.avro"), rawOCF))

			var copyCalls atomic.Int32
			store := newCopySegmentStoreMock(t, func(ctx context.Context, _, src, _, dst string) error {
				copyCalls.Add(1)
				return nil
			})
			source := &datapb.CopySegmentSource{
				CollectionId: 100, PartitionId: 10, SegmentId: tc.segID,
				StorageVersion: storage.StorageV3, ManifestPath: packed.MarshalManifestPath(badBase, 1),
				IsExternalCollection: true, NumOfRows: 1,
			}
			target := &datapb.CopySegmentTarget{CollectionId: 200, PartitionId: 20, SegmentId: tc.segID + 100, TargetRootPath: root}
			_, _, err := CopySegmentAndIndexFiles(ctx, make(chan struct{}, 2), cm, cfg, cfg, store, "", "", source, target, nil)
			require.ErrorIs(t, err, merr.ErrDataIntegrity, "out-of-ownership bundle %q must be rejected with ErrDataIntegrity", tc.bundlePath)
			require.Zero(t, copyCalls.Load(), "rejected segment must dispatch 0 copy calls")
		})
	}
}

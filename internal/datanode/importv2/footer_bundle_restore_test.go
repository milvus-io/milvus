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
	"path"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/externalspec"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestRestoreExternalFooterBundle(t *testing.T) {
	packed.SaveFooterBundleConfigForTest(t, true, true)
	ctx := context.Background()
	root := t.TempDir()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: root, BucketName: root}

	s3Srv := packed.NewTestExternalS3Server(t, "restore-lake")
	externalURI := s3Srv.ObjectURI("ext/part.parquet")

	t.Run("copy_pinned_bundle", func(t *testing.T) {
		wantRows := []packed.TestParquetRow{{ID: 10, Text: "r0", Val: 1.5}, {ID: 20, Text: "r1", Val: 2.5}}
		parquetBytes := packed.WriteTestParquetBytes(t, wantRows)
		s3Srv.Put("ext/part.parquet", parquetBytes)

		sourceBase := path.Join(root, "insert_log/100/10/1")
		pinnedManifest, err := packed.CreateSegmentManifestWithBasePathAndExtfs(
			ctx, sourceBase, externalspec.FormatParquet, []string{"id", "text", "val"},
			[]packed.Fragment{{FilePath: externalURI, EndRow: 2, RowCount: 2}}, cfg,
			packed.ExternalSpecContext{CollectionID: 100, Source: s3Srv.SourceURI("ext"), Spec: s3Srv.ExternalSpec(externalspec.FormatParquet)},
		)
		require.NoError(t, err)
		sourceBundles := packed.ListFooterBundleFiles(t, sourceBase)
		require.Len(t, sourceBundles, 1)
		sourceManifestObj, err := packed.ManifestFilePath(pinnedManifest)
		require.NoError(t, err)

		var mu sync.Mutex
		var copiedSources []string
		targetStore := newCopySegmentStoreMock(t, func(ctx context.Context, _, src, _, dst string) error {
			mu.Lock()
			copiedSources = append(copiedSources, src)
			mu.Unlock()
			return cm.Copy(ctx, src, dst)
		})
		source := &datapb.CopySegmentSource{
			CollectionId: 100, PartitionId: 10, SegmentId: 1, StorageVersion: storage.StorageV3,
			ManifestPath: pinnedManifest, IsExternalCollection: true, NumOfRows: 2,
		}
		target := &datapb.CopySegmentTarget{CollectionId: 200, PartitionId: 20, SegmentId: 2, TargetRootPath: root}

		result, _, err := CopySegmentAndIndexFiles(ctx, make(chan struct{}, 2), cm, cfg, cfg, targetStore, "", "", source, target, nil)
		require.NoError(t, err)
		require.ElementsMatch(t, []string{sourceManifestObj, sourceBundles[0]}, copiedSources)

		restoredInv, err := packed.ReadManifestFiles(ctx, result.GetManifestPath(), cfg)
		require.NoError(t, err)
		require.Equal(t, []string{externalURI}, restoredInv.ColumnFiles)
		v3Stats := buildCopiedV3SegmentStats(restoredInv, map[string]int64{
			externalURI: int64(len(parquetBytes)),
			path.Join(root, "insert_log/200/20/2", packed.ManifestDir, filepath.Base(sourceBundles[0])): 128,
		})
		require.Equal(t, int64(1), v3Stats.GetInsertBinlogCount())
		require.Equal(t, int64(len(parquetBytes)), v3Stats.GetInsertBinlogSize())

		require.NoError(t, os.RemoveAll(sourceBase))
		s3Srv.Put("ext/part.parquet", packed.ScrambleParquetTailBytes(t, parquetBytes))
		gotRows, err := packed.ReadParquetRowsFromManifest(t, result.GetManifestPath(), cfg, packed.ExternalReaderContext{
			CollectionID: 200, Source: s3Srv.SourceURI("ext"), Spec: s3Srv.ExternalSpec(externalspec.FormatParquet),
		})
		require.NoError(t, err)
		require.Equal(t, wantRows, gotRows)
	})

	t.Run("bundle_copy_error_fails_restore", func(t *testing.T) {
		failBase := path.Join(root, "insert_log/100/10/11")
		require.NoError(t, cm.Write(ctx, path.Join(failBase, packed.ManifestDir, "manifest-1.avro"),
			packed.EncodeManifestV11ForTest(t, []string{externalURI}, []string{"footers-owned.vortex"})))
		require.NoError(t, cm.Write(ctx, path.Join(failBase, packed.ManifestDir, "footers-owned.vortex"), make([]byte, 128)))
		failStore := newCopySegmentStoreMock(t, func(ctx context.Context, _, src, _, dst string) error {
			if strings.Contains(filepath.Base(src), "footers-") {
				return merr.ErrServiceUnavailable
			}
			return cm.Copy(ctx, src, dst)
		})
		_, _, err := CopySegmentAndIndexFiles(ctx, make(chan struct{}, 2), cm, cfg, cfg, failStore, "", "",
			&datapb.CopySegmentSource{CollectionId: 100, PartitionId: 10, SegmentId: 11, StorageVersion: storage.StorageV3, ManifestPath: packed.MarshalManifestPath(failBase, 1), IsExternalCollection: true, NumOfRows: 1},
			&datapb.CopySegmentTarget{CollectionId: 200, PartitionId: 20, SegmentId: 21, TargetRootPath: root}, nil)
		require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	})

	t.Run("reject_foreign_bundle_before_copy", func(t *testing.T) {
		badBase := path.Join(root, "insert_log/100/10/13")
		require.NoError(t, cm.Write(ctx, path.Join(badBase, packed.ManifestDir, "manifest-1.avro"),
			packed.EncodeManifestV11ForTest(t, []string{externalURI}, []string{"../../../../999/10/99/_metadata/footers-foreign.vortex"})))
		var copyCalls atomic.Int32
		noopStore := newCopySegmentStoreMock(t, func(context.Context, string, string, string, string) error {
			copyCalls.Add(1)
			return nil
		})
		_, _, err := CopySegmentAndIndexFiles(ctx, make(chan struct{}, 2), cm, cfg, cfg, noopStore, "", "",
			&datapb.CopySegmentSource{CollectionId: 100, PartitionId: 10, SegmentId: 13, StorageVersion: storage.StorageV3, ManifestPath: packed.MarshalManifestPath(badBase, 1), IsExternalCollection: true, NumOfRows: 1},
			&datapb.CopySegmentTarget{CollectionId: 200, PartitionId: 20, SegmentId: 23, TargetRootPath: root}, nil)
		require.ErrorIs(t, err, merr.ErrDataIntegrity)
		require.Zero(t, copyCalls.Load())
	})
}

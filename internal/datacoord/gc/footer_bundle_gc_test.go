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

package gc

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/externalspec"
)

// TestF5_GCReclaimsDroppedExternalBundleAndProtectsSibling verifies that normal
// V3 GC (RemoveDroppedSegmentFiles) reclaims _metadata/footers-*.vortex together
// with the dropped segment's manifest base directory, does NOT touch a sibling
// live segment sharing a numeric prefix (2001 vs 20010), and never deletes the
// external source Parquet file.
func TestF5_GCReclaimsDroppedExternalBundleAndProtectsSibling(t *testing.T) {
	packed.SaveFooterBundleConfigForTest(t, true, true)

	ctx := context.Background()
	root := t.TempDir()
	extDir := t.TempDir()
	extParquet := filepath.Join(extDir, "source.parquet")
	packed.WriteTestParquetFile(t, extParquet, []packed.TestParquetRow{
		{ID: 1, Text: "a", Val: 1},
		{ID: 2, Text: "b", Val: 2},
		{ID: 3, Text: "c", Val: 3},
	})

	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: root, BucketName: root}
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	extCtx := packed.ExternalSpecContext{
		CollectionID: 100,
		Source:       "s3://lake/gc-test/",
		Spec:         `{"format":"parquet"}`,
	}
	frags := []packed.Fragment{{FragmentID: 0, FilePath: extParquet, StartRow: 0, EndRow: 3, RowCount: 3}}

	droppedBase := storage.SegmentManifestBasePath(root, 100, 10, 2001)
	droppedManifest, err := packed.CreateSegmentManifestWithBasePathAndExtfs(
		ctx, droppedBase, externalspec.FormatParquet, []string{"id", "text", "val"}, frags, cfg, extCtx,
	)
	require.NoError(t, err)
	droppedBundles := packed.ListFooterBundleFiles(t, droppedBase)
	require.NotEmpty(t, droppedBundles, "dropped external segment must have a footer bundle before GC")

	// Sibling live segment 20010 shares prefix "2001" and must stay protected.
	siblingBase := storage.SegmentManifestBasePath(root, 100, 10, 20010)
	siblingManifest, err := packed.CreateSegmentManifestWithBasePathAndExtfs(
		ctx, siblingBase, externalspec.FormatParquet, []string{"id", "text", "val"}, frags, cfg, extCtx,
	)
	require.NoError(t, err)
	siblingBundles := packed.ListFooterBundleFiles(t, siblingBase)
	require.NotEmpty(t, siblingBundles, "live sibling segment must have its own footer bundle")

	gc := NewGarbageCollector(nil, nil, GcOption{Cli: cm})
	droppedSeg := &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:             2001,
			CollectionID:   100,
			PartitionID:    10,
			State:          commonpb.SegmentState_Dropped,
			StorageVersion: storage.StorageV3,
			ManifestPath:   droppedManifest,
		},
	}
	require.NoError(t, gc.RemoveDroppedSegmentFiles(ctx, droppedSeg, nil, nil))

	// Dropped segment's manifest and footer bundle must be gone.
	require.Empty(t, packed.ListFooterBundleFiles(t, droppedBase), "GC must reclaim dropped segment's footer bundles")
	droppedManifestObj, err := packed.ManifestFilePath(droppedManifest)
	require.NoError(t, err)
	_, err = os.Stat(droppedManifestObj)
	require.True(t, os.IsNotExist(err), "GC must reclaim dropped segment's manifest")

	// Sibling segment 20010 and its footer bundle must stay completely intact.
	require.Equal(t, siblingBundles, packed.ListFooterBundleFiles(t, siblingBase), "GC must not delete sibling segment's footer bundles")
	siblingManifestObj, err := packed.ManifestFilePath(siblingManifest)
	require.NoError(t, err)
	_, err = os.Stat(siblingManifestObj)
	require.NoError(t, err)

	// External source Parquet file must stay completely untouched.
	_, err = os.Stat(extParquet)
	require.NoError(t, err, "GC must never delete external source Parquet files")
}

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

package gc

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/apache/arrow/go/v17/parquet"
	"github.com/apache/arrow/go/v17/parquet/pqarrow"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/externalspec"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func writeSimpleGCParquet(t *testing.T, filePath string) {
	t.Helper()
	as := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
	}, nil)
	b := array.NewRecordBuilder(memory.DefaultAllocator, as)
	defer b.Release()
	b.Field(0).(*array.Int64Builder).AppendValues([]int64{1, 2, 3}, nil)
	rec := b.NewRecord()
	defer rec.Release()
	var buf bytes.Buffer
	w, err := pqarrow.NewFileWriter(as, &buf, parquet.NewWriterProperties(), pqarrow.DefaultWriterProps())
	require.NoError(t, err)
	require.NoError(t, w.Write(rec))
	require.NoError(t, w.Close())
	require.NoError(t, os.MkdirAll(filepath.Dir(filePath), 0o755))
	require.NoError(t, os.WriteFile(filePath, buf.Bytes(), 0o600))
}

func listGCBundles(t *testing.T, basePath string) []string {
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
	return out
}

// TestF5_GCReclaimsDroppedExternalBundleAndProtectsSibling verifies that normal
// V3 GC (RemoveDroppedSegmentFiles) reclaims _metadata/footers-*.vortex together
// with the dropped segment's manifest base directory, does NOT touch a sibling
// live segment sharing a numeric prefix (2001 vs 20010), and never deletes the
// external source Parquet file.
func TestF5_GCReclaimsDroppedExternalBundleAndProtectsSibling(t *testing.T) {
	paramtable.Init()
	pt := paramtable.Get()
	const writeKey = "common.storage.footerBundle.writeEnabled"
	orig := pt.GetWithDefault(writeKey, "")
	t.Cleanup(func() {
		if orig == "" {
			_ = pt.Reset(writeKey)
		} else {
			_ = pt.Save(writeKey, orig)
		}
	})
	require.NoError(t, pt.Save(writeKey, "true"))

	ctx := context.Background()
	root := t.TempDir()
	extDir := t.TempDir()
	extParquet := filepath.Join(extDir, "source.parquet")
	writeSimpleGCParquet(t, extParquet)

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
		ctx, droppedBase, externalspec.FormatParquet, []string{"id"}, frags, cfg, extCtx,
	)
	require.NoError(t, err)
	droppedBundles := listGCBundles(t, droppedBase)
	require.NotEmpty(t, droppedBundles, "dropped external segment must have a footer bundle before GC")

	// Sibling live segment 20010 shares prefix "2001" and must stay protected.
	siblingBase := storage.SegmentManifestBasePath(root, 100, 10, 20010)
	siblingManifest, err := packed.CreateSegmentManifestWithBasePathAndExtfs(
		ctx, siblingBase, externalspec.FormatParquet, []string{"id"}, frags, cfg, extCtx,
	)
	require.NoError(t, err)
	siblingBundles := listGCBundles(t, siblingBase)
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
	require.Empty(t, listGCBundles(t, droppedBase), "GC must reclaim dropped segment's footer bundles")
	droppedManifestObj, err := packed.ManifestFilePath(droppedManifest)
	require.NoError(t, err)
	_, err = os.Stat(droppedManifestObj)
	require.True(t, os.IsNotExist(err), "GC must reclaim dropped segment's manifest")

	// Sibling segment 20010 and its footer bundle must stay completely intact.
	require.Equal(t, siblingBundles, listGCBundles(t, siblingBase), "GC must not delete sibling segment's footer bundles")
	siblingManifestObj, err := packed.ManifestFilePath(siblingManifest)
	require.NoError(t, err)
	_, err = os.Stat(siblingManifestObj)
	require.NoError(t, err)

	// External source Parquet file must stay completely untouched.
	_, err = os.Stat(extParquet)
	require.NoError(t, err, "GC must never delete external source Parquet files")
}

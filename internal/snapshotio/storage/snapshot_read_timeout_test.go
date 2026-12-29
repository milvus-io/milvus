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

package storage

import (
	"context"
	"path"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	milvusstorage "github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	snapshotio "github.com/milvus-io/milvus/pkg/v3/snapshotio/format"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type timeoutProbeChunkManager struct {
	milvusstorage.ChunkManager
	readFn func(ctx context.Context, filePath string) ([]byte, error)
}

func (m *timeoutProbeChunkManager) Read(ctx context.Context, filePath string) ([]byte, error) {
	return m.readFn(ctx, filePath)
}

func TestWithSnapshotReadTimeout_BoundsSingleReadAndPreservesMultiFileProgress(t *testing.T) {
	metaPath := path.Join(SnapshotRootPath, "1", SnapshotMetadataSubPath, "snap.json")
	manifestPaths := []string{
		path.Join(SnapshotRootPath, "1", SnapshotManifestsSubPath, "1.avro"),
		path.Join(SnapshotRootPath, "1", SnapshotManifestsSubPath, "2.avro"),
		path.Join(SnapshotRootPath, "1", SnapshotManifestsSubPath, "3.avro"),
		path.Join(SnapshotRootPath, "1", SnapshotManifestsSubPath, "4.avro"),
	}
	metaBytes, err := snapshotio.MarshalSnapshotMetadata(&datapb.SnapshotMetadata{
		FormatVersion: snapshotio.SnapshotFormatVersion,
		SnapshotInfo:  &datapb.SnapshotInfo{Id: 10, CollectionId: 1, Name: "snap"},
		Collection:    &datapb.CollectionDescription{},
		ManifestList:  manifestPaths,
	})
	require.NoError(t, err)

	manifests := make(map[string][]byte, len(manifestPaths))
	for i, mp := range manifestPaths {
		segBytes, marshalErr := snapshotio.MarshalSegmentManifest(&datapb.SegmentDescription{
			SegmentId: int64(100 + i),
		})
		require.NoError(t, marshalErr)
		manifests[mp] = segBytes
	}

	t.Run("multi-file healthy snapshot exceeds per-read timeout without failing", func(t *testing.T) {
		var reads atomic.Int32
		var missingDeadline atomic.Bool
		cm := &timeoutProbeChunkManager{
			readFn: func(ctx context.Context, filePath string) ([]byte, error) {
				if _, hasDeadline := ctx.Deadline(); !hasDeadline {
					missingDeadline.Store(true)
				}
				reads.Add(1)
				select {
				case <-time.After(35 * time.Millisecond):
				case <-ctx.Done():
					return nil, ctx.Err()
				}
				if filePath == metaPath {
					return metaBytes, nil
				}
				return manifests[filePath], nil
			},
		}
		reader := NewSnapshotReader(cm, WithManifestReadPermits(make(chan struct{}, 1)))
		ctx := WithSnapshotReadTimeout(context.Background(), 90*time.Millisecond)
		// 1 metadata + 4 serial manifests * 35ms = ~175ms > 90ms per-object timeout.
		data, readErr := reader.ReadSnapshot(ctx, metaPath, true)
		require.NoError(t, readErr)
		require.False(t, missingDeadline.Load())
		require.Len(t, data.Segments, len(manifestPaths))
		require.EqualValues(t, 1+len(manifestPaths), reads.Load())
	})

	t.Run("single stalled object read times out promptly and cancels context", func(t *testing.T) {
		var ctxCanceled atomic.Bool
		cm := &timeoutProbeChunkManager{
			readFn: func(ctx context.Context, filePath string) ([]byte, error) {
				if filePath == metaPath {
					return metaBytes, nil
				}
				if filePath == manifestPaths[1] {
					<-ctx.Done()
					ctxCanceled.Store(true)
					return nil, ctx.Err()
				}
				return manifests[filePath], nil
			},
		}
		reader := NewSnapshotReader(cm, WithManifestReadPermits(make(chan struct{}, 2)))
		ctx := WithSnapshotReadTimeout(context.Background(), 60*time.Millisecond)
		start := time.Now()
		_, readErr := reader.ReadSnapshot(ctx, metaPath, true)
		require.ErrorIs(t, readErr, context.DeadlineExceeded)
		require.True(t, ctxCanceled.Load())
		require.Less(t, time.Since(start), 2*time.Second)
	})
}

func TestWithSnapshotReadTimeout_PreservesDefaultBehaviorAndParentCancel(t *testing.T) {
	metaPath := path.Join(SnapshotRootPath, "1", SnapshotMetadataSubPath, "snap.json")
	metaBytes, err := snapshotio.MarshalSnapshotMetadata(&datapb.SnapshotMetadata{
		FormatVersion: snapshotio.SnapshotFormatVersion,
		SnapshotInfo:  &datapb.SnapshotInfo{Id: 10, CollectionId: 1, Name: "snap"},
		Collection:    &datapb.CollectionDescription{},
	})
	require.NoError(t, err)

	t.Run("non-CopySegment caller retains no added deadline", func(t *testing.T) {
		cm := &timeoutProbeChunkManager{
			readFn: func(ctx context.Context, _ string) ([]byte, error) {
				_, hasDeadline := ctx.Deadline()
				require.False(t, hasDeadline)
				return metaBytes, nil
			},
		}
		reader := NewSnapshotReader(cm)
		data, readErr := reader.ReadSnapshot(context.Background(), metaPath, false)
		require.NoError(t, readErr)
		require.EqualValues(t, 10, data.SnapshotInfo.GetId())
	})

	t.Run("earlier parent cancellation wins over longer per-read timeout", func(t *testing.T) {
		parentCtx, cancel := context.WithCancel(context.Background())
		cm := &timeoutProbeChunkManager{
			readFn: func(ctx context.Context, _ string) ([]byte, error) {
				cancel()
				<-ctx.Done()
				return nil, ctx.Err()
			},
		}
		reader := NewSnapshotReader(cm)
		ctx := WithSnapshotReadTimeout(parentCtx, 30*time.Second)
		_, readErr := reader.ReadSnapshot(ctx, metaPath, false)
		require.ErrorIs(t, readErr, context.Canceled)
	})

	t.Run("deferred manifest index resolution propagates timeout key without starting timer before permit", func(t *testing.T) {
		paramtable.Init()
		manifestPath := `{"base_path":"insert_log/1/2/1","ver":1}`
		newSnap := func() *SnapshotData {
			return &SnapshotData{
				SnapshotInfo:           &datapb.SnapshotInfo{Id: 1, CollectionId: 1},
				IndexFilesFromManifest: true,
				BuildIDs:               []int64{101},
				Indexes:                []*indexpb.IndexInfo{{IndexID: 10, FieldID: 100}},
				Segments: []*datapb.SegmentDescription{
					{
						SegmentId:        1,
						PartitionId:      2,
						ManifestPath:     manifestPath,
						StorageVersion:   milvusstorage.StorageV3,
						ManifestHasIndex: proto.Bool(true),
					},
				},
			}
		}
		cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: "files"}

		var calls atomic.Int32
		var sawDeadline atomic.Bool
		err := ResolveSnapshotIndexFilesWithStats(context.Background(), newSnap(), cfg,
			func(ctx context.Context, _ *packed.ManifestIOContext, resolvedManifestPath string, _ *indexpb.StorageConfig) ([]packed.ManifestIndexInfo, error) {
				calls.Add(1)
				opCtx, cancel := ApplySnapshotReadTimeout(ctx)
				defer cancel()
				_, hasDeadline := opCtx.Deadline()
				sawDeadline.Store(hasDeadline)
				prefix := metautil.NewIndexPathBuilder(
					cfg.GetRootPath(), indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_SEGMENT_ROOTED,
					1, 2, 1, 101, 1,
				).WithManifestPath(resolvedManifestPath).BuildPrefix()
				return []packed.ManifestIndexInfo{{
					BuildID:               101,
					IndexID:               10,
					FieldID:               100,
					IndexName:             "idx",
					IndexType:             "HNSW",
					IndexVersion:          1,
					IndexStorePathVersion: indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_SEGMENT_ROOTED,
					Path:                  prefix,
					IndexFileKeys:         []string{"index_0"},
				}}, nil
			}, nil)
		require.NoError(t, err)
		require.EqualValues(t, 1, calls.Load())
		require.False(t, sawDeadline.Load(), "default caller without WithSnapshotReadTimeout must not get a deadline")

		calls.Store(0)
		var sawPrePermitDeadline atomic.Bool
		var sawPostPermitDeadline atomic.Bool
		err = ResolveSnapshotIndexFilesWithStats(WithSnapshotReadTimeout(context.Background(), 50*time.Millisecond), newSnap(), cfg,
			func(ctx context.Context, _ *packed.ManifestIOContext, _ string, _ *indexpb.StorageConfig) ([]packed.ManifestIndexInfo, error) {
				calls.Add(1)
				_, preHasDeadline := ctx.Deadline()
				sawPrePermitDeadline.Store(preHasDeadline)
				opCtx, cancel := ApplySnapshotReadTimeout(ctx)
				defer cancel()
				_, postHasDeadline := opCtx.Deadline()
				sawPostPermitDeadline.Store(postHasDeadline)
				<-opCtx.Done()
				return nil, opCtx.Err()
			}, nil)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.EqualValues(t, 1, calls.Load())
		require.False(t, sawPrePermitDeadline.Load(), "deadline must not start before reader acquires shared manifest permit")
		require.True(t, sawPostPermitDeadline.Load(), "ApplySnapshotReadTimeout must attach deadline after permit acquisition")
	})
}

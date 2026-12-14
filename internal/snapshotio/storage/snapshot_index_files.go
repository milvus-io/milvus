// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package storage

import (
	"context"

	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	snapshotio "github.com/milvus-io/milvus/pkg/v3/snapshotio/format"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// ManifestIndexReader reads a pinned manifest using the caller's I/O admission.
type ManifestIndexReader func(context.Context, *packed.ManifestIOContext, string, *indexpb.StorageConfig) ([]packed.ManifestIndexInfo, error)

// ResolveSnapshotIndexFiles fills the missing file records of a snapshot read from
// storage. The explicit records and the pinned BuildIDs together define the
// inventory. The caller owns the snapshot and supplies the source storage config.
func ResolveSnapshotIndexFiles(ctx context.Context, snapshot *SnapshotData, config *indexpb.StorageConfig, read ManifestIndexReader) error {
	_, err := resolveSnapshotIndexFiles(ctx, snapshot, config, read, true)
	return err
}

// ResolveSnapshotShardIndexFiles resolves deferred manifest index files for a
// subset of segments (such as one distributed export shard) against the
// snapshot's global BuildID inventory.
func ResolveSnapshotShardIndexFiles(ctx context.Context, snapshot *SnapshotData, config *indexpb.StorageConfig, read ManifestIndexReader) ([]int64, error) {
	return resolveSnapshotIndexFiles(ctx, snapshot, config, read, false)
}

func resolveSnapshotIndexFiles(ctx context.Context, snapshot *SnapshotData, config *indexpb.StorageConfig, read ManifestIndexReader, requireComplete bool) ([]int64, error) {
	if snapshot == nil || !snapshot.IndexFilesFromManifest {
		return nil, nil
	}
	if config == nil {
		config = packed.CreateStorageConfig()
	}
	limit := max(1, paramtable.Get().DataCoordCfg.SegmentIndexManifestLoadConcurrency.GetAsInt())
	if connections := config.GetMaxConnections(); connections > 0 {
		limit = min(limit, int(connections))
	}
	var boundRead snapshotio.ManifestIndexReader
	if read != nil {
		io := packed.NewManifestIOContext(limit)
		defer io.Close()
		boundRead = func(readCtx context.Context, manifestPath string) ([]packed.ManifestIndexInfo, error) {
			return read(readCtx, io, manifestPath, config)
		}
	}
	return snapshotio.ResolveManifestIndexFiles(ctx, snapshotio.ManifestIndexResolveInput{
		MetadataPath:           snapshot.MetadataPath,
		Layout:                 snapshot.Layout,
		ManifestPaths:          snapshot.ManifestPaths,
		CollectionID:           snapshot.SnapshotInfo.GetCollectionId(),
		BuildIDs:               snapshot.BuildIDs,
		Indexes:                snapshot.Indexes,
		Segments:               snapshot.Segments,
		IndexFilesFromManifest: snapshot.IndexFilesFromManifest,
		RootPath:               config.GetRootPath(),
		StorageType:            config.GetStorageType(),
		Concurrency:            limit,
		RequireComplete:        requireComplete,
	}, boundRead)
}

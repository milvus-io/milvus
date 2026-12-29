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
	"sync"
	"time"

	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	snapshotio "github.com/milvus-io/milvus/pkg/v3/snapshotio/format"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// ManifestIndexReader reads a pinned manifest using the caller's I/O admission.
type ManifestIndexReader func(context.Context, *packed.ManifestIOContext, string, *indexpb.StorageConfig) ([]packed.ManifestIndexInfo, error)

// ManifestSnapshotMetaReader reads both index and inline stats metadata from a
// pinned manifest in one native read.
type ManifestSnapshotMetaReader func(context.Context, *packed.ManifestIOContext, string, *indexpb.StorageConfig) (packed.ManifestSnapshotMeta, error)

// ResolveSnapshotIndexFiles fills the missing file records of a snapshot read from
// storage. The explicit records and the pinned BuildIDs together define the
// inventory. The caller owns the snapshot and supplies the source storage config.
func ResolveSnapshotIndexFiles(ctx context.Context, snapshot *SnapshotData, config *indexpb.StorageConfig, read ManifestIndexReader) error {
	_, err := resolveSnapshotIndexFiles(ctx, snapshot, config, read, nil, true)
	return err
}

// ResolveSnapshotIndexFilesWithStats resolves deferred manifest index files and,
// when readMeta is provided, captures inline text/JSON stats in the same native
// manifest read so restore does not read the manifest a second time.
func ResolveSnapshotIndexFilesWithStats(ctx context.Context, snapshot *SnapshotData, config *indexpb.StorageConfig, read ManifestIndexReader, readMeta ManifestSnapshotMetaReader) error {
	_, err := resolveSnapshotIndexFiles(ctx, snapshot, config, read, readMeta, true)
	return err
}

// ResolveSnapshotShardIndexFiles resolves deferred manifest index files for a
// subset of segments (such as one distributed export shard) against the
// snapshot's global BuildID inventory.
func ResolveSnapshotShardIndexFiles(ctx context.Context, snapshot *SnapshotData, config *indexpb.StorageConfig, read ManifestIndexReader) ([]int64, error) {
	return resolveSnapshotIndexFiles(ctx, snapshot, config, read, nil, false)
}

func resolveSnapshotIndexFiles(ctx context.Context, snapshot *SnapshotData, config *indexpb.StorageConfig, read ManifestIndexReader, readMeta ManifestSnapshotMetaReader, requireComplete bool) ([]int64, error) {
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

	var inlineStatsByPath map[string]int64
	if readMeta != nil {
		inlineStatsSegments := make(map[int64]bool)
		for _, entry := range snapshot.StorageManifests {
			if sm := entry.GetSegmentMeta(); sm != nil && (len(sm.GetTextIndexBuildIds()) > 0 || len(sm.GetJsonKeyIndexBuildIds()) > 0) {
				inlineStatsSegments[entry.GetSegmentId()] = true
			}
		}
		if len(inlineStatsSegments) > 0 {
			inlineStatsByPath = make(map[string]int64, len(inlineStatsSegments))
			for _, segment := range snapshot.Segments {
				if !inlineStatsSegments[segment.GetSegmentId()] || !segment.GetManifestHasIndex() {
					continue
				}
				revision, err := packed.ParseManifestPath(segment.GetManifestPath())
				if err != nil || revision.ManifestVersion <= packed.ManifestEarliest || revision.BasePath == "" {
					continue
				}
				base, err := snapshotio.NormalizeSnapshotPathReference(revision.BasePath)
				if err != nil {
					continue
				}
				committed := packed.CommittedManifestPath(base, revision.ManifestVersion, revision.Size, config.GetStorageType())
				inlineStatsByPath[committed] = segment.GetSegmentId()
			}
		}
	}

	var boundRead snapshotio.ManifestIndexReader
	var statsMu sync.Mutex
	var resolvedStats map[int64]packed.ManifestSnapshotMeta
	if read != nil || readMeta != nil {
		// Pass the duration down to the executor. Only it knows when both
		// the caller's read slot and the process-wide FFI slot are held.
		timeout, _ := ctx.Value(snapshotReadTimeoutKey{}).(time.Duration)
		io := packed.NewManifestReadIOContext(limit, timeout)
		defer io.Close()
		boundRead = func(readCtx context.Context, manifestPath string) ([]packed.ManifestIndexInfo, error) {
			if readMeta != nil {
				if segID, needStats := inlineStatsByPath[manifestPath]; needStats {
					meta, err := readMeta(readCtx, io, manifestPath, config)
					if err != nil {
						return nil, err
					}
					statsMu.Lock()
					if resolvedStats == nil {
						resolvedStats = make(map[int64]packed.ManifestSnapshotMeta)
					}
					resolvedStats[segID] = meta
					statsMu.Unlock()
					return meta.Indexes, nil
				}
			}
			if read == nil {
				return nil, merr.WrapErrServiceInternalMsg("snapshot manifest index reader is not configured")
			}
			return read(readCtx, io, manifestPath, config)
		}
	}
	ids, err := snapshotio.ResolveManifestIndexFiles(ctx, snapshotio.ManifestIndexResolveInput{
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
	if err != nil {
		return nil, err
	}
	if len(resolvedStats) > 0 {
		if snapshot.ResolvedManifestStats == nil {
			snapshot.ResolvedManifestStats = make(map[int64]packed.ManifestSnapshotMeta, len(resolvedStats))
		}
		for segID, meta := range resolvedStats {
			snapshot.ResolvedManifestStats[segID] = meta
		}
	}
	return ids, nil
}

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

package snapshotio

import (
	"context"
	"path"
	"path/filepath"
	"strings"

	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/snapshotio/format"
	"github.com/milvus-io/milvus/pkg/v3/storagev2"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// listSnapshotExportFiles inventories V3 data from the pinned manifest and
// uses Avro-backed inventories verbatim. For summary-mode snapshots
// (IndexFilesFromManifest), it reuses the single pinned manifest read to
// resolve deferred indexes; inline segments select live native entries.
func listSnapshotExportFiles(ctx context.Context, snapshot *snapshotData,
	sourceRoot, targetRoot, sourceBucket string, permits chan struct{},
	readManifest ManifestReader, readManifestWithStats ManifestReader,
) ([]SnapshotFileRef, []int64, []int64, error) {
	if permits != nil && cap(permits) == 0 {
		return nil, nil, nil, merr.WrapErrServiceInternalMsg("export manifest permits must be buffered")
	}
	sourceIdentity, completeSourceURI, err := format.ParseSnapshotURIIdentity(snapshot.MetadataPath)
	if err != nil {
		return nil, nil, nil, err
	}
	collector := format.NewSnapshotFileRefCollector(false)
	var resolvedBuildIDs []int64
	var retiredBuildIDs []int64
	var seenBuildIDs map[int64]struct{}
	seenRetiredBuildIDs := make(map[int64]struct{})
	if snapshot.IndexFilesFromManifest {
		seenBuildIDs = make(map[int64]struct{})
	}
	recordBuildIDs := func(ids []int64) error {
		for _, id := range ids {
			if _, dup := seenBuildIDs[id]; dup {
				return merr.WrapErrDataIntegrityMsg("duplicate build %d in pinned snapshot manifests", id)
			}
			seenBuildIDs[id] = struct{}{}
			resolvedBuildIDs = append(resolvedBuildIDs, id)
		}
		return nil
	}
	recordRetiredBuildIDs := func(ids []int64) {
		for _, id := range ids {
			if _, exists := seenRetiredBuildIDs[id]; !exists {
				seenRetiredBuildIDs[id] = struct{}{}
				retiredBuildIDs = append(retiredBuildIDs, id)
			}
		}
	}
	inlineSegments := format.InlineV3Segments(snapshot.StorageManifests)
	liveIndexes := make(map[int64]*indexpb.IndexInfo, len(snapshot.Indexes))
	for _, index := range snapshot.Indexes {
		if index == nil {
			continue
		}
		if format.IsJSONFlatIndex(typeutil.GetFieldByID(snapshot.Collection.GetSchema(), index.GetFieldID()).GetDataType(), index.GetIndexParams()) {
			continue
		}
		liveIndexes[index.GetIndexID()] = index
	}
	sourceStorageType := "local"
	if strings.TrimSpace(sourceBucket) != "" {
		sourceStorageType = "remote"
	}
	inventory := func(segment *datapb.SegmentDescription) error {
		if permits != nil {
			select {
			case permits <- struct{}{}:
				defer func() { <-permits }()
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		isInline := inlineSegments[segment.GetSegmentId()] != nil
		needStats := isInline && (len(segment.GetTextIndexFiles()) > 0 || len(segment.GetJsonKeyIndexFiles()) > 0)
		reader := readManifest
		if needStats && readManifestWithStats != nil {
			reader = readManifestWithStats
		}
		segInventory, err := EnumerateSegmentFiles(ctx, segment, reader)
		if err != nil {
			return err
		}
		one := *snapshot
		one.Segments = []*datapb.SegmentDescription{segment}
		if snapshot.IndexFilesFromManifest {
			var readIndexes format.ManifestIndexReader
			if segment.GetStorageVersion() >= storageV3 && segInventory.Manifest != nil {
				readIndexes = func(context.Context, string) ([]storagev2.ManifestIndexInfo, error) {
					return segInventory.Manifest.Indexes, nil
				}
			}
			ids, err := format.ResolveManifestIndexFiles(ctx, format.ManifestIndexResolveInput{
				MetadataPath:           one.MetadataPath,
				Layout:                 one.Layout,
				ManifestPaths:          one.ManifestPaths,
				CollectionID:           one.SnapshotInfo.GetCollectionId(),
				BuildIDs:               one.BuildIDs,
				Indexes:                one.Indexes,
				Segments:               one.Segments,
				IndexFilesFromManifest: one.IndexFilesFromManifest,
				RootPath:               sourceRoot,
				StorageType:            sourceStorageType,
				Concurrency:            1,
				RequireComplete:        false,
			}, readIndexes)
			if err != nil {
				return err
			}
			if err := recordBuildIDs(ids); err != nil {
				return err
			}
		}
		if needStats && segInventory.Manifest != nil {
			if err := format.PopulateInlineSegmentManifestStats(segment, segInventory.Manifest.TextIndexStats, segInventory.Manifest.JSONKeyStats); err != nil {
				return err
			}
		}
		filtered, retired := withoutJSONFlatIndexFiles(&one)
		recordRetiredBuildIDs(retired)
		// Inline segments materialize standard V6 Avro manifests on export, so
		// populate live native index records and include their files when not
		// already resolved via IndexFilesFromManifest.
		populatedInlineIndexes := false
		if isInline && !snapshot.IndexFilesFromManifest && segment.GetManifestHasIndex() && len(filtered.Segments[0].GetIndexFiles()) == 0 && segInventory.Manifest != nil {
			revision, err := storagev2.ParseManifestPath(segment.GetManifestPath())
			if err != nil {
				return merr.WrapErrDataIntegrity(err, "invalid pinned snapshot manifest path")
			}
			readManifestPath := storagev2.CommittedManifestPath(
				format.NormalizeSnapshotObjectPath(revision.BasePath),
				revision.ManifestVersion,
				revision.Size,
				sourceStorageType,
			)
			collectionID := snapshot.SnapshotInfo.GetCollectionId()
			for _, index := range segInventory.Manifest.Indexes {
				definition, live := liveIndexes[index.IndexID]
				if !live {
					continue
				}
				if index.FieldID != definition.GetFieldID() ||
					index.IndexStorePathVersion != indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_SEGMENT_ROOTED {
					return merr.WrapErrDataIntegrityMsg("invalid artifact root for snapshot index %d", index.IndexID)
				}
				info, ok := storagev2.ManifestIndexFilePathInfoForSegment(sourceRoot, readManifestPath, collectionID, segment.GetPartitionId(), segment.GetSegmentId(), index)
				if !ok {
					return merr.WrapErrDataIntegrityMsg("invalid file keys for snapshot index %d", index.IndexID)
				}
				format.PopulateSnapshotIndexInfo(info, definition)
				segment.IndexFiles = append(segment.IndexFiles, info)
				populatedInlineIndexes = true
			}
			if populatedInlineIndexes {
				filtered.Segments[0] = segment
			}
		}
		if snapshot.IndexFilesFromManifest || len(retired) > 0 || populatedInlineIndexes {
			kept := make([]SnapshotFileRef, 0, len(segInventory.Files))
			for _, ref := range segInventory.Files {
				if ref.Type != SnapshotFileTypeIndexFile {
					kept = append(kept, ref)
				}
			}
			for _, index := range filtered.Segments[0].GetIndexFiles() {
				for _, file := range index.GetIndexFilePaths() {
					kept = append(kept, SnapshotFileRef{
						Path:      file,
						Type:      SnapshotFileTypeIndexFile,
						SegmentID: segment.GetSegmentId(),
					})
				}
			}
			segInventory.Files = kept
		}
		// Validate original URI identity and bucket ownership before aliases can be deduplicated.
		for _, ref := range segInventory.Files {
			if completeSourceURI {
				if err := format.ValidateSnapshotURIIdentity(sourceIdentity, ref.Path); err != nil {
					return err
				}
			}
			if err := format.ValidateSnapshotObjectPathForBucket("export source", ref.Path, sourceBucket); err != nil {
				return err
			}
		}
		if segment.GetStorageVersion() >= storageV3 {
			if err := addExportManifestFiles(collector, segment, sourceRoot, targetRoot, segInventory); err != nil {
				return merr.Wrapf(err, "inventory segment %d", segment.GetSegmentId())
			}
		} else {
			for _, ref := range segInventory.Files {
				collector.Add(ref)
			}
		}
		// The outer segment visitor waits for this native read to return.
		// Never publish inventory produced after cancellation.
		return ctx.Err()
	}
	for _, segment := range snapshot.Segments {
		if err := inventory(segment); err != nil {
			return nil, nil, nil, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, nil, err
	}
	return collector.Refs(), resolvedBuildIDs, retiredBuildIDs, nil
}

func addExportManifestFiles(c *format.SnapshotFileRefCollector, segment *datapb.SegmentDescription,
	sourceRoot, targetRoot string, inventory *SegmentInventory,
) error {
	base, _, err := unmarshalManifestPath(segment.GetManifestPath())
	if err != nil {
		return merr.Wrap(err, "parse export manifest descriptor")
	}
	files := inventory.Manifest
	base = format.NormalizeSnapshotObjectPath(base)
	destinationBase := format.ExportedSnapshotPath(sourceRoot, base, targetRoot)
	c.Add(SnapshotFileRef{Path: base, Type: SnapshotFileTypeStorageV3ManifestRoot, SegmentID: segment.GetSegmentId()})
	add := func(file string, kind SnapshotFileType) error {
		if err := format.ValidateSnapshotPathReference(file); err != nil {
			return err
		}
		normalized := format.NormalizeSnapshotObjectPath(file)
		destination := format.ExportedSnapshotPath(sourceRoot, normalized, targetRoot)
		// Copying the manifest unchanged must preserve each resolved relative
		// reference, even when it walks out to partition LOBs or legacy indexes.
		relative, err := filepath.Rel(base, normalized)
		if err != nil || path.Join(destinationBase, filepath.ToSlash(relative)) != destination {
			return merr.WrapErrDataIntegrityMsg("manifest reference cannot retain its relative layout: %q", file)
		}
		c.Add(SnapshotFileRef{Path: file, Type: kind, SegmentID: segment.GetSegmentId()})
		return nil
	}
	for _, ref := range inventory.Files {
		switch ref.Type {
		case SnapshotFileTypeStorageV3ManifestFile, SnapshotFileTypeStorageV3ManifestObject, SnapshotFileTypeStorageV3LOBFile, SnapshotFileTypeIndexFile:
			if err := add(ref.Path, ref.Type); err != nil {
				return err
			}
		default:
			// PB supplements are independent physical logs, not relative references
			// in the native manifest. Their destination is handled by the export plan.
			c.Add(ref)
		}
	}
	return format.ValidateStorageV3LOBFiles(segment, base, destinationBase, sourceRoot, targetRoot, files.LobFiles)
}

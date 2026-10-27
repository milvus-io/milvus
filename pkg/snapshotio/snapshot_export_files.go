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

	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	packed "github.com/milvus-io/milvus/pkg/v3/snapshotio/internal/native"
	"github.com/milvus-io/milvus/pkg/v3/storagev2"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// listSnapshotExportFiles inventories V3 data from the pinned manifest and
// takes vector/scalar indexes exclusively from Avro, as Restore does.
// For summary-mode snapshots (IndexFilesFromManifest), it reuses the single
// pinned manifest read to resolve deferred indexes and returns the BuildIDs
// accounted for by these segments.
func listSnapshotExportFiles(ctx context.Context, cm ChunkManager, snapshot *SnapshotData,
	sourceRoot, targetRoot, sourceBucket string, permits chan struct{}, readManifest ManifestReader,
) ([]SnapshotFileRef, []int64, []int64, error) {
	if permits != nil && cap(permits) == 0 {
		return nil, nil, nil, merr.WrapErrServiceInternalMsg("export manifest permits must be buffered")
	}
	collector := &snapshotFileRefCollector{byPath: make(map[string]SnapshotFileRef)}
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
		segInventory, err := EnumerateSegmentFiles(ctx, segment, readManifest)
		if err != nil {
			return err
		}
		one := *snapshot
		one.Segments = []*datapb.SegmentDescription{segment}
		if snapshot.IndexFilesFromManifest {
			var readIndexes ManifestIndexReader
			if segment.GetStorageVersion() >= StorageV3 && segInventory.Manifest != nil {
				readIndexes = func(context.Context, string) ([]storagev2.ManifestIndexInfo, error) {
					return segInventory.Manifest.Indexes, nil
				}
			}
			ids, err := ResolveSnapshotShardIndexFiles(ctx, &one, sourceRoot, "", 1, readIndexes)
			if err != nil {
				return err
			}
			if err := recordBuildIDs(ids); err != nil {
				return err
			}
		}
		filtered, retired := withoutJSONFlatIndexFiles(&one)
		recordRetiredBuildIDs(retired)
		if snapshot.IndexFilesFromManifest || len(retired) > 0 {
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
		// Validate original URI ownership before aliases can be deduplicated.
		for _, ref := range segInventory.Files {
			if err := ValidateSnapshotObjectPathForBucket(cm, "export source", ref.Path, sourceBucket); err != nil {
				return err
			}
		}
		if segment.GetStorageVersion() >= StorageV3 {
			if err := collector.addExportManifestFiles(segment, sourceRoot, targetRoot, segInventory); err != nil {
				return merr.Wrapf(err, "inventory segment %d", segment.GetSegmentId())
			}
		} else {
			for _, ref := range segInventory.Files {
				collector.add(ref)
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
	return collector.refs(), resolvedBuildIDs, retiredBuildIDs, nil
}

func (c *snapshotFileRefCollector) addExportManifestFiles(segment *datapb.SegmentDescription,
	sourceRoot, targetRoot string, inventory *SegmentInventory,
) error {
	base, _, err := packed.UnmarshalManifestPath(segment.GetManifestPath())
	if err != nil {
		return merr.Wrap(err, "parse export manifest descriptor")
	}
	files := inventory.Manifest
	base = NormalizeSnapshotObjectPath(base)
	destinationBase := exportedSnapshotPath(sourceRoot, base, targetRoot)
	c.add(SnapshotFileRef{Path: base, Type: SnapshotFileTypeStorageV3ManifestRoot, SegmentID: segment.GetSegmentId()})
	add := func(file string, kind SnapshotFileType) error {
		if err := validateSnapshotPathReference(file); err != nil {
			return err
		}
		normalized := NormalizeSnapshotObjectPath(file)
		destination := exportedSnapshotPath(sourceRoot, normalized, targetRoot)
		// Copying the manifest unchanged must preserve each resolved relative
		// reference, even when it walks out to partition LOBs or legacy indexes.
		relative, err := filepath.Rel(base, normalized)
		if err != nil || path.Join(destinationBase, filepath.ToSlash(relative)) != destination {
			return merr.WrapErrDataIntegrityMsg("manifest reference cannot retain its relative layout: %q", file)
		}
		c.add(SnapshotFileRef{Path: file, Type: kind, SegmentID: segment.GetSegmentId()})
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
			c.add(ref)
		}
	}
	return validateStorageV3LOBFiles(segment, base, destinationBase, sourceRoot, targetRoot, files.LobFiles)
}

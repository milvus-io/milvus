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
	"path/filepath"

	milvusstorage "github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// listSnapshotExportFiles inventories V3 data from the pinned manifest and
// takes vector/scalar indexes exclusively from Avro, as Restore does.
// For summary-mode snapshots (IndexFilesFromManifest), it reuses the single
// pinned manifest read to resolve deferred indexes and returns the BuildIDs
// accounted for by these segments.
func listSnapshotExportFiles(ctx context.Context, cm milvusstorage.ChunkManager, snapshot *SnapshotData,
	config *indexpb.StorageConfig, sourceRoot, targetRoot, sourceBucket string, permits chan struct{},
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
		if segment.GetStorageVersion() >= milvusstorage.StorageV3 {
			ids, retired, err := collector.addExportManifestFiles(ctx, snapshot, segment, config, sourceRoot, targetRoot)
			if err != nil {
				return merr.Wrapf(err, "inventory segment %d", segment.GetSegmentId())
			}
			if err := recordBuildIDs(ids); err != nil {
				return err
			}
			recordRetiredBuildIDs(retired)
		} else {
			one := *snapshot
			one.Segments = []*datapb.SegmentDescription{segment}
			if snapshot.IndexFilesFromManifest {
				ids, err := ResolveSnapshotShardIndexFiles(ctx, &one, config, nil)
				if err != nil {
					return err
				}
				if err := recordBuildIDs(ids); err != nil {
					return err
				}
			}
			filtered, retired := withoutJSONFlatIndexFiles(&one)
			recordRetiredBuildIDs(retired)
			collector.addLegacySegment(filtered.Segments[0])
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
	for _, ref := range collector.byPath {
		if err := ValidateSnapshotObjectPathForBucket(cm, "export source", ref.Path, sourceBucket); err != nil {
			return nil, nil, nil, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, nil, err
	}
	return collector.refs(), resolvedBuildIDs, retiredBuildIDs, nil
}

func (c *snapshotFileRefCollector) addExportManifestFiles(ctx context.Context, snapshot *SnapshotData, segment *datapb.SegmentDescription,
	config *indexpb.StorageConfig, sourceRoot, targetRoot string,
) ([]int64, []int64, error) {
	base, _, err := packed.UnmarshalManifestPath(segment.GetManifestPath())
	if err != nil {
		return nil, nil, merr.Wrap(err, "parse export manifest descriptor")
	}
	inventory, err := CollectStorageV3DataFiles(ctx, segment, config)
	if err != nil {
		return nil, nil, err
	}
	var resolvedBuildIDs []int64
	one := *snapshot
	one.Segments = []*datapb.SegmentDescription{segment}
	if snapshot.IndexFilesFromManifest {
		resolvedBuildIDs, err = ResolveSnapshotShardIndexFiles(ctx, &one, config,
			func(context.Context, *packed.ManifestIOContext, string, *indexpb.StorageConfig) ([]packed.ManifestIndexInfo, error) {
				return inventory.Manifest.Indexes, nil
			})
		if err != nil {
			return nil, nil, err
		}
	}
	filtered, retiredBuildIDs := withoutJSONFlatIndexFiles(&one)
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
		case SnapshotFileTypeStorageV3ManifestFile, SnapshotFileTypeStorageV3ManifestObject, SnapshotFileTypeStorageV3LOBFile:
			if err := add(ref.Path, ref.Type); err != nil {
				return nil, nil, err
			}
		default:
			// PB supplements are independent physical logs, not relative references
			// in the native manifest. Their destination is handled by the export plan.
			c.add(ref)
		}
	}
	// Native indexes may include historical artifacts absent from the snapshot.
	// An empty Avro list is authoritative too; never add inherited entries.
	for _, index := range filtered.Segments[0].GetIndexFiles() {
		for _, file := range index.GetIndexFilePaths() {
			if err := add(file, SnapshotFileTypeIndexFile); err != nil {
				return nil, nil, err
			}
		}
	}
	if err := validateStorageV3LOBFiles(segment, base, destinationBase, sourceRoot, targetRoot, files.LobFiles); err != nil {
		return nil, nil, err
	}
	return resolvedBuildIDs, retiredBuildIDs, nil
}

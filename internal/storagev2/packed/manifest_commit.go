// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0

package packed

/*
#cgo pkg-config: milvus_core milvus-storage

#include <stdlib.h>
#include "milvus-storage/ffi_c.h"
*/
import "C"

import (
	"context"
	"slices"
	"unsafe"

	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// WriterOutput is the data carrier returned by an FFI writer's Close. It
// owns C memory and must be released via Destroy after the surrounding
// CommitManifestUpdates call returns (success or failure).
//
// Concrete implementations live alongside the writers that produce them:
//   - *ColumnGroups (FFIPackedWriter.Close)
//   - *SegmentOutput (FFISegmentWriter.Close)
//
// Each implementation knows how to stage its payload onto a loon
// transaction handle via the package-internal applyTo method.
type WriterOutput interface {
	// Destroy releases the underlying C resources. Idempotent.
	Destroy()
	// applyTo stages the output onto a loon transaction handle. Called by
	// applyManifestUpdates as part of CommitManifestUpdates.
	applyTo(handle C.LoonTransactionHandle) error
	// Appending files invalidates indexes on columns with new files. Adding new
	// column groups and registering LOBs do not invalidate existing indexes.
	invalidatedIndexColumns() []string
}

// ManifestUpdates bundles every data-file-level change a single caller
// wants to apply atomically to a manifest. The slow file writes (parquet,
// deltalog, stat blobs) happen before this payload is assembled;
// CommitManifestUpdates then opens a transaction, applies everything in
// one shot, and commits.
//
// NewFiles holds C memory produced by an FFI writer and MUST be released
// by the caller via Destroy after the blocking commit returns (success or
// failure), or after the terminal callback when using SubmitManifestUpdates.
type ManifestUpdates struct {
	// NewFiles is the column-groups / LOB payload returned by an FFI
	// writer's Close. nil if no insert files were written.
	NewFiles WriterOutput
	// ColumnGroups is the serializable form of new column groups to register
	// (loon_transaction_add_column_group). It is the RPC-crossable counterpart
	// of NewFiles: a caller on a different node than the writer (DataCoord
	// running a schema-bump materialization transaction) supplies these
	// descriptors instead of the writer-owned C payload. Staged before
	// DeltaLogs / Stats, matching the NewFiles ordering.
	ColumnGroups []ColumnGroupEntry
	// DeltaLogs is the list of delta-log entries to register.
	DeltaLogs []DeltaLogEntry
	// DeduplicateDeltaLogs appends only the first occurrence of each full
	// delta path absent from the pinned revision. Used for L0 result replay.
	DeduplicateDeltaLogs bool
	// Stats is the list of stat entries (bloom filter, bm25, etc.) to
	// register. Each entry's Files / Metadata replace any existing entry
	// with the same Key (loon overwrite semantics).
	Stats []StatEntry
	// DropColumns removes whole columns (identified by column name / Milvus
	// field ID) from the manifest. milvus-storage drops the column from every
	// column group that contains it, deletes any group that becomes empty, and
	// auto-drops all indexes attached to the column; a column that is absent is
	// a no-op. Used by backfill "replace" to overwrite a column atomically:
	// the drop and the re-add travel in one transaction, and drops are staged
	// before column-group adds to match milvus-storage's apply order.
	DropColumns []string
	// Indexes registers completed index artifacts. milvus-storage replaces
	// any existing entry carrying the same index_id, so republishing a
	// rebuilt index supersedes its predecessor instead of duplicating it.
	Indexes []ManifestIndexInfo
	// DropIndexes removes index metadata without deleting artifact files.
	// The lifecycle caller owns deletion ordering; DataCoord GC deletes unused
	// bytes first, then retracts their metadata so failures remain retryable.
	DropIndexes []DropIndexEntry
}

// isEmpty short-circuits CommitManifestUpdates when the caller assembled
// no work. A non-nil NewFiles is treated as real work; callers must not
// pass an already-destroyed payload here (the C transaction would then
// commit with zero staged ops and the loon side would return
// "Cannot commit: no updates recorded").
func (u *ManifestUpdates) isEmpty() bool {
	return u == nil || u.emptyWithIndexDrops(len(u.DropIndexes))
}

// A conditional drop that did not match and an already applied delta log
// leave no work for the native transaction.
func (u *ManifestUpdates) emptyWithIndexDrops(drops int) bool {
	return u.NewFiles == nil && len(u.ColumnGroups) == 0 && len(u.DeltaLogs) == 0 &&
		len(u.Stats) == 0 && len(u.Indexes) == 0 && drops == 0 && len(u.DropColumns) == 0
}

// CommitManifestUpdates opens a loon transaction at the revision named by
// baseManifestPath, applies every change in updates, commits, and returns the
// new manifest path. Empty requests avoid opening a transaction. If replay
// detection finds nothing to add, the original baseManifestPath is returned
// verbatim without committing a new revision.
//
// The caller retains ownership of any WriterOutput referenced by updates
// and is responsible for calling Destroy on it after CommitManifestUpdates
// returns.
func CommitManifestUpdates(baseManifestPath string,
	storageConfig *indexpb.StorageConfig, updates *ManifestUpdates,
) (string, error) {
	if updates.isEmpty() {
		return baseManifestPath, nil
	}
	baseManifest, err := ParseManifestPath(baseManifestPath)
	if err != nil {
		return "", merr.WrapErrDataIntegrity(err, "parse base manifest path %q", baseManifestPath)
	}

	// Resolve drops against the exact revision the transaction will open at,
	// before opening it: a drop that no longer applies must not turn into an
	// empty commit, which loon rejects with "no updates recorded".
	dropIndexIDs, err := resolveDropIndexes(baseManifestPath, storageConfig, updates.DropIndexes)
	if err != nil {
		return "", err
	}
	if updates.emptyWithIndexDrops(len(dropIndexIDs)) {
		return baseManifestPath, nil
	}

	cProperties, err := MakePropertiesFromStorageConfig(storageConfig, nil)
	if err != nil {
		return "", merr.Wrap(err, "commit manifest")
	}
	defer C.loon_properties_free(cProperties)

	// Use OVERWRITE for the whole bundle: stats updates rely on
	// overwrite-on-key semantics (loon_transaction_update_stat replaces
	// existing entries with the same key), while column-group appends and
	// delta-log adds don't collide on a key in the first place. A single
	// resolve mode keeps the API simple and matches the prior
	// AddStatsToManifest behavior.
	handle, err := openTransaction(context.Background(), baseManifest, cProperties, C.LOON_TRANSACTION_RESOLVE_OVERWRITE, getRetryLimit())
	if err != nil {
		// HandleLoonFFIResult returns a bare ErrLoonTransient chain; give it the
		// storage wire code like transaction.go does, instead of leaking 65535.
		return "", merr.WrapErrStorage(err, "commit manifest begin")
	}
	defer C.loon_transaction_destroy(handle)

	updates, _, err = filterDeltaLogReplays(context.TODO(), handle, baseManifestPath, updates)
	if err != nil {
		return "", err
	}
	if updates.emptyWithIndexDrops(len(dropIndexIDs)) {
		return baseManifestPath, nil
	}
	if err := applyManifestUpdates(handle, updates, dropIndexIDs); err != nil {
		return "", err
	}

	manifestPath, err := commitTransaction(handle, baseManifest.BasePath, storageConfig)
	if err != nil {
		return "", merr.WrapErrStorage(err, "commit manifest commit")
	}
	return manifestPath, nil
}

// DeltaLogReplay records which requested paths were already present, plus
// the two cumulative counters a manifest can recover for an older segment.
// Entries with zero rows are replay markers without a physical delete file.
type DeltaLogReplay struct {
	BaseFiles int64
	BaseRows  int64
	Skipped   []bool // in request order, nil if every delta was added
}

// filterDeltaLogReplays compares against the already open transaction, never
// the latest object in storage. A failed catalog publication can leave a newer
// unreferenced revision that must not suppress a retry on the published base.
// The returned mask is indexed by the original DeltaLogs for stats accounting.
func filterDeltaLogReplays(ctx context.Context, txn C.LoonTransactionHandle, path string, updates *ManifestUpdates) (*ManifestUpdates, *DeltaLogReplay, error) {
	if !updates.DeduplicateDeltaLogs || len(updates.DeltaLogs) == 0 {
		return updates, nil, nil
	}
	manifest, err := transactionManifest(txn)
	if err != nil {
		return nil, nil, err
	}
	defer C.loon_manifest_destroy(manifest)

	// Bound the lookup table by this batch, independent of the segment's age.
	first := make(map[string]int, len(updates.DeltaLogs))
	skipped := make([]bool, len(updates.DeltaLogs))
	for i, entry := range updates.DeltaLogs {
		if entry.Path == "" || entry.NumEntries < 0 {
			return nil, nil, merr.WrapErrServiceInternalMsg("invalid delta log %q with %d entries", entry.Path, entry.NumEntries)
		}
		if prev, ok := first[entry.Path]; ok {
			if firstCount := updates.DeltaLogs[prev].NumEntries; firstCount != entry.NumEntries {
				err := merr.WrapErrDataIntegrityMsg("conflicting entry counts for delta log %q in batch (first=%d, incoming=%d)", entry.Path, firstCount, entry.NumEntries)
				mlog.RatedError(ctx, 1, "L0 delta log entry count mismatch within batch",
					mlog.String("manifestPath", path), mlog.String("deltaLogPath", entry.Path),
					mlog.Int64("firstEntries", firstCount), mlog.Int64("incomingEntries", entry.NumEntries), mlog.Err(err))
				return nil, nil, err
			}
			skipped[i] = true
			continue
		}
		first[entry.Path] = i
	}
	replay := &DeltaLogReplay{}
	err = visitManifestDeltaLogs(manifest, path, func(existing string, count int64) error {
		if count > 0 {
			replay.BaseFiles++
			replay.BaseRows += count
		}
		if i, ok := first[existing]; ok {
			if incoming := updates.DeltaLogs[i].NumEntries; incoming != count {
				err := merr.WrapErrDataIntegrityMsg("conflicting entry count for delta log %q in manifest %s (committed=%d, incoming=%d)", existing, path, count, incoming)
				mlog.RatedError(ctx, 1, "L0 delta log entry count mismatch with committed manifest",
					mlog.String("manifestPath", path), mlog.String("deltaLogPath", existing),
					mlog.Int64("committedEntries", count), mlog.Int64("incomingEntries", incoming), mlog.Err(err))
				return err
			}
			skipped[i] = true
		}
		return nil
	})
	if err != nil {
		return nil, nil, err
	}
	if !slices.Contains(skipped, true) {
		return updates, replay, nil
	}
	replay.Skipped = skipped
	filtered := *updates
	filtered.DeltaLogs = make([]DeltaLogEntry, 0, len(first))
	for i, entry := range updates.DeltaLogs {
		if !skipped[i] {
			filtered.DeltaLogs = append(filtered.DeltaLogs, entry)
		}
	}
	return &filtered, replay, nil
}

// applyManifestUpdates stages every operation in updates onto the loon
// transaction handle. dropIndexIDs is the drop set already resolved against
// the transaction's base revision by resolveDropIndexes.
func applyManifestUpdates(handle C.LoonTransactionHandle, updates *ManifestUpdates, dropIndexIDs []int64) error {
	// Column drops are staged before every add: a backfill "replace" bundles a
	// drop with the re-add of the same column, and milvus-storage applies
	// dropped columns before add-column-group validation (a re-add of a column
	// that still exists would be rejected). Staging them first keeps the Go
	// layer aligned with that contract regardless of the C++ apply order.
	for _, column := range updates.DropColumns {
		cPath := C.CString(column)
		err := HandleLoonFFIResult(C.loon_transaction_drop_column(handle, cPath))
		C.free(unsafe.Pointer(cPath))
		if err != nil {
			return merr.WrapErrStorage(err, "commit manifest drop_column")
		}
	}

	if updates.NewFiles != nil {
		if err := updates.NewFiles.applyTo(handle); err != nil {
			return err
		}
	}

	if err := addColumnGroupEntries(handle, updates.ColumnGroups); err != nil {
		return err
	}

	for _, entry := range updates.DeltaLogs {
		cPath := C.CString(entry.Path)
		err := HandleLoonFFIResult(C.loon_transaction_add_delta_log(handle, cPath, C.int64_t(entry.NumEntries), 0, 0, nil))
		C.free(unsafe.Pointer(cPath))
		if err != nil {
			return merr.WrapErrStorage(err, "commit manifest add_delta_log")
		}
	}

	for _, entry := range updates.Stats {
		if err := UpdateTransactionStat(handle, entry.Key, entry.Files, entry.Metadata); err != nil {
			return merr.WrapErrStorage(err, "commit manifest update_stat")
		}
	}

	// Drops are staged before adds so a rebuild that republishes an index this
	// bundle also drops keeps the added entry: loon resolves the drop set first
	// and then applies the additions.
	for _, indexID := range dropIndexIDs {
		if err := stageDropIndex(handle, indexID); err != nil {
			return err
		}
	}

	for _, index := range updates.Indexes {
		if err := stageIndexInfo(handle, index); err != nil {
			return err
		}
	}
	return nil
}

// resolveDropIndexes reads the manifest revision the transaction will be
// opened at and returns the index IDs that are actually present there.
//
// An index that is already absent is a completed earlier attempt, so the drop
// is silently dropped from the bundle rather than committing an empty
// revision. An index that is present under a different build was republished
// by a rebuild after the caller collected its metadata; dropping it by ID
// would delete the live artifact, so the whole commit is refused.
func resolveDropIndexes(manifestPath string,
	storageConfig *indexpb.StorageConfig, drops []DropIndexEntry,
) ([]int64, error) {
	if len(drops) == 0 {
		return nil, nil
	}
	current, err := GetManifestIndexInfos(manifestPath, storageConfig)
	if err != nil {
		return nil, merr.Wrap(err, "resolve manifest index drops")
	}
	return resolveManifestIndexDrops(manifestPath, current, drops)
}

func resolveManifestIndexDrops(manifestPath string, current []ManifestIndexInfo, drops []DropIndexEntry) ([]int64, error) {
	buildIDs := make(map[int64]int64, len(current))
	for _, index := range current {
		buildIDs[index.IndexID] = index.BuildID
	}
	indexIDs := make([]int64, 0, len(drops))
	for _, drop := range drops {
		buildID, ok := buildIDs[drop.IndexID]
		if !ok {
			continue
		}
		if drop.ExpectedBuildID != 0 && buildID != drop.ExpectedBuildID {
			return nil, merr.WrapErrServiceInternalMsg(
				"manifest %s holds build %d for index %d, refusing to drop build %d",
				manifestPath, buildID, drop.IndexID, drop.ExpectedBuildID)
		}
		indexIDs = append(indexIDs, drop.IndexID)
	}
	return indexIDs, nil
}

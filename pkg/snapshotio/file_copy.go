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
	"math"
	"sync"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	objectstore "github.com/milvus-io/milvus/pkg/v3/objectstorage/store"
	"github.com/milvus-io/milvus/pkg/v3/snapshotio/format"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// FileCopy maps one source object to its destination. Bucket selection and copy
// semantics belong to the caller.
type FileCopy struct {
	SourcePath      string
	DestinationPath string
	// Export metadata counts as completed files, but is excluded from byte statistics.
	IsMetadata bool
	// A legacy copy may have preserved the manifest but omitted this file.
	IsVoe bool
}

// MissingVoeSource only applies to unconfirmed copies of optional files.
func (file FileCopy) MissingVoeSource(err error) bool {
	var dest *objectstore.CopyDestinationError
	return file.IsVoe && errors.Is(err, merr.ErrIoKeyNotFound) && !errors.As(err, &dest)
}

// DeduplicateFileCopies prepares a physical copy plan for one source/target bucket
// pair. Callers validate bucket ownership and generate destination paths first.
// Equal destinations must name the same normalized source object; the same source
// may have multiple destinations. Keep the first source spelling so the copy
// layer normalizes URIs exactly once. Destination keys are compared verbatim.
// The caller owns items: this function compacts its backing array in place.
// On conflict it returns no usable plan, before any copy can start.
func DeduplicateFileCopies(items []FileCopy) ([]FileCopy, error) {
	byDestination := make(map[string]int, len(items))
	unique := items[:0]
	for _, item := range items {
		source := format.NormalizeSnapshotObjectPath(item.SourcePath)
		if previous, exists := byDestination[item.DestinationPath]; exists {
			if format.NormalizeSnapshotObjectPath(unique[previous].SourcePath) != source {
				return nil, merr.WrapErrDataIntegrityMsg("copy plan maps different source objects to one destination")
			}
			unique[previous].IsVoe = unique[previous].IsVoe && item.IsVoe
			continue
		}
		byDestination[item.DestinationPath] = len(unique)
		unique = append(unique, item)
	}
	clear(items[len(unique):])
	return unique, nil
}

// CopyFiles executes a plan with bounded concurrency. Sharing permits limits
// active operations across plans, tasks and segments. The callback may run
// concurrently and must record confirmed writes even if cancellation races
// completion. On error, queued work is canceled and all active callbacks are
// joined before returning, so callers can safely publish results or clean up.
func CopyFiles(ctx context.Context, items []FileCopy, permits chan struct{}, copyFile func(context.Context, FileCopy) error) error {
	return objectstore.RunBounded(ctx, items, permits, copyFile)
}

// PlanFileCopies maps a complete segment inventory before validating destination
// collisions. Mapping errors return no executable plan and perform no I/O.
func PlanFileCopies[T any](sources []T, mapFile func(T) (FileCopy, error)) ([]FileCopy, error) {
	items := make([]FileCopy, 0, len(sources))
	for _, source := range sources {
		file, err := mapFile(source)
		if err != nil {
			return nil, err
		}
		items = append(items, file)
	}
	return DeduplicateFileCopies(items)
}

// FileCopyOutcome separates confirmed provider writes from cancellation or
// size or timeout errors observed afterwards. Bytes is negative when a confirmed
// write's size is unavailable; the callback must also return an error.
type FileCopyOutcome struct {
	Confirmed bool
	Bytes     int64
}

// FileCopyReport remains usable on error after all active operations drain.
// CopiedBytes sums validated non-metadata sizes. CopiedPaths includes writes
// racing cancellation, even when size validation fails.
type FileCopyReport struct {
	CopiedPaths []string
	CopiedBytes int64
}

// ExecuteFileCopies executes a validated plan. The adapter owns provider calls,
// timeouts and error context. Progress callbacks are serialized and count
// data bytes only; callers own metadata completion and cleanup policy.
func ExecuteFileCopies(ctx context.Context, items []FileCopy, permits chan struct{},
	copyFile func(context.Context, FileCopy) (FileCopyOutcome, error), completed func(int64),
) (FileCopyReport, error) {
	var report FileCopyReport
	if copyFile == nil {
		return report, merr.WrapErrServiceInternalMsg("copy callback is required")
	}
	var mu sync.Mutex
	err := CopyFiles(ctx, items, permits, func(ctx context.Context, file FileCopy) error {
		outcome, err := copyFile(ctx, file)
		if !outcome.Confirmed {
			if file.MissingVoeSource(err) && ctx.Err() == nil {
				return nil
			}
			if err == nil {
				return merr.WrapErrServiceInternalMsg("copy succeeded without write confirmation")
			}
			return err
		}
		mu.Lock()
		defer mu.Unlock()
		report.CopiedPaths = append(report.CopiedPaths, file.DestinationPath)
		var size int64
		if !file.IsMetadata {
			size = outcome.Bytes
		}
		if size < 0 || size > math.MaxInt64-report.CopiedBytes {
			if err != nil {
				return err
			}
			return merr.WrapErrDataIntegrityMsg("invalid copy size or copy size overflow")
		}
		report.CopiedBytes += size
		if completed != nil {
			completed(size)
		}
		return err
	})
	return report, err
}

// CopyObjectFiles runs a validated copy plan through targetStore with bounded
// concurrency. Raw provider SDK errors are classified into Milvus I/O errors
// so retryable and permanent failures remain distinguishable.
func CopyObjectFiles(
	ctx context.Context,
	items []FileCopy,
	sourceBucket string,
	targetBucket string,
	targetStore objectstore.ObjectStore,
	permits chan struct{},
	completed func(int64),
) error {
	_, err := copyObjectFiles(ctx, items, sourceBucket, targetBucket, targetStore, permits, completed)
	return err
}

func copyObjectFiles(
	ctx context.Context,
	items []FileCopy,
	sourceBucket string,
	targetBucket string,
	targetStore objectstore.ObjectStore,
	permits chan struct{},
	completed func(int64),
) (FileCopyReport, error) {
	if targetStore == nil {
		return FileCopyReport{}, merr.WrapErrServiceInternalMsg("target store cannot be nil")
	}
	return ExecuteFileCopies(ctx, items, permits, func(ctx context.Context, file FileCopy) (FileCopyOutcome, error) {
		size, err := targetStore.Copy(ctx, objectstore.CopyRequest{
			Source:      objectstore.Object{Bucket: sourceBucket, Key: file.SourcePath},
			Destination: objectstore.Object{Bucket: targetBucket, Key: file.DestinationPath},
		})
		if err != nil {
			classified, confirmed := classifyStoreCopyError(file, err)
			outcome := FileCopyOutcome{}
			if confirmed {
				outcome = FileCopyOutcome{Confirmed: true, Bytes: -1}
			}
			return outcome, merr.Wrapf(
				classified,
				"failed to copy snapshot object %q/%q to %q/%q",
				sourceBucket,
				format.RedactSnapshotObjectPath(file.SourcePath),
				targetBucket,
				format.RedactSnapshotObjectPath(file.DestinationPath),
			)
		}
		if size < 0 {
			return FileCopyOutcome{}, merr.WrapErrDataIntegrityMsg(
				"copied snapshot file %s returned negative size %d",
				format.RedactSnapshotObjectPath(file.DestinationPath),
				size,
			)
		}
		return FileCopyOutcome{Confirmed: true, Bytes: size}, nil
	}, completed)
}

func classifyStoreCopyError(file FileCopy, err error) (error, bool) {
	var sizeErr *objectstore.CopySizeError
	if errors.As(err, &sizeErr) {
		if sizeErr.Err == nil || merr.IsMilvusError(sizeErr.Err) || merr.IsCanceledOrTimeout(sizeErr.Err) {
			return err, true
		}
		return &objectstore.CopySizeError{Err: objectstorage.ToMilvusIoError(file.DestinationPath, sizeErr.Err)}, true
	}
	return objectstorage.ToMilvusIoError(file.SourcePath, err), false
}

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

package lance

import (
	"context"
	"fmt"
	"path"
	"strings"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/google/uuid"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	importcommon "github.com/milvus-io/milvus/internal/util/importutilv2/common"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const (
	// maxSplits is the largest number of import files one dataset is split into.
	// It keeps the job's metadata, which lists the files, about as small as that
	// of the largest import request.
	maxSplits = 1024
	// Reshard opens the dataset once per range. Group small fragments to
	// amortize that cost while keeping wide rows within the per-range limit.
	minSplitRows = 100_000
)

// probeTimeout bounds the check that the source answers.
const probeTimeout = 30 * time.Second

// exploreCleanupTimeout bounds the removal of a job's explore manifests, so a
// slow object store cannot block the caller.
const exploreCleanupTimeout = 30 * time.Second

// SplitResult describes one pinned dataset. All ranges use the same manifest.
type SplitResult struct {
	DatasetPath         string
	ExploreManifestPath string
	Ranges              []packed.RowRange
}

// Split explores the dataset directory datasetDir at version once, and splits
// its rows into ranges. A version without rows gives one empty range.
//
// The ranges refer to the manifest explore writes to Milvus's storage, which
// cm and storageConfig describe. The manifest must outlive every task that
// reads a source; RemoveExploreDir removes it with all the job's manifests.
// sourceCM is the ChunkManager of the storage the dataset is in.
func Split(
	ctx context.Context,
	cm storage.ChunkManager,
	sourceCM storage.ChunkManager,
	schema *schemapb.CollectionSchema,
	datasetDir string,
	version uint64,
	jobID int64,
	storageConfig *indexpb.StorageConfig,
	external *importcommon.SourceStorageConfig,
) (*SplitResult, error) {
	if err := CheckSchema(schema); err != nil {
		return nil, err
	}
	datasetPath := strings.TrimRight(datasetDir, "/")
	if _, local := sourceCM.(*storage.LocalChunkManager); !local {
		// The key of an object has no leading "/". MinIO ignores one in the paths of the
		// other formats.
		datasetPath = strings.TrimPrefix(datasetPath, "/")
	}
	extfs, err := externalSpecContext(external, datasetPath)
	if err != nil {
		return nil, err
	}
	if err := checkDataset(ctx, sourceCM, datasetPath); err != nil {
		return nil, err
	}
	// Every attempt writes its own manifest: a retry must not change the one an
	// earlier attempt may already have published in the job.
	dir := path.Join(exploreDir(cm, jobID), uuid.NewString())
	dataset, err := packed.ExploreLanceDataset(ctx, columnNames(schema.GetFields()), datasetPath, version,
		dir, storageConfig, extfs)
	if err != nil {
		return nil, err
	}
	ranges := splitRows(dataset.Rows)
	mlog.Info(ctx, "split lance dataset",
		mlog.FieldJobID(jobID),
		mlog.String("path", datasetPath),
		mlog.Bool("external", external != nil),
		mlog.Uint64("version", version),
		mlog.Int64("rows", dataset.Rows),
		mlog.Int("fragments", dataset.FragmentCount),
		mlog.Int("importFiles", len(ranges)))
	return &SplitResult{DatasetPath: datasetPath, ExploreManifestPath: dataset.ManifestPath, Ranges: ranges}, nil
}

// checkDataset checks that the source answers and has a dataset at datasetPath,
// before milvus-storage opens it. A call into milvus-storage cannot be interrupted.
// While one waits for an endpoint that does not answer, for minutes, the next open of
// a storage that this process has not used yet waits for it, and then every other open
// does as well. cm can be interrupted, and reports a wrong bucket or key the way the
// other formats do.
func checkDataset(ctx context.Context, cm storage.ChunkManager, datasetPath string) error {
	probeCtx, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()
	found := false
	err := cm.WalkWithPrefix(probeCtx, datasetPath+"/_versions/", false, func(*storage.ChunkObjectInfo) bool {
		found = true
		return false
	})
	if err != nil && ctx.Err() == nil && errors.Is(err, context.DeadlineExceeded) {
		// Only this check gave up, not the task: the source is unavailable.
		err = merr.WrapErrServiceUnavailableErr(err, "no answer within %s", probeTimeout)
	}
	if err != nil {
		return merr.Wrapf(err, "list the versions of lance dataset %s", datasetPath)
	}
	if !found {
		return merr.WrapErrImportFailedMsg("no lance dataset at %s", datasetPath)
	}
	return nil
}

// splitRows splits the rows of a dataset into ranges of about the same size, one
// per import file. It ignores the fragments they are in: small ones share a file,
// and a large one is read by several tasks. It depends on the row count alone,
// because replicated clusters split the dataset independently and must agree on the
// files: ID ranges are assigned by file.
func splitRows(rows int64) []packed.RowRange {
	ranges := make([]packed.RowRange, min(max(rows/minSplitRows, 1), maxSplits))
	n := int64(len(ranges))
	for i := range n {
		ranges[i] = packed.RowRange{Begin: rows * i / n, End: rows * (i + 1) / n}
	}
	return ranges
}

// exploreDir is the directory of every explore manifest of a job, as a complete
// chunk manager key. It is under the storage root of this cluster, because the
// clusters of a CDC topology import under the same job ID and may share a bucket.
func exploreDir(cm storage.ChunkManager, jobID int64) string {
	return path.Join(cm.RootPath(), common.ExploreTempRootPath, fmt.Sprintf("import_%d", jobID))
}

// RemoveExploreDir removes the explore manifests of a job. It is idempotent.
func RemoveExploreDir(ctx context.Context, cm storage.ChunkManager, jobID int64) error {
	ctx, cancel := context.WithTimeout(ctx, exploreCleanupTimeout)
	defer cancel()
	dir := exploreDir(cm, jobID)
	if _, local := cm.(*storage.LocalChunkManager); local {
		return cm.Remove(ctx, dir)
	}
	// Object storage has no directory to remove: Azure and GCS answer a delete of
	// the prefix itself with an error, because no such object exists.
	return cm.RemoveWithPrefix(ctx, dir+"/")
}

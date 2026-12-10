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

package packed

import (
	"context"
	"math"
	"strconv"

	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/externalspec/specutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const (
	// Explore opens the requested snapshot and records its version on each fragment.
	propertyExttableSnapshotID  = "reader.exttable.snapshot_id"
	lanceDatasetVersionProperty = "dataset_version"
)

// LanceDatasetInfo summarizes the live rows in one pinned Lance snapshot.
type LanceDatasetInfo struct {
	ManifestPath  string
	Rows          int64
	FragmentCount int
}

// ExploreLanceDataset lists the fragments of a fixed version and returns their
// total live row count. ReadLanceFragments locates each range in the manifest.
//
// milvus-storage writes the manifest under baseDir; the caller owns baseDir and
// must remove it.
//
// A call into milvus-storage cannot be interrupted, and a source that accepts a
// connection but never answers holds it for minutes. When ctx ends first,
// ExploreLanceDataset returns at once and the call finishes in the background.
// It may still write its manifest then.
func ExploreLanceDataset(
	ctx context.Context,
	columns []string,
	datasetPath string,
	version uint64,
	baseDir string,
	storageConfig *indexpb.StorageConfig,
	extfs ExternalSpecContext,
) (*LanceDatasetInfo, error) {
	if len(columns) == 0 {
		return nil, merr.WrapErrServiceInternalMsg("explore lance dataset: no columns to read")
	}
	if version == 0 || version > math.MaxInt64 {
		return nil, merr.WrapErrImportFailedMsg("invalid lance version: %d", version)
	}

	var info LanceDatasetInfo
	var err error
	done := make(chan struct{})
	go func() {
		defer close(done)
		info.ManifestPath, err = exploreLanceDataset(ctx, columns, datasetPath, version, baseDir, storageConfig, extfs)
		if err != nil {
			return
		}
		var files []FileInfo
		files, info.Rows, err = readLanceManifest(info.ManifestPath, version, storageConfig)
		info.FragmentCount = len(files)
	}()
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-done:
		return &info, err
	}
}

// exploreLanceDataset returns the path of the manifest that lists the fragments.
func exploreLanceDataset(
	ctx context.Context,
	columns []string,
	datasetPath string,
	version uint64,
	baseDir string,
	storageConfig *indexpb.StorageConfig,
	extfs ExternalSpecContext,
) (string, error) {
	versionStr := strconv.FormatUint(version, 10)

	cProperties, err := MakePropertiesFromStorageConfig(storageConfig, map[string]string{
		propertyExttableSnapshotID: versionStr,
	})
	if err != nil {
		return "", merr.Wrap(err, "failed to create properties")
	}
	defer FreeProperties(cProperties)
	if extfs.Source != "" {
		if err := injectExternalSpecProperties(cProperties, extfs.CollectionID, extfs.Source, extfs.Spec); err != nil {
			return "", merr.Wrap(err, "inject extfs")
		}
		datasetPath, err = normalizeExternalSourcePath(extfs.Source, cProperties, extfs)
		if err != nil {
			return "", merr.Wrap(err, "normalize external lance dataset path")
		}
	}

	manifest, err := exploreManifest(ctx, columns, specutil.FormatLanceTable, baseDir, datasetPath, cProperties)
	if err != nil {
		return "", merr.Wrapf(err, "explore lance dataset %s at version %d", datasetPath, version)
	}
	return manifest, nil
}

// RowRange is the rows [Begin, End) of a dataset version, without its deleted
// rows, numbered through the fragments of its explore manifest.
type RowRange struct {
	Begin int64
	End   int64
}

// ReadLanceFragments returns the fragments, or the parts of them, that hold the
// rows r of the given version, from the manifest ExploreLanceDataset wrote. Each
// carries the version in its properties, so reading it never falls back to the
// latest one. The Lance fragment reader numbers the rows of a fragment without
// its deleted rows as well.
func ReadLanceFragments(
	manifestPath string,
	r RowRange,
	version uint64,
	storageConfig *indexpb.StorageConfig,
) ([]Fragment, error) {
	files, rows, err := readLanceManifest(manifestPath, version, storageConfig)
	if err != nil {
		return nil, err
	}
	if r.Begin < 0 || r.End < r.Begin || r.End > rows {
		return nil, merr.WrapErrServiceInternalMsg(
			"lance explore manifest %s has %d rows, not the rows [%d, %d)", manifestPath, rows, r.Begin, r.End)
	}
	var fragments []Fragment
	var first int64
	for i, file := range files {
		if first >= r.End {
			break
		}
		begin, end := max(r.Begin-first, 0), min(r.End-first, file.NumRows)
		if begin < end {
			fragments = append(fragments, Fragment{
				FragmentID: int64(i),
				FilePath:   file.FilePath,
				StartRow:   begin,
				EndRow:     end,
				RowCount:   end - begin,
				Properties: file.Properties,
			})
		}
		first += file.NumRows
	}
	return fragments, nil
}

// readLanceManifest returns the fragments of the given version that an explore
// manifest lists, in the order in which their rows are numbered. Whoever splits
// the rows and whoever reads a range of them must agree on it, and so must the
// clusters of a CDC topology, which explore the dataset independently.
func readLanceManifest(manifestPath string, version uint64, storageConfig *indexpb.StorageConfig) ([]FileInfo, int64, error) {
	files, err := ReadFileInfosFromManifestPath(manifestPath, storageConfig)
	if err != nil {
		return nil, 0, err
	}
	// Every listed file is a fragment, so this only sorts them.
	files, _ = NormalizeFileInfos(files, specutil.FormatLanceTable)
	versionStr := strconv.FormatUint(version, 10)
	var rows int64
	for i, file := range files {
		if i > 0 && file.FilePath == files[i-1].FilePath {
			// milvus-storage finds a fragment by its ID, so it would read the first of
			// the two twice.
			return nil, 0, merr.WrapErrImportFailedMsg("two fragments of the lance dataset have the same ID: %s", file.FilePath)
		}
		if got := file.Properties[lanceDatasetVersionProperty]; got != versionStr {
			return nil, 0, merr.WrapErrServiceInternalMsg(
				"lance fragment %s opened at version %q, expected %s", file.FilePath, got, versionStr)
		}
		if file.NumRows < 0 {
			return nil, 0, merr.WrapErrServiceInternalMsg(
				"lance fragment %s has invalid row count %d", file.FilePath, file.NumRows)
		}
		rows += file.NumRows
	}
	return files, rows, nil
}

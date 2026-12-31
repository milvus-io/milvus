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
	"os"
	"path"
	"path/filepath"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestSplit(t *testing.T) {
	ctx := context.Background()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	jobDir := path.Join(cm.RootPath(), common.ExploreTempRootPath, "import_7")

	var exploreErr error
	var dirs []string
	explore := mockey.Mock(packed.ExploreLanceDataset).To(func(_ context.Context, columns []string, datasetPath string,
		version uint64, baseDir string, _ *indexpb.StorageConfig, _ packed.ExternalSpecContext,
	) (*packed.LanceDatasetInfo, error) {
		assert.Equal(t, []string{"id", "flag", "score", "title", "vec"}, columns)
		assert.Equal(t, "data/ds.lance", datasetPath)
		assert.EqualValues(t, 3, version)
		dirs = append(dirs, baseDir)
		return &packed.LanceDatasetInfo{Rows: 2*minSplitRows + 5, FragmentCount: 3, ManifestPath: baseDir + "/manifest"}, exploreErr
	}).Build()
	defer explore.UnPatch()
	var sourceErr error
	sourceCM := mocks.NewChunkManager(t)
	sourceCM.EXPECT().WalkWithPrefix(mock.Anything, "data/ds.lance/_versions/", false, mock.Anything).RunAndReturn(
		func(_ context.Context, _ string, _ bool, walk storage.ChunkObjectWalkFunc) error {
			walk(&storage.ChunkObjectInfo{})
			return sourceErr
		})
	datasetDir := "data/ds.lance/"
	split := func(schema *schemapb.CollectionSchema) (*SplitResult, error) {
		return Split(ctx, cm, sourceCM, schema, datasetDir, 3, 7, &indexpb.StorageConfig{}, nil)
	}

	// The key of an object has no "/" at its start, and none at its end.
	for _, datasetDir = range []string{"data/ds.lance/", "/data/ds.lance"} {
		result, err := split(testSchema())
		require.NoError(t, err)
		assert.Equal(t, "data/ds.lance", result.DatasetPath)
		assert.Equal(t, dirs[len(dirs)-1]+"/manifest", result.ExploreManifestPath)
		require.Len(t, result.Ranges, 2)
		next := int64(0)
		for _, r := range result.Ranges {
			assert.Equal(t, next, r.Begin)
			next = r.End
		}
		assert.EqualValues(t, 2*minSplitRows+5, next)
	}
	assert.NotEqual(t, dirs[0], dirs[1], "each attempt must write its own manifest")
	for _, dir := range dirs {
		assert.Equal(t, jobDir, path.Dir(dir))
	}

	// A failure of explore keeps its class. milvus-storage is not asked for a source
	// that does not answer, or for a collection no dataset can be imported into.
	exploreErr = packed.ErrLoonTransient
	_, err := split(testSchema())
	assert.ErrorIs(t, err, packed.ErrLoonTransient)
	calls := explore.Times()
	sourceErr = merr.WrapErrServiceUnavailable("no answer")
	_, err = split(testSchema())
	assert.ErrorIs(t, err, merr.ErrServiceUnavailable)
	schema := testSchema()
	schema.StructArrayFields = []*schemapb.StructArrayFieldSchema{{FieldID: 200, Name: "s"}}
	_, err = split(schema)
	assert.ErrorIs(t, err, merr.ErrImportFailed)
	assert.Equal(t, calls, explore.Times())
}

func TestCheckDataset(t *testing.T) {
	ctx := context.Background()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	dataset := path.Join(cm.RootPath(), "data/ds.lance")
	require.NoError(t, cm.Write(ctx, dataset+"/_versions/1.manifest", []byte("m")))
	assert.NoError(t, checkDataset(ctx, cm, dataset))

	// A path on local storage is absolute and stays so.
	defer mockey.Mock(packed.ExploreLanceDataset).Return(&packed.LanceDatasetInfo{Rows: 1, ManifestPath: "manifest"}, nil).Build().UnPatch()
	sources, err := Split(ctx, cm, cm, testSchema(), dataset, 1, 7, &indexpb.StorageConfig{}, nil)
	require.NoError(t, err)
	assert.Equal(t, dataset, sources.DatasetPath)

	err = checkDataset(ctx, cm, path.Join(cm.RootPath(), "data/other.lance"))
	assert.ErrorIs(t, err, merr.ErrImportFailed)
	assert.ErrorContains(t, err, "no lance dataset at")

	// A source that never answers must not hold the caller.
	silent := mocks.NewChunkManager(t)
	silent.EXPECT().WalkWithPrefix(mock.Anything, "data/ds.lance/_versions/", false, mock.Anything).RunAndReturn(
		func(ctx context.Context, _ string, _ bool, _ storage.ChunkObjectWalkFunc) error {
			_, bounded := ctx.Deadline()
			assert.True(t, bounded)
			return merr.WrapErrServiceUnavailable("no answer")
		})
	assert.ErrorIs(t, checkDataset(ctx, silent, "data/ds.lance"), merr.ErrServiceUnavailable)

	// A ChunkManager returns the error of its context as it is. Only when the check
	// itself gave up is the source unavailable.
	for _, gaveUp := range []bool{true, false} {
		taskCtx, cancel := context.WithCancel(ctx)
		late := mocks.NewChunkManager(t)
		late.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, false, mock.Anything).RunAndReturn(
			func(context.Context, string, bool, storage.ChunkObjectWalkFunc) error {
				if !gaveUp {
					cancel()
				}
				return context.DeadlineExceeded
			})
		err := checkDataset(taskCtx, late, "data/ds.lance")
		assert.ErrorIs(t, err, context.DeadlineExceeded)
		assert.Equal(t, gaveUp, errors.Is(err, merr.ErrServiceUnavailable))
		cancel()
	}
}

// TestSplitRows checks that the import files of a dataset read every row of every
// fragment once, however the rows are spread over the fragments.
func TestSplitRows(t *testing.T) {
	same := func(count int, rows int64) []int64 {
		fragments := make([]int64, count)
		for i := range fragments {
			fragments[i] = rows
		}
		return fragments
	}
	for _, c := range []struct {
		name      string
		fragments []int64 // the live rows of each
		files     int
	}{
		{"no fragment", []int64{}, 1},
		{"only deleted rows", []int64{0, 0}, 1},
		{"one small fragment", []int64{3}, 1},
		{"small fragments share a file", same(1500, 4), 1},
		{"no file is small", []int64{2*minSplitRows - 1}, 1},
		{"a large fragment is cut", []int64{1 << 20}, 10},
		{"the cuts ignore the fragments", []int64{150_000, 0, 70, 149_950, 3}, 3},
		{"the job's metadata stays bounded", same(3, 1<<30), 1024},
	} {
		t.Run(c.name, func(t *testing.T) {
			files := make([]packed.FileInfo, len(c.fragments))
			for i, rows := range c.fragments {
				files[i] = packed.FileInfo{
					FilePath: fmt.Sprintf("s3://b/ds.lance?fragment_id=%04d", i), NumRows: rows,
					Properties: map[string]string{"dataset_version": "3"},
				}
			}
			manifest := mockey.Mock(packed.ReadFileInfosFromManifestPath).Return(files, nil).Build()
			defer manifest.UnPatch()

			total := lo.Sum(c.fragments)
			ranges := splitRows(total)
			assert.Len(t, ranges, c.files)
			read := make([]int64, len(c.fragments))
			for _, r := range ranges {
				assert.GreaterOrEqual(t, r.End-r.Begin, min(total, minSplitRows))
				fragments, err := packed.ReadLanceFragments("manifest", r, 3, nil)
				require.NoError(t, err)
				for _, f := range fragments {
					assert.Equal(t, read[f.FragmentID], f.StartRow)
					read[f.FragmentID] = f.EndRow
				}
			}
			assert.Equal(t, c.fragments, read)
		})
	}

	// Clusters that run different releases split the same dataset, and match ID ranges
	// to its files, so these borders must never change.
	ends := lo.Map(splitRows(423_002), func(r packed.RowRange, _ int) int64 { return r.End })
	assert.Equal(t, []int64{105_750, 211_501, 317_251, 423_002}, ends)
}

func TestRemoveExploreDir(t *testing.T) {
	ctx := context.Background()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	root := filepath.Join(cm.RootPath(), common.ExploreTempRootPath)
	write := func(name string) string {
		file := filepath.Join(root, name)
		require.NoError(t, os.MkdirAll(filepath.Dir(file), 0o755))
		require.NoError(t, os.WriteFile(file, []byte("m"), 0o600))
		return file
	}
	write("import_7/attempt1/manifest")
	write("import_7/attempt2/manifest")
	other := write("import_70/attempt1/manifest")
	refresh := write("coord_7/attempt_1/manifest")

	require.NoError(t, RemoveExploreDir(ctx, cm, 7))
	assert.NoDirExists(t, filepath.Join(root, "import_7"))
	assert.FileExists(t, other)
	assert.FileExists(t, refresh)
	require.NoError(t, RemoveExploreDir(ctx, cm, 7), "removal must be idempotent")

	// Object storage has no directory: Azure and GCS answer a delete of the prefix
	// itself with an error, so only the objects below it are removed. The prefix is
	// inside this cluster's root, because another cluster may import under the
	// same job ID into the same bucket.
	remote := mocks.NewChunkManager(t)
	remote.EXPECT().RootPath().Return("files")
	remote.EXPECT().RemoveWithPrefix(mock.Anything, "files/__explore_temp__/import_7/").Return(nil).Once()
	require.NoError(t, RemoveExploreDir(ctx, remote, 7))
}

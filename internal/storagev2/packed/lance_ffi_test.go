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
	"fmt"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestExploreLanceDataset(t *testing.T) {
	var hang atomic.Value // the call that blocks: neither can be interrupted
	entered, release := make(chan struct{}), make(chan struct{})
	block := func(call string) error {
		if hang.Load() != call {
			return nil
		}
		entered <- struct{}{}
		<-release
		return errors.New("abandoned")
	}
	explore := mockey.Mock(exploreLanceDataset).To(func(context.Context, []string, string, uint64, string,
		*indexpb.StorageConfig, ExternalSpecContext,
	) (string, error) {
		return "manifest", block("explore")
	}).Build()
	defer explore.UnPatch()
	read := mockey.Mock(ReadFileInfosFromManifestPath).To(func(string, *indexpb.StorageConfig) ([]FileInfo, error) {
		return lanceManifest(3, 10, 0, 30), block("read the manifest")
	}).Build()
	defer read.UnPatch()

	for _, call := range []string{"explore", "read the manifest"} {
		hang.Store(call)
		ctx, cancel := context.WithCancel(context.Background())
		go func() { <-entered; cancel() }()
		_, err := ExploreLanceDataset(ctx, []string{"id"}, "ds.lance", 3, "dir", nil, ExternalSpecContext{})
		assert.ErrorIs(t, err, context.Canceled, "the caller waits for: %s", call)
		release <- struct{}{}
	}

	hang.Store("")
	info, err := ExploreLanceDataset(context.Background(), []string{"id"}, "ds.lance", 3, "dir", nil, ExternalSpecContext{})
	require.NoError(t, err)
	assert.Equal(t, &LanceDatasetInfo{Rows: 40, FragmentCount: 3, ManifestPath: "manifest"}, info)
	_, err = ExploreLanceDataset(context.Background(), []string{"id"}, "ds.lance", 4, "dir", nil, ExternalSpecContext{})
	assert.ErrorIs(t, err, merr.ErrServiceInternal, "the rows of another version must not be split")

	for _, version := range []uint64{0, 1 << 63} {
		_, err = ExploreLanceDataset(context.Background(), []string{"id"}, "ds.lance", version, "dir", nil, ExternalSpecContext{})
		assert.ErrorIs(t, err, merr.ErrImportFailed)
	}
}

func TestReadLanceFragments(t *testing.T) {
	files := lanceManifest(3, 10, 0, 30, 5)
	slices.Reverse(files) // the rows are numbered through the sorted list
	read := mockey.Mock(ReadFileInfosFromManifestPath).To(func(string, *indexpb.StorageConfig) ([]FileInfo, error) {
		return slices.Clone(files), nil
	}).Build()
	defer read.UnPatch()

	type part struct{ fragment, start, end int64 }
	for _, c := range []struct {
		r    RowRange
		want []part
	}{
		{RowRange{0, 45}, []part{{0, 0, 10}, {2, 0, 30}, {3, 0, 5}}}, // no live row in fragment 1
		{RowRange{0, 10}, []part{{0, 0, 10}}},
		{RowRange{10, 40}, []part{{2, 0, 30}}},
		{RowRange{5, 15}, []part{{0, 5, 10}, {2, 0, 5}}},
		{RowRange{12, 20}, []part{{2, 2, 10}}},
		{RowRange{39, 41}, []part{{2, 29, 30}, {3, 0, 1}}},
		{RowRange{}, nil},
	} {
		fragments, err := ReadLanceFragments("manifest", c.r, 3, nil)
		require.NoError(t, err)
		var got []part
		for _, f := range fragments {
			assert.Equal(t, fmt.Sprintf("s3://b/ds.lance?fragment_id=%d", f.FragmentID), f.FilePath)
			assert.Equal(t, f.EndRow-f.StartRow, f.RowCount)
			assert.Equal(t, "3", f.Properties[lanceDatasetVersionProperty])
			got = append(got, part{f.FragmentID, f.StartRow, f.EndRow})
		}
		assert.Equal(t, c.want, got, "%v", c.r)
	}

	for _, r := range []RowRange{{40, 46}, {45, 46}, {-1, 3}, {3, 1}} {
		_, err := ReadLanceFragments("manifest", r, 3, nil)
		assert.ErrorIs(t, err, merr.ErrServiceInternal, "the manifest does not have the rows %v", r)
	}
	_, err := ReadLanceFragments("manifest", RowRange{0, 1}, 4, nil)
	assert.ErrorIs(t, err, merr.ErrServiceInternal, "a fragment of another version must not be read")
	files[0].NumRows = -1
	_, err = ReadLanceFragments("manifest", RowRange{0, 1}, 3, nil)
	assert.ErrorIs(t, err, merr.ErrServiceInternal, "a fragment without a row count")
	files = append(lanceManifest(3, 10, 20), lanceManifest(3, 10)...)
	_, err = ReadLanceFragments("manifest", RowRange{0, 1}, 3, nil)
	assert.ErrorIs(t, err, merr.ErrImportFailed, "the first of two fragments with one ID would be read twice")

	files = nil
	fragments, err := ReadLanceFragments("manifest", RowRange{}, 3, nil)
	require.NoError(t, err, "a version without fragments")
	assert.Empty(t, fragments)
}

// lanceManifest is what an explore manifest lists for the given version of a dataset
// whose fragments have the given live row counts.
func lanceManifest(version int, rows ...int64) []FileInfo {
	files := make([]FileInfo, len(rows))
	for i := range rows {
		files[i] = FileInfo{
			FilePath: fmt.Sprintf("s3://b/ds.lance?fragment_id=%d", i), NumRows: rows[i],
			Properties: map[string]string{lanceDatasetVersionProperty: strconv.Itoa(version)},
		}
	}
	return files
}

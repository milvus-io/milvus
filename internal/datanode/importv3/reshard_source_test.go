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

package importv3

import (
	"context"
	"fmt"
	"io"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/importutilv2"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// TestSourceReadErrClassifiesTruncation pins that a source read that ends inside
// a declared value fails the task instead of retrying. Without this, Reshard
// keeps re-reading the same immutable truncated object: the worker scheduler
// sees a non-Milvus error, records Retry, and DataCoord starts another run with
// backoff until the client gives up (issue #54490).
func TestSourceReadErrClassifiesTruncation(t *testing.T) {
	t.Run("raw unexpected EOF", func(t *testing.T) {
		err := sourceReadErr(7, io.ErrUnexpectedEOF)
		require.True(t, errors.Is(err, merr.ErrImportFailed), "truncated source must be an input error: %v", err)
		require.Contains(t, err.Error(), "unexpected EOF")
	})

	t.Run("wrapped unexpected EOF", func(t *testing.T) {
		err := sourceReadErr(7, fmt.Errorf("read numpy batch: %w", io.ErrUnexpectedEOF))
		require.True(t, errors.Is(err, merr.ErrImportFailed), "wrapped truncation must be an input error: %v", err)
	})

	t.Run("other errors keep their own classification", func(t *testing.T) {
		err := sourceReadErr(7, io.ErrClosedPipe)
		require.False(t, errors.Is(err, merr.ErrImportFailed), "a raw read failure is not reclassified: %v", err)
	})
}

func TestReshardRetriesFragmentFailureAfterEOF(t *testing.T) {
	initReshardPipelineParams(t)
	fix := newReshardPipelineFixture()
	plan := fix.plan([]*internalpb.ImportFile{fix.source(1)}, 128)
	req := fix.request(plan, 1)
	req.ReadBasisBytes = 1024
	injected := merr.Wrapf(packed.ErrLoonTransient, "fragment write failed after source EOF")
	recorder := &reshardCallRecorder{onWrite: func(int, fragmentInput) error { return injected }}
	mockReshardBoundaries(t, map[int64]reshardReaderBuilder{
		1: staticReshardReader(&scriptReader{batches: []*storage.InsertData{fix.batch(1)}, size: 100}),
	}, recorder)
	s := newTestScheduler(1)
	submitAdmit(t, s, newFakeTask(10, 1, 1, func(ctx context.Context) (any, error) {
		return nil, executeReshardPlan(ctx, nil, req, plan, nil, nil, NewMetrics(1), nil, 0)
	}))
	snapshot := waitSnapshot(t, s, 10, 1, datapb.ImportTaskStateV2_Retry)
	require.Equal(t, injected.Error(), snapshot.Reason)
	require.Empty(t, recorder.published)
}

func TestReshardLanceReader(t *testing.T) {
	file := &internalpb.ImportFile{LanceSource: &internalpb.LanceImportSource{
		DatasetPath: "data/ds.lance", ExploreManifestPath: "manifest", RowBegin: 2, RowEnd: 5,
	}}
	schema := &schemapb.CollectionSchema{}
	_, err := newReshardSourceReader(t.Context(), nil, schema, file, nil, 1024, nil, nil)
	require.ErrorIs(t, err, merr.ErrImportFailed)

	// Reshard must open exactly the assigned rows of the requested snapshot.
	read := mockey.Mock(packed.ReadLanceFragments).To(func(manifest string, r packed.RowRange, version uint64,
		_ *indexpb.StorageConfig,
	) ([]packed.Fragment, error) {
		require.Equal(t, "manifest", manifest)
		require.Equal(t, packed.RowRange{Begin: 2, End: 5}, r)
		require.EqualValues(t, 2, version)
		return nil, packed.ErrLoonTransient
	}).Build()
	defer read.UnPatch()
	options := importutilv2.Options{{Key: importutilv2.LanceVersion, Value: "2"}}
	_, err = newReshardSourceReader(t.Context(), nil, schema, file, options, 1024, nil, nil)
	require.ErrorIs(t, err, packed.ErrLoonTransient)
}

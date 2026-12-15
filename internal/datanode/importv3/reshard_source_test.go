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

	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/importutilv2"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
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

func TestReshardSourceEOFRetriesFragmentFailure(t *testing.T) {
	reader := importutilv2.NewMockReader(t)
	open := mockey.Mock(newReshardSourceReader).Return(reader, nil).Build()
	defer open.UnPatch()
	injected := merr.Wrapf(packed.ErrLoonTransient, "fragment write failed at source EOF")
	write := mockey.Mock(writeFragment).Return(nil, injected).Build()
	defer write.UnPatch()

	s := newTestScheduler(1)
	submitAdmit(t, s, newFakeTask(10, 1, 1, func(ctx context.Context) (any, error) {
		w := newFragmentWriter(ctx, nil, 1)
		defer w.close()
		// Finish the asynchronous write inside the last Read, so next observes
		// a closed stage with the writer canceled and the task still live.
		reader.EXPECT().Read().Run(func() {
			w.buckets[0].Rows = 1
			_ = w.buckets[0].flush(w, 0, 0)
			_ = w.wait()
		}).Return(nil, io.EOF).Once()
		reader.EXPECT().Close().Return().Once()
		stream := newReshardSourceStream(&sourceSpec{}, nil, w, &reshardStageTimings{})
		return nil, stream.consumeFile(&internalpb.ImportFile{Id: 1}, nil)
	}))
	snapshot := waitSnapshot(t, s, 10, 1, datapb.ImportTaskStateV2_Retry)
	require.Equal(t, injected.Error(), snapshot.Reason)
}

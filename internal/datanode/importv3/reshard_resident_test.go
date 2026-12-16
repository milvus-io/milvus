// Licensed to the LF AI & Data foundation under one or more contributor
// license agreements. See the NOTICE file distributed with this work for
// additional information regarding copyright ownership. The ASF licenses this
// file to you under the Apache License, Version 2.0 (the "License"); you may not
// use this file except in compliance with the License. You may obtain a copy of
// the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
// WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
// License for the specific language governing permissions and limitations
// under the License.

package importv3

import (
	"context"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/importv3pb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestFragmentFailureStopsRouting(t *testing.T) {
	w := newFragmentWriter(t.Context(), nil, 1)
	defer w.close()
	injected := merr.Wrapf(packed.ErrLoonTransient, "fragment write failed")
	patch := mockey.Mock(writeFragment).To(
		func(*writeSpec, int, int, fragmentInput, int64) (*fragmentOutcome, error) {
			return nil, injected
		}).Build()
	defer patch.UnPatch()
	b := &w.buckets[0]
	b.Rows = 1
	require.NoError(t, b.flush(w, 0, 0))
	require.ErrorIs(t, w.wait(), injected)
	b.Rows = 1
	require.ErrorIs(t, b.flush(w, 0, 0), injected)
	stream := &sourceStream{writer: w}
	require.ErrorIs(t, stream.consumeFile(&internalpb.ImportFile{Id: 2}, nil), packed.ErrLoonTransient)
}

func TestSourcePreservesExternalCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	w := newFragmentWriter(ctx, nil, 1)
	defer w.close()
	cancel()
	stream := &sourceStream{writer: w}
	require.ErrorIs(t, stream.consumeFile(&internalpb.ImportFile{Id: 1}, nil), context.Canceled)
}

func TestDifferentBucketsUploadConcurrentlyAndPublishInOrder(t *testing.T) {
	w := newFragmentWriter(t.Context(), nil, 2)
	defer w.close()
	release := make(chan struct{})
	patch := mockey.Mock(writeFragment).To(
		func(_ *writeSpec, _, _ int, _ fragmentInput, seq int64) (*fragmentOutcome, error) {
			if seq == 0 {
				select {
				case <-release:
				case <-time.After(5 * time.Second):
					return nil, merr.WrapErrImportSysFailedMsg("second upload did not start")
				case <-w.ctx.Done():
					return nil, w.ctx.Err()
				}
			} else {
				close(release)
			}
			return &fragmentOutcome{descriptor: &importv3pb.FragmentDescriptor{Seq: seq}}, nil
		}).Build()
	defer patch.UnPatch()
	for i := range w.buckets {
		w.buckets[i].Rows = 1
		require.NoError(t, w.buckets[i].flush(w, 0, i))
	}
	require.NoError(t, w.wait())
	require.Len(t, w.outcomes(), 2)
	for i, result := range w.outcomes() {
		require.EqualValues(t, i, result.descriptor.GetSeq())
	}
}

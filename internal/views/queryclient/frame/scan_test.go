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

package frame

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	queryreducestream "github.com/milvus-io/milvus/internal/util/queryutil/reduce_stream"
	searchreducestream "github.com/milvus-io/milvus/internal/util/searchutil/reduce_stream"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type searchCloseProbe struct {
	searchreducestream.ReduceStream
	index int
}

func (*searchCloseProbe) Close() error { panic("unexpected search close") }

type queryCloseProbe struct{ queryreducestream.ReduceStream }

func (*queryCloseProbe) Close() error { panic("unexpected query close") }

func TestSearchStreamBundleCloseAndMeta(t *testing.T) {
	started := [2]chan struct{}{make(chan struct{}), make(chan struct{})}
	var finished, reads atomic.Int32
	defer mockey.Mock((*searchCloseProbe).Close).To(func(s *searchCloseProbe) error {
		close(started[s.index])
		// Neither close can finish until both have started.
		select {
		case <-started[1-s.index]:
		case <-time.After(3 * time.Second):
			return merr.ErrServiceUnavailable
		}
		finished.Add(1)
		return nil
	}).Build().UnPatch()
	b := &SearchStreamBundle{
		SubStreams: []searchreducestream.ReduceStream{&searchCloseProbe{index: 0}, &searchCloseProbe{index: 1}},
		GetPlans: func() []ShardPlan {
			reads.Add(1)
			assert.EqualValues(t, 2, finished.Load())
			return []ShardPlan{}
		},
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() { assert.NoError(t, b.Close()) })
		wg.Go(func() {
			plans, err := b.CloseAndMeta()
			assert.NoError(t, err)
			assert.NotNil(t, plans)
		})
	}
	wg.Wait()
	require.EqualValues(t, 2, finished.Load())
	require.EqualValues(t, 1, reads.Load())
}

func TestQueryStreamHandleCloseAndMeta(t *testing.T) {
	var calls, reads atomic.Int32
	defer mockey.Mock((*queryCloseProbe).Close).To(func(*queryCloseProbe) error {
		calls.Add(1)
		return nil
	}).Build().UnPatch()
	h := &QueryStreamHandle{Stream: &queryCloseProbe{}, GetPlans: func() []ShardPlan {
		reads.Add(1)
		assert.EqualValues(t, 1, calls.Load())
		return []ShardPlan{{}}
	}}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() { assert.NoError(t, h.Close()) })
		wg.Go(func() {
			plans, err := h.CloseAndMeta()
			assert.NoError(t, err)
			assert.Len(t, plans, 1)
		})
	}
	wg.Wait()
	require.EqualValues(t, 1, calls.Load())
	require.EqualValues(t, 1, reads.Load())
}

func TestFailedCloseNeverPublishesPlans(t *testing.T) {
	defer mockey.Mock((*searchCloseProbe).Close).To(func(*searchCloseProbe) error { panic("close") }).Build().UnPatch()
	defer mockey.Mock((*queryCloseProbe).Close).Return(merr.ErrServiceUnavailable).Build().UnPatch()
	unexpected := func() []ShardPlan { t.Fatal("read failed attempt"); return nil }
	b := &SearchStreamBundle{Stream: &searchCloseProbe{}, GetPlans: unexpected}
	h := &QueryStreamHandle{Stream: &queryCloseProbe{}, GetPlans: unexpected}
	for range 2 {
		_, err := b.CloseAndMeta()
		require.ErrorIs(t, err, merr.ErrServiceInternal)
		_, err = h.CloseAndMeta()
		require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	}
}

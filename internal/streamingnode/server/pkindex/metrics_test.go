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

package pkindex

import (
	"math"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestHandoverMetricsOnSuccessAndFailure(t *testing.T) {
	nodeID := paramtable.GetStringNodeID()

	env := newTestEnv(t, syncScheduler{})
	ch := env.channel(0)
	idx := env.add(ch, "v0")

	// 1. Trigger a retryable commit failure.
	beforeRetry := testutil.ToFloat64(metrics.StreamingNodePKIndexHandoverFailuresTotal.WithLabelValues(nodeID, "commit", "retryable"))
	beforeUploads := testutil.ToFloat64(metrics.StreamingNodePKIndexHandoverUploadedSSTsTotal.WithLabelValues(nodeID))
	beforeBytes := testutil.ToFloat64(metrics.StreamingNodePKIndexHandoverUploadedBytesTotal.WithLabelValues(nodeID))
	env.client.set(func(c *fakeCommitter) { c.commitErrs = []error{merr.WrapErrServiceUnavailable("down")} })
	insert(t, ch, idx, 10, 1, 2)
	ch.ObserveTimeTick(tsAt(time.Minute), WALTailSnapshot{CompletedTimeTick: tsAt(time.Minute)})
	ch.step(farFuture)

	assert.Equal(t, beforeRetry+1, testutil.ToFloat64(metrics.StreamingNodePKIndexHandoverFailuresTotal.WithLabelValues(nodeID, "commit", "retryable")))
	assert.Greater(t, testutil.ToFloat64(metrics.StreamingNodePKIndexHandoverUploadedSSTsTotal.WithLabelValues(nodeID)), beforeUploads)
	assert.Greater(t, testutil.ToFloat64(metrics.StreamingNodePKIndexHandoverUploadedBytesTotal.WithLabelValues(nodeID)), beforeBytes)

	// Gauges reflect dirty index, pending handover, and frozen generation.
	assert.Equal(t, float64(1), testutil.ToFloat64(metrics.StreamingNodePKIndexDirtyIndexes.WithLabelValues(nodeID, ch.info.Name)))
	assert.Equal(t, float64(1), testutil.ToFloat64(metrics.StreamingNodePKIndexPendingHandovers.WithLabelValues(nodeID, ch.info.Name)))
	assert.Equal(t, float64(1), testutil.ToFloat64(metrics.StreamingNodePKIndexFrozenGenerations.WithLabelValues(nodeID, ch.info.Name)))
	// Before the first commit (lastAcked == 0), checkpoint lag must stay 0 rather than reporting a 1970 epoch delta.
	assert.Zero(t, testutil.ToFloat64(metrics.StreamingNodePKIndexCheckpointLagSeconds.WithLabelValues(nodeID, ch.info.Name)))

	// 2. Retry succeeds via pending trigger and clears backlog gauges.
	beforePendingOK := testutil.ToFloat64(metrics.StreamingNodePKIndexHandoverTotal.WithLabelValues(nodeID, "pending"))
	ch.step(farFuture)
	assert.Equal(t, beforePendingOK+1, testutil.ToFloat64(metrics.StreamingNodePKIndexHandoverTotal.WithLabelValues(nodeID, "pending")))
	assert.Zero(t, testutil.ToFloat64(metrics.StreamingNodePKIndexDirtyIndexes.WithLabelValues(nodeID, ch.info.Name)))
	assert.Zero(t, testutil.ToFloat64(metrics.StreamingNodePKIndexPendingHandovers.WithLabelValues(nodeID, ch.info.Name)))
	assert.Zero(t, testutil.ToFloat64(metrics.StreamingNodePKIndexFrozenGenerations.WithLabelValues(nodeID, ch.info.Name)))
	assert.Zero(t, testutil.ToFloat64(metrics.StreamingNodePKIndexActiveBytes.WithLabelValues(nodeID, ch.info.Name)))

	// 3. After a committed checkpoint exists, a new uncommitted write reports checkpoint lag and stall.
	env.setParams(func(p *Params) { p.ActiveBytes = math.MaxUint64 })
	insert(t, ch, idx, 20, 3)
	ch.ObserveTimeTick(tsAt(2*time.Minute), WALTailSnapshot{CompletedTimeTick: tsAt(2 * time.Minute)})
	ch.ObserveTimeTick(tsAt(5*time.Minute), WALTailSnapshot{CompletedTimeTick: tsAt(5 * time.Minute)})
	assert.InDelta(t, (3 * time.Minute).Seconds(), testutil.ToFloat64(metrics.StreamingNodePKIndexCheckpointStallSeconds.WithLabelValues(nodeID, ch.info.Name)), 1.0)
	assert.InDelta(t, (4 * time.Minute).Seconds(), testutil.ToFloat64(metrics.StreamingNodePKIndexCheckpointLagSeconds.WithLabelValues(nodeID, ch.info.Name)), 1.0)
	assert.Greater(t, testutil.ToFloat64(metrics.StreamingNodePKIndexActiveBytes.WithLabelValues(nodeID, ch.info.Name)), float64(0))

	// 4. Fatal commit error is counted under reason="fatal".
	beforeFatal := testutil.ToFloat64(metrics.StreamingNodePKIndexHandoverFailuresTotal.WithLabelValues(nodeID, "commit", "fatal"))
	env.client.set(func(c *fakeCommitter) { c.commitErrs = []error{errors.Wrap(ErrFenced, "v0")} })
	ch.RequestFlush("v0", tsAt(5*time.Minute))
	ch.step(farFuture)
	require.True(t, errors.Is(env.waitFatal(), ErrFenced))
	assert.Equal(t, beforeFatal+1, testutil.ToFloat64(metrics.StreamingNodePKIndexHandoverFailuresTotal.WithLabelValues(nodeID, "commit", "fatal")))

	// 5. Close removes the per-pchannel gauge label series.
	ch.Close()
	assert.False(t, metrics.StreamingNodePKIndexDirtyIndexes.DeleteLabelValues(nodeID, ch.info.Name))
	assert.False(t, metrics.StreamingNodePKIndexPendingHandovers.DeleteLabelValues(nodeID, ch.info.Name))
	assert.False(t, metrics.StreamingNodePKIndexFrozenGenerations.DeleteLabelValues(nodeID, ch.info.Name))
	assert.False(t, metrics.StreamingNodePKIndexActiveBytes.DeleteLabelValues(nodeID, ch.info.Name))
	assert.False(t, metrics.StreamingNodePKIndexCheckpointStallSeconds.DeleteLabelValues(nodeID, ch.info.Name))
	assert.False(t, metrics.StreamingNodePKIndexCheckpointLagSeconds.DeleteLabelValues(nodeID, ch.info.Name))
}

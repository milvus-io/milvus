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

package streaming

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/distributed/streaming/internal/errs"
	"github.com/milvus-io/milvus/internal/distributed/streaming/internal/producer"
	"github.com/milvus-io/milvus/internal/mocks/streamingnode/client/handler/mock_producer"
	"github.com/milvus-io/milvus/internal/streamingnode/client/handler"
	snproducer "github.com/milvus-io/milvus/internal/streamingnode/client/handler/producer"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestAppendReplicateMessageWaitsForLocalSplitAdoption(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		transport := mock_producer.NewMockProducer(t)
		transport.EXPECT().Available().Return(make(chan struct{})).Maybe()
		transport.EXPECT().IsAvailable().Return(true).Maybe()
		transport.EXPECT().Close().Return().Maybe()

		vchannel := "delayed-adoption_1v1"
		pchannel := funcutil.ToPhysicalChannel(vchannel)
		msg := message.NewActivateSplitMessageBuilderV2().WithVChannel(vchannel).
			WithHeader(&message.ActivateSplitMessageHeader{}).WithBody(&message.ActivateSplitMessageBody{}).MustBuildMutable()

		start := time.Now()
		var attempts []time.Duration
		transport.EXPECT().Append(mock.Anything, msg).RunAndReturn(func(_ context.Context, m message.MutableMessage) (*types.AppendResult, error) {
			require.Same(t, msg, m)
			attempts = append(attempts, time.Since(start))
			if len(attempts) <= 6 {
				return nil, status.NewSplitAdoptionPending("source Fence delayed")
			}
			return &types.AppendResult{TimeTick: 21}, nil
		}).Times(7)

		rp := producer.NewResumableProducer(func(context.Context, *handler.ProducerOptions) (snproducer.Producer, error) {
			return transport, nil
		}, &producer.ProducerOptions{PChannel: pchannel})
		defer rp.Close()

		w := &walAccesserImpl{
			lifetime:  typeutil.NewLifetime(),
			producers: map[string]*producer.ResumableProducer{pchannel: rp},
		}
		got, err := w.appendReplicateMessageToWAL(t.Context(), msg)
		require.NoError(t, err)
		require.EqualValues(t, 21, got.TimeTick)
		require.Equal(t, []time.Duration{
			0, 100 * time.Millisecond, 300 * time.Millisecond, 700 * time.Millisecond,
			1500 * time.Millisecond, 2500 * time.Millisecond, 3500 * time.Millisecond,
		}, attempts)
	})
}

func TestAppendReplicateMessageCancelsPendingActivation(t *testing.T) {
	for _, closeAccesser := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			transport := mock_producer.NewMockProducer(t)
			transport.EXPECT().Available().Return(make(chan struct{})).Maybe()
			transport.EXPECT().IsAvailable().Return(true).Maybe()
			transport.EXPECT().Close().Return().Maybe()

			vchannel := "cancel-delayed-adoption_1v1"
			pchannel := funcutil.ToPhysicalChannel(vchannel)
			msg := message.NewActivateSplitMessageBuilderV2().WithVChannel(vchannel).
				WithHeader(&message.ActivateSplitMessageHeader{}).WithBody(&message.ActivateSplitMessageBody{}).MustBuildMutable()

			started := make(chan struct{})
			transport.EXPECT().Append(mock.Anything, msg).Run(func(_ context.Context, _ message.MutableMessage) {
				close(started)
			}).Return(nil, status.NewSplitAdoptionPending("source Fence delayed")).Once()

			rp := producer.NewResumableProducer(func(context.Context, *handler.ProducerOptions) (snproducer.Producer, error) {
				return transport, nil
			}, &producer.ProducerOptions{PChannel: pchannel})
			defer rp.Close()

			w := &walAccesserImpl{
				lifetime:  typeutil.NewLifetime(),
				producers: map[string]*producer.ResumableProducer{pchannel: rp},
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			done := make(chan error, 1)
			go func() {
				_, err := w.appendReplicateMessageToWAL(ctx, msg)
				done <- err
			}()
			<-started
			synctest.Wait()

			if closeAccesser {
				w.lifetime.SetState(typeutil.LifetimeStateStopped)
				require.ErrorIs(t, <-done, ErrWALAccesserClosed)
			} else {
				cancel()
				require.True(t, errors.Is(<-done, errs.ErrCanceledOrDeadlineExceed))
			}
		})
	}
}

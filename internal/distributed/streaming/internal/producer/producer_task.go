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

package producer

import (
	"context"
	"sync"
	"time"

	"github.com/cenkalti/backoff/v4"
	"go.opentelemetry.io/otel/codes"

	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// BatchCommitProduce commits the produce tasks concurrently.
func BatchCommitProduce(ctx context.Context, tasks ...*ProduceGuard) types.AppendResponses {
	if len(tasks) == 0 {
		return types.NewAppendResponseN(0)
	}
	if err := waitForReservationOK(ctx, tasks...); err != nil {
		for _, task := range tasks {
			// return the quota of reservation to the limiter as much as possible.
			task.Cancel()
		}
		resp := types.NewAppendResponseN(len(tasks))
		resp.FillAllError(err)
		return resp
	}

	if len(tasks) == 1 {
		resp := types.NewAppendResponseN(1)
		appendResult, err := tasks[0].commit(ctx)
		resp.FillResponseAtIdx(types.AppendResponse{
			AppendResult: appendResult,
			Error:        err,
		}, 0)
		return resp
	}

	wg := sync.WaitGroup{}
	wg.Add(len(tasks))
	mu := sync.Mutex{}
	resp := types.NewAppendResponseN(len(tasks))
	for i, task := range tasks {
		go func(i int, task *ProduceGuard) (struct{}, error) {
			defer wg.Done()
			appendResult, err := task.commit(ctx)
			mu.Lock()
			resp.FillResponseAtIdx(types.AppendResponse{
				AppendResult: appendResult,
				Error:        err,
			}, i)
			mu.Unlock()
			return struct{}{}, nil
		}(i, task)
	}
	wg.Wait()
	return resp
}

// waitForReservationOK waits for all reservations of tasks to be ready.
func waitForReservationOK(ctx context.Context, tasks ...*ProduceGuard) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}

	var maxDelay time.Duration
	var pchannel string
	now := time.Now()
	for _, task := range tasks {
		if task.r == nil {
			continue
		}
		if delay := task.r.DelayFrom(now); delay > maxDelay {
			maxDelay = delay
			pchannel = task.pchannel()
		}
	}
	return waitForReservation(ctx, pchannel, maxDelay)
}

func waitForReservation(ctx context.Context, pchannel string, delay time.Duration) error {
	if delay == 0 {
		return ctx.Err()
	}
	metrics.StreamingServiceClientProduceRateLimitDelaySeconds.WithLabelValues(paramtable.GetStringNodeID(), pchannel).Observe(delay.Seconds())
	return waitForDelay(ctx, delay)
}

func waitForDelay(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
	return ctx.Err()
}

type ProduceGuard struct {
	producer *ResumableProducer
	msgs     []message.MutableMessage
	opts     []ProduceOption
	r        *produceReservation
}

func (g *ProduceGuard) pchannel() string {
	if g.producer.opts == nil {
		return ""
	}
	return g.producer.opts.PChannel
}

// commit commit the produce task.
func (g *ProduceGuard) commit(ctx context.Context) (*types.AppendResult, error) {
	if len(g.msgs) == 0 {
		panic("append task with no messages")
	}
	if g.msgs[0].BroadcastHeader() != nil {
		if len(g.msgs) != 1 {
			panic("broadcast guard must hold exactly one message")
		}
		return g.producer.produceInternal(ctx, g.msgs[0])
	}
	if len(g.msgs) == 1 {
		// No idempotency key is applied here: a single message already carries its
		// own key from the layer that built it (the proxy, for inserts).
		return g.produceAutocommit(ctx, g.msgs[0])
	}
	// produce with transaction.
	return g.produceTxn(ctx, g.msgs...)
}

func (g *ProduceGuard) produceAutocommit(ctx context.Context, msg message.MutableMessage) (_ *types.AppendResult, err error) {
	ctx, span := message.StartSpanForMessage(ctx, msg, message.SpanNameWALAutocommit)
	defer func() {
		if err != nil && !status.AsStreamingError(err).IsIgnoredOperation() {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
		}
		span.End()
	}()
	message.InjectTraceContext(ctx, msg)
	return g.producer.produceInternal(ctx, msg)
}

// produceTxn produces the messages with a transaction, retry if the transaction is expired.
func (g *ProduceGuard) produceTxn(ctx context.Context, msgs ...message.MutableMessage) (_ *types.AppendResult, err error) {
	ctx, span := message.StartSpan(ctx, message.SpanNameWALTxn)
	defer func() {
		if err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
		}
		span.End()
	}()
	for _, msg := range msgs {
		message.InjectTraceContext(ctx, msg)
	}

	bo := backoff.NewExponentialBackOff()
	bo.InitialInterval = 100 * time.Millisecond
	bo.MaxInterval = 5 * time.Second
	bo.MaxElapsedTime = 0
	bo.Reset()

	for attempt := 1; ; attempt++ {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		result, err := g.produceWithTxnOnce(ctx, msgs...)
		if streamingErr := status.AsStreamingError(err); streamingErr == nil || !streamingErr.IsTxnExpired() {
			return result, err
		}
		for _, msg := range msgs {
			if message.HasPartialUpdateCAS(msg) {
				return nil, status.NewPartialUpdateRetryable("partial update transaction expired before commit")
			}
		}

		totalBytes := estimateMessageBytes(msgs)
		nodeID, pchannel := paramtable.GetStringNodeID(), g.pchannel()
		metrics.StreamingServiceClientProduceTxnExpiredRetryTotal.WithLabelValues(nodeID, pchannel).Inc()
		metrics.StreamingServiceClientProduceTxnExpiredRetryBytes.WithLabelValues(nodeID, pchannel).Add(float64(totalBytes))
		nextBackoff := bo.NextBackOff()
		g.producer.Logger().Warn(ctx, "transaction expired, retrying",
			mlog.FieldVChannel(msgs[0].VChannel()), mlog.Int("attempt", attempt),
			mlog.Duration("backoff", nextBackoff), mlog.Duration("elapsed", bo.GetElapsedTime()),
			mlog.Int("msgCount", len(msgs)), mlog.Int("totalBytes", totalBytes), mlog.Err(err))
		if err := waitForDelay(ctx, nextBackoff); err != nil {
			return nil, err
		}

		// A new transaction resends the entire batch. Charge it at the
		// current rate before BeginTxn starts the next lease.
		if g.producer.rateLimiter != nil && isDMLMessages(msgs) {
			r, err := g.producer.rateLimiter.RequestReservation(ctx, msgs...)
			if err != nil {
				return nil, err
			}
			if err := waitForReservation(ctx, pchannel, r.DelayFrom(time.Now())); err != nil {
				r.Cancel()
				return nil, err
			}
		}
	}
}

func isDMLMessages(msgs []message.MutableMessage) bool {
	for _, msg := range msgs {
		if !msg.MessageType().IsDMLMessageType() {
			return false
		}
	}
	return true
}

// produceWithTxnOnce produces the messages with a transaction once.
func (g *ProduceGuard) produceWithTxnOnce(ctx context.Context, msgs ...message.MutableMessage) (_ *types.AppendResult, err error) {
	partialUpdateCAS := false
	for _, msg := range msgs {
		if message.HasPartialUpdateCAS(msg) && msg.ReplicateHeader() == nil {
			partialUpdateCAS = true
			break
		}
	}

	// a txn batch should always belong to one vchannel.
	txn, err := g.beginTxn(ctx, msgs[0].VChannel())
	if err != nil {
		return nil, err
	}
	if err := g.appendTxnBody(ctx, txn, msgs...); err != nil {
		return nil, err
	}
	return g.commitTxn(ctx, msgs[0].VChannel(), txn, partialUpdateCAS, uint64(len(msgs)))
}

// beginTxn begins a new transaction.
func (g *ProduceGuard) beginTxn(ctx context.Context, vchannel string) (*message.TxnContext, error) {
	// Create a new transaction, send the begin txn message.
	beginTxn := message.NewBeginTxnMessageBuilderV2().
		WithVChannel(vchannel).
		WithHeader(&message.BeginTxnMessageHeader{}).
		WithBody(&message.BeginTxnMessageBody{}).
		MustBuildMutable()
	message.InjectTraceContext(ctx, beginTxn)

	result, err := g.producer.produceInternal(ctx, beginTxn)
	if err != nil {
		return nil, err
	}
	return result.TxnCtx, nil
}

// appendTxnBody appends the body of the transaction.
func (g *ProduceGuard) appendTxnBody(ctx context.Context, txn *message.TxnContext, msgs ...message.MutableMessage) error {
	// concurrent produce here.
	wg := sync.WaitGroup{}
	wg.Add(len(msgs))
	resp := types.NewAppendResponseN(len(msgs))
	mu := sync.Mutex{}
	for i, msg := range msgs {
		i := i
		msg := msg
		go func() (struct{}, error) {
			defer wg.Done()

			result, err := g.producer.produceInternal(ctx, msg.WithTxnContext(*txn))
			mu.Lock()
			resp.FillResponseAtIdx(types.AppendResponse{
				AppendResult: result,
				Error:        err,
			}, i)
			mu.Unlock()
			return struct{}{}, nil
		}()
	}
	wg.Wait()
	return resp.UnwrapFirstError()
}

// commitTxn commits the transaction.
//
// The idempotency key for a single insert is stamped on the message by the proxy
// (single-sourced alongside the insert result). Only the commit-txn message is
// synthesized here in the producer, out of the proxy's reach, so it is the one
// message that needs the key applied at this layer.
func (g *ProduceGuard) commitTxn(
	ctx context.Context,
	vchannel string,
	txn *message.TxnContext,
	partialUpdateCAS bool,
	bodyCnt uint64,
) (*types.AppendResult, error) {
	commitTxn := message.NewCommitTxnMessageBuilderV2().
		WithVChannel(vchannel).
		WithHeader(&message.CommitTxnMessageHeader{BodyCnt: bodyCnt}).
		WithBody(&message.CommitTxnMessageBody{}).
		WithIdempotencyKey(message.IdempotencyKey(idempotencyKeyFromProduceOptions(g.opts...))).
		MustBuildMutable()
	if partialUpdateCAS {
		if err := message.MarkPartialUpdateCASCommit(commitTxn); err != nil {
			return nil, err
		}
	}
	message.InjectTraceContext(ctx, commitTxn)

	return g.producer.produceInternal(ctx, commitTxn.WithTxnContext(*txn))
}

func idempotencyKeyFromProduceOptions(opts ...ProduceOption) string {
	for i := len(opts) - 1; i >= 0; i-- {
		if opts[i].IdempotencyKey != "" {
			return opts[i].IdempotencyKey
		}
	}
	return ""
}

// Cancel cancel the produce task.
func (g *ProduceGuard) Cancel() {
	if g.r != nil {
		// return the quota of reservation to the limiter as much as possible.
		g.r.Cancel()
	}
}

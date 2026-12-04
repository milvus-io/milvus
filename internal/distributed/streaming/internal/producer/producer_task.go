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

	"golang.org/x/time/rate"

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
			pchannel = task.producer.opts.PChannel
		}
	}
	if maxDelay == 0 {
		// all reservations are OK now.
		return nil
	}

	// Record the rate limit delay
	metrics.StreamingServiceClientProduceRateLimitDelaySeconds.WithLabelValues(paramtable.GetStringNodeID(), pchannel).Observe(maxDelay.Seconds())

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(maxDelay):
		// all reservations are OK now.
		return nil
	}
}

type ProduceGuard struct {
	producer *ResumableProducer
	msgs     []message.MutableMessage
	r        *rate.Reservation
}

// commit commit the produce task.
func (g *ProduceGuard) commit(ctx context.Context) (*types.AppendResult, error) {
	if len(g.msgs) == 0 {
		panic("append task with no messages")
	}
	if len(g.msgs) == 1 {
		msg := g.msgs[0]
		// Only a local CAS message without transaction context needs wrapping.
		// Replication already carries the source transaction and must preserve it.
		if !message.HasPartialUpdateCAS(msg) || msg.TxnContext() != nil || msg.ReplicateHeader() != nil {
			return g.producer.produceInternal(ctx, msg)
		}
	}
	// produce with transaction.
	return g.produceTxn(ctx, g.msgs...)
}

// produceTxn retries this VChannel's transaction only when the attempt could not have committed.
func (g *ProduceGuard) produceTxn(ctx context.Context, msgs ...message.MutableMessage) (*types.AppendResult, error) {
	for {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		result, bodyFailed, err := g.produceWithTxnOnce(ctx, msgs...)
		if err == nil {
			return result, nil
		}
		se := status.AsStreamingError(err)
		// A missing body session is safe to retry because this guard has never
		// sent its Commit. A missing session at Commit leaves the outcome unknown.
		retryTxn := se.IsTxnExpired() || (bodyFailed && se.IsTxnNotFound())
		if !retryTxn {
			return nil, err
		}
		for _, msg := range msgs {
			if message.HasPartialUpdateCAS(msg) {
				return nil, status.NewPartialUpdateRetryable("partial update transaction must be rebuilt before commit")
			}
		}
		g.producer.Logger().Warn(ctx, "retrying with a new transaction", mlog.FieldVChannel(msgs[0].VChannel()), mlog.Err(err))
	}
}

// produceWithTxnOnce reports whether the attempt failed while appending its body.
func (g *ProduceGuard) produceWithTxnOnce(ctx context.Context, msgs ...message.MutableMessage) (result *types.AppendResult, bodyFailed bool, err error) {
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
		return nil, false, err
	}
	if err := g.appendTxnBody(ctx, txn, msgs...); err != nil {
		return nil, true, err
	}
	result, err = g.commitTxn(ctx, msgs[0].VChannel(), txn, partialUpdateCAS, uint64(len(msgs)))
	return result, false, err
}

// beginTxn begins a new transaction.
func (g *ProduceGuard) beginTxn(ctx context.Context, vchannel string) (*message.TxnContext, error) {
	// Create a new transaction, send the begin txn message.
	beginTxn := message.NewBeginTxnMessageBuilderV2().
		WithVChannel(vchannel).
		WithHeader(&message.BeginTxnMessageHeader{}).
		WithBody(&message.BeginTxnMessageBody{}).
		MustBuildMutable()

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
		MustBuildMutable()
	if partialUpdateCAS {
		if err := message.MarkPartialUpdateCASCommit(commitTxn); err != nil {
			return nil, err
		}
	}

	return g.producer.produceInternal(ctx, commitTxn.WithTxnContext(*txn))
}

// Cancel cancel the produce task.
func (g *ProduceGuard) Cancel() {
	if g.r != nil {
		// return the quota of reservation to the limiter as much as possible.
		g.r.Cancel()
	}
}

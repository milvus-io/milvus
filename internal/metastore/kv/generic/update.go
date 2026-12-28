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

package generic

import (
	"context"
	"time"

	"github.com/cenkalti/backoff/v4"

	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/kv/txn"
	"github.com/milvus-io/milvus/internal/util/ddlrequest"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
)

// Update applies UpdateActions as a single write: atomically when the op
// count fits the store's txn op limit, else via the caller-ordered chunked
// fallback (txn.Commit). Every entry is a value of a registered model type
// or a Subtree (model.go); any other entry, or a Type the entry does not
// support, is a caller programming error, rejected with a ServiceInternal
// error and no write.
//
// An action's Condition guards its own record (model.go applyCondition).
// An Update with a condition commits in one txn, and an unmet condition
// fails it with an error matching predicates.ErrNotMet.
func (kc *Catalog) Update(ctx context.Context, actions ...metastore.UpdateAction) error {
	return kc.update(ctx, false, actions)
}

// UpdateAtomic is Update without the chunked fallback: it commits actions in
// one txn, or fails without writing when they do not fit.
func (kc *Catalog) UpdateAtomic(ctx context.Context, actions ...metastore.UpdateAction) error {
	return kc.update(ctx, true, actions)
}

func (kc *Catalog) update(ctx context.Context, atomic bool, actions []metastore.UpdateAction) error {
	_, revisioned := kc.MetaKv.(revisionLoader)
	b := txn.New()
	for _, action := range actions {
		if err := applyAction(b, action, revisioned); err != nil {
			return err
		}
	}
	store := kc.txnKV()
	if w := ddlrequest.PendingWrite(ctx); w != nil {
		b.Save(w.Key, w.Value)
		b.Require(w.Guard)
		return w.Confirm(ctx, kc.MetaKv, txn.CommitWithoutFallback(ctx, store, b))
	}
	if atomic {
		return txn.CommitWithoutFallback(ctx, store, b)
	}
	return txn.Commit(ctx, store, b)
}

// txnKV returns the TxnKV the catalog commits through: MetaKv, or with
// WithRetry a wrapper that retries every unconditional txn, keeping the
// mixed delete capability when MetaKv has it.
func (kc *Catalog) txnKV() kv.TxnKV {
	if !kc.retry {
		return kc.MetaKv
	}
	r := retryingTxnKV{TxnKV: kc.MetaKv}
	if mixed, ok := kc.MetaKv.(txn.KeysAndPrefixesRemover); ok {
		return retryingMixedTxnKV{retryingTxnKV: r, mixed: mixed}
	}
	return r
}

// retryingTxnKV retries a txn without predicates, as
// kv.ReliableWriteMetaKv does, and runs a txn with predicates once. It
// covers every write txn.Commit issues: the chunked fallback saves with
// MultiSave.
type retryingTxnKV struct {
	kv.TxnKV
}

func (r retryingTxnKV) MultiSave(ctx context.Context, kvs map[string]string) error {
	return retryUnconditional(ctx, nil, func() error {
		return r.TxnKV.MultiSave(ctx, kvs)
	})
}

func (r retryingTxnKV) MultiSaveAndRemove(ctx context.Context, saves map[string]string, removals []string, preds ...predicates.Predicate) error {
	return retryUnconditional(ctx, preds, func() error {
		return r.TxnKV.MultiSaveAndRemove(ctx, saves, removals, preds...)
	})
}

func (r retryingTxnKV) MultiSaveAndRemoveWithPrefix(ctx context.Context, saves map[string]string, removals []string, preds ...predicates.Predicate) error {
	return retryUnconditional(ctx, preds, func() error {
		return r.TxnKV.MultiSaveAndRemoveWithPrefix(ctx, saves, removals, preds...)
	})
}

// retryingMixedTxnKV is retryingTxnKV over a backend that mixes exact and
// prefix deletes in one txn.
type retryingMixedTxnKV struct {
	retryingTxnKV
	mixed txn.KeysAndPrefixesRemover
}

func (r retryingMixedTxnKV) MultiSaveAndRemoveKeysAndPrefixes(ctx context.Context, saves map[string]string, removals []string,
	prefixRemovals []string, preds ...predicates.Predicate,
) error {
	return retryUnconditional(ctx, preds, func() error {
		return r.mixed.MultiSaveAndRemoveKeysAndPrefixes(ctx, saves, removals, prefixRemovals, preds...)
	})
}

// retryUnconditional runs write once when preds guard it. Otherwise it
// retries write with backoff (10ms to 1s, no limit) until it succeeds or
// ctx is done: re-running the same unconditional write converges whether
// or not a failed attempt landed, including a TiKV undetermined result.
// A write whose ctx is already done is not attempted, so no chunk of the
// fallback starts after a cancellation.
func retryUnconditional(ctx context.Context, preds []predicates.Predicate, write func() error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(preds) > 0 {
		return write()
	}
	policy := backoff.NewExponentialBackOff()
	policy.InitialInterval = 10 * time.Millisecond
	policy.MaxInterval = time.Second
	policy.MaxElapsedTime = 0
	policy.Reset()
	for {
		err := write()
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		next := policy.NextBackOff()
		mlog.Warn(ctx, "catalog: write failed, retry", mlog.Duration("nextRetryInterval", next), mlog.Err(err))
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(next):
		}
	}
}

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

package txn

import (
	"context"
	"strings"

	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Commit applies every op recorded in b against txn.
//
// The atomic-vs-fallback threshold is the store's own per-transaction op limit
// (txn.MaxTxnOps): etcd reports a small cap, TiKV a large one, so the same
// composite write commits atomically on TiKV where it would have to chunk on
// etcd. Commit is storage-agnostic - it never hard-codes a backend limit.
//
// When the whole op set (every Save/Remove/RemovePrefix/CommitSave/
// CommitRemove call) fits within that limit, it is applied atomically, in a
// single txn.
//
// Otherwise Commit falls back to a caller-ordered, chunked flush: every
// non-commit op is flushed first, in the order it was recorded. Consecutive
// ops of the same kind are coalesced into a run and chunked into contiguous
// slices of up to limit entries in recorded index order, so BOTH cross-kind
// ordering (a Remove that must be visible before a later Save of the same
// key) AND within-kind ordering across batches (an earlier put group must
// persist before a later one, e.g. compactTo before compactFrom) are
// preserved. Finally, the commit ops (CommitSave/CommitRemove) are applied
// together as the last txn; this final txn is the sole visibility
// marker for the whole composite write; if the caller (or process) fails
// partway through the flush, the non-commit ops sit inert until the commit
// txn lands, since nothing but the commit txn is atomic.
func Commit(ctx context.Context, txn kv.TxnKV, b *Builder) error {
	total := len(b.ops)
	if total == 0 {
		return nil
	}
	if b.guarded() {
		return CommitWithoutFallback(ctx, txn, b)
	}
	limit := txn.MaxTxnOps()
	if limit <= 0 {
		return merr.WrapErrParameterInvalidMsg("composite txn limit must be positive")
	}
	if total <= limit {
		return commitAtomic(ctx, txn, b)
	}
	return commitFallback(ctx, txn, limit, b)
}

// CommitWithoutFallback applies b in one txn, or returns an error
// without writing anything when the backend's op limit cannot hold the whole
// bundle. Use it for a composite metadata change whose records must never
// become visible independently - the ordered chunked fallback that Commit
// uses would expose the earlier records on a mid-flush crash.
func CommitWithoutFallback(ctx context.Context, txn kv.TxnKV, b *Builder) error {
	if len(b.ops) == 0 {
		return nil
	}
	limit := txn.MaxTxnOps()
	if limit <= 0 {
		return merr.WrapErrParameterInvalidMsg("composite txn limit must be positive")
	}
	if len(b.ops) > limit {
		return merr.WrapErrServiceInternalMsg(
			"atomic composite update needs %d ops but the transaction limit is %d", len(b.ops), limit)
	}
	return commitAtomic(ctx, txn, b)
}

// KeysAndPrefixesRemover is an optional TxnKV capability: puts, exact
// deletes and prefix deletes in one txn guarded by preds. Without it an
// atomic commit cannot mix exact and prefix deletes, since
// MultiSaveAndRemoveWithPrefix treats every removal as a prefix.
type KeysAndPrefixesRemover interface {
	MultiSaveAndRemoveKeysAndPrefixes(ctx context.Context, saves map[string]string, removals []string,
		prefixRemovals []string, preds ...predicates.Predicate) error
}

// commitAtomic folds every op into one txn. Note: puts and
// exact removals are collected into a map/slice, so a Save and a Remove of the
// SAME key within one Update do NOT preserve their recorded order here (unlike
// the ordered fallback). No caller stages a same-key save+remove in one Update
// today (replica save/release sets are disjoint; segment/child/tombstone key
// spaces don't overlap), so this is unreachable; revisit if that changes.
func commitAtomic(ctx context.Context, txn kv.TxnKV, b *Builder) error {
	saves := make(map[string]string)
	var removals, prefixRemovals []string
	for _, o := range b.ops {
		switch o.kind {
		case opPut:
			saves[o.key] = o.value
		case opDel:
			removals = append(removals, o.key)
		case opDelPrefix:
			prefixRemovals = append(prefixRemovals, o.key)
		}
	}
	preds := b.require
	// etcd caps the compares of a txn by the same limit as its ops
	if limit := txn.MaxTxnOps(); len(preds) > limit {
		return merr.WrapErrServiceInternalMsg(
			"atomic composite update needs %d predicates but the transaction limit is %d", len(preds), limit)
	}
	switch {
	case len(prefixRemovals) == 0:
		return txn.MultiSaveAndRemove(ctx, saves, removals, preds...)
	case len(removals) == 0:
		return txn.MultiSaveAndRemoveWithPrefix(ctx, saves, prefixRemovals, preds...)
	}
	mixed, ok := txn.(KeysAndPrefixesRemover)
	if !ok {
		return merr.Wrap(merr.ErrServiceUnimplemented,
			"meta kv backend cannot mix exact and prefix deletes in one transaction")
	}
	return mixed.MultiSaveAndRemoveKeysAndPrefixes(ctx, saves, removals, prefixRemovals, preds...)
}

// commitFallback flushes non-commit ops in recorded order, chunked by limit,
// then applies the commit ops as the final txn.
func commitFallback(ctx context.Context, txn kv.TxnKV, limit int, b *Builder) error {
	nonCommit := make([]op, 0, len(b.ops))
	commitSaves := make(map[string]string)
	var commitRemovals []string
	for _, o := range b.ops {
		if !o.commit {
			nonCommit = append(nonCommit, o)
			continue
		}
		switch o.kind {
		case opPut:
			commitSaves[o.key] = o.value
		case opDel:
			commitRemovals = append(commitRemovals, o.key)
		}
	}

	if len(commitSaves)+len(commitRemovals) > limit {
		return merr.WrapErrParameterInvalidMsg("composite commit set exceeds txn limit")
	}

	mlog.Warn(ctx, "composite txn exceeds atomic limit, falling back to chunked commit",
		mlog.Int("total", len(b.ops)), mlog.Int("limit", limit))

	if err := flushNonCommitOps(ctx, txn, limit, nonCommit); err != nil {
		return err
	}

	// Nothing to commit: no commit-marked ops (the DataCoord over-limit case,
	// which never attaches any). Issuing the final txn here would just
	// be an empty MultiSaveAndRemove round trip against etcd, so skip it.
	if len(commitSaves)+len(commitRemovals) == 0 {
		return nil
	}

	return txn.MultiSaveAndRemove(ctx, commitSaves, commitRemovals)
}

// guarded reports whether the write carries predicates, which only an
// atomic commit can honor.
func (b *Builder) guarded() bool {
	return len(b.require) > 0
}

// flushNonCommitOps applies non-commit ops in recorded order. It groups
// consecutive ops of the same kind into a run and flushes each run in
// contiguous index-ordered chunks, so a change of kind always starts a new
// flush (relative order across kinds intact) AND, within a run, an earlier
// chunk is always persisted before a later one (relative order within a kind
// intact - a plain map + randomized iteration would break this).
func flushNonCommitOps(ctx context.Context, txn kv.TxnKV, limit int, ops []op) error {
	for i := 0; i < len(ops); {
		kind := ops[i].kind
		j := i + 1
		for j < len(ops) && ops[j].kind == kind {
			j++
		}
		if err := flushRun(ctx, txn, limit, kind, ops[i:j]); err != nil {
			return err
		}
		i = j
	}
	return nil
}

func isTxnMessageTooLarge(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "request is too large") ||
		strings.Contains(msg, "trying to send message larger than max")
}

func flushChunk(ctx context.Context, txn kv.TxnKV, kind opKind, chunk []op) error {
	if len(chunk) == 0 {
		return nil
	}
	var err error
	switch kind {
	case opPut:
		kvs := make(map[string]string, len(chunk))
		for _, o := range chunk {
			kvs[o.key] = o.value
		}
		err = txn.MultiSave(ctx, kvs)
	case opDel:
		keys := make([]string, 0, len(chunk))
		for _, o := range chunk {
			keys = append(keys, o.key)
		}
		err = txn.MultiSaveAndRemove(ctx, nil, keys)
	case opDelPrefix:
		prefixes := make([]string, 0, len(chunk))
		for _, o := range chunk {
			prefixes = append(prefixes, o.key)
		}
		err = txn.MultiSaveAndRemoveWithPrefix(ctx, nil, prefixes)
	}
	if err != nil && len(chunk) > 1 && isTxnMessageTooLarge(err) {
		mid := len(chunk) / 2
		if leftErr := flushChunk(ctx, txn, kind, chunk[:mid]); leftErr != nil {
			return leftErr
		}
		return flushChunk(ctx, txn, kind, chunk[mid:])
	}
	return err
}

// flushRun flushes a single run of same-kind ops in contiguous chunks of up
// to limit entries, in the run's recorded (index) order. Chunking the slice
// directly - rather than routing through a map-based helper - is what
// preserves within-run cross-batch ordering: chunk k always lands before
// chunk k+1. If a non-atomic chunk exceeds the backend's gRPC/request byte
// ceiling (e.g. >2 MiB in etcd), flushChunk adaptively halves it in order.
func flushRun(ctx context.Context, txn kv.TxnKV, limit int, kind opKind, run []op) error {
	for i := 0; i < len(run); i += limit {
		end := i + limit
		if end > len(run) {
			end = len(run)
		}
		if err := flushChunk(ctx, txn, kind, run[i:end]); err != nil {
			return err
		}
	}
	return nil
}

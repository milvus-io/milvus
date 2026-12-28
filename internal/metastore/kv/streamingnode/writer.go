package streamingnode

import (
	"context"
	"strconv"
	"sync/atomic"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func recoveryWriterKey(channel string) string {
	return buildWALPrefix(channel) + "recovery-writer-term"
}

// ClaimRecoveryWriter returns a handle for one grant. The key outlives the
// writer, so a delayed claim can never acquire an older term.
func (c *catalog) ClaimRecoveryWriter(ctx context.Context, channel string, term int64) (metastore.StreamingNodeCataLog, error) {
	key := recoveryWriterKey(channel)
	value := strconv.FormatInt(term, 10)
	current, err := c.metaKV.Load(ctx, key)
	guard := predicates.KeyNotExist(key)
	if err == nil {
		old, err := strconv.ParseInt(current, 10, 64)
		if err != nil {
			return nil, merr.WrapErrDataIntegrityMsg("invalid recovery writer term for %s", channel)
		}
		if old > term {
			return nil, metastore.ErrRecoveryWriterFenced
		}
		guard = predicates.ValueEqual(key, current)
	} else if !errors.Is(err, merr.ErrIoKeyNotFound) {
		return nil, err
	}
	if current != value {
		if err := c.metaKV.MultiSaveAndRemove(ctx, map[string]string{key: value}, nil, guard); err != nil {
			// Re-read on the next claim, including when a successful CAS lost its reply.
			return nil, err
		}
	}
	return &catalog{metaKV: c.metaKV, writer: &recoveryWriter{channel: channel, key: key, value: value}}, nil
}

type recoveryWriter struct {
	channel, key, value string
	fenced              atomic.Bool
}

// writable binds every physical transaction, including split snapshot batches,
// to this handle. A rejected secondary predicate does not revoke the writer.
func (c *catalog) writable(channel string) (*recoverySnapshotKV, error) {
	w := c.writer
	if w == nil || w.channel != channel || w.fenced.Load() {
		return nil, metastore.ErrRecoveryWriterFenced
	}
	return &recoverySnapshotKV{MetaKv: c.metaKV, writer: w}, nil
}

type recoverySnapshotKV struct {
	kv.MetaKv
	writer *recoveryWriter
	guards []predicates.Predicate
}

func (k *recoverySnapshotKV) MultiSave(ctx context.Context, saves map[string]string) error {
	return k.MultiSaveAndRemove(ctx, saves, nil)
}

func (k *recoverySnapshotKV) MultiSaveAndRemove(ctx context.Context, saves map[string]string, removals []string, preds ...predicates.Predicate) error {
	return k.commit(ctx, saves, removals, preds, k.MetaKv.MultiSaveAndRemove)
}

func (k *recoverySnapshotKV) MultiSaveAndRemoveWithPrefix(ctx context.Context, saves map[string]string, removals []string, preds ...predicates.Predicate) error {
	return k.commit(ctx, saves, removals, preds, k.MetaKv.MultiSaveAndRemoveWithPrefix)
}

func (k *recoverySnapshotKV) commit(ctx context.Context, saves map[string]string, removals []string, preds []predicates.Predicate, write func(context.Context, map[string]string, []string, ...predicates.Predicate) error) error {
	w := k.writer
	if w.fenced.Load() {
		return metastore.ErrRecoveryWriterFenced
	}
	guards := append(preds, k.guards...)
	onlyTerm := len(guards) == 0
	err := write(ctx, saves, removals, append(guards, predicates.ValueEqual(w.key, w.value))...)
	if !errors.Is(err, predicates.ErrNotMet) {
		return err
	}
	if !onlyTerm {
		current, readErr := k.Load(ctx, w.key)
		if readErr != nil && !errors.Is(readErr, merr.ErrIoKeyNotFound) {
			return readErr
		}
		if current == w.value {
			return err
		}
	}
	w.fenced.Store(true)
	return metastore.ErrRecoveryWriterFenced
}

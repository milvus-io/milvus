package ddlrequest

import (
	"context"
	"encoding/json"
	"path"
	"slices"
	"time"

	"github.com/cockroachdb/errors"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/requestutil"
)

const (
	receiptPrefix = "ddl-receipts/v1/"
	// Leave room for base64 and conditional GC in the same etcd transaction.
	partSize = 256 << 10
)

// Ordinary broadcasts have no second record. A receipt covers a no-op,
// a result computed after ACK, or metadata mutated outside the broadcast.
// A reservation is replaced by the final receipt or superseded by a durable
// broadcast. Never treat a reservation as proof that a job was created.
type receipt struct {
	Digest        string
	Written       int64
	Complete      bool
	Result        []byte
	Parts         []string `json:",omitempty"`
	SnapshotID    int64
	PinID         int64
	TransportOnly bool `json:",omitempty"`
}

func (op *Operation) Load(ctx context.Context, store kv.MetaKv) (proto.Message, error) {
	// Most admitted writes have no receipt. Has is a point lookup on both
	// backends and avoids logging a failed TiKV Load for every new request.
	key := receiptPrefix + op.Key
	exists, err := store.Has(ctx, key)
	if err != nil || !exists {
		return nil, err
	}
	value, err := store.Load(ctx, key)
	if errors.Is(err, merr.ErrIoKeyNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, merr.Wrap(err, "read DDL receipt")
	}
	var r receipt
	if err := json.Unmarshal([]byte(value), &r); err != nil {
		return nil, merr.Wrap(err, "decode DDL receipt")
	}
	if r.Digest != op.Digest {
		return nil, Conflict()
	}
	if r.Written <= 0 {
		return nil, merr.WrapErrDataIntegrityMsg("missing DDL receipt timestamp")
	}
	op.previous = value
	op.SnapshotID, op.PinID = r.SnapshotID, r.PinID
	if !r.Complete {
		if r.PinID <= 0 || r.SnapshotID <= 0 {
			return nil, merr.WrapErrDataIntegrityMsg("invalid DDL pin reservation")
		}
		return nil, nil
	}
	for _, part := range r.Parts {
		raw, err := store.Load(ctx, receiptPrefix+part)
		if err != nil {
			return nil, merr.Wrap(err, "load DDL result part")
		}
		var chunk receipt
		if hash(op.Key, raw) != part || json.Unmarshal([]byte(raw), &chunk) != nil || len(chunk.Result) == 0 {
			return nil, merr.WrapErrDataIntegrityMsg("invalid DDL result part")
		}
		r.Result = append(r.Result, chunk.Result...)
	}
	reply := NewResponse(op.Method, nil)
	if err := proto.Unmarshal(r.Result, reply); err != nil {
		return nil, merr.Wrap(err, "decode DDL result")
	}
	if _, ok := requestutil.GetStatusFromResponse(reply); !ok {
		return nil, merr.WrapErrDataIntegrityMsg("missing DDL receipt status")
	}
	return reply, nil
}

type writeKey struct{}

// Write is attached only to the concrete catalog call changing a pin or
// creating an export job. Other metadata writes in this RPC are independent.
type Write struct {
	Key, Value string
	Guard      predicates.Predicate
	op         *Operation
	receipt    receipt
}

func (op *Operation) write(r receipt) (*Write, error) {
	r.Digest = op.Digest
	r.Written = time.Now().UnixMilli()
	encoded, err := json.Marshal(r)
	if err != nil {
		return nil, merr.Wrap(err, "encode DDL receipt")
	}
	key := receiptPrefix + op.Key
	guard := predicates.KeyNotExist(key)
	if op.previous != "" {
		guard = predicates.ValueEqual(key, op.previous)
	}
	return &Write{Key: key, Value: string(encoded), Guard: guard, op: op, receipt: r}, nil
}

func (op *Operation) Save(ctx context.Context, store kv.MetaKv, reply proto.Message) error {
	data, err := proto.Marshal(reply)
	if err != nil {
		return merr.Wrap(err, "encode DDL result")
	}
	r := receipt{Complete: true, Result: data, SnapshotID: op.SnapshotID, PinID: op.PinID}
	// An internally keyed rejection must survive a lost reply, but no new
	// submission can reuse it. Missing or ambiguous hints keep full retention.
	if keys := metadata.ValueFromIncomingContext(ctx, transportHeader); len(keys) == 1 && keys[0] == op.Key && !op.Registered {
		if st, ok := requestutil.GetStatusFromResponse(reply); ok && !merr.Ok(st) {
			r.TransportOnly = merr.GetErrorType(merr.Error(st)) == merr.InputError
		}
	}
	if len(data) > partSize {
		// Flush can return hundreds of thousands of segment IDs. Stage
		// immutable pieces, then publish their references with one CAS.
		// A crash or a losing writer leaves only GC-able unreferenced parts.
		r.Result = nil
		started := time.Now()
		for part := range slices.Chunk(data, partSize) {
			raw, err := json.Marshal(receipt{Written: started.Add(Window).UnixMilli(), Result: part})
			if err != nil {
				return merr.Wrap(err, "encode DDL result part")
			}
			name := hash(op.Key, string(raw))
			// The etcd transaction path preserves the driver cause needed
			// to distinguish size limits from a timed-out write.
			if err := store.MultiSave(ctx, map[string]string{receiptPrefix + name: string(raw)}); err != nil {
				// A backend may return an unwrapped, indeterminate commit.
				// As for the manifest CAS, recover unless definitely rejected.
				op.Uncertain = ctx.Err() == nil && !rejectedWrite(err)
				return merr.Wrap(err, "stage DDL result")
			}
			r.Parts = append(r.Parts, name)
		}
		if time.Since(started) >= Window {
			return Expired()
		}
	}
	w, err := op.write(r)
	if err != nil {
		return err
	}
	err = store.MultiSaveAndRemove(ctx, map[string]string{w.Key: w.Value}, nil, w.Guard)
	return w.Confirm(ctx, store, err)
}

// WithPin commits the public Pin result or an export reservation in
// the very transaction that adds the pin to the snapshot.
func WithPin(ctx context.Context, snapshotID, pinID int64) (context.Context, error) {
	op := Current(ctx)
	if op == nil {
		return ctx, nil
	}
	r := receipt{SnapshotID: snapshotID, PinID: pinID}
	switch op.Method {
	case datapb.DataCoord_PinSnapshotData_FullMethodName:
		return op.withWrite(ctx, r, &datapb.PinSnapshotDataResponse{Status: merr.Success(), PinId: pinID})
	case datapb.DataCoord_ExportSnapshot_FullMethodName:
		return op.withWrite(ctx, r, nil)
	}
	return ctx, nil
}

func WithResult(ctx context.Context, reply proto.Message) (context.Context, error) {
	op := Current(ctx)
	if op == nil {
		return ctx, nil
	}
	return op.withWrite(ctx, receipt{SnapshotID: op.SnapshotID, PinID: op.PinID}, reply)
}

func (op *Operation) withWrite(ctx context.Context, r receipt, reply proto.Message) (context.Context, error) {
	if reply != nil {
		data, err := proto.Marshal(reply)
		if err != nil {
			return ctx, merr.Wrap(err, "encode DDL result")
		}
		r.Result, r.Complete = data, true
	}
	w, err := op.write(r)
	if err != nil {
		return ctx, err
	}
	return context.WithValue(ctx, writeKey{}, w), nil
}

func PendingWrite(ctx context.Context) *Write {
	// Catalog.Update also serves background compaction with an unset
	// context. Such a caller cannot own a DDL receipt.
	if ctx == nil {
		return nil
	}
	w, _ := ctx.Value(writeKey{}).(*Write)
	return w
}

func rejectedWrite(err error) bool {
	return errors.Is(err, rpctypes.ErrRequestTooLarge) || errors.Is(err, rpctypes.ErrTooManyOps)
}

// A timeout may follow a successful commit. Read the fenced value before
// publishing in-memory metadata or cleaning up a possibly owned reservation.
func (w *Write) Confirm(ctx context.Context, store kv.MetaKv, err error) error {
	if err != nil {
		if rejectedWrite(err) {
			return err
		}
		check, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		value, loadErr := store.Load(check, w.Key)
		if errors.Is(err, predicates.ErrNotMet) {
			// This transaction lost. A delayed attempt can still have won
			// the receipt since Load. Re-enter lookup in that case, without
			// publishing the losing pin or cleaning up the winner's pin.
			// A snapshot-only predicate failure remains a regular error.
			w.op.Uncertain = value != w.op.previous || (loadErr != nil && !errors.Is(loadErr, merr.ErrIoKeyNotFound))
			return err
		}
		if loadErr != nil || value != w.Value {
			w.op.Uncertain = true
			return err
		}
	}
	w.op.previous = w.Value
	w.op.Saved = w.receipt.Complete
	w.op.PinID = w.receipt.PinID
	w.op.SnapshotID = w.receipt.SnapshotID
	return nil
}

// Collect removes expired records conditionally. A concurrent transition
// from pin reservation to job receipt must win over an older GC scan.
func Collect(ctx context.Context, store kv.MetaKv) error {
	now := time.Now()
	cutoff := now.Add(-Retention).UnixMilli()
	transportCutoff := now.Add(-Window - clockSkew).UnixMilli()
	// Bound both predicate count and encoded values (notably Flush results)
	// per transaction. A changed predicate defers just that batch to the
	// next sweep, without deleting the new value.
	const maxEntries, maxBytes = 32, 512 << 10
	var keys []string
	var guards []predicates.Predicate
	size := 0
	remove := func() error {
		if len(keys) == 0 {
			return nil
		}
		err := store.MultiSaveAndRemove(ctx, nil, keys, guards...)
		keys, guards, size = nil, nil, 0
		if errors.Is(err, predicates.ErrNotMet) {
			return nil
		}
		return err
	}
	var invalid error
	err := store.WalkWithPrefix(ctx, receiptPrefix, maxEntries, func(key, value []byte) error {
		// Do not decode a potentially large base64 reply on every sweep.
		var age struct {
			Written       int64
			TransportOnly bool
		}
		if err := json.Unmarshal(value, &age); err != nil || age.Written <= 0 {
			invalid = merr.WrapErrDataIntegrityMsg("invalid DDL receipt timestamp")
			return nil
		}
		if age.Written >= cutoff && (!age.TransportOnly || age.Written >= transportCutoff) {
			return nil
		}
		if len(keys) == maxEntries || size+len(value) > maxBytes {
			if err := remove(); err != nil {
				return err
			}
		}
		k := receiptPrefix + path.Base(string(key))
		keys = append(keys, k)
		guards = append(guards, predicates.ValueEqual(k, string(value)))
		size += len(value)
		return nil
	})
	if err != nil {
		return err
	}
	if err := remove(); err != nil {
		return err
	}
	return invalid
}

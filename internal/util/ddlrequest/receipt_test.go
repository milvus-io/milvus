package ddlrequest

import (
	"context"
	"encoding/json"
	"net/url"
	"strconv"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	tikverr "github.com/tikv/client-go/v2/error"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"go.etcd.io/etcd/server/v3/embed"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"

	etcdkv "github.com/milvus-io/milvus/internal/kv/etcd"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func newReceiptStore(t *testing.T) kv.MetaKv {
	t.Helper()
	cfg := embed.NewConfig()
	cfg.Dir = t.TempDir()
	cfg.LogLevel = "error"
	cfg.ListenClientUrls = []url.URL{{Scheme: "http", Host: "127.0.0.1:0"}}
	cfg.ListenPeerUrls = cfg.ListenClientUrls
	cfg.AdvertiseClientUrls = cfg.ListenClientUrls
	cfg.AdvertisePeerUrls = cfg.ListenPeerUrls
	cfg.InitialCluster = cfg.InitialClusterFromName(cfg.Name)
	store, err := etcdkv.NewEmbededEtcdKV(cfg, "/meta")
	require.NoError(t, err)
	t.Cleanup(store.Close)
	return store
}

func TestDDLReceipts(t *testing.T) {
	store := newReceiptStore(t)
	ctx := t.Context()
	fresh := func(method string) *Operation {
		return &Operation{Identity: Identity{Key: hash(method), Digest: hash("payload")}, Method: method}
	}
	pin := fresh(datapb.DataCoord_PinSnapshotData_FullMethodName)
	reply, err := pin.Load(ctx, store)
	require.NoError(t, err)
	require.Nil(t, reply)
	plain, err := WithPin(ctx, 123, 456)
	require.NoError(t, err)
	require.Nil(t, PendingWrite(plain))
	plain, err = WithResult(ctx, merr.Success())
	require.NoError(t, err)
	require.Nil(t, PendingWrite(plain))
	unrelated, err := WithPin(Attach(ctx, fresh(datapb.DataCoord_DropSnapshot_FullMethodName)), 123, 456)
	require.NoError(t, err)
	require.Nil(t, PendingWrite(unrelated))

	// A real transaction commits the result with the pin. Lose the reply
	// and cancel the RPC before checking which side won.
	pc, err := WithPin(Attach(ctx, pin), 123, 456)
	require.NoError(t, err)
	w := PendingWrite(pc)
	require.NotNil(t, w)
	require.NoError(t, store.MultiSaveAndRemove(ctx, map[string]string{w.Key: w.Value, "snapshot": "pin=456"}, nil, w.Guard))
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	require.NoError(t, w.Confirm(canceled, store, context.DeadlineExceeded))
	require.True(t, pin.Saved)
	require.False(t, pin.Uncertain)
	replay, err := fresh(pin.Method).Load(ctx, store)
	require.NoError(t, err)
	require.True(t, proto.Equal(&datapb.PinSnapshotDataResponse{Status: merr.Success(), PinId: 456}, replay))
	different := fresh(pin.Method)
	different.Digest = hash("another")
	_, err = different.Load(ctx, store)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	loser := fresh(pin.Method)
	err = loser.Save(ctx, store, &datapb.PinSnapshotDataResponse{Status: merr.Success(), PinId: 457})
	require.True(t, errors.Is(err, predicates.ErrNotMet))
	require.True(t, loser.Uncertain, "reload the receipt that won after the lookup")
	winner, err := fresh(pin.Method).Load(ctx, store)
	require.NoError(t, err)
	require.True(t, proto.Equal(replay, winner))

	// A snapshot row may also change without any competing receipt.
	for _, rejection := range []error{rpctypes.ErrRequestTooLarge, rpctypes.ErrTooManyOps, predicates.ErrNotMet} {
		attempt := fresh(pin.Method)
		attempt.Key = hash("unclaimed")
		claim, err := WithPin(Attach(ctx, attempt), 123, 456)
		require.NoError(t, err)
		require.Error(t, PendingWrite(claim).Confirm(ctx, store, merr.WrapErrIoFailedErr(rejection, "rejected")))
		require.False(t, attempt.Uncertain)
		require.Zero(t, attempt.PinID)
	}
	lost := fresh(pin.Method)
	claim, err := WithPin(Attach(ctx, lost), 123, 857)
	require.NoError(t, err)
	require.Error(t, PendingWrite(claim).Confirm(ctx, store, context.DeadlineExceeded))
	require.True(t, lost.Uncertain)
	require.Zero(t, lost.PinID)

	export := fresh(datapb.DataCoord_ExportSnapshot_FullMethodName)
	start, err := WithPin(Attach(ctx, export), 123, 789)
	require.NoError(t, err)
	reserved := PendingWrite(start)
	require.NoError(t, reserved.Confirm(ctx, store, store.MultiSaveAndRemove(ctx, map[string]string{reserved.Key: reserved.Value}, nil, reserved.Guard)))
	require.False(t, export.Saved)
	retry := fresh(export.Method)
	original, err := retry.Load(ctx, store)
	require.NoError(t, err)
	require.Nil(t, original)
	require.EqualValues(t, 123, retry.SnapshotID)
	require.EqualValues(t, 789, retry.PinID)
	job := &datapb.ExportSnapshotResponse{Status: merr.Success(), JobId: 321}
	staged, err := WithResult(Attach(ctx, export), job)
	require.NoError(t, err)
	require.Error(t, PendingWrite(staged).Confirm(ctx, store, predicates.ErrNotMet))
	require.False(t, export.Uncertain, "pin remains ours after a rejected job write")
	require.NoError(t, retry.Save(ctx, store, job))
	competing, err := WithResult(Attach(ctx, export), &datapb.ExportSnapshotResponse{Status: merr.Success(), JobId: 322})
	require.NoError(t, err)
	require.Error(t, PendingWrite(competing).Confirm(ctx, store, predicates.ErrNotMet))
	require.True(t, export.Uncertain, "another job now owns the reservation")
	require.True(t, retry.Saved)
	err = store.MultiSaveAndRemove(ctx, nil, []string{reserved.Key}, predicates.ValueEqual(reserved.Key, reserved.Value))
	require.True(t, errors.Is(err, predicates.ErrNotMet))
	original, err = fresh(export.Method).Load(ctx, store)
	require.NoError(t, err)
	require.True(t, proto.Equal(job, original))

	// A status-only result can have an empty protobuf encoding.
	drop := fresh(datapb.DataCoord_DropSnapshot_FullMethodName)
	require.NoError(t, drop.Save(ctx, store, merr.Success()))
	original, err = fresh(drop.Method).Load(ctx, store)
	require.NoError(t, err)
	require.True(t, proto.Equal(merr.Success(), original))
	failed := fresh(datapb.DataCoord_CreateSnapshot_FullMethodName)
	failure := merr.Status(merr.WrapErrParameterInvalidMsg("already exists"))
	require.NoError(t, failed.Save(ctx, store, failure))
	original, err = fresh(failed.Method).Load(ctx, store)
	require.NoError(t, err)
	require.True(t, proto.Equal(failure, original))

	// Corruption cannot turn a missing result into success or permit a
	// second job. Expired entries alone are removable by the collector.
	key := receiptPrefix + drop.Key
	require.NoError(t, store.Save(ctx, key, "{"))
	_, err = drop.Load(ctx, store)
	require.Error(t, err)
	require.Error(t, Collect(ctx, store))
	for _, invalid := range []receipt{
		{Digest: drop.Digest},
		{Digest: drop.Digest, Written: time.Now().UnixMilli()},
		{Digest: drop.Digest, Written: time.Now().UnixMilli(), Complete: true, Result: []byte{0xff}},
	} {
		value, err := json.Marshal(invalid)
		require.NoError(t, err)
		require.NoError(t, store.Save(ctx, key, string(value)))
		_, err = drop.Load(ctx, store)
		require.Error(t, err)
	}
	old, err := json.Marshal(receipt{Digest: drop.Digest, Written: time.Now().Add(-2 * Retention).UnixMilli(), Complete: true})
	require.NoError(t, err)
	require.NoError(t, store.Save(ctx, key, string(old)))
	require.NoError(t, Collect(ctx, store))
	_, err = store.Load(ctx, key)
	require.ErrorIs(t, err, merr.ErrIoKeyNotFound)
	original, err = fresh(export.Method).Load(ctx, store)
	require.NoError(t, err)
	require.True(t, proto.Equal(job, original))
	_, err = drop.Load(canceled, store)
	require.Error(t, err)
}

func TestDDLTransactionRejection(t *testing.T) {
	store := newReceiptStore(t)
	ctx := t.Context()
	op := &Operation{Identity: Identity{Key: hash("large"), Digest: hash("input")}, Method: datapb.DataCoord_PinSnapshotData_FullMethodName}
	claim, err := WithPin(Attach(ctx, op), 1, 2)
	require.NoError(t, err)
	w := PendingWrite(claim)
	// Exceed the embedded server's default transaction operation limit.
	saves := map[string]string{w.Key: w.Value}
	for i := range 256 {
		saves[strconv.Itoa(i)] = "value"
	}
	err = store.MultiSaveAndRemove(ctx, saves, nil, w.Guard)
	require.ErrorIs(t, err, merr.ErrIoFailed)
	require.ErrorIs(t, w.Confirm(ctx, store, err), rpctypes.ErrTooManyOps)
	require.False(t, op.Uncertain)
	require.False(t, op.Saved)
}

func TestDDLRejectionRetention(t *testing.T) {
	store := newReceiptStore(t)
	const method = datapb.DataCoord_DropSnapshot_FullMethodName
	ctx := t.Context()
	rejection := merr.Status(merr.WrapErrParameterInvalidMsg("invalid snapshot"))
	for _, tc := range []struct {
		key    string
		reject bool
		short  bool
	}{
		{"", true, true},
		{"caller", true, false},
		{"", false, false},
	} {
		call := ctx
		if tc.key != "" {
			call = metadata.NewIncomingContext(ctx, metadata.Pairs(util.HeaderIdempotencyKey, tc.key))
		}
		out, err := Outgoing(Ingress(call, "DropSnapshot", nil), method, nil, true)
		require.NoError(t, err)
		md, _ := metadata.FromOutgoingContext(out)
		in := metadata.NewIncomingContext(ctx, md)
		id, _, err := Incoming(in)
		require.NoError(t, err)
		require.True(t, id.Valid())
		reply := merr.Success()
		if tc.reject {
			reply = rejection
		}
		op := &Operation{Identity: id, Method: method}
		require.NoError(t, op.Save(in, store, reply))
		replayed, err := (&Operation{Identity: id, Method: method}).Load(ctx, store)
		require.NoError(t, err)
		require.True(t, proto.Equal(reply, replayed))
		key := receiptPrefix + id.Key
		raw, err := store.Load(ctx, key)
		require.NoError(t, err)
		var record receipt
		require.NoError(t, json.Unmarshal([]byte(raw), &record))
		require.Equal(t, tc.short, record.TransportOnly)
		record.Written = time.Now().Add(-Window - clockSkew - time.Minute).UnixMilli()
		aged, err := json.Marshal(record)
		require.NoError(t, err)
		require.NoError(t, store.Save(ctx, key, string(aged)))
		require.NoError(t, Collect(ctx, store))
		exists, err := store.Has(ctx, key)
		require.NoError(t, err)
		require.Equal(t, !tc.short, exists)
	}
}

func TestDDLReceiptSweep(t *testing.T) {
	ctx := t.Context()
	store := newReceiptStore(t)
	pin := &Operation{Identity: Identity{Key: hash("pin"), Digest: hash("req")}, Method: datapb.DataCoord_PinSnapshotData_FullMethodName}
	old := receipt{Complete: true, Written: time.Now().Add(-2 * Retention).UnixMilli(), Digest: pin.Digest}
	data, err := json.Marshal(old)
	require.NoError(t, err)
	badKey := receiptPrefix + "bad"
	require.NoError(t, store.Save(ctx, badKey, "{"))
	_, err = (&Operation{Identity: Identity{Key: "bad"}}).Load(ctx, store)
	require.Error(t, err)
	require.NoError(t, store.Save(ctx, receiptPrefix+pin.Key, string(data)))
	_, err = pin.Load(ctx, store)
	require.Error(t, err, "empty protobuf is not a successful Pin response")
	// At least two pages and multiple delete transactions. A malformed
	// receipt must be reported without blocking valid cleanup.
	for page := range 3 {
		records := make(map[string]string)
		for i := range 50 {
			records[receiptPrefix+hash(strconv.Itoa(50*page+i))] = string(data)
		}
		require.NoError(t, store.MultiSave(ctx, records))
	}
	require.Error(t, Collect(ctx, store))
	keys, _, err := store.LoadWithPrefix(ctx, receiptPrefix)
	require.NoError(t, err)
	require.Len(t, keys, 1)
	require.Contains(t, keys[0], badKey)
	require.NoError(t, store.Remove(ctx, badKey))
	require.NoError(t, Collect(ctx, store))
}

func TestDDLLargeReceipt(t *testing.T) {
	ctx := t.Context()
	store := newReceiptStore(t)
	fresh := func() *Operation {
		return &Operation{Method: datapb.DataCoord_Flush_FullMethodName, Identity: Identity{Key: hash("flush"), Digest: hash("params")}}
	}
	ids := make([]int64, 200000)
	for i := range ids {
		ids[i] = 1<<59 + int64(i)
	}
	response := &datapb.FlushResponse{Status: merr.Success(), FlushSegmentIDs: ids, CollectionID: 5, TimeOfSeal: 55}
	require.Greater(t, proto.Size(response), 1536<<10)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	stopped := fresh()
	require.Error(t, stopped.Save(canceled, store, response))
	require.False(t, stopped.Uncertain)
	for _, tc := range []struct {
		err   error
		retry bool
	}{
		{merr.WrapErrIoFailedErr(context.DeadlineExceeded, "execute etcd txn failed"), true},
		{merr.ErrIoFailed, true},
		{context.DeadlineExceeded, true},
		{tikverr.ErrResultUndetermined, true},
		{merr.WrapErrIoFailedErr(rpctypes.ErrRequestTooLarge, "execute etcd txn failed"), false},
	} {
		func() {
			defer mockey.Mock((*etcdkv.EmbedEtcdKV).MultiSave).Return(tc.err).Build().UnPatch()
			attempt := fresh()
			require.ErrorIs(t, attempt.Save(ctx, store, response), tc.err)
			require.Equal(t, tc.retry, attempt.Uncertain)
			require.False(t, attempt.Saved)
			partial, err := fresh().Load(ctx, store)
			require.NoError(t, err)
			require.Nil(t, partial)
		}()
	}
	op := fresh()
	require.NoError(t, op.Save(ctx, store, response))
	require.NoError(t, Collect(ctx, store))
	replay, err := fresh().Load(ctx, store)
	require.NoError(t, err)
	require.True(t, proto.Equal(response, replay))
	manifest, err := store.Load(ctx, receiptPrefix+op.Key)
	require.NoError(t, err)
	var r receipt
	require.NoError(t, json.Unmarshal([]byte(manifest), &r))
	require.Empty(t, r.Result)
	require.Greater(t, len(r.Parts), 1)
	// Partial or corrupt data cannot resolve to a successful response.
	key := receiptPrefix + r.Parts[0]
	require.NoError(t, store.Save(ctx, key, "bad part"))
	_, err = fresh().Load(ctx, store)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	require.NoError(t, store.Remove(ctx, key))
	_, err = fresh().Load(ctx, store)
	require.Error(t, err)
}

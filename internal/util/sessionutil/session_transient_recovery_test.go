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

package sessionutil

import (
	"context"
	"path"
	"strings"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/json"
	kvfactory "github.com/milvus-io/milvus/internal/util/dependency/kv"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// appliedRegistrationKV applies the real registration write set before losing
// the first transaction response. Subsequent transactions evaluate the version
// comparisons, so recovery must use the Else branch without rewriting the keys.
type appliedRegistrationKV struct {
	clientv3.KV
	kvs         map[string]*mvccpb.KeyValue
	leaseID     int64
	txnCalls    int
	lostReply   error
	firstGetErr error
}

func (k *appliedRegistrationKV) Get(ctx context.Context, key string, opts ...clientv3.OpOption) (*clientv3.GetResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if k.firstGetErr != nil {
		err := k.firstGetErr
		k.firstGetErr = nil
		return nil, err
	}
	resp := &clientv3.GetResponse{Header: &etcdserverpb.ResponseHeader{Revision: 20}}
	op := clientv3.OpGet(key, opts...)
	for stored, kv := range k.kvs {
		if stored == key || (len(op.RangeBytes()) > 0 && strings.HasPrefix(stored, key)) {
			resp.Kvs = append(resp.Kvs, kv)
			resp.Count++
		}
	}
	return resp, nil
}

func (k *appliedRegistrationKV) Txn(ctx context.Context) clientv3.Txn {
	return &appliedRegistrationTxn{kv: k, ctx: ctx}
}

type appliedRegistrationTxn struct {
	kv      *appliedRegistrationKV
	ctx     context.Context
	cmps    []clientv3.Cmp
	thenOps []clientv3.Op
	elseOps []clientv3.Op
}

func (t *appliedRegistrationTxn) If(cmps ...clientv3.Cmp) clientv3.Txn {
	t.cmps = cmps
	return t
}

func (t *appliedRegistrationTxn) Then(ops ...clientv3.Op) clientv3.Txn {
	t.thenOps = ops
	return t
}

func (t *appliedRegistrationTxn) Else(ops ...clientv3.Op) clientv3.Txn {
	t.elseOps = ops
	return t
}

func (t *appliedRegistrationTxn) Commit() (*clientv3.TxnResponse, error) {
	if err := t.ctx.Err(); err != nil {
		return nil, err
	}
	t.kv.txnCalls++
	for _, cmp := range t.cmps {
		version := int64(0)
		if kv := t.kv.kvs[string(cmp.KeyBytes())]; kv != nil {
			version = kv.Version
		}
		if version != cmp.GetCompare().GetVersion() {
			resp := &clientv3.TxnResponse{Header: &etcdserverpb.ResponseHeader{Revision: 20}}
			for _, op := range t.elseOps {
				rangeResp, err := t.kv.Get(t.ctx, string(op.KeyBytes()))
				if err != nil {
					return nil, err
				}
				resp.Responses = append(resp.Responses, &etcdserverpb.ResponseOp{
					Response: &etcdserverpb.ResponseOp_ResponseRange{ResponseRange: (*etcdserverpb.RangeResponse)(rangeResp)},
				})
			}
			return resp, nil
		}
	}
	for _, op := range t.thenOps {
		t.kv.kvs[string(op.KeyBytes())] = &mvccpb.KeyValue{
			Key: op.KeyBytes(), Value: op.ValueBytes(), Lease: t.kv.leaseID, ModRevision: 20, Version: 1,
		}
	}
	return nil, t.kv.lostReply
}

func TestSessionProcessActiveStandBy_RecoversCommittedMixCoordTxn(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"etcd timeout", rpctypes.ErrTimeout},
		{"RPC deadline", status.Error(codes.DeadlineExceeded, "transaction response lost")},
		{"request deadline", context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			kv := &appliedRegistrationKV{kvs: make(map[string]*mvccpb.KeyValue), leaseID: 7, lostReply: tc.err}
			cli := clientv3.NewCtxClient(ctx)
			cli.KV = kv
			defer cli.Close()
			leaseID := clientv3.LeaseID(kv.leaseID)
			s := &Session{
				ctx: ctx, etcdCli: cli, metaRoot: "review", versionKey: "review/session/version",
				SessionRaw: SessionRaw{ServerName: typeutil.MixCoordRole, ServerID: 42, LeaseID: &leaseID},
			}
			defer s.updateStandby(false)
			activations := 0
			err := s.ProcessActiveStandBy(func() error {
				activations++
				return nil
			})
			require.NoError(t, err)
			require.Equal(t, 1, activations)
			require.Equal(t, 2, kv.txnCalls)
			require.Len(t, kv.kvs, 5, "MixCoord activation includes all three legacy session keys")
			require.EqualValues(t, 20, s.GetRegisteredRevision())
			for _, role := range []string{typeutil.RootCoordRole, typeutil.DataCoordRole, typeutil.QueryCoordRole} {
				stored := &Session{}
				require.NoError(t, json.Unmarshal(kv.kvs[path.Join("review/session", role)].Value, stored))
				require.Equal(t, s.ServerID, stored.ServerID)
				require.Equal(t, s.LeaseID, stored.LeaseID)
			}
		})
	}
}

func TestSessionProcessActiveStandBy_PreservesForeignLegacySession(t *testing.T) {
	for _, key := range []string{typeutil.RootCoordRole, typeutil.RootCoordRole + "-99"} {
		t.Run(key, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			leaseID, foreignLeaseID := clientv3.LeaseID(7), clientv3.LeaseID(8)
			foreignJSON, err := json.Marshal(SessionRaw{ServerName: typeutil.RootCoordRole, ServerID: 99, LeaseID: &foreignLeaseID})
			require.NoError(t, err)
			foreignKey := path.Join("review/session", key)
			ownJSON, err := json.Marshal(SessionRaw{ServerName: typeutil.RootCoordRole, ServerID: 42, LeaseID: &leaseID})
			require.NoError(t, err)
			kv := &appliedRegistrationKV{
				kvs:     map[string]*mvccpb.KeyValue{foreignKey: {Key: []byte(foreignKey), Value: foreignJSON, Lease: int64(foreignLeaseID), Version: 1}},
				leaseID: int64(leaseID),
			}
			activeKey := path.Join("review/session", typeutil.MixCoordRole)
			kv.kvs[activeKey] = &mvccpb.KeyValue{Key: []byte(activeKey), Value: ownJSON, Lease: int64(leaseID), Version: 1}
			if key != typeutil.RootCoordRole {
				kv.firstGetErr = context.DeadlineExceeded
				ownKey := path.Join("review/session", typeutil.RootCoordRole)
				kv.kvs[ownKey] = &mvccpb.KeyValue{Key: []byte(ownKey), Value: ownJSON, Lease: int64(leaseID), Version: 1}
			}
			cli := clientv3.NewCtxClient(ctx)
			cli.KV = kv
			defer cli.Close()
			s := &Session{
				ctx: ctx, etcdCli: cli, metaRoot: "review", versionKey: "review/session/version",
				SessionRaw: SessionRaw{ServerName: typeutil.MixCoordRole, ServerID: 42, LeaseID: &leaseID},
			}
			defer s.updateStandby(false)
			activated := false
			err = s.ProcessActiveStandBy(func() error { activated = true; return nil })
			require.ErrorIs(t, err, context.DeadlineExceeded)
			require.False(t, activated)
			require.Zero(t, kv.txnCalls, "a foreign legacy owner must block activation")
			require.Equal(t, foreignJSON, kv.kvs[foreignKey].Value)
		})
	}
}

type lifecycleSessionEtcd struct {
	clientv3.KV
	clientv3.Watcher
	get      func(context.Context) (*clientv3.GetResponse, error)
	watchCtx context.Context
	events   chan clientv3.WatchResponse
}

func (c *lifecycleSessionEtcd) Get(ctx context.Context, _ string, _ ...clientv3.OpOption) (*clientv3.GetResponse, error) {
	return c.get(ctx)
}

func (c *lifecycleSessionEtcd) Watch(ctx context.Context, _ string, _ ...clientv3.OpOption) clientv3.WatchChan {
	c.watchCtx = ctx
	return c.events
}

func (c *lifecycleSessionEtcd) Close() error { return nil }

func TestSessionWatcher_StopDuringRecovery(t *testing.T) {
	for _, blockRequest := range []bool{false, true} {
		name := "retry_backoff"
		if blockRequest {
			name = "snapshot_request"
		}
		t.Run(name, func(t *testing.T) {
			parent, cancel := context.WithCancel(context.Background())
			defer cancel()
			entered := make(chan context.Context, 1)
			stub := &lifecycleSessionEtcd{events: make(chan clientv3.WatchResponse, 1)}
			stub.get = func(ctx context.Context) (*clientv3.GetResponse, error) {
				select {
				case entered <- ctx:
				default:
				}
				if blockRequest {
					<-ctx.Done()
					return nil, ctx.Err()
				}
				return nil, rpctypes.ErrLeaderChanged
			}
			cli := clientv3.NewCtxClient(parent)
			cli.KV, cli.Watcher = stub, stub
			defer cli.Close()
			s := &Session{ctx: parent, etcdCli: cli}
			w := s.WatchServices("querynode", 1, nil)
			stub.events <- clientv3.WatchResponse{CompactRevision: 1}
			var requestCtx context.Context
			select {
			case requestCtx = <-entered:
			case <-time.After(time.Second):
				t.Fatal("watch recovery never started")
			}
			stopped := make(chan struct{})
			go func() { w.Stop(); close(stopped) }()
			select {
			case <-stopped:
			case <-time.After(time.Second):
				cancel()
				<-stopped
				t.Fatal("watcher Stop waited for parent session cancellation")
			}
			require.NoError(t, parent.Err())
			require.ErrorIs(t, stub.watchCtx.Err(), context.Canceled)
			require.ErrorIs(t, requestCtx.Err(), context.Canceled)
			select {
			case _, open := <-w.EventChannel():
				require.True(t, open, "intentional Stop must not report a session failure")
			default:
			}
		})
	}
}

func TestSessionWatcher_StopWithBlockedEventConsumer(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	events := make(chan clientv3.WatchResponse, 1)
	delivering := make(chan struct{})
	w := &sessionWatcher{
		ctx: ctx, cancel: cancel, rch: events, eventCh: make(chan *SessionEvent),
		validate: func(*Session) bool { close(delivering); return true },
	}
	w.start()
	events <- clientv3.WatchResponse{Events: []*clientv3.Event{{Type: mvccpb.PUT, Kv: &mvccpb.KeyValue{Value: []byte(`{"ServerID": 1}`)}}}}
	select {
	case <-delivering:
	case <-time.After(time.Second):
		cancel()
		t.Fatal("watcher did not begin event delivery")
	}
	stopped := make(chan struct{})
	go func() { w.Stop(); close(stopped) }()
	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("watcher Stop blocked on event delivery")
	}
}

type stoppingSessionKV struct {
	clientv3.KV
	put      func(context.Context, string) error
	getCalls int
	putCalls int
}

func (k *stoppingSessionKV) Get(ctx context.Context, _ string, _ ...clientv3.OpOption) (*clientv3.GetResponse, error) {
	k.getCalls++
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &clientv3.GetResponse{Count: 1}, nil
}

func (k *stoppingSessionKV) Put(ctx context.Context, _, value string, _ ...clientv3.OpOption) (*clientv3.PutResponse, error) {
	k.putCalls++
	if err := k.put(ctx, value); err != nil {
		return nil, err
	}
	return &clientv3.PutResponse{}, nil
}

func newStoppingSession(ctx context.Context, kv clientv3.KV) (*Session, *clientv3.Client) {
	cli := clientv3.NewCtxClient(ctx)
	cli.KV = kv
	leaseID := clientv3.LeaseID(7)
	return &Session{ctx: ctx, etcdCli: cli, SessionRaw: SessionRaw{ServerName: typeutil.QueryNodeRole, LeaseID: &leaseID}}, cli
}

// Capture an actual publish request and let etcd evaluate it on either side of a
// later publication. The first caller observes a deadline in both orderings.
func TestWALSessionLateCommit(t *testing.T) {
	paramtable.Init()
	shared, _ := kvfactory.GetEtcdAndPath()
	for _, scenario := range []string{"older commits first", "newer commits first", "stopping commits first", "withdrawal commits first"} {
		t.Run(scenario, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			type delayTxn struct{}
			var delayed *etcdserverpb.TxnRequest
			intercept := func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
				if method == etcdserverpb.KV_Txn_FullMethodName && ctx.Value(delayTxn{}) != nil {
					delayed = proto.CloneOf(req.(*etcdserverpb.TxnRequest))
					return context.DeadlineExceeded
				}
				return invoke(ctx, method, req, reply, cc, opts...)
			}
			cli, err := clientv3.New(clientv3.Config{Endpoints: shared.Endpoints(), DialOptions: []grpc.DialOption{grpc.WithChainUnaryInterceptor(intercept)}})
			require.NoError(t, err)
			defer cli.Close()
			root := funcutil.RandomString(12)
			defer cli.Delete(context.Background(), root+"/", clientv3.WithPrefix())
			s := NewSessionWithEtcd(ctx, root, cli, WithResueNodeID(false))
			require.NoError(t, s.Init(typeutil.StreamingNodeRole, "localhost:1234", false))

			require.NoError(t, s.Register())
			defer s.Stop()

			require.ErrorIs(t, s.SetWALAdvertisement(context.WithValue(ctx, delayTxn{}, true), "p", &streamingpb.WALAdvertisement{Pchannel: "p", WalReplicaId: 1, WriterTerm: proto.Int64(7)}), context.DeadlineExceeded)
			require.NotNil(t, delayed)
			commitDelayed := func(wantSuccess bool) {
				t.Helper()
				resp, err := etcdserverpb.NewKVClient(cli.ActiveConnection()).Txn(ctx, delayed)
				require.NoError(t, err)
				require.Equal(t, wantSuccess, resp.Succeeded)
			}
			next := &streamingpb.WALAdvertisement{Pchannel: "p", WalReplicaId: 2, WriterTerm: proto.Int64(8)}
			if scenario == "older commits first" {
				commitDelayed(true)
			}
			stopping := scenario == "stopping commits first"
			if stopping {
				require.NoError(t, s.GoingStop())
			} else if scenario == "withdrawal commits first" {
				require.NoError(t, s.SetWALAdvertisement(ctx, "p", nil))
			} else {
				require.NoError(t, s.SetWALAdvertisement(ctx, "p", next))
			}
			if scenario != "older commits first" {
				commitDelayed(false)
			}

			entry, err := cli.Get(ctx, s.getCompleteKey())
			require.NoError(t, err)
			require.Len(t, entry.Kvs, 1)
			var stored SessionRaw
			require.NoError(t, json.Unmarshal(entry.Kvs[0].Value, &stored))
			require.Equal(t, stopping, stored.Stopping)
			require.Equal(t, int64(*s.LeaseID), entry.Kvs[0].Lease)
			if scenario == "withdrawal commits first" {
				require.Empty(t, stored.WALReplicas)
			} else if !stopping {
				require.Len(t, stored.WALReplicas, 1)
				require.True(t, proto.Equal(next, stored.WALReplicas[0]))
			}
		})
	}
}

func TestWALSessionGoingStopAfterExpiry(t *testing.T) {
	paramtable.Init()
	ctx := t.Context()
	cli, _ := kvfactory.GetEtcdAndPath()
	lease, err := cli.Grant(ctx, 30)
	require.NoError(t, err)
	defer cli.Revoke(context.Background(), lease.ID)
	s := &Session{ctx: ctx, etcdCli: cli, metaRoot: funcutil.RandomString(12), SessionRaw: SessionRaw{
		ServerName: typeutil.StreamingNodeRole, ServerID: 1, LeaseID: &lease.ID,
	}}
	s.UpdateRegistered(true)
	key := s.getCompleteKey()
	require.Error(t, s.SetWALAdvertisement(ctx, "p", &streamingpb.WALAdvertisement{Pchannel: "p", WalReplicaId: 1, WriterTerm: proto.Int64(1)}))
	require.NoError(t, s.GoingStop())
	entry, err := cli.Get(ctx, key)
	require.NoError(t, err)
	require.Empty(t, entry.Kvs)

	other, err := cli.Grant(ctx, 30)
	require.NoError(t, err)
	defer cli.Revoke(context.Background(), other.ID)
	_, err = cli.Put(ctx, key, "successor", clientv3.WithLease(other.ID))
	require.NoError(t, err)
	require.Error(t, s.GoingStop())
	entry, err = cli.Get(ctx, key)
	require.NoError(t, err)
	require.Equal(t, "successor", string(entry.Kvs[0].Value))
}

func TestStoppingWhileWALPublishIsBlocked(t *testing.T) {
	paramtable.Init()
	timeout := &paramtable.Get().EtcdCfg.RequestTimeout
	old := timeout.SwapTempValue("100")
	defer timeout.SwapTempValue(old)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	s, cli := newStoppingSession(ctx, nil)
	defer cli.Close()
	s.ServerName = typeutil.StreamingNodeRole
	s.registered.Store(true)
	publishing := make(chan struct{})
	var publishRequest context.Context
	var stopDeadline time.Time
	defer mockey.Mock((*Session).editWALSession).To(func(_ *Session, request context.Context, _ bool, change func(*SessionRaw) (bool, error)) error {
		var record SessionRaw
		_, _ = change(&record)
		if record.Stopping {
			stopDeadline, _ = request.Deadline()
			return request.Err()
		}
		publishRequest = request
		close(publishing)
		<-request.Done()
		return request.Err()
	}).Build().UnPatch()

	published := make(chan error, 1)
	go func() {
		published <- s.SetWALAdvertisement(ctx, "p", &streamingpb.WALAdvertisement{Pchannel: "p", WalReplicaId: 1, WriterTerm: proto.Int64(1)})
	}()
	<-publishing
	require.NoError(t, s.GoingStop())
	require.NoError(t, publishRequest.Err(), "Stopping can publish while another route update is blocked")
	require.False(t, stopDeadline.IsZero())
	require.ErrorIs(t, <-published, context.DeadlineExceeded)
	require.NoError(t, ctx.Err())
}

func TestSessionGoingStopWithContext(t *testing.T) {
	paramtable.Init()
	requestTimeout := &paramtable.Get().EtcdCfg.RequestTimeout
	old := requestTimeout.SwapTempValue("10000")
	defer requestTimeout.SwapTempValue(old)

	for _, role := range []string{typeutil.StreamingNodeRole, typeutil.QueryNodeRole} {
		t.Run(role, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			kv := &lifecycleSessionEtcd{get: func(request context.Context) (*clientv3.GetResponse, error) {
				cancel() // Graceful stop is canceled while the etcd read is in flight.
				<-request.Done()
				return nil, request.Err()
			}}
			s, cli := newStoppingSession(t.Context(), kv)
			defer cli.Close()
			s.ServerName = role
			start := time.Now()
			require.ErrorIs(t, s.GoingStopWithContext(ctx), context.Canceled)
			require.Less(t, time.Since(start), time.Second)
			require.NoError(t, s.ctx.Err())

			// A later attempt succeeds if the registration expired in the meantime.
			kv.get = func(context.Context) (*clientv3.GetResponse, error) { return &clientv3.GetResponse{}, nil }
			require.NoError(t, s.GoingStopWithContext(t.Context()))
		})
	}
}

func TestSessionGoingStop_RetryTransientWrite(t *testing.T) {
	paramtable.Init()
	kv := &stoppingSessionKV{}
	var values []string
	kv.put = func(_ context.Context, value string) error {
		values = append(values, value)
		if kv.putCalls == 1 {
			// The write was applied, but its response was lost.
			return rpctypes.ErrTimeout
		}
		return nil
	}
	s, cli := newStoppingSession(context.Background(), kv)
	defer cli.Close()
	require.NoError(t, s.GoingStop())
	require.Equal(t, 2, kv.putCalls)
	require.Equal(t, values[0], values[1], "a lost successful response must be safe to retry")
	stored := &Session{}
	require.NoError(t, json.Unmarshal([]byte(values[1]), stored))
	require.True(t, stored.Stopping)
}

func TestSessionGoingStop_PermanentError(t *testing.T) {
	paramtable.Init()
	kv := &stoppingSessionKV{put: func(context.Context, string) error { return rpctypes.ErrPermissionDenied }}
	s, cli := newStoppingSession(context.Background(), kv)
	defer cli.Close()
	require.ErrorIs(t, s.GoingStop(), rpctypes.ErrPermissionDenied)
	require.Equal(t, 1, kv.putCalls)
}

func TestSessionGoingStop_ConfirmedWriteWinsCancellationRace(t *testing.T) {
	paramtable.Init()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	kv := &stoppingSessionKV{put: func(context.Context, string) error {
		cancel()
		return nil
	}}
	s, cli := newStoppingSession(ctx, kv)
	defer cli.Close()
	require.NoError(t, s.GoingStop(), "a confirmed stopping write must still permit graceful drain")
	require.Equal(t, 1, kv.putCalls)
}

func TestSessionGoingStop_DeadlineAndCancellation(t *testing.T) {
	paramtable.Init()
	key := paramtable.Get().EtcdCfg.RequestTimeout.Key
	oldValue := paramtable.Get().EtcdCfg.RequestTimeout.GetValue()
	require.NoError(t, paramtable.Get().Save(key, "100"))
	defer paramtable.Get().Save(key, oldValue)
	for _, cancelParent := range []bool{false, true} {
		name := "operation_timeout"
		if cancelParent {
			name = "parent_canceled"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			kv := &stoppingSessionKV{put: func(requestCtx context.Context, _ string) error {
				if cancelParent {
					cancel()
				}
				<-requestCtx.Done()
				return requestCtx.Err()
			}}
			s, cli := newStoppingSession(ctx, kv)
			defer cli.Close()
			started := time.Now()
			err := s.GoingStop()
			if cancelParent {
				require.ErrorIs(t, err, context.Canceled)
			} else {
				require.ErrorIs(t, err, context.DeadlineExceeded)
				require.NoError(t, ctx.Err(), "operation deadline must not cancel the session")
			}
			require.Less(t, time.Since(started), time.Second)
			require.Equal(t, 1, kv.putCalls)
		})
	}
}

type serverIDRetryKV struct {
	clientv3.KV
	getErr   error
	getCalls int
}

type serverIDNoopTxn struct {
	clientv3.Txn
}

func (t serverIDNoopTxn) If(...clientv3.Cmp) clientv3.Txn  { return t }
func (t serverIDNoopTxn) Then(...clientv3.Op) clientv3.Txn { return t }
func (t serverIDNoopTxn) Commit() (*clientv3.TxnResponse, error) {
	return &clientv3.TxnResponse{Succeeded: true}, nil
}

func (k *serverIDRetryKV) Txn(context.Context) clientv3.Txn {
	return serverIDNoopTxn{}
}

func (k *serverIDRetryKV) Get(context.Context, string, ...clientv3.OpOption) (*clientv3.GetResponse, error) {
	k.getCalls++
	if k.getCalls == 1 {
		return nil, k.getErr
	}
	return &clientv3.GetResponse{
		Count: 1,
		Kvs:   []*mvccpb.KeyValue{{Value: []byte("7")}},
	}, nil
}

func TestSessionGetServerID_RetriesServerTimeouts(t *testing.T) {
	for _, tc := range []struct {
		name    string
		err     error
		retries bool
	}{
		{"grpc deadline exceeded", status.Error(codes.DeadlineExceeded, context.DeadlineExceeded.Error()), true},
		{"etcd 3.5 unknown deadline", status.Error(codes.Unknown, context.DeadlineExceeded.Error()), true},
		{"unmapped unknown error", status.Error(codes.Unknown, "other server error"), false},
		{"permission denied", rpctypes.ErrPermissionDenied, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			kv := &serverIDRetryKV{getErr: tc.err}
			cli := clientv3.NewCtxClient(ctx)
			cli.KV = kv
			defer cli.Close()
			s := &Session{
				ctx:               ctx,
				etcdCli:           cli,
				metaRoot:          "test",
				sessionRetryTimes: 3,
			}
			id, err := s.getServerID()
			if tc.retries {
				require.NoError(t, err)
				require.Equal(t, int64(7), id)
				require.Equal(t, 2, kv.getCalls)
			} else {
				require.Error(t, err)
				require.Equal(t, 1, kv.getCalls)
			}
		})
	}
}

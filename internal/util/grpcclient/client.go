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

package grpcclient

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"strings"
	"sync"
	"time"

	"github.com/cockroachdb/errors"
	grpc_middleware "github.com/grpc-ecosystem/go-grpc-middleware"
	"go.uber.org/atomic"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/encoding"
	"google.golang.org/grpc/keepalive"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/tracer"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/generic"
	"github.com/milvus-io/milvus/pkg/v3/util/interceptor"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type GrpcComponent interface {
	GetComponentStates(ctx context.Context, in *milvuspb.GetComponentStatesRequest, opts ...grpc.CallOption) (*milvuspb.ComponentStates, error)
}

// clientConnWrapper is the wrapper for client & conn.
type clientConnWrapper[T GrpcComponent] struct {
	client T
	// nodeID is the identity captured by this connection's interceptors.
	nodeID int64
	conn   *grpc.ClientConn
	calls  sync.WaitGroup // grpcClientMtx protects call registration against retirement.
}

func (c *clientConnWrapper[T]) Close() error {
	if c.conn != nil {
		c.calls.Wait()
		return c.conn.Close()
	}
	return nil
}

// GrpcClient abstracts client of grpc
type GrpcClient[T GrpcComponent] interface {
	SetRole(string)
	GetRole() string
	SetGetAddrFunc(func() (string, error))
	EnableEncryption()
	SetInternalTLSCertPool(cp *x509.CertPool)
	SetInternalTLSServerName(cp string)
	SetNewGrpcClientFunc(func(cc *grpc.ClientConn) T)
	ReCall(ctx context.Context, caller func(client T) (any, error)) (any, error)
	Call(ctx context.Context, caller func(client T) (any, error)) (any, error)
	Close() error
	SetNodeID(int64)
	GetNodeID() int64
	SetSession(sess *sessionutil.Session)
}

type failFastOnConnectionErrorKey struct{}

// WithFailFastOnConnectionError lets a caller retry an established RPC while
// returning immediately if a connection cannot be acquired. Pinned worker
// reads use this so Proxy can try another replica after a failed dial.
func WithFailFastOnConnectionError(ctx context.Context) context.Context {
	return context.WithValue(ctx, failFastOnConnectionErrorKey{}, true)
}

type failFastOnOverloadKey struct{}

// WithFailFastOnOverload makes a call return the response of a server that
// refuses the request as overloaded (ErrServiceTooManyRequests) instead of
// sending the request again. Reads use it: the Proxy ends the request, and
// work already done for its other parts is not held while this part keeps
// trying.
func WithFailFastOnOverload(ctx context.Context) context.Context {
	return context.WithValue(ctx, failFastOnOverloadKey{}, true)
}

// ConnectErrorSetter is implemented by clients that expose a callback for
// background shared dial failures.
type ConnectErrorSetter interface {
	SetOnConnectError(fn func(error))
}

// connectionAttempt publishes one dial result to all concurrent waiters.
type connectionAttempt[T GrpcComponent] struct {
	done     chan struct{}
	finished chan struct{}
	cancel   context.CancelFunc
	wrapper  *clientConnWrapper[T]
	err      error
}

// ClientBase is a base of grpc client
type ClientBase[T interface {
	GetComponentStates(ctx context.Context, in *milvuspb.GetComponentStatesRequest, opts ...grpc.CallOption) (*milvuspb.ComponentStates, error)
}] struct {
	getAddrFunc   func() (string, error)
	newGrpcClient func(cc *grpc.ClientConn) T

	// grpcClient             T
	grpcClient            *clientConnWrapper[T]
	encryption            bool
	cpInternalTLS         *x509.CertPool
	addr                  atomic.String
	internalTLSServerName string

	// conn                   *grpc.ClientConn
	grpcClientMtx  sync.RWMutex
	connecting     *connectionAttempt[T]
	onConnectError func(error)
	closed         bool
	closedCh       chan struct{}
	role           string
	isNode         bool // pre-calculated is node flag

	ClientMaxSendSize      int
	ClientMaxRecvSize      int
	CompressionEnabled     bool
	CompressionAlgorithm   string
	RetryServiceNameConfig string

	DialTimeout      time.Duration
	KeepAliveTime    time.Duration
	KeepAliveTimeout time.Duration

	MaxAttempts    int
	InitialBackoff float64
	MaxBackoff     float64
	// resetInterval is the minimal duration to reset connection
	minResetInterval time.Duration
	lastReset        atomic.Time
	// sessionCheckInterval is the minmal duration to check session, preventing too much etcd pulll
	minSessionCheckInterval time.Duration
	lastSessionCheck        atomic.Time

	// counter for canceled or deadline exceeded
	ctxCounter     atomic.Int32
	maxCancelError int32

	NodeID atomic.Int64
	sess   sessionutil.SessionInterface
}

func NewClientBase[T interface {
	GetComponentStates(ctx context.Context, in *milvuspb.GetComponentStatesRequest, opts ...grpc.CallOption) (*milvuspb.ComponentStates, error)
}](config *paramtable.GrpcClientConfig, serviceName string,
) *ClientBase[T] {
	return &ClientBase[T]{
		ClientMaxRecvSize:       config.ClientMaxRecvSize.GetAsInt(),
		ClientMaxSendSize:       config.ClientMaxSendSize.GetAsInt(),
		DialTimeout:             config.DialTimeout.GetAsDuration(time.Millisecond),
		KeepAliveTime:           config.KeepAliveTime.GetAsDuration(time.Millisecond),
		KeepAliveTimeout:        config.KeepAliveTimeout.GetAsDuration(time.Millisecond),
		RetryServiceNameConfig:  serviceName,
		MaxAttempts:             config.MaxAttempts.GetAsInt(),
		InitialBackoff:          config.InitialBackoff.GetAsFloat(),
		MaxBackoff:              config.MaxBackoff.GetAsFloat(),
		CompressionEnabled:      config.CompressionEnabled.GetAsBool(),
		CompressionAlgorithm:    config.CompressionAlgorithm.GetValue(),
		minResetInterval:        config.MinResetInterval.GetAsDuration(time.Millisecond),
		minSessionCheckInterval: config.MinSessionCheckInterval.GetAsDuration(time.Millisecond),
		maxCancelError:          config.MaxCancelError.GetAsInt32(),
	}
}

// SetRole sets role of client
func (c *ClientBase[T]) SetRole(role string) {
	c.role = role
	if strings.HasPrefix(role, typeutil.DataNodeRole) ||
		strings.HasPrefix(role, typeutil.IndexNodeRole) ||
		strings.HasPrefix(role, typeutil.QueryNodeRole) ||
		strings.HasPrefix(role, typeutil.ProxyRole) {
		c.isNode = true
	}
}

// GetRole returns role of client
func (c *ClientBase[T]) GetRole() string {
	return c.role
}

// GetAddr returns address of client
func (c *ClientBase[T]) GetAddr() string {
	return c.addr.Load()
}

// SetGetAddrFunc sets getAddrFunc of client
func (c *ClientBase[T]) SetGetAddrFunc(f func() (string, error)) {
	c.getAddrFunc = f
}

func (c *ClientBase[T]) EnableEncryption() {
	c.encryption = true
}

func (c *ClientBase[T]) SetInternalTLSCertPool(cp *x509.CertPool) {
	c.cpInternalTLS = cp
}

func (c *ClientBase[T]) SetInternalTLSServerName(cp string) {
	c.internalTLSServerName = cp
}

// SetNewGrpcClientFunc sets newGrpcClient of client
func (c *ClientBase[T]) SetNewGrpcClientFunc(f func(cc *grpc.ClientConn) T) {
	c.newGrpcClient = f
}

// GetGrpcClient returns the result of a connection lookup without pinning it.
func (c *ClientBase[T]) GetGrpcClient(ctx context.Context) (*clientConnWrapper[T], error) {
	return c.getGrpcClient(ctx, false)
}

func (c *ClientBase[T]) getGrpcClient(ctx context.Context, pin bool) (*clientConnWrapper[T], error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c.grpcClientMtx.RLock()
	if !c.closed && c.grpcClient != nil {
		defer c.grpcClientMtx.RUnlock()
		return c.activeClientLocked(pin)
	}
	c.grpcClientMtx.RUnlock()
	c.grpcClientMtx.Lock()
	if c.closed {
		c.grpcClientMtx.Unlock()
		return nil, grpc.ErrClientConnClosing
	}
	if c.grpcClient != nil {
		defer c.grpcClientMtx.Unlock()
		return c.activeClientLocked(pin)
	}
	if c.closedCh == nil {
		c.closedCh = make(chan struct{})
	}
	pending := c.connecting
	if pending == nil {
		// A connection is shared across requests, so its dial must outlive the
		// caller that first noticed the missing connection. Keep context values
		// for tracing, but give the dial its own cancellation lifetime.
		dialCtx, cancel := context.WithCancel(context.WithoutCancel(ctx)) //nolint:gosec // G118: cancel is stored in pending.cancel and invoked by finishConnectionAttempt and Close.
		pending = &connectionAttempt[T]{done: make(chan struct{}), finished: make(chan struct{}), cancel: cancel}
		c.connecting = pending
		go c.finishConnectionAttempt(dialCtx, pending)
	}
	closedCh := c.closedCh
	c.grpcClientMtx.Unlock()

	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-closedCh:
		return nil, grpc.ErrClientConnClosing
	case <-pending.done:
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		c.grpcClientMtx.RLock()
		defer c.grpcClientMtx.RUnlock()
		if c.closed {
			return nil, grpc.ErrClientConnClosing
		}
		if pending.err != nil || !pin {
			return pending.wrapper, pending.err
		}
		// A successful dial can be retired or replaced before this waiter wakes.
		return c.activeClientLocked(true)
	}
}

// The caller holds grpcClientMtx. Reset and Close must take its write side
// before retiring the wrapper and waiting for its registered calls.
func (c *ClientBase[T]) activeClientLocked(pin bool) (*clientConnWrapper[T], error) {
	wrapper := c.grpcClient
	if wrapper == nil {
		if c.closed {
			return nil, grpc.ErrClientConnClosing
		}
		return nil, merr.WrapErrServiceUnavailableMsg("gRPC connection retired before acquisition")
	}
	if pin {
		wrapper.calls.Add(1)
	}
	return wrapper, nil
}

// SetOnConnectError registers an optional callback invoked when a background
// shared connection attempt fails while the client is still open. The closed
// check is best-effort because the callback runs after releasing grpcClientMtx;
// callbacks must be non-blocking, idempotent, and shutdown-safe.
func (c *ClientBase[T]) SetOnConnectError(fn func(error)) {
	c.grpcClientMtx.Lock()
	defer c.grpcClientMtx.Unlock()
	c.onConnectError = fn
}

func (c *ClientBase[T]) finishConnectionAttempt(ctx context.Context, pending *connectionAttempt[T]) {
	defer func() {
		if pending.finished != nil {
			close(pending.finished)
		}
	}()
	// Network I/O stays outside the state lock, and every caller waits using
	// its own context. Close cancels this shared dial.
	err := c.connect(ctx)
	pending.cancel()
	c.grpcClientMtx.Lock()
	pending.err = err
	closed := c.closed
	onConnectError := c.onConnectError
	if err == nil {
		// Reset or Close can win between connect publishing and this lock.
		pending.wrapper, pending.err = c.activeClientLocked(false)
	}
	c.connecting = nil
	close(pending.done)
	c.grpcClientMtx.Unlock()
	if err != nil && !closed && onConnectError != nil {
		onConnectError(err)
	}
}

func (c *ClientBase[T]) resetConnection(wrapper *clientConnWrapper[T], forceReset bool) {
	if !forceReset && time.Since(c.lastReset.Load()) < c.minResetInterval {
		return
	}
	c.grpcClientMtx.Lock()
	defer c.grpcClientMtx.Unlock()
	if !forceReset && time.Since(c.lastReset.Load()) < c.minResetInterval {
		return
	}
	if generic.IsZero(c.grpcClient) {
		return
	}
	if c.grpcClient != wrapper {
		return
	}
	// wrapper close may block waiting pending request finish
	go func(w *clientConnWrapper[T], addr string) {
		w.Close()
		mlog.Info(context.TODO(), "previous client closed", mlog.String("role", c.role), mlog.String("addr", c.addr.Load()))
	}(c.grpcClient, c.addr.Load())
	c.addr.Store("")
	c.grpcClient = nil
	c.lastReset.Store(time.Now())
}

func (c *ClientBase[T]) connect(ctx context.Context) error {
	addr, err := c.getAddrFunc()
	if err != nil {
		mlog.Warn(ctx, "failed to get client address", mlog.Err(err))
		return err
	}

	nodeID := c.GetNodeID()
	dialContext, cancel := context.WithTimeout(ctx, c.DialTimeout)

	var conn *grpc.ClientConn
	compress := None
	if c.CompressionEnabled {
		compress = c.CompressionAlgorithm
		if encoding.GetCompressor(compress) == nil {
			// grpc fails every RPC on the connection with "Compressor is not
			// installed" for an encoding it does not know, so degrade to the
			// algorithm every build registers rather than taking the client down.
			// An empty algorithm lands here too, and would otherwise disable
			// compression silently despite CompressionEnabled being set.
			mlog.Warn(ctx, "no compressor registered for the configured grpc compression algorithm, falling back to zstd",
				mlog.String("compressionAlgorithm", c.CompressionAlgorithm))
			compress = Zstd
		}
	}
	if c.encryption {
		mlog.Debug(ctx, "Running in internalTLS mode with encryption enabled")
		conn, err = grpc.DialContext(
			dialContext,
			addr,
			// #nosec G402
			grpc.WithTransportCredentials(credentials.NewTLS(
				&tls.Config{
					RootCAs:    c.cpInternalTLS,
					ServerName: c.internalTLSServerName,
				},
			)),
			grpc.WithBlock(),
			grpc.WithDefaultCallOptions(
				grpc.MaxCallRecvMsgSize(c.ClientMaxRecvSize),
				grpc.MaxCallSendMsgSize(c.ClientMaxSendSize),
				grpc.UseCompressor(compress),
			),
			grpc.WithUnaryInterceptor(grpc_middleware.ChainUnaryClient(
				mlog.UnaryClientInterceptor(),
				interceptor.ClusterInjectionUnaryClientInterceptor(),
				interceptor.ServerIDInjectionUnaryClientInterceptor(nodeID),
				interceptor.IdempotencyKeyPropagationUnaryClientInterceptor(),
			)),
			grpc.WithStreamInterceptor(grpc_middleware.ChainStreamClient(
				mlog.StreamClientInterceptor(),
				interceptor.ClusterInjectionStreamClientInterceptor(),
				interceptor.ServerIDInjectionStreamClientInterceptor(nodeID),
			)),
			grpc.WithKeepaliveParams(keepalive.ClientParameters{
				Time:                c.KeepAliveTime,
				Timeout:             c.KeepAliveTimeout,
				PermitWithoutStream: true,
			}),
			grpc.WithConnectParams(grpc.ConnectParams{
				Backoff: backoff.Config{
					BaseDelay:  100 * time.Millisecond,
					Multiplier: 1.6,
					Jitter:     0.2,
					MaxDelay:   3 * time.Second,
				},
				MinConnectTimeout: c.DialTimeout,
			}),
			grpc.FailOnNonTempDialError(true),
			grpc.WithReturnConnectionError(),
			grpc.WithDisableRetry(),
			grpc.WithStatsHandler(tracer.GetDynamicOtelGrpcClientStatsHandler()),
		)
	} else {
		conn, err = grpc.DialContext(
			dialContext,
			addr,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithBlock(),
			grpc.WithDefaultCallOptions(
				grpc.MaxCallRecvMsgSize(c.ClientMaxRecvSize),
				grpc.MaxCallSendMsgSize(c.ClientMaxSendSize),
				grpc.UseCompressor(compress),
			),
			grpc.WithUnaryInterceptor(grpc_middleware.ChainUnaryClient(
				mlog.UnaryClientInterceptor(),
				interceptor.ClusterInjectionUnaryClientInterceptor(),
				interceptor.ServerIDInjectionUnaryClientInterceptor(nodeID),
				interceptor.IdempotencyKeyPropagationUnaryClientInterceptor(),
			)),
			grpc.WithStreamInterceptor(grpc_middleware.ChainStreamClient(
				mlog.StreamClientInterceptor(),
				interceptor.ClusterInjectionStreamClientInterceptor(),
				interceptor.ServerIDInjectionStreamClientInterceptor(nodeID),
			)),
			grpc.WithKeepaliveParams(keepalive.ClientParameters{
				Time:                c.KeepAliveTime,
				Timeout:             c.KeepAliveTimeout,
				PermitWithoutStream: true,
			}),
			grpc.WithConnectParams(grpc.ConnectParams{
				Backoff: backoff.Config{
					BaseDelay:  100 * time.Millisecond,
					Multiplier: 1.6,
					Jitter:     0.2,
					MaxDelay:   3 * time.Second,
				},
				MinConnectTimeout: c.DialTimeout,
			}),
			grpc.FailOnNonTempDialError(true),
			grpc.WithReturnConnectionError(),
			grpc.WithDisableRetry(),
			grpc.WithStatsHandler(tracer.GetDynamicOtelGrpcClientStatsHandler()),
		)
	}

	cancel()
	if err != nil {
		return wrapErrConnect(addr, err)
	}

	c.grpcClientMtx.Lock()
	defer c.grpcClientMtx.Unlock()
	if c.closed {
		_ = conn.Close()
		return grpc.ErrClientConnClosing
	}
	c.addr.Store(addr)
	c.ctxCounter.Store(0)
	c.grpcClient = &clientConnWrapper[T]{
		client: c.newGrpcClient(conn),
		nodeID: nodeID,
		conn:   conn,
	}
	return nil
}

func (c *ClientBase[T]) verifySession(ctx context.Context) error {
	if !funcutil.CheckCtxValid(ctx) {
		return nil
	}

	log := mlog.With(mlog.String("clientRole", c.GetRole()))
	if time.Since(c.lastSessionCheck.Load()) < c.minSessionCheckInterval {
		log.Debug(ctx, "skip session check, verify too frequent")
		return nil
	}
	c.lastSessionCheck.Store(time.Now())
	if c.sess != nil {
		sessions, _, getSessionErr := c.sess.GetSessions(ctx, c.GetRole())
		if getSessionErr != nil {
			// Only log but not handle this error as it is an auxiliary logic
			log.Warn(ctx, "fail to get session", mlog.Err(getSessionErr))
			return getSessionErr
		}
		if coordSess, exist := sessions[c.GetRole()]; exist {
			if c.GetNodeID() != coordSess.ServerID {
				log.Warn(ctx, "server id mismatch, may connected to a old server, start to reset connection",
					mlog.Int64("client_node", c.GetNodeID()),
					mlog.Int64("current_node", coordSess.ServerID))
				return merr.WrapErrNodeNotMatch(c.GetNodeID(), coordSess.ServerID)
			}
		} else {
			return merr.WrapErrNodeNotFound(c.GetNodeID(), "session not found", c.GetRole())
		}
	}
	return nil
}

func (c *ClientBase[T]) needResetCancel() (needReset bool) {
	val := c.ctxCounter.Add(1)
	if val > c.maxCancelError {
		c.ctxCounter.Store(0)
		return true
	}
	return false
}

func (c *ClientBase[T]) checkGrpcErr(ctx context.Context, err error) (needRetry, needReset, forceReset bool, retErr error) {
	log := mlog.With(mlog.String("clientRole", c.GetRole()))
	// Unknown err
	if !funcutil.IsGrpcErr(err) {
		log.Warn(ctx, "fail to grpc call because of unknown error", mlog.Err(err))
		return false, false, false, err
	}

	// grpc err
	log.Warn(ctx, "call received grpc error", mlog.Err(err))
	switch {
	case IsConnectionClosingErr(err):
		// Connection is being torn down, retry is pointless.
		// Fast-fail and force reconnection for next call.
		return false, true, true, err
	case funcutil.IsGrpcErr(err, codes.Canceled, codes.DeadlineExceeded):
		// canceled or deadline exceeded
		return true, c.needResetCancel(), false, err
	case funcutil.IsGrpcErr(err, codes.Unimplemented):
		// for unimplemented error, reset coord connection to avoid old coord's side effect.
		// old coord's side effect: when coord changed, the connection in coord's client won't reset automatically.
		// so if new interface appear in new coord, will got a unimplemented error
		return false, true, true, merr.WrapErrServiceUnimplemented(err)
	case IsServerIDMismatchErr(err):
		if c.isNode {
			// Node connections: fast-fail to let shard client handle failover.
			// Retrying is futile because NodeID (injected via interceptor at
			// connection time) won't change during retry.
			return false, true, true, err
		}
		// Coord connections: retry with force reset (only one coord instance,
		// getAddrFunc may return new address after reset).
		return true, true, true, err
	case IsCrossClusterRoutingErr(err):
		return true, true, true, err
	case funcutil.IsGrpcErr(err, codes.Unavailable):
		// for unavailable error in coord, force to reset coord connection
		return true, true, !c.isNode, err
	default:
		return true, true, false, err
	}
}

// checkNodeSessionExist checks if the session of the node exists.
// If the session does not exist , it will return false, otherwise it will return true.
func (c *ClientBase[T]) checkNodeSessionExist(ctx context.Context) bool {
	if c.isNode {
		err := c.verifySession(ctx)
		if err != nil {
			mlog.Warn(ctx, "failed to verify node session", mlog.Err(err))
		}
		return !errors.Is(err, merr.ErrNodeNotFound)
	}
	return true
}

func (c *ClientBase[T]) call(ctx context.Context, caller func(client T) (any, error)) (any, error) {
	log := mlog.With(mlog.String("client_role", c.GetRole()))
	var ret any
	dispatched := false
	var mismatched *clientConnWrapper[T]
	attempts := retry.MaxAttemptsFromContextOrDefault(ctx, uint(c.MaxAttempts))
	failFastOnConnectionError, _ := ctx.Value(failFastOnConnectionErrorKey{}).(bool)
	failFastOnOverload, _ := ctx.Value(failFastOnOverloadKey{}).(bool)
	// Single-attempt calls skip auxiliary session checks. retry.Handle owns
	// the attempt limit and skips backoff after the final failure.
	canRetry := attempts != 1
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	err := retry.Handle(ctx, func() (bool, error) {
		mismatched = nil
		// Each attempt acquires a connection after any preceding backoff.
		wrapper, clientErr := c.getGrpcClient(ctx, true)
		if clientErr != nil {
			log.Warn(ctx, "fail to get grpc client", mlog.Err(clientErr))
			if ctx.Err() != nil || !canRetry || failFastOnConnectionError || IsConnectionClosingErr(clientErr) {
				return false, clientErr
			}
			if !c.checkNodeSessionExist(ctx) {
				return false, merr.ErrNodeNotFound
			}
			return true, clientErr
		}

		if err := ctx.Err(); err != nil {
			wrapper.calls.Done()
			return false, err
		}
		var err error
		dispatched = true
		ret, err = caller(wrapper.client)
		wrapper.calls.Done()

		if err != nil {
			var needRetry, needReset, forceReset bool
			needRetry, needReset, forceReset, err = c.checkGrpcErr(ctx, err)
			if needReset {
				log.Warn(ctx, "start to reset connection because of specific reasons", mlog.Err(err))
				c.resetConnection(wrapper, forceReset)
				if needRetry && !c.isNode && !failFastOnConnectionError && IsServerIDMismatchErr(err) {
					mismatched = wrapper
				}
			} else if needRetry && canRetry && !failFastOnConnectionError {
				// err occurs but no need to reset connection, try to verify session
				err := c.verifySession(ctx)
				if err != nil {
					log.Warn(ctx, "failed to verify session, reset connection", mlog.Err(err))
					c.resetConnection(wrapper, forceReset)
				}
			}
			return needRetry && canRetry, err
		}
		// reset counter
		c.ctxCounter.Store(0)

		var status *commonpb.Status
		switch res := ret.(type) {
		case *commonpb.Status:
			status = res
		case interface{ GetStatus() *commonpb.Status }:
			status = res.GetStatus()
		// streaming call
		case grpc.ClientStream:
			status = merr.Status(nil)
		default:
			// it will directly return the result
			log.Warn(ctx, "unknown return type", mlog.Any("return", ret))
			return false, nil
		}

		if status == nil {
			log.Warn(ctx, "status is nil, please fix it", mlog.Stack("stack"))
			return false, nil
		}

		err = merr.Error(status)
		if failFastOnOverload && errors.Is(err, merr.ErrServiceTooManyRequests) {
			// The caller gets the response and its status.
			return false, nil
		}
		if err != nil && merr.IsRetryableErr(err) {
			return canRetry, err
		}
		return false, nil
	}, retry.Attempts(attempts),
		retry.RetryImmediately(func(error) bool {
			if mismatched == nil {
				return false
			}
			// Refresh only when another attempt is allowed. Compare connection
			// identities, since a concurrent reset may already have changed NodeID.
			wrapper, err := c.GetGrpcClient(ctx)
			if err != nil {
				// Let the next attempt return terminal acquisition errors promptly.
				return ctx.Err() != nil || IsConnectionClosingErr(err)
			}
			if wrapper.nodeID != mismatched.nodeID {
				return true
			}
			// A stale eager reconnect must not replace discovery after backoff:
			// the new session may become visible while this call is sleeping.
			// resetConnection only removes this wrapper, preserving a concurrent
			// replacement installed by another caller.
			c.resetConnection(wrapper, true)
			return false
		}),
		// Because the previous InitialBackoff and MaxBackoff were float, and the unit was s.
		// For compatibility, this is multiplied by 1000.
		retry.Sleep(time.Duration(c.InitialBackoff*1000)*time.Millisecond),
		retry.MaxSleepTime(time.Duration(c.MaxBackoff*1000)*time.Millisecond))
	// default value list: MaxAttempts 10, InitialBackoff 0.2s, MaxBackoff 10s
	// and consume 42.6s if all retry failed
	if err != nil {
		if !dispatched && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
			return generic.Zero[T](), &requestNotDispatchedError{cause: err}
		}
		// make the error more friendly to user
		if IsCrossClusterRoutingErr(err) {
			err = merr.ErrServiceUnavailable
		}

		return generic.Zero[T](), err
	}

	return ret, nil
}

// Call does a grpc call
func (c *ClientBase[T]) Call(ctx context.Context, caller func(client T) (any, error)) (any, error) {
	if !funcutil.CheckCtxValid(ctx) {
		return generic.Zero[T](), &requestNotDispatchedError{cause: ctx.Err()}
	}

	ret, err := c.call(ctx, caller)
	if err != nil {
		traceErr := errors.Wrapf(err, "stack trace: %s", tracer.StackTrace())
		mlog.Warn(ctx, "ClientBase Call grpc call get error",
			mlog.String("role", c.GetRole()),
			mlog.String("address", c.GetAddr()),
			mlog.Err(traceErr),
		)
		return generic.Zero[T](), traceErr
	}
	return ret, err
}

// ReCall does the grpc call twice
func (c *ClientBase[T]) ReCall(ctx context.Context, caller func(client T) (any, error)) (any, error) {
	// All retry operations are done in `call` function.
	return c.Call(ctx, caller)
}

// Close close the client connection
func (c *ClientBase[T]) Close() error {
	c.grpcClientMtx.Lock()
	if !c.closed && c.closedCh != nil {
		close(c.closedCh)
	}
	c.closed = true
	if c.connecting != nil && c.connecting.cancel != nil {
		c.connecting.cancel()
	}
	wrapper := c.grpcClient
	c.grpcClient = nil
	c.grpcClientMtx.Unlock()
	if wrapper != nil {
		return wrapper.Close()
	}
	return nil
}

// SetNodeID set ID role of client
func (c *ClientBase[T]) SetNodeID(nodeID int64) {
	c.NodeID.Store(nodeID)
}

// GetNodeID returns ID of client
func (c *ClientBase[T]) GetNodeID() int64 {
	return c.NodeID.Load()
}

// SetSession set session role of client
func (c *ClientBase[T]) SetSession(sess *sessionutil.Session) {
	c.sess = sess
}

func IsCrossClusterRoutingErr(err error) bool {
	if err == nil {
		return false
	}
	// GRPC utilizes `status.Status` to encapsulate errors,
	// hence it is not viable to employ the `errors.Is` for assessment.
	return strings.Contains(err.Error(), merr.ErrServiceCrossClusterRouting.Error())
}

func IsServerIDMismatchErr(err error) bool {
	if err == nil {
		return false
	}
	// GRPC utilizes `status.Status` to encapsulate errors,
	// hence it is not viable to employ the `errors.Is` for assessment.
	return strings.Contains(err.Error(), merr.ErrNodeNotMatch.Error())
}

func IsConnectionClosingErr(err error) bool {
	return errors.Is(err, grpc.ErrClientConnClosing)
}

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

package etcd

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/cockroachdb/errors"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/server/v3/embed"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// isGRPCRequestTimeout reports whether err wraps a remote gRPC deadline status,
// including etcd <= 3.5.9's codes.Unknown "context deadline exceeded" form.
// etcd <= 3.5.9 links grpc-go v1.41.0, which converts a raw
// context.DeadlineExceeded returned by linearizableReadLoop / togRPCError into
// codes.Unknown. Local context.DeadlineExceeded is deliberately excluded so
// callers can distinguish a server timeout from their own expired context.
func isGRPCRequestTimeout(err error) bool {
	// Unwrap the inner gRPC status directly: status.FromError overwrites
	// Message() with err.Error() when matching a wrapped error, which would
	// hide the exact description from etcd below.
	var gs interface{ GRPCStatus() *status.Status }
	if errors.As(err, &gs) {
		if st := gs.GRPCStatus(); st != nil {
			if st.Code() == codes.DeadlineExceeded {
				return true
			}
			if st.Code() == codes.Unknown && st.Message() == context.DeadlineExceeded.Error() {
				return true
			}
		}
	}
	return false
}

// IsRequestTimeout reports whether a single etcd request exceeded its deadline.
// A caller retrying a background read must also honor its own context.
func IsRequestTimeout(err error) bool {
	return errors.Is(err, context.DeadlineExceeded) || isGRPCRequestTimeout(err)
}

// IsRetriableWatchErr reports whether an etcd watch error can be recovered by
// re-establishing the watch.
//
// It returns true for:
//   - ErrCompacted: the watched revision has been compacted; re-watch from a
//     fresh revision (pre-existing behavior).
//   - transient server errors (see IsRetriableEtcdErr): with etcd auth
//     enabled, clientv3 authenticates before opening every watch stream.
//     Authenticate is a raft request, so it fails with leader changed, no
//     leader, server stopped, request timed out, ... while a member restarts
//     or the cluster elects a leader. Authenticate also starts with a
//     linearizableReadNotify, so server-side read timeouts surface as gRPC
//     DeadlineExceeded (or codes.Unknown "context deadline exceeded" on
//     etcd <= 3.5.9). clientv3 treats these non-Unavailable errors as halt
//     errors, canceling the watch instead of reconnecting. The watch owner
//     must re-establish the watch once etcd recovers.
//   - auth-token errors (ErrInvalidAuthToken, ErrUserEmpty, ErrAuthOldRevision):
//     with etcd auth enabled, the auth token held by a client can be
//     invalidated server-side (the default "simple" token is GC'd after idle
//     TTL, is member-local, and is lost on member restart). A long-idle standby
//     coordinator hits this on promotion. clientv3 treats the resulting
//     Unauthenticated error on an already-established watch stream as a halt
//     error (see isHaltErr) and tears the stream down WITHOUT refreshing the
//     token, so the watch owner must re-watch. Re-watching issues a unary
//     request first, which goes through clientv3's unary retry interceptor and
//     refreshes the auth token, so the new watch stream recovers.
//
// Genuine authorization failures (permission denied, bad credentials) carry
// different codes (PermissionDenied, InvalidArgument, FailedPrecondition) and
// are deliberately NOT retriable. We match the etcd sentinels via errors.Is
// rather than the raw gRPC Unauthenticated code: clientv3 maps watch errors
// back to these sentinels (v3rpc.Error), and ErrInvalidAuthToken is the only
// source of Unauthenticated, so matching the sentinel is both sufficient and
// narrower than trusting the code.
func IsRetriableWatchErr(err error) bool {
	if err == nil || errors.IsAny(err, context.Canceled, context.DeadlineExceeded) {
		return false
	}
	return errors.Is(err, rpctypes.ErrCompacted) ||
		errors.Is(err, rpctypes.ErrInvalidAuthToken) ||
		errors.Is(err, rpctypes.ErrUserEmpty) ||
		errors.Is(err, rpctypes.ErrAuthOldRevision) ||
		isGRPCRequestTimeout(err) ||
		IsRetriableEtcdErr(err)
}

// IsRetriableEtcdErr reports whether an etcd error is transient and safe to
// retry the same request against.
//
// etcd marks every server-side availability error (leader changed, no leader,
// server stopped, the request-timeout family, unhealthy cluster, ...) with
// codes.Unavailable, the same criterion clientv3 itself uses to decide that an
// immutable request may be retried. The error reaches callers either as a gRPC
// status or, once clientv3 has converted it, as an rpctypes.EtcdError carrying
// that code, so both forms are classified by code rather than by enumerating
// sentinels. A generic gRPC Unavailable (no connection established yet) is
// covered by the same rule. Two transient errors use other codes and are
// matched explicitly: ErrNotLeader (FailedPrecondition) and ErrTooManyRequests
// (ResourceExhausted, which etcd also uses for the non-transient
// "database space exceeded").
//
// Genuine authorization failures, permission denials, data loss (corrupt
// cluster), quota exhaustion and other non-transient errors carry different
// codes and are deliberately NOT retriable.
func IsRetriableEtcdErr(err error) bool {
	if err == nil {
		return false
	}
	// Context cancellation / deadline is a terminal condition, never retried.
	if errors.IsAny(err, context.Canceled, context.DeadlineExceeded) {
		return false
	}
	if errors.Is(err, rpctypes.ErrNotLeader) || errors.Is(err, rpctypes.ErrTooManyRequests) {
		return true
	}
	var etcdErr rpctypes.EtcdError
	if errors.As(err, &etcdErr) {
		return etcdErr.Code() == codes.Unavailable
	}
	return status.Code(err) == codes.Unavailable
}

type ClientOption func(*clientv3.Config)

// IsRetriableStartupErr includes RPC deadlines while the component is waiting to serve.
// The caller's context controls the lifetime of the retry loop.
func IsRetriableStartupErr(err error) bool {
	return IsRequestTimeout(err) || IsRetriableEtcdErr(err)
}

// StartupErrorCategory returns a diagnostic safe to log even when the wrapped
// error contains credentials, certificate paths or transport details.
func StartupErrorCategory(err error) string {
	switch {
	case IsRequestTimeout(err):
		return codes.DeadlineExceeded.String()
	case errors.Is(err, context.Canceled):
		return codes.Canceled.String()
	case errors.IsAny(err, rpctypes.ErrAuthFailed, rpctypes.ErrGRPCAuthFailed):
		return "AuthenticationFailed"
	case errors.Is(err, os.ErrNotExist):
		return "FileNotFound"
	case errors.Is(err, os.ErrPermission):
		return "FilePermissionDenied"
	case errors.Is(err, merr.ErrParameterInvalid):
		return "InvalidConfiguration"
	}
	var etcdErr rpctypes.EtcdError
	if errors.As(err, &etcdErr) {
		return etcdErr.Code().String()
	}
	return status.Code(err).String()
}

// RetryAtStartup waits for a temporarily unavailable etcd until startup is canceled.
// Each individual operation must have its own deadline. Keep connection details
// out of bootstrap logs (errors may include endpoints or certificate paths).
func RetryAtStartup(ctx context.Context, operation func() error) error {
	policy := backoff.NewExponentialBackOff()
	policy.InitialInterval = 200 * time.Millisecond
	policy.MaxInterval = 2 * time.Second // with jitter, at most three seconds
	policy.MaxElapsedTime = 0
	return backoff.RetryNotify(func() error {
		if err := ctx.Err(); err != nil {
			return backoff.Permanent(err)
		}
		err := operation()
		if err != nil && !IsRetriableStartupErr(err) {
			return backoff.Permanent(err)
		}
		return err
	}, backoff.WithContext(policy, ctx), func(err error, delay time.Duration) {
		mlog.RatedWarn(ctx, 0.2, "waiting for etcd during startup", mlog.String("errorCategory", StartupErrorCategory(err)), mlog.Duration("retryAfter", delay))
	})
}

// WithDialTimeout overrides the etcd client dial timeout. A non-positive value keeps the default.
func WithDialTimeout(dialTimeout time.Duration) ClientOption {
	return func(cfg *clientv3.Config) {
		if dialTimeout > 0 {
			cfg.DialTimeout = dialTimeout
		}
	}
}

// WithDialKeepAlive configures gRPC keepalive and autosync behaviors for the etcd client.
func WithDialKeepAlive(dialKeepAliveTime, dialKeepAliveTimeout time.Duration) ClientOption {
	return func(cfg *clientv3.Config) {
		if dialKeepAliveTime > 0 {
			cfg.DialKeepAliveTime = dialKeepAliveTime
		}
		if dialKeepAliveTimeout > 0 {
			cfg.DialKeepAliveTimeout = dialKeepAliveTimeout
		}
	}
}

func applyClientOptions(cfg *clientv3.Config, opts ...ClientOption) {
	for _, opt := range opts {
		if opt != nil {
			opt(cfg)
		}
	}
}

// GetEtcdClient returns etcd client
// should only used for test
func GetEtcdClient(
	useEmbedEtcd bool,
	useSSL bool,
	endpoints []string,
	certFile string,
	keyFile string,
	caCertFile string,
	minVersion string,
	opts ...ClientOption,
) (*clientv3.Client, error) {
	// Also used while initializing configuration sources: connection targets
	// and transport/auth settings must not appear in constructor diagnostics.
	mlog.Info(context.TODO(), "create etcd client",
		mlog.Bool("useEmbedEtcd", useEmbedEtcd),
		mlog.Int("endpointCount", len(endpoints)))
	if useEmbedEtcd {
		return GetEmbedEtcdClient()
	}
	if useSSL {
		return GetRemoteEtcdSSLClient(endpoints, certFile, keyFile, caCertFile, minVersion, opts...)
	}
	return GetRemoteEtcdClient(endpoints, opts...)
}

// GetRemoteEtcdClient returns client of remote etcd by given endpoints
func GetRemoteEtcdClient(endpoints []string, opts ...ClientOption) (*clientv3.Client, error) {
	cfg := clientv3.Config{
		Endpoints:   endpoints,
		DialTimeout: 5 * time.Second,
		DialOptions: []grpc.DialOption{
			grpc.WithBlock(),
		},
	}
	applyClientOptions(&cfg, opts...)
	return clientv3.New(cfg)
}

func GetRemoteEtcdClientWithAuth(endpoints []string, userName, password string, opts ...ClientOption) (*clientv3.Client, error) {
	cfg := clientv3.Config{
		Endpoints:   endpoints,
		DialTimeout: 5 * time.Second,
		Username:    userName,
		Password:    password,
		DialOptions: []grpc.DialOption{
			grpc.WithBlock(),
		},
	}
	applyClientOptions(&cfg, opts...)
	return clientv3.New(cfg)
}

func GetRemoteEtcdSSLClient(endpoints []string, certFile string, keyFile string, caCertFile string, minVersion string, opts ...ClientOption) (*clientv3.Client, error) {
	var cfg clientv3.Config
	return GetRemoteEtcdSSLClientWithCfg(endpoints, certFile, keyFile, caCertFile, minVersion, cfg, opts...)
}

func GetRemoteEtcdSSLClientWithCfg(endpoints []string, certFile string, keyFile string, caCertFile string, minVersion string, cfg clientv3.Config, opts ...ClientOption) (*clientv3.Client, error) {
	cfg.Endpoints = endpoints
	cfg.DialTimeout = 5 * time.Second
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, merr.Wrap(err, "load etcd cert key pair error")
	}
	caCert, err := os.ReadFile(caCertFile)
	if err != nil {
		return nil, merr.Wrapf(err, "load etcd CACert file error, filename = %s", caCertFile)
	}

	caCertPool := x509.NewCertPool()
	caCertPool.AppendCertsFromPEM(caCert)
	cfg.TLS = &tls.Config{
		MinVersion: tls.VersionTLS13,
		Certificates: []tls.Certificate{
			cert,
		},
		RootCAs: caCertPool,
	}
	switch minVersion {
	case "1.0":
		cfg.TLS.MinVersion = tls.VersionTLS10
	case "1.1":
		cfg.TLS.MinVersion = tls.VersionTLS11
	case "1.2":
		cfg.TLS.MinVersion = tls.VersionTLS12
	case "1.3":
		cfg.TLS.MinVersion = tls.VersionTLS13
	default:
		cfg.TLS.MinVersion = 0
	}

	if cfg.TLS.MinVersion == 0 {
		return nil, merr.WrapErrParameterInvalidMsg("unknown TLS version,%s", minVersion)
	}

	cfg.DialOptions = append(cfg.DialOptions, grpc.WithBlock())
	applyClientOptions(&cfg, opts...)

	return clientv3.New(cfg)
}

func CreateEtcdClient(
	useEmbedEtcd bool,
	enableAuth bool,
	userName,
	password string,
	useSSL bool,
	endpoints []string,
	certFile string,
	keyFile string,
	caCertFile string,
	minVersion string,
	opts ...ClientOption,
) (*clientv3.Client, error) {
	if !enableAuth || useEmbedEtcd {
		return GetEtcdClient(useEmbedEtcd, useSSL, endpoints, certFile, keyFile, caCertFile, minVersion, opts...)
	}
	mlog.Info(context.TODO(), "create etcd client",
		mlog.Bool("useEmbedEtcd", useEmbedEtcd),
		mlog.Int("endpointCount", len(endpoints)))
	if useSSL {
		return GetRemoteEtcdSSLClientWithCfg(endpoints, certFile, keyFile, caCertFile, minVersion, clientv3.Config{Username: userName, Password: password}, opts...)
	}
	return GetRemoteEtcdClientWithAuth(endpoints, userName, password, opts...)
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}

// SaveByBatchWithLimit is SaveByBatch with customized limit.
func SaveByBatchWithLimit(kvs map[string]string, limit int, op func(partialKvs map[string]string) error) error {
	if len(kvs) == 0 {
		return nil
	}

	keys := make([]string, 0, len(kvs))
	values := make([]string, 0, len(kvs))

	for k, v := range kvs {
		keys = append(keys, k)
		values = append(values, v)
	}

	for i := 0; i < len(kvs); i = i + limit {
		end := min(i+limit, len(keys))
		batch, err := buildKvGroup(keys[i:end], values[i:end])
		if err != nil {
			return err
		}

		if err := op(batch); err != nil {
			return err
		}
	}
	return nil
}

func RemoveByBatchWithLimit(removals []string, limit int, op func(partialKeys []string) error) error {
	if len(removals) == 0 {
		return nil
	}

	for i := 0; i < len(removals); i = i + limit {
		end := min(i+limit, len(removals))
		batch := removals[i:end]
		if err := op(batch); err != nil {
			return err
		}
	}
	return nil
}

func buildKvGroup(keys, values []string) (map[string]string, error) {
	if len(keys) != len(values) {
		return nil, merr.WrapErrParameterInvalidMsg("length of keys (%d) and values (%d) are not equal", len(keys), len(values))
	}
	ret := make(map[string]string, len(keys))
	for i, k := range keys {
		_, ok := ret[k]
		if ok {
			return nil, merr.WrapErrParameterInvalidMsg("duplicated key was found: %s", k)
		}
		ret[k] = values[i]
	}
	return ret, nil
}

// GetEmbedEtcdEndpoints returns etcd listener address for endpoint config.
func GetEmbedEtcdEndpoints(server *embed.Etcd) []string {
	addrs := make([]string, 0, len(server.Clients))
	for _, l := range server.Clients {
		addrs = append(addrs, l.Addr().String())
	}
	return addrs
}

func HealthCheck(useEmbedEtcd bool,
	enableAuth bool,
	userName,
	password string,
	useSSL bool,
	endpoints []string,
	certFile string,
	keyFile string,
	caCertFile string,
	minVersion string,
) common.MetaClusterStatus {
	var healthList []common.EPHealth
	clusterStatus := common.MetaClusterStatus{MetaType: util.MetaStoreTypeEtcd}

	client, err := CreateEtcdClient(useEmbedEtcd, enableAuth, userName, password, useSSL, endpoints, certFile, keyFile, caCertFile, minVersion)
	if err != nil {
		clusterStatus.Reason = fmt.Sprintf("establish client connection failed, err: %v", err)
		return clusterStatus
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	defer client.Close()
	resp, err := client.MemberList(ctx)
	if err != nil {
		clusterStatus.Reason = fmt.Sprintf("got member list failed, err: %v", err)
		return clusterStatus
	}

	var wg sync.WaitGroup
	hch := make(chan common.EPHealth, len(resp.Members))
	for _, member := range resp.Members {
		wg.Add(1)
		member := member
		go func() {
			defer wg.Done()
			ep := member.ClientURLs[0]
			client, err := CreateEtcdClient(useEmbedEtcd, enableAuth, userName, password, useSSL, member.ClientURLs, certFile, keyFile, caCertFile, minVersion)
			if err != nil {
				hch <- common.EPHealth{EP: ep, Health: false, Reason: err.Error()}
				return
			}

			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			defer client.Close()

			_, err = client.Get(ctx, "health")
			eh := common.EPHealth{EP: ep, Health: false}

			// permission denied is OK since proposal goes through consensus to get it
			if err == nil || errors.Is(err, rpctypes.ErrPermissionDenied) {
				eh.Health = true
			} else {
				eh.Reason = err.Error()
			}

			if eh.Health {
				resp, err := client.AlarmList(ctx)
				if err == nil && len(resp.Alarms) > 0 {
					eh.Health = false
					eh.Reason = "Active Alarm(s): "
					for _, v := range resp.Alarms {
						switch v.Alarm {
						case etcdserverpb.AlarmType_NOSPACE:
							eh.Reason = eh.Reason + "NOSPACE "
						case etcdserverpb.AlarmType_CORRUPT:
							eh.Reason = eh.Reason + "CORRUPT "
						default:
							eh.Reason = eh.Reason + "UNKNOWN "
						}
					}
				} else if err != nil {
					eh.Health = false
					eh.Reason = "Unable to fetch the alarm list"
				}
			}
			hch <- eh
		}()
	}

	wg.Wait()
	close(hch)

	var hasUnhealthyEP bool
	for h := range hch {
		healthList = append(healthList, h)
		if !h.Health {
			hasUnhealthyEP = true
		}
	}

	if hasUnhealthyEP {
		clusterStatus.Reason = "some members are unavailable"
	} else {
		clusterStatus.Health = true
	}
	clusterStatus.Members = healthList
	return clusterStatus
}

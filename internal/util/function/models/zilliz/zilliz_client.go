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

package zilliz

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/binary"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/time/rate"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"

	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/modelservicepb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const (
	// defaultConnectTimeout bounds one connection attempt: DNS, TCP, TLS and the
	// HTTP/2 preface exchange. The model service sits across the network behind
	// TLS, so this is far above the 200ms the internal gRPC clients use, and
	// matches the Go SDK.
	defaultConnectTimeout = 3 * time.Second
	// defaultKeepAliveTime is the idle interval between keepalive pings. It stays
	// well below cloud load balancer idle timeouts, which are minutes long.
	defaultKeepAliveTime = 30 * time.Second
	// defaultKeepAliveTimeout is how long to wait for a ping ack before the
	// connection is considered dead. It matches the Go SDK and the Milvus servers.
	defaultKeepAliveTimeout = 10 * time.Second
)

type clientConfig struct {
	endpoint           string
	enableTLS          bool
	caPemPath          string
	serverNameOverride string
	MaxRecvMsgSize     int
	MaxSendMsgSize     int
	// ConnectTimeout bounds each connection attempt of the shared connection. It
	// does not bound requests: each request keeps its own deadline.
	ConnectTimeout   time.Duration
	KeepAliveTime    time.Duration
	KeepAliveTimeout time.Duration
}

func defaultClientConfig(endpoint string, enableTLS bool, caPemPath string, serverNameOverride string) *clientConfig {
	return &clientConfig{
		endpoint:           endpoint,
		enableTLS:          enableTLS,
		caPemPath:          caPemPath,
		serverNameOverride: serverNameOverride,
		MaxRecvMsgSize:     1024 * 1024 * 100, // 100MB
		MaxSendMsgSize:     1024 * 1024 * 100, // 100MB
		ConnectTimeout:     defaultConnectTimeout,
		KeepAliveTime:      defaultKeepAliveTime,
		KeepAliveTimeout:   defaultKeepAliveTimeout,
	}
}

type clientManager struct {
	mu     sync.Mutex
	conn   *grpc.ClientConn
	config *clientConfig
}

// loadConfig builds the client config from the function.models.zilliz.* group.
// The config manager lowercases keys, so keys are matched case-insensitively.
func loadConfig(rawConfig map[string]string) (*clientConfig, error) {
	config := make(map[string]string, len(rawConfig))
	for k, v := range rawConfig {
		config[strings.ToLower(k)] = v
	}
	endpoint := config["endpoint"]
	if endpoint == "" {
		return nil, merr.WrapErrParameterInvalidMsg("zilliz client config error, lost endpoint config")
	}
	enableTLSStr := config["enabletls"]
	enableTLS := false
	if enableTLSStr != "" {
		var err error
		if enableTLS, err = strconv.ParseBool(enableTLSStr); err != nil {
			return nil, merr.Wrapf(err, "zilliz client config err: enableTLS:%s is not bool", enableTLSStr)
		}
	}
	var conf *clientConfig
	if enableTLS {
		conf = defaultClientConfig(endpoint, enableTLS, config["certfile"], config["servernameoverride"])
	} else {
		conf = defaultClientConfig(endpoint, enableTLS, "", "")
	}
	conf.ConnectTimeout = parseDurationConfig(config, "connecttimeout", conf.ConnectTimeout)
	conf.KeepAliveTime = parseDurationConfig(config, "keepalivetime", conf.KeepAliveTime)
	conf.KeepAliveTimeout = parseDurationConfig(config, "keepalivetimeout", conf.KeepAliveTimeout)
	return conf, nil
}

// parseDurationConfig reads an optional duration such as "3s" or "500ms". A
// missing key keeps the default. An invalid or non-positive value also keeps
// the default and logs a warning, so a typo in the operator config does not
// fail every model call. The value is not logged: the whole group is sensitive.
func parseDurationConfig(config map[string]string, key string, defaultValue time.Duration) time.Duration {
	value := config[key]
	if value == "" {
		return defaultValue
	}
	d, err := time.ParseDuration(value)
	if err != nil || d <= 0 {
		mlog.RatedWarn(context.TODO(), rate.Every(time.Minute), "invalid zilliz model client duration config, using default",
			mlog.String("key", key), mlog.Duration("default", defaultValue))
		return defaultValue
	}
	return d
}

func (m *clientManager) GetConn(clientConf *clientConfig) (*grpc.ClientConn, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.conn != nil {
		// Rebuild on any config change, not only the endpoint, so that TLS and
		// timeout changes take effect. Requests still on the old connection fail.
		if *clientConf != *m.config {
			err := m.conn.Close()
			if err != nil {
				mlog.Warn(context.TODO(), "Close connect failed", mlog.String("endpoint", m.config.endpoint), mlog.Err(err))
			}
			m.conn = nil
		} else {
			state := m.conn.GetState()
			if state == connectivity.Ready || state == connectivity.Idle || state == connectivity.Connecting {
				return m.conn, nil
			}
			_ = m.conn.Close()
			m.conn = nil
		}
	}
	creds, err := transportCredentials(clientConf)
	if err != nil {
		return nil, err
	}

	// The dial does not block, so its context never bounds the connection.
	// ConnectTimeout bounds each connection attempt instead.
	conn, err := grpc.DialContext(
		context.Background(),
		clientConf.endpoint,
		grpc.WithTransportCredentials(creds),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallRecvMsgSize(clientConf.MaxRecvMsgSize),
			grpc.MaxCallSendMsgSize(clientConf.MaxSendMsgSize),
			grpc.UseCompressor("gzip"),
		),
		grpc.WithKeepaliveParams(keepalive.ClientParameters{
			Time:                clientConf.KeepAliveTime,
			Timeout:             clientConf.KeepAliveTimeout,
			PermitWithoutStream: true,
		}),
		grpc.WithConnectParams(grpc.ConnectParams{
			Backoff: backoff.Config{
				BaseDelay:  100 * time.Millisecond,
				Multiplier: 1.6,
				Jitter:     0.2,
				MaxDelay:   3 * time.Second,
			},
			MinConnectTimeout: clientConf.ConnectTimeout,
		}),
	)
	if err != nil {
		return nil, err
	}
	m.config = clientConf
	m.conn = conn
	return conn, nil
}

// transportCredentials returns plaintext credentials when TLS is off.
// Otherwise it verifies the server against certFile when one is set, and
// against the system roots when not.
func transportCredentials(conf *clientConfig) (credentials.TransportCredentials, error) {
	if !conf.enableTLS {
		return insecure.NewCredentials(), nil
	}
	if conf.caPemPath == "" {
		return credentials.NewTLS(&tls.Config{
			ServerName: conf.serverNameOverride,
			MinVersion: tls.VersionTLS12,
		}), nil
	}
	return credentials.NewClientTLSFromFile(conf.caPemPath, conf.serverNameOverride)
}

func (m *clientManager) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.conn != nil {
		err := m.conn.Close()
		m.conn = nil
		return err
	}
	return nil
}

var (
	globalClientManager *clientManager
	globalClientOnce    sync.Once
)

func getClientManager() *clientManager {
	globalClientOnce.Do(func() {
		globalClientManager = &clientManager{}
	})
	return globalClientManager
}

type ZillizClient struct {
	modelDeploymentID string
	clusterID         string
	dbName            string
	conn              *grpc.ClientConn
	timeout           time.Duration
}

func NewZilliClient(modelDeploymentID string, clusterID string, dbName string, info map[string]string, timeoutMs int64) (*ZillizClient, error) {
	mgr := getClientManager()
	clientConf, err := loadConfig(info)
	if err != nil {
		return nil, err
	}
	conn, err := mgr.GetConn(clientConf)
	if err != nil {
		// failing to connect to the model serving backend is transient
		return nil, merr.WrapErrServiceUnavailable(err.Error(), "connect model serving failed")
	}
	timeout := time.Duration(timeoutMs) * time.Millisecond
	if timeout <= 0 {
		timeout = 30000 * time.Millisecond
	}
	return &ZillizClient{
		modelDeploymentID: modelDeploymentID,
		clusterID:         clusterID,
		dbName:            dbName,
		conn:              conn,
		timeout:           timeout,
	}, nil
}

func NewZilliClientForTests(modelDeploymentID string, clusterID string, dbName string, conn *grpc.ClientConn, timeoutMs int64) *ZillizClient {
	timeout := 30000 * time.Millisecond
	if timeoutMs > 0 {
		timeout = time.Duration(timeoutMs) * time.Millisecond
	}
	return &ZillizClient{
		modelDeploymentID: modelDeploymentID,
		clusterID:         clusterID,
		dbName:            dbName,
		conn:              conn,
		timeout:           timeout,
	}
}

func (c *ZillizClient) requestContext(ctx context.Context) (context.Context, context.CancelFunc) {
	timeout := c.timeout
	if timeout <= 0 {
		timeout = 30000 * time.Millisecond
	}
	requestCtx, cancel := context.WithTimeout(ctx, timeout)
	return c.setMeta(requestCtx), cancel
}

func (c *ZillizClient) setMeta(ctx context.Context) context.Context {
	md := metadata.Pairs(
		"instance-id", c.clusterID,
		"model-deployment-id", c.modelDeploymentID,
		"db-name", c.dbName,
	)
	ctx = metadata.NewOutgoingContext(ctx, md)
	return ctx
}

// checkResponseStatus returns the failure the model service reported in the
// response body. Every model service response carries its own Status next to
// the payload, so a nil gRPC error alone does not mean the call succeeded: a
// non-zero code is a failure even when the RPC itself returned normally. A
// missing Status is treated as success, as before.
func checkResponseStatus(status *modelservicepb.Status) error {
	if status.GetCode() != 0 {
		return merr.WrapErrFunctionFailedMsg("model service returned error, code: %d, msg: %s", status.GetCode(), status.GetMsg())
	}
	return nil
}

func (c *ZillizClient) Embedding(ctx context.Context, texts []string, params map[string]string) ([][]float32, error) {
	stub := modelservicepb.NewTextEmbeddingServiceClient(c.conn)
	req := &modelservicepb.TextEmbeddingRequest{
		Texts:  texts,
		Params: params,
	}
	callCtx, cancel := c.requestContext(ctx)
	defer cancel()
	res, err := stub.Embedding(callCtx, req)
	if err != nil {
		return nil, err
	}
	if err := checkResponseStatus(res.GetStatus()); err != nil {
		return nil, err
	}
	embds := make([][]float32, 0, len(res.GetResults()))
	for _, ret := range res.GetResults() {
		reader := bytes.NewReader(ret.Dense.Data)
		n := len(ret.Dense.Data) / 4
		embd := make([]float32, n)
		err := binary.Read(reader, binary.LittleEndian, &embd)
		if err != nil {
			return nil, err
		}
		embds = append(embds, embd)
	}

	return embds, nil
}

func (c *ZillizClient) Rerank(ctx context.Context, query string, texts []string, params map[string]string) ([]float32, error) {
	stub := modelservicepb.NewRerankServiceClient(c.conn)
	req := &modelservicepb.TextRerankRequest{
		Query:     query,
		Documents: texts,
		Params:    params,
	}
	callCtx, cancel := c.requestContext(ctx)
	defer cancel()
	res, err := stub.Rerank(callCtx, req)
	if err != nil {
		return nil, err
	}
	if err := checkResponseStatus(res.GetStatus()); err != nil {
		return nil, err
	}
	return res.Scores, nil
}

func (c *ZillizClient) Highlight(ctx context.Context, query string, texts []string, params map[string]string) ([][]string, [][]float32, error) {
	stub := modelservicepb.NewHighlightServiceClient(c.conn)
	req := &modelservicepb.HighlightRequest{
		Query:     query,
		Documents: texts,
		Params:    params,
	}
	callCtx, cancel := c.requestContext(ctx)
	defer cancel()
	res, err := stub.Highlight(callCtx, req)
	if err != nil {
		return nil, nil, err
	}
	if err := checkResponseStatus(res.GetStatus()); err != nil {
		return nil, nil, err
	}
	highlights := make([][]string, 0, len(res.GetResults()))
	scores := make([][]float32, 0, len(res.GetResults()))
	for _, ret := range res.GetResults() {
		sentences := ret.GetSentences()
		retScores := ret.GetScores()

		// Handle nil cases
		if sentences == nil {
			sentences = []string{}
		}
		if retScores == nil {
			retScores = []float32{}
		}

		if len(sentences) != len(retScores) {
			return nil, nil, merr.WrapErrFunctionFailedMsg("sentences length %d does not match scores length %d", len(sentences), len(retScores))
		}
		highlights = append(highlights, sentences)
		scores = append(scores, retScores)
	}
	return highlights, scores, nil
}

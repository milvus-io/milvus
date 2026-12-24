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
	"context"
	"encoding/binary"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"
	_ "google.golang.org/grpc/encoding/gzip"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/milvus-io/milvus/pkg/v3/config"
	"github.com/milvus-io/milvus/pkg/v3/proto/modelservicepb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const bufSize = 1024 * 1024

// Mock server for testing
type mockTextEmbeddingServer struct {
	modelservicepb.UnimplementedTextEmbeddingServiceServer
	response *modelservicepb.TextEmbeddingResponse
	err      error
}

func (m *mockTextEmbeddingServer) Embedding(ctx context.Context, req *modelservicepb.TextEmbeddingRequest) (*modelservicepb.TextEmbeddingResponse, error) {
	if m.err != nil {
		return nil, m.err
	}
	return m.response, nil
}

type mockRerankServer struct {
	modelservicepb.UnimplementedRerankServiceServer
	response *modelservicepb.TextRerankResponse
	err      error
}

func (m *mockRerankServer) Rerank(ctx context.Context, req *modelservicepb.TextRerankRequest) (*modelservicepb.TextRerankResponse, error) {
	if m.err != nil {
		return nil, m.err
	}
	return m.response, nil
}

type mockHighlightServer struct {
	modelservicepb.UnimplementedHighlightServiceServer
	response *modelservicepb.HighlightResponse
	err      error
}

func (m *mockHighlightServer) Highlight(ctx context.Context, req *modelservicepb.HighlightRequest) (*modelservicepb.HighlightResponse, error) {
	if m.err != nil {
		return nil, m.err
	}
	return m.response, nil
}

func TestLoadConfig(t *testing.T) {
	tests := []struct {
		name        string
		config      map[string]string
		expectError bool
		expected    *clientConfig
	}{
		{
			name: "valid config without TLS",
			config: map[string]string{
				"endpoint": "localhost:8080",
			},
			expectError: false,
			expected: &clientConfig{
				endpoint:           "localhost:8080",
				enableTLS:          false,
				caPemPath:          "",
				serverNameOverride: "",
				MaxRecvMsgSize:     1024 * 1024 * 100,
				MaxSendMsgSize:     1024 * 1024 * 100,
				ConnectTimeout:     3 * time.Second,
				KeepAliveTime:      30 * time.Second,
				KeepAliveTimeout:   10 * time.Second,
			},
		},
		{
			name: "valid config with TLS",
			config: map[string]string{
				"endpoint":           "localhost:8080",
				"enableTLS":          "true",
				"certFile":           "/path/to/cert.pem",
				"serverNameOverride": "example.com",
			},
			expectError: false,
			expected: &clientConfig{
				endpoint:           "localhost:8080",
				enableTLS:          true,
				caPemPath:          "/path/to/cert.pem",
				serverNameOverride: "example.com",
				MaxRecvMsgSize:     1024 * 1024 * 100,
				MaxSendMsgSize:     1024 * 1024 * 100,
				ConnectTimeout:     3 * time.Second,
				KeepAliveTime:      30 * time.Second,
				KeepAliveTimeout:   10 * time.Second,
			},
		},
		{
			name: "missing endpoint",
			config: map[string]string{
				"enableTLS": "false",
			},
			expectError: true,
		},
		{
			name: "invalid enableTLS value",
			config: map[string]string{
				"endpoint":  "localhost:8080",
				"enableTLS": "invalid",
			},
			expectError: true,
		},
		{
			name: "enableTLS false string",
			config: map[string]string{
				"endpoint":  "localhost:8080",
				"enableTLS": "false",
			},
			expectError: false,
			expected: &clientConfig{
				endpoint:           "localhost:8080",
				enableTLS:          false,
				caPemPath:          "",
				serverNameOverride: "",
				MaxRecvMsgSize:     1024 * 1024 * 100,
				MaxSendMsgSize:     1024 * 1024 * 100,
				ConnectTimeout:     3 * time.Second,
				KeepAliveTime:      30 * time.Second,
				KeepAliveTimeout:   10 * time.Second,
			},
		},
		{
			// The config manager delivers keys in lower case.
			name: "lowercase keys",
			config: map[string]string{
				"endpoint":           "localhost:8080",
				"enabletls":          "true",
				"certfile":           "/path/to/cert.pem",
				"servernameoverride": "example.com",
			},
			expectError: false,
			expected: &clientConfig{
				endpoint:           "localhost:8080",
				enableTLS:          true,
				caPemPath:          "/path/to/cert.pem",
				serverNameOverride: "example.com",
				MaxRecvMsgSize:     1024 * 1024 * 100,
				MaxSendMsgSize:     1024 * 1024 * 100,
				ConnectTimeout:     3 * time.Second,
				KeepAliveTime:      30 * time.Second,
				KeepAliveTimeout:   10 * time.Second,
			},
		},
		{
			name: "custom timeouts",
			config: map[string]string{
				"endpoint":         "localhost:8080",
				"connectTimeout":   "500ms",
				"keepAliveTime":    "1m",
				"keepAliveTimeout": "5s",
			},
			expectError: false,
			expected: &clientConfig{
				endpoint:         "localhost:8080",
				MaxRecvMsgSize:   1024 * 1024 * 100,
				MaxSendMsgSize:   1024 * 1024 * 100,
				ConnectTimeout:   500 * time.Millisecond,
				KeepAliveTime:    time.Minute,
				KeepAliveTimeout: 5 * time.Second,
			},
		},
		{
			name: "invalid timeouts keep defaults",
			config: map[string]string{
				"endpoint":         "localhost:8080",
				"connectTimeout":   "abc",
				"keepAliveTime":    "-1s",
				"keepAliveTimeout": "0s",
			},
			expectError: false,
			expected: &clientConfig{
				endpoint:         "localhost:8080",
				MaxRecvMsgSize:   1024 * 1024 * 100,
				MaxSendMsgSize:   1024 * 1024 * 100,
				ConnectTimeout:   3 * time.Second,
				KeepAliveTime:    30 * time.Second,
				KeepAliveTimeout: 10 * time.Second,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			config, err := loadConfig(tt.config)
			if tt.expectError {
				assert.Error(t, err)
				assert.Nil(t, config)
			} else {
				assert.NoError(t, err)
				assert.Equal(t, tt.expected, config)
			}
		})
	}
}

// TestLoadConfig_FromConfigFile reads a milvus.yaml the way the
// function.models.zilliz.* ParamGroup does. The config manager returns the
// keys lowercased, so camelCase lookups would miss them.
func TestLoadConfig_FromConfigFile(t *testing.T) {
	yamlPath := filepath.Join(t.TempDir(), "milvus.yaml")
	yaml := `function:
  models:
    zilliz:
      endpoint: localhost:8080
      enableTLS: true
      certFile: /path/to/cert.pem
      serverNameOverride: example.com
      connectTimeout: 5s
`
	require.NoError(t, os.WriteFile(yamlPath, []byte(yaml), 0o600))
	mgr := config.NewManager()
	require.NoError(t, mgr.AddSource(config.NewFileSource(&config.FileInfo{Files: []string{yamlPath}})))

	prefix := "function.models.zilliz."
	conf, err := loadConfig(mgr.GetEffectiveBy(config.WithPrefix(prefix), config.RemovePrefix(prefix)))
	require.NoError(t, err)
	assert.True(t, conf.enableTLS)
	assert.Equal(t, "/path/to/cert.pem", conf.caPemPath)
	assert.Equal(t, "example.com", conf.serverNameOverride)
	assert.Equal(t, 5*time.Second, conf.ConnectTimeout)
	assert.Equal(t, defaultKeepAliveTime, conf.KeepAliveTime)
	assert.Equal(t, defaultKeepAliveTimeout, conf.KeepAliveTimeout)
}

func TestClientManager_GetConn_RebuildOnConfigChange(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	s := grpc.NewServer()
	defer s.Stop()
	go func() {
		_ = s.Serve(lis)
	}()

	conf, err := loadConfig(map[string]string{"endpoint": lis.Addr().String()})
	require.NoError(t, err)
	mgr := &clientManager{}
	defer mgr.Close()

	conn1, err := mgr.GetConn(conf)
	require.NoError(t, err)

	same := *conf
	conn2, err := mgr.GetConn(&same)
	require.NoError(t, err)
	assert.Same(t, conn1, conn2)

	changed := *conf
	changed.KeepAliveTime = time.Minute
	conn3, err := mgr.GetConn(&changed)
	require.NoError(t, err)
	assert.NotSame(t, conn1, conn3)
	assert.Equal(t, connectivity.Shutdown, conn1.GetState())
}

func TestTransportCredentials(t *testing.T) {
	creds, err := transportCredentials(&clientConfig{endpoint: "localhost:8080"})
	require.NoError(t, err)
	assert.Equal(t, "insecure", creds.Info().SecurityProtocol)

	creds, err = transportCredentials(&clientConfig{endpoint: "localhost:8080", enableTLS: true, serverNameOverride: "example.com"})
	require.NoError(t, err)
	assert.Equal(t, "tls", creds.Info().SecurityProtocol)

	_, err = transportCredentials(&clientConfig{
		endpoint:  "localhost:8080",
		enableTLS: true,
		caPemPath: filepath.Join(t.TempDir(), "missing.pem"),
	})
	assert.Error(t, err)
}

func TestClientManager_GetConn_TLSWithoutCertFile(t *testing.T) {
	srv := httptest.NewUnstartedServer(http.NotFoundHandler())
	// gRPC requires the server to offer h2 during the TLS handshake.
	srv.EnableHTTP2 = true
	srv.StartTLS()
	defer srv.Close()

	conf, err := loadConfig(map[string]string{
		"endpoint":  srv.Listener.Addr().String(),
		"enableTLS": "true",
	})
	require.NoError(t, err)
	mgr := &clientManager{}
	defer mgr.Close()

	conn, err := mgr.GetConn(conf)
	require.NoError(t, err)
	client := NewZilliClientForTests("test-deployment", "test-cluster", "test-db", conn, 5000)
	_, err = client.Embedding(context.Background(), []string{"hello"}, nil)
	assert.Equal(t, codes.Unavailable, status.Code(err))
	assert.ErrorContains(t, err, "certificate")
}

func TestDefaultClientConfig(t *testing.T) {
	endpoint := "localhost:8080"
	enableTLS := true
	caPemPath := "/path/to/cert.pem"
	serverNameOverride := "example.com"

	config := defaultClientConfig(endpoint, enableTLS, caPemPath, serverNameOverride)

	assert.Equal(t, endpoint, config.endpoint)
	assert.Equal(t, enableTLS, config.enableTLS)
	assert.Equal(t, caPemPath, config.caPemPath)
	assert.Equal(t, serverNameOverride, config.serverNameOverride)
	assert.Equal(t, 1024*1024*100, config.MaxRecvMsgSize)
	assert.Equal(t, 1024*1024*100, config.MaxSendMsgSize)
	assert.Equal(t, 3*time.Second, config.ConnectTimeout)
	assert.Equal(t, 30*time.Second, config.KeepAliveTime)
	assert.Equal(t, 10*time.Second, config.KeepAliveTimeout)
}

func TestClientManager_GetConn(t *testing.T) {
	manager := &clientManager{}

	// Test that manager initializes properly
	t.Run("config validation", func(t *testing.T) {
		assert.NotNil(t, manager)
		assert.Nil(t, manager.conn)
		assert.Nil(t, manager.config)
	})

	t.Run("close connection", func(t *testing.T) {
		err := manager.Close()
		assert.NoError(t, err)
	})
}

func TestGetClientManager(t *testing.T) {
	// Test singleton pattern
	manager1 := getClientManager()
	manager2 := getClientManager()

	assert.NotNil(t, manager1)
	assert.Equal(t, manager1, manager2)
}

type delayedAcceptListener struct {
	net.Listener
	delay       time.Duration
	acceptCount atomic.Int32
	closeOnce   sync.Once
	closed      chan struct{}
}

func newDelayedAcceptListener(lis net.Listener, delay time.Duration) *delayedAcceptListener {
	return &delayedAcceptListener{
		Listener: lis,
		delay:    delay,
		closed:   make(chan struct{}),
	}
}

func (l *delayedAcceptListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	l.acceptCount.Add(1)
	timer := time.NewTimer(l.delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return conn, nil
	case <-l.closed:
		_ = conn.Close()
		return nil, net.ErrClosed
	}
}

func (l *delayedAcceptListener) Close() error {
	l.closeOnce.Do(func() {
		close(l.closed)
	})
	return l.Listener.Close()
}

func TestClientManager_GetConn_SlowServerPreface(t *testing.T) {
	rawLis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	// Delay handing accepted connections to grpc.Server beyond the legacy ~100ms
	// first-attempt connect budget (MinConnectTimeout: 10ms, BaseDelay: 100ms).
	lis := newDelayedAcceptListener(rawLis, 150*time.Millisecond)
	s := grpc.NewServer()
	defer s.Stop()
	defer lis.Close()

	embeddingData := make([]byte, 8)
	binary.LittleEndian.PutUint32(embeddingData[0:4], 0x3f800000) // 1.0
	binary.LittleEndian.PutUint32(embeddingData[4:8], 0x40000000) // 2.0

	modelservicepb.RegisterTextEmbeddingServiceServer(s, &mockTextEmbeddingServer{
		response: &modelservicepb.TextEmbeddingResponse{
			Status: &modelservicepb.Status{Code: 0, Msg: "success"},
			Results: []*modelservicepb.EmbeddingResult{
				{
					Dense: &modelservicepb.DenseVector{
						Dtype: modelservicepb.DenseVector_DTYPE_FLOAT,
						Data:  embeddingData,
						Dim:   2,
					},
				},
			},
		},
	})

	go func() {
		_ = s.Serve(lis)
	}()

	clientConf, err := loadConfig(map[string]string{
		"endpoint": rawLis.Addr().String(),
	})
	require.NoError(t, err)

	mgr := &clientManager{}
	conn, err := mgr.GetConn(clientConf)
	require.NoError(t, err)
	defer mgr.Close()

	client := NewZilliClientForTests("test-deployment", "test-cluster", "test-db", conn, 5000)
	embeddings, err := client.Embedding(context.Background(), []string{"hello"}, nil)
	require.NoError(t, err)
	assert.Equal(t, [][]float32{{1.0, 2.0}}, embeddings)
	assert.Equal(t, int32(1), lis.acceptCount.Load())
}

func setupMockServer(t *testing.T) (*grpc.Server, *bufconn.Listener, func(context.Context, string) (net.Conn, error)) {
	lis := bufconn.Listen(bufSize)
	s := grpc.NewServer()

	dialer := func(context.Context, string) (net.Conn, error) {
		return lis.Dial()
	}

	return s, lis, dialer
}

func TestZillizClient_setMeta(t *testing.T) {
	client := &ZillizClient{
		modelDeploymentID: "test-deployment",
		clusterID:         "test-cluster",
	}

	ctx := context.Background()
	newCtx := client.setMeta(ctx)

	md, ok := metadata.FromOutgoingContext(newCtx)
	require.True(t, ok)

	assert.Equal(t, []string{"test-cluster"}, md.Get("instance-id"))
	assert.Equal(t, []string{"test-deployment"}, md.Get("model-deployment-id"))
}

func TestZillizClient_Embedding(t *testing.T) {
	// Setup mock server
	s, lis, dialer := setupMockServer(t)
	defer lis.Close()
	defer s.Stop()

	// Create test embedding data
	embeddingData1 := make([]byte, 8)                              // 2 float32 values
	binary.LittleEndian.PutUint32(embeddingData1[0:4], 0x3f800000) // 1.0
	binary.LittleEndian.PutUint32(embeddingData1[4:8], 0x40000000) // 2.0

	embeddingData2 := make([]byte, 8)                              // 2 float32 values
	binary.LittleEndian.PutUint32(embeddingData2[0:4], 0x40400000) // 3.0
	binary.LittleEndian.PutUint32(embeddingData2[4:8], 0x40800000) // 4.0

	mockServer := &mockTextEmbeddingServer{
		response: &modelservicepb.TextEmbeddingResponse{
			Status: &modelservicepb.Status{Code: 0, Msg: "success"},
			Results: []*modelservicepb.EmbeddingResult{
				{
					Dense: &modelservicepb.DenseVector{
						Dtype: modelservicepb.DenseVector_DTYPE_FLOAT,
						Data:  embeddingData1,
						Dim:   2,
					},
				},
				{
					Dense: &modelservicepb.DenseVector{
						Dtype: modelservicepb.DenseVector_DTYPE_FLOAT,
						Data:  embeddingData2,
						Dim:   2,
					},
				},
			},
		},
	}

	modelservicepb.RegisterTextEmbeddingServiceServer(s, mockServer)

	go func() {
		if err := s.Serve(lis); err != nil {
			fmt.Printf("Server exited with error: %v\n", err)
		}
	}()

	// Create connection
	conn, err := grpc.DialContext(
		context.Background(),
		"bufnet",
		grpc.WithContextDialer(dialer),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithBlock(),
	)
	require.NoError(t, err)
	defer conn.Close()

	client := NewZilliClientForTests("test-deployment", "test-cluster", "", conn, 15)
	assert.Equal(t, 15*time.Millisecond, client.timeout)

	// Test successful embedding
	ctx := context.Background()
	texts := []string{"hello", "world"}
	params := map[string]string{"param1": "value1"}

	embeddings, err := client.Embedding(ctx, texts, params)
	assert.NoError(t, err)
	assert.Len(t, embeddings, 2)
	assert.Equal(t, []float32{1.0, 2.0}, embeddings[0])
	assert.Equal(t, []float32{3.0, 4.0}, embeddings[1])
}

func TestZillizClient_Embedding_Error(t *testing.T) {
	// Setup mock server with error
	s, lis, dialer := setupMockServer(t)
	defer lis.Close()
	defer s.Stop()

	mockServer := &mockTextEmbeddingServer{
		err: assert.AnError,
	}

	modelservicepb.RegisterTextEmbeddingServiceServer(s, mockServer)

	go func() {
		if err := s.Serve(lis); err != nil {
			fmt.Printf("Server exited with error: %v\n", err)
		}
	}()

	// Create connection
	conn, err := grpc.DialContext(
		context.Background(),
		"bufnet",
		grpc.WithContextDialer(dialer),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithBlock(),
	)
	require.NoError(t, err)
	defer conn.Close()

	client := NewZilliClientForTests("test-deployment", "test-cluster", "", conn, 15)
	assert.Equal(t, 15*time.Millisecond, client.timeout)

	// Test embedding with error
	ctx := context.Background()
	texts := []string{"hello", "world"}
	params := map[string]string{"param1": "value1"}

	embeddings, err := client.Embedding(ctx, texts, params)
	assert.Error(t, err)
	assert.Nil(t, embeddings)
}

func TestZillizClient_Rerank(t *testing.T) {
	// Setup mock server
	s, lis, dialer := setupMockServer(t)
	defer lis.Close()
	defer s.Stop()

	mockServer := &mockRerankServer{
		response: &modelservicepb.TextRerankResponse{
			Status: &modelservicepb.Status{Code: 0, Msg: "success"},
			Scores: []float32{0.9, 0.7, 0.5},
		},
	}

	modelservicepb.RegisterRerankServiceServer(s, mockServer)

	go func() {
		if err := s.Serve(lis); err != nil {
			fmt.Printf("Server exited with error: %v\n", err)
		}
	}()

	// Create connection
	conn, err := grpc.DialContext(
		context.Background(),
		"bufnet",
		grpc.WithContextDialer(dialer),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithBlock(),
	)
	require.NoError(t, err)
	defer conn.Close()

	client := NewZilliClientForTests("test-deployment", "test-cluster", "", conn, 15)
	assert.Equal(t, 15*time.Millisecond, client.timeout)

	// Test successful rerank
	ctx := context.Background()
	query := "test query"
	texts := []string{"doc1", "doc2", "doc3"}
	params := map[string]string{"param1": "value1"}

	scores, err := client.Rerank(ctx, query, texts, params)
	assert.NoError(t, err)
	assert.Equal(t, []float32{0.9, 0.7, 0.5}, scores)
}

func TestZillizClient_Rerank_Error(t *testing.T) {
	// Setup mock server with error
	s, lis, dialer := setupMockServer(t)
	defer lis.Close()
	defer s.Stop()

	mockServer := &mockRerankServer{
		err: assert.AnError,
	}

	modelservicepb.RegisterRerankServiceServer(s, mockServer)

	go func() {
		if err := s.Serve(lis); err != nil {
			fmt.Printf("Server exited with error: %v\n", err)
		}
	}()

	// Create connection
	conn, err := grpc.DialContext(
		context.Background(),
		"bufnet",
		grpc.WithContextDialer(dialer),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithBlock(),
	)
	require.NoError(t, err)
	defer conn.Close()

	client := &ZillizClient{
		modelDeploymentID: "test-deployment",
		clusterID:         "test-cluster",
		conn:              conn,
	}

	// Test rerank with error
	ctx := context.Background()
	query := "test query"
	texts := []string{"doc1", "doc2", "doc3"}
	params := map[string]string{"param1": "value1"}

	scores, err := client.Rerank(ctx, query, texts, params)
	assert.Error(t, err)
	assert.Nil(t, scores)
}

func TestNewZilliClient(t *testing.T) {
	tests := []struct {
		name        string
		info        map[string]string
		expectError bool
	}{
		{
			name: "missing endpoint",
			info: map[string]string{
				"enableTLS": "false",
			},
			expectError: true,
		},
		{
			name: "invalid enableTLS",
			info: map[string]string{
				"endpoint":  "localhost:8080",
				"enableTLS": "invalid",
			},
			expectError: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client, err := NewZilliClient("test-deployment", "test-cluster", "test-db", tt.info, 0)
			if tt.expectError {
				assert.Error(t, err)
				assert.Nil(t, client)
			} else {
				assert.NoError(t, err)
				assert.NotNil(t, client)
			}
		})
	}
}

func TestNewZilliClient_WithMockServer(t *testing.T) {
	// Setup mock server for successful connection test
	s, lis, _ := setupMockServer(t)
	defer lis.Close()
	defer s.Stop()

	go func() {
		if err := s.Serve(lis); err != nil {
			fmt.Printf("Server exited with error: %v\n", err)
		}
	}()

	// We need to test the client creation with a working connection
	// Since NewZilliClient uses the global client manager, we need to test it differently
	t.Run("valid config with mock server", func(t *testing.T) {
		// Test config parsing without actual connection
		info := map[string]string{
			"endpoint": "bufnet",
		}

		// This will create the client but won't actually connect until first RPC
		client, err := NewZilliClient("test-deployment", "test-cluster", "test-db", info, 0)
		// The client creation should succeed even if connection fails
		// because grpc.NewClient creates lazy connections
		if err != nil {
			// Connection error is expected since we can't easily mock the global client manager
			assert.Contains(t, err.Error(), "connect model serving failed")
		} else {
			assert.NotNil(t, client)
			assert.Equal(t, "test-deployment", client.modelDeploymentID)
			assert.Equal(t, "test-cluster", client.clusterID)
		}
	})
}

// Test edge cases and error conditions
func TestZillizClient_Embedding_EmptyResponse(t *testing.T) {
	// Setup mock server with empty results
	s, lis, dialer := setupMockServer(t)
	defer lis.Close()
	defer s.Stop()

	mockServer := &mockTextEmbeddingServer{
		response: &modelservicepb.TextEmbeddingResponse{
			Status:  &modelservicepb.Status{Code: 0, Msg: "success"},
			Results: []*modelservicepb.EmbeddingResult{}, // Empty results
		},
	}

	modelservicepb.RegisterTextEmbeddingServiceServer(s, mockServer)

	go func() {
		if err := s.Serve(lis); err != nil {
			fmt.Printf("Server exited with error: %v\n", err)
		}
	}()

	// Create connection
	conn, err := grpc.DialContext(
		context.Background(),
		"bufnet",
		grpc.WithContextDialer(dialer),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithBlock(),
	)
	require.NoError(t, err)
	defer conn.Close()

	client := &ZillizClient{
		modelDeploymentID: "test-deployment",
		clusterID:         "test-cluster",
		conn:              conn,
	}

	// Test embedding with empty response
	ctx := context.Background()
	texts := []string{"hello"}
	params := map[string]string{}

	embeddings, err := client.Embedding(ctx, texts, params)
	assert.NoError(t, err)
	assert.Empty(t, embeddings)
}

func TestZillizClient_Highlight(t *testing.T) {
	// Setup mock server
	s, lis, dialer := setupMockServer(t)
	defer lis.Close()
	defer s.Stop()

	mockServer := &mockHighlightServer{
		response: &modelservicepb.HighlightResponse{
			Status: &modelservicepb.Status{Code: 0, Msg: "success"},
			Results: []*modelservicepb.HighlightResult{
				{
					Sentences: []string{"highlight1", "highlight2"},
					Scores:    []float32{0.9, 0.8},
				},
				{
					Sentences: []string{"highlight3", "highlight4"},
					Scores:    []float32{0.8, 0.7},
				},
			},
		},
	}

	modelservicepb.RegisterHighlightServiceServer(s, mockServer)

	go func() {
		if err := s.Serve(lis); err != nil {
			fmt.Printf("Server exited with error: %v\n", err)
		}
	}()

	// Create connection
	conn, err := grpc.DialContext(
		context.Background(),
		"bufnet",
		grpc.WithContextDialer(dialer),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithBlock(),
	)
	require.NoError(t, err)
	defer conn.Close()

	client := &ZillizClient{
		modelDeploymentID: "test-deployment",
		clusterID:         "test-cluster",
		conn:              conn,
	}

	// Test successful highlight
	ctx := context.Background()
	query := "test query"
	texts := []string{"doc1", "doc2", "doc3"}
	params := map[string]string{"param1": "value1"}
	highlights, scores, err := client.Highlight(ctx, query, texts, params)
	assert.NoError(t, err)
	assert.Equal(t, [][]string{{"highlight1", "highlight2"}, {"highlight3", "highlight4"}}, highlights)
	assert.Equal(t, [][]float32{{0.9, 0.8}, {0.8, 0.7}}, scores)
}

func TestZillizClient_Highlight_Error(t *testing.T) {
	// Setup mock server with error
	s, lis, dialer := setupMockServer(t)
	defer lis.Close()
	defer s.Stop()

	mockServer := &mockHighlightServer{
		err: assert.AnError,
	}

	modelservicepb.RegisterHighlightServiceServer(s, mockServer)

	go func() {
		if err := s.Serve(lis); err != nil {
			fmt.Printf("Server exited with error: %v\n", err)
		}
	}()

	// Create connection
	conn, err := grpc.DialContext(
		context.Background(),
		"bufnet",
		grpc.WithContextDialer(dialer),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithBlock(),
	)
	require.NoError(t, err)
	defer conn.Close()

	client := &ZillizClient{
		modelDeploymentID: "test-deployment",
		clusterID:         "test-cluster",
		conn:              conn,
	}

	// Test highlight with error
	ctx := context.Background()
	query := "test query"
	texts := []string{"doc1", "doc2", "doc3"}
	params := map[string]string{"param1": "value1"}
	highlights, scores, err := client.Highlight(ctx, query, texts, params)
	assert.Error(t, err)
	assert.Nil(t, highlights)
	assert.Nil(t, scores)
}

func TestZillizClient_Highlight_MismatchLength(t *testing.T) {
	tests := []struct {
		name           string
		response       *modelservicepb.HighlightResponse
		expectedErrMsg string
	}{
		{
			name: "more sentences than scores",
			response: &modelservicepb.HighlightResponse{
				Status: &modelservicepb.Status{Code: 0, Msg: "success"},
				Results: []*modelservicepb.HighlightResult{
					{
						Sentences: []string{"highlight1", "highlight2", "highlight3"},
						Scores:    []float32{0.9, 0.8},
					},
				},
			},
			expectedErrMsg: "sentences length 3 does not match scores length 2",
		},
		{
			name: "more scores than sentences",
			response: &modelservicepb.HighlightResponse{
				Status: &modelservicepb.Status{Code: 0, Msg: "success"},
				Results: []*modelservicepb.HighlightResult{
					{
						Sentences: []string{"highlight1"},
						Scores:    []float32{0.9, 0.8, 0.7},
					},
				},
			},
			expectedErrMsg: "sentences length 1 does not match scores length 3",
		},
		{
			name: "mismatch in second result",
			response: &modelservicepb.HighlightResponse{
				Status: &modelservicepb.Status{Code: 0, Msg: "success"},
				Results: []*modelservicepb.HighlightResult{
					{
						Sentences: []string{"highlight1", "highlight2"},
						Scores:    []float32{0.9, 0.8},
					},
					{
						Sentences: []string{"highlight3"},
						Scores:    []float32{0.7, 0.6},
					},
				},
			},
			expectedErrMsg: "sentences length 1 does not match scores length 2",
		},
		{
			name: "nil sentences",
			response: &modelservicepb.HighlightResponse{
				Status: &modelservicepb.Status{Code: 0, Msg: "success"},
				Results: []*modelservicepb.HighlightResult{
					{},
					{
						Sentences: []string{"highlight3"},
						Scores:    []float32{0.7, 0.6},
					},
				},
			},
			expectedErrMsg: "sentences length 1 does not match scores length 2",
		},
		{
			name: "nil scores",
			response: &modelservicepb.HighlightResponse{
				Status: &modelservicepb.Status{Code: 0, Msg: "success"},
				Results: []*modelservicepb.HighlightResult{
					{
						Sentences: []string{"highlight1", "highlight2"},
						Scores:    nil,
					},
				},
			},
			expectedErrMsg: "sentences length 2 does not match scores length 0",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s, lis, dialer := setupMockServer(t)
			defer lis.Close()
			defer s.Stop()

			mockServer := &mockHighlightServer{
				response: tt.response,
			}

			modelservicepb.RegisterHighlightServiceServer(s, mockServer)

			go func() {
				if err := s.Serve(lis); err != nil {
					fmt.Printf("Server exited with error: %v\n", err)
				}
			}()

			conn, err := grpc.DialContext(
				context.Background(),
				"bufnet",
				grpc.WithContextDialer(dialer),
				grpc.WithTransportCredentials(insecure.NewCredentials()),
				grpc.WithBlock(),
			)
			require.NoError(t, err)
			defer conn.Close()

			client := &ZillizClient{
				modelDeploymentID: "test-deployment",
				clusterID:         "test-cluster",
				conn:              conn,
			}

			ctx := context.Background()
			highlights, scores, err := client.Highlight(ctx, "test query", []string{"doc1"}, map[string]string{})
			assert.Error(t, err)
			assert.Contains(t, err.Error(), tt.expectedErrMsg)
			assert.Nil(t, highlights)
			assert.Nil(t, scores)
		})
	}
}

func TestZillizClient_RequestContext(t *testing.T) {
	// configured timeout produces a request deadline close to now+timeout
	client := NewZilliClientForTests("test-deployment", "test-cluster", "", nil, 50)
	assert.Equal(t, 50*time.Millisecond, client.timeout)

	ctx, cancel := client.requestContext(context.Background())
	defer cancel()
	deadline, ok := ctx.Deadline()
	assert.True(t, ok)
	assert.Greater(t, time.Until(deadline), time.Duration(0))
	assert.LessOrEqual(t, time.Until(deadline), 50*time.Millisecond)

	// setMeta is applied on the request context
	md, ok := metadata.FromOutgoingContext(ctx)
	assert.True(t, ok)
	assert.Equal(t, []string{"test-cluster"}, md.Get("instance-id"))

	// a non-positive timeout falls back to the 30s default
	fallback := &ZillizClient{clusterID: "test-cluster"}
	fbCtx, fbCancel := fallback.requestContext(context.Background())
	defer fbCancel()
	fbDeadline, ok := fbCtx.Deadline()
	assert.True(t, ok)
	assert.Greater(t, time.Until(fbDeadline), 29*time.Second)
}

// A model service response carries its own Status. A non-zero code on an RPC
// that itself returned normally must surface as an error from each client
// method, instead of the (empty) payload being returned as a result.
func TestZillizClient_ResponseStatus(t *testing.T) {
	floatBytes := make([]byte, 8)
	binary.LittleEndian.PutUint32(floatBytes[0:4], 0x3f800000) // 1.0
	binary.LittleEndian.PutUint32(floatBytes[4:8], 0x40000000) // 2.0

	failed := &modelservicepb.Status{Code: 1, Msg: "model deployment not ready"}
	ok := &modelservicepb.Status{Code: 0, Msg: "success"}

	call := map[string]func(c *ZillizClient) (int, error){
		"embedding": func(c *ZillizClient) (int, error) {
			res, err := c.Embedding(context.Background(), []string{"a"}, nil)
			return len(res), err
		},
		"rerank": func(c *ZillizClient) (int, error) {
			res, err := c.Rerank(context.Background(), "q", []string{"a"}, nil)
			return len(res), err
		},
		"highlight": func(c *ZillizClient) (int, error) {
			res, _, err := c.Highlight(context.Background(), "q", []string{"a"}, nil)
			return len(res), err
		},
	}

	tests := []struct {
		name    string
		method  string
		status  *modelservicepb.Status
		wantErr bool
		wantLen int
	}{
		{"embedding failed status", "embedding", failed, true, 0},
		{"embedding ok status", "embedding", ok, false, 1},
		{"embedding nil status", "embedding", nil, false, 1},
		{"rerank failed status", "rerank", failed, true, 0},
		{"rerank ok status", "rerank", ok, false, 1},
		{"rerank nil status", "rerank", nil, false, 1},
		{"highlight failed status", "highlight", failed, true, 0},
		{"highlight ok status", "highlight", ok, false, 1},
		{"highlight nil status", "highlight", nil, false, 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s, lis, dialer := setupMockServer(t)
			defer lis.Close()
			defer s.Stop()

			// A failed status comes without a payload; a successful one with one.
			embResp := &modelservicepb.TextEmbeddingResponse{Status: tt.status}
			rerankResp := &modelservicepb.TextRerankResponse{Status: tt.status}
			hlResp := &modelservicepb.HighlightResponse{Status: tt.status}
			if !tt.wantErr {
				embResp.Results = []*modelservicepb.EmbeddingResult{{
					Dense: &modelservicepb.DenseVector{Dtype: modelservicepb.DenseVector_DTYPE_FLOAT, Data: floatBytes, Dim: 2},
				}}
				rerankResp.Scores = []float32{0.5}
				hlResp.Results = []*modelservicepb.HighlightResult{{Sentences: []string{"a"}, Scores: []float32{0.5}}}
			}
			modelservicepb.RegisterTextEmbeddingServiceServer(s, &mockTextEmbeddingServer{response: embResp})
			modelservicepb.RegisterRerankServiceServer(s, &mockRerankServer{response: rerankResp})
			modelservicepb.RegisterHighlightServiceServer(s, &mockHighlightServer{response: hlResp})
			go func() {
				_ = s.Serve(lis)
			}()

			conn, err := grpc.DialContext(context.Background(), "bufnet",
				grpc.WithContextDialer(dialer),
				grpc.WithTransportCredentials(insecure.NewCredentials()),
				grpc.WithBlock(),
			)
			require.NoError(t, err)
			defer conn.Close()

			client := NewZilliClientForTests("test-deployment", "test-cluster", "", conn, 5000)
			n, err := call[tt.method](client)
			if tt.wantErr {
				require.Error(t, err)
				assert.Contains(t, err.Error(), "model deployment not ready")
				assert.Contains(t, err.Error(), "code: 1")
				assert.ErrorIs(t, err, merr.ErrFunctionFailed)
				assert.Equal(t, int32(2400), merr.Code(err))
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.wantLen, n)
		})
	}
}

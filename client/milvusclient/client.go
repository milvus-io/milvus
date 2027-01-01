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

package milvusclient

import (
	"context"
	"crypto/tls"
	"fmt"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/cockroachdb/errors"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/client/v3/common"
	"github.com/milvus-io/milvus/client/v3/entity"
	"github.com/milvus-io/milvus/client/v3/internal/crypto"
	"github.com/milvus-io/milvus/client/v3/internal/merr"
)

// Client is the gRPC client for interacting with a Milvus server.
// A Client manages the underlying gRPC connection, database selection,
// collection schema cache, and optional client-side telemetry.
// Create a Client with [New] and close it with [Client.Close] when finished.
type Client struct {
	conn             *grpc.ClientConn
	service          milvuspb.MilvusServiceClient
	telemetryService milvuspb.ClientTelemetryServiceClient
	config           *ClientConfig

	// mutable status
	stateMut   sync.RWMutex
	currentDB  string
	identifier string // Identifier for this connection

	metadataHeaders map[string]string

	collCache *collectionCache

	// Telemetry manager for metrics collection and heartbeat
	telemetry *ClientTelemetryManager
}

// New dials a Milvus server using the provided [ClientConfig] and returns a
// connected [Client].
//
// Authentication can be configured via ClientConfig.APIKey (which takes
// precedence) or ClientConfig.Username and ClientConfig.Password. Using an
// "https://" scheme in ClientConfig.Address or calling ClientConfig.WithTLSConfig
// enables TLS transport security.
//
// Call [Client.Close] when the client is no longer needed to stop background
// telemetry and close the gRPC connection.
func New(ctx context.Context, config *ClientConfig) (*Client, error) {
	if err := config.parse(); err != nil {
		return nil, err
	}

	c := &Client{
		config:    config,
		currentDB: config.DBName,
	}

	// Parse remote address.
	addr := c.config.getParsedAddress()

	// parse authentication parameters
	c.parseAuthentication()
	// Parse grpc options
	options := c.dialOptions()

	// Connect the grpc server.
	if err := c.connect(ctx, addr, options...); err != nil {
		return nil, err
	}

	c.collCache = newCollectionCache(func(ctx context.Context, dbName, collName string) (*entity.Collection, error) {
		return c.DescribeCollection(ctx, NewDescribeCollectionOption(collName).withDBName(dbName))
	})

	// Initialize and start telemetry manager
	c.telemetry = NewClientTelemetryManager(c, config.TelemetryConfig)
	c.telemetry.Start()

	return c, nil
}

func (c *Client) dialOptions() []grpc.DialOption {
	var options []grpc.DialOption
	// Construct dial option.
	if c.config.EnableTLSAuth {
		if c.config.tlsConfig != nil {
			options = append(options, grpc.WithTransportCredentials(credentials.NewTLS(c.config.tlsConfig)))
		} else {
			options = append(options, grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{})))
		}
	} else {
		options = append(options, grpc.WithTransportCredentials(insecure.NewCredentials()))
	}

	// Always apply default connection options first, then let caller override/extend.
	options = append(options, DefaultGrpcOpts...)
	options = append(options, c.config.DialOptions...)

	options = append(options, grpc.WithChainUnaryInterceptor(
		c.config.getRetryInterceptor(),
	))

	options = append(options, grpc.WithChainUnaryInterceptor(
		c.MetadataUnaryInterceptor(),
	))

	options = append(options, grpc.WithChainStreamInterceptor(
		c.MetadataStreamInterceptor(),
	))

	return options
}

// parseAuthentication prepares authentication headers for grpc inteceptors based on the provided username, password or API key.
func (c *Client) parseAuthentication() {
	cfg := c.config
	c.metadataHeaders = make(map[string]string)
	if cfg.Username != "" || cfg.Password != "" {
		value := crypto.Base64Encode(fmt.Sprintf("%s:%s", cfg.Username, cfg.Password))
		c.metadataHeaders[authorizationHeader] = value
	}
	// API overwrites username & passwd
	if cfg.APIKey != "" {
		value := crypto.Base64Encode(cfg.APIKey)
		c.metadataHeaders[authorizationHeader] = value
	}
}

// Close stops background client telemetry and closes the underlying gRPC connection.
func (c *Client) Close(ctx context.Context) error {
	// Stop telemetry manager first
	if c.telemetry != nil {
		c.telemetry.Stop()
	}

	if c.conn == nil {
		return nil
	}
	err := c.conn.Close()
	if err != nil {
		return err
	}
	c.conn = nil
	c.service = nil
	return nil
}

func (c *Client) usingDatabase(dbName string) {
	c.stateMut.Lock()
	defer c.stateMut.Unlock()
	c.currentDB = dbName
}

func (c *Client) getCurrentDB() string {
	c.stateMut.RLock()
	defer c.stateMut.RUnlock()
	return c.currentDB
}

func (c *Client) setIdentifier(identifier string) {
	c.stateMut.Lock()
	defer c.stateMut.Unlock()
	c.identifier = identifier
}

func (c *Client) connect(ctx context.Context, addr string, options ...grpc.DialOption) error {
	if addr == "" {
		return errors.New("address is empty")
	}
	conn, err := grpc.DialContext(ctx, addr, options...)
	if err != nil {
		return err
	}

	c.conn = conn
	c.service = milvuspb.NewMilvusServiceClient(c.conn)
	c.telemetryService = milvuspb.NewClientTelemetryServiceClient(c.conn)

	if !c.config.DisableConn {
		err = c.connectInternal(ctx)
		if err != nil {
			// The dialed connection must be closed here: New() returns nil on
			// error, so callers never get a handle to Close it and the conn
			// (with its keepalive and reconnect goroutines) would leak.
			_ = conn.Close()
			c.conn = nil
			c.service = nil
			c.telemetryService = nil
			return err
		}
	}

	return nil
}

func (c *Client) connectInternal(ctx context.Context) error {
	hostName, err := os.Hostname()
	if err != nil {
		return err
	}

	req := &milvuspb.ConnectRequest{
		ClientInfo: &commonpb.ClientInfo{
			SdkType:    "GoMilvusClient",
			SdkVersion: common.SDKVersion,
			LocalTime:  time.Now().String(),
			User:       c.config.Username,
			Host:       hostName,
		},
	}

	resp, err := c.service.Connect(ctx, req)
	if err != nil {
		status, ok := status.FromError(err)
		if ok {
			if status.Code() == codes.Unimplemented {
				// disable unsupported feature
				c.config.addFlags(
					disableDatabase |
						disableJSON |
						disableParitionKey |
						disableDynamicSchema)
				return nil
			}
		}
		return err
	}

	if !merr.Ok(resp.GetStatus()) {
		return merr.Error(resp.GetStatus())
	}

	c.config.setServerInfo(resp.GetServerInfo().GetBuildTags())
	c.setIdentifier(strconv.FormatInt(resp.GetIdentifier(), 10))
	// No collection-cache reset here. connectInternal runs on the initial
	// connect (the cache is still empty) and on UseDatabase (database switch).
	// Cache entries are keyed by (database, collection), so switching
	// databases isolates entries naturally and does not require a full reset -
	// this mirrors the java/cpp SDKs, whose process-wide caches are keyed by
	// (endpoint, database, collection). A reset would only be needed when
	// reconnecting to a different server/environment, which this client does
	// not currently do.

	return nil
}

func (c *Client) callService(fn func(milvusService milvuspb.MilvusServiceClient) error) error {
	service := c.service
	if service == nil {
		return merr.WrapErrServiceNotReady("SDK", 0, "not connected")
	}

	return fn(c.service)
}

// GetService returns the underlying generated gRPC MilvusServiceClient for
// advanced or low-level RPC calls not wrapped by [Client].
func (c *Client) GetService() milvuspb.MilvusServiceClient {
	return c.service
}

// GetTelemetry returns the telemetry manager for this client
func (c *Client) GetTelemetry() *ClientTelemetryManager {
	return c.telemetry
}

// recordOperation records an operation for telemetry metrics (internal use only)
func (c *Client) recordOperation(operation, collection string, startTime time.Time, err error) {
	if c.telemetry != nil {
		c.telemetry.RecordOperation(operation, collection, startTime, err)
	}
}

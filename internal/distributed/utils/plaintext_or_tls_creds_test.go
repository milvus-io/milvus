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

package utils

import (
	"context"
	"crypto/tls"
	"io"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/net/http2"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

const (
	testServerPemPath  = "../../../configs/cert/server.pem"
	testServerKeyPath  = "../../../configs/cert/server.key"
	testCaPemPath      = "../../../configs/cert/ca.pem"
	testServerName     = "localhost"
	testRequestTimeout = 10 * time.Second
	testMessage        = "message that must reach the server unaltered"
)

func TestPlaintextOrTLSCredsAcceptsTLSClient(t *testing.T) {
	// Arrange
	serverAddr := givenPlaintextOrTLSServer(t)

	// Act
	status, err := checkHealth(serverAddr, givenTLSClientCreds(t))

	// Assert
	assert.NoError(t, err)
	assert.Equal(t, healthpb.HealthCheckResponse_SERVING, status)
}

func TestPlaintextOrTLSCredsAcceptsPlaintextClient(t *testing.T) {
	// Arrange
	serverAddr := givenPlaintextOrTLSServer(t)

	// Act
	status, err := checkHealth(serverAddr, insecure.NewCredentials())

	// Assert
	assert.NoError(t, err)
	assert.Equal(t, healthpb.HealthCheckResponse_SERVING, status)
}

func TestPlaintextOrTLSCredsDeliversTLSMessageUnaltered(t *testing.T) {
	// Arrange
	clientConn, serverConn := givenConnectedPair(t)
	sendInBackground(tls.Client(clientConn, givenTLSClientConfig(t)), testMessage)

	// Act
	receivedMessage := receiveAfterServerHandshake(t, serverConn)

	// Assert
	assert.Equal(t, testMessage, receivedMessage)
}

func TestPlaintextOrTLSCredsDeliversPlaintextMessageUnaltered(t *testing.T) {
	// Arrange
	clientConn, serverConn := givenConnectedPair(t)
	sendInBackground(clientConn, testMessage)

	// Act
	receivedMessage := receiveAfterServerHandshake(t, serverConn)

	// Assert
	assert.Equal(t, testMessage, receivedMessage)
}

func givenPlaintextOrTLSCreds(t *testing.T) credentials.TransportCredentials {
	tlsCreds, err := credentials.NewServerTLSFromFile(testServerPemPath, testServerKeyPath)
	require.NoError(t, err)
	return newPlaintextOrTLSCreds(tlsCreds)
}

func givenPlaintextOrTLSServer(t *testing.T) string {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	server := grpc.NewServer(grpc.Creds(givenPlaintextOrTLSCreds(t)))
	healthpb.RegisterHealthServer(server, health.NewServer())
	go server.Serve(listener)
	t.Cleanup(server.Stop)
	return listener.Addr().String()
}

func givenConnectedPair(t *testing.T) (clientConn net.Conn, serverConn net.Conn) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { listener.Close() })

	clientConn, err = net.Dial("tcp", listener.Addr().String())
	require.NoError(t, err)
	t.Cleanup(func() { clientConn.Close() })
	serverConn, err = listener.Accept()
	require.NoError(t, err)
	t.Cleanup(func() { serverConn.Close() })
	require.NoError(t, serverConn.SetDeadline(time.Now().Add(testRequestTimeout)))
	return clientConn, serverConn
}

func givenTLSClientConfig(t *testing.T) *tls.Config {
	caCertPool, err := CreateCertPoolforClient(testCaPemPath, "test")
	require.NoError(t, err)
	// gRPC server credentials reject TLS clients that do not negotiate HTTP/2 via ALPN.
	return &tls.Config{RootCAs: caCertPool, ServerName: testServerName, NextProtos: []string{http2.NextProtoTLS}}
}

func sendInBackground(conn net.Conn, message string) {
	go conn.Write([]byte(message))
}

func receiveAfterServerHandshake(t *testing.T, serverConn net.Conn) string {
	conn, _, err := givenPlaintextOrTLSCreds(t).ServerHandshake(serverConn)
	require.NoError(t, err)
	receivedMessage := make([]byte, len(testMessage))
	_, err = io.ReadFull(conn, receivedMessage)
	require.NoError(t, err)
	return string(receivedMessage)
}

func givenTLSClientCreds(t *testing.T) credentials.TransportCredentials {
	creds, err := credentials.NewClientTLSFromFile(testCaPemPath, testServerName)
	require.NoError(t, err)
	return creds
}

func checkHealth(serverAddr string, clientCreds credentials.TransportCredentials) (healthpb.HealthCheckResponse_ServingStatus, error) {
	conn, err := grpc.NewClient(serverAddr, grpc.WithTransportCredentials(clientCreds))
	if err != nil {
		return healthpb.HealthCheckResponse_UNKNOWN, err
	}
	defer conn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), testRequestTimeout)
	defer cancel()
	response, err := healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{})
	if err != nil {
		return healthpb.HealthCheckResponse_UNKNOWN, err
	}
	return response.GetStatus(), nil
}

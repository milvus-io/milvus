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

package paramtable

import (
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestGrpcServerParams(t *testing.T) {
	role := typeutil.DataNodeRole
	base := &ComponentParam{}
	base.Init(NewBaseTable(SkipRemote(true)))
	var serverConfig GrpcServerConfig
	serverConfig.Init(role, base.baseTable)

	assert.Equal(t, serverConfig.Domain, role)
	t.Logf("Domain = %s", serverConfig.Domain)

	assert.NotEqual(t, serverConfig.IP, "")
	t.Logf("IP = %s", serverConfig.IP)

	assert.NotZero(t, serverConfig.Port.GetValue())
	t.Logf("Port = %d", serverConfig.Port.GetAsInt())

	t.Logf("Address = %s", serverConfig.GetAddress())

	assert.NotZero(t, serverConfig.ServerMaxRecvSize.GetAsInt())
	t.Logf("ServerMaxRecvSize = %d", serverConfig.ServerMaxRecvSize.GetAsInt())

	base.Remove(role + ".grpc.serverMaxRecvSize")
	assert.Equal(t, serverConfig.ServerMaxRecvSize.GetAsInt(), DefaultServerMaxRecvSize)

	base.Remove("grpc.serverMaxRecvSize")
	assert.Equal(t, serverConfig.ServerMaxRecvSize.GetAsInt(), DefaultServerMaxRecvSize)

	base.Save("grpc.serverMaxRecvSize", "a")
	assert.Equal(t, serverConfig.ServerMaxRecvSize.GetAsInt(), DefaultServerMaxRecvSize)

	assert.NotZero(t, serverConfig.ServerMaxSendSize.GetAsInt())
	t.Logf("ServerMaxSendSize = %d", serverConfig.ServerMaxSendSize.GetAsInt())

	base.Remove(role + ".grpc.serverMaxSendSize")
	assert.Equal(t, serverConfig.ServerMaxSendSize.GetAsInt(), DefaultServerMaxSendSize)

	base.Remove("grpc.serverMaxSendSize")
	assert.Equal(t, serverConfig.ServerMaxSendSize.GetAsInt(), DefaultServerMaxSendSize)

	base.Save("grpc.serverMaxSendSize", "a")
	assert.Equal(t, serverConfig.ServerMaxSendSize.GetAsInt(), DefaultServerMaxSendSize)

	assert.Equal(t, serverConfig.GracefulStopTimeout.GetAsInt(), 3)
}

func TestGrpcClientParams(t *testing.T) {
	role := typeutil.DataNodeRole
	base := ComponentParam{}
	base.Init(NewBaseTable(SkipRemote(true)))
	var clientConfig GrpcClientConfig
	clientConfig.Init(role, base.baseTable)

	assert.Equal(t, clientConfig.Domain, role)
	t.Logf("Domain = %s", clientConfig.Domain)

	assert.NotEqual(t, clientConfig.IP, "")
	t.Logf("IP = %s", clientConfig.IP)

	assert.NotZero(t, clientConfig.Port.GetAsInt())
	t.Logf("Port = %d", clientConfig.Port.GetAsInt())

	t.Logf("Address = %s", clientConfig.GetAddress())

	assert.NotZero(t, clientConfig.ClientMaxRecvSize.GetAsInt())
	t.Logf("ClientMaxRecvSize = %d", clientConfig.ClientMaxRecvSize.GetAsInt())

	base.Remove("grpc.clientMaxRecvSize")
	base.Save(role+".grpc.clientMaxRecvSize", "1000")
	assert.Equal(t, clientConfig.ClientMaxRecvSize.GetAsInt(), 1000)

	base.Remove(role + ".grpc.clientMaxRecvSize")
	assert.Equal(t, clientConfig.ClientMaxRecvSize.GetAsInt(), DefaultClientMaxRecvSize)

	assert.NotZero(t, clientConfig.ClientMaxSendSize.GetAsInt())
	t.Logf("ClientMaxSendSize = %d", clientConfig.ClientMaxSendSize.GetAsInt())

	base.Remove("grpc.clientMaxSendSize")
	base.Save(role+".grpc.clientMaxSendSize", "2000")
	assert.Equal(t, clientConfig.ClientMaxSendSize.GetAsInt(), 2000)

	base.Remove(role + ".grpc.clientMaxSendSize")
	assert.Equal(t, clientConfig.ClientMaxSendSize.GetAsInt(), DefaultClientMaxSendSize)

	assert.Equal(t, clientConfig.DialTimeout.GetAsInt(), DefaultDialTimeout)
	base.Save("grpc.client.dialTimeout", "aaa")
	assert.Equal(t, clientConfig.DialTimeout.GetAsInt(), DefaultDialTimeout)
	base.Save("grpc.client.dialTimeout", "100")
	assert.Equal(t, clientConfig.DialTimeout.GetAsDuration(time.Millisecond), 100*time.Millisecond)

	assert.Equal(t, clientConfig.KeepAliveTime.GetAsInt(), DefaultKeepAliveTime)
	base.Save("grpc.client.keepAliveTime", "a")
	assert.Equal(t, clientConfig.KeepAliveTime.GetAsInt(), DefaultKeepAliveTime)
	base.Save("grpc.client.keepAliveTime", "200")
	assert.Equal(t, clientConfig.KeepAliveTime.GetAsDuration(time.Millisecond), 200*time.Millisecond)

	assert.Equal(t, clientConfig.KeepAliveTimeout.GetAsInt(), DefaultKeepAliveTimeout)
	base.Save("grpc.client.keepAliveTimeout", "a")
	assert.Equal(t, clientConfig.KeepAliveTimeout.GetAsInt(), DefaultKeepAliveTimeout)
	base.Save("grpc.client.keepAliveTimeout", "500")
	assert.Equal(t, clientConfig.KeepAliveTimeout.GetAsDuration(time.Millisecond), 500*time.Millisecond)

	assert.Equal(t, clientConfig.MaxAttempts.GetAsInt(), DefaultMaxAttempts)
	base.Save("grpc.client.maxMaxAttempts", "a")
	assert.Equal(t, clientConfig.MaxAttempts.GetAsInt(), DefaultMaxAttempts)
	base.Save("grpc.client.maxMaxAttempts", "4")
	assert.Equal(t, clientConfig.MaxAttempts.GetAsInt(), 4)

	assert.Equal(t, DefaultInitialBackoff, clientConfig.InitialBackoff.GetAsFloat())
	base.Save(clientConfig.InitialBackoff.Key, "a")
	assert.Equal(t, DefaultInitialBackoff, clientConfig.InitialBackoff.GetAsFloat())
	base.Save(clientConfig.InitialBackoff.Key, "2.0")
	assert.Equal(t, 2.0, clientConfig.InitialBackoff.GetAsFloat())

	assert.Equal(t, clientConfig.MaxBackoff.GetAsFloat(), DefaultMaxBackoff)
	base.Save(clientConfig.MaxBackoff.Key, "a")
	assert.Equal(t, clientConfig.MaxBackoff.GetAsFloat(), DefaultMaxBackoff)
	base.Save(clientConfig.MaxBackoff.Key, "50.0")
	assert.Equal(t, 50.0, clientConfig.MaxBackoff.GetAsFloat())

	assert.Equal(t, clientConfig.CompressionEnabled.GetAsBool(), DefaultCompressionEnabled)
	base.Save("grpc.client.CompressionEnabled", "a")
	assert.Equal(t, clientConfig.CompressionEnabled.GetAsBool(), DefaultCompressionEnabled)
	base.Save(clientConfig.CompressionEnabled.Key, "true")
	assert.Equal(t, true, clientConfig.CompressionEnabled.GetAsBool())

	assert.Equal(t, clientConfig.CompressionLevel.GetValue(), DefaultCompressionLevel)
	base.Save(clientConfig.CompressionLevel.Key, "invalid")
	assert.Equal(t, clientConfig.CompressionLevel.GetValue(), DefaultCompressionLevel)
	base.Save(clientConfig.CompressionLevel.Key, "BEST")
	assert.Equal(t, "best", clientConfig.CompressionLevel.GetValue())

	assert.Equal(t, clientConfig.CompressionAlgorithm.GetValue(), DefaultCompressionAlgorithm)
	base.Save(clientConfig.CompressionAlgorithm.Key, "invalid")
	assert.Equal(t, clientConfig.CompressionAlgorithm.GetValue(), DefaultCompressionAlgorithm)
	base.Save(clientConfig.CompressionAlgorithm.Key, "gzip")
	assert.Equal(t, clientConfig.CompressionAlgorithm.GetValue(), DefaultCompressionAlgorithm)
	base.Save(clientConfig.CompressionAlgorithm.Key, "snappy")
	assert.Equal(t, "snappy", clientConfig.CompressionAlgorithm.GetValue())
	base.Save(clientConfig.CompressionAlgorithm.Key, "S2")
	assert.Equal(t, "s2", clientConfig.CompressionAlgorithm.GetValue())

	assert.Equal(t, clientConfig.CompressionCRC.GetAsBool(), DefaultCompressionCRC)
	base.Save(clientConfig.CompressionCRC.Key, "invalid")
	assert.Equal(t, clientConfig.CompressionCRC.GetAsBool(), DefaultCompressionCRC)
	base.Save(clientConfig.CompressionCRC.Key, "false")
	assert.Equal(t, false, clientConfig.CompressionCRC.GetAsBool())

	assert.Equal(t, DefaultCompressionConcurrency, clientConfig.CompressionConcurrency.GetAsInt())
	base.Save(clientConfig.CompressionConcurrency.Key, "invalid")
	assert.Equal(t, DefaultCompressionConcurrency, clientConfig.CompressionConcurrency.GetAsInt())
	base.Save(clientConfig.CompressionConcurrency.Key, "0")
	assert.Equal(t, DefaultCompressionConcurrency, clientConfig.CompressionConcurrency.GetAsInt())
	base.Save(clientConfig.CompressionConcurrency.Key, strconv.Itoa(MaxCompressionConcurrency+1))
	assert.Equal(t, DefaultCompressionConcurrency, clientConfig.CompressionConcurrency.GetAsInt())
	base.Save(clientConfig.CompressionConcurrency.Key, strconv.Itoa(MaxCompressionConcurrency))
	assert.Equal(t, MaxCompressionConcurrency, clientConfig.CompressionConcurrency.GetAsInt())

	assert.Equal(t, clientConfig.MinResetInterval.GetValue(), "1000")
	base.Save("grpc.client.minResetInterval", "abc")
	assert.Equal(t, clientConfig.MinResetInterval.GetValue(), "1000")
	base.Save("grpc.client.minResetInterval", "5000")
	assert.Equal(t, clientConfig.MinResetInterval.GetValue(), "5000")

	assert.Equal(t, clientConfig.MinSessionCheckInterval.GetValue(), "200")
	base.Save("grpc.client.minSessionCheckInterval", "abc")
	assert.Equal(t, clientConfig.MinSessionCheckInterval.GetValue(), "200")
	base.Save("grpc.client.minSessionCheckInterval", "500")
	assert.Equal(t, clientConfig.MinSessionCheckInterval.GetValue(), "500")

	assert.Equal(t, clientConfig.MaxCancelError.GetValue(), "32")
	base.Save("grpc.client.maxCancelError", "abc")
	assert.Equal(t, clientConfig.MaxCancelError.GetValue(), "32")
	base.Save("grpc.client.maxCancelError", "64")
	assert.Equal(t, clientConfig.MaxCancelError.GetValue(), "64")

	base.Save("common.security.tlsMode", "1")
	base.Save("tls.serverPemPath", "/pem")
	base.Save("tls.serverKeyPath", "/key")
	base.Save("tls.caPemPath", "/ca")
	assert.Equal(t, clientConfig.TLSMode.GetAsInt(), 1)
	assert.Equal(t, clientConfig.ServerPemPath.GetValue(), "/pem")
	assert.Equal(t, clientConfig.ServerKeyPath.GetValue(), "/key")
	assert.Equal(t, clientConfig.CaPemPath.GetValue(), "/ca")

	// Per-cluster TLS config lookup
	base.Save("tls.clusters.cluster-b.caPemPath", "/certs/cluster-b/ca.pem")
	base.Save("tls.clusters.cluster-b.clientPemPath", "/certs/cluster-b/client.pem")
	base.Save("tls.clusters.cluster-b.clientKeyPath", "/certs/cluster-b/client.key")

	caPem, clientPem, clientKey := clientConfig.GetClusterTLSConfig("cluster-b")
	assert.Equal(t, "/certs/cluster-b/ca.pem", caPem)
	assert.Equal(t, "/certs/cluster-b/client.pem", clientPem)
	assert.Equal(t, "/certs/cluster-b/client.key", clientKey)

	// Unknown cluster returns empty strings
	caPem, clientPem, clientKey = clientConfig.GetClusterTLSConfig("unknown-cluster")
	assert.Equal(t, "", caPem)
	assert.Equal(t, "", clientPem)
	assert.Equal(t, "", clientKey)

	// Per-cluster gRPC authority config lookup
	base.Save("grpc.clusters.cluster-b.authority", "proxy.example.com")
	authority := clientConfig.GetClusterAuthority("cluster-b")
	assert.Equal(t, "proxy.example.com", authority)

	// Unknown cluster returns empty string
	authority = clientConfig.GetClusterAuthority("unknown-cluster")
	assert.Equal(t, "", authority)
}

func TestInternalTLSParams(t *testing.T) {
	base := ComponentParam{}
	base.Init(NewBaseTable(SkipRemote(true)))
	var internalTLSCfg InternalTLSConfig
	internalTLSCfg.Init(base.baseTable)

	base.Save("common.security.internalTlsEnabled", "true")
	base.Save("internaltls.serverPemPath", "/pem")
	base.Save("internaltls.serverKeyPath", "/key")
	base.Save("internaltls.caPemPath", "/ca")
	base.Save("internaltls.sni", "localhost")
	assert.Equal(t, internalTLSCfg.InternalTLSEnabled.GetAsBool(), true)
	assert.Equal(t, internalTLSCfg.InternalTLSServerPemPath.GetValue(), "/pem")
	assert.Equal(t, internalTLSCfg.InternalTLSServerKeyPath.GetValue(), "/key")
	assert.Equal(t, internalTLSCfg.InternalTLSCaPemPath.GetValue(), "/ca")
	assert.Equal(t, internalTLSCfg.InternalTLSSNI.GetValue(), "localhost")
}

func TestInternalTLSServerModeDefaultsToPlainWhenTLSDisabled(t *testing.T) {
	// Arrange
	internalTLSCfg := givenInternalTLSConfig(map[string]string{"common.security.internaltlsEnabled": "false"})

	// Act
	serverMode := internalTLSCfg.GetServerMode()

	// Assert
	assert.Equal(t, InternalTLSServerModePlain, serverMode)
}

func TestInternalTLSServerModeDefaultsToTLSWhenTLSEnabled(t *testing.T) {
	// Arrange
	internalTLSCfg := givenInternalTLSConfig(map[string]string{"common.security.internaltlsEnabled": "true"})

	// Act
	serverMode := internalTLSCfg.GetServerMode()

	// Assert
	assert.Equal(t, InternalTLSServerModeTLS, serverMode)
}

func TestInternalTLSServerModeOverridesInternalTLSEnabled(t *testing.T) {
	// Arrange
	internalTLSCfg := givenInternalTLSConfig(map[string]string{
		"common.security.internaltlsEnabled": "false",
		"internaltls.serverMode":             InternalTLSServerModeMixed,
	})

	// Act
	serverMode := internalTLSCfg.GetServerMode()

	// Assert
	assert.Equal(t, InternalTLSServerModeMixed, serverMode)
}

func givenInternalTLSConfig(settings map[string]string) *InternalTLSConfig {
	base := ComponentParam{}
	base.Init(NewBaseTable(SkipRemote(true)))
	var internalTLSCfg InternalTLSConfig
	internalTLSCfg.Init(base.baseTable)
	for key, value := range settings {
		base.Save(key, value)
	}
	return &internalTLSCfg
}

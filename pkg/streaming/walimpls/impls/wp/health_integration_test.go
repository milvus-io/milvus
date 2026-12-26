// Licensed to the LF AI & Data foundation under one or more contributor
// license agreements. See the NOTICE file distributed with this work for
// additional information regarding copyright ownership. The ASF licenses this
// file to you under the Apache License, Version 2.0 (the "License"); you may
// not use this file except in compliance with the License. You may obtain a
// copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
// WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
// License for the specific language governing permissions and limitations
// under the License.

//go:build integration

package wp

import (
	"context"
	"encoding/json"
	"net"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/zilliztech/woodpecker/common/config"

	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// TestHealthCheckExternalWoodpecker requires a configured Woodpecker service,
// etcd, and object storage. It is intentionally excluded from ordinary unit
// test runs because it exercises external infrastructure.
func TestHealthCheckExternalWoodpecker(t *testing.T) {
	if os.Getenv("MILVUS_WOODPECKER_HEALTH_INTEGRATION") != "1" {
		t.Skip("set MILVUS_WOODPECKER_HEALTH_INTEGRATION=1 to run the external probe")
	}
	paramtable.Init()
	params := paramtable.Get()
	oldStorage := params.WoodpeckerCfg.StorageType.SwapTempValue("service")
	oldPools := params.WoodpeckerCfg.QuorumBufferPools.SwapTempValue("")
	t.Cleanup(func() {
		params.WoodpeckerCfg.StorageType.SwapTempValue(oldStorage)
		params.WoodpeckerCfg.QuorumBufferPools.SwapTempValue(oldPools)
	})

	healthy := &common.MQClusterStatus{}
	HealthCheck(context.Background(), healthy)
	require.True(t, healthy.Health, healthy.Reason)
	require.NotEmpty(t, healthy.Members)
	for _, member := range healthy.Members {
		require.True(t, member.Health, member.Reason)
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	unreachableEndpoint := listener.Addr().String()
	require.NoError(t, listener.Close())
	unreachablePools, err := json.Marshal([]config.QuorumBufferPool{{
		Name:  "health-probe-failure",
		Seeds: []string{unreachableEndpoint},
	}})
	require.NoError(t, err)
	params.WoodpeckerCfg.QuorumBufferPools.SwapTempValue(string(unreachablePools))

	failed := &common.MQClusterStatus{}
	HealthCheck(context.Background(), failed)
	require.False(t, failed.Health, failed.Reason)
	require.NotEmpty(t, failed.Reason)

	params.WoodpeckerCfg.QuorumBufferPools.SwapTempValue(oldPools)
	recovered := &common.MQClusterStatus{}
	HealthCheck(context.Background(), recovered)
	require.True(t, recovered.Health, recovered.Reason)
}

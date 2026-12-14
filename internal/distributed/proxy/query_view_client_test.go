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

package grpcproxy

import (
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/internal/views/queryclient"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type fakeViewQueryClient struct {
	queryclient.ViewQueryClient
	closes int
}

func (c *fakeViewQueryClient) Close() { c.closes++ }

type fakeViewQueryClientProxy struct {
	types.ProxyComponent
	client queryclient.ViewQueryClient
}

func (s *fakeViewQueryClientProxy) SetViewQueryClient(c queryclient.ViewQueryClient) { s.client = c }
func (*fakeViewQueryClientProxy) QueryViewOptions() []queryclient.StandaloneOption {
	return []queryclient.StandaloneOption{queryclient.WithQueryHook(nil)}
}

func TestInitViewQueryClientInjectsClient(t *testing.T) {
	expected := &fakeViewQueryClient{}
	host := &fakeViewQueryClientProxy{}
	server := &Server{proxy: host}
	require.Error(t, (&Server{}).initViewQueryClient(host))
	build := mockey.Mock(queryclient.NewStandaloneClient).Return(expected, nil).Build()
	defer build.UnPatch()
	require.NoError(t, server.initViewQueryClient(host))
	require.Same(t, expected, host.client)
	require.Same(t, expected, server.viewQueryClient)
	server.closeViewQueryClient()
	server.closeViewQueryClient()
	require.Equal(t, 1, expected.closes)
	require.Nil(t, server.viewQueryClient)
}

func TestProxyReplicaSelectionConfiguration(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	cfg := &params.ProxyCfg
	for _, item := range []*paramtable.ParamItem{&cfg.ReplicaSelectionPolicy, &cfg.LatencyWeightedDecay, &cfg.LatencyWeightedMinShare, &cfg.HedgingEnabled, &cfg.HedgingMinDelay} {
		key, value := item.Key, item.GetValue()
		t.Cleanup(func() { require.NoError(t, params.Save(key, value)) })
	}
	provider := func() queryclient.ReplicaSelectionConfig { return queryclient.CurrentRuntimeConfig().ReplicaSelection }
	require.NotNil(t, provider)
	defaults := provider()
	require.True(t, defaults.LatencyWeighted)
	require.True(t, defaults.HedgeEnabled)

	require.NoError(t, params.Save(cfg.ReplicaSelectionPolicy.Key, "look_aside"))
	require.NoError(t, params.Save(cfg.HedgingEnabled.Key, "false"))
	disabled := provider()
	require.False(t, disabled.LatencyWeighted, "explicit look_aside preserves the existing QueryView router")
	require.False(t, disabled.HedgeEnabled, "hedging can be explicitly disabled")

	// Hedging can be enabled independently while keeping round-robin/look_aside selection.
	require.NoError(t, params.Save(cfg.HedgingEnabled.Key, "true"))
	hedgedOnly := provider()
	require.False(t, hedgedOnly.LatencyWeighted)
	require.True(t, hedgedOnly.HedgeEnabled)

	// Live policy switch to latency_weighted applies to new shard requests without restart.
	require.NoError(t, params.Save(cfg.ReplicaSelectionPolicy.Key, "latency_weighted"))
	for key, value := range map[string]string{cfg.LatencyWeightedDecay.Key: "10s", cfg.LatencyWeightedMinShare.Key: "0.001", cfg.HedgingMinDelay.Key: "200ms"} {
		require.NoError(t, params.Save(key, value))
	}
	captured := provider()
	require.True(t, captured.LatencyWeighted)
	require.Equal(t, 10*time.Second, captured.Decay)
	require.Equal(t, .001, captured.MinShare)
	require.True(t, captured.HedgeEnabled)
	require.Equal(t, 200*time.Millisecond, captured.HedgeMinDelay)
	require.NoError(t, params.Save(cfg.ReplicaSelectionPolicy.Key, "look_aside"))
	require.False(t, provider().LatencyWeighted)
	require.True(t, captured.LatencyWeighted, "previous requests retain their captured mode")
}

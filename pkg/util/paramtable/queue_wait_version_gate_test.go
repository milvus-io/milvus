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
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v2/config"
	"github.com/milvus-io/milvus/pkg/v2/util/typeutil"
)

func TestQueueWaitVersionGate(t *testing.T) {
	p := &ComponentParam{}
	p.Init(NewBaseTable(SkipRemote(true)))
	item := &p.QueryNodeCfg.MaxQueueWaitRatio
	require.Contains(t, p.versionGateItems(), item)
	require.Equal(t, "auto", item.DefaultValue)
	require.Equal(t, "2.6.28", item.VersionGateSwitcher.GateVersion)
	require.Equal(t, time.Minute, item.VersionGateSwitcher.SwitchDelay)
	require.Zero(t, item.GetAsFloat())
	for _, value := range []string{"0.15", "0", "auto"} {
		require.NoError(t, p.Save(item.Key, value))
		want := 0.0
		if value == "0.15" {
			want = 0.15
		}
		require.Equal(t, want, item.GetAsFloat())
	}
	// A deployment without remote config remains off.
	p.startVersionGates()
	require.Zero(t, item.GetAsFloat())
	// Embedded deployments use only their local version, without a delay.
	p.baseTable.config.skipRemote = false
	require.NoError(t, p.Save(p.EtcdCfg.UseEmbedEtcd.Key, "true"))
	item.VersionGateSwitcher.GateVersion = "99.0.0"
	p.startVersionGates()
	require.Zero(t, item.GetAsFloat())
	item.VersionGateSwitcher.GateVersion = "0.0.1"
	p.startVersionGates()
	require.Equal(t, 0.15, item.GetAsFloat())
	require.NoError(t, p.Save(item.Key, "0"))
	require.Zero(t, item.GetAsFloat())
}

func TestQueueWaitGateConfigRefreshAndRestart(t *testing.T) {
	cli, _ := setupEmbedEtcd(t)
	metaRoot, configRoot := testRoots(t)
	p := &ComponentParam{}
	bt := NewBaseTable(SkipRemote(true))
	p.Init(bt)
	item := &p.QueryNodeCfg.MaxQueueWaitRatio
	source, err := config.NewEtcdSource(cli, &config.EtcdInfo{KeyPrefix: configRoot, RefreshInterval: time.Hour})
	require.NoError(t, err)
	defer source.Close()
	require.NoError(t, bt.mgr.AddSource(source))
	oldBase := params.baseTable
	params.baseTable = bt
	defer func() { params.baseTable = oldBase }()
	c := newTestConfirmator(t, cli, metaRoot, configRoot)
	require.NoError(t, c.registerGate(item.Key, item.VersionGateSwitcher))
	gate := c.gates[0]
	ctx := context.Background()
	putSession(t, cli, metaRoot, typeutil.ProxyRole, "proxy", "2.6.28")
	putSession(t, cli, metaRoot, typeutil.QueryNodeRole, "worker", "2.6.27")
	_, err = c.reloadSessions(ctx)
	require.NoError(t, err)
	require.False(t, c.processGates(ctx))
	require.True(t, gate.armedAt.IsZero())
	require.Zero(t, item.GetAsFloat())

	putSession(t, cli, metaRoot, typeutil.QueryNodeRole, "worker", "2.6.28")
	_, err = c.reloadSessions(ctx)
	require.NoError(t, err)
	require.False(t, c.processGates(ctx), "the stability window must elapse")
	require.False(t, gate.armedAt.IsZero())
	putSession(t, cli, metaRoot, typeutil.QueryNodeRole, "worker", "2.6.27")
	_, err = c.reloadSessions(ctx)
	require.NoError(t, err)
	require.False(t, c.processGates(ctx))
	require.True(t, gate.armedAt.IsZero(), "an old node resets the window")
	putSession(t, cli, metaRoot, typeutil.QueryNodeRole, "worker", "2.6.28")
	_, err = c.reloadSessions(ctx)
	require.NoError(t, err)
	require.False(t, c.processGates(ctx))
	putSession(t, cli, metaRoot, typeutil.ProxyRole, "proxy", "2.6.27")
	_, err = c.reloadSessions(ctx)
	require.NoError(t, err)
	require.False(t, c.processGates(ctx))
	require.True(t, gate.armedAt.IsZero(), "an old Proxy also prevents queue rejection")
	putSession(t, cli, metaRoot, typeutil.ProxyRole, "proxy", "2.6.28")
	_, err = c.reloadSessions(ctx)
	require.NoError(t, err)
	require.False(t, c.processGates(ctx))
	gate.armedAt = time.Now().Add(-item.VersionGateSwitcher.SwitchDelay)
	require.True(t, c.processGates(ctx))
	require.NoError(t, source.RefreshConfigurationsLinearizable())
	require.Equal(t, 0.15, item.GetAsFloat(), "QueryNode accessor must observe the config-center flip")

	// The persisted switch is deliberately one-shot, including after restart.
	putSession(t, cli, metaRoot, typeutil.QueryNodeRole, "worker", "2.6.27")
	restarted := newTestConfirmator(t, cli, metaRoot, configRoot)
	require.NoError(t, restarted.registerGate(item.Key, item.VersionGateSwitcher))
	require.NoError(t, restarted.start(ctx))
	defer restarted.close()
	require.True(t, restarted.gates[0].resolved)
	require.Equal(t, 0.15, item.GetAsFloat())
	// Rollback requires an explicit override in the effective config source.
	putConfig(t, cli, configRoot, item.Key, "0")
	require.NoError(t, source.RefreshConfigurationsLinearizable())
	require.Zero(t, item.GetAsFloat())
}

func TestReadGatesExplicitToAutoRequiresRestart(t *testing.T) {
	cli, _ := setupEmbedEtcd(t)
	metaRoot, configRoot := testRoots(t)
	p := &ComponentParam{}
	bt := NewBaseTable(SkipRemote(true))
	p.Init(bt)
	source, err := config.NewEtcdSource(cli, &config.EtcdInfo{KeyPrefix: configRoot, RefreshInterval: time.Hour})
	require.NoError(t, err)
	defer source.Close()
	require.NoError(t, bt.mgr.AddSource(source))
	oldBase := params.baseTable
	params.baseTable = bt
	defer func() { params.baseTable = oldBase }()
	for _, item := range []*ParamItem{&p.ProxyCfg.HedgingEnabled, &p.QueryNodeCfg.MaxQueueWaitRatio} {
		putConfig(t, cli, configRoot, item.Key, item.VersionGateSwitcher.PreSwitchValue)
		require.NoError(t, source.RefreshConfigurationsLinearizable())
		c := newTestConfirmator(t, cli, metaRoot, configRoot)
		require.NoError(t, c.registerGate(item.Key, item.VersionGateSwitcher))
		require.NoError(t, c.start(context.Background()))
		require.True(t, c.gates[0].resolved)
		putConfig(t, cli, configRoot, item.Key, "auto")
		require.NoError(t, source.RefreshConfigurationsLinearizable())
		putSession(t, cli, metaRoot, typeutil.ProxyRole, "proxy", item.VersionGateSwitcher.GateVersion)
		_, err = c.reloadSessions(context.Background())
		require.NoError(t, err)
		require.True(t, c.processGates(context.Background()))
		require.Equal(t, item.VersionGateSwitcher.PreSwitchValue, item.GetValue())
		c.close()
		restarted := newTestConfirmator(t, cli, metaRoot, configRoot)
		require.NoError(t, restarted.registerGate(item.Key, item.VersionGateSwitcher))
		_, err = restarted.reloadSessions(context.Background())
		require.NoError(t, err)
		require.False(t, restarted.processGates(context.Background()))
		restarted.gates[0].armedAt = time.Now().Add(-item.VersionGateSwitcher.SwitchDelay)
		require.True(t, restarted.processGates(context.Background()))
		require.NoError(t, source.RefreshConfigurationsLinearizable())
		require.Equal(t, item.VersionGateSwitcher.TargetValue, item.GetValue())
		restarted.close()
	}
}

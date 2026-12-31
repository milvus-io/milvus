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
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestQueryViewConfiguration(t *testing.T) {
	bt := NewBaseTable(SkipRemote(true), SkipEnv(true), Files([]string{}))
	t.Cleanup(bt.mgr.Close)
	params := &ComponentParam{}
	params.Init(bt)
	p := &params.QueryViewCfg
	yaml := NewBaseTableFromYamlOnly("milvus.yaml")
	t.Cleanup(yaml.mgr.Close)
	require.Equal(t, "10s", yaml.Get(p.CohortPromoteTimeout.Key))
	require.Equal(t, "10s", p.CohortPromoteTimeout.DefaultValue)
	require.NoError(t, params.Save(p.CohortPromoteTimeout.Key, "0"))
	require.Zero(t, p.CohortPromoteTimeout.GetAsDurationByParse())
	require.Equal(t, "30s", yaml.Get(p.NonEquivalentCohortPromoteTimeout.Key))
	require.Equal(t, "30s", p.NonEquivalentCohortPromoteTimeout.DefaultValue)
	require.NoError(t, params.Save(p.NonEquivalentCohortPromoteTimeout.Key, "0"))
	require.Zero(t, p.NonEquivalentCohortPromoteTimeout.GetAsDurationByParse())
	require.Equal(t, 4.0, p.ReadWaitTimeTickMultiplier.GetAsFloat())
	require.Equal(t, 10*time.Second, p.ReplicaSyncTimeout.GetAsDurationByParse())
	require.Equal(t, p.ReplicaSyncTimeout.DefaultValue, yaml.Get(p.ReplicaSyncTimeout.Key))
	for _, value := range []string{"0", "-1s", "50ms"} {
		require.NoError(t, params.Save(p.ReplicaSyncTimeout.Key, value))
		want, err := time.ParseDuration(value)
		require.NoError(t, err)
		require.Equal(t, want, p.ReplicaSyncTimeout.GetAsDurationByParse())
	}
	require.NoError(t, params.Save(p.ReplicaSyncTimeout.Key, "25"))
	require.Equal(t, 25*time.Millisecond, p.ReplicaSyncTimeout.GetAsDurationByParse())
	require.NoError(t, params.Reset(p.ReplicaSyncTimeout.Key))
	require.Equal(t, 30*time.Second, p.NonEquivalentReplicaSyncTimeout.GetAsDurationByParse())
	require.Equal(t, p.NonEquivalentReplicaSyncTimeout.DefaultValue, yaml.Get(p.NonEquivalentReplicaSyncTimeout.Key))
	for _, value := range []string{"0", "-1s", "75ms"} {
		require.NoError(t, params.Save(p.NonEquivalentReplicaSyncTimeout.Key, value))
		want, err := time.ParseDuration(value)
		require.NoError(t, err)
		require.Equal(t, want, p.NonEquivalentReplicaSyncTimeout.GetAsDurationByParse())
	}
	require.NoError(t, params.Save(p.NonEquivalentReplicaSyncTimeout.Key, "45"))
	require.Equal(t, 45*time.Millisecond, p.NonEquivalentReplicaSyncTimeout.GetAsDurationByParse())
	require.NoError(t, params.Reset(p.NonEquivalentReplicaSyncTimeout.Key))
	require.Equal(t, p.ReadWaitTimeTickMultiplier.DefaultValue, yaml.Get(p.ReadWaitTimeTickMultiplier.Key))
	for value, want := range map[string]float64{"2.5": 2.5, "0": 0, "-1": -1} {
		require.NoError(t, params.Save("queryView.readWaitTimeTickMultiplier", value))
		require.Equal(t, want, p.ReadWaitTimeTickMultiplier.GetAsFloat())
	}
	require.NoError(t, params.Reset("queryView.readWaitTimeTickMultiplier"))
	require.Equal(t, HandoffPolicyLinear, p.GetHandoffPolicy())
	require.Equal(t, 30*time.Second, p.LinearHandoffDuration.GetAsDurationByParse())
	require.Equal(t, .1, p.LinearHandoffInitialRatio.GetAsFloat())
	require.Equal(t, 30*time.Second, p.MirroringLinearMirrorDuration.GetAsDurationByParse())
	require.Equal(t, 30*time.Second, p.MirroringLinearLinearDuration.GetAsDurationByParse())
	require.Equal(t, .1, p.MirroringLinearLinearInitialRatio.GetAsFloat())
	require.Equal(t, 5*time.Second, p.MirroringLinearTimeout.GetAsDurationByParse())
	initial, mirror, valid := p.GetHandoffRatios(HandoffPolicyMirroringLinear)
	require.True(t, valid)
	require.Equal(t, .1, initial)
	require.Equal(t, .01, mirror)
	require.Equal(t, time.Minute, p.BalancerReconcileInterval.GetAsDurationByParse())
	require.Equal(t, "queryView.logicalSize.segmentBaseCost", p.LogicalSizeSegmentBaseCost.Key)
	require.Equal(t, "queryView.balancer.scoring.targetLogicalSizePerNode", p.BalancerTargetLogicalSizePerNode.Key)
	require.Equal(t, int64(16), p.LogicalSizeSegmentBaseCost.GetAsInt64())
	require.Equal(t, "rowCount", p.LogicalSizeSource.GetValue())
	require.Equal(t, int64(64*1024), p.LogicalSizeBytesPerUnit.GetAsSize())
	require.Equal(t, int64(100000), p.BalancerTargetLogicalSizePerNode.GetAsInt64())
	defaults := map[string]string{
		"nonEquivalentCohortPromoteTimeout":                "30s",
		"cohortPromoteTimeout":                             "10s",
		"replicaSyncTimeout":                               "10s",
		"nonEquivalentReplicaSyncTimeout":                  "30s",
		"readWaitTimeTickMultiplier":                       "4",
		"handoffPolicy.mirroringLinear.mirrorDuration":     "30s",
		"handoffPolicy.mirroringLinear.mirrorRatio":        "0.01",
		"handoffPolicy.mirroringLinear.linearDuration":     "30s",
		"handoffPolicy.mirroringLinear.linearInitialRatio": "0.1",
		"handoffPolicy.mirroringLinear.timeout":            "5s",
		"handoffPolicy.type":                               "linear",
		"handoffPolicy.linear.duration":                    "30s",
		"handoffPolicy.linear.initialRatio":                "0.1",
		"logicalSize.source":                               "rowCount",
		"logicalSize.bytesPerUnit":                         "64KB",
		"logicalSize.segmentBaseCost":                      "16",
		"balancer.shardBatchSize":                          "100",
		"balancer.reconcileInterval":                       "1m",
		"balancer.optimization.enabled":                    "true",
		"balancer.optimization.moveShareLimit.enabled":     "true",
		"balancer.optimization.minScoreGain":               "1",
		"balancer.scoring.targetLogicalSizePerNode":        "100000",
		"balancer.scoring.resourceGroup.weight":            "1",
		"balancer.scoring.resourceGroup.relativeTolerance": "0.1",
		"balancer.scoring.resourceGroup.absoluteTolerance": "100000",
		"balancer.scoring.concentration.shardWeight":       "1",
		"balancer.scoring.concentration.collectionWeight":  "1",
		"balancer.scoring.concentration.relativeTolerance": "0.1",
		"balancer.scoring.fanout.weight":                   "1",
		"balancer.scoring.fanout.hysteresis":               "0.1",
		"balancer.scoring.movement.moveCostPerUnit":        "0.02",
		"balancer.scoring.movement.loadCostPerUnit":        "0.08",
	}
	// Projections contain configured source/overlay values, not unset defaults.
	for key, value := range defaults {
		require.NoError(t, params.Save("queryView."+key, value))
	}
	for _, component := range []string{"querycoord", "querynode", "streamingnode", "proxy"} {
		projected := params.GetComponentConfigurations(component, "queryview")
		for key, want := range defaults {
			require.Equal(t, want, projected[strings.ToLower(strings.ReplaceAll("queryview"+key, ".", ""))], component+": "+key)
		}
	}
	require.Empty(t, params.GetComponentConfigurations("querycoord", "queryCoord.queryView"))
	require.NoError(t, params.Save(p.BalancerReconcileInterval.Key, "250ms"))
	require.Equal(t, 250*time.Millisecond, p.BalancerReconcileInterval.GetAsDurationByParse())
	require.Equal(t, "250ms", params.GetComponentConfigurations("querycoord", "queryviewbalancerreconcileinterval")["queryviewbalancerreconcileinterval"])
}

func TestQueryViewHandoffPolicy(t *testing.T) {
	base := NewBaseTable(SkipRemote(true), SkipEnv(true), Files([]string{}))
	t.Cleanup(base.mgr.Close)
	params := &ComponentParam{}
	params.Init(base)
	cfg := &params.QueryViewCfg
	for _, tc := range []struct {
		key    string
		policy HandoffPolicy
		other  HandoffPolicy
	}{
		{cfg.LinearHandoffInitialRatio.Key, HandoffPolicyLinear, HandoffPolicyMirroringLinear},
		{cfg.MirroringLinearLinearInitialRatio.Key, HandoffPolicyMirroringLinear, HandoffPolicyLinear},
		{cfg.MirroringLinearMirrorRatio.Key, HandoffPolicyMirroringLinear, HandoffPolicyLinear},
	} {
		for _, bad := range []string{"0.1x", "1e309", "NaN", "-0.1", "1.1"} {
			require.NoError(t, params.Save(tc.key, bad))
			_, _, valid := cfg.GetHandoffRatios(tc.policy)
			require.False(t, valid, "%s=%s", tc.key, bad)
			_, _, otherValid := cfg.GetHandoffRatios(tc.other)
			require.True(t, otherValid, "%s=%s must not affect %s", tc.key, bad, tc.other)
		}
		require.NoError(t, params.Reset(tc.key))
	}
	for _, test := range []struct {
		value string
		want  HandoffPolicy
	}{
		{string(HandoffPolicyLinear), HandoffPolicyLinear},
		{string(HandoffPolicyMirroringLinear), HandoffPolicyMirroringLinear},
		{string(HandoffPolicyImmediate), HandoffPolicyImmediate},
		{"unknown", HandoffPolicyImmediate},
		{"", HandoffPolicyImmediate},
	} {
		require.NoError(t, params.Save(cfg.HandoffPolicy.Key, test.value))
		require.Equal(t, test.want, cfg.GetHandoffPolicy())
	}
	require.NoError(t, params.Reset(cfg.HandoffPolicy.Key))
	require.Equal(t, HandoffPolicyLinear, cfg.GetHandoffPolicy())
}

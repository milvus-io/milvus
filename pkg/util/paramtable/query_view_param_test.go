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
	"os"
	"path/filepath"
	"reflect"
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
	require.Equal(t, 4, p.SchedulerStartedBurst.GetAsInt())
	require.Zero(t, p.SchedulerMaxExecutionSlots.GetAsInt())
	require.Equal(t, HandoffPolicyLinear, p.GetHandoffPolicy())
	require.Equal(t, 30*time.Second, p.LinearHandoffDuration.GetAsDurationByParse())
	require.Equal(t, .1, p.LinearHandoffInitialRatio.GetAsFloat())
	require.Equal(t, time.Minute, p.BalancerReconcileInterval.GetAsDurationByParse())
	require.Equal(t, "queryView.logicalSize.segmentBaseCost", p.LogicalSizeSegmentBaseCost.Key)
	require.Equal(t, "queryView.balancer.scoring.targetLogicalSizePerNode", p.BalancerTargetLogicalSizePerNode.Key)
	require.Equal(t, int64(16), p.LogicalSizeSegmentBaseCost.GetAsInt64())
	require.Equal(t, "rowCount", p.LogicalSizeSource.GetValue())
	require.Equal(t, int64(64*1024), p.LogicalSizeBytesPerUnit.GetAsSize())
	require.Equal(t, int64(100000), p.BalancerTargetLogicalSizePerNode.GetAsInt64())
	defaults := map[string]string{
		"scheduler.startedBurst":                           "4",
		"scheduler.maxExecutionSlots":                      "0",
		"handoffPolicy.type":                               "linear",
		"handoffPolicy.linear.duration":                    "30s",
		"handoffPolicy.linear.initialRatio":                "0.1",
		"logicalSize.source":                               "rowCount",
		"logicalSize.bytesPerUnit":                         "64KB",
		"logicalSize.segmentBaseCost":                      "16",
		"balancer.shardBatchSize":                          "100",
		"balancer.reconcileInterval":                       "1m",
		"balancer.optimization.enabled":                    "true",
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

func TestQueryViewSchedulerFileRefresh(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("MILVUSCONF", dir)
	path := filepath.Join(dir, "milvus.yaml")
	write := func(burst, slots string) {
		body := "queryView:\n  scheduler:\n    startedBurst: " + burst + "\n    maxExecutionSlots: " + slots + "\n"
		require.NoError(t, os.WriteFile(path+".tmp", []byte(body), 0o600))
		require.NoError(t, os.Rename(path+".tmp", path))
	}
	write("2", "3")
	base := NewBaseTable(SkipRemote(true), SkipEnv(true), Files([]string{"milvus.yaml"}), Interval(10*time.Millisecond))
	t.Cleanup(base.mgr.Close)
	var cfg queryViewConfig
	cfg.init(base)
	for _, name := range []string{"SchedulerStartedBurst", "SchedulerMaxExecutionSlots"} {
		field, ok := reflect.TypeOf(&cfg).Elem().FieldByName(name)
		require.True(t, ok)
		require.Equal(t, "true", field.Tag.Get("refreshable"))
	}
	require.True(t, cfg.SchedulerStartedBurst.Export && cfg.SchedulerMaxExecutionSlots.Export)
	require.Equal(t, 2, cfg.SchedulerStartedBurst.GetAsInt())
	require.Equal(t, 3, cfg.SchedulerMaxExecutionSlots.GetAsInt())
	write("invalid", "invalid")
	require.Eventually(t, func() bool {
		return cfg.SchedulerStartedBurst.GetAsInt() == 4 && cfg.SchedulerMaxExecutionSlots.GetAsInt() == 0
	}, 5*time.Second, 10*time.Millisecond)
	for _, v := range []string{"0", "-1"} {
		require.NoError(t, base.Save(cfg.SchedulerStartedBurst.Key, v))
		require.Equal(t, 4, cfg.SchedulerStartedBurst.GetAsInt())
	}
}

func TestQueryViewHandoffPolicy(t *testing.T) {
	base := NewBaseTable(SkipRemote(true), SkipEnv(true), Files([]string{}))
	t.Cleanup(base.mgr.Close)
	params := &ComponentParam{}
	params.Init(base)
	cfg := &params.QueryViewCfg
	for _, test := range []struct {
		value string
		want  HandoffPolicy
	}{
		{string(HandoffPolicyLinear), HandoffPolicyLinear},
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

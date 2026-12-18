// Licensed to the LF AI & Data foundation under one or more contributor
// license agreements. See the NOTICE file distributed with this work for
// additional information regarding copyright ownership. The ASF licenses this
// file to you under the Apache License, Version 2.0 (the "License"); you may not
// use this file except in compliance with the License. You may obtain a copy of
// the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
// WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
// License for the specific language governing permissions and limitations
// under the License.

package importv3

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestGetReshardPolicyDerivesRunConfiguration(t *testing.T) {
	initReshardPipelineParams(t)
	bt := paramtable.Get()

	const fragmentTarget = int64(32 << 20)
	fix := newReshardPipelineFixture()
	plan := fix.plan([]*internalpb.ImportFile{fix.source(1)}, fragmentTarget)
	req := fix.request(plan, 2)

	policy, err := getReshardPolicy(req, plan, 1<<30)
	require.NoError(t, err)

	require.Equal(t, int64(2), policy.slot)

	require.NotEqual(t, fragmentTarget, policy.write.writers.Share)
	require.Equal(t, policy.basis/2/int64(len(plan.GetVchannels())*len(plan.GetPartitionIds())), policy.write.writers.Share)
	require.EqualValues(t, 512<<20, policy.basis)
	require.Equal(t, policy.basis/bt.CommonCfg.ReadBatchCount.GetAsInt64(), policy.source.bufferSize)
}

func TestGetReshardPolicyClampsSlot(t *testing.T) {
	initReshardPipelineParams(t)
	bt := paramtable.Get()
	fix := newReshardPipelineFixture()

	plan := fix.plan([]*internalpb.ImportFile{fix.source(1)}, 8<<20)

	t.Run("slot clamped to one", func(t *testing.T) {
		policy, err := getReshardPolicy(fix.request(plan, 0), plan, 0)
		require.NoError(t, err)
		require.Equal(t, int64(1), policy.slot)
		require.Equal(t, bt.DataCoordCfg.SegmentMaxSize.GetAsInt64()<<20, policy.basis)
	})

	t.Run("slot dispatch retains a target larger than the worker default", func(t *testing.T) {
		req := fix.request(plan, 1)
		req.ReadBasisBytes = bt.DataCoordCfg.SegmentMaxSize.GetAsInt64() << 21
		policy, err := getReshardPolicy(req, plan, 0)
		require.NoError(t, err)
		require.Equal(t, req.ReadBasisBytes, policy.basis)
		require.Equal(t, req.ReadBasisBytes/bt.CommonCfg.ReadBatchCount.GetAsInt64(), policy.source.bufferSize)
	})
}

func TestReshardSharesWriteBudget(t *testing.T) {
	initReshardPipelineParams(t)
	fix := newReshardPipelineFixture()
	plan := fix.plan([]*internalpb.ImportFile{fix.source(1)}, 128<<20)
	plan.Vchannels = []string{"a", "b", "c", "d"}
	req := fix.request(plan, 1)
	req.ReadBasisBytes = 8 << 20
	policy, err := getReshardPolicy(req, plan, 2<<30)
	require.NoError(t, err)
	require.EqualValues(t, 2<<30, policy.memoryBudget)
	require.EqualValues(t, 16<<20, policy.source.bufferSize)
	share := req.ReadBasisBytes / 2 / int64(len(plan.GetVchannels())*len(plan.GetPartitionIds()))
	require.Equal(t, share, policy.write.writers.Share)
	key := paramtable.Get().CommonCfg.WriteBufferCoefficient.Key
	defer paramtable.Get().Reset(key)
	require.NoError(t, paramtable.Get().Save(key, "8"))
	smaller, err := getReshardPolicy(req, plan, 2<<30)
	require.NoError(t, err)
	require.Equal(t, share/2, smaller.write.writers.Share)
	require.Equal(t, policy.source.bufferSize, smaller.source.bufferSize)
	require.Equal(t, req.ReadBasisBytes, policy.basis)
}

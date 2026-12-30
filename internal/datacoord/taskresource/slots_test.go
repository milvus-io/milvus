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

package taskresource

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestMemorySlots(t *testing.T) {
	paramtable.Init()
	cfg := &paramtable.Get().DataNodeCfg
	defer cfg.WorkerSlotUnit.SwapTempValue(cfg.WorkerSlotUnit.SwapTempValue("16"))
	defer cfg.BuildParallel.SwapTempValue(cfg.BuildParallel.SwapTempValue("1"))
	defer cfg.StandaloneSlotRatio.SwapTempValue(cfg.StandaloneSlotRatio.SwapTempValue("0.25"))
	defer paramtable.SetRole(paramtable.GetRole())
	const gib = int64(1) << 30
	paramtable.SetRole(typeutil.DataNodeRole)
	resource := ImportV3(gib, gib)
	require.EqualValues(t, 3*gib, resource.Memory)
	require.EqualValues(t, 6, MemorySlots(resource.Memory))
	require.EqualValues(t, 1, MemorySlots(0))
	paramtable.SetRole(typeutil.StandaloneRole)
	require.Equal(t, resource, ImportV3(gib, gib))
	require.EqualValues(t, 2, MemorySlots(resource.Memory))
	require.EqualValues(t, 1, MemorySlots(2*gib))
	require.EqualValues(t, 2, MemorySlots(2*gib+1))
	require.EqualValues(t, 1<<32, MemorySlots(math.MaxInt64))
	cfg.WorkerSlotUnit.SwapTempValue("9223372036854775807")
	cfg.BuildParallel.SwapTempValue("2")
	require.EqualValues(t, math.MaxInt64, MemorySlots(math.MaxInt64))
}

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
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const bytesPerWorkerMemoryUnit = int64(8) << 30

// MemorySlots converts a peak memory estimate to legacy worker slots.
func MemorySlots(peakBytes int64) int64 {
	// CalculateNodeSlots exposes WorkerSlotUnit * BuildParallel slots per 8 GiB
	// memory unit. Use the inverse conversion so the coordinator and worker
	// account for the same amount of memory per slot.
	cfg := &paramtable.Get().DataNodeCfg
	workerSlotsPerMemoryUnit := meta.SaturatingMul(
		max(cfg.WorkerSlotUnit.GetAsInt64(), 1),
		max(cfg.BuildParallel.GetAsInt64(), 1),
	)
	if paramtable.GetRole() == typeutil.StandaloneRole {
		workerSlotsPerMemoryUnit = max(
			scaled(workerSlotsPerMemoryUnit, cfg.StandaloneSlotRatio.GetAsFloat()),
			1,
		)
	}
	bytesPerSlot := max(bytesPerWorkerMemoryUnit/workerSlotsPerMemoryUnit, 1)
	return max(meta.CeilDiv(peakBytes, bytesPerSlot), 1)
}

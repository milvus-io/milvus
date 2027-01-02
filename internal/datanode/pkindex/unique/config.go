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

package unique

import (
	"path/filepath"
	"time"

	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// Config configures the DataNode PKUniqueJob generic task executor
// (PKScanSort, PKPlanSplit, PKRangeMerge).
type Config struct {
	// LocalRoot is the isolated scratch directory (<localStorage.path>/pk_index/_unique).
	// It is completely separate from pk_index/_compaction and pk_index/_streaming.
	// The executor clears LocalRoot once before accepting its first task.
	LocalRoot string
	// ScanSortParallelism caps concurrent PKScanSort tasks.
	ScanSortParallelism int
	// PlanSplitParallelism caps concurrent PKPlanSplit tasks.
	PlanSplitParallelism int
	// RangeMergeParallelism caps concurrent PKRangeMerge tasks.
	RangeMergeParallelism int
	// ScanSortMemoryBudget is the per-task in-memory sort buffer budget before
	// spilling a temporary sorted run SST to local scratch.
	ScanSortMemoryBudget int64
	// TerminalTaskTTL is how long terminal task results remain queryable before
	// eviction (local scratch is always deleted immediately on terminal state).
	TerminalTaskTTL time.Duration
	// DiskMargin is kept outside the reservation pool and required on top of
	// estimated task local disk usage during admission.
	DiskMargin int64
	// Default per-task slot counts used when CreateTask omits task_slot.
	DefaultScanSortSlot   int64
	DefaultPlanSplitSlot  int64
	DefaultRangeMergeSlot int64
}

// ConfigFromParams builds a Config from Milvus's paramtable.
func ConfigFromParams() Config {
	p := paramtable.Get()
	return Config{
		LocalRoot:             filepath.Join(p.LocalStorageCfg.Path.GetValue(), common.PKIndexPath, "_unique"),
		ScanSortParallelism:   max(p.DataNodeCfg.PKUniqueScanSortParallelism.GetAsInt(), 1),
		PlanSplitParallelism:  max(p.DataNodeCfg.PKUniquePlanSplitParallelism.GetAsInt(), 1),
		RangeMergeParallelism: max(p.DataNodeCfg.PKUniqueRangeMergeParallelism.GetAsInt(), 1),
		ScanSortMemoryBudget:  max(p.DataNodeCfg.PKUniqueScanSortMemoryBudget.GetAsInt64(), 64<<20),
		TerminalTaskTTL:       p.DataNodeCfg.PKUniqueTerminalTaskTTL.GetAsDuration(time.Second),
		DiskMargin:            max(p.DataNodeCfg.PKIndexCompactionDiskMargin.GetAsInt64(), 0),
		DefaultScanSortSlot:   max(p.DataCoordCfg.PKUniqueScanSortSlotUsage.GetAsInt64(), 1),
		DefaultPlanSplitSlot:  max(p.DataCoordCfg.PKUniquePlanSplitSlotUsage.GetAsInt64(), 1),
		DefaultRangeMergeSlot: max(p.DataCoordCfg.PKUniqueRangeMergeSlotUsage.GetAsInt64(), 1),
	}
}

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

package compaction

import (
	"path/filepath"
	"time"

	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// Config is what the executor needs from the configuration.
type Config struct {
	// LocalRoot is the directory of the task directories. The executor
	// clears it before the first task, so two data nodes must not share one local
	// storage path.
	LocalRoot string
	// TerminalTaskTTL is how long a finished or failed task waits for a
	// query before the executor deletes it.
	TerminalTaskTTL time.Duration
	// TaskSlot is the fallback per-task slot count when Create does not
	// supply a positive task_slot from the submitting coordinator.
	TaskSlot int64
	// Parallelism is the number of tasks that run at once.
	Parallelism int
	// DiskMargin is kept outside the reservation pool and is also required
	// by each instantaneous free-disk check on top of twice the task's inputs.
	DiskMargin int64
}

// ConfigFromParams reads the configuration from the param table.
func ConfigFromParams() Config {
	p := paramtable.Get()
	cfg := Config{
		// pk_index is reserved against ordinary local import sources. Keep
		// scratch outside cache/, which QueryNode clears at startup, and
		// outside the numeric collection directories used by PK-index GC.
		LocalRoot:       filepath.Join(p.LocalStorageCfg.Path.GetValue(), common.PKIndexPath, "_compaction"),
		TerminalTaskTTL: p.DataNodeCfg.PKIndexCompactionTerminalTaskTTL.GetAsDuration(time.Second),
		TaskSlot:        p.DataCoordCfg.PKIndexCompactionSlotUsage.GetAsInt64(),
		Parallelism:     p.DataNodeCfg.PKIndexCompactionParallelism.GetAsInt(),
		DiskMargin:      p.DataNodeCfg.PKIndexCompactionDiskMargin.GetAsInt64(),
	}
	// DataCoord raises a task slot below 1 to 1 in the same way, so both sides
	// count the same slots for one task.
	cfg.TaskSlot = max(cfg.TaskSlot, 1)
	cfg.Parallelism = max(cfg.Parallelism, 1)
	return cfg
}

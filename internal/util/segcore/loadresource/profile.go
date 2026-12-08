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

package loadresource

/*
#cgo pkg-config: milvus_core
#include "segcore/segment_resource_c.h"
*/
import "C"

// LoadResourceEstimate is an immutable snapshot of native allocation and scratch
// demands. All sizes/budgets are bytes; task and worker counts are unitless.
// It contains no plan pointers and remains valid after plan.Close().
type LoadResourceEstimate struct {
	// Fixed allocations include new resources and private temporary peaks.
	MemoryBase         uint64
	DiskBase           uint64
	ReadBytes          uint64
	ReadTaskBytes      uint64
	OffsetBytes        uint64
	OffsetTaskBytes    uint64
	SyncWriterTasks    uint64
	AsyncWriterTasks   uint64
	Workers            uint64
	Budget             uint64
	ChunkWorkers       uint64
	SyncWorkers        uint64
	AsyncWriterWorkers uint64
	WriterBuffer       uint64
}

// AggregateLoadResources pools only worker-owned scratch; fixed allocations are
// additive. The native calculation performs no I/O and reads no global state.
func AggregateLoadResources(profiles []LoadResourceEstimate) SegmentResourceUsage {
	if len(profiles) == 0 {
		return SegmentResourceUsage{}
	}
	native := make([]C.CLoadResourceProfile, len(profiles))
	for i, p := range profiles {
		native[i] = C.CLoadResourceProfile{
			memory_base:          C.uint64_t(p.MemoryBase),
			disk_base:            C.uint64_t(p.DiskBase),
			read_bytes:           C.uint64_t(p.ReadBytes),
			read_task_bytes:      C.uint64_t(p.ReadTaskBytes),
			offset_bytes:         C.uint64_t(p.OffsetBytes),
			offset_task_bytes:    C.uint64_t(p.OffsetTaskBytes),
			sync_writer_tasks:    C.uint64_t(p.SyncWriterTasks),
			async_writer_tasks:   C.uint64_t(p.AsyncWriterTasks),
			workers:              C.uint64_t(p.Workers),
			budget:               C.uint64_t(p.Budget),
			chunk_workers:        C.uint64_t(p.ChunkWorkers),
			sync_workers:         C.uint64_t(p.SyncWorkers),
			async_writer_workers: C.uint64_t(p.AsyncWriterWorkers),
			writer_buffer:        C.uint64_t(p.WriterBuffer),
		}
	}
	peak := C.AggregateSegmentLoadResources(&native[0], C.uint64_t(len(native)))
	return SegmentResourceUsage{MemoryBytes: uint64(peak.memory_bytes), DiskBytes: uint64(peak.disk_bytes)}
}

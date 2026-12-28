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
	"math"

	"github.com/milvus-io/milvus/internal/datacoord/taskresource"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
)

// GetTaskResource estimates the live SST merge working set without reading
// objects. Inputs come from SST writers, whose file sizes are positive.
// B = min(target file size, input bytes), K = min(input entries, ceil(B *
// largest input entry density)). Memory is twice (256 KiB per reader + B for
// the writer + max(B, 16 MiB) for upload + 8 bytes per output entry), with the
// shared task memory floor. The scheduler forwards its selected price unchanged.
//
// The reader budget is an initial allowance for blocks, indexes and objects.
// The writer budget includes index partitions and encoding buffers. Uploads
// stream remotely but LocalChunkManager reads a whole output file into memory.
// Pebble keeps 4-byte filter hashes and builds a roughly 1.25-byte/key filter;
// 8 bytes/key also allows for the filter in the concurrently uploaded table.
// The factor of two allows temporary buffers, growth and delayed GC. These are
// estimates, not bounds: compression, key-density skew and oversized entries
// can exceed them. None of these allowances has been calibrated to peak RSS.
func (t *Task) GetTaskResource() taskcommon.Resource {
	var inputBytes, entries, density float64
	for _, s := range t.inputs {
		inputBytes += float64(s.GetSize())
		entries += float64(s.GetNumEntries())
		density = max(density, float64(s.GetNumEntries())/float64(s.GetSize()))
	}
	outputBytes := min(float64(t.cfg.TargetFileSize), inputBytes)
	outputEntries := min(entries, math.Ceil(outputBytes*density))
	memory := 2 * (float64(len(t.inputs))*(256<<10) + outputBytes + max(outputBytes, 16<<20) + 8*outputEntries)
	// Large full-manifest compactions have no input cap. Saturate before the
	// float-to-int conversion so a large estimate cannot become negative.
	bytes := int64(math.MaxInt64)
	if memory < float64(math.MaxInt64) {
		bytes = int64(math.Ceil(memory))
	}
	return taskcommon.Resource{CPU: taskresource.DefaultCPU(), Memory: taskresource.ClampMemory(bytes)}
}

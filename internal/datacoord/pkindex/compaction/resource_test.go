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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/proto/pkindexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestTaskResourceWorkingSet(t *testing.T) {
	paramtable.Init()
	p := paramtable.Get()
	for key, value := range map[string]string{
		p.DataCoordCfg.TaskResourceDefaultCPU.Key:    "3",
		p.DataCoordCfg.TaskResourceMinTaskMemory.Key: "64MB",
	} {
		require.NoError(t, p.Save(key, value))
		t.Cleanup(func() { p.Reset(key) })
	}
	inputs := func(n int, size int64) []*pkindexpb.SSTRef {
		result := make([]*pkindexpb.SSTRef, n)
		for i := range result {
			result[i] = &pkindexpb.SSTRef{Size: size, NumEntries: size / 16}
		}
		return result
	}
	for _, tc := range []struct {
		name           string
		inputs         []*pkindexpb.SSTRef
		target, memory int64
	}{
		{"small inputs use floor", inputs(4, 1<<20), 128 << 20, 64 << 20},
		{"64 input readers", inputs(64, 128<<20), 128 << 20, 672 << 20},
		{"same output size with fewer readers", inputs(4, 128<<20), 128 << 20, 642 << 20},
		{"larger inputs do not charge whole files", inputs(4, 1<<30), 128 << 20, 642 << 20},
		{"larger output file", inputs(4, 1<<30), 256 << 20, 1282 << 20},
		{"density uses densest input", []*pkindexpb.SSTRef{
			{Size: 128 << 20, NumEntries: 8 << 20},
			{Size: 128 << 20, NumEntries: 1 << 20},
		}, 128 << 20, 641 << 20},
		{"output entries capped by total", []*pkindexpb.SSTRef{
			{Size: 1 << 20, NumEntries: 1 << 20},
			{Size: 127 << 20, NumEntries: 0},
		}, 128 << 20, 529 << 20},
		{"unbounded full merge saturates", []*pkindexpb.SSTRef{
			{Size: math.MaxInt64, NumEntries: math.MaxInt64},
		}, math.MaxInt64, math.MaxInt64},
	} {
		t.Run(tc.name, func(t *testing.T) {
			task := &Task{plan: plan{inputs: tc.inputs}, cfg: Config{TargetFileSize: tc.target}}
			got := task.GetTaskResource()
			require.EqualValues(t, 3, got.CPU)
			require.Equal(t, tc.memory, got.Memory)
		})
	}
}

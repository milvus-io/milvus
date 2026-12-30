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

package taskcost

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestReadBatchBytes(t *testing.T) {
	paramtable.Init()
	pt := paramtable.Get()
	key := pt.CommonCfg.ReadBatchCount.Key
	defer pt.Reset(key)
	require.NoError(t, pt.Save(key, "4"))
	require.EqualValues(t, 256<<20, NewBudget(1<<30).ReadBatchBytes(1))
	require.EqualValues(t, 64<<20, NewBudget(1<<30).ReadBatchBytes(4))
	require.EqualValues(t, 16<<20, NewBudget(8_000_000).ReadBatchBytes(1))
	require.EqualValues(t, pt.DataCoordCfg.SegmentMaxSize.GetAsInt64()<<18, NewBudget(0).ReadBatchBytes(0))
	for _, k := range []string{pt.CommonCfg.ArrowIOThreadPoolCoefficient.Key, pt.CommonCfg.StorageReaderThreadPoolSize.Key} {
		defer pt.Reset(k)
		require.NoError(t, pt.Save(k, "32"))
		require.EqualValues(t, 256<<20, NewBudget(1<<30).ReadBatchBytes(1))
	}
	require.NoError(t, pt.Save(key, "8"))
	require.EqualValues(t, 32<<20, NewBudget(1<<30).ReadBatchBytes(4))
	require.NoError(t, pt.Save(key, "1"))
	require.EqualValues(t, 1<<30, NewBudget(1<<30).ReadBatchBytes(1))
	for _, value := range []string{"0", "-1", "invalid"} {
		require.NoError(t, pt.Save(key, value))
		require.EqualValues(t, 256<<20, NewBudget(1<<30).ReadBatchBytes(1))
	}
}

func TestReadBatchMinimum(t *testing.T) {
	paramtable.Init()
	pt := paramtable.Get()
	key := pt.DataCoordCfg.TaskResourceMinTaskMemory.Key
	defer pt.Reset(key)
	budget := NewBudget(8 << 20)
	require.NoError(t, pt.Save(key, "128m"))
	require.EqualValues(t, 8<<20, budget.ReadBatchBytes(4))
	require.EqualValues(t, 4<<20, budget.WriteBufferBytes(1))
	require.EqualValues(t, 1, budget.Writers(1, true).ReplayConcurrency(0))
	require.NoError(t, pt.Save(key, "0"))
	require.EqualValues(t, 2<<20, budget.ReadBatchBytes(1))
	require.EqualValues(t, 1, NewBudget(2).ReadBatchBytes(20))
}

func TestWriteBufferBytes(t *testing.T) {
	paramtable.Init()
	require.EqualValues(t, 1<<30, NewBudget(8<<30).WriteBufferBytes(1))
	require.EqualValues(t, 1<<30, NewTaskBudget(16<<30, 0).Writers(2, false).Share)
	require.EqualValues(t, 512<<20, NewTaskBudget(16<<30, 0).WriteBufferBytes(8))
	require.EqualValues(t, 64<<20, NewBudget(1<<30).WriteBufferBytes(8))
	require.EqualValues(t, 16, NewBudget(100).WriteBufferBytes(3))
	require.EqualValues(t, 1, NewBudget(1).WriteBufferBytes(3))
	require.EqualValues(t, paramtable.Get().DataCoordCfg.SegmentMaxSize.GetAsInt64()<<19, NewBudget(0).WriteBufferBytes(0))
	pt := paramtable.Get()
	key := pt.CommonCfg.WriteBufferCoefficient.Key
	defer pt.Reset(key)
	read := NewBudget(1 << 30).ReadBatchBytes(8)
	for _, tc := range []struct {
		value string
		want  int64
	}{
		{"1", 256 << 20},
		{"2", 128 << 20},
		{"4", 64 << 20},
		{"8", 32 << 20},
		{"0", 64 << 20},
		{"-1", 64 << 20},
		{"invalid", 64 << 20},
	} {
		require.NoError(t, pt.Save(key, tc.value))
		require.Equal(t, tc.want, NewBudget(1<<30).WriteBufferBytes(8))
		require.Equal(t, read, NewBudget(1<<30).ReadBatchBytes(8))
	}
}

func TestDictionaryConcurrency(t *testing.T) {
	for _, memory := range []int64{0, 512 << 20, 1 << 30, (2 << 30) - 1} {
		require.Equal(t, 1, DictionaryConcurrency(memory, 5))
	}
	require.Equal(t, 2, DictionaryConcurrency(2<<30, 5))
	require.Equal(t, 3, DictionaryConcurrency(8<<30, 3))
}

func TestFieldReadBatchBytes(t *testing.T) {
	paramtable.Init()
	pt := paramtable.Get()
	require.NoError(t, pt.Save(pt.CommonCfg.ReadBatchCount.Key, "4"))
	defer pt.Reset(pt.CommonCfg.ReadBatchCount.Key)
	logs := []*datapb.FieldBinlog{
		{FieldID: 1, ChildFields: []int64{101, 102}, Binlogs: []*datapb.Binlog{{MemorySize: 800 << 20}}},
		{FieldID: 103, Binlogs: []*datapb.Binlog{{MemorySize: 4000 << 20}}},
	}
	fields := []*schemapb.FieldSchema{{FieldID: 101}, {FieldID: 102}}
	require.EqualValues(t, 200<<20, FieldReadBatchBytes(logs, fields, 1600<<20, 1))
	require.EqualValues(t, 100<<20, FieldReadBatchBytes(logs, fields, 1600<<20, 2))
	require.EqualValues(t, 50<<20, FieldReadBatchBytes(logs, fields, 400<<20, 2))
	require.EqualValues(t, 8<<20, FieldReadBatchBytes(logs, fields, 8<<20, 2))
	require.EqualValues(t, 200<<20, FieldReadBatchBytes(logs, fields[:1], 0, 2))
	require.EqualValues(t, 4800<<20, BinlogBytes(logs))
	logs[0].Binlogs[0].MemorySize = 0
	require.Zero(t, BinlogBytes(logs))
	require.EqualValues(t, 200<<20, FieldReadBatchBytes(logs, fields, 1600<<20, 2))
}

func TestInputBytes(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, DataType: schemapb.DataType_Int64}}}
	require.EqualValues(t, 77, InputBytes(77, 10, schema))
	require.EqualValues(t, 80, InputBytes(0, 10, schema))
	require.Zero(t, InputBytes(0, 0, nil))
	require.EqualValues(t, math.MaxInt64, InputBytes(0, math.MaxInt64, schema))
	logs := []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{MemorySize: math.MaxInt64}, {MemorySize: 1}}}}
	require.EqualValues(t, math.MaxInt64, BinlogBytes(logs))
}

func TestTaskBudgetUsesAdmissionMemory(t *testing.T) {
	paramtable.Init()
	budget := NewTaskBudget(320<<20, 1<<30)
	require.EqualValues(t, 160<<20, budget.BasisBytes())
	require.EqualValues(t, 40<<20, budget.ReadBatchBytes(1))
	require.EqualValues(t, 40<<20, budget.WriteBufferBytes(2))
	require.EqualValues(t, 8<<20, NewTaskBudget(64<<20, 0).ReadBatchBytes(1))
	// An explicitly smaller working set should still avoid overbuffering
	// small inputs, even when their grant includes additional resident data.
	small := NewTaskBudget(320<<20, 8<<20)
	require.EqualValues(t, 16<<20, small.ReadBatchBytes(1))
	require.EqualValues(t, 4<<20, small.WriteBufferBytes(1))
	require.EqualValues(t, 128, NewTaskBudget(0, 128).BasisBytes())
	require.Equal(t, paramtable.Get().DataCoordCfg.SegmentMaxSize.GetAsInt64()<<20, NewTaskBudget(0, 0).BasisBytes())
}

func TestWriterPlan(t *testing.T) {
	paramtable.Init()
	budget := NewBudget(1 << 30)
	require.False(t, budget.Writers(16, false).Stage)
	require.True(t, budget.Writers(17, false).Stage)
	require.True(t, budget.Writers(1, true).Stage)
	plan := budget.Writers(1024, false)
	require.EqualValues(t, 512<<10, plan.Share)
	require.Equal(t, 32, plan.ReplayConcurrency(0))
	require.Equal(t, 8, plan.ReplayConcurrency(128<<20))
	require.Equal(t, 1, plan.ReplayConcurrency(2<<30))
	require.Equal(t, 1, NewBudget(1).Writers(1, false).ReplayConcurrency(0))

	pt := paramtable.Get()
	key := pt.CommonCfg.WriterMemorySizeInMB.Key
	defer pt.Reset(key)
	require.NoError(t, pt.Save(key, "64"))
	plan = budget.Writers(16, false)
	require.True(t, plan.Stage)
	require.EqualValues(t, 32<<20, plan.Share)
	require.Equal(t, 16, plan.ReplayConcurrency(0))
	for _, invalid := range []string{"0", "-1", "9223372036854775807"} {
		require.NoError(t, pt.Save(key, invalid))
		require.False(t, budget.Writers(16, false).Stage)
	}
}

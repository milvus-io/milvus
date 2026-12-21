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

package compactor

import (
	"context"
	"fmt"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/bits-and-blooms/bitset"
	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/datanode/taskcost"
	"github.com/milvus-io/milvus/internal/flushcommon/metacache/pkoracle"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storage/deltacodec"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestL0SharedBudget(t *testing.T) {
	paramtable.Init()
	path := &paramtable.Get().LocalStorageCfg.Path
	old := path.SwapTempValue(t.TempDir())
	defer path.SwapTempValue(old)
	for _, direct := range []bool{false, true} {
		for _, max := range []int64{0, 2, 257, 3000} {
			t.Run(fmt.Sprintf("direct=%v/rowLimit=%d", direct, max), func(t *testing.T) {
				s, o, row := newSparseUpdateOutput(t, 1<<20)
				defer s.spill.Close()
				cost := row.MemorySize() + 12
				s.spill.Share = cost*max + 1
				if direct {
					o.writer = &packed.PackedWriter{}
				}
				defer func() { o.writer = nil; o.close() }()
				var ticks []int64
				var batches []int
				patch := mockey.Mock((*packed.PackedWriter).WriteRecordBatch).To(func(_ *packed.PackedWriter, r arrow.Record) error {
					batches = append(batches, int(r.NumRows()))
					ticks = append(ticks, r.Column(1).(*array.Int64).Int64Values()...)
					keys := r.Column(0).(*array.List).ListValues().(*array.Int64)
					for i, ts := range r.Column(1).(*array.Int64).Int64Values() {
						require.Equal(t, ts, keys.Value(i))
					}
					return nil
				}).Build()
				defer patch.UnPatch()
				tmp := []deltacodec.Row{row}
				const n = 519
				var mem int64
				for i := 1; i <= n; i++ {
					tmp[0] = row
					tmp[0].TimeTick = uint64(i)
					tmp[0].PrimaryKeys = storage.ParseInt64s2IDs(int64(i))
					mem += tmp[0].MemorySize()
					require.NoError(t, o.append(t.Context(), s, tmp))
					tmp[0] = deltacodec.Row{}
					require.LessOrEqual(t, o.pendingBytes+o.buffer.LogicalBytes, s.spill.Share)
					require.Less(t, len(o.pending), 256)
					if max == 3000 && i == 255 {
						require.Empty(t, batches)
						require.Empty(t, o.buffer.Records)
						require.Len(t, o.pending, 255)
					}
				}
				require.NoError(t, o.flushRows(t.Context(), s))
				require.Zero(t, o.pendingBytes)
				require.Empty(t, o.pending)
				if !direct {
					require.NoError(t, o.buffer.Flush(&s.spill, nil))
					require.NoError(t, s.spill.ReplayWriters(t.Context(), 1, func(r *storage.OutputReplay) error {
						return r.ForEach(&o.buffer, func(b storage.OutputBatch) error { return b.WriteUpdates(&packed.PackedWriter{}) })
					}))
				}
				require.Len(t, ticks, n)
				for i, ts := range ticks {
					require.Equal(t, int64(i+1), ts)
				}
				require.EqualValues(t, 1, o.log.TimestampFrom)
				require.EqualValues(t, n, o.log.TimestampTo)
				require.EqualValues(t, n, o.log.UpdateKeys)
				require.EqualValues(t, n, o.log.EntriesNum)
				require.EqualValues(t, mem, o.log.MemorySize)
				if max == 3000 {
					require.Equal(t, []int{256, 256, 7}, batches)
				}
				for _, size := range batches {
					require.LessOrEqual(t, size, 256)
					if max < 256 {
						require.LessOrEqual(t, size, int(max)+1)
					}
				}
			})
		}
	}
}

func TestL0PendingFailure(t *testing.T) {
	for _, mode := range []string{"cancel", "encode", "write"} {
		t.Run(mode, func(t *testing.T) {
			s, o, row := newSparseUpdateOutput(t, 1<<20)
			defer s.spill.Close()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if mode == "encode" {
				row.Operation = deltacodec.Delete
			}
			require.NoError(t, o.append(ctx, s, []deltacodec.Row{row}))
			fail := errors.New("writer failed")
			if mode == "write" {
				o.writer = &packed.PackedWriter{}
				defer mockey.Mock((*packed.PackedWriter).WriteRecordBatch).Return(fail).Build().UnPatch()
			}
			if mode == "cancel" {
				cancel()
			}
			err := o.flushRows(ctx, s)
			require.Error(t, err)
			if mode == "write" {
				require.ErrorIs(t, err, fail)
			}
			if mode == "cancel" {
				require.ErrorIs(t, err, context.Canceled)
			}
			require.Empty(t, o.pending)
			require.Zero(t, o.pendingBytes)
			require.Empty(t, o.buffer.Records)
			o.writer = nil
			o.close()
		})
	}
}

func newSparseUpdateOutput(t testing.TB, share int64) (*l0UpdateSchema, *l0UpdateOutput, deltacodec.Row) {
	l := deltacodec.Layout{
		CollectionID: 1,
		PartitionID:  1,
		VChannel:     "p1_1v0",
		PKType:       schemapb.DataType_Int64,
		Fields:       []deltacodec.Field{{ID: 101, Type: schemapb.DataType_Int64}},
	}
	a := &messagespb.UpdateAssignment{
		FieldId: 101,
		Literal: &schemapb.UpdateLiteral{
			Value: &schemapb.UpdateLiteral_ScalarValue{ScalarValue: &schemapb.ValueField{Data: &schemapb.ValueField_LongData{LongData: 31}}},
		},
	}
	enc, err := deltacodec.NewEncoder(l, nil)
	require.NoError(t, err)
	s := &l0UpdateSchema{encoder: enc, spill: storage.OutputSpill{Share: share}}
	o := &l0UpdateOutput{log: &datapb.Binlog{TimestampFrom: ^uint64(0)}}
	return s, o, deltacodec.Row{
		TimeTick:    1,
		Operation:   deltacodec.Update,
		PrimaryKeys: storage.ParseInt64s2IDs(1),
		Assignments: []*messagespb.UpdateAssignment{a},
	}
}

func TestL0CoalesceSparseUpdateBatches(t *testing.T) {
	s, o, row := newSparseUpdateOutput(t, 1<<20)
	defer s.spill.Close()
	defer o.close()
	for i := 1; i <= 1024; i++ {
		row.TimeTick = uint64(i)
		require.NoError(t, o.append(t.Context(), s, []deltacodec.Row{row}))
	}

	require.Len(t, o.buffer.Records, 4)
	for _, rec := range o.buffer.Records {
		require.Equal(t, 256, rec.Len())
	}
	require.EqualValues(t, 1024, o.log.EntriesNum)
	require.EqualValues(t, 1024, o.log.UpdateKeys)
}

func TestL0SharedProjection(t *testing.T) {
	for _, dropped := range []bool{false, true} {
		task := newL0DispatchTestTask(t)
		if dropped {
			task.plan.Schema.Fields = append(task.plan.Schema.Fields[:1], task.plan.Schema.Fields[2])
			task.plan.Schema.Properties = []*commonpb.KeyValuePair{{Key: "max_field_id", Value: "102"}}
		}
		var sources, targets []*datapb.CompactionSegmentBinlogs
		for _, part := range []int64{common.AllPartitionsID, 12} {
			sources = append(sources, &datapb.CompactionSegmentBinlogs{
				PartitionID: part,
				Deltalogs:   []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogPath: "file", UpdateKeys: 1}}}},
			})
		}
		for i := 1; i <= 1000; i++ {
			targets = append(targets, &datapb.CompactionSegmentBinlogs{PartitionID: int64(i)})
		}
		footers := mockey.Mock(packed.GetPackedFileFieldIDs).To(func(paths []string, _ *indexpb.StorageConfig, _ *indexcgopb.StoragePluginContext) ([][]int64, error) {
			return [][]int64{{0, common.TimeStampField, 101}, {0, common.TimeStampField, 102}}, nil
		}).Build()
		calls := 0
		var orig func(*deltacodec.FieldProjection, []int64) ([]deltacodec.Field, error)
		fields := mockey.Mock((*deltacodec.FieldProjection).ProjectFields).Origin(&orig).To(func(s *deltacodec.FieldProjection, ids []int64) ([]deltacodec.Field, error) {
			calls++
			return orig(s, ids)
		}).Build()
		scan, err := task.planScan(t.Context(), sources, targets, taskcost.NewBudget(1<<20))
		fields.UnPatch()
		footers.UnPatch()
		require.NoError(t, err)
		require.Equal(t, 2, calls)
		require.Len(t, scan.schemas, 1000)
		require.NotNil(t, scan.schemas[12])
		if dropped {
			require.Nil(t, scan.schemas[1])
			require.Nil(t, scan.schemas[1000])
		} else {
			require.NotNil(t, scan.schemas[1])
			require.Same(t, scan.schemas[1], scan.schemas[1000])
			require.NotSame(t, scan.schemas[1], scan.schemas[12])
		}
	}
}

func TestL0PrivateFooterSelection(t *testing.T) {
	paramtable.Init()
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
			{FieldID: 101, DataType: schemapb.DataType_Int64},
		},
	}
	task := NewLevelZeroCompactionTask(t.Context(), nil, nil, &datapb.CompactionPlan{Schema: schema}, compaction.GenParams())
	var read []string
	defer mockey.Mock(packed.GetPackedFileFieldIDs).To(func(paths []string, _ *indexpb.StorageConfig, _ *indexcgopb.StoragePluginContext) ([][]int64, error) {
		ids := make([][]int64, len(paths))
		for i, p := range paths {
			read = append(read, p)
			ids[i] = []int64{0, 1, 101}
		}
		return ids, nil
	}).Build().UnPatch()
	src := func(id int64, file string) *datapb.CompactionSegmentBinlogs {
		return &datapb.CompactionSegmentBinlogs{
			PartitionID: id,
			Deltalogs:   []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogPath: file, UpdateKeys: 1}}}},
		}
	}
	targets := []*datapb.CompactionSegmentBinlogs{{PartitionID: 2}, {PartitionID: 3}}
	first := src(1, "irrelevant")
	mixed := src(1, "other")
	mixed.Deltalogs[0].Binlogs = append(mixed.Deltalogs[0].Binlogs, &datapb.Binlog{LogPath: "delete"})
	scan, err := task.planScan(t.Context(), []*datapb.CompactionSegmentBinlogs{first, mixed}, targets, taskcost.NewBudget(1024))
	require.NoError(t, err)
	require.Empty(t, read)
	require.Empty(t, scan.updates)
	require.True(t, scan.hasDeletes(1))
	scan, err = task.planScan(t.Context(), []*datapb.CompactionSegmentBinlogs{src(2, "private"), first, src(-1, "global"), src(3, "third")}, targets, taskcost.NewBudget(1024))
	require.NoError(t, err)
	require.Equal(t, []string{"private", "global", "third"}, read)
	require.Len(t, scan.updates, 3)
	require.Same(t, scan.schemas[2], scan.schemas[3])
	first.Deltalogs[0].Binlogs[0].UpdateKeys = -1
	_, err = task.planScan(t.Context(), []*datapb.CompactionSegmentBinlogs{first}, targets, taskcost.NewBudget(1024))
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
}

func TestL0DirectJoin(t *testing.T) {
	paramtable.Init()

	ctx := t.Context()
	dir := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
			{FieldID: 101, DataType: schemapb.DataType_Int64},
		},
	}
	l := deltacodec.Layout{
		CollectionID: 1,
		PartitionID:  1,
		VChannel:     "p1_1v0",
		PKType:       schemapb.DataType_Int64,
		Fields:       []deltacodec.Field{{ID: 101, Type: schemapb.DataType_Int64}},
	}
	a := &messagespb.UpdateAssignment{
		FieldId: 101,
		Literal: &schemapb.UpdateLiteral{
			Value: &schemapb.UpdateLiteral_ScalarValue{ScalarValue: &schemapb.ValueField{Data: &schemapb.ValueField_LongData{LongData: 31}}},
		},
	}
	rows := make([]deltacodec.Row, 520)
	for i := range rows {
		rows[i] = deltacodec.Row{
			TimeTick:    uint64(i + 5),
			Operation:   deltacodec.Update,
			PrimaryKeys: storage.ParseInt64s2IDs(1, 2),
			Assignments: []*messagespb.UpdateAssignment{a},
		}
	}
	path := filepath.Join(dir, "input")
	_, err := storage.WriteMutationDeltaBinlog(ctx, path, storage.MutationDelta{Layout: l, Rows: rows}, cfg, nil)
	require.NoError(t, err)
	update := &datapb.Binlog{LogPath: path, EntriesNum: 520, UpdateKeys: 1040, TimestampFrom: 5, TimestampTo: 524}
	sources := []*datapb.CompactionSegmentBinlogs{
		{
			CollectionID: 1,
			SegmentID:    11,
			PartitionID:  1,
			Level:        datapb.SegmentLevel_L0,
			Deltalogs:    []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{update, {LogPath: "priv", EntriesNum: 1}}}},
		},
		{
			CollectionID: 1,
			SegmentID:    12,
			PartitionID:  -1,
			Level:        datapb.SegmentLevel_L0,
			Deltalogs:    []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogPath: "all", EntriesNum: 1}}}},
		},
	}
	targets := []*datapb.CompactionSegmentBinlogs{
		{CollectionID: 1, PartitionID: 1, SegmentID: 101, Level: datapb.SegmentLevel_L1},
		{CollectionID: 1, PartitionID: 1, SegmentID: 102, Level: datapb.SegmentLevel_L1},
	}
	dd := storage.NewDeleteData([]storage.PrimaryKey{storage.NewInt64PrimaryKey(1)}, []uint64{700})
	blob, err := storage.NewDeleteCodec().Serialize(1, 1, 11, dd)
	require.NoError(t, err)
	bf := pkoracle.NewBloomFilterSetWithBatchSize(100)
	require.NoError(t, bf.UpdatePKRange(&storage.Int64FieldData{Data: []int64{1}}))
	defer mockey.Mock((*LevelZeroCompactionTask).loadBF).To(func(_ *LevelZeroCompactionTask, _ context.Context, _ []*datapb.CompactionSegmentBinlogs) (map[int64]*pkoracle.BloomFilterSet, error) {
		return map[int64]*pkoracle.BloomFilterSet{101: bf, 102: bf}, nil
	}).Build().UnPatch()

	params := compaction.GenParams()
	params.StorageConfig = cfg
	params.BloomFilterApplyBatchSize = 7
	run := func(base int64) ([]*datapb.CompactionSegment, *l0LocalIO, error) {
		p := &l0LocalIO{l0DispatchIO: &l0DispatchIO{delta: blob.GetValue()}}
		plan := &datapb.CompactionPlan{
			Channel:            l.VChannel,
			Schema:             schema,
			SegmentBinlogs:     append(sources, targets...),
			PreAllocatedLogIDs: &datapb.IDRange{Begin: base, End: base + 4},
		}
		task := NewLevelZeroCompactionTask(ctx, p, p, plan, params)
		results, err := task.process(ctx, 1<<30, targets, sources)
		return results, p, err
	}
	results, _, err := run(1000)
	require.NoError(t, err)
	require.Len(t, results, 2)
	for _, seg := range results {
		files := seg.GetDeltalogs()[0].GetBinlogs()
		require.Len(t, files, 2)
		require.Positive(t, files[1].GetLogSize())
		require.EqualValues(t, 520, files[1].GetUpdateKeys())
	}
	fail := errors.New("test failure on first close")
	var joined, started atomic.Int32
	both := make(chan struct{})
	defer mockey.Mock((*l0UpdateOutput).finish).To(func(out *l0UpdateOutput) error {
		if started.Add(1) == 2 {
			close(both)
		}
		select {
		case <-both:
		case <-time.After(2 * time.Second):
			return errors.New("serial closes")
		}
		_, err := out.writer.CloseAndTell(1)
		out.writer = nil
		if err != nil {
			return err
		}
		if out.log.GetLogID() == 1006 {
			joined.Add(1)
			return fail
		}
		time.Sleep(25 * time.Millisecond)
		joined.Add(1)
		return nil
	}).Build().UnPatch()
	ret, io, err := run(1004)
	require.ErrorIs(t, err, fail)
	require.Nil(t, ret)
	require.EqualValues(t, 2, joined.Load())
	require.Len(t, io.removed, 4)
	for _, f := range io.removed {
		require.NoFileExists(t, f)
	}
	for _, seg := range results {
		for _, file := range seg.GetDeltalogs()[0].GetBinlogs() {
			require.FileExists(t, file.GetLogPath())
		}
	}
}

func TestL0Spill(t *testing.T) {
	paramtable.Init()
	path := &paramtable.Get().LocalStorageCfg.Path
	old := path.SwapTempValue(t.TempDir())
	defer path.SwapTempValue(old)
	l := deltacodec.Layout{
		CollectionID: 1,
		PartitionID:  1,
		VChannel:     "p1_1v0",
		PKType:       schemapb.DataType_Int64,
		Fields:       []deltacodec.Field{{ID: 101, Type: schemapb.DataType_Int64}},
	}
	a := &messagespb.UpdateAssignment{
		FieldId: 101,
		Literal: &schemapb.UpdateLiteral{
			Value: &schemapb.UpdateLiteral_ScalarValue{ScalarValue: &schemapb.ValueField{Data: &schemapb.ValueField_LongData{LongData: 31}}},
		},
	}
	for _, encrypted := range []bool{false, true} {
		enc, err := deltacodec.NewEncoder(l, nil)
		require.NoError(t, err)
		schema := &l0UpdateSchema{encoder: enc, spill: storage.OutputSpill{Share: 1 << 20, Encrypted: encrypted}}
		defer schema.spill.Close()
		o := &l0UpdateOutput{log: &datapb.Binlog{TimestampFrom: ^uint64(0)}}
		defer o.close()
		for i := 1; i <= 5; i++ {
			row := deltacodec.Row{
				TimeTick:    uint64(i),
				Operation:   deltacodec.Update,
				PrimaryKeys: storage.ParseInt64s2IDs(int64(i)),
				Assignments: []*messagespb.UpdateAssignment{a},
			}
			require.NoError(t, o.append(t.Context(), schema, []deltacodec.Row{row}))
			require.Len(t, o.pending, i)
			require.Empty(t, o.buffer.Records)
		}
		require.NoError(t, o.flushRows(t.Context(), schema))
		require.Len(t, o.buffer.Records, 1)
		require.NoError(t, o.buffer.Flush(&schema.spill, nil))
		var sizes []int
		var ticks []int64
		patch := mockey.Mock((*packed.PackedWriter).WriteRecordBatch).To(func(_ *packed.PackedWriter, rec arrow.Record) error {
			ticks = append(ticks, rec.Column(1).(*array.Int64).Int64Values()...)
			return nil
		}).Build()
		err = schema.spill.ReplayWriters(t.Context(), 1, func(r *storage.OutputReplay) error {
			return r.ForEach(&o.buffer, func(b storage.OutputBatch) error {
				sizes = append(sizes, len(b.Records))
				return b.WriteUpdates(&packed.PackedWriter{})
			})
		})
		patch.UnPatch()
		require.NoError(t, err)
		require.Equal(t, []int{1}, sizes)
		require.Equal(t, []int64{1, 2, 3, 4, 5}, ticks)
		require.EqualValues(t, 5, o.log.UpdateKeys)
	}
}

func TestL0UpdateKeys(t *testing.T) {
	d := storage.MutationDelta{
		Rows: []deltacodec.Row{{PrimaryKeys: storage.ParseInt64s2IDs(1, 2, 3, 4)}, {PrimaryKeys: storage.ParseInt64s2IDs(5, 6)}},
	}
	b := prepareL0Updates(d)
	for mask := 0; mask < 64; mask++ {
		matches := make([]bool, 6)
		var expected []int64
		for j := range matches {
			if mask&(1<<j) != 0 {
				matches[j] = true
				expected = append(expected, int64(j+1))
			}
		}
		for cut := 1; cut < 6; cut++ {
			rows := b.selectRows(42, []l0BatchHits{
				{Segment2Hits: map[int64]bitset.BitSet{42: packL0Hits(bitset.BitSet{}, matches[:cut])}},
				{StartIdx: cut, Segment2Hits: map[int64]bitset.BitSet{42: packL0Hits(bitset.BitSet{}, matches[cut:])}},
			}, nil)
			var got []int64
			for _, r := range rows {
				got = append(got, r.PrimaryKeys.GetIntId().GetData()...)
			}
			require.Equal(t, expected, got)
		}
	}
}

func TestL0TailAndRollback(t *testing.T) {
	paramtable.Init()

	ctx := t.Context()
	dir := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
			{FieldID: 101, DataType: schemapb.DataType_Int64},
		},
	}
	l := deltacodec.Layout{
		CollectionID: 1,
		PartitionID:  1,
		VChannel:     "p1_1v0",
		PKType:       schemapb.DataType_Int64,
		Fields:       []deltacodec.Field{{ID: 101, Type: schemapb.DataType_Int64}},
	}
	a := &messagespb.UpdateAssignment{
		FieldId: 101,
		Literal: &schemapb.UpdateLiteral{
			Value: &schemapb.UpdateLiteral_ScalarValue{ScalarValue: &schemapb.ValueField{Data: &schemapb.ValueField_LongData{LongData: 31}}},
		},
	}
	rows := make([]deltacodec.Row, 520)
	for i := range rows {
		rows[i] = deltacodec.Row{
			TimeTick:    uint64(i + 5),
			Operation:   deltacodec.Update,
			PrimaryKeys: storage.ParseInt64s2IDs(1, 2),
			Assignments: []*messagespb.UpdateAssignment{a},
		}
	}
	path := filepath.Join(dir, "input")
	_, err := storage.WriteMutationDeltaBinlog(ctx, path, storage.MutationDelta{Layout: l, Rows: rows}, cfg, nil)
	require.NoError(t, err)
	update := &datapb.Binlog{LogPath: path, EntriesNum: 520, UpdateKeys: 1040, TimestampFrom: 5, TimestampTo: 524}
	sources := []*datapb.CompactionSegmentBinlogs{
		{
			CollectionID: 1,
			SegmentID:    11,
			PartitionID:  1,
			Level:        datapb.SegmentLevel_L0,
			Deltalogs:    []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{update, {LogPath: "priv", EntriesNum: 1}}}},
		},
		{
			CollectionID: 1,
			SegmentID:    12,
			PartitionID:  -1,
			Level:        datapb.SegmentLevel_L0,
			Deltalogs:    []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogPath: "all", EntriesNum: 1}}}},
		},
	}
	targets := []*datapb.CompactionSegmentBinlogs{
		{CollectionID: 1, PartitionID: 1, SegmentID: 101, Level: datapb.SegmentLevel_L1},
		{CollectionID: 1, PartitionID: 1, SegmentID: 102, Level: datapb.SegmentLevel_L1},
	}
	dd := storage.NewDeleteData([]storage.PrimaryKey{storage.NewInt64PrimaryKey(1)}, []uint64{700})
	blob, err := storage.NewDeleteCodec().Serialize(1, 1, 11, dd)
	require.NoError(t, err)
	bf := pkoracle.NewBloomFilterSetWithBatchSize(100)
	require.NoError(t, bf.UpdatePKRange(&storage.Int64FieldData{Data: []int64{1}}))
	defer mockey.Mock((*LevelZeroCompactionTask).loadBF).To(func(_ *LevelZeroCompactionTask, _ context.Context, _ []*datapb.CompactionSegmentBinlogs) (map[int64]*pkoracle.BloomFilterSet, error) {
		return map[int64]*pkoracle.BloomFilterSet{101: bf, 102: bf}, nil
	}).Build().UnPatch()

	params := compaction.GenParams()
	params.StorageConfig = cfg
	params.BloomFilterApplyBatchSize = 7
	run := func(base int64) ([]*datapb.CompactionSegment, *l0LocalIO, error) {
		p := &l0LocalIO{l0DispatchIO: &l0DispatchIO{delta: blob.GetValue()}}
		plan := &datapb.CompactionPlan{
			Channel:            l.VChannel,
			Schema:             schema,
			SegmentBinlogs:     append(sources, targets...),
			PreAllocatedLogIDs: &datapb.IDRange{Begin: base, End: base + 4},
		}
		task := NewLevelZeroCompactionTask(ctx, p, p, plan, params)
		results, err := task.process(ctx, 4<<20, targets, sources)
		return results, p, err
	}
	results, _, err := run(1000)
	require.NoError(t, err)
	require.Len(t, results, 2)
	for _, seg := range results {
		files := seg.GetDeltalogs()[0].GetBinlogs()
		require.Len(t, files, 2)
		require.Positive(t, files[1].GetLogSize())
		require.EqualValues(t, 520, files[1].GetUpdateKeys())
	}

	for _, seg := range results {
		log := seg.GetDeltalogs()[0].GetBinlogs()[1]
		n := 0
		require.NoError(t, storage.ReadMutationDelta(ctx, log, l, schema, cfg, nil, func(batch storage.MutationDelta) error {
			for _, row := range batch.Rows {
				require.Equal(t, uint64(n+5), row.TimeTick)
				require.Equal(t, []int64{1}, row.PrimaryKeys.GetIntId().Data)
				n++
			}
			return nil
		}))
		require.Equal(t, 520, n)
	}
	fail := errors.New("injected failure flushing staged UPDATE tail")
	patch := mockey.Mock((*storage.OutputBuffer).Flush).When(func(b *storage.OutputBuffer, _ *storage.OutputSpill, _ func(storage.OutputBatch) error) bool {
		return b.Rows > 10
	}).Return(fail).Build()
	ret, p, err := run(1004)
	patch.UnPatch()
	require.ErrorIs(t, err, fail)
	require.Nil(t, ret)
	require.Len(t, p.removed, 2)
	for _, path := range p.removed {
		require.NoFileExists(t, path)
	}
	for _, seg := range results {
		for _, log := range seg.GetDeltalogs()[0].GetBinlogs() {
			require.FileExists(t, log.GetLogPath())
		}
	}
}

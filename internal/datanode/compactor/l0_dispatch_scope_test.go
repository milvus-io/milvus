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
	"testing"

	"github.com/bits-and-blooms/bitset"
	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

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
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestL0NegativeUpdateKeys(t *testing.T) {
	paramtable.Init()
	plan := &datapb.CompactionPlan{
		Schema:             &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{IsPrimaryKey: true, DataType: schemapb.DataType_Int64, FieldID: 100}}},
		PreAllocatedLogIDs: &datapb.IDRange{Begin: 100, End: 110},
	}
	task := NewLevelZeroCompactionTask(t.Context(), nil, nil, plan, compaction.GenParams())
	footerCalls, bfCalls := 0, 0
	defer mockey.Mock(packed.GetPackedFileFieldIDs).To(func(_ []string, _ *indexpb.StorageConfig, _ *indexcgopb.StoragePluginContext) ([][]int64, error) {
		footerCalls++
		return nil, context.Canceled
	}).Build().UnPatch()
	defer mockey.Mock((*LevelZeroCompactionTask).loadBF).To(func(_ *LevelZeroCompactionTask, _ context.Context, _ []*datapb.CompactionSegmentBinlogs) (map[int64]*pkoracle.BloomFilterSet, error) {
		bfCalls++
		return nil, context.Canceled
	}).Build().UnPatch()
	source := func(files ...*datapb.Binlog) *datapb.CompactionSegmentBinlogs {
		return &datapb.CompactionSegmentBinlogs{
			CollectionID: 1,
			SegmentID:    11,
			PartitionID:  7,
			Level:        datapb.SegmentLevel_L0,
			Deltalogs:    []*datapb.FieldBinlog{{Binlogs: files}},
		}
	}
	bad := &datapb.Binlog{LogID: 123, UpdateKeys: -1}
	del := &datapb.Binlog{LogID: 124}
	update := &datapb.Binlog{LogID: 125, UpdateKeys: 1}
	for _, tc := range []struct {
		name  string
		files []*datapb.Binlog
	}{
		{"negative-only", []*datapb.Binlog{bad}},
		{"mixed-update-first", []*datapb.Binlog{update, bad}},
		{"mixed-negative-first", []*datapb.Binlog{bad, update}},
		{"delete-and-negative", []*datapb.Binlog{del, bad}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			footerCalls, bfCalls = 0, 0
			targets := []*datapb.CompactionSegmentBinlogs{{SegmentID: 21, PartitionID: 7}}
			result, err := task.process(t.Context(), 1024, targets, []*datapb.CompactionSegmentBinlogs{source(tc.files...)})
			require.Nil(t, result)
			require.ErrorIs(t, err, merr.ErrDataIntegrity)
			require.ErrorContains(t, err, "123")
			require.ErrorContains(t, err, "-1")
			require.Zero(t, footerCalls)
			require.Zero(t, bfCalls)
		})
	}
	scan, err := task.planScan(t.Context(), []*datapb.CompactionSegmentBinlogs{source(del)}, nil, taskcost.NewBudget(1024))
	require.NoError(t, err)
	require.True(t, scan.hasDeletes(7))
	require.Empty(t, scan.updates)
}

func newL0DispatchTestTask(t *testing.T) *LevelZeroCompactionTask {
	paramtable.Init()
	plan := &datapb.CompactionPlan{
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
				{FieldID: 101, DataType: schemapb.DataType_Int64},
				{FieldID: 102, DataType: schemapb.DataType_Int64},
			},
		},
		PreAllocatedLogIDs: &datapb.IDRange{Begin: 1, End: 50},
	}
	return NewLevelZeroCompactionTask(t.Context(), nil, nil, plan, compaction.GenParams())
}

func TestL0ScopedBloomFilterHits(t *testing.T) {
	task := newL0DispatchTestTask(t)
	targets := []*datapb.CompactionSegmentBinlogs{{SegmentID: 10, PartitionID: 1}, {SegmentID: 20, PartitionID: 2}}
	all := map[int64]*pkoracle.BloomFilterSet{10: nil, 20: nil}
	var reuse []int
	defer mockey.Mock((*LevelZeroCompactionTask).applyBFInParallel).To(func(_ *LevelZeroCompactionTask, _ context.Context, keys []storage.PrimaryKey, bfs map[int64]*pkoracle.BloomFilterSet, h []l0BatchHits) ([]l0BatchHits, error) {
		reuse = append(reuse, cap(h))
		if cap(h) == 0 {
			h = make([]l0BatchHits, 4)
		}
		return h[:len(keys)], nil
	}).Build().UnPatch()
	key := storage.NewInt64PrimaryKey(10)
	d := func(_ schemapb.DataType, visit func(*storage.DeleteBatch) error) error {
		for _, n := range []int{4, 1} {
			if err := visit(&storage.DeleteBatch{Pks: []storage.PrimaryKey{key, key, key, key}[:n]}); err != nil {
				return err
			}
		}
		return nil
	}
	scan := l0Scan{deletes: map[int64]deleteScan{1: d, 2: d, common.AllPartitionsID: d}}
	_, err := task.splitAndWrite(t.Context(), scan, all, taskcost.NewBudget(1<<20), targets)
	require.NoError(t, err)
	t.Run("DELETE", func(t *testing.T) { require.Equal(t, []int{0, 4, 0, 4, 0, 4}, reuse) })
	reuse = nil
	defer mockey.Mock(storage.VisitMutationDelta).To(func(_ context.Context, _ *datapb.Binlog, _ deltacodec.Layout, _ *deltacodec.FieldProjection, _ *indexpb.StorageConfig, _ *indexcgopb.StoragePluginContext, _ int64, visit func(storage.MutationDelta) error) error {
		for _, n := range []int{4, 1} {
			if err := visit(storage.MutationDelta{Rows: []deltacodec.Row{{PrimaryKeys: storage.ParsePrimaryKeys2IDs([]storage.PrimaryKey{key, key, key, key}[:n])}}}); err != nil {
				return err
			}
		}
		return nil
	}).Build().UnPatch()
	scan.deletes = nil
	for _, part := range []int64{1, 1, common.AllPartitionsID, 2, 1} {
		scan.updates = append(scan.updates, l0UpdateFile{file: &datapb.Binlog{}, scope: deltacodec.Layout{PartitionID: part}})
	}
	_, err = task.splitAndWrite(t.Context(), scan, all, taskcost.NewBudget(1<<20), targets)
	require.NoError(t, err)
	t.Run("UPDATE", func(t *testing.T) { require.Equal(t, []int{0, 4, 4, 4, 0, 4, 0, 4, 0, 4}, reuse) })
}

func TestL0WriterBudget(t *testing.T) {
	paramtable.Init()
	var targets []*datapb.CompactionSegmentBinlogs
	for i := range 10 {
		targets = append(targets, &datapb.CompactionSegmentBinlogs{PartitionID: int64(1 + i%2), SegmentID: int64(i + 1)})
	}
	d := func(_ schemapb.DataType, _ func(*storage.DeleteBatch) error) error { return nil }
	scan := l0Scan{deletes: map[int64]deleteScan{common.AllPartitionsID: d}}
	require.Equal(t, 10, scan.writerCount(targets))
	scan.schemas = map[int64]*l0UpdateSchema{1: {}, 2: {}}
	require.Equal(t, 10, scan.writerCount(targets))
	plan := taskcost.NewBudget(640<<20).Writers(scan.writerCount(targets), false)
	require.False(t, plan.Stage)
	require.EqualValues(t, 32<<20, plan.Share)
	scan.deletes = map[int64]deleteScan{1: d}
	require.Equal(t, 10, scan.writerCount(targets))
	delete(scan.schemas, 1)
	require.Equal(t, 5, scan.writerCount(targets))
	scan.deletes = nil
	require.Equal(t, 5, scan.writerCount(targets))
	require.Zero(t, scan.writerCount(nil))
}

func TestL0UpdateFooterBatches(t *testing.T) {
	task := newL0DispatchTestTask(t)
	for _, mode := range []string{"success", "cancel-first", "cancel-last", "invalid", "storage-error", "precanceled"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var sources []*datapb.CompactionSegmentBinlogs
			for i := range 35 {
				f := &datapb.Binlog{LogID: int64(1000 + i), LogPath: fmt.Sprint(i), UpdateKeys: 1}
				sources = append(sources, &datapb.CompactionSegmentBinlogs{PartitionID: int64(i%2 + 1), Deltalogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{f}}}})
			}
			var sizes []int
			pos := 0
			failure := merr.WrapErrServiceUnavailable("transient")
			defer mockey.Mock(packed.GetPackedFileFieldIDs).To(func(paths []string, _ *indexpb.StorageConfig, _ *indexcgopb.StoragePluginContext) ([][]int64, error) {
				sizes = append(sizes, len(paths))
				ids := make([][]int64, len(paths))
				for i, p := range paths {
					require.Equal(t, fmt.Sprint(pos), p)
					ids[i] = []int64{0, common.TimeStampField, 101 + int64(pos%2)}
					if pos == 18 && mode == "invalid" {
						ids[i] = nil
					}
					pos++
				}
				if mode == "cancel-first" || mode == "cancel-last" && pos == 35 {
					cancel()
				}
				if mode == "storage-error" && len(sizes) == 2 {
					return nil, failure
				}
				return ids, nil
			}).Build().UnPatch()
			if mode == "precanceled" {
				cancel()
			}
			scan, err := task.planScan(ctx, sources, []*datapb.CompactionSegmentBinlogs{{PartitionID: 1}, {PartitionID: 2}}, taskcost.NewBudget(1<<20))
			switch mode {
			case "success":
				require.NoError(t, err)
				require.Equal(t, []int{16, 16, 3}, sizes)
				require.NotNil(t, scan.schemas[1])
				require.NotNil(t, scan.schemas[2])
				require.NotSame(t, scan.schemas[1], scan.schemas[2])
				for i, f := range scan.updates {
					require.Equal(t, fmt.Sprint(i), f.file.LogPath)
					require.Equal(t, schemapb.DataType_Int64, f.scope.PKType)
				}
			case "precanceled":
				require.ErrorIs(t, err, context.Canceled)
				require.Empty(t, sizes)
			case "cancel-first":
				require.ErrorIs(t, err, context.Canceled)
				require.Equal(t, []int{16}, sizes)
			case "cancel-last":
				require.ErrorIs(t, err, context.Canceled)
				require.Equal(t, []int{16, 16, 3}, sizes)
			case "invalid":
				require.ErrorIs(t, err, merr.ErrDataIntegrity)
				require.ErrorContains(t, err, "1018")
				require.Len(t, sizes, 2)
			case "storage-error":
				require.ErrorIs(t, err, failure)
				require.Len(t, sizes, 2)
			}
		})
	}
}

func TestL0TargetIndexes(t *testing.T) {
	targets := make([]*datapb.CompactionSegmentBinlogs, 0, 1000)
	bfs := make(map[int64]*pkoracle.BloomFilterSet)
	for i := 0; i < 1000; i++ {
		id := int64(2700 - i)
		targets = append(targets, &datapb.CompactionSegmentBinlogs{SegmentID: id, PartitionID: int64(i%100 + 1)})
		bfs[id] = pkoracle.NewBloomFilterSetWithBatchSize(1)
	}
	scan := l0Scan{updates: []l0UpdateFile{{}}}
	scopes := scan.scopeFilters(targets, bfs)
	require.Len(t, scopes, 101)
	for part, scope := range scopes {
		if part == common.AllPartitionsID {
			require.Len(t, scope.indexes, 1000)
		} else {
			require.Len(t, scope.indexes, 10)
		}
		require.Len(t, scope.filters, len(scope.indexes))
		last := -1
		for _, index := range scope.indexes {
			require.Greater(t, index, last)
			last = index
			target := targets[index]
			if part != common.AllPartitionsID {
				require.Equal(t, part, target.PartitionID)
			}
			require.Same(t, bfs[target.SegmentID], scope.filters[target.SegmentID])
		}
	}
	require.Empty(t, scopes[101].indexes)
	require.Empty(t, scopes[101].filters)
	one := scan.scopeFilters(targets[:1], map[int64]*pkoracle.BloomFilterSet{2700: bfs[2700]})
	require.Equal(t, []int{0}, one[1].indexes)
	require.Same(t, &one[common.AllPartitionsID].indexes[0], &one[1].indexes[0])
}

func TestL0ManifestSource(t *testing.T) {
	task := newL0DispatchTestTask(t)
	for _, mixed := range []bool{false, true} {
		source := &datapb.CompactionSegmentBinlogs{
			SegmentID:   5,
			PartitionID: 1,
			Manifest:    "manifest",
			Deltalogs:   []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{UpdateKeys: 1, LogID: 19}}}},
		}
		if mixed {
			source.Deltalogs[0].Binlogs = append(source.Deltalogs[0].Binlogs, &datapb.Binlog{LogID: 20})
		}
		scan, err := task.planScan(t.Context(), []*datapb.CompactionSegmentBinlogs{source}, nil, taskcost.NewBudget(1<<20))
		require.ErrorIs(t, err, merr.ErrDataIntegrity)
		source.Deltalogs[0].Binlogs = source.Deltalogs[0].Binlogs[1:]
		scan, err = task.planScan(t.Context(), []*datapb.CompactionSegmentBinlogs{source}, nil, taskcost.NewBudget(1<<20))
		require.NoError(t, err)
		require.True(t, scan.hasDeletes(1))
	}
}

func TestL0EmptyScope(t *testing.T) {
	task := newL0DispatchTestTask(t)
	calls := 0
	scan := l0Scan{
		deletes: map[int64]deleteScan{
			1: func(_ schemapb.DataType, _ func(*storage.DeleteBatch) error) error { return merr.ErrServiceUnavailable },
			2: func(_ schemapb.DataType, _ func(*storage.DeleteBatch) error) error { calls++; return nil },
		},
	}
	targets := []*datapb.CompactionSegmentBinlogs{{SegmentID: 3, PartitionID: 2}, {SegmentID: 4, PartitionID: 2}}
	filters := map[int64]*pkoracle.BloomFilterSet{3: pkoracle.NewBloomFilterSet(), 4: pkoracle.NewBloomFilterSet()}
	results, err := task.splitAndWrite(t.Context(), scan, filters, taskcost.NewBudget(1024), targets)
	require.NoError(t, err)
	require.Equal(t, 1, calls)
	require.Len(t, results, 2)
	for i, result := range results {
		require.Equal(t, targets[i].SegmentID, result.SegmentID)
		require.Empty(t, result.Deltalogs)
		require.Nil(t, result.Stats)
	}
}

func TestL0MultiRowKeys(t *testing.T) {
	for _, v := range []bool{false, true} {
		ids := []*schemapb.IDs{storage.ParseInt64s2IDs(-3, 0), storage.ParseInt64s2IDs(20)}
		if v {
			ids = []*schemapb.IDs{
				storage.ParsePrimaryKeys2IDs([]storage.PrimaryKey{storage.NewVarCharPrimaryKey("a"), storage.NewVarCharPrimaryKey("b")}),
				storage.ParsePrimaryKeys2IDs([]storage.PrimaryKey{storage.NewVarCharPrimaryKey("c")}),
			}
		}
		b := prepareL0Updates(storage.MutationDelta{Rows: []deltacodec.Row{{PrimaryKeys: ids[0]}, {PrimaryKeys: ids[1]}}})
		require.Equal(t, []int{0, 2, 3}, b.offsets)
		rows := b.selectRows(1, []l0BatchHits{
			{Segment2Hits: map[int64]bitset.BitSet{1: *bitset.New(1)}},
			{StartIdx: 1, Segment2Hits: map[int64]bitset.BitSet{1: *bitset.New(2).Set(0).Set(1)}},
		}, nil)
		require.Len(t, rows, 2)
		if v {
			require.Equal(t, []string{"b"}, rows[0].PrimaryKeys.GetStrId().Data)
			require.Equal(t, []string{"c"}, rows[1].PrimaryKeys.GetStrId().Data)
		} else {
			require.Equal(t, []int64{0}, rows[0].PrimaryKeys.GetIntId().Data)
			require.Equal(t, []int64{20}, rows[1].PrimaryKeys.GetIntId().Data)
		}
	}
}

func TestL0ReuseComplete(t *testing.T) {
	for _, s := range []bool{false, true} {
		ids := storage.ParseInt64s2IDs(-2, 5, 9)
		single := storage.ParseInt64s2IDs(11)
		if s {
			ids = &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: []string{"aaa", "bbb", "ccc"}}}}
			single = &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: []string{"ddd"}}}}
		}
		b := prepareL0Updates(storage.MutationDelta{Rows: []deltacodec.Row{{PrimaryKeys: ids}, {PrimaryKeys: single}}})
		hits := []l0BatchHits{
			{Segment2Hits: map[int64]bitset.BitSet{1: *bitset.New(2).Set(0).Set(1), 2: *bitset.New(2).Set(0), 3: *bitset.New(2)}},
			{StartIdx: 2, Segment2Hits: map[int64]bitset.BitSet{1: *bitset.New(2).Set(0).Set(1), 2: *bitset.New(2).Set(0), 3: *bitset.New(2)}},
		}
		rows := b.selectRows(1, hits, nil)
		require.Len(t, rows, 2)
		require.Same(t, ids, rows[0].PrimaryKeys)
		require.Same(t, single, rows[1].PrimaryKeys)
		rows = b.selectRows(2, hits, rows)
		require.Len(t, rows, 1)
		require.NotSame(t, ids, rows[0].PrimaryKeys)
		if s {
			require.Equal(t, []string{"aaa", "ccc"}, rows[0].PrimaryKeys.GetStrId().Data)
		} else {
			require.Equal(t, []int64{-2, 9}, rows[0].PrimaryKeys.GetIntId().Data)
		}
		require.Empty(t, b.selectRows(3, hits, rows))
		require.Same(t, ids, b.selectRows(1, hits, rows)[0].PrimaryKeys)
	}
}

func TestL0AllGlobalFilters(t *testing.T) {
	targets := []*datapb.CompactionSegmentBinlogs{{SegmentID: 12, PartitionID: 1}, {SegmentID: 15, PartitionID: 2}}
	scan := l0Scan{updates: []l0UpdateFile{{scope: deltacodec.Layout{PartitionID: -1}}}}
	require.Len(t, scan.scopeFilters(targets, nil), 1)
	scan.deletes = map[int64]deleteScan{-1: nil}
	require.Len(t, scan.scopeFilters(targets, nil), 1)
	scan.updates = append(scan.updates, l0UpdateFile{scope: deltacodec.Layout{PartitionID: 1}})
	require.Equal(t, []int{0}, scan.scopeFilters(targets, nil)[1].indexes)
}

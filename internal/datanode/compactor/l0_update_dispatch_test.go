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
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/datanode/taskcost"
	fio "github.com/milvus-io/milvus/internal/flushcommon/io"
	"github.com/milvus-io/milvus/internal/flushcommon/metacache/pkoracle"
	"github.com/milvus-io/milvus/internal/mocks/flushcommon/mock_util"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storage/deltacodec"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type lostResponseIO struct {
	*l0LocalIO
	lost error
}

func (p *lostResponseIO) Upload(ctx context.Context, files map[string][]byte) error {
	if err := p.l0LocalIO.Upload(ctx, files); err != nil {
		return err
	}
	return p.lost
}

func TestL0LostDeleteResponse(t *testing.T) {
	paramtable.Init()
	for _, size := range []int64{128, 1 << 30} {
		ctx := t.Context()
		dir := t.TempDir()
		input := &datapb.CompactionSegmentBinlogs{CollectionID: 1, PartitionID: 7, SegmentID: 100}
		wanted := metautil.BuildDeltaLogPath(dir, 1, 7, 100, 200)
		keep := metautil.BuildDeltaLogPath(dir, 1, 7, 100, 199)
		require.NoError(t, os.MkdirAll(filepath.Dir(keep), 0o700))
		require.NoError(t, os.WriteFile(keep, []byte("previous"), 0o600))
		p := &lostResponseIO{l0LocalIO: &l0LocalIO{l0DispatchIO: &l0DispatchIO{}}, lost: errors.New("upload response lost after write")}
		plan := &datapb.CompactionPlan{
			Schema:             &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{IsPrimaryKey: true, DataType: schemapb.DataType_Int64}}},
			PreAllocatedLogIDs: &datapb.IDRange{Begin: 200, End: 201},
		}
		params := compaction.GenParams()
		params.StorageConfig = &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
		task := NewLevelZeroCompactionTask(ctx, p, p, plan, params)
		bf := pkoracle.NewBloomFilterSetWithBatchSize(100)
		require.NoError(t, bf.UpdatePKRange(&storage.Int64FieldData{Data: []int64{7}}))
		d := storage.NewDeleteData([]storage.PrimaryKey{storage.NewInt64PrimaryKey(7)}, []uint64{20})
		scan := deleteOnlyScan(func(_ schemapb.DataType, visit func(*storage.DeleteBatch) error) error {
			return visit(&storage.DeleteBatch{Pks: d.Pks, Tss: d.Tss})
		})
		result, err := task.splitAndWrite(ctx, scan, map[int64]*pkoracle.BloomFilterSet{100: bf}, taskcost.NewBudget(size), []*datapb.CompactionSegmentBinlogs{input})
		require.ErrorIs(t, err, p.lost)
		require.Nil(t, result)
		require.EqualValues(t, 1, p.writes.Load())
		require.Equal(t, []string{wanted}, p.removed)
		require.NoFileExists(t, wanted)
		content, err := os.ReadFile(keep)
		require.NoError(t, err)
		require.Equal(t, "previous", string(content))
	}
}

func TestL0DispatchPartitionFiles(t *testing.T) {
	for _, budget := range []int64{16 << 10, 1 << 30} {
		t.Run(fmt.Sprint(budget), func(t *testing.T) {
			task := newL0DispatchTestTask(t)

			ctx := t.Context()
			dir := t.TempDir()
			cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
			task.compactionParams.StorageConfig = cfg
			task.plan.Channel = "p1_1v0"
			task.plan.Schema.Fields[1].DataType = schemapb.DataType_VarChar
			task.plan.Schema.Fields[2].DataType = schemapb.DataType_VarChar
			bf := pkoracle.NewBloomFilterSetWithBatchSize(100)
			require.NoError(t, bf.UpdatePKRange(&storage.Int64FieldData{Data: []int64{1}}))
			defer mockey.Mock((*LevelZeroCompactionTask).loadBF).To(func(_ *LevelZeroCompactionTask, _ context.Context, _ []*datapb.CompactionSegmentBinlogs) (map[int64]*pkoracle.BloomFilterSet, error) {
				return map[int64]*pkoracle.BloomFilterSet{101: bf, 102: bf}, nil
			}).Build().UnPatch()
			var sources []*datapb.CompactionSegmentBinlogs
			expected := map[int64][]string{}
			for i := range 35 {
				part := []int64{1, common.AllPartitionsID, 2, 2, 1}[i%5]
				field := int64(101 + i%2)
				val := fmt.Sprintf("value%d", i)
				file := filepath.Join(dir, fmt.Sprint(i))
				tt := uint64(100 + i)
				l := deltacodec.Layout{
					CollectionID: 1,
					VChannel:     task.plan.Channel,
					PartitionID:  part,
					PKType:       schemapb.DataType_Int64,
					Fields:       []deltacodec.Field{{ID: field, Type: schemapb.DataType_VarChar}},
				}
				assignment := &messagespb.UpdateAssignment{
					FieldId: field,
					Literal: &schemapb.UpdateLiteral{
						Value: &schemapb.UpdateLiteral_ScalarValue{ScalarValue: &schemapb.ValueField{Data: &schemapb.ValueField_StringData{StringData: val}}},
					},
				}
				row := deltacodec.Row{
					TimeTick:    tt,
					Operation:   deltacodec.Update,
					PrimaryKeys: storage.ParsePrimaryKeys2IDs([]storage.PrimaryKey{storage.NewInt64PrimaryKey(1)}),
					Assignments: []*messagespb.UpdateAssignment{assignment},
				}
				_, err := storage.WriteMutationDeltaBinlog(ctx, file, storage.MutationDelta{Layout: l, Rows: []deltacodec.Row{row}}, cfg, nil)
				require.NoError(t, err)
				for _, p := range []int64{1, 2} {
					if part == p || part == common.AllPartitionsID {
						expected[100+p] = append(expected[100+p], fmt.Sprintf("%d/%d/%s", tt, field, val))
					}
				}
				b := &datapb.Binlog{LogPath: file, LogID: int64(500 + i), EntriesNum: 1, UpdateKeys: 1, TimestampFrom: tt, TimestampTo: tt}
				sources = append(sources, &datapb.CompactionSegmentBinlogs{
					CollectionID: 1,
					PartitionID:  part,
					SegmentID:    int64(500 + i),
					Level:        datapb.SegmentLevel_L0,
					Deltalogs:    []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{b}}},
				})
			}
			targets := []*datapb.CompactionSegmentBinlogs{
				{CollectionID: 1, PartitionID: 1, SegmentID: 101, Level: datapb.SegmentLevel_L1},
				{CollectionID: 1, PartitionID: 2, SegmentID: 102, Level: datapb.SegmentLevel_L1},
			}
			task.cm = &l0LocalIO{l0DispatchIO: &l0DispatchIO{}}
			outputs, err := task.process(ctx, budget, targets, sources)
			require.NoError(t, err)
			require.Len(t, outputs, 2)
			for _, out := range outputs {
				require.Len(t, out.Deltalogs[0].Binlogs, 1)
				b := out.Deltalogs[0].Binlogs[0]
				require.EqualValues(t, 21, b.UpdateKeys)
				var got []string
				l := deltacodec.Layout{CollectionID: 1, VChannel: task.plan.Channel, PartitionID: out.SegmentID - 100, PKType: schemapb.DataType_Int64}
				err = storage.ReadMutationDelta(ctx, b, l, task.plan.Schema, cfg, nil, func(d storage.MutationDelta) error {
					for _, row := range d.Rows {
						a := row.Assignments[0]
						got = append(got, fmt.Sprintf("%d/%d/%s", row.TimeTick, a.FieldId, a.Literal.GetScalarValue().GetStringData()))
					}
					return nil
				})
				require.NoError(t, err)
				require.Equal(t, expected[out.SegmentID], got)
			}
		})
	}
}

func TestL0DispatchUpdateFiles(t *testing.T) {
	paramtable.Init()

	dir := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
			{FieldID: 101, DataType: schemapb.DataType_VarChar, Nullable: true},
		},
	}
	keys := &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{10, 20}}}}
	assignment := &messagespb.UpdateAssignment{
		FieldId: 101,
		Literal: &schemapb.UpdateLiteral{
			Value: &schemapb.UpdateLiteral_ScalarValue{ScalarValue: &schemapb.ValueField{Data: &schemapb.ValueField_StringData{StringData: "new value"}}},
		},
	}
	layout := deltacodec.Layout{
		CollectionID: 1,
		VChannel:     "p1_1v0",
		PartitionID:  1,
		PKType:       schemapb.DataType_Int64,
		Fields:       []deltacodec.Field{{ID: 101, Type: schemapb.DataType_VarChar, Nullable: true}},
	}
	rows := []deltacodec.Row{
		{TimeTick: 100, Operation: deltacodec.Update, PrimaryKeys: keys, Assignments: []*messagespb.UpdateAssignment{assignment}},
		{
			TimeTick:    120,
			Operation:   deltacodec.Update,
			PrimaryKeys: keys,
			Assignments: []*messagespb.UpdateAssignment{{FieldId: 101, Literal: &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_SetNull{SetNull: true}}}},
		},
	}
	file := filepath.Join(dir, "source")
	_, err := storage.WriteMutationDeltaBinlog(t.Context(), file, storage.MutationDelta{Layout: layout, Rows: rows}, cfg, nil)
	require.NoError(t, err)
	source := &datapb.CompactionSegmentBinlogs{
		CollectionID: 1,
		PartitionID:  1,
		SegmentID:    11,
		Level:        datapb.SegmentLevel_L0,
		Deltalogs:    []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogPath: file, UpdateKeys: 4, EntriesNum: 2}}}},
	}
	targets := []*datapb.CompactionSegmentBinlogs{
		{CollectionID: 1, PartitionID: 1, SegmentID: 101, Level: datapb.SegmentLevel_L1},
		{CollectionID: 1, PartitionID: 2, SegmentID: 102, Level: datapb.SegmentLevel_L1},
		{CollectionID: 1, PartitionID: 1, SegmentID: 103, Level: datapb.SegmentLevel_L1},
	}
	plan := &datapb.CompactionPlan{
		Schema:             schema,
		Channel:            layout.VChannel,
		SegmentBinlogs:     append([]*datapb.CompactionSegmentBinlogs{source}, targets...),
		PreAllocatedLogIDs: &datapb.IDRange{Begin: 1000, End: 1100},
	}
	params := compaction.GenParams()
	params.StorageConfig = cfg
	task := NewLevelZeroCompactionTask(t.Context(), mock_util.NewMockBinlogIO(t), nil, plan, params)
	bf := pkoracle.NewBloomFilterSetWithBatchSize(100)
	require.NoError(t, bf.UpdatePKRange(&storage.Int64FieldData{Data: []int64{10}}))
	empty := pkoracle.NewBloomFilterSetWithBatchSize(100)
	require.NoError(t, empty.UpdatePKRange(&storage.Int64FieldData{Data: []int64{999}}))
	patch := mockey.Mock((*LevelZeroCompactionTask).loadBF).To(func(_ *LevelZeroCompactionTask, _ context.Context, segs []*datapb.CompactionSegmentBinlogs) (map[int64]*pkoracle.BloomFilterSet, error) {
		result := map[int64]*pkoracle.BloomFilterSet{}
		for _, s := range segs {
			result[s.SegmentID] = bf
			if s.SegmentID == 103 {
				result[s.SegmentID] = empty
			}
		}
		return result, nil
	}).Build()
	defer patch.UnPatch()
	var preparedRows int
	var original func(storage.MutationDelta) *l0UpdateBatch
	parse := mockey.Mock(prepareL0Updates).Origin(&original).To(func(d storage.MutationDelta) *l0UpdateBatch { preparedRows += len(d.Rows); return original(d) }).Build()
	defer parse.UnPatch()
	for _, scope := range []int64{1, common.AllPartitionsID} {
		before := preparedRows
		source.PartitionID = scope
		got, err := task.process(t.Context(), 1<<20, targets, []*datapb.CompactionSegmentBinlogs{source})
		require.NoError(t, err)
		require.Len(t, got, 3)
		require.Equal(t, len(rows), preparedRows-before)
		for _, out := range got {
			logs := out.GetDeltalogs()
			if out.SegmentID == 103 || out.SegmentID == 102 && scope == 1 {
				require.Empty(t, logs)
				continue
			}
			require.Len(t, logs, 1)
			require.Len(t, logs[0].Binlogs, 1)
			b := logs[0].Binlogs[0]
			require.EqualValues(t, 2, b.EntriesNum)
			require.EqualValues(t, 2, b.UpdateKeys)
			require.EqualValues(t, 100, b.TimestampFrom)
			require.EqualValues(t, 120, b.TimestampTo)
			require.Zero(t, out.NumOfRows)
			var replay []deltacodec.Row
			err = storage.ReadMutationDelta(t.Context(), b, layout, schema, cfg, nil, func(d storage.MutationDelta) error { replay = append(replay, d.Rows...); return nil })
			require.NoError(t, err)
			require.Len(t, replay, 2)
			require.Equal(t, replay[0].MemorySize()+replay[1].MemorySize(), b.MemorySize)
			require.Equal(t, []int64{10}, replay[0].PrimaryKeys.GetIntId().Data)
			require.True(t, proto.Equal(assignment, replay[0].Assignments[0]))
			require.True(t, replay[1].Assignments[0].Literal.GetSetNull())
		}
	}
	beforeBF := patch.Times()
	schema.Fields = schema.Fields[:1]
	schema.Properties = []*commonpb.KeyValuePair{{Key: common.MaxFieldIDKey, Value: "101"}}
	emptyResults, err := task.process(t.Context(), 1<<20, targets, []*datapb.CompactionSegmentBinlogs{source})
	require.NoError(t, err)
	require.Len(t, emptyResults, len(targets))
	for i, r := range emptyResults {
		require.Equal(t, targets[i].SegmentID, r.SegmentID)
		require.Zero(t, r.GetStats().GetUpdateNumRows())
		require.Empty(t, r.Deltalogs)
	}
	// The global update is dropped, only partition 1 retains a private delete.
	private := &datapb.CompactionSegmentBinlogs{CollectionID: 1, PartitionID: 1, SegmentID: 12, Level: datapb.SegmentLevel_L0}
	targets[1].Manifest = "must-not-be-read"
	mixed, err := task.process(t.Context(), 1<<20, targets, []*datapb.CompactionSegmentBinlogs{source, private})
	require.NoError(t, err)
	require.Len(t, mixed, 3)
	require.Equal(t, 1, patch.Times()-beforeBF)
	for _, out := range mixed {
		require.Zero(t, out.GetStats().GetUpdateNumRows())
		require.Empty(t, out.GetDeltalogs())
		require.NotZero(t, out.GetSegmentID())
	}
	beforeBF = patch.Times()
	source.Deltalogs[0].Binlogs[0].EntriesNum++
	_, err = task.process(t.Context(), 1<<20, targets, []*datapb.CompactionSegmentBinlogs{source})
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	require.Equal(t, beforeBF, patch.Times())
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = task.process(ctx, 1<<20, targets, []*datapb.CompactionSegmentBinlogs{source})
	require.ErrorIs(t, err, context.Canceled)
}

func TestL0DispatchVarcharUpdateFiles(t *testing.T) {
	paramtable.Init()

	dir := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, IsPrimaryKey: true, DataType: schemapb.DataType_VarChar},
			{FieldID: 101, DataType: schemapb.DataType_VarChar, Nullable: true},
		},
	}
	keys := &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: []string{"first", "second"}}}}
	assignment := &messagespb.UpdateAssignment{
		FieldId: 101,
		Literal: &schemapb.UpdateLiteral{
			Value: &schemapb.UpdateLiteral_ScalarValue{ScalarValue: &schemapb.ValueField{Data: &schemapb.ValueField_StringData{StringData: "new value"}}},
		},
	}
	layout := deltacodec.Layout{
		CollectionID: 1,
		VChannel:     "p1_1v0",
		PartitionID:  1,
		PKType:       schemapb.DataType_VarChar,
		Fields:       []deltacodec.Field{{ID: 101, Type: schemapb.DataType_VarChar, Nullable: true}},
	}
	rows := []deltacodec.Row{
		{TimeTick: 100, Operation: deltacodec.Update, PrimaryKeys: keys, Assignments: []*messagespb.UpdateAssignment{assignment}},
		{
			TimeTick:    120,
			Operation:   deltacodec.Update,
			PrimaryKeys: keys,
			Assignments: []*messagespb.UpdateAssignment{{FieldId: 101, Literal: &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_SetNull{SetNull: true}}}},
		},
	}
	file := filepath.Join(dir, "source")
	_, err := storage.WriteMutationDeltaBinlog(t.Context(), file, storage.MutationDelta{Layout: layout, Rows: rows}, cfg, nil)
	require.NoError(t, err)
	source := &datapb.CompactionSegmentBinlogs{
		CollectionID: 1,
		PartitionID:  1,
		SegmentID:    11,
		Level:        datapb.SegmentLevel_L0,
		Deltalogs:    []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogPath: file, UpdateKeys: 4, EntriesNum: 2}}}},
	}
	targets := []*datapb.CompactionSegmentBinlogs{
		{CollectionID: 1, PartitionID: 1, SegmentID: 101, Level: datapb.SegmentLevel_L1},
		{CollectionID: 1, PartitionID: 2, SegmentID: 102, Level: datapb.SegmentLevel_L1},
		{CollectionID: 1, PartitionID: 1, SegmentID: 103, Level: datapb.SegmentLevel_L1},
	}
	plan := &datapb.CompactionPlan{
		Schema:             schema,
		Channel:            layout.VChannel,
		SegmentBinlogs:     append([]*datapb.CompactionSegmentBinlogs{source}, targets...),
		PreAllocatedLogIDs: &datapb.IDRange{Begin: 1000, End: 1100},
	}
	params := compaction.GenParams()
	params.StorageConfig = cfg
	task := NewLevelZeroCompactionTask(t.Context(), mock_util.NewMockBinlogIO(t), nil, plan, params)
	bf := pkoracle.NewBloomFilterSetWithBatchSize(100)
	require.NoError(t, bf.UpdatePKRange(&storage.StringFieldData{Data: []string{"first"}}))
	empty := pkoracle.NewBloomFilterSetWithBatchSize(100)
	require.NoError(t, empty.UpdatePKRange(&storage.StringFieldData{Data: []string{"third"}}))
	patch := mockey.Mock((*LevelZeroCompactionTask).loadBF).To(func(_ *LevelZeroCompactionTask, _ context.Context, segs []*datapb.CompactionSegmentBinlogs) (map[int64]*pkoracle.BloomFilterSet, error) {
		result := map[int64]*pkoracle.BloomFilterSet{}
		for _, s := range segs {
			result[s.SegmentID] = bf
			if s.SegmentID == 103 {
				result[s.SegmentID] = empty
			}
		}
		return result, nil
	}).Build()
	defer patch.UnPatch()
	var preparedRows int
	var original func(storage.MutationDelta) *l0UpdateBatch
	parse := mockey.Mock(prepareL0Updates).Origin(&original).To(func(d storage.MutationDelta) *l0UpdateBatch { preparedRows += len(d.Rows); return original(d) }).Build()
	defer parse.UnPatch()
	for _, scope := range []int64{1, common.AllPartitionsID} {
		before := preparedRows
		source.PartitionID = scope
		got, err := task.process(t.Context(), 1<<20, targets, []*datapb.CompactionSegmentBinlogs{source})
		require.NoError(t, err)
		require.Len(t, got, 3)
		require.Equal(t, len(rows), preparedRows-before)
		for _, out := range got {
			logs := out.GetDeltalogs()
			if out.SegmentID == 103 || out.SegmentID == 102 && scope == 1 {
				require.Empty(t, logs)
				continue
			}
			require.Len(t, logs, 1)
			require.Len(t, logs[0].Binlogs, 1)
			b := logs[0].Binlogs[0]
			require.EqualValues(t, 2, b.EntriesNum)
			require.EqualValues(t, 2, b.UpdateKeys)
			require.EqualValues(t, 100, b.TimestampFrom)
			require.EqualValues(t, 120, b.TimestampTo)
			require.Zero(t, out.NumOfRows)
			var replay []deltacodec.Row
			err = storage.ReadMutationDelta(t.Context(), b, layout, schema, cfg, nil, func(d storage.MutationDelta) error { replay = append(replay, d.Rows...); return nil })
			require.NoError(t, err)
			require.Len(t, replay, 2)
			require.Equal(t, replay[0].MemorySize()+replay[1].MemorySize(), b.MemorySize)
			require.Equal(t, []string{"first"}, replay[0].PrimaryKeys.GetStrId().Data)
			require.True(t, proto.Equal(assignment, replay[0].Assignments[0]))
			require.True(t, replay[1].Assignments[0].Literal.GetSetNull())
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = task.process(ctx, 1<<20, targets, []*datapb.CompactionSegmentBinlogs{source})
	require.ErrorIs(t, err, context.Canceled)
}

func TestL0BufferedUpdates(t *testing.T) {
	for _, cap := range []int64{1 << 20, 1 << 30} {
		t.Run(fmt.Sprint(cap), func(t *testing.T) { checkBufferedUpdates(t, cap) })
	}
}

func checkBufferedUpdates(t *testing.T, cap int64) {
	root := storage.OutputSpillRoot()
	entries, _ := os.ReadDir(root)
	defer func() { after, _ := os.ReadDir(root); require.Len(t, after, len(entries)) }()
	paramtable.Init()

	dir := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
			{FieldID: 101, DataType: schemapb.DataType_Int64},
			{FieldID: 102, DataType: schemapb.DataType_Int64},
		},
	}
	var sources []*datapb.CompactionSegmentBinlogs
	keys := &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 2, 3, 4, 5}}}}
	scope := deltacodec.Layout{CollectionID: 1, PartitionID: 1, VChannel: "p1_1v0", PKType: schemapb.DataType_Int64}
	var threshold uint64
	for index, field := range []int64{102, 101, 102} {
		l := scope
		l.Fields = []deltacodec.Field{{ID: field, Type: schemapb.DataType_Int64}}
		if index == 1 {
			l.PartitionID = common.AllPartitionsID
		}
		a := &messagespb.UpdateAssignment{
			FieldId: field,
			Literal: &schemapb.UpdateLiteral{
				Value: &schemapb.UpdateLiteral_ScalarValue{ScalarValue: &schemapb.ValueField{Data: &schemapb.ValueField_LongData{LongData: 35}}},
			},
		}
		ts := []uint64{130, 100, 150}[index]
		row := deltacodec.Row{TimeTick: ts, Operation: deltacodec.Update, PrimaryKeys: keys, Assignments: []*messagespb.UpdateAssignment{a}}
		path := filepath.Join(dir, fmt.Sprint(index))
		_, err := storage.WriteMutationDeltaBinlog(t.Context(), path, storage.MutationDelta{Layout: l, Rows: []deltacodec.Row{row}}, cfg, nil)
		require.NoError(t, err)
		threshold = 2 * uint64(row.MemorySize())
		sources = append(sources, &datapb.CompactionSegmentBinlogs{
			CollectionID: 1,
			PartitionID:  l.PartitionID,
			SegmentID:    int64(20 + index),
			Level:        datapb.SegmentLevel_L0,
			Deltalogs:    []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{UpdateKeys: 5, EntriesNum: 1, LogPath: path}}}},
		})
	}
	targets := []*datapb.CompactionSegmentBinlogs{{CollectionID: 1, SegmentID: 300, PartitionID: 1}, {CollectionID: 1, SegmentID: 301, PartitionID: 2}}
	params := compaction.GenParams()
	params.StorageConfig = cfg
	params.BloomFilterApplyBatchSize = 2
	params.BinLogMaxSize = threshold
	task := NewLevelZeroCompactionTask(t.Context(), mock_util.NewMockBinlogIO(t), nil, &datapb.CompactionPlan{
		Schema:             schema,
		Channel:            scope.VChannel,
		SegmentBinlogs:     append(sources, targets...),
		PreAllocatedLogIDs: &datapb.IDRange{Begin: 1000, End: 1003},
	}, params)
	bf := pkoracle.NewBloomFilterSetWithBatchSize(100)
	require.NoError(t, bf.UpdatePKRange(&storage.Int64FieldData{Data: []int64{1, 2, 3, 4, 5}}))
	mockBF := mockey.Mock((*LevelZeroCompactionTask).loadBF).To(func(_ *LevelZeroCompactionTask, _ context.Context, batch []*datapb.CompactionSegmentBinlogs) (map[int64]*pkoracle.BloomFilterSet, error) {
		filters := make(map[int64]*pkoracle.BloomFilterSet, len(batch))
		for _, target := range batch {
			filters[target.GetSegmentID()] = bf
		}
		return filters, nil
	}).Build()
	defer mockBF.UnPatch()
	results, err := task.process(t.Context(), cap, targets, sources)
	require.NoError(t, err)
	require.Len(t, results, 2)
	first := results[0].Deltalogs[0].Binlogs
	require.Len(t, first, 1)
	require.EqualValues(t, threshold*3/2, first[0].MemorySize)
	require.EqualValues(t, 3, first[0].EntriesNum)
	require.EqualValues(t, 15, first[0].UpdateKeys)
	require.EqualValues(t, 100, first[0].TimestampFrom)
	require.EqualValues(t, 150, first[0].TimestampTo)
	require.EqualValues(t, 100, results[1].Deltalogs[0].Binlogs[0].TimestampFrom)
	require.EqualValues(t, 100, results[1].Deltalogs[0].Binlogs[0].TimestampTo)
	require.EqualValues(t, 15, results[0].Stats.UpdateNumRows)
	require.EqualValues(t, 5, results[1].Stats.UpdateNumRows)
	require.Len(t, results[1].Deltalogs[0].Binlogs, 1)
	var replay []deltacodec.Row
	for i, b := range first {
		err = storage.ReadMutationDelta(t.Context(), b, scope, schema, cfg, nil, func(d storage.MutationDelta) error {
			require.Equal(t, int64(102), d.Layout.Fields[len(d.Layout.Fields)-1].ID)
			require.Len(t, d.Layout.Fields, 2-i)
			replay = append(replay, d.Rows...)
			return nil
		})
		require.NoError(t, err)
	}
	require.Len(t, replay, 3)
	for i, r := range replay {
		require.True(t, proto.Equal(keys, r.PrimaryKeys))
		require.Len(t, r.Assignments, 1)
		require.Equal(t, []int64{102, 101, 102}[i], r.Assignments[0].FieldId)
	}
}

func TestL0UpdateReusesOwnedPKs(t *testing.T) {
	var clone func(string) *storage.VarCharPrimaryKey
	track := mockey.Mock(storage.NewVarCharPrimaryKey).Origin(&clone).To(func(v string) *storage.VarCharPrimaryKey { return clone(v) }).Build()
	defer track.UnPatch()
	values := []string{"pk0", "pk1", "pk2", "pk3", "pk4"}
	ids := &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: values}}}
	batch := prepareL0Updates(storage.MutationDelta{Rows: []deltacodec.Row{{PrimaryKeys: ids}}})
	require.Zero(t, track.Times())
	require.Same(t, ids, batch.Rows[0].PrimaryKeys)
	require.Equal(t, []int{0, len(values)}, batch.offsets)
	out := storage.ParsePrimaryKeys2IDs(batch.keys).GetStrId().GetData()
	require.Equal(t, values, out)
	require.Equal(t, len(values), cap(out))
	require.Len(t, storage.ParseIDs2PrimaryKeys(ids), len(values))
	require.Equal(t, len(values), track.Times())
	ints := []int64{3, 2, 4, 11, 23}
	intOut := storage.ParsePrimaryKeys2IDs(storage.ParseIDs2PrimaryKeys(storage.ParseInt64s2IDs(ints...))).GetIntId().GetData()
	require.Equal(t, ints, intOut)
	require.Equal(t, len(ints), cap(intOut))
}

func TestL0OperationMetrics(t *testing.T) {
	paramtable.Init()
	for i, kind := range []datapb.CompactionType{
		datapb.CompactionType_Level0DeleteCompaction,
		datapb.CompactionType_RestoreLevel0DeleteCompaction,
		datapb.CompactionType_MixCompaction,
	} {
		e := NewExecutor()
		col := int64(114470 + i)
		counter := func(label string) float64 {
			m := &dto.Metric{}
			c := metrics.DataNodeWriteDataCount.WithLabelValues(paramtable.GetStringNodeID(), metrics.CompactionDataSourceLabel, label, fmt.Sprint(col))
			require.NoError(t, c.Write(m))
			return m.GetCounter().GetValue()
		}
		prevI, prevD, prevU := counter(metrics.InsertLabel), counter(metrics.DeleteLabel), counter(metrics.UpdateLabel)
		task := NewMockCompactor(t)
		task.EXPECT().GetPlanID().Return(int64(1))
		task.EXPECT().GetSlotUsage().Return(int64(1))
		task.EXPECT().GetCollection().Return(col)
		task.EXPECT().GetChannelName().Return("test")
		task.EXPECT().GetCompactionType().Return(kind)
		seg := &datapb.CompactionSegment{
			NumOfRows: 13,
			Deltalogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{EntriesNum: 13}, {EntriesNum: 2, UpdateKeys: 17}}}},
		}
		task.EXPECT().Compact().Return(&datapb.CompactionPlanResult{
			Type:     kind,
			State:    datapb.CompactionTaskState_completed,
			Segments: []*datapb.CompactionSegment{seg},
		}, nil).Once()
		task.EXPECT().Complete().Return().Once()
		ok, err := e.Enqueue(task, taskcommon.Resource{})
		require.NoError(t, err)
		require.True(t, ok)
		e.executeTask(<-e.taskCh)
		want := 0
		if kind == datapb.CompactionType_MixCompaction {
			want = 13
		}
		require.EqualValues(t, want, counter(metrics.InsertLabel)-prevI)
		require.EqualValues(t, 13, counter(metrics.DeleteLabel)-prevD)
		require.EqualValues(t, 17, counter(metrics.UpdateLabel)-prevU)
	}
}

type l0LocalIO struct {
	*l0DispatchIO
	removed []string
}

func (c *l0LocalIO) Upload(ctx context.Context, kvs map[string][]byte) error {
	if err := storage.NewLocalChunkManager().MultiWrite(ctx, kvs); err != nil {
		return err
	}
	return c.l0DispatchIO.Upload(ctx, kvs)
}

func (c *l0LocalIO) MultiRemove(ctx context.Context, paths []string) error {
	c.removed = append(c.removed, paths...)
	return storage.NewLocalChunkManager().MultiRemove(ctx, paths)
}

func TestL0MixedDispatch(t *testing.T) {
	paramtable.Init()
	w := &storage.StatsWriter{}
	require.NoError(t, w.GenerateByData(100, schemapb.DataType_Int64, &storage.Int64FieldData{Data: []int64{1}}))
	t.Run("healthy filter", func(t *testing.T) {
		checkMixedDispatch(t, w.GetBuffer(), []int64{1})
	})
	t.Run("corrupt filter with stale bounds", func(t *testing.T) {
		checkMixedDispatch(t, []byte(`{"fieldID":100,"min":1,"max":1,"bf":"damaged"}`), []int64{1, 2})
	})
}

// Exercise both direct writing and spill/replay. A bad UPDATE count must roll
// back only the current attempt, including its already written DELETE files.
func checkMixedDispatch(t *testing.T, stats []byte, expectedKeys []int64) {
	pathConfig := &paramtable.Get().LocalStorageCfg.Path
	old := pathConfig.SwapTempValue(t.TempDir())
	defer pathConfig.SwapTempValue(old)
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
		{CollectionID: 1, PartitionID: 2, SegmentID: 102, Level: datapb.SegmentLevel_L1},
	}
	dd := storage.NewDeleteData([]storage.PrimaryKey{storage.NewInt64PrimaryKey(1)}, []uint64{700})
	blob, err := storage.NewDeleteCodec().Serialize(1, 1, 11, dd)
	require.NoError(t, err)
	for _, target := range targets {
		target.Field2StatslogPaths = []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 9999}}}}
	}
	var published []string
	for i, budget := range []int64{16 << 10, 1 << 30, 16 << 10, 1 << 30} {
		initial, _ := os.ReadDir(storage.OutputSpillRoot())
		p := &l0LocalIO{l0DispatchIO: &l0DispatchIO{delta: blob.GetValue(), stats: stats}}
		params := compaction.GenParams()
		params.StorageConfig = cfg
		params.BloomFilterApplyBatchSize = 7
		plan := &datapb.CompactionPlan{
			Channel:            l.VChannel,
			Schema:             schema,
			SegmentBinlogs:     append(sources, targets...),
			PreAllocatedLogIDs: &datapb.IDRange{Begin: 1000 + int64(i*10), End: 1004 + int64(i*10)},
		}
		task := NewLevelZeroCompactionTask(ctx, p, p, plan, params)
		if i >= 2 {
			update.UpdateKeys = 1041
		}
		calls := 0
		var orig func(*LevelZeroCompactionTask, context.Context, l0Scan, map[int64]l0TargetScope, []l0Target, taskcost.WriterPlan, int64) error
		patch := mockey.Mock((*LevelZeroCompactionTask).writeUpdates).Origin(&orig).To(func(task *LevelZeroCompactionTask, ctx context.Context, scan l0Scan, scopes map[int64]l0TargetScope, outputs []l0Target, plan taskcost.WriterPlan, readBytes int64) error {
			calls++
			files, _ := os.ReadDir(storage.OutputSpillRoot())
			require.Len(t, files, len(initial), "DELETE scratch must close before entering UPDATE")
			return orig(task, ctx, scan, scopes, outputs, plan, readBytes)
		}).Build()
		results, err := func() ([]*datapb.CompactionSegment, error) {
			defer patch.UnPatch()
			return task.process(ctx, budget, targets, sources)
		}()
		require.Equal(t, 1, calls)
		require.EqualValues(t, 2, p.reads.Load())
		after, _ := os.ReadDir(storage.OutputSpillRoot())
		require.Len(t, after, len(initial))
		if i >= 2 {
			require.ErrorIs(t, err, merr.ErrDataIntegrity)
			require.Nil(t, results)
			require.EqualValues(t, 2, p.writes.Load())
			want := 2
			if i == 3 {
				want++
			}
			require.Len(t, p.removed, want)
			for _, removed := range p.removed {
				require.NoFileExists(t, removed)
			}
			for _, keep := range published {
				require.FileExists(t, keep)
			}
			require.FileExists(t, path)
			files, err := filepath.Glob(filepath.Join(dir, "delta_log", "*", "*", "*", "*"))
			require.NoError(t, err)
			require.ElementsMatch(t, published, files)
			continue
		}
		require.NoError(t, err)
		require.Len(t, results, 2)
		require.EqualValues(t, 2, p.downloads.Load())
		require.EqualValues(t, 2, p.writes.Load())
		private := results[0].Deltalogs[0].Binlogs
		global := results[1].Deltalogs[0].Binlogs
		require.Empty(t, p.removed)
		for _, file := range []*datapb.Binlog{private[0], private[1], global[0]} {
			require.FileExists(t, file.GetLogPath())
			published = append(published, file.GetLogPath())
		}
		require.Len(t, private, 2)
		require.Len(t, global, 1)
		require.EqualValues(t, 1, global[0].EntriesNum)
		require.EqualValues(t, 2, private[0].EntriesNum)
		require.EqualValues(t, 700, private[0].TimestampFrom)
		u := private[1]
		require.EqualValues(t, 520, u.EntriesNum)
		require.EqualValues(t, len(expectedKeys)*len(rows), u.UpdateKeys)
		require.EqualValues(t, 5, u.TimestampFrom)
		require.EqualValues(t, 524, u.TimestampTo)
		var n int
		err = storage.ReadMutationDelta(ctx, u, l, schema, cfg, nil, func(d storage.MutationDelta) error {
			for _, row := range d.Rows {
				require.EqualValues(t, n+5, row.TimeTick)
				require.Equal(t, expectedKeys, row.PrimaryKeys.GetIntId().Data)
				n++
			}
			return nil
		})
		require.NoError(t, err)
		require.Equal(t, 520, n)
	}
}

func TestL0DeleteFallbackFromStats(t *testing.T) {
	paramtable.Init()
	data := storage.NewDeleteData([]storage.PrimaryKey{storage.NewInt64PrimaryKey(9), storage.NewInt64PrimaryKey(50), storage.NewInt64PrimaryKey(200)}, []uint64{120, 121, 122})
	blob, err := storage.NewDeleteCodec().Serialize(1, 1, 11, data)
	require.NoError(t, err)
	sources := []*datapb.CompactionSegmentBinlogs{
		{
			CollectionID: 1,
			PartitionID:  1,
			SegmentID:    11,
			Level:        datapb.SegmentLevel_L0,
			Deltalogs:    []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogPath: "del", EntriesNum: 3}}}},
		},
	}
	tgts := []*datapb.CompactionSegmentBinlogs{
		{
			CollectionID:        1,
			PartitionID:         1,
			SegmentID:           40,
			Level:               datapb.SegmentLevel_L1,
			Field2StatslogPaths: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 9999}}}},
		},
	}
	for _, budget := range []int64{16 << 10, 1 << 30} {
		p := &l0DispatchIO{stats: []byte(`{"fieldID":100,"min":10,"max":100,"bf":"broken"}`), delta: blob.GetValue()}
		plan := newL0DispatchTestTask(t).plan
		task := NewLevelZeroCompactionTask(t.Context(), p, p, plan, compaction.GenParams())
		results, err := task.process(t.Context(), budget, tgts, sources)
		require.NoError(t, err)
		require.Len(t, results, 1)
		require.EqualValues(t, 1, p.reads.Load())
		require.EqualValues(t, 1, p.writes.Load())
		log := results[0].Deltalogs[0].Binlogs[0]
		require.EqualValues(t, 3, log.EntriesNum)
		require.EqualValues(t, 120, log.TimestampFrom)
		require.EqualValues(t, 122, log.TimestampTo)
	}
}

type l0DispatchIO struct {
	fio.BinlogIO
	storage.ChunkManager
	delta, stats             []byte
	downloads, reads, writes atomic.Int64
}

func (p *l0DispatchIO) Upload(_ context.Context, v map[string][]byte) error {
	p.writes.Add(int64(len(v)))
	return nil
}

func (p *l0DispatchIO) Download(_ context.Context, paths []string) ([][]byte, error) {
	p.downloads.Add(int64(len(paths)))
	return [][]byte{p.delta}, nil
}

func (p *l0DispatchIO) MultiRead(_ context.Context, paths []string) ([][]byte, error) {
	p.reads.Add(int64(len(paths)))
	return [][]byte{p.stats}, nil
}

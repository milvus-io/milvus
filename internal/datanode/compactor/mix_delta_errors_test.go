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
	"testing"
	"time"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/mocks/flushcommon/mock_util"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storage/deltacodec"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestDeltaDeltaAdmission(t *testing.T) {
	ctx := t.Context()
	s := replayTestSchema()
	plan := &datapb.CompactionPlan{Schema: s, Channel: "p_1v0"}
	seg := &datapb.CompactionSegmentBinlogs{SegmentID: 31, CollectionID: 1, PartitionID: 1}
	load := func(pk *schemapb.FieldSchema) (*mixDeltas, error) {
		return loadMixDeltas(ctx, plan, seg, pk, time.Now(), newUpdateProjection(s), 1024)
	}
	d, e := load(&schemapb.FieldSchema{DataType: schemapb.DataType_Float})
	require.ErrorIs(t, e, merr.ErrDataIntegrity)
	require.Nil(t, d)
	seg.Manifest = "source"
	plan.PluginContext = []*commonpb.KeyValuePair{{Key: hookutil.CipherConfigUnsafeEZK, Value: "invalid"}}
	_, expected := hookutil.GetCPluginContext(plan.PluginContext, 1)
	require.Error(t, expected)
	d, e = load(s.Fields[0])
	require.EqualError(t, e, expected.Error())
	require.Nil(t, d)
	seg.Manifest = ""
	plan.PluginContext = nil
	seg.Deltalogs = []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogPath: "bad"}}}}
	injected := errors.New("delete open failed")
	defer mockey.Mock(storage.NewDeltalogReader).Return(nil, injected).Build().UnPatch()
	d, e = load(s.Fields[0])
	require.ErrorIs(t, e, injected)
	require.Nil(t, d)
}

func TestDeltaPartialReplayCleanup(t *testing.T) {
	for _, mode := range []string{"apply", "refresh"} {
		t.Run(mode, func(t *testing.T) {
			base := replayTestBase(t)
			s := replayTestSchema()
			d := &mixDeltas{schema: s, projection: newUpdateProjection(s), pkField: s.Fields[0]}
			require.NoError(t, d.addUpdates(storage.MutationDelta{Rows: []deltacodec.Row{replayTestRow(500, []int64{1}, replayTestAge(200), replayTextAssignment("visible"))}}))
			batch := updateBatch{base: base, materializer: &RecordMaterializer{schema: s}}
			fault := errors.New("failure after allocating derived data")
			prev := memory.DefaultAllocator
			checked := memory.NewCheckedAllocator(prev)
			memory.DefaultAllocator = checked
			defer func() { memory.DefaultAllocator = prev }()
			var original func(arrow.Array, *schemapb.FieldSchema, []typeutil.Pair[int, *schemapb.UpdateLiteral], int) (arrow.Array, error)
			calls := 0
			defer mockey.Mock(storage.ApplyMutationLiterals).Origin(&original).To(func(a arrow.Array, f *schemapb.FieldSchema, v []typeutil.Pair[int, *schemapb.UpdateLiteral], n int) (arrow.Array, error) {
				calls++
				if calls == 2 && mode == "apply" {
					require.Positive(t, checked.CurrentAlloc())
					return nil, fault
				}
				return original(a, f, v, n)
			}).Build().UnPatch()
			if mode == "refresh" {
				defer mockey.Mock((*RecordMaterializer).refreshOutputs).Return(fault).Build().UnPatch()
			}
			got, e := batch.next(d, 1, false)
			require.ErrorIs(t, e, fault)
			require.Nil(t, got)
			require.Equal(t, 2, calls)
			require.Zero(t, checked.CurrentAlloc(), "partial results leaked")
			require.EqualValues(t, 10, base.Column(101).(*array.Int64).Value(0))
			require.Equal(t, "x", base.Column(102).(*array.String).Value(0))
		})
	}
}

func TestDeltaRefreshFailures(t *testing.T) {
	base := replayTestBase(t)
	rec := &materializedRecord{base: base}
	changes := map[int64]columnChanges{102: {values: []typeutil.Pair[int, *schemapb.UpdateLiteral]{typeutil.NewPair(0, replayTextAssignment("x").Literal)}}}
	for _, mode := range []string{"input", "output", "runner"} {
		t.Run(mode, func(t *testing.T) {
			schema := replayFunctionSchema()
			fn := schema.Functions[0]
			switch mode {
			case "input":
				fn.InputFieldIds = []int64{299}
			case "output":
				fn.OutputFieldIds = nil
			case "runner":
				defer mockey.Mock(newOwnedFunctionMaterializer).Return(nil, errBumpUTInjected).Build().UnPatch()
			}
			m := &RecordMaterializer{schema: schema, refresh: []functionRefresh{{fn: fn}}}
			err := m.refreshOutputs(rec, changes)
			if mode == "runner" {
				require.ErrorIs(t, err, errBumpUTInjected)
			} else {
				require.ErrorIs(t, err, merr.ErrDataIntegrity)
			}
			require.Nil(t, m.refresh[0].mat)
			require.Empty(t, rec.computed)
		})
	}
	out, n, e := runFunctionRows(nil, []int64{999}, base, []int{0})
	require.ErrorContains(t, e, "999")
	require.Nil(t, out)
	require.Zero(t, n)
}

func TestDeltaListSizeFallback(t *testing.T) {
	b := array.NewListBuilder(memory.DefaultAllocator, arrow.BinaryTypes.Binary)
	defer b.Release()
	b.Append(true)
	b.ValueBuilder().(*array.BinaryBuilder).AppendValues([][]byte{{1}, {2}, {3}}, nil)
	a := b.NewArray()
	defer a.Release()
	n, offset := copiedRowBytes(9, []typeutil.Pair[int64, arrow.Array]{typeutil.NewPair(int64(102), a)}, 0, nil, 0)
	require.EqualValues(t, 29, n)
	require.Zero(t, offset)
}

type replayTestAbortingSink struct {
	replayTestSink
	aborts int
}

func (s *replayTestAbortingSink) Abort() { s.aborts++ }

func TestDeltaFailedPlans(t *testing.T) {
	paramtable.Init()
	for _, mode := range []string{"merge", "sort", "select", "write"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			s := replayTestSchema()
			src := replayTestBase(t)
			existing := collectionSchemaFields(s)
			seg := &datapb.CompactionSegmentBinlogs{
				SegmentID:      17,
				CollectionID:   1,
				PartitionID:    1,
				InsertChannel:  "v",
				Manifest:       "source",
				StorageVersion: storage.StorageV3,
			}
			plan := &datapb.CompactionPlan{
				Channel:                "v",
				Schema:                 s,
				SegmentBinlogs:         []*datapb.CompactionSegmentBinlogs{seg},
				TotalRows:              6,
				ReadBasisBytes:         128,
				PreAllocatedLogIDs:     &datapb.IDRange{Begin: 11, End: 111},
				PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 99, End: 100},
			}
			params := compaction.Params{
				StorageConfig:  &indexpb.StorageConfig{StorageType: "local", RootPath: t.TempDir()},
				BinLogMaxSize:  64 << 20,
				StorageVersion: storage.StorageV3,
			}
			d := &mixDeltas{
				schema:       s,
				projection:   newUpdateProjection(s),
				pkField:      s.Fields[0],
				EntityFilter: compaction.NewEntityFilter(map[any]uint64{int64(2): 310}, 0, time.Now(), 0),
			}
			require.NoError(t, d.addUpdates(storage.MutationDelta{Rows: []deltacodec.Row{replayTestRow(400, []int64{1}, replayTestAge(999))}}))
			var loadErr error
			if mode == "merge" || mode == "sort" {
				loadErr = errBumpUTInjected
			}
			defer mockey.Mock(loadMixDeltas).Return(d, loadErr).Build().UnPatch()
			writes := 0
			sink := &replayTestAbortingSink{}
			sink.onWrite = func(r storage.Record) error {
				writes++
				require.EqualValues(t, 999, r.Column(101).(*array.Int64).Value(0))
				return errBumpUTInjected
			}
			defer mockey.Mock(storage.NewBinlogRecordWriter).Return(sink, nil).Build().UnPatch()
			defer mockey.Mock(newCompactionSegmentRecordReaderWithFields).Return(&replayTestReader{r: src}, existing, nil).Build().UnPatch()
			defer mockey.Mock(newTextDecodedCompactionSegmentRecordReader).Return(nil, nil, errors.New("unexpected base read")).Build().UnPatch()
			if mode == "select" {
				defer mockey.Mock(newSelectedRecord).Return(nil, errBumpUTInjected).Build().UnPatch()
			}
			var err error
			switch mode {
			case "merge":
				task := &mixCompactionTask{
					tr:               timerecord.NewTimeRecorder("replay"),
					sortByFieldIDs:   []int64{100},
					collectionID:     1,
					partitionID:      1,
					maxRows:          100,
					plan:             plan,
					binlogIO:         mock_util.NewMockBinlogIO(t),
					currentTime:      time.Now(),
					compactionParams: params,
				}
				out, e := task.mergeSortMultipleSegments(ctx, &compactionTextIndexes{})
				err = e
				require.Empty(t, out)
			case "sort":
				plan.Type = datapb.CompactionType_SortCompaction
				task := NewSortCompactionTask(ctx, mocks.NewChunkManager(t), plan, params, []int64{100})
				defer task.cancel()
				out, e := task.sortSegment(ctx, nil)
				err = e
				require.Nil(t, out)
			default:
				plan.Type = datapb.CompactionType_BumpSchemaVersionCompaction
				task := NewBumpSchemaVersionCompactionTask(ctx, mocks.NewChunkManager(t), plan, params)
				defer task.cancel()
				out, e := task.runFullSchemaRewrite(existing)
				err = e
				require.Nil(t, out)
			}
			require.ErrorIs(t, err, errBumpUTInjected)
			if mode != "merge" {
				require.Equal(t, 1, sink.aborts)
			}
			if mode == "write" {
				require.Equal(t, 1, writes)
			} else {
				require.Zero(t, writes)
			}
		})
	}
}

func TestDeltaAdditiveGuard(t *testing.T) {
	ctx := context.Background()
	task := &bumpSchemaVersionCompactionTask{plan: &datapb.CompactionPlan{Schema: &schemapb.CollectionSchema{}}}
	got, err := task.additiveUpdates(ctx, nil, nil, nil, 1024)
	require.NoError(t, err)
	require.Nil(t, got)
	got, err = task.additiveUpdates(ctx, nil, nil, []int64{102}, 1024)
	require.Error(t, err)
	require.Nil(t, got)
}

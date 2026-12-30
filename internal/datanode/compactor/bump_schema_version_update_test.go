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
	"path/filepath"
	"reflect"
	"sync"
	"testing"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storage/deltacodec"
	"github.com/milvus-io/milvus/internal/storagecommon"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/analyzer"
	"github.com/milvus-io/milvus/internal/util/function"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type additiveUpdateOutput struct{ packed.WriterOutput }

func (*additiveUpdateOutput) Destroy() {}

func (*additiveUpdateOutput) ColumnGroupEntries() ([]packed.ColumnGroupEntry, error) {
	return []packed.ColumnGroupEntry{{Columns: []string{"103"}, Format: "parquet", Files: []packed.ColumnGroupFileEntry{{Path: "mh.parquet", EndIndex: 6}}}}, nil
}

type additiveUpdateSink struct {
	faultBatchWriter
	visit func(r storage.Record) error
}

func (w *additiveUpdateSink) Write(r storage.Record) error { w.writes++; return w.visit(r) }

func (w *additiveUpdateSink) Close() (packed.WriterOutput, error) {
	w.closes++
	return &additiveUpdateOutput{}, nil
}

func TestBumpSchemaVersionAdditiveUpdates(t *testing.T) {
	paramtable.Init()
	defer mockey.Mock(analyzer.NewAnalyzer).Return(nil, nil).Build().UnPatch()
	for _, tc := range []string{"attached", "commit", "missing-input", "truncated", "missing-ts", "irrelevant", "write-failed", "cancel", "read-failed", "no-delta"} {
		t.Run(tc, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: t.TempDir()}
			schema := replayFunctionSchema()
			seg := &datapb.CompactionSegmentBinlogs{
				SegmentID:       17,
				CollectionID:    1,
				PartitionID:     1,
				InsertChannel:   "v",
				Manifest:        "source",
				StorageVersion:  storage.StorageV3,
				CommitTimestamp: 120,
			}
			plan := &datapb.CompactionPlan{
				Type:                datapb.CompactionType_BumpSchemaVersionCompaction,
				Schema:              schema,
				Channel:             "v",
				SegmentBinlogs:      []*datapb.CompactionSegmentBinlogs{seg},
				TotalRows:           6,
				ReadBasisBytes:      96,
				MaxSize:             1 << 20,
				PreAllocatedLogIDs:  &datapb.IDRange{Begin: 11, End: 111},
				EnableManifestDelta: true,
				CollectionTtl:       1,
			}
			params := compaction.GenParams()
			params.StorageConfig = cfg
			params.StorageVersion = storage.StorageV3
			expected := []string{"world", "", "world", "hello", "hello", "hello"}
			if tc == "commit" {
				seg.CommitTimestamp = 160
			}
			if tc == "commit" || tc == "irrelevant" || tc == "no-delta" {
				expected = []string{"hello", "hello", "hello", "hello", "hello", "hello"}
			}
			existing := collectionSchemaFields(schema)
			delete(existing, 103)
			if tc == "missing-input" {
				delete(existing, 102)
			}
			if tc == "missing-ts" {
				delete(existing, 1)
			}
			defer mockey.Mock(packed.GetManifestFieldIDs).Return(existing, nil).Build().UnPatch()
			orig := proto.Clone(plan)
			var files []*datapb.Binlog
			layout := deltacodec.Layout{
				CollectionID: 1,
				PartitionID:  1,
				VChannel:     "v",
				PKType:       schemapb.DataType_Int64,
				Fields:       []deltacodec.Field{{ID: 101, Type: schemapb.DataType_Int64, Nullable: true}, {ID: 102, Type: schemapb.DataType_VarChar, Nullable: true}},
			}
			write := func(file string, rows ...deltacodec.Row) {
				path := filepath.Join(cfg.RootPath, file)
				_, err := storage.WriteMutationDeltaBinlog(ctx, path, storage.MutationDelta{Layout: layout, Rows: rows}, cfg, nil)
				require.NoError(t, err)
				files = append(files, &datapb.Binlog{LogPath: path, EntriesNum: int64(len(rows))})
			}
			if tc != "no-delta" {
				if tc != "irrelevant" {
					write("new", replayTestRow(150, []int64{1, 3, 4}, replayTextAssignment("world"), replayTestAge(20)), replayTestRow(155, []int64{2}, replayTestNull(102)))
					write("old", replayTestRow(125, []int64{1}, replayTextAssignment("old")), replayTestRow(120, []int64{5}, replayTextAssignment("early")))
				}
				write("age", replayTestRow(200, []int64{6}, replayTestAge(44)))
				if tc == "truncated" {
					files[0].EntriesNum++
				}
				path := filepath.Join(cfg.RootPath, "delete")
				w, err := storage.NewDeltalogWriter(ctx, 1, 1, 17, 10, schemapb.DataType_Int64, path, storage.WithVersion(storage.StorageV2), storage.WithStorageConfig(cfg))
				require.NoError(t, err)
				rec, _, _, err := storage.BuildDeleteRecord([]storage.PrimaryKey{storage.NewInt64PrimaryKey(3)}, []uint64{190})
				require.NoError(t, err)
				require.NoError(t, w.Write(rec))
				rec.Release()
				require.NoError(t, w.Close())
				files = append(files, &datapb.Binlog{LogPath: path, EntriesNum: 1})
			}
			defer mockey.Mock(packed.GetDeltaLogsFromManifestWithExtfs).Return([]*datapb.FieldBinlog{{Binlogs: files}}, nil).Build().UnPatch()
			src := &materializerTestRecord{
				len:     6,
				columns: map[int64]arrow.Array{0: replayTestInt(11, 12, 13, 14, 15, 16), 102: replayTestStr("hello", "hello", "hello", "hello", "hello", "hello")},
			}
			active := tc != "irrelevant" && tc != "no-delta" && tc != "commit"
			if active {
				src.columns[0].Release()
				delete(src.columns, 0)
				src.columns[100] = replayTestInt(1, 2, 3, 4, 5, 6)
				src.columns[1] = replayTestInt(100, 100, 100, 150, 100, 100)
			}
			defer releaseArrowArrays(src.columns)
			opened := false
			if tc == "read-failed" {
				defer mockey.Mock((*replayTestReader).Next).Return(nil, errBumpUTInjected).Build().UnPatch()
			}
			defer mockey.Mock(newCompactionSegmentRecordReaderWithFields).To(func(_ context.Context, _ *datapb.CompactionSegmentBinlogs, s *schemapb.CollectionSchema, _ *indexpb.StorageConfig, _ map[int64]struct{}, _ ...storage.RwOption) (storage.RecordReader, map[int64]struct{}, error) {
				opened = true
				require.Equal(t, !active, typeutil.GetField(s, 0) != nil)
				require.Equal(t, active, typeutil.GetField(s, 100) != nil)
				require.Equal(t, active, typeutil.GetField(s, 1) != nil)
				require.Nil(t, typeutil.GetField(s, 101))
				require.Nil(t, typeutil.GetField(s, 103))
				return &replayTestReader{r: src}, existing, nil
			}).Build().UnPatch()
			var seen int
			sink := &additiveUpdateSink{visit: func(r storage.Record) error {
				for i := 0; i < r.Len(); i++ {
					if active {
						require.EqualValues(t, 1+seen, r.Column(100).(*array.Int64).Value(i))
					} else {
						require.EqualValues(t, 11+seen, r.Column(0).(*array.Int64).Value(i))
					}
					require.Equal(t, "hello", r.Column(102).(*array.String).Value(i))
					require.Equal(t, replayMinHash(t, schema, expected[seen]), r.Column(103).(*array.FixedSizeBinary).Value(i), "row %d", seen)
					seen++
				}
				if tc == "write-failed" && seen > 1 {
					return errBumpUTInjected
				}
				if tc == "cancel" {
					cancel()
				}
				return nil
			}}
			defer mockey.Mock((*bumpSchemaVersionCompactionTask).setupWriter).To(func(_ *bumpSchemaVersionCompactionTask, fields []*schemapb.FieldSchema, _ *datapb.CompactionSegmentBinlogs, _ int64) (*bumpSchemaVersionWriterResult, error) {
				groups := []storagecommon.ColumnGroup{}
				for i, f := range fields {
					require.True(t, f.FieldID == 103 || (f.FieldID == 102 && tc == "missing-input"))
					groups = append(groups, storagecommon.ColumnGroup{GroupID: f.FieldID, Fields: []int64{f.FieldID}, Columns: []int{i}})
				}
				return &bumpSchemaVersionWriterResult{writer: sink, columnGroups: groups, storageVersion: storage.StorageV3, baseManifest: "source"}, nil
			}).Build().UnPatch()
			task := NewBumpSchemaVersionCompactionTask(ctx, mocks.NewChunkManager(t), plan, params)
			defer task.cancel()
			result, err := task.Compact()
			require.True(t, proto.Equal(orig, plan))
			if tc == "truncated" || tc == "missing-ts" {
				require.ErrorIs(t, err, merr.ErrDataIntegrity)
				require.False(t, opened)
				require.Nil(t, result)
				return
			}
			if tc == "read-failed" {
				require.True(t, opened)
				require.ErrorIs(t, err, errBumpUTInjected)
				require.Nil(t, result)
				require.Zero(t, sink.writes)
				require.Equal(t, 1, sink.aborts)
				require.Zero(t, sink.closes)
				return
			}
			if tc == "write-failed" || tc == "cancel" {
				if tc == "cancel" {
					require.ErrorIs(t, err, context.Canceled)
				} else {
					require.True(t, errors.Is(err, errBumpUTInjected))
				}
				require.Nil(t, result)
				require.Equal(t, 1, sink.aborts)
				require.Zero(t, sink.closes)
				return
			}
			require.NoError(t, err)
			require.Equal(t, 6, seen)
			require.Equal(t, 0, sink.aborts)
			require.Equal(t, 1, sink.closes)
			if active {
				require.Greater(t, sink.writes, 1)
			} else {
				require.Equal(t, 1, sink.writes)
			}
			target := result.Segments[0]
			require.EqualValues(t, 17, target.SegmentID)
			require.EqualValues(t, 6, target.NumOfRows)
			require.Equal(t, "source", target.BaseManifest)
			require.NotNil(t, target.ManifestDelta)
			require.Empty(t, target.Deltalogs)
			require.Empty(t, target.Manifest)
			if tc != "missing-input" {
				require.Len(t, target.InsertLogs, 1)
				require.EqualValues(t, 103, target.InsertLogs[0].FieldID)
			}
		})
	}
}

func TestBumpAdditiveUpdateEligibility(t *testing.T) {
	s := replayFunctionSchema()
	orig := proto.Clone(s)
	projection := newUpdateProjection(s)
	const num = 80
	var ptrs [num]uintptr
	var outputs [num]*mixDeltas
	var errs [num]error
	var wg sync.WaitGroup
	for i := range num {
		wg.Add(1)
		go func() {
			defer wg.Done()
			d := &mixDeltas{schema: s, projection: projection, pkField: s.Fields[0]}
			outputs[i] = d
			errs[i] = d.addUpdates(storage.MutationDelta{
				Layout: deltacodec.Layout{Fields: []deltacodec.Field{{ID: 101}, {ID: 102}}},
				Rows:   []deltacodec.Row{replayTestRow(150, []int64{1}, replayTestAge(int64(i)), replayTextAssignment("x"))},
			})
			ptrs[i] = reflect.ValueOf(d.projection.fields()).Pointer()
		}()
	}
	wg.Wait()
	for i := range num {
		require.NoError(t, errs[i])
		require.Equal(t, ptrs[0], ptrs[i])
		require.Same(t, projection.decoder, outputs[i].projection.decoder)
		require.EqualValues(t, i, outputs[i].updates[int64(1)][101].literal.GetScalarValue().GetLongData())
	}
	require.True(t, proto.Equal(orig, s))
	require.NotContains(t, projection.fields(), int64(100))
	require.NotContains(t, projection.fields(), int64(103))
	require.Contains(t, projection.fields(), int64(102))
}

func TestBumpAdditiveImplicitBM25Input(t *testing.T) {
	paramtable.Init()
	defer mockey.Mock(analyzer.NewAnalyzer).To(func(param, extra string) (analyzer.Analyzer, error) {
		if param == "{}" {
			return replayTokenizer("default"), nil
		}
		require.Equal(t, "{\"type\":\"english\"}", param)
		return replayTokenizer("other"), nil
	}).Build().UnPatch()
	s, fn, in, _ := materializerBM25Schema()
	in.TypeParams = []*commonpb.KeyValuePair{
		{Key: "enable_analyzer", Value: "true"},
		{Key: "multi_analyzer_params", Value: "{\"by_field\":\"lang\",\"analyzers\":{\"default\":{},\"other\":{\"type\":\"english\"}}}"},
	}
	s.Fields = append(s.Fields, &schemapb.FieldSchema{Name: "lang", FieldID: 102, DataType: schemapb.DataType_VarChar})
	s.Fields = append(s.Fields, &schemapb.FieldSchema{FieldID: 103, Name: "pk", IsPrimaryKey: true, DataType: schemapb.DataType_Int64}, &schemapb.FieldSchema{FieldID: 1, Name: "Timestamp", DataType: schemapb.DataType_Int64})
	data := []string{"hello", "hello", "world", "hello", ""}
	selector := []string{"default", "other", "default", "other", "default"}
	direct, err := function.NewFunctionRunner(s, fn)
	require.NoError(t, err)
	defer direct.Close()
	output, err := direct.BatchRun(data, selector)
	require.NoError(t, err)
	expected := output[0].(*schemapb.SparseFloatArray).Contents
	require.NotEqual(t, expected[0], expected[1])
	ctx := t.Context()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: t.TempDir()}
	seg := &datapb.CompactionSegmentBinlogs{
		SegmentID:      17,
		CollectionID:   1,
		PartitionID:    1,
		InsertChannel:  "v",
		Manifest:       "source",
		StorageVersion: storage.StorageV3,
	}
	plan := &datapb.CompactionPlan{Schema: s, SegmentBinlogs: []*datapb.CompactionSegmentBinlogs{seg}, Channel: "v", EnableManifestDelta: true}
	params := compaction.GenParams()
	params.StorageConfig = cfg
	params.StorageVersion = storage.StorageV3
	task := NewBumpSchemaVersionCompactionTask(ctx, mocks.NewChunkManager(t), plan, params)
	defer task.cancel()
	path := filepath.Join(cfg.RootPath, "lang")
	layout := deltacodec.Layout{
		CollectionID: 1,
		PartitionID:  1,
		VChannel:     "v",
		PKType:       schemapb.DataType_Int64,
		Fields:       []deltacodec.Field{{ID: 102, Type: schemapb.DataType_VarChar}},
	}
	_, err = storage.WriteMutationDeltaBinlog(ctx, path, storage.MutationDelta{Layout: layout, Rows: []deltacodec.Row{replayTestRow(150, []int64{2, 4, 5}, replayTextAssignment("other"))}}, cfg, nil)
	require.NoError(t, err)
	defer mockey.Mock(packed.GetDeltaLogsFromManifestWithExtfs).Return([]*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogPath: path, EntriesNum: 1}}}}, nil).Build().UnPatch()
	existing := collectionSchemaFields(s)
	delete(existing, 101)
	diff := &schemaBumpPhysicalDiff{existingFields: existing, missingFunctions: s.Functions, missingOutputFields: []*schemapb.FieldSchema{s.Fields[1]}}
	input, ids, err := task.additiveReadSchema(diff)
	require.NoError(t, err)
	require.ElementsMatch(t, []int64{100, 102}, ids)
	d, err := task.additiveUpdates(ctx, diff, input, ids, 1<<20)
	require.NoError(t, err)
	require.NotNil(t, d)
	require.Len(t, input.Fields, 4)
	m, err := NewRecordMaterializer(s, s.Functions, existing)
	require.NoError(t, err)
	defer m.Close()
	src := &materializerTestRecord{
		len: 5,
		columns: map[int64]arrow.Array{
			1:   replayTestInt(1, 1, 1, 1, 150),
			100: newStringArray(t, data),
			102: replayTestStr("default", "default", "default", "default", "default"),
			103: replayTestInt(1, 2, 3, 4, 5),
		},
	}
	defer releaseArrowArrays(src.columns)
	b := updateBatch{base: src, materializer: m}
	got, want := storage.NewBM25Stats(), storage.NewBM25Stats()
	compare := newBinaryArray(t, expected)
	defer compare.Release()
	_, err = appendBM25StatsFromArrowArray(want, compare)
	require.NoError(t, err)
	i := 0
	for b.base != nil {
		r, err := b.next(d, 48, false)
		require.NoError(t, err)
		_, err = appendBM25StatsFromArrowArray(got, r.Column(101))
		require.NoError(t, err)
		for j := 0; j < r.Len(); j++ {
			require.Equal(t, "default", r.Column(102).(*array.String).Value(j))
			require.Equal(t, string(expected[i]), string(r.Column(101).(*array.Binary).Value(j)))
			i++
		}
		cleanupMaterializedRecord(r)
	}
	require.Equal(t, 5, i)
	require.Equal(t, want, got)
}

func TestAdditiveUpdateProjection(t *testing.T) {
	s := replayTestSchema()
	d := &mixDeltas{schema: s, projection: newUpdateProjection(s)}
	d.projection.additiveInputs = typeutil.NewSet[int64](101)
	row := replayTestRow(10, []int64{42}, replayTestNull(102))
	b := storage.MutationDelta{Layout: deltacodec.Layout{Fields: []deltacodec.Field{{ID: 102}}}, Rows: []deltacodec.Row{row}}
	require.NoError(t, d.addUpdates(b))
	require.Empty(t, d.updates)
	b.Layout.Fields = append(b.Layout.Fields, deltacodec.Field{ID: 100})
	require.ErrorContains(t, d.addUpdates(b), "cannot apply UPDATE")
	b.Layout.Fields[1].ID = 101
	a, c := replayTestAge(36), replayTestAge(55)
	b.Rows = append(b.Rows, replayTestRow(15, []int64{1, 2}, row.Assignments[0], a), row, replayTestRow(25, []int64{3}, c))
	require.NoError(t, d.addUpdates(b))
	require.Len(t, b.Rows[1].Assignments, 2)
	require.Same(t, row.Assignments[0], b.Rows[1].Assignments[0])
	require.Len(t, d.updates, 3)
	require.Len(t, d.updates[int64(1)], 1)
	require.Same(t, d.updates[int64(1)][101], d.updates[int64(2)][101])
	require.Same(t, a.GetLiteral(), d.updates[int64(1)][101].literal)
	require.Same(t, c.GetLiteral(), d.updates[int64(3)][101].literal)
	require.EqualValues(t, 15, d.updates[int64(1)][101].ts)
	require.NoError(t, d.addUpdates(b))
	b.Rows = []deltacodec.Row{replayTestRow(25, []int64{3}, a)}
	require.ErrorContains(t, d.addUpdates(b), "conflicting UPDATEs")
}

func TestAdditiveUpdateUnrelatedFields(t *testing.T) {
	s := replayTestSchema()
	d := &mixDeltas{schema: s, projection: newUpdateProjection(s)}
	d.projection.additiveInputs = typeutil.NewSet[int64](101)
	b := storage.MutationDelta{Layout: deltacodec.Layout{Fields: []deltacodec.Field{{ID: 101}, {ID: 102}}}}
	for i := range 1000 {
		b.Rows = append(b.Rows, replayTestRow(10, []int64{int64(i)}, replayTestNull(102)))
	}
	var err error
	n := testing.AllocsPerRun(5, func() {
		err = d.addUpdates(b)
	})
	require.NoError(t, err)

	require.Less(t, n, 5.0)
	require.Empty(t, d.updates)
}

type borrowedUpdateRecord struct {
	storage.Record
	cleanups, references int
}

func (r *borrowedUpdateRecord) cleanupDerived() { r.cleanups++ }

func (r *borrowedUpdateRecord) Retain() { r.references++ }

func (r *borrowedUpdateRecord) Release() { r.references-- }

func TestUpdateReplayBorrowedRecord(t *testing.T) {
	s := replayTestSchema()
	for _, ts := range []uint64{0, 120} {
		for _, withUpdates := range []bool{false, true} {
			for _, failure := range []error{nil, errors.New("injected")} {
				d := &mixDeltas{schema: s, projection: newUpdateProjection(s), pkField: s.Fields[0], commitTS: ts}
				if withUpdates {
					d.updates = map[any]map[int64]*cellUpdate{int64(88): {101: {ts: 200}}}
				}
				in := &borrowedUpdateRecord{Record: replayTestBase(t)}
				calls := 0
				w := &updateRecordWriter{ctx: t.Context(), deltas: d, limit: 1 << 20, RecordWriter: &replayTestSink{onWrite: func(r storage.Record) error {
					calls++
					require.Equal(t, in.Len(), r.Len())
					expected := int64(ts)
					if ts == 0 {
						expected = 100
					}
					require.Equal(t, expected, r.Column(1).(*array.Int64).Value(0))
					return failure
				}}}
				require.ErrorIs(t, w.Write(in), failure)
				require.Equal(t, 1, calls)
				require.Zero(t, in.references)
				require.Zerof(t, in.cleanups, "updates=%v ts=%d err=%v", withUpdates, ts, failure)
			}
		}
	}
}

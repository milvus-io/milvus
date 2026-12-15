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
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/analyzer"
	"github.com/milvus-io/milvus/internal/util/analyzer/interfaces"
	"github.com/milvus-io/milvus/internal/util/function"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func replayFunctionSchema() *schemapb.CollectionSchema {
	s := replayTestSchema()
	s.Fields = append(s.Fields, &schemapb.FieldSchema{
		Name:             "mh",
		FieldID:          103,
		DataType:         schemapb.DataType_BinaryVector,
		IsFunctionOutput: true,
		TypeParams:       []*commonpb.KeyValuePair{{Key: "dim", Value: "128"}},
	})
	s.Functions = []*schemapb.FunctionSchema{
		{
			Name:             "minhash",
			Type:             schemapb.FunctionType_MinHash,
			InputFieldIds:    []int64{102},
			InputFieldNames:  []string{"name"},
			OutputFieldIds:   []int64{103},
			OutputFieldNames: []string{"mh"},
			Params:           []*commonpb.KeyValuePair{{Key: "num_hashes", Value: "4"}, {Key: "shingle_size", Value: "1"}, {Key: "token_level", Value: "char"}},
		},
	}
	return s
}

func replayMinHash(t *testing.T, s *schemapb.CollectionSchema, text string) []byte {
	r, err := function.NewFunctionRunner(s, s.Functions[0])
	require.NoError(t, err)
	defer r.Close()
	out, err := r.BatchRun([]string{text})
	require.NoError(t, err)
	return out[0].(*schemapb.FieldData).GetVectors().GetBinaryVector()
}

func TestReplayMinHash(t *testing.T) {
	defer mockey.Mock(analyzer.NewAnalyzer).Return(nil, nil).Build().UnPatch()
	s := replayFunctionSchema()
	a, b := replayMinHash(t, s, "hello"), replayMinHash(t, s, "world")
	require.NotEqual(t, a, b)
	require.Len(t, a, 16)
}

func replayTextAssignment(text string) *messagespb.UpdateAssignment {
	return &messagespb.UpdateAssignment{
		FieldId: 102,
		Literal: &schemapb.UpdateLiteral{
			Value: &schemapb.UpdateLiteral_ScalarValue{ScalarValue: &schemapb.ValueField{Data: &schemapb.ValueField_StringData{StringData: text}}},
		},
	}
}

func TestReplayBeforeFunctionMaterialization(t *testing.T) {
	paramtable.Init()
	defer mockey.Mock(analyzer.NewAnalyzer).Return(nil, nil).Build().UnPatch()
	for _, kind := range []string{"mergeSplit", "mergeSort", "sort", "bump"} {
		for _, present := range []bool{false, true} {
			label := "missing"
			if present {
				label = "existing"
			}
			t.Run(kind+"/"+label, func(t *testing.T) {
				ctx := t.Context()
				cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: t.TempDir()}
				schema := replayFunctionSchema()
				require.True(t, typeutil.PKUpdateFieldRestriction(schema)(schema.Fields[2]))
				require.False(t, replayFieldRestriction(schema)(schema.Fields[2]))
				require.True(t, replayFieldRestriction(schema)(schema.Fields[5]))
				require.True(t, typeutil.PKUpdateFieldRestriction(schema)(schema.Fields[2]))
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
					Schema:                 schema,
					Channel:                "v",
					SegmentBinlogs:         []*datapb.CompactionSegmentBinlogs{seg},
					TotalRows:              6,
					ReadBasisBytes:         128,
					MaxSize:                1 << 20,
					PreAllocatedLogIDs:     &datapb.IDRange{Begin: 11, End: 111},
					PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 99, End: 103},
				}
				params := compaction.GenParams()
				params.StorageConfig = cfg
				params.BinLogMaxSize = 64 << 20
				params.StorageVersion = storage.StorageV3
				upd := filepath.Join(cfg.RootPath, "upd")
				layout := deltacodec.Layout{
					CollectionID: 1,
					PartitionID:  1,
					VChannel:     "v",
					PKType:       schemapb.DataType_Int64,
					Fields:       []deltacodec.Field{{ID: 102, Type: schemapb.DataType_VarChar, Nullable: true}},
				}
				_, err := storage.WriteMutationDeltaBinlog(ctx, upd, storage.MutationDelta{Layout: layout, Rows: []deltacodec.Row{
					replayTestRow(150, []int64{1, 3, 4, 6}, replayTextAssignment("world")), replayTestRow(155, []int64{2}, replayTestNull(102)), replayTestRow(110, []int64{5}, replayTextAssignment("early")),
				}}, cfg, nil)
				require.NoError(t, err)
				files := []*datapb.Binlog{}
				writeDeletes := func(name string, ts uint64) {
					path := filepath.Join(cfg.RootPath, name)
					w, err := storage.NewDeltalogWriter(ctx, 1, 1, 17, 10, schemapb.DataType_Int64, path, storage.WithVersion(storage.StorageV2), storage.WithStorageConfig(cfg))
					require.NoError(t, err)
					r, _, _, err := storage.BuildDeleteRecord([]storage.PrimaryKey{storage.NewInt64PrimaryKey(3)}, []uint64{ts})
					require.NoError(t, err)
					require.NoError(t, w.Write(r))
					r.Release()
					require.NoError(t, w.Close())
					files = append(files, &datapb.Binlog{LogPath: path, EntriesNum: 1})
				}
				writeDeletes("d1", 190)
				files = append(files, &datapb.Binlog{LogPath: "placeholder"}, &datapb.Binlog{LogPath: upd, EntriesNum: 3})
				writeDeletes("d2", 85)
				defer mockey.Mock(packed.GetDeltaLogsFromManifestWithExtfs).Return([]*datapb.FieldBinlog{{Binlogs: files}}, nil).Build().UnPatch()
				ids := []int64{1, 2, 3, 4, 5, 6}
				times := []int64{100, 100, 100, 150, 100, 100}
				if kind == "sort" {
					ids = []int64{6, 5, 4, 3, 2, 1}
					times = []int64{100, 100, 150, 100, 100, 100}
				}
				src := &materializerTestRecord{
					len: 6,
					columns: map[int64]arrow.Array{
						100: replayTestInt(ids...),
						101: replayTestInt(1, 2, 3, 4, 5, 6),
						102: replayTestStr("hello", "hello", "hello", "hello", "hello", "hello"),
						1:   replayTestInt(times...),
						0:   replayTestInt(ids...),
					},
				}
				defer releaseArrowArrays(src.columns)
				existing := collectionSchemaFields(schema)
				if present {
					b := array.NewFixedSizeBinaryBuilder(memory.DefaultAllocator, &arrow.FixedSizeBinaryType{ByteWidth: 16})
					for _, id := range ids {
						v := replayMinHash(t, schema, "hello")
						if id == 5 {
							v = make([]byte, 16)
						}
						b.Append(v)
					}
					src.columns[103] = b.NewArray()
					b.Release()
				} else {
					delete(existing, 103)
				}
				defer mockey.Mock(newTextDecodedCompactionSegmentRecordReader).To(func(context.Context, *datapb.CompactionSegmentBinlogs, *schemapb.CollectionSchema, *indexpb.StorageConfig, []packed.TextColumnConfig, ...storage.RwOption) (storage.RecordReader, map[int64]struct{}, error) {
					return &replayTestReader{r: src}, existing, nil
				}).Build().UnPatch()
				defer mockey.Mock(newCompactionSegmentRecordReaderWithFields).To(func(context.Context, *datapb.CompactionSegmentBinlogs, *schemapb.CollectionSchema, *indexpb.StorageConfig, map[int64]struct{}, ...storage.RwOption) (storage.RecordReader, map[int64]struct{}, error) {
					return &replayTestReader{r: src}, existing, nil
				}).Build().UnPatch()
				var seen []int64
				check := func(r storage.Record) error {
					for i := range r.Len() {
						pk := r.Column(100).(*array.Int64).Value(i)
						seen = append(seen, pk)
						value := r.Column(102).(*array.String)
						text := "hello"
						if pk == 1 || pk == 6 {
							text = "world"
						}
						if pk == 2 {
							text = ""
							require.True(t, value.IsNull(i))
						} else {
							require.Equal(t, text, value.Value(i))
						}
						expected := replayMinHash(t, schema, text)
						if present && pk == 5 {
							expected = make([]byte, 16)
						}
						require.Equal(t, expected, r.Column(103).(*array.FixedSizeBinary).Value(i), "pk %d", pk)
					}
					return nil
				}
				if kind == "sort" || kind == "bump" {
					defer mockey.Mock(storage.NewBinlogRecordWriter).Return(&replayTestSink{onWrite: check}, nil).Build().UnPatch()
					cm := mocks.NewChunkManager(t)
					var result *datapb.CompactionPlanResult
					if kind == "sort" {
						plan.Type = datapb.CompactionType_SortCompaction
						task := NewSortCompactionTask(ctx, cm, plan, params, []int64{100})
						defer task.cancel()
						result, err = task.sortSegment(ctx, nil)
					} else {
						plan.Type = datapb.CompactionType_BumpSchemaVersionCompaction
						task := NewBumpSchemaVersionCompactionTask(ctx, cm, plan, params)
						defer task.cancel()
						result, err = task.runFullSchemaRewrite(existing)
					}
					require.NoError(t, err)
					require.Empty(t, result.Segments[0].GetDeltalogs())
					require.EqualValues(t, 5, result.Segments[0].NumOfRows)
				} else {
					defer mockey.Mock((*MultiSegmentWriter).write).To(func(_ *MultiSegmentWriter, r storage.Record, _ onSegmentWrite) error { return check(r) }).Build().UnPatch()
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
					if kind == "mergeSort" {
						_, err = task.mergeSortMultipleSegments(ctx, &compactionTextIndexes{})
					} else {
						_, err = task.mergeSplit(ctx)
					}
					require.NoError(t, err)
				}
				require.Equal(t, []int64{1, 2, 4, 5, 6}, seen)
			})
		}
	}
}

func TestReplayFunctionWithoutChanges(t *testing.T) {
	defer mockey.Mock(analyzer.NewAnalyzer).Return(nil, nil).Build().UnPatch()
	s := replayFunctionSchema()
	expected := replayMinHash(t, s, "x")
	s.Functions[0].Params = s.Functions[0].Params[1:]
	existing := collectionSchemaFields(s)
	delete(existing, 103)
	m, err := NewRecordMaterializer(s, s.Functions, existing)
	require.NoError(t, err)
	defer m.Close()
	require.Len(t, s.Functions[0].Params, 2)
	writes := 0
	w := &updateRecordWriter{ctx: t.Context(), materializer: m, deltas: &mixDeltas{}, RecordWriter: &replayTestSink{onWrite: func(r storage.Record) error {
		require.Equal(t, expected, r.Column(103).(*array.FixedSizeBinary).Value(0))
		writes++
		return nil
	}}}
	require.NoError(t, w.Write(replayTestBase(t)))
	require.Equal(t, 1, writes)
}

func TestReplayFunctionInputRestrictions(t *testing.T) {
	s := replayFunctionSchema()
	f := s.Fields[2]
	for _, j := range []int{0, 3, 4, 5} {
		require.True(t, replayFieldRestriction(s)(s.Fields[j]))
	}
	require.False(t, replayFieldRestriction(s)(f))
	f.IsPartitionKey = true
	require.True(t, replayFieldRestriction(s)(f))
	f.IsPartitionKey = false
	s.Functions = append(s.Functions, &schemapb.FunctionSchema{Type: schemapb.FunctionType_TextEmbedding, InputFieldIds: []int64{102}})
	require.True(t, replayFieldRestriction(s)(f))
}

type replayTokenizer string

type replayTokenStream struct {
	interfaces.TokenStream
	done  bool
	token string
}

func (s *replayTokenStream) Advance() bool {
	if s.done {
		return false
	}
	s.done = true
	return true
}

func (s *replayTokenStream) Token() string { return s.token }

func (s *replayTokenStream) Destroy() {}

func (tk replayTokenizer) NewTokenStream(text string) (interfaces.TokenStream, error) {
	return &replayTokenStream{token: string(tk) + "/" + text}, nil
}

func (tk replayTokenizer) Clone() (interfaces.Analyzer, error) { return tk, nil }

func (tk replayTokenizer) Destroy() {}

func TestReplayBM25AgainstRunner(t *testing.T) {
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
	data := []string{"hello", "hello", "world", "hello", ""}
	selector := []string{"default", "other", "default", "other", "default"}
	direct, err := function.NewFunctionRunner(s, fn)
	require.NoError(t, err)
	defer direct.Close()
	output, err := direct.BatchRun(data, selector)
	require.NoError(t, err)
	expected := output[0].(*schemapb.SparseFloatArray).Contents
	require.NotEqual(t, expected[0], expected[1])
	src := &materializerTestRecord{
		len: 5,
		columns: map[int64]arrow.Array{
			100: newNullableStringArray(t, data, []bool{true, true, true, true, false}),
			101: newBinaryArray(t, [][]byte{expected[0], expected[0], expected[0], expected[0], expected[0]}),
			102: newStringArray(t, selector),
		},
	}
	defer releaseArrowArrays(src.columns)
	m, err := NewRecordMaterializer(s, s.Functions, collectionSchemaFields(s))
	require.NoError(t, err)
	defer m.Close()
	rec := &materializedRecord{base: src, computed: map[int64]arrow.Array{}}
	defer rec.cleanupDerived()
	changes := map[int64]columnChanges{}
	for id, rows := range map[int64][]int{100: {2, 3, 4}, 102: {1, 3}} {
		c := columnChanges{}
		for _, i := range rows {
			c.values = append(c.values, typeutil.NewPair(i, (*schemapb.UpdateLiteral)(nil)))
		}
		changes[id] = c
	}
	require.NoError(t, m.refreshOutputs(rec, changes))

	for i, want := range expected {
		require.Equal(t, string(want), string(rec.Column(101).(*array.Binary).Value(i)))
	}
}

func TestReplayOverlappingFunctionInputs(t *testing.T) {
	s, fn, in, out := materializerBM25Schema()
	in.TypeParams = []*commonpb.KeyValuePair{{Key: "enable_analyzer", Value: "true"}, {Key: "multi_analyzer_params", Value: "{\"by_field\":\"lang\"}"}}
	in.Nullable = true
	in.DefaultValue = &schemapb.ValueField{Data: &schemapb.ValueField_StringData{StringData: "unexpected"}}
	lang := &schemapb.FieldSchema{FieldID: 102, Name: "lang", DataType: schemapb.DataType_VarChar}
	out2 := &schemapb.FieldSchema{FieldID: 103, Name: "sparse2", DataType: out.DataType}
	s.Fields = append(s.Fields, lang, out2)
	fn.OutputFieldIds = append(fn.OutputFieldIds, 103)
	m, err := NewRecordMaterializer(s, s.Functions, collectionSchemaFields(s))
	require.NoError(t, err)
	require.Len(t, m.refresh, 1)
	r := func(id uint32) []byte { return typeutil.CreateSparseFloatRow([]uint32{id}, []float32{1}) }
	rnr := &materializerTestFunctionRunner{schema: fn, inputFields: []*schemapb.FieldSchema{in, lang}, outputFields: []*schemapb.FieldSchema{out, out2}, outputs: []any{
		&schemapb.SparseFloatArray{Dim: 16, Contents: [][]byte{r(5), r(6), r(7)}},
		&schemapb.SparseFloatArray{Dim: 16, Contents: [][]byte{r(8), r(9), r(10)}},
	}}
	mat, err := newBM25FunctionMaterializer(s, rnr, []int{0, 1}, true)
	require.NoError(t, err)
	m.refresh[0].mat = mat
	src := &materializerTestRecord{len: 5, columns: map[int64]arrow.Array{
		100: newNullableStringArray(t, []string{"A", "B", "C", "D", "E"}, []bool{true, true, true, false, true}),
		101: newBinaryArray(t, [][]byte{r(0), r(1), r(2), r(3), r(4)}),
		102: replayTestStr("aa", "bb", "cc", "dd", "ee"),
		103: newBinaryArray(t, [][]byte{r(0), r(1), r(2), r(3), r(4)}),
	}}
	defer releaseArrowArrays(src.columns)
	rec := &materializedRecord{base: src, computed: map[int64]arrow.Array{}}
	defer rec.cleanupDerived()
	changed := func(rows ...int) columnChanges {
		c := columnChanges{}
		for _, row := range rows {
			c.values = append(c.values, typeutil.NewPair(row, (*schemapb.UpdateLiteral)(nil)))
		}
		return c
	}
	changes := map[int64]columnChanges{100: changed(2, 3), 102: changed(1, 2)}
	require.NoError(t, m.refreshOutputs(rec, changes))
	require.Equal(t, []any{[]string{"B", "C", ""}, []string{"bb", "cc", "dd"}}, rnr.inputs)
	for id, vals := range map[int64][]uint32{101: {0, 5, 6, 7, 4}, 103: {0, 8, 9, 10, 4}} {
		for i, v := range vals {
			require.Equal(t, r(v), rec.Column(id).(*array.Binary).Value(i))
		}
	}
	rnr.err = errors.New("runner failed")
	require.NoError(t, m.refreshOutputs(rec, map[int64]columnChanges{300: changed(0)}))
	require.ErrorIs(t, m.refreshOutputs(rec, map[int64]columnChanges{102: changed(1)}), rnr.err)
	require.Equal(t, []any{[]string{"B"}, []string{"bb"}}, rnr.inputs)
	m.Close()
	require.True(t, rnr.closed)
}

func TestReplaySlicedFunctionInputs(t *testing.T) {
	s := replayFunctionSchema()
	ids := collectionSchemaFields(s)
	delete(ids, 103)
	m, err := NewRecordMaterializer(s, nil, ids)
	require.NoError(t, err)
	defer m.Close()
	m.pendingOutputs = map[int64]struct{}{103: {}}
	src := replayTestBase(t)
	fake := &inputViewMaterializer{inputFieldID: 102, hiddenFieldID: 103}
	m.materializers = []FunctionMaterializer{fake}
	d := &mixDeltas{schema: s, projection: newUpdateProjection(s), pkField: s.Fields[0], updates: make(map[any]map[int64]*cellUpdate)}
	for _, id := range []int64{1, 2, 6} {
		d.updates[id] = map[int64]*cellUpdate{102: {literal: replayTextAssignment("world").GetLiteral(), ts: 150, size: 6}}
	}
	b := updateBatch{base: src, materializer: m}
	var seen []string
	for b.base != nil {
		part, err := b.next(d, 1, false)
		require.NoError(t, err)
		require.Nil(t, fake.hidden)
		for i := range part.Len() {
			seen = append(seen, fake.input.(*array.String).Value(i))
		}
		cleanupMaterializedRecord(part)
	}
	require.Equal(t, []string{"world", "world", "z", "a", "b", "world"}, seen)
}

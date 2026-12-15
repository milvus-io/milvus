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
	"bytes"
	"context"
	"fmt"
	"io"
	"math/rand"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/bytedance/mockey"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/mocks/flushcommon/mock_util"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storage/deltacodec"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
)

func TestMergeSortUpdateSegmentIsolation(t *testing.T) {
	paramtable.Init()

	ctx := t.Context()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: t.TempDir()}
	schema := replayTestSchema()
	plan := &datapb.CompactionPlan{
		Schema:                 schema,
		Channel:                "p1_1v0",
		MaxSize:                1 << 20,
		ReadBasisBytes:         64 << 20,
		PreAllocatedLogIDs:     &datapb.IDRange{Begin: 10, End: 20},
		PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 5, End: 9},
	}
	defer mockey.Mock(storage.VisitMutationDelta).To(func(_ context.Context, file *datapb.Binlog, _ deltacodec.Layout, _ *deltacodec.FieldProjection, _ *indexpb.StorageConfig, _ *indexcgopb.StoragePluginContext, _ int64, visit func(storage.MutationDelta) error) error {
		id := map[string]int64{"first": 1, "second": 2}[file.GetLogPath()]
		return visit(storage.MutationDelta{Rows: []deltacodec.Row{replayTestRow(500, []int64{id}, replayTestAge(100+id))}})
	}).Build().UnPatch()
	inputs := map[int64]*materializerTestRecord{}
	for i, label := range []string{"first", "second"} {
		id := int64(i + 1)
		plan.SegmentBinlogs = append(plan.SegmentBinlogs, &datapb.CompactionSegmentBinlogs{
			SegmentID:    id,
			CollectionID: 1,
			PartitionID:  1,
			Deltalogs:    []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogPath: label, UpdateKeys: 1, EntriesNum: 1}}}},
		})
		inputs[id] = replayTestBase(t)
		inputs[id].len = 1
		for col, src := range inputs[id].columns {
			inputs[id].columns[col] = array.NewSlice(src, id-1, id)
			src.Release()
		}
	}
	defer mockey.Mock(newTextDecodedCompactionSegmentRecordReader).To(func(_ context.Context, s *datapb.CompactionSegmentBinlogs, _ *schemapb.CollectionSchema, _ *indexpb.StorageConfig, _ []packed.TextColumnConfig, _ ...storage.RwOption) (storage.RecordReader, map[int64]struct{}, error) {
		return &replayTestReader{r: inputs[s.GetSegmentID()]}, collectionSchemaFields(schema), nil
	}).Build().UnPatch()
	var ages []int64
	defer mockey.Mock((*MultiSegmentWriter).write).To(func(_ *MultiSegmentWriter, r storage.Record, _ onSegmentWrite) error {
		ages = append(ages, r.Column(101).(*array.Int64).Int64Values()...)
		return nil
	}).Build().UnPatch()
	params := compaction.GenParams()
	params.StorageConfig = cfg
	params.BinLogMaxSize = 64 << 20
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
	_, err := task.mergeSortMultipleSegments(ctx, &compactionTextIndexes{})
	require.NoError(t, err)
	require.Equal(t, []int64{101, 102}, ages)
}

type replayResult struct {
	storage.BinlogRecordWriter
	ages   []int64
	writes int
}

func (w *replayResult) GetWrittenUncompressed() uint64 { return 0 }

func (w *replayResult) Write(r storage.Record) error {
	w.writes++
	w.ages = append(w.ages, r.Column(101).(*array.Int64).Int64Values()...)
	return nil
}

func TestMixReplayRowVisibility(t *testing.T) {
	for _, replay := range []bool{false, true} {
		t.Run(map[bool]string{false: "deleteOnly", true: "updates"}[replay], func(t *testing.T) {
			s := replayTestSchema()
			s.Fields = append(s.Fields, &schemapb.FieldSchema{FieldID: 105, Name: "body", DataType: schemapb.DataType_Text}, &schemapb.FieldSchema{FieldID: 106, Name: "expires", DataType: schemapb.DataType_Timestamptz})
			r := replayTestBase(t)
			id := uuid.MustParse("12345678-1234-5678-9abc-def012345678")
			ref := [24]byte{1}
			copy(ref[4:20], id[:])
			r.columns[105] = newBinaryArray(t, [][]byte{ref[:], ref[:], ref[:], {0, 'a'}, ref[:], ref[:]})
			r.columns[106] = replayTestInt(3000, 3000, 800, 3000, 3000, 3000)
			lob := compaction.NewLOBCompactionContext()
			lob.AddSegmentLobFiles(1, []packed.LobFileInfo{{FieldID: 105, Path: "lobs/105/" + id.String() + ".vx", TotalRows: 5, ValidRows: 5}})
			lob.ComputeStrategies([]int64{105}, compaction.DefaultLOBHoleRatioThreshold)
			d := &mixDeltas{
				schema:       s,
				projection:   newUpdateProjection(s),
				pkField:      s.Fields[0],
				EntityFilter: compaction.NewEntityFilter(map[any]uint64{int64(2): 310}, 0, time.UnixMicro(1000), 0),
			}
			if replay {
				require.NoError(t, d.addUpdates(storage.MutationDelta{Rows: []deltacodec.Row{replayTestRow(290, []int64{1, 2, 3, 4, 5, 6}, replayTestAge(99))}}))
			}
			in := &mixSegmentInput{reader: &replayTestReader{r: r}, readBufferSize: 44, delta: d, existingFields: map[int64]struct{}{105: {}}}
			defer in.close()
			dst := &replayResult{}
			w := &MultiSegmentWriter{
				ctx:              t.Context(),
				schema:           s,
				segmentSize:      1 << 20,
				currentSegmentID: 9,
				allocator:        &compactionAlloactor{},
				writer:           &storage.BinlogValueWriter{BinlogRecordWriter: dst},
				reusedLOBs:       newReusedLOBs(lob),
			}
			lineage := &textSizeLineage{fields: []*schemapb.FieldSchema{s.Fields[5]}, sources: make([]textSizeSource, 1), outputs: make(map[int64]map[int]*textSizePortion)}
			task := &mixCompactionTask{ttlFieldID: 106}
			del, exp, err := task.writeSegment(t.Context(), &datapb.CompactionSegmentBinlogs{}, in, w, s.Fields[0], s, lineage, 0)
			require.NoError(t, err)
			require.EqualValues(t, 1, del)
			require.EqualValues(t, 1, exp)
			require.EqualValues(t, 6, lineage.sources[0].read)
			require.EqualValues(t, 4, lineage.outputs[9][0].rows)
			require.EqualValues(t, 4, w.currentRows)
			files, err := w.reusedLOBs.takeFiles()
			require.NoError(t, err)
			require.Len(t, files, 1)
			require.EqualValues(t, 3, files[0].ValidRows)
			if replay {
				require.Equal(t, []int64{99, 40, 50, 99}, dst.ages)
				require.Greater(t, dst.writes, 1)
			} else {
				require.Equal(t, []int64{10, 40, 50, 60}, dst.ages)
			}
		})
	}
}

func TestMixReplaySplitAfterUpdate(t *testing.T) {
	s := replayTestSchema()
	r := replayTestBase(t)
	text := string(bytes.Repeat([]byte("z"), 1024))
	a := &messagespb.UpdateAssignment{
		FieldId: 102,
		Literal: &schemapb.UpdateLiteral{
			Value: &schemapb.UpdateLiteral_ScalarValue{ScalarValue: &schemapb.ValueField{Data: &schemapb.ValueField_StringData{StringData: text}}},
		},
	}
	d := &mixDeltas{schema: s, projection: newUpdateProjection(s), pkField: s.Fields[0], EntityFilter: compaction.NewEntityFilter(nil, 0, time.Now(), 0)}
	require.NoError(t, d.addUpdates(storage.MutationDelta{Rows: []deltacodec.Row{replayTestRow(500, []int64{1, 2, 3, 4, 5, 6}, a)}}))
	m, err := NewRecordMaterializer(s, nil, nil)
	require.NoError(t, err)
	rd := d.wrapReader(t.Context(), &replayTestReader{r: r}, 1<<20, -1, m)
	defer rd.Close()
	out, err := rd.Next()
	require.NoError(t, err)
	w := &MultiSegmentWriter{
		schema:      s,
		segmentSize: 1500,
		allocator:   &compactionAlloactor{},
		writer:      &storage.BinlogValueWriter{BinlogRecordWriter: &replayResult{}},
	}
	require.Equal(t, 6, w.cutAtSegmentSize(r, 0, 6))
	require.Equal(t, 2, w.cutAtSegmentSize(out, 0, 6))
	require.Equal(t, 4, w.cutAtSegmentSize(out, 2, 6))
	w.allocator.segmentIDBudgetExhausted = true
	require.Equal(t, 6, w.cutAtSegmentSize(out, 0, 6))
}

func TestDeltaReplayDifferential(t *testing.T) {
	r := rand.New(rand.NewSource(77141))
	const n = 513
	s := replayTestSchema()
	const now = 1000
	ids, age, ts, ttl := make([]int64, n), make([]int64, n), make([]int64, n), make([]int64, n)
	names := make([]string, n)
	deleted := map[any]uint64{}
	for i := range n {
		ids[i] = int64(r.Intn(180))
		age[i] = int64(i)
		names[i] = fmt.Sprintf("%04d-%0*d", i, r.Intn(100), i)
		ts[i] = int64(100 + r.Intn(490))
		ttl[i] = now + int64(r.Intn(100)) - 10
		if ids[i]%13 == 0 {
			deleted[ids[i]] = 401
		}
	}
	rec := &materializerTestRecord{
		len: n,
		columns: map[int64]arrow.Array{
			0:   replayTestInt(age...),
			1:   replayTestInt(ts...),
			100: replayTestInt(ids...),
			101: replayTestInt(age...),
			102: replayTestStr(names...),
		},
	}
	defer releaseArrowArrays(rec.columns)
	expires := replayTestInt(ttl...).(*array.Int64)
	defer expires.Release()
	d := &mixDeltas{
		schema:       s,
		projection:   newUpdateProjection(s),
		pkField:      s.Fields[0],
		EntityFilter: compaction.NewEntityFilter(deleted, 0, time.UnixMicro(now), 0),
	}
	var rows []deltacodec.Row
	for _, id := range r.Perm(180) {
		var assigns []*messagespb.UpdateAssignment
		if id%2 == 0 {
			a := replayTestAge(int64(2000 + id))
			if id%8 == 0 {
				a = replayTestNull(101)
			}
			assigns = append(assigns, a)
		}
		if id%3 == 0 {
			a := replayTestNull(102)
			if id%9 != 0 {
				a.Literal = &schemapb.UpdateLiteral{
					Value: &schemapb.UpdateLiteral_ScalarValue{ScalarValue: &schemapb.ValueField{Data: &schemapb.ValueField_StringData{StringData: fmt.Sprintf("value-%d", id)}}},
				}
			}
			assigns = append(assigns, a)
		}
		if len(assigns) != 0 {
			rows = append(rows, replayTestRow(500, []int64{int64(id)}, assigns...))
		}
	}
	require.NoError(t, d.addUpdates(storage.MutationDelta{Rows: rows}))
	for _, limit := range []uint64{1, 73, 141, 293, 321, 404, 512, 1023, 2048, 4096, 8192, 16384, 65536} {
		input := updateBatch{base: rec, ttl: expires}
		off := 0
		for input.base != nil {
			part, err := input.next(d, limit, true)
			require.NoError(t, err)
			require.Positive(t, part.Len())
			a := part.Column(101).(*array.Int64)
			b := part.Column(102).(*array.String)
			for i := range part.Len() {
				j := off + i
				pk := ids[j]
				eligible := ts[j] < 500 && uint64(ts[j]) >= deleted[pk] && ttl[j] > now
				wantAge := age[j]
				wantName := names[j]
				if eligible && pk%2 == 0 {
					wantAge = 2000 + pk
				}
				if eligible && pk%3 == 0 {
					wantName = fmt.Sprintf("value-%d", pk)
				}
				require.Equal(t, eligible && pk%8 == 0, a.IsNull(i))
				require.Equal(t, eligible && pk%9 == 0, b.IsNull(i))
				if a.IsValid(i) {
					require.Equal(t, wantAge, a.Value(i))
				}
				if b.IsValid(i) {
					require.Equal(t, wantName, b.Value(i))
				}
			}
			off += part.Len()
			cleanupMaterializedRecord(part)
		}
		require.Equal(t, n, off)
	}
}

func TestDeltaOnlyChargeActiveCells(t *testing.T) {
	schema := replayTestSchema()
	shared := &messagespb.UpdateAssignment{
		FieldId: 102,
		Literal: &schemapb.UpdateLiteral{
			Value: &schemapb.UpdateLiteral_ScalarValue{ScalarValue: &schemapb.ValueField{Data: &schemapb.ValueField_StringData{StringData: strings.Repeat("x", 4096)}}},
		},
	}
	var orig func(*schemapb.UpdateLiteral, *schemapb.FieldSchema) uint64
	n := 0
	m := mockey.Mock(storage.MutationLiteralSize).Origin(&orig).To(func(v *schemapb.UpdateLiteral, f *schemapb.FieldSchema) uint64 { n++; return orig(v, f) }).Build()
	defer m.UnPatch()
	d := &mixDeltas{
		schema:       schema,
		projection:   newUpdateProjection(schema),
		pkField:      schema.Fields[0],
		commitTS:     200,
		EntityFilter: compaction.NewEntityFilter(map[any]uint64{int64(1): 400, int64(2): 400}, 0, time.Now(), 200),
	}
	require.NoError(t, d.addUpdates(storage.MutationDelta{
		Layout: deltacodec.Layout{Fields: []deltacodec.Field{{ID: 101}, {ID: 102}}},
		Rows:   []deltacodec.Row{replayTestRow(180, []int64{5}, replayTestAge(55)), replayTestRow(250, []int64{1, 2, 4, 5, 999}, shared)},
	}))
	require.Equal(t, 1, n)
	src := &replayTestCountingRecord{replayTestBase(t), map[int64]int{}}
	r := d.wrapReader(t.Context(), &replayTestReader{r: src}, 1, getTTLFieldID(d.schema), nil)
	rec, err := r.Next()
	require.NoError(t, err)
	require.Same(t, src, rec)
	require.Zero(t, src.reads[101])
	require.Zero(t, src.reads[102])
	require.Zero(t, d.GetDeletedCount())
	require.Equal(t, 1, n)
	require.True(t, d.Filtered(int64(1), 100, -1))
	require.Equal(t, 1, d.GetDeletedCount())
	require.NoError(t, r.Close())
}

func TestDeltaSparseLateMatchAndTemporaryBudget(t *testing.T) {
	schema := replayTestSchema()
	for _, id := range []int64{101, 102} {
		d := &mixDeltas{
			schema:       schema,
			projection:   newUpdateProjection(schema),
			pkField:      schema.Fields[0],
			EntityFilter: compaction.NewEntityFilter(nil, 0, time.Now(), 0),
		}
		src := replayTestBase(t)
		a := replayTestAge(55)
		keys := []int64{1, 2, 3, 4, 5, 6}
		if id == 102 {
			a = replayTestNull(102)
			keys = []int64{6}
			src.columns[102].Release()
			src.columns[102] = replayTestStr(strings.Repeat("x", 4000), "", "", "", "", "")
		}
		require.NoError(t, d.addUpdates(storage.MutationDelta{Layout: deltacodec.Layout{Fields: []deltacodec.Field{{ID: id}}}, Rows: []deltacodec.Row{replayTestRow(500, keys, a)}}))
		r := d.wrapReader(t.Context(), &replayTestReader{r: src}, 64, getTTLFieldID(d.schema), nil)
		var lens []int
		for {
			next, err := r.Next()
			if err == io.EOF {
				break
			}
			require.NoError(t, err)
			lens = append(lens, next.Len())
			if id == 101 {
				for i := range next.Len() {
					require.EqualValues(t, 55, next.Column(101).(*array.Int64).Value(i))
				}
			} else if len(lens) == 2 {
				require.True(t, next.Column(102).IsNull(0))
			}
		}
		if id == 102 {
			require.Equal(t, []int{5, 1}, lens)
		} else {
			require.Equal(t, []int{1, 1, 1, 1, 1, 1}, lens)
		}
		require.NoError(t, r.Close())
	}
}

func TestDeltaSortEmptyUpdateTimestamp(t *testing.T) {
	src := replayTestBase(t)
	for _, ts := range []uint64{0, 500} {
		w := &updateRecordWriter{ctx: t.Context(), deltas: &mixDeltas{commitTS: ts}, RecordWriter: &replayTestSink{onWrite: func(out storage.Record) error {
			if ts == 0 {
				require.Same(t, src, out)
			} else {
				require.Equal(t, []int64{500, 500, 500, 500, 500, 500}, out.Column(1).(*array.Int64).Int64Values())
			}
			return nil
		}}}
		require.NoError(t, w.Write(src))
		require.EqualValues(t, 100, src.Column(1).(*array.Int64).Value(0))
	}
}

type replayTestBorrowReader struct {
	rec  storage.Record
	read int
}

func (r *replayTestBorrowReader) Next() (storage.Record, error) {
	r.read++
	if r.read == 1 {
		return r.rec, nil
	}
	if r.read == 2 {
		copy(r.rec.Column(0).Data().Buffers()[2].Bytes(), []byte("XYZXYZ"))
		return r.rec, nil
	}
	return nil, io.EOF
}

func (r *replayTestBorrowReader) Close() error { return nil }

func TestDeltaDeleteBorrowed(t *testing.T) {
	rec := &materializerTestRecord{columns: map[int64]arrow.Array{0: replayTestStr("abc", "abc"), 1: replayTestInt(89, 55)}, len: 2}
	defer releaseArrowArrays(rec.columns)
	r := &replayTestBorrowReader{rec: rec}
	result := make(map[any]uint64)
	err := compaction.AccumulateDeletesFromReader(t.Context(), r, schemapb.DataType_VarChar, result)
	require.NoError(t, err)
	require.Equal(t, map[any]uint64{"abc": 89, "XYZ": 89}, result)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	partial := make(map[any]uint64)
	err = compaction.AccumulateDeletesFromReader(ctx, r, schemapb.DataType_VarChar, partial)
	require.ErrorIs(t, err, context.Canceled)
	require.Empty(t, partial)
}

type replayTestTTLReader struct{ records []storage.Record }

func (r *replayTestTTLReader) Next() (storage.Record, error) {
	if len(r.records) == 0 {
		return nil, io.EOF
	}
	v := r.records[0]
	r.records = r.records[1:]
	return v, nil
}

func (r *replayTestTTLReader) Close() error { return nil }

func TestDeltaOrderedTTLReuse(t *testing.T) {
	for _, enabled := range []bool{true, false} {
		s := replayTestSchema()
		if enabled {
			replayTestUseTTL(s)
		}
		ttlID := getTTLFieldID(s)
		d := &mixDeltas{
			schema:       s,
			projection:   newUpdateProjection(s),
			pkField:      s.Fields[0],
			EntityFilter: compaction.NewEntityFilter(nil, 0, time.UnixMicro(100), 0),
		}
		require.NoError(t, d.addUpdates(storage.MutationDelta{Rows: []deltacodec.Row{replayTestRow(1000, []int64{1, 2, 3, 4, 5, 6}, replayTestAge(99))}}))
		input := &replayTestTTLReader{}
		for j := range 3 {
			rec := replayTestBase(t)
			if enabled {
				b := array.NewInt64Builder(memory.DefaultAllocator)
				b.AppendValues([]int64{100, 0, 101, 200, 201, 202}, []bool{true, false, true, true, true, true})
				if j == 1 {
					b.Release()
					b = array.NewInt64Builder(memory.DefaultAllocator)
					b.AppendValues([]int64{200, 200, 0, 200, 201, 202}, nil)
				}
				rec.columns[ttlID] = b.NewArray()
				b.Release()
			}
			input.records = append(input.records, rec)
		}
		scan := mockey.Mock(getTTLFieldID).Return(int64(-1)).Build()
		r := d.wrapReader(t.Context(), input, 64, ttlID, nil)
		var n int
		for {
			part, err := r.Next()
			if err == io.EOF {
				break
			}
			require.NoError(t, err)
			for i := range part.Len() {
				want := int64(99)
				if enabled {
					v := part.Column(ttlID).(*array.Int64)
					if v.IsValid(i) && v.Value(i) <= 100 {
						want = int64(n%6+1) * 10
					}
				}
				require.Equal(t, want, part.Column(101).(*array.Int64).Value(i))
				n++
			}
		}
		require.NoError(t, r.Close())
		scan.UnPatch()
		require.Zero(t, scan.Times())
		require.Equal(t, 18, n)
		require.Zero(t, d.GetExpiredCount())
	}
}

func TestDeltaOrderedVariableBudget(t *testing.T) {
	b := array.NewBinaryBuilder(memory.DefaultAllocator, arrow.BinaryTypes.Binary)
	b.Append([]byte{1, 2, 3})
	b.Append([]byte{4, 5})
	bin := b.NewArray()
	b.Release()
	defer bin.Release()
	listBuilder := array.NewListBuilder(memory.DefaultAllocator, arrow.BinaryTypes.String)
	listBuilder.Append(true)
	listBuilder.ValueBuilder().(*array.StringBuilder).AppendValues([]string{"one", "two"}, nil)
	listBuilder.Append(true)
	listBuilder.ValueBuilder().(*array.StringBuilder).Append("test")
	list := listBuilder.NewArray()
	listBuilder.Release()
	defer list.Release()
	str := replayTestStr("abc", "d")
	defer str.Release()
	variable := []arrow.Array{bin, list, str}
	n, extra := copiedListRowBytes(67, variable, 0)
	require.EqualValues(t, 67*9+3+3+2*4+1+6, n)
	require.Zero(t, extra)
	n, extra = copiedListRowBytes(67, variable, 1)
	require.EqualValues(t, 67*9+2+1+4+1+4, n)
	require.Zero(t, extra)
	n, extra = copiedListRowBytes(64, nil, 0)
	require.EqualValues(t, 64*9, n)
	require.Zero(t, extra)
}

func replayTestWideSparse(n int) (*mixDeltas, *materializerTestRecord) {
	schema := replayTestSchema()
	schema.Fields = schema.Fields[:1]
	ids := make([]int64, n)
	for i := range ids {
		ids[i] = int64(i)
	}
	src := &materializerTestRecord{len: n, columns: map[int64]arrow.Array{100: replayTestInt(ids...), 1: replayTestInt(make([]int64, n)...)}}
	d := &mixDeltas{schema: schema, projection: newUpdateProjection(schema), pkField: schema.Fields[0], updates: make(map[any]map[int64]*cellUpdate)}
	for i := range 64 {
		id := int64(101 + i)
		f := &schemapb.FieldSchema{FieldID: id, Name: fmt.Sprintf("a%d", id), DataType: schemapb.DataType_Int64}
		schema.Fields = append(schema.Fields, f)
		d.projection.fields()[id] = f
		src.columns[id] = replayTestInt(ids...)
		d.updates[int64(i)] = map[int64]*cellUpdate{id: {ts: 1, literal: replayTestAge(int64(1000 + i)).GetLiteral()}}
	}
	return d, src
}

func BenchmarkDeltaWideSparse(b *testing.B) {
	d, src := replayTestWideSparse(65536)
	defer releaseArrowArrays(src.columns)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		batch := updateBatch{base: src}
		r, err := batch.next(d, 1<<30, false)
		if err != nil {
			b.Fatal(err)
		}
		for i := range 64 {
			col := r.Column(101 + int64(i)).(*array.Int64)
			if col.Value(i) != 1000+int64(i) || col.Value(65535) != 65535 {
				b.Fatal("incorrect result")
			}
		}
		cleanupMaterializedRecord(r)
	}
}

func TestDeltaOrderedSparseReplay(t *testing.T) {
	s := replayTestSchema()
	d := &mixDeltas{
		schema:       s,
		projection:   newUpdateProjection(s),
		pkField:      s.Fields[0],
		EntityFilter: compaction.NewEntityFilter(map[any]uint64{int64(3): 1000}, 0, time.Now(), 0),
	}
	require.NoError(t, d.addUpdates(storage.MutationDelta{Rows: []deltacodec.Row{
		replayTestRow(500, []int64{6, 1, 3, 2}, replayTestAge(700)), replayTestRow(600, []int64{2}, replayTestNull(101)), replayTestRow(550, []int64{4, 5}, replayTestNull(102)), replayTestRow(280, []int64{4}, replayTestAge(8)),
	}}))
	for _, limit := range []uint64{1, 64, 100, 128, 159, 201, 256, 1 << 20} {
		src := replayTestBase(t)
		batch := updateBatch{base: src}
		var lens []int
		start := 0
		for batch.base != nil {
			part, err := batch.next(d, limit, true)
			require.NoError(t, err)
			require.NotZero(t, part.Len())
			lens = append(lens, part.Len())
			ages := part.Column(101).(*array.Int64)
			names := part.Column(102).(*array.String)
			for i := range part.Len() {
				j := i + start
				require.Equal(t, j == 1, ages.IsNull(i))
				if j != 1 {
					require.EqualValues(t, []int64{700, 0, 30, 40, 50, 700}[j], ages.Value(i))
				}
				require.Equal(t, j == 3 || j == 4, names.IsNull(i))
				if names.IsValid(i) {
					require.Equal(t, src.columns[102].(*array.String).Value(j), names.Value(i))
				}
			}
			start += part.Len()
			cleanupMaterializedRecord(part)
		}
		require.Equal(t, 6, start)
	}
}

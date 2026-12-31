// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0

package storage

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"math"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/storagecommon"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/bloomfilter"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

func TestPackedBinlogRecordWriter_CloseWithoutWrite(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: common.RowIDField, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: common.TimeStampField, DataType: schemapb.DataType_Int64},
	}}
	config := DefaultPkStatsConfig(100)
	config.UseDeferredBloomFilter = true
	config.BloomFilterType = bloomfilter.BlockBFName
	w, err := newPackedBinlogRecordWriter(1, 2, 3, schema, nil, allocator.NewLocalAllocator(1, 100),
		100, 0, 0, nil, &indexpb.StorageConfig{StorageType: "local", RootPath: t.TempDir()}, nil, "", &config)
	require.NoError(t, err)
	require.NoError(t, w.Close())
	fields, stats, _, _, _ := w.GetLogs()
	assert.Empty(t, fields)
	assert.Nil(t, stats)
}

func TestSortVoeValidityPublication(t *testing.T) {
	const pk, val, always, never = int64(100), int64(101), int64(102), int64(103)
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: common.RowIDField, Name: "row_id", DataType: schemapb.DataType_Int64},
		{FieldID: common.TimeStampField, Name: "ts", DataType: schemapb.DataType_Int64},
		{FieldID: pk, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: val, Name: "value", DataType: schemapb.DataType_VarChar, Nullable: true},
		{FieldID: always, Name: "always", DataType: schemapb.DataType_Int64, Nullable: true},
		{FieldID: never, Name: "never", DataType: schemapb.DataType_Int64, Nullable: true},
	}}
	var values []*Value
	for i, id := range []int64{30, 10, 20, 40} {
		data := map[FieldID]any{common.RowIDField: id, common.TimeStampField: int64(1), pk: id, val: nil, always: id, never: nil}
		if i%2 == 1 {
			data[val] = strconv.FormatInt(id, 10)
		}
		values = append(values, &Value{Value: data})
	}
	rec, err := ValueSerializer(values, schema)
	require.NoError(t, err)
	defer rec.Release()
	for _, mode := range []string{"sorted", "text_rewrite", "zero_rows", "voe_write_fails", "mid_write", "text_mid_write", "abort"} {
		t.Run(mode, func(t *testing.T) {
			cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: t.TempDir()}
			base := SegmentManifestBasePath(cfg.RootPath, 1, 2, 3)
			outputSchema := schema
			opts := []RwOption{WithVersion(StorageV3), WithStorageConfig(cfg), WithWriterFormat("parquet")}
			if mode == "text_rewrite" || mode == "text_mid_write" {
				outputSchema = proto.Clone(schema).(*schemapb.CollectionSchema)
				outputSchema.Fields[3].DataType = schemapb.DataType_Text
				opts = append(opts, WithTextColumnConfigs([]packed.TextColumnConfig{{
					FieldID: val, LobBasePath: path.Join(SegmentPartitionBasePath(cfg.RootPath, 1, 2), "lobs", "101"),
					InlineThreshold: 1, MaxLobFileBytes: 1 << 20, FlushThresholdBytes: 1,
				}}))
			}
			w, err := NewBinlogRecordWriter(context.Background(), 1, 2, 3, outputSchema,
				allocator.NewLocalAllocator(1, 10000), 1024, 4, opts...)
			require.NoError(t, err)
			if strings.HasSuffix(mode, "mid_write") {
				require.NoError(t, os.MkdirAll(base, 0o700))
				require.NoError(t, os.WriteFile(path.Join(base, "_voe"), nil, 0o600))
				switch writer := w.(type) {
				case *PackedManifestRecordWriter:
					writer.voe.target = 1
					require.Error(t, writer.Write(rec))
					require.Nil(t, writer.writer)
				case *PackedTextManifestRecordWriter:
					writer.voe.target = 1
					require.Error(t, writer.Write(rec))
					require.Nil(t, writer.writer)
				default:
					t.Fatalf("unexpected writer %T", writer)
				}
				require.NoError(t, w.Close())
				_, _, _, manifest, _ := w.GetLogs()
				require.Empty(t, manifest)
				return
			}
			// One output batch per surviving row exercises sub-byte appends.
			_, _, err = Sort(1, outputSchema, []RecordReader{&oneShotRecordReader{rec: rec}}, w, func(r Record, _, i int) bool {
				return mode != "zero_rows" && r.Column(pk).(*array.Int64).Value(i) != 20
			}, []int64{pk}, nil)
			require.NoError(t, err)
			switch mode {
			case "voe_write_fails":
				require.NoError(t, os.MkdirAll(base, 0o700))
				require.NoError(t, os.WriteFile(path.Join(base, "_voe"), nil, 0o600))
				require.Error(t, w.Close())
			case "abort":
				AbortBinlogWriter(w)
			default:
				require.NoError(t, w.Close())
			}
			_, _, _, manifest, _ := w.GetLogs()
			if mode != "sorted" && mode != "text_rewrite" {
				require.Empty(t, manifest)
				matches, globErr := filepath.Glob(path.Join(base, "_metadata", "*.avro"))
				require.NoError(t, globErr)
				require.Empty(t, matches)
				if mode != "voe_write_fails" {
					require.NoDirExists(t, path.Join(base, "_voe"))
				}
				return
			}
			groups, err := packed.GetManifestVoeGroups(manifest, cfg)
			require.NoError(t, err)
			require.Len(t, groups, 1)
			require.Zero(t, groups[0].GroupID)
			require.Equal(t, []int64{val, always, never}, groups[0].Fields)
			require.Len(t, groups[0].Files, 1)
			file, err := os.ReadFile(groups[0].Files[0])
			require.NoError(t, err)
			require.GreaterOrEqual(t, len(file), 11)
			require.Equal(t, "MVSIDXV3", string(file[:8]))
			require.Equal(t, []byte{0x05, 0x07, 0x00}, file[8:11])
		})
	}
}

func TestSortVoeSplitsValidityAcrossFiles(t *testing.T) {
	const cellBytes = 1 << 20
	const rows = cellBytes*8 + 1
	bits := make([]byte, cellBytes+1)
	bits[0], bits[cellBytes] = 0x80, 1
	buf := memory.NewBufferBytes(bits)
	defer buf.Release()
	data := array.NewData(arrow.FixedWidthTypes.Boolean, rows, []*memory.Buffer{buf, buf}, nil, rows-2, 0)
	defer data.Release()
	a := array.NewBooleanData(data)
	defer a.Release()
	w, err := newSegmentVoeWriter(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 101, DataType: schemapb.DataType_Bool, Nullable: true},
	}})
	require.NoError(t, err)
	w.base, w.target = t.TempDir(), cellBytes
	w.config = &indexpb.StorageConfig{StorageType: "local", RootPath: w.base}
	require.NoError(t, w.Append(&compositeRecord{index: map[FieldID]int16{101: 0}, recs: []arrow.Array{a}}))
	require.Len(t, w.files, 1)
	require.Equal(t, 1, w.used)
	groups, err := w.Flush(rows)
	require.NoError(t, err)
	require.Len(t, groups, 1)
	require.Equal(t, []int64{101}, groups[0].Fields)
	require.Len(t, groups[0].Files, 2)
	for i, file := range groups[0].Files {
		require.Equal(t, path.Join(w.base, "_voe"), path.Dir(file))
		require.Empty(t, path.Ext(file))
		raw, err := os.ReadFile(file)
		require.NoError(t, err)
		start, end := i*cellBytes, min((i+1)*cellBytes, len(bits))
		require.Equal(t, bits[start:end], raw[8:8+end-start])
		var meta struct {
			Version int `json:"voe_version"`
			Voe     map[string]map[string][2]int64
		}
		require.NoError(t, json.NewDecoder(bytes.NewReader(raw[8+end-start:])).Decode(&meta))
		require.Equal(t, 1, meta.Version)
		require.Equal(t, map[string]map[string][2]int64{"validity/101": {"p0": {int64(start * 8), int64(min(rows, end*8))}}}, meta.Voe)
	}
}

func TestSortVoeSlicedStructArrayValidityAndOffsets(t *testing.T) {
	const parent, child = int64(200), int64(201)
	field := &schemapb.FieldSchema{FieldID: child, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, ElementNullable: true}
	w, err := newSegmentVoeWriter(&schemapb.CollectionSchema{StructArrayFields: []*schemapb.StructArrayFieldSchema{{
		FieldID: parent, Nullable: true, Fields: []*schemapb.FieldSchema{field},
	}}})
	require.NoError(t, err)
	builder := array.NewListBuilder(memory.DefaultAllocator, arrow.PrimitiveTypes.Int64)
	defer builder.Release()
	values := builder.ValueBuilder().(*array.Int64Builder)
	builder.Append(true)
	values.Append(1) // Outside the slice.
	builder.Append(false)
	values.Append(2)     // Physical span of a NULL parent.
	builder.Append(true) // Empty, valid array.
	builder.Append(true)
	values.Append(3)
	values.AppendNull()
	arrays := builder.NewArray()
	defer arrays.Release()
	sliced := array.NewSlice(arrays, 1, 4)
	defer sliced.Release()
	rec := &compositeRecord{index: map[FieldID]int16{child: 0}, recs: []arrow.Array{sliced}}
	sibling := &schemapb.FieldSchema{FieldID: 202, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64}
	backfill, err := NewBackfillVoeWriter(&schemapb.CollectionSchema{StructArrayFields: []*schemapb.StructArrayFieldSchema{{
		FieldID: parent, Nullable: true, Fields: []*schemapb.FieldSchema{sibling, field},
	}}}, []*schemapb.FieldSchema{field}, "", nil, nil)
	require.NoError(t, err)
	require.NoError(t, backfill.Append(rec))
	require.Equal(t, []FieldID{child}, backfill.fields)
	require.Len(t, backfill.streams, 1)
	require.Equal(t, []byte{1}, backfill.streams[0].Bitmap)
	require.Equal(t, 2, backfill.streams[0].BitCount)
	var offsets []int64
	for range 2 {
		require.NoError(t, w.Append(rec))
		offsets, err = appendVoeOffsets(offsets, field, rec.Column(child), nil, 0, rec.Column(child).Len())
		require.NoError(t, err)
	}
	require.Equal(t, []int64{0, 0, 0, 2, 2, 2, 4}, offsets)
	missingChild := mergeSortTestRec(t, map[FieldID][]int64{parent: {1}}, nil)
	defer missingChild.Release()
	require.Error(t, w.Append(missingChild))
	require.Equal(t, 6, w.rows)
	require.Equal(t, []FieldID{parent}, w.fields)
	require.Equal(t, []*packed.VoeStream{
		{FieldID: parent, BitCount: 6, Bitmap: []byte{0x36}},
		{FieldID: parent, Offsets: offsets},
		{FieldID: child, BitCount: 4, Bitmap: []byte{0x05}},
	}, w.streams)
}

func TestSortVoeArrayPublication(t *testing.T) {
	const pk, tags, legacy = int64(100), int64(101), int64(102)
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: common.RowIDField, Name: "RowID", DataType: schemapb.DataType_Int64},
		{FieldID: common.TimeStampField, Name: "Timestamp", DataType: schemapb.DataType_Int64},
		{FieldID: pk, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: tags, Name: "tags", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int32, Nullable: true, ElementNullable: true},
		{FieldID: legacy, Name: "legacy", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int32},
	}}
	items := func(data []int32, valid ...bool) *schemapb.ScalarField {
		return &schemapb.ScalarField{Data: &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: data}}, ValidData: valid}
	}
	var values []*Value
	for i, id := range []int64{50, 30, 10, 20, 40} {
		data := map[FieldID]any{
			common.RowIDField:     id,
			common.TimeStampField: int64(1),
			pk:                    id,
			tags:                  []any{items([]int32{20}, true), nil, items([]int32{10, 0}, true, false), items([]int32{88}, true), items(nil)}[i],
			legacy:                items(make([]int32, i)),
		}
		values = append(values, &Value{Value: data})
	}
	rec, err := ValueSerializer(values, schema)
	require.NoError(t, err)
	defer rec.Release()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: t.TempDir()}
	w, err := NewBinlogRecordWriter(context.Background(), 1, 2, 3, schema, allocator.NewLocalAllocator(1, 10000), 1024, 5,
		WithVersion(StorageV3), WithStorageConfig(cfg), WithWriterFormat("parquet"))
	require.NoError(t, err)
	_, _, err = Sort(1, schema, []RecordReader{&oneShotRecordReader{rec: rec}}, w, func(r Record, _, i int) bool {
		return r.Column(pk).(*array.Int64).Value(i) != 20
	}, []int64{pk}, nil)
	require.NoError(t, err)
	require.NoError(t, w.Close())
	_, _, _, manifest, _ := w.GetLogs()
	groups, err := packed.GetManifestVoeGroups(manifest, cfg)
	require.NoError(t, err)
	require.Len(t, groups, 1)
	require.Equal(t, []FieldID{tags, legacy}, groups[0].Fields)
	require.Len(t, groups[0].Files, 1)
	raw, err := os.ReadFile(groups[0].Files[0])
	require.NoError(t, err)
	var expected bytes.Buffer
	expected.WriteByte(0x0d)
	require.NoError(t, binary.Write(&expected, binary.LittleEndian, []int64{0, 2, 2, 2, 3}))
	expected.WriteByte(5)
	require.NoError(t, binary.Write(&expected, binary.LittleEndian, []int64{0, 2, 3, 7, 7}))
	require.Greater(t, len(raw), 8+expected.Len())
	require.Equal(t, expected.Bytes(), raw[8:8+expected.Len()])
}

func TestSortVoeNestedStreams(t *testing.T) {
	leaf := &schemapb.TypeSchema{Nullable: true, Kind: &schemapb.TypeSchema_LeafType{LeafType: schemapb.DataType_Int32}}
	inner := &schemapb.TypeSchema{Nullable: true, Kind: &schemapb.TypeSchema_ArrayElement{ArrayElement: leaf}}
	labels := &schemapb.FieldSchema{
		FieldID: 102, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Array,
		Nullable: true, ElementNullable: true, TypeSchema: &schemapb.TypeSchema{Nullable: true, Kind: &schemapb.TypeSchema_ArrayElement{ArrayElement: inner}},
	}
	city := &schemapb.FieldSchema{FieldID: 101, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_VarChar, Nullable: true, ElementNullable: true}
	schema := &schemapb.CollectionSchema{StructArrayFields: []*schemapb.StructArrayFieldSchema{{
		FieldID: 100, Nullable: true, Fields: []*schemapb.FieldSchema{city, labels},
	}}}
	column := func(f *schemapb.FieldSchema, data string) arrow.Array {
		dt, err := ArrowTypeForField(f)
		require.NoError(t, err)
		a, _, err := array.FromJSON(memory.DefaultAllocator, dt, strings.NewReader(data))
		require.NoError(t, err)
		t.Cleanup(a.Release)
		return a
	}
	cities := column(city, `[[null,"上海"],[],null]`)
	tags := column(labels, `[[[7,null],null],[],null]`)
	// Check the real V3 payload and directory independently of the writer's in-memory metadata.
	check := func(w *VoeWriter, target int, expected []byte, ranges map[string]map[string][2]int64) {
		t.Helper()
		base := t.TempDir()
		require.LessOrEqual(t, w.used, target)
		w.base = base
		w.config = &indexpb.StorageConfig{StorageType: "local", RootPath: base}
		groups, err := w.Flush(int64(w.rows))
		require.NoError(t, err)
		require.Len(t, groups, 1)
		group := groups[0]
		require.Equal(t, w.fields, group.Fields)
		require.Len(t, group.Files, 1)
		raw, err := os.ReadFile(group.Files[0])
		require.NoError(t, err)
		require.Greater(t, len(raw), 8+len(expected))
		require.Equal(t, expected, raw[8:8+len(expected)])
		var meta struct {
			Voe map[string]map[string][2]int64
		}
		require.NoError(t, json.NewDecoder(bytes.NewReader(raw[8+len(expected):])).Decode(&meta))
		require.Equal(t, ranges, meta.Voe)
	}
	boundaries := func(data []byte, entries ...uint64) []byte {
		for _, entry := range entries {
			data = binary.LittleEndian.AppendUint64(data, entry)
		}
		return data
	}
	w, err := newSegmentVoeWriter(schema)
	require.NoError(t, err)
	rec := &compositeRecord{index: map[FieldID]int16{101: 0, 102: 1}, recs: []arrow.Array{cities, tags}}
	require.NoError(t, w.Append(rec))
	require.Equal(t, []FieldID{100}, w.fields)
	data := append(boundaries([]byte{3}, 0, 2, 2, 2), 2, 1)
	data = append(boundaries(data, 0, 2, 2), 1)
	check(w, len(data), data, map[string]map[string][2]int64{
		"validity/100": {"p0": {0, 3}}, "offsets/100": {"p1": {0, 4}},
		"validity/101": {"p2": {0, 2}}, "validity/102": {"p3": {0, 2}},
		"offsets/102": {"p4": {0, 3}}, "validity/102[]": {"p5": {0, 2}},
	})

	// The identical List<List<T>> column has one more anonymous level outside a Struct.
	w, err = newSegmentVoeWriter(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{labels}})
	require.NoError(t, err)
	require.NoError(t, w.Append(rec))
	data = append(boundaries([]byte{3}, 0, 2, 2, 2), 1)
	data = append(boundaries(data, 0, 2, 2), 1)
	check(w, len(data), data, map[string]map[string][2]int64{
		"validity/102": {"p0": {0, 3}}, "offsets/102": {"p1": {0, 4}}, "validity/102[]": {"p2": {0, 2}},
		"offsets/102[]": {"p3": {0, 3}}, "validity/102[][]": {"p4": {0, 2}},
	})

	w, err = newSegmentVoeWriter(schema)
	require.NoError(t, err)
	empty := &compositeRecord{index: rec.index, recs: []arrow.Array{array.NewSlice(cities, 1, 3), array.NewSlice(tags, 1, 3)}}
	defer empty.Release()
	require.NoError(t, w.Append(empty))
	check(w, voeFileTarget, boundaries([]byte{1}, 0, 0, 0, 0), map[string]map[string][2]int64{
		"validity/100": {"p0": {0, 2}}, "offsets/100": {"p1": {0, 3}}, "offsets/102": {"p2": {0, 1}},
	})

	w, err = newSegmentVoeWriter(schema)
	require.NoError(t, err)
	rec.recs[1] = column(labels, `[[[7]],[],null]`)
	require.ErrorIs(t, w.Append(rec), merr.ErrDataIntegrity)
}

func TestSortVoeOffsetsSplitAndCellBoundary(t *testing.T) {
	w, err := newSegmentVoeWriter(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 104, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, Nullable: true},
	}})
	require.NoError(t, err)
	w.base, w.target = t.TempDir(), 25
	w.config = &indexpb.StorageConfig{StorageType: "local", RootPath: w.base}
	encoded, err := proto.Marshal(&schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{1, 2, 3}}}})
	require.NoError(t, err)
	col := logicalBinaryForTest(encoded, nil, encoded)
	defer col.Release()
	rec := &compositeRecord{index: map[FieldID]int16{104: 0}, recs: []arrow.Array{col}}
	require.NoError(t, w.Append(rec))
	requireLogicalSize(t, w.binaryArraySizes[104], 48, 0)
	require.Len(t, w.files, 1)
	groups, err := w.Flush(3)
	require.NoError(t, err)
	require.Len(t, groups, 1)
	require.Equal(t, []int64{104}, groups[0].Fields)
	require.Len(t, groups[0].Files, 2)
	for i, file := range groups[0].Files {
		raw, err := os.ReadFile(file)
		require.NoError(t, err)
		end := []int{8 + 25, 8 + 9}[i]
		require.Equal(t, byte(1), raw[8])
		require.Equal(t, []uint64{3, 6}[i], binary.LittleEndian.Uint64(raw[end-8:]))
		var meta struct {
			Voe map[string]map[string][2]int64
		}
		require.NoError(t, json.NewDecoder(bytes.NewReader(raw[end:])).Decode(&meta))
		require.Equal(t, [][2]int64{{0, 3}, {3, 4}}[i], meta.Voe["offsets/104"]["p1"])
		require.Equal(t, [][2]int64{{0, 2}, {2, 3}}[i], meta.Voe["validity/104"]["p0"])
	}
}

func TestSortVoePressureFlush(t *testing.T) {
	w, err := newSegmentVoeWriter(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 104, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, Nullable: true},
	}})
	require.NoError(t, err)
	w.base = t.TempDir()
	w.config = &indexpb.StorageConfig{StorageType: "local", RootPath: w.base}
	writer := packedBinlogRecordWriterBase{voe: w, multiPartUploadSize: 17}
	before := writer.GetBufferUncompressed()
	require.Equal(t, uint64(17+8), before)
	checkCapacity := func() {
		t.Helper()
		size := uint64(17)
		for _, stream := range w.streams {
			size += uint64(cap(stream.Bitmap) + cap(stream.Offsets)*8)
		}
		require.Equal(t, size, writer.GetBufferUncompressed())
	}
	require.NoError(t, writer.FlushChunk())
	require.Empty(t, w.files)
	encoded, err := proto.Marshal(&schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{1, 2}}}})
	require.NoError(t, err)
	col := logicalBinaryForTest(encoded, nil, encoded)
	defer col.Release()
	rec := &compositeRecord{index: map[FieldID]int16{104: 0}, recs: []arrow.Array{col}}
	for i := 1; i <= 2; i++ {
		require.NoError(t, w.Append(rec))
		checkCapacity()
		require.NoError(t, writer.FlushChunk())
		require.NoError(t, writer.FlushChunk())
		require.Len(t, w.files, i)
		require.Equal(t, before, writer.GetBufferUncompressed())
		require.Equal(t, []int64{int64(4 * i)}, w.streams[1].Offsets)
		require.EqualValues(t, 3*i+1, w.streams[1].Begin)
	}
	require.NoError(t, w.Append(rec))
	w.base = t.TempDir()
	require.NoError(t, os.WriteFile(path.Join(w.base, "_voe"), nil, 0o600))
	require.Error(t, writer.FlushChunk())
	checkCapacity()
	require.Error(t, w.Append(rec))
	groups, err := w.Flush(9)
	require.Error(t, err)
	require.Empty(t, groups)
}

func TestSortVoeBinaryOffsets(t *testing.T) {
	field := &schemapb.FieldSchema{FieldID: 101, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int16, Nullable: true}
	encode := func(data []int32, valid ...bool) []byte {
		b, err := proto.Marshal(&schemapb.ScalarField{
			Data: &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: data}}, ValidData: valid,
		})
		require.NoError(t, err)
		return b
	}
	col := logicalBinaryForTest(encode([]int32{1, 300, -3}), nil, []byte{})
	defer col.Release()
	empty := array.NewSlice(col, 0, 0)
	defer empty.Release()
	offsets, err := appendVoeOffsets(nil, field, empty, nil, 0, empty.Len())
	require.NoError(t, err)
	require.Equal(t, []int64{0}, offsets)
	offsets, err = appendVoeOffsets(offsets, field, col, nil, 0, col.Len())
	require.NoError(t, err)
	require.Equal(t, []int64{0, 3, 3, 3}, offsets)

	field.ElementNullable = true
	compact := logicalBinaryForTest(encode([]int32{7}, true, false), encode([]int32{7, 0}, true, false))
	defer compact.Release()
	offsets, err = appendVoeOffsets(offsets, field, compact, nil, 0, compact.Len())
	require.NoError(t, err)
	require.Equal(t, []int64{0, 3, 3, 3, 5, 7}, offsets)

	for _, bad := range [][]byte{{0xff}, encode([]int32{7}, true, true)} {
		corrupt := logicalBinaryForTest(encode([]int32{8}), bad)
		got, err := appendVoeOffsets(offsets, field, corrupt, nil, 0, corrupt.Len())
		corrupt.Release()
		require.ErrorIs(t, err, merr.ErrDataIntegrity)
		require.Nil(t, got)
	}
	got, err := appendVoeOffsets([]int64{math.MaxInt64 - 1}, field, col, nil, 0, col.Len())
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	require.Nil(t, got)
}

// TestPackedManifestRecordWriter_CloseWithoutWrite verifies the no-data
// short-circuit: Close on a freshly-constructed PackedManifestRecordWriter
// must not call into the FFI commit path and must not produce a manifest.
func TestPackedManifestRecordWriter_CloseWithoutWrite(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: common.TimeStampField, DataType: schemapb.DataType_Int64},
		{FieldID: common.RowIDField, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
	}}

	dir := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}

	w, err := newPackedManifestRecordWriter(1, 2, 3, schema,
		ChunkedBlobsWriter(func(_ []*Blob) error { return nil }),
		allocator.NewLocalAllocator(1, 1<<20),
		1024, 0, 0, nil, cfg, nil, false, "", nil)
	require.NoError(t, err)

	// No Write before Close. The internal `writer` field stays nil so
	// Close must return immediately without invoking the FFI commit.
	require.NoError(t, w.Close())

	_, statsLog, _, manifestPath, _ := w.GetLogs()
	assert.Empty(t, manifestPath, "no Write means no manifest should be produced")
	assert.Nil(t, w.GetFieldLogicalSizes())
	assert.Nil(t, statsLog, "no Write means no statsLog should be produced")
}

// TestPackedTextManifestRecordWriter_CloseWithoutWrite is the parallel
// short-circuit test for the text writer: Close with no Writes must
// still succeed without touching the FFI segment writer.
func TestPackedTextManifestRecordWriter_CloseWithoutWrite(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: common.TimeStampField, DataType: schemapb.DataType_Int64},
		{FieldID: common.RowIDField, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, DataType: schemapb.DataType_Text, Name: "doc"},
	}}

	dir := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}

	w, err := NewPackedTextManifestRecordWriter(1, 2, 3, schema,
		ChunkedBlobsWriter(func(_ []*Blob) error { return nil }),
		allocator.NewLocalAllocator(1, 1<<20),
		1024, 0, 0, nil, cfg, nil, nil, "", nil)
	require.NoError(t, err)

	// No Write before Close. The text writer's nil-handling path must
	// exit cleanly without producing legacy stats.
	require.NoError(t, w.Close())

	_, _, _, manifestPath, _ := w.GetLogs()
	assert.Empty(t, manifestPath, "no Write means no manifest should be produced")
	assert.Nil(t, w.GetFieldLogicalSizes())
}

func TestPackedTextManifestRecordWriter_AppendsV3StatsToManifest(t *testing.T) {
	dir := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
	schema := genCollectionSchemaWithBM25()
	collectionID := UniqueID(10)
	partitionID := UniqueID(20)
	segmentID := UniqueID(30)

	w, err := NewPackedTextManifestRecordWriter(collectionID, partitionID, segmentID, schema,
		ChunkedBlobsWriter(func(_ []*Blob) error { return nil }),
		allocator.NewLocalAllocator(1000, 1<<20),
		1024, 0, 0, nil, cfg, nil, nil, "", nil)
	require.NoError(t, err)
	w.collectFieldLogicalSizes = true

	value := &Value{
		PK:        NewVarCharPrimaryKey("0"),
		Timestamp: int64(tsoutil.ComposeTSByTime(getMilvusBirthday())),
		Value:     genRowWithBM25(0),
	}
	rec, err := ValueSerializer([]*Value{value}, schema)
	require.NoError(t, err)
	defer rec.Release()
	require.NoError(t, w.Write(rec))
	require.Nil(t, w.GetFieldLogicalSizes())
	require.NoError(t, w.Close())
	sizes := w.GetFieldLogicalSizes()
	require.EqualValues(t, 1, sizes.GetRowCount())
	requireLogicalSize(t, sizes.Fields[common.RowIDField], 8, 0)
	requireLogicalSize(t, sizes.Fields[common.TimeStampField], 8, 0)
	requireLogicalSize(t, sizes.Fields[100], 1, 0)
	requireLogicalSize(t, sizes.Fields[101], 7, 0) // function input "varchar"
	requireLogicalSize(t, sizes.Fields[102], 8, 0) // one BM25 sparse pair

	_, statsLog, bm25Logs, manifestPath, _ := w.GetLogs()
	require.NotEmpty(t, manifestPath)

	stats, err := packed.GetManifestStats(manifestPath, cfg)
	require.NoError(t, err)

	bfKey := "bloom_filter.100"
	bfStat, ok := stats[bfKey]
	require.True(t, ok, "TEXT manifest writer must register PK BF stats under %q", bfKey)
	require.NotEmpty(t, bfStat.Paths)
	bfMemorySize, err := strconv.ParseInt(bfStat.Metadata["memory_size"], 10, 64)
	require.NoError(t, err)
	require.Positive(t, bfMemorySize)
	assert.Equal(t, bfMemorySize, bfStat.FileSize)
	assert.Equal(t, bfMemorySize, bfStat.MemorySize)
	assert.True(t, strings.Contains(bfStat.Paths[0], "/_stats/bloom_filter.100/"))
	assert.NotContains(t, bfStat.Paths[0], "stats_log")

	bm25Key := "bm25.102"
	bm25Stat, ok := stats[bm25Key]
	require.True(t, ok, "TEXT manifest writer must register BM25 stats under %q", bm25Key)
	require.NotEmpty(t, bm25Stat.Paths)
	bm25Bytes, err := packed.ReadFile(cfg, bm25Stat.Paths[0])
	require.NoError(t, err)
	assert.EqualValues(t, len(bm25Bytes), bm25Stat.FileSize)
	assert.EqualValues(t, len(bm25Bytes), bm25Stat.MemorySize)
	assert.True(t, strings.Contains(bm25Stat.Paths[0], "/_stats/bm25.102/"))
	assert.NotContains(t, bm25Stat.Paths[0], "stats_log")

	assert.Nil(t, statsLog, "V3 manifest stats must not be returned as legacy PK statslog")
	assert.Empty(t, bm25Logs, "V3 manifest stats must not be returned as legacy BM25 statslog")
}

func TestPackedManifestRecordWriter_FailedCloseFieldLogicalSizes(t *testing.T) {
	schema := genCollectionSchemaWithBM25()
	rec, err := ValueSerializer([]*Value{{PK: NewVarCharPrimaryKey("0"), Value: genRowWithBM25(0)}}, schema)
	require.NoError(t, err)
	defer rec.Release()
	for _, stage := range []string{"write_stats", "commit_manifest"} {
		t.Run(stage, func(t *testing.T) {
			cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: t.TempDir()}
			w, err := newPackedManifestRecordWriter(1, 2, 3, schema, nil, allocator.NewLocalAllocator(1, 1<<20),
				1024, 0, 0, nil, cfg, nil, false, "parquet", nil)
			require.NoError(t, err)
			w.collectFieldLogicalSizes = true
			require.NoError(t, w.Write(rec))
			requireLogicalSize(t, w.writer.GetFieldLogicalSizes().Fields[102], 8, 0)
			if stage == "write_stats" {
				defer mockey.Mock(packed.WriteFile).Return(merr.ErrServiceUnavailable).Build().UnPatch()
			} else {
				defer mockey.Mock(packed.CommitManifestUpdates).Return("", merr.ErrServiceUnavailable).Build().UnPatch()
			}
			require.ErrorIs(t, w.Close(), merr.ErrServiceUnavailable)
			require.Nil(t, w.GetFieldLogicalSizes())
		})
	}
}

func TestPackedManifestRecordWriter_FillsV3ColumnGroupFormats(t *testing.T) {
	params := paramtable.Get()
	require.NoError(t, params.Save(params.DataNodeCfg.StorageFormat.Key, "vortex"))
	defer params.Reset(params.DataNodeCfg.StorageFormat.Key)

	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: common.TimeStampField, DataType: schemapb.DataType_Int64},
		{FieldID: common.RowIDField, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, DataType: schemapb.DataType_Int64},
	}}
	columnGroups := []storagecommon.ColumnGroup{
		{GroupID: 0, Columns: []int{0, 1}, Fields: []int64{common.TimeStampField, common.RowIDField}},
		{GroupID: 101, Columns: []int{2}, Fields: []int64{101}, Format: "parquet"},
	}
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: t.TempDir()}

	var gotWriterFormat string
	var gotSchemaBasedFormats []string
	var gotColumnGroups []storagecommon.ColumnGroup
	patch := mockey.Mock(newPackedRecordBatchWriter).To(
		func(_ string, _ *schemapb.CollectionSchema, _, _ int64, groups []storagecommon.ColumnGroup,
			_ *indexpb.StorageConfig, _ *indexcgopb.StoragePluginContext, validatePK bool, textRefsAsBinary bool,
			writerFormat string, schemaBasedFormats []string,
		) (*packedRecordBatchWriter, error) {
			assert.True(t, validatePK)
			assert.False(t, textRefsAsBinary)
			gotWriterFormat = writerFormat
			gotSchemaBasedFormats = append([]string(nil), schemaBasedFormats...)
			gotColumnGroups = append([]storagecommon.ColumnGroup(nil), groups...)
			return &packedRecordBatchWriter{}, nil
		}).Build()
	defer patch.UnPatch()

	w, err := newPackedManifestRecordWriter(1, 2, 3, schema,
		ChunkedBlobsWriter(func(_ []*Blob) error { return nil }),
		allocator.NewLocalAllocator(1, 1<<20),
		1024, 0, 0, columnGroups, cfg, nil, false, "", nil)
	require.NoError(t, err)
	require.NoError(t, w.initWriters(nil))

	assert.Equal(t, "vortex", gotWriterFormat)
	assert.Equal(t, []string{"vortex", "parquet"}, gotSchemaBasedFormats)
	require.Len(t, gotColumnGroups, 2)
	assert.Equal(t, "vortex", gotColumnGroups[0].Format)
	assert.Equal(t, "parquet", gotColumnGroups[1].Format)
	assert.Equal(t, gotColumnGroups, w.columnGroups)
}

func TestPackedManifestRecordWriter_TextRefsUseBinarySchema(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: common.TimeStampField, DataType: schemapb.DataType_Int64},
		{FieldID: common.RowIDField, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, DataType: schemapb.DataType_Text, Name: "doc"},
	}}
	columnGroups := []storagecommon.ColumnGroup{
		{GroupID: 0, Columns: []int{0, 1, 2}, Fields: []int64{common.TimeStampField, common.RowIDField, 101}},
	}
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: t.TempDir()}

	var gotSchema *arrow.Schema
	patch := mockey.Mock(packed.NewFFIPackedWriter).To(
		func(_ string, schema *arrow.Schema, _ []storagecommon.ColumnGroup,
			_ *indexpb.StorageConfig, _ *indexcgopb.StoragePluginContext,
			_ ...map[string]string,
		) (*packed.FFIPackedWriter, error) {
			gotSchema = schema
			return &packed.FFIPackedWriter{}, nil
		}).Build()
	defer patch.UnPatch()

	_, err := NewPackedRecordBatchWriter(
		t.TempDir(),
		schema,
		0,
		0,
		columnGroups,
		cfg,
		nil,
		"vortex",
		nil,
	)
	require.Error(t, err)
	require.Contains(t, err.Error(), "requires TEXT-aware writer")
	require.Nil(t, gotSchema)

	gotSchema = nil
	w, err := newPackedManifestRecordWriter(1, 2, 3, schema,
		ChunkedBlobsWriter(func(_ []*Blob) error { return nil }),
		allocator.NewLocalAllocator(1, 1<<20),
		1024, 0, 0, columnGroups, cfg, nil, true, "", nil)
	require.NoError(t, err)
	err = w.initWriters(nil)
	require.NoError(t, err)
	require.NotNil(t, gotSchema)
	require.Equal(t, arrow.BINARY, gotSchema.Field(2).Type.ID())
}

func TestPartialPackedRecordBatchWriter_TextRefsUseBinarySchema(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 101, DataType: schemapb.DataType_Text, Name: "doc", Nullable: true},
	}}
	columnGroups := []storagecommon.ColumnGroup{
		{GroupID: 101, Columns: []int{0}, Fields: []int64{101}},
	}
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: t.TempDir()}

	var gotSchema *arrow.Schema
	patch := mockey.Mock(packed.NewFFIPackedWriter).To(
		func(_ string, schema *arrow.Schema, _ []storagecommon.ColumnGroup,
			_ *indexpb.StorageConfig, _ *indexcgopb.StoragePluginContext,
			_ ...map[string]string,
		) (*packed.FFIPackedWriter, error) {
			gotSchema = schema
			return &packed.FFIPackedWriter{}, nil
		}).Build()
	defer patch.UnPatch()

	_, err := NewPartialPackedRecordBatchWriter(
		t.TempDir(), schema, 0, 0, columnGroups, cfg, nil, "vortex", nil,
	)
	require.Error(t, err)
	require.Contains(t, err.Error(), "requires TEXT-aware writer")
	require.Nil(t, gotSchema)

	w, err := NewPartialPackedRecordBatchWriterWithTextRefsAsBinary(
		t.TempDir(), schema, 0, 0, columnGroups, cfg, nil, "vortex", nil,
	)
	require.NoError(t, err)
	require.NotNil(t, w)
	require.NotNil(t, gotSchema)
	require.Equal(t, arrow.BINARY, gotSchema.Field(0).Type.ID())
}

func TestPackedManifestRecordWriter_UsesExplicitWriterFormat(t *testing.T) {
	params := paramtable.Get()
	require.NoError(t, params.Save(params.DataNodeCfg.StorageFormat.Key, "vortex"))
	defer params.Reset(params.DataNodeCfg.StorageFormat.Key)

	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: common.TimeStampField, DataType: schemapb.DataType_Int64},
		{FieldID: common.RowIDField, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, DataType: schemapb.DataType_Int64},
	}}
	columnGroups := []storagecommon.ColumnGroup{
		{GroupID: 0, Columns: []int{0, 1}, Fields: []int64{common.TimeStampField, common.RowIDField}},
		{GroupID: 101, Columns: []int{2}, Fields: []int64{101}},
	}
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: t.TempDir()}

	var gotWriterFormat string
	var gotSchemaBasedFormats []string
	patch := mockey.Mock(newPackedRecordBatchWriter).To(
		func(_ string, _ *schemapb.CollectionSchema, _, _ int64, _ []storagecommon.ColumnGroup,
			_ *indexpb.StorageConfig, _ *indexcgopb.StoragePluginContext, validatePK bool, textRefsAsBinary bool,
			writerFormat string, schemaBasedFormats []string,
		) (*packedRecordBatchWriter, error) {
			assert.True(t, validatePK)
			assert.False(t, textRefsAsBinary)
			gotWriterFormat = writerFormat
			gotSchemaBasedFormats = append([]string(nil), schemaBasedFormats...)
			return &packedRecordBatchWriter{}, nil
		}).Build()
	defer patch.UnPatch()

	w, err := newPackedManifestRecordWriter(1, 2, 3, schema,
		ChunkedBlobsWriter(func(_ []*Blob) error { return nil }),
		allocator.NewLocalAllocator(1, 1<<20),
		1024, 0, 0, columnGroups, cfg, nil, false, "parquet", nil)
	require.NoError(t, err)
	require.NoError(t, w.initWriters(nil))

	assert.Equal(t, "parquet", gotWriterFormat)
	assert.Equal(t, []string{"parquet", "parquet"}, gotSchemaBasedFormats)
}

func TestPackedTextManifestRecordWriter_FillsV3ColumnGroupFormats(t *testing.T) {
	params := paramtable.Get()
	require.NoError(t, params.Save(params.DataNodeCfg.StorageFormat.Key, "vortex"))
	defer params.Reset(params.DataNodeCfg.StorageFormat.Key)

	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: common.TimeStampField, DataType: schemapb.DataType_Int64},
		{FieldID: common.RowIDField, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, DataType: schemapb.DataType_Text, Name: "doc"},
	}}
	columnGroups := []storagecommon.ColumnGroup{
		{GroupID: 0, Columns: []int{0, 1}, Fields: []int64{common.TimeStampField, common.RowIDField}},
		{GroupID: 101, Columns: []int{2}, Fields: []int64{101}, Format: "parquet"},
	}
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: t.TempDir()}

	var gotWriterFormat string
	var gotSchemaBasedFormats []string
	var gotColumnGroups []storagecommon.ColumnGroup
	pluginContext := &indexcgopb.StoragePluginContext{EncryptionZoneId: 7, CollectionId: 1, EncryptionKey: "key"}
	var gotPluginContext *indexcgopb.StoragePluginContext
	patch := mockey.Mock(NewPackedTextBatchWriter).To(
		func(_ string, _ string, _ *schemapb.CollectionSchema, _, _ int64, groups []storagecommon.ColumnGroup,
			_ *indexpb.StorageConfig, _ []packed.TextColumnConfig, gotPlugin *indexcgopb.StoragePluginContext, writerFormat string, schemaBasedFormats []string,
		) (*packedTextBatchWriter, error) {
			gotPluginContext = gotPlugin
			gotWriterFormat = writerFormat
			gotSchemaBasedFormats = append([]string(nil), schemaBasedFormats...)
			gotColumnGroups = append([]storagecommon.ColumnGroup(nil), groups...)
			return &packedTextBatchWriter{}, nil
		}).Build()
	defer patch.UnPatch()

	w, err := NewPackedTextManifestRecordWriter(1, 2, 3, schema,
		ChunkedBlobsWriter(func(_ []*Blob) error { return nil }),
		allocator.NewLocalAllocator(1, 1<<20),
		1024, 0, 0, columnGroups, cfg, nil, pluginContext, "", nil)
	require.NoError(t, err)
	require.NoError(t, w.initWriters(nil))

	assert.Equal(t, "vortex", gotWriterFormat)
	assert.Equal(t, []string{"vortex", "parquet"}, gotSchemaBasedFormats)
	require.Len(t, gotColumnGroups, 2)
	assert.Equal(t, "vortex", gotColumnGroups[0].Format)
	assert.Equal(t, "parquet", gotColumnGroups[1].Format)
	assert.Equal(t, gotColumnGroups, w.columnGroups)
	assert.Same(t, pluginContext, gotPluginContext)
	assert.Same(t, pluginContext, w.storagePluginContext)
}

// TestSegmentManifestBasePath verifies that the V3 manifest base path stays
// consistent with the loon filesystem root for both storage types. For local
// storage the filesystem is rooted at localStorage.path, so the key must stay
// relative to it and minio.rootPath must NOT leak in (see #53051, #53052). For
// remote storage the logical minio.rootPath is a key prefix and must be kept.
func TestSegmentManifestBasePath(t *testing.T) {
	// One rule for every backend: <storage prefix>/insert_log/<coll>/<part>/<seg>.
	// The prefix is localStorage.path for local and minio.rootPath for remote;
	// the manifest stores the complete key and never a root-relative path.
	localCfg := &indexpb.StorageConfig{StorageType: "local", RootPath: "/var/lib/milvus/data"}
	assert.Equal(t, "/var/lib/milvus/data/insert_log/1/2/3",
		SegmentManifestBasePath(localCfg.GetRootPath(), 1, 2, 3))
	assert.Equal(t, "/var/lib/milvus/data/insert_log/1/2",
		SegmentPartitionBasePath(localCfg.GetRootPath(), 1, 2))

	remoteCfg := &indexpb.StorageConfig{StorageType: "minio", RootPath: "files"}
	assert.Equal(t, "files/insert_log/1/2/3",
		SegmentManifestBasePath(remoteCfg.GetRootPath(), 1, 2, 3))
	assert.Equal(t, "files/insert_log/1/2",
		SegmentPartitionBasePath(remoteCfg.GetRootPath(), 1, 2))

	// Bucket-root remote layouts keep working: an empty prefix adds nothing.
	bucketRootCfg := &indexpb.StorageConfig{StorageType: "remote", RootPath: ""}
	assert.Equal(t, "insert_log/1/2/3",
		SegmentManifestBasePath(bucketRootCfg.GetRootPath(), 1, 2, 3))
}

// TestPackedManifestRecordWriter_LocalStorageBasePath verifies that initWriters
// derives the complete key <localStorage.path>/insert_log/<c>/<p>/<s> for local
// storage, exactly as it derives <minio.rootPath>/insert_log/... for remote.
func TestPackedManifestRecordWriter_LocalStorageBasePath(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: common.TimeStampField, DataType: schemapb.DataType_Int64},
		{FieldID: common.RowIDField, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
	}}
	columnGroups := []storagecommon.ColumnGroup{
		{GroupID: 0, Columns: []int{0, 1}, Fields: []int64{common.TimeStampField, common.RowIDField}},
	}

	var gotBasePath string
	patch := mockey.Mock(newPackedRecordBatchWriter).To(
		func(basePath string, _ *schemapb.CollectionSchema, _, _ int64, _ []storagecommon.ColumnGroup,
			_ *indexpb.StorageConfig, _ *indexcgopb.StoragePluginContext, _ bool, _ bool,
			_ string, _ []string,
		) (*packedRecordBatchWriter, error) {
			gotBasePath = basePath
			return &packedRecordBatchWriter{}, nil
		}).Build()
	defer patch.UnPatch()

	root := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: root}

	w, err := newPackedManifestRecordWriter(1, 2, 3, schema,
		ChunkedBlobsWriter(func(_ []*Blob) error { return nil }),
		allocator.NewLocalAllocator(1, 1<<20),
		1024, 0, 0, columnGroups, cfg, nil, false, "", nil)
	require.NoError(t, err)
	require.NoError(t, w.initWriters(nil))

	assert.Equal(t, root+"/insert_log/1/2/3", w.basePath)
	assert.Equal(t, root+"/insert_log/1/2/3", gotBasePath)
}

func TestManifestRecordReader_ResolvesOutOfLineTextLob(t *testing.T) {
	const textFieldID = int64(101)
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: common.RowIDField, Name: "row_id", DataType: schemapb.DataType_Int64},
		{FieldID: common.TimeStampField, Name: "timestamp", DataType: schemapb.DataType_Int64},
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: textFieldID, Name: "text", DataType: schemapb.DataType_Text},
	}}
	rootPath := t.TempDir()
	segmentPath := SegmentManifestBasePath(rootPath, 1, 2, 3)
	config := &indexpb.StorageConfig{StorageType: "local", RootPath: rootPath}
	columnGroups := []storagecommon.ColumnGroup{{
		GroupID: 0,
		Columns: []int{0, 1, 2, 3},
		Fields:  []int64{common.RowIDField, common.TimeStampField, 100, textFieldID},
	}}
	textConfig := []packed.TextColumnConfig{{
		FieldID:             textFieldID,
		LobBasePath:         path.Join(SegmentPartitionBasePath(rootPath, 1, 2), "lobs", "101"),
		InlineThreshold:     1,
		MaxLobFileBytes:     1 << 20,
		FlushThresholdBytes: 1,
	}}

	w, err := NewPackedTextBatchWriter("", segmentPath, schema, 0, 0,
		columnGroups, config, textConfig, nil, "parquet", []string{"parquet"})
	require.NoError(t, err)

	arrowSchema, err := ConvertToArrowSchema(schema, true)
	require.NoError(t, err)
	builder := array.NewRecordBuilder(memory.DefaultAllocator, arrowSchema)
	builder.Field(0).(*array.Int64Builder).AppendValues([]int64{1, 2}, nil)
	builder.Field(1).(*array.Int64Builder).AppendValues([]int64{10, 20}, nil)
	builder.Field(2).(*array.Int64Builder).AppendValues([]int64{1000, 2000}, nil)
	wantText := []string{"external text one", "external text two"}
	builder.Field(3).(*array.StringBuilder).AppendValues(wantText, nil)
	rawRecord := builder.NewRecord()
	builder.Release()
	record := NewSimpleArrowRecord(rawRecord, map[FieldID]int{
		common.RowIDField:     0,
		common.TimeStampField: 1,
		100:                   2,
		textFieldID:           3,
	})
	defer record.Release()
	require.NoError(t, w.Write(record))
	output, err := w.Close()
	require.NoError(t, err)
	require.NotNil(t, output)
	defer output.Destroy()

	manifest, err := packed.CommitManifestUpdates(packed.MarshalManifestPath(segmentPath, packed.ManifestEarliest), config,
		&packed.ManifestUpdates{NewFiles: output})
	require.NoError(t, err)
	lobFiles, err := packed.GetManifestLobFiles(manifest, config)
	require.NoError(t, err)
	require.NotEmpty(t, lobFiles)

	// Snapshot import derives LOB paths from the manifest, while compaction
	// supplies source-specific paths. Both must retain logical TEXT decoding.
	for _, tc := range []struct {
		name string
		open func() (RecordReader, error)
	}{
		{"snapshot import", func() (RecordReader, error) {
			return NewManifestRecordReader(context.Background(), manifest, schema,
				WithVersion(StorageV3), WithStorageConfig(config), WithResolveTextLob())
		}},
		{"explicit source LOB paths", func() (RecordReader, error) {
			return NewTextDecodedManifestReader(manifest, schema, 1024, config, textConfig, nil)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reader, err := tc.open()
			require.NoError(t, err)
			defer reader.Close()

			got, err := reader.Next()
			require.NoError(t, err)
			textColumn, ok := got.Column(textFieldID).(*array.String)
			require.True(t, ok)
			gotText := make([]string, textColumn.Len())
			for i := range gotText {
				gotText[i] = textColumn.Value(i)
			}
			assert.Equal(t, wantText, gotText)
		})
	}
}

func TestManifestRecordReader_ForwardsPluginContextToSegmentReader(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "text", DataType: schemapb.DataType_Text},
	}}
	pluginContext := &indexcgopb.StoragePluginContext{
		EncryptionZoneId: 1,
		CollectionId:     2,
		EncryptionKey:    "key",
	}

	presentPatch := mockey.Mock(packed.GetManifestFieldIDs).Return(map[int64]struct{}{100: {}, 101: {}}, nil).Build()
	defer presentPatch.UnPatch()

	var capturedPlugin *indexcgopb.StoragePluginContext
	var capturedTextCols []packed.TextColumnConfig
	openPatch := mockey.Mock(packed.NewFFISegmentReader).To(
		func(_ string, _ *arrow.Schema, _ []string, _ int64, _ *indexpb.StorageConfig,
			textColumns []packed.TextColumnConfig, gotPlugin *indexcgopb.StoragePluginContext,
		) (*packed.FFISegmentReader, error) {
			capturedTextCols = textColumns
			capturedPlugin = gotPlugin
			return nil, merr.ErrIoKeyNotFound
		},
	).Build()
	defer openPatch.UnPatch()

	reader, err := NewManifestRecordReader(
		context.Background(),
		packed.MarshalManifestPath("insert_log/1/2/3", 1),
		schema,
		WithVersion(StorageV3),
		WithStorageConfig(&indexpb.StorageConfig{StorageType: "local", RootPath: t.TempDir()}),
		WithPluginContext(pluginContext),
		WithResolveTextLob(),
	)
	require.Nil(t, reader)
	require.ErrorIs(t, err, merr.ErrIoKeyNotFound)
	assert.Same(t, pluginContext, capturedPlugin)
	require.Len(t, capturedTextCols, 1)
	assert.Equal(t, int64(101), capturedTextCols[0].FieldID)
}

func TestPackedTextManifestRecordWriter_PreservesRetryableError(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: common.TimeStampField, Name: "ts", DataType: schemapb.DataType_Int64},
		{FieldID: common.RowIDField, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "doc", DataType: schemapb.DataType_Text},
	}}
	columnGroups := []storagecommon.ColumnGroup{
		{GroupID: 0, Columns: []int{0, 1, 2}, Fields: []int64{common.TimeStampField, common.RowIDField, 101}},
	}
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: t.TempDir()}
	transientErr := merr.WrapErrServiceUnavailable("kms timeout")
	require.True(t, merr.IsRetryableErr(transientErr))

	segPatch := mockey.Mock(packed.NewFFISegmentWriter).Return(nil, transientErr).Build()
	defer segPatch.UnPatch()

	w, err := NewPackedTextManifestRecordWriter(
		1, 2, 3, schema,
		ChunkedBlobsWriter(func(_ []*Blob) error { return nil }),
		allocator.NewLocalAllocator(1, 1<<20),
		1024, 0, 0, columnGroups, cfg,
		[]packed.TextColumnConfig{{FieldID: 101, LobBasePath: path.Join(cfg.RootPath, "lobs/101")}},
		&indexcgopb.StoragePluginContext{EncryptionZoneId: 1, CollectionId: 1, EncryptionKey: "k"},
		"", nil,
	)
	require.NoError(t, err)
	err = w.initWriters(nil)
	require.Error(t, err)
	assert.True(t, merr.IsRetryableErr(err), "transient KMS error must stay retriable: %v", err)
	assert.ErrorIs(t, err, merr.ErrServiceUnavailable)

	packedPatch := mockey.Mock(packed.NewFFIPackedWriter).Return(nil, transientErr).Build()
	defer packedPatch.UnPatch()

	pw, err := newPackedManifestRecordWriter(
		1, 2, 3, schema,
		ChunkedBlobsWriter(func(_ []*Blob) error { return nil }),
		allocator.NewLocalAllocator(1, 1<<20),
		1024, 0, 0, columnGroups, cfg,
		&indexcgopb.StoragePluginContext{EncryptionZoneId: 1, CollectionId: 1, EncryptionKey: "k"},
		true, "", nil,
	)
	require.NoError(t, err)
	err = pw.initWriters(nil)
	require.Error(t, err)
	assert.True(t, merr.IsRetryableErr(err), "transient KMS error must stay retriable: %v", err)
	assert.ErrorIs(t, err, merr.ErrServiceUnavailable)
}

func TestPackedTextManifestRecordWriter_WritePreservesTransientAndPermanentClassification(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: common.TimeStampField, Name: "ts", DataType: schemapb.DataType_Int64},
		{FieldID: common.RowIDField, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "doc", DataType: schemapb.DataType_Text},
	}}
	columnGroups := []storagecommon.ColumnGroup{
		{GroupID: 0, Columns: []int{0, 1, 2}, Fields: []int64{common.TimeStampField, common.RowIDField, 101}},
	}
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: t.TempDir()}

	buildRecord := func() Record {
		tsBuilder := array.NewInt64Builder(memory.DefaultAllocator)
		defer tsBuilder.Release()
		tsBuilder.AppendValues([]int64{100}, nil)

		pkBuilder := array.NewInt64Builder(memory.DefaultAllocator)
		defer pkBuilder.Release()
		pkBuilder.AppendValues([]int64{1}, nil)

		docBuilder := array.NewBinaryBuilder(memory.DefaultAllocator, arrow.BinaryTypes.Binary)
		defer docBuilder.Release()
		docBuilder.Append([]byte("lob-ref"))

		return NewSimpleArrowRecord(
			array.NewRecord(
				arrow.NewSchema([]arrow.Field{
					{Name: "ts", Type: arrow.PrimitiveTypes.Int64},
					{Name: "pk", Type: arrow.PrimitiveTypes.Int64},
					{Name: "doc", Type: arrow.BinaryTypes.Binary},
				}, nil),
				[]arrow.Array{tsBuilder.NewArray(), pkBuilder.NewArray(), docBuilder.NewArray()},
				1,
			),
			map[FieldID]int{common.TimeStampField: 0, common.RowIDField: 1, 101: 2},
		)
	}

	for _, tc := range []struct {
		name          string
		writeErr      error
		wantSentinel  error
		wantRetryable bool
	}{
		{
			name:          "transient_kms_error_during_rewrite",
			writeErr:      merr.WrapErrServiceUnavailableErr(packed.ErrLoonTransient, "write segment batch failed with transient error"),
			wantSentinel:  packed.ErrLoonTransient,
			wantRetryable: true,
		},
		{
			name:          "permanent_kms_error_during_rewrite",
			writeErr:      merr.WrapErrStorage(packed.ErrLoonPermanent, "write segment batch failed"),
			wantSentinel:  packed.ErrLoonPermanent,
			wantRetryable: false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := buildRecord()
			defer rec.Release()

			newPatch := mockey.Mock(packed.NewFFISegmentWriter).Return(&packed.FFISegmentWriter{}, nil).Build()
			defer newPatch.UnPatch()
			writePatch := mockey.Mock((*packed.FFISegmentWriter).Write).Return(tc.writeErr).Build()
			defer writePatch.UnPatch()

			w, err := NewPackedTextManifestRecordWriter(
				1, 2, 3, schema,
				ChunkedBlobsWriter(func(_ []*Blob) error { return nil }),
				allocator.NewLocalAllocator(1, 1<<20),
				1024, 0, 0, columnGroups, cfg,
				[]packed.TextColumnConfig{{FieldID: 101, LobBasePath: path.Join(cfg.RootPath, "lobs/101"), RewriteMode: true}},
				&indexcgopb.StoragePluginContext{EncryptionZoneId: 1, CollectionId: 1, EncryptionKey: "k"},
				"", nil,
			)
			require.NoError(t, err)

			err = w.Write(rec)
			require.Error(t, err)
			assert.ErrorIs(t, err, tc.wantSentinel)
			assert.Equal(t, tc.wantRetryable, merr.IsRetryableErr(err))
			wireErr := merr.Error(merr.Status(err))
			assert.Equal(t, tc.wantRetryable, merr.IsRetryableErr(wireErr), "wire projection mismatch: %v", wireErr)
		})
	}
}

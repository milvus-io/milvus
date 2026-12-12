// Licensed to the LF AI & Data foundation under one or more contributor
// license agreements. See the NOTICE file distributed with this work for
// additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

package importv3

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/testutil"
	"github.com/milvus-io/milvus/pkg/v3/common"
)

// bucketTestPolicy never cuts on its own and never splits a sort input: these
// tests drive the spill and the cut explicitly.
func bucketTestPolicy() *fragmentPolicy {
	return &fragmentPolicy{target: 1 << 40, sortInput: 1 << 40, overhead: 600}
}

// newBucketTestFixture builds a bucket table over one (vchannel, partition)
// bucket plus the spill area its drained tails go to.
func newBucketTestFixture(t *testing.T) (*bucketTable, *SpillManager, bucketKey) {
	t.Helper()
	spill, err := NewSpillManager(t.TempDir(), spillTestSchema(), 1)
	require.NoError(t, err)
	t.Cleanup(func() { _ = spill.Close() })
	key := bucketKey{vchannelOrdinal: 0, partitionOrdinal: 0}
	return newBucketTable(bucketTestPolicy(), 1), spill, key
}

// routePieces routes count in-memory pieces of rows rows each into key's bucket
// through the table, so the bucket and the table both account them, and returns
// the accounted bytes charged.
func routePieces(t *testing.T, table *bucketTable, key bucketKey, pkStart int64, count, rows int) int64 {
	t.Helper()
	var accounted int64
	for i := 0; i < count; i++ {
		data, logical := spillTestBatch(pkStart+int64(i*rows), rows)
		mem := logical + table.policy.overhead
		require.Nil(t, table.add(key, data, mem, logical), "the fixture policy must not cut on its own")
		accounted += mem
	}
	return accounted
}

// requireZeroedPieceTail pins the bucket's piece invariant: every slot of the
// backing array past len is the zero piece. A drained slot that keeps its
// *storage.InsertData stays reachable for the GC, which scans the whole
// allocation and not the slice length, so the accounted bytes a spill reports
// as freed would never actually leave the heap.
func requireZeroedPieceTail(t *testing.T, b *bucket) {
	t.Helper()
	backing := b.pieces[:cap(b.pieces)]
	for i := len(b.pieces); i < len(backing); i++ {
		require.Nil(t, backing[i].mem, "slot %d past len %d still references a drained InsertData", i, len(b.pieces))
		require.Nil(t, backing[i].disk, "slot %d past len %d still references a spilled range", i, len(b.pieces))
	}
}

// TestBucketSpillDropsDrainedPieceReferences pins that a spill really releases
// the tail it drained: the bucket collapses into one unsplittable on-disk piece,
// the freed bytes it reports are the bytes it held, the segment totals survive
// (the flushed fragment covers everything the bucket ever received) and no slot
// of the backing array past the new len still references a drained InsertData.
// Without that last part the accounting reads zero while the heap keeps every
// routed chunk alive, and the free-memory checkpoint has nothing left to spill.
func TestBucketSpillDropsDrainedPieceReferences(t *testing.T) {
	table, spill, key := newBucketTestFixture(t)
	accounted := routePieces(t, table, key, 0, 3, 4)
	b := table.buckets[key]
	require.Len(t, b.pieces, 3)
	require.Equal(t, accounted, b.bytes)
	require.Equal(t, accounted, table.memBytes())
	logicalBytes, rows := b.logicalBytes, b.rows
	require.Positive(t, logicalBytes)

	freed, err := table.spillBucket(spill, b)
	require.NoError(t, err)

	require.Equal(t, accounted, freed, "a spill frees exactly the accounted bytes the tail held")
	require.Len(t, b.pieces, 1, "the drained tail collapses into one on-disk piece")
	require.NotNil(t, b.pieces[0].disk)
	require.Nil(t, b.pieces[0].mem)
	require.Zero(t, b.bytes)
	require.Zero(t, table.memBytes())
	require.Equal(t, logicalBytes, b.logicalBytes, "a spill keeps the segment totals")
	require.Equal(t, rows, b.rows)
	require.Equal(t, logicalBytes, b.pieces[0].logical)
	require.Equal(t, rows, b.pieces[0].rows)
	require.Greater(t, cap(b.pieces), len(b.pieces),
		"the drained slots must still sit inside the backing array for the assertions below to bite")
	requireZeroedPieceTail(t, b)

	// The drained rows still come back through the range the piece carries.
	_, gotRows, pks := readRange(t, spill, *b.pieces[0].disk)
	require.Equal(t, int(rows), gotRows)
	for i, pk := range pks {
		require.Equal(t, int64(i), pk)
	}
}

// TestBucketRespillKeepsLeadingDiskPieceAndDropsTail pins the second spill of
// one bucket, the path where a stale reference really hides: the pieces routed
// after the first spill land in the very slots it drained, so the tail the
// second spill drops is only partly overwritten by the append that installs the
// new on-disk piece. The leading disk piece must survive untouched and readable
// while every slot past the new len goes back to zero.
func TestBucketRespillKeepsLeadingDiskPieceAndDropsTail(t *testing.T) {
	table, spill, key := newBucketTestFixture(t)
	first := routePieces(t, table, key, 0, 3, 4)
	b := table.buckets[key]
	freed, err := table.spillBucket(spill, b)
	require.NoError(t, err)
	require.Equal(t, first, freed)
	lead := *b.pieces[0].disk

	// Route three more pieces into the already spilled bucket.
	second := routePieces(t, table, key, 100, 3, 4)
	require.Len(t, b.pieces, 4)
	require.Equal(t, second, b.bytes)
	require.Equal(t, lead, *b.pieces[0].disk, "routing must leave the leading on-disk piece alone")
	require.Equal(t, cap(b.pieces), len(b.pieces),
		"the new pieces must reuse the slots the first spill drained, not a fresh array")
	logicalBytes, rows := b.logicalBytes, b.rows

	freed, err = table.spillBucket(spill, b)
	require.NoError(t, err)

	require.Equal(t, second, freed, "the second spill frees only the bytes routed after the first")
	require.Len(t, b.pieces, 2, "the leading disk piece is kept and the new tail collapses into one more")
	require.Equal(t, lead, *b.pieces[0].disk, "the first spill's range must survive the second")
	require.NotNil(t, b.pieces[1].disk)
	require.Nil(t, b.pieces[1].mem)
	require.Zero(t, b.bytes)
	require.Zero(t, table.memBytes())
	require.Equal(t, logicalBytes, b.logicalBytes, "a spill keeps the segment totals")
	require.Equal(t, rows, b.rows)
	require.Greater(t, cap(b.pieces), len(b.pieces),
		"the drained slots must still sit inside the backing array for the assertions below to bite")
	requireZeroedPieceTail(t, b)

	// Both ranges read back: the leading one was not clobbered by the drop of
	// the tail that followed it.
	_, rows1, pks1 := readRange(t, spill, lead)
	require.Equal(t, 12, rows1)
	for i, pk := range pks1 {
		require.Equal(t, int64(i), pk)
	}
	_, rows2, pks2 := readRange(t, spill, *b.pieces[1].disk)
	require.Equal(t, 12, rows2)
	for i, pk := range pks2 {
		require.Equal(t, int64(100+i), pk)
	}
}

// TestBucketCutAfterSpillDrainsBucketAndBalancesTable pins that a cut of an
// already spilled bucket still behaves: the on-disk piece leaves for the
// detached write as one input carrying its range and no accounted bytes, the
// bucket drops its pieces entirely (so the backing array it shared goes out of
// scope), and the table's accounting stays balanced across route -> spill -> cut.
func TestBucketCutAfterSpillDrainsBucketAndBalancesTable(t *testing.T) {
	table, spill, key := newBucketTestFixture(t)
	accounted := routePieces(t, table, key, 0, 3, 4)
	b := table.buckets[key]
	logicalBytes, rows := b.logicalBytes, b.rows

	freed, err := table.spillBucket(spill, b)
	require.NoError(t, err)
	require.Equal(t, accounted, freed)
	spilled := *b.pieces[0].disk

	inputs := table.cut(b)

	require.Nil(t, b.pieces)
	require.Zero(t, b.bytes)
	require.Zero(t, b.logicalBytes)
	require.Zero(t, b.rows)
	require.Zero(t, table.memBytes(),
		"routing charged the table, the spill freed it and the cut must not double-count")
	require.Len(t, inputs, 1)
	require.Len(t, inputs[0].pieces, 1)
	require.Equal(t, spilled, *inputs[0].pieces[0].disk)
	require.Equal(t, logicalBytes, inputs[0].logicalBytes)
	require.Equal(t, rows, inputs[0].rows)
	require.Zero(t, inputs[0].accounted, "a spilled piece contributes no accounted bytes to the write")
	require.Equal(t, []SpillRange{spilled}, inputs[0].ranges())
	requireZeroedPieceTail(t, b)
}

// TestBucketCutOnRowLimit pins the row limit of a fragment: a bucket is cut
// before the chunk that would take it past maxRows rows, while its bytes are
// far below the byte target, and a single chunk above the limit is kept whole.
func TestBucketCutOnRowLimit(t *testing.T) {
	policy := bucketTestPolicy()
	policy.maxRows = 250
	table := newBucketTable(policy, 1)
	key := bucketKey{vchannelOrdinal: 0, partitionOrdinal: 0}
	add := func(pkStart int64, rows int) []fragmentInput {
		data, logical := spillTestBatch(pkStart, rows)
		return table.add(key, data, logical+policy.overhead, logical)
	}
	sumRows := func(inputs []fragmentInput) int64 {
		var rows int64
		for _, in := range inputs {
			rows += in.rows
		}
		return rows
	}

	require.Nil(t, add(0, 100))
	require.Nil(t, add(100, 100))
	// 200 + 100 would pass 250: the 200 rows are cut, the chunk starts the next fragment.
	cut := add(200, 100)
	require.Equal(t, int64(200), sumRows(cut))
	require.Equal(t, int64(100), table.buckets[key].rows)

	// 100 + 150 is exactly the limit: no cut.
	require.Nil(t, add(300, 150))
	require.Equal(t, int64(250), table.buckets[key].rows)

	// A chunk above the limit cuts what was there and is not split itself.
	cut = add(450, 400)
	require.Equal(t, int64(250), sumRows(cut))
	require.Equal(t, int64(400), table.buckets[key].rows)
	cut = add(850, 1)
	require.Equal(t, int64(400), sumRows(cut))

	// Without a limit the rows never cut.
	unlimited := newBucketTable(bucketTestPolicy(), 1)
	for i := 0; i < 10; i++ {
		data, logical := spillTestBatch(int64(i*100), 100)
		require.Nil(t, unlimited.add(key, data, logical, logical))
	}
}

// TestSplitChunkByRows pins that a routed chunk above the fragment row limit is
// split into consecutive chunks of at most that many rows, keeping every row in
// order, and that a chunk within the limit is passed through without a copy.
func TestSplitChunkByRows(t *testing.T) {
	schema := spillTestSchema()
	data, _ := spillTestBatch(1000, 1050)

	chunks, err := splitChunkByRows(schema, data, 0)
	require.NoError(t, err)
	require.Len(t, chunks, 1)
	require.Same(t, data, chunks[0])

	chunks, err = splitChunkByRows(schema, data, 1050)
	require.NoError(t, err)
	require.Len(t, chunks, 1)
	require.Same(t, data, chunks[0])

	chunks, err = splitChunkByRows(schema, data, 400)
	require.NoError(t, err)
	require.Len(t, chunks, 3)
	next := int64(1000)
	for i, want := range []int{400, 400, 250} {
		require.Equal(t, want, chunks[i].GetRowNum())
		require.Len(t, chunks[i].Data, len(data.Data))
		for row := 0; row < want; row++ {
			require.Equal(t, next, chunks[i].Data[100].GetRow(row))
			require.Equal(t, "note", chunks[i].Data[101].GetRow(row))
			require.Equal(t, next, chunks[i].Data[common.RowIDField].GetRow(row))
			next++
		}
	}
	require.Equal(t, int64(2050), next)
}

// TestSplitChunkByRowsFieldTypes pins that the split keeps the values of every
// column type a fragment can carry, nullable ones included.
func TestSplitChunkByRowsFieldTypes(t *testing.T) {
	dim := []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "8"}}
	maxLen := []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: "64"}}
	maxCap := []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "8"}}
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "b", DataType: schemapb.DataType_Bool},
		{FieldID: 102, Name: "i8", DataType: schemapb.DataType_Int8},
		{FieldID: 103, Name: "i16", DataType: schemapb.DataType_Int16},
		{FieldID: 104, Name: "i32", DataType: schemapb.DataType_Int32, Nullable: true},
		{FieldID: 105, Name: "f", DataType: schemapb.DataType_Float},
		{FieldID: 106, Name: "d", DataType: schemapb.DataType_Double, Nullable: true},
		{FieldID: 107, Name: "s", DataType: schemapb.DataType_VarChar, TypeParams: maxLen, Nullable: true},
		{FieldID: 108, Name: "j", DataType: schemapb.DataType_JSON},
		{FieldID: 109, Name: "arr", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int32, TypeParams: maxCap},
		{FieldID: 110, Name: "fv", DataType: schemapb.DataType_FloatVector, TypeParams: dim},
		{FieldID: 111, Name: "bv", DataType: schemapb.DataType_BinaryVector, TypeParams: dim},
		{FieldID: 112, Name: "sv", DataType: schemapb.DataType_SparseFloatVector},
	}}
	const rows = 257
	data, err := testutil.CreateInsertData(schema, rows)
	require.NoError(t, err)
	require.Equal(t, rows, data.GetRowNum())

	chunks, err := splitChunkByRows(schema, data, 100)
	require.NoError(t, err)
	require.Len(t, chunks, 3)
	row := 0
	for _, chunk := range chunks {
		require.LessOrEqual(t, chunk.GetRowNum(), 100)
		require.Len(t, chunk.Data, len(data.Data))
		for i := 0; i < chunk.GetRowNum(); i++ {
			for fieldID, source := range data.Data {
				require.Equal(t, source.GetRow(row), chunk.Data[fieldID].GetRow(i), "field %d row %d", fieldID, row)
			}
			row++
		}
	}
	require.Equal(t, rows, row)
}

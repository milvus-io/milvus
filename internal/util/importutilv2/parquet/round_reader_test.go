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

package parquet

import (
	"bytes"
	"context"
	"io"
	"math"
	"net"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/arrow/go/v17/parquet/file"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/util/importutilv2/common"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
)

type roundCountingReader struct {
	*bytes.Reader
	reads *atomic.Int64
}

func (c *roundCountingReader) ReadAt(p []byte, off int64) (int, error) {
	c.reads.Add(1)
	return c.Reader.ReadAt(p, off)
}

func newTestRanges(t *testing.T, ctx context.Context, cm *mocks.ChunkManager, size int64) *roundRangeReaderAt {
	t.Helper()
	cm.EXPECT().Size(mock.Anything, "source.parquet").Return(size, nil).Once()
	base, err := common.NewSizingReaderAt(ctx, cm, "source.parquet")
	require.NoError(t, err)
	return &roundRangeReaderAt{SizingReaderAt: base, ctx: ctx}
}

func newTestRoundReader(t *testing.T, base *roundCountingReader) *roundRangeReaderAt {
	t.Helper()
	cm := mocks.NewChunkManager(t)
	cm.EXPECT().ReadAt(mock.Anything, "source.parquet", mock.Anything, mock.Anything).RunAndReturn(
		func(_ context.Context, _ string, off, length int64) ([]byte, error) {
			b := make([]byte, length)
			n, err := base.ReadAt(b, off)
			return b[:n], err
		}).Maybe()
	return newTestRanges(t, t.Context(), cm, base.Size())
}

func TestCoalesceRoundSpans(t *testing.T) {
	ranges := []chunkRange{
		{start: 0, end: 100},
		{start: 100, end: 250},
		{start: 250, end: 400},
		{start: 450, end: 500},  // gap [400, 450)
		{start: 500, end: 1200}, // 700 bytes > maxSpanBytes(500)
	}
	spans := coalesceRoundSpans(ranges, 500)
	require.Len(t, spans, 3)
	assert.Equal(t, readSpan{startOffset: 0, endOffset: 400, firstSlot: 0, lastSlot: 2}, spans[0])
	assert.Equal(t, readSpan{startOffset: 450, endOffset: 500, firstSlot: 3, lastSlot: 3}, spans[1])
	assert.Equal(t, readSpan{startOffset: 500, endOffset: 1200, firstSlot: 4, lastSlot: 4}, spans[2])
}

func TestRoundRangeReaderAt_CoalescedRead(t *testing.T) {
	payload := make([]byte, 4096)
	for i := range payload {
		payload[i] = byte(i % 251)
	}
	var reads atomic.Int64
	base := &roundCountingReader{Reader: bytes.NewReader(payload), reads: &reads}
	rr := newTestRoundReader(t, base)
	rr.ranges = []chunkRange{
		{start: 100, end: 1100},
		{start: 1100, end: 2100},
		{start: 2100, end: 3100},
		{start: 3100, end: 4000},
	}
	rr.rounds = []readRound{{start: 0, end: 4, bytes: 3900}}
	rr.budget = 16 << 20

	prevProcs := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(prevProcs)

	buf := make([]byte, 100)
	for i, chunk := range rr.ranges {
		n, err := rr.ReadAt(buf, chunk.start+50)
		require.NoError(t, err)
		require.Equal(t, 100, n, "chunk %d", i)
		assert.Equal(t, payload[chunk.start+50:chunk.start+150], buf)
	}
	// All 4 contiguous column chunks within one round must be fetched in 1 coalesced ReadAt.
	assert.Equal(t, int64(1), reads.Load())
	assert.NoError(t, rr.Close())
	assert.Equal(t, io.EOF, func() error {
		_, err := base.ReadAt(buf, int64(len(payload)))
		return err
	}())
}

func TestRoundReaderCrossesBudgetAndReadsOversizedGroup(t *testing.T) {
	payload := []byte("abcdefghijklmnop")
	var reads atomic.Int64
	rr := newTestRoundReader(t, &roundCountingReader{Reader: bytes.NewReader(payload), reads: &reads})
	defer rr.Close()
	rr.ranges = []chunkRange{{0, 4}, {4, 8}, {8, 16}}
	rr.budget = 4
	rr.rounds = []readRound{{0, 1, 4}, {1, 2, 4}, {2, 3, 8}}
	buf := make([]byte, 10)
	n, err := rr.ReadAt(buf, 2)
	require.NoError(t, err)
	require.Equal(t, len(buf), n)
	require.Equal(t, payload[2:12], buf)
	require.EqualValues(t, 3, reads.Load())
	require.Empty(t, rr.windows[0].data)
}

func TestRoundReaderUsesObjectSizeWithoutOpeningStream(t *testing.T) {
	const path = "source.parquet"
	data := writePlainParquetInt64(t, 32)
	cm := cmServingBytes(t, path, data)
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "v", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
	}}
	r, err := NewReader(t.Context(), cm, schema, path, 1<<20)
	require.NoError(t, err)
	defer r.Close()
	require.Equal(t, []int64{32}, r.roundRows)
	rows, err := r.Read()
	require.NoError(t, err)
	require.Equal(t, 32, rows.GetRowNum())
	require.Equal(t, int64(0), rows.Data[100].GetRow(31))
	size, err := r.Size()
	require.NoError(t, err)
	require.Equal(t, int64(len(data)), size)
	cm.AssertNumberOfCalls(t, "Reader", 0)
	cm.AssertNumberOfCalls(t, "Size", 1)
}

func TestRoundReaderInvalidMetadataFallsBackToBase(t *testing.T) {
	data := writePlainParquetInt64(t, 32)
	for _, tc := range []string{"negative", "overflow", "overlap", "past EOF"} {
		t.Run(tc, func(t *testing.T) {
			var reads atomic.Int64
			rr := newTestRoundReader(t, &roundCountingReader{Reader: bytes.NewReader(data), reads: &reads})
			pr, err := file.NewParquetReader(rr)
			require.NoError(t, err)
			defer pr.Close()
			meta := pr.MetaData()
			group := meta.GetRowGroups()[0]
			column := group.GetColumns()[0].GetMetaData()
			switch tc {
			case "negative":
				column.DataPageOffset = -1
			case "overflow":
				column.TotalCompressedSize = math.MaxInt64
			case "overlap":
				meta.RowGroups = append(meta.RowGroups, group)
			case "past EOF":
				column.TotalCompressedSize = int64(len(data))
			}
			reads.Store(0)
			rr.setParquetReader(pr, int64(len(data)), map[int]bool{0: true})
			require.Empty(t, rr.ranges)
			buf := make([]byte, 4)
			n, err := rr.ReadAt(buf, 0)
			require.NoError(t, err)
			require.Equal(t, len(buf), n)
			require.Equal(t, data[:4], buf)
			require.EqualValues(t, 1, reads.Load())
		})
	}
}

func TestRoundReadCountKeepsColumnsAligned(t *testing.T) {
	r := reader{count: 5, roundRows: []int64{3, 0, 8}}
	for _, want := range []int64{3, 5, 3, 5} {
		require.Equal(t, want, r.nextReadCount())
	}
}

func TestLateColumnReadPreservesCurrentRound(t *testing.T) {
	payload := []byte("abcdefgh")
	var reads atomic.Int64
	rr := newTestRoundReader(t, &roundCountingReader{Reader: bytes.NewReader(payload), reads: &reads})
	defer rr.Close()
	rr.ranges = []chunkRange{{0, 4}, {4, 8}}
	rr.budget = 4
	rr.rounds = []readRound{{0, 1, 4}, {1, 2, 4}}
	for _, offset := range []int64{0, 4, 1, 5} {
		var buf [1]byte
		_, err := rr.ReadAt(buf[:], offset)
		require.NoError(t, err)
		require.Equal(t, payload[offset], buf[0])
	}
	require.EqualValues(t, 3, reads.Load())
}

func TestRoundReaderIndependentRangeRequests(t *testing.T) {
	prev := runtime.GOMAXPROCS(2)
	defer runtime.GOMAXPROCS(prev)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	cm := mocks.NewChunkManager(t)
	started := make(chan struct{})
	var count atomic.Int32
	data := []byte("abcd-efgh")
	cm.EXPECT().ReadAt(mock.Anything, "source.parquet", mock.Anything, int64(4)).RunAndReturn(
		func(ctx context.Context, _ string, off, length int64) ([]byte, error) {
			if count.Add(1) == 2 {
				close(started)
			}
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-started:
				return data[off : off+length], nil
			}
		}).Twice()
	rr := newTestRanges(t, ctx, cm, int64(len(data)))
	rr.ranges = []chunkRange{{0, 4}, {5, 9}}
	rr.budget = 8
	rr.rounds = []readRound{{0, 2, 8}}
	var buf [4]byte
	for _, off := range []int64{0, 5} {
		n, err := rr.ReadAt(buf[:], off)
		require.NoError(t, err)
		require.Equal(t, len(buf), n)
		require.Equal(t, data[off:off+4], buf[:])
	}
}

func TestRoundReaderRangeFailure(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{{"short", nil}, {"short EOF", io.EOF}, {"canceled", context.Canceled}} {
		t.Run(tc.name, func(t *testing.T) {
			cm := mocks.NewChunkManager(t)
			cm.EXPECT().ReadAt(mock.Anything, "source.parquet", int64(0), int64(4)).Return([]byte("a"), tc.err).Once()
			rr := newTestRanges(t, retry.WithMaxAttemptsContext(t.Context(), 1), cm, 4)
			rr.ranges = []chunkRange{{0, 4}}
			rr.budget = 4
			rr.rounds = []readRound{{0, 1, 4}}
			_, err := rr.ReadAt(make([]byte, 4), 0)
			if tc.err == context.Canceled {
				require.ErrorIs(t, err, context.Canceled)
			} else {
				require.True(t, common.IsTypedIOErr(err))
			}
			require.Empty(t, rr.windows)
		})
	}
}

func TestOversizedGroupReadsColumnsConcurrently(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	cm := mocks.NewChunkManager(t)
	started := make(chan struct{})
	release := make(chan struct{})
	cm.EXPECT().ReadAt(mock.Anything, "source.parquet", int64(0), int64(4)).RunAndReturn(
		func(ctx context.Context, _ string, _, _ int64) ([]byte, error) {
			close(started)
			select {
			case <-release:
				return []byte("abcd"), nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}).Once()
	cm.EXPECT().ReadAt(mock.Anything, "source.parquet", int64(8), int64(4)).Return([]byte("ijkl"), nil).Once()
	rr := newTestRanges(t, ctx, cm, 16)
	rr.ranges = []chunkRange{{0, 8}, {8, 16}}
	rr.rounds = []readRound{{0, 2, 16}}
	rr.budget = 8

	var first, second [1]byte
	done := make(chan error, 1)
	go func() {
		_, err := rr.ReadAt(first[:], 0)
		done <- err
	}()
	select {
	case <-started:
	case err := <-done:
		t.Fatalf("first read finished before its range request: %v", err)
	}
	_, err := rr.ReadAt(second[:], 8)
	close(release)
	require.NoError(t, <-done)
	require.NoError(t, err)
	require.Equal(t, byte('a'), first[0])
	require.Equal(t, byte('i'), second[0])
}

func TestOversizedGroupKeepsOneWindowPerColumn(t *testing.T) {
	data := []byte("abcdefgh----ijklmnop")
	var reads atomic.Int64
	rr := newTestRoundReader(t, &roundCountingReader{Reader: bytes.NewReader(data), reads: &reads})
	rr.ranges = []chunkRange{{0, 8}, {12, 20}}
	rr.rounds = []readRound{{0, 2, 16}}
	rr.budget = 8
	for i := int64(0); i < 8; i++ {
		for _, off := range []int64{i, 12 + i} {
			var b [1]byte
			_, err := rr.ReadAt(b[:], off)
			require.NoError(t, err)
			require.Equal(t, data[off], b[0])
		}
	}
	require.EqualValues(t, 4, reads.Load())
}

func TestRoundReaderRangeRetryPolicy(t *testing.T) {
	ctx := retry.WithMaxAttemptsContext(t.Context(), 2)
	cm := mocks.NewChunkManager(t)
	cm.EXPECT().ReadAt(mock.Anything, "source.parquet", int64(0), int64(4)).Return(nil, net.ErrClosed).Once()
	cm.EXPECT().ReadAt(mock.Anything, "source.parquet", int64(0), int64(4)).Return([]byte("abcd"), nil).Once()
	data, err := newTestRanges(t, ctx, cm, 4).ReadRange(ctx, 0, 4)
	require.NoError(t, err)
	require.Equal(t, "abcd", string(data))

	for _, cause := range []error{merr.ErrIoPermissionDenied, merr.ErrParameterInvalid, context.Canceled} {
		cm := mocks.NewChunkManager(t)
		cm.EXPECT().ReadAt(mock.Anything, "source.parquet", int64(0), int64(4)).Return(nil, cause).Once()
		_, err := newTestRanges(t, ctx, cm, 4).ReadRange(ctx, 0, 4)
		require.ErrorIs(t, err, cause)
	}
}

func TestRoundReaderRetriesOnlyTruncatedRange(t *testing.T) {
	cm := mocks.NewChunkManager(t)
	cm.EXPECT().ReadAt(mock.Anything, "source.parquet", int64(0), int64(4)).Return([]byte("abcd"), nil).Once()
	cm.EXPECT().ReadAt(mock.Anything, "source.parquet", int64(5), int64(4)).Return([]byte("e"), io.EOF).Once()
	cm.EXPECT().ReadAt(mock.Anything, "source.parquet", int64(5), int64(4)).Return([]byte("efgh"), nil).Once()
	rr := newTestRanges(t, retry.WithMaxAttemptsContext(t.Context(), 2), cm, 9)
	rr.ranges = []chunkRange{{0, 4}, {5, 9}}
	rr.rounds = []readRound{{0, 2, 8}}
	rr.budget = 8
	buf := make([]byte, 4)
	_, err := rr.ReadAt(buf, 5)
	require.NoError(t, err)
	require.Equal(t, "efgh", string(buf))
}

func TestRoundReaderIgnoresZeroDictionaryOffset(t *testing.T) {
	data := writePlainParquetInt64(t, 32)
	rr := newTestRoundReader(t, &roundCountingReader{Reader: bytes.NewReader(data), reads: &atomic.Int64{}})
	pr, err := file.NewParquetReader(rr)
	require.NoError(t, err)
	defer pr.Close()
	col := pr.MetaData().GetRowGroups()[0].GetColumns()[0].GetMetaData()
	col.DictionaryPageOffset = new(int64)
	rr.setParquetReader(pr, int64(len(data)), map[int]bool{0: true})
	require.Len(t, rr.ranges, 1)
	require.Equal(t, col.DataPageOffset, rr.ranges[0].start)
}

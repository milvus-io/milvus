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

package sst

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/objstorage"
	"github.com/cockroachdb/pebble/sstable"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/pkindex/codec"
)

func TestPrefixUpperBound(t *testing.T) {
	assert.Nil(t, PrefixUpperBound(nil))
	assert.Nil(t, PrefixUpperBound([]byte{}))
	assert.Nil(t, PrefixUpperBound([]byte{0xff}))
	assert.Nil(t, PrefixUpperBound([]byte{0xff, 0xff, 0xff}))

	assert.Equal(t, []byte{0x01}, PrefixUpperBound([]byte{0x00}))
	assert.Equal(t, []byte{0x02}, PrefixUpperBound([]byte{0x01, 0xff}))
	assert.Equal(t, []byte{0x01, 0x03}, PrefixUpperBound([]byte{0x01, 0x02}))
	assert.Equal(t, []byte("abd"), PrefixUpperBound([]byte("abc")))
	assert.Equal(t, []byte{0x01, 0x00, 0x01}, PrefixUpperBound([]byte{0x01, 0x00, 0x00}))

	// Verify upper bound is strictly greater than any key sharing the prefix.
	prefix := []byte{0x10, 0xff}
	upper := PrefixUpperBound(prefix)
	require.Equal(t, []byte{0x11}, upper)
	assert.Less(t, Comparer.Compare(append(append([]byte{}, prefix...), 0xff, 0xff), upper), 0)
}

func TestAnchorEncodeDecodeRoundTripAndCorrupt(t *testing.T) {
	pts, err := DecodeAnchors("")
	require.NoError(t, err)
	assert.Nil(t, pts)

	orig := []AnchorPoint{
		{Key: []byte{}, Complete: true, Weight: 100}, // empty VarChar PK is valid
		{Key: []byte("alpha"), Complete: true, Weight: 2048},
		{Key: bytes.Repeat([]byte("b"), 128), Complete: false, Weight: 1 << 30},
	}
	encoded := EncodeAnchors(orig)
	decoded, err := DecodeAnchors(string(encoded))
	require.NoError(t, err)
	assert.Equal(t, orig, decoded)

	// Corrupt payloads -> ErrCorrupted.
	for name, bad := range map[string][]byte{
		"too short":         {1, 0},
		"bad version":       {2, 0, 0},
		"bad flags":         {1, 1, 0},
		"inflated count":    {1, 0, 0xff, 0xff, 0x01},
		"bad complete flag": {1, 0, 1, 1, 2, 'a', 1},
		"truncated key":     {1, 0, 1, 5, 1, 'a', 'b'},
		"trailing bytes":    append(append([]byte{}, encoded...), 0x00),
		"non-monotonic keys": func() []byte {
			return EncodeAnchors([]AnchorPoint{
				{Key: []byte("z"), Complete: true, Weight: 10},
				{Key: []byte("a"), Complete: true, Weight: 10},
			})
		}(),
	} {
		t.Run(name, func(t *testing.T) {
			_, err := DecodeAnchors(string(bad))
			require.Error(t, err)
			assert.True(t, errors.Is(err, pkindex.ErrCorrupted), "got %v", err)
		})
	}
}

func TestAnchorCollectorAdaptiveDoublingAndHardCap(t *testing.T) {
	dir := t.TempDir()
	// Use a very small initial SampleBytes (1 KiB) over 100,000 keys (~4 MiB)
	// so adaptive doubling triggers repeatedly and stays strictly <= 512 points
	// and <= 64 KiB in UserProperties["pkindex.anchors.v1"].
	const numKeys = 100000
	w, err := NewWriter(dir, ID(1), WithAnchorCollector(AnchorConfig{
		Enabled:     true,
		SampleBytes: 1 << 10,
		MaxBytes:    64 << 10,
	}))
	require.NoError(t, err)
	val := codec.EncodePKEntry(codec.PKEntry{PartitionID: 1})
	for i := 0; i < numKeys; i++ {
		require.NoError(t, w.Add(codec.EncodeInt64PK(int64(i)), val))
	}
	info, err := w.Close()
	require.NoError(t, err)

	r, err := OpenReader(filepath.Join(dir, FileName(info.ID)), nil)
	require.NoError(t, err)
	defer r.Close()

	raw, ok := r.UserProperties()[AnchorPropertyKey]
	require.True(t, ok, "anchor property must be written when WithAnchorCollector enabled")
	assert.LessOrEqual(t, len(raw), 64<<10)

	pts, err := DecodeAnchors(raw)
	require.NoError(t, err)
	assert.NotEmpty(t, pts)
	assert.LessOrEqual(t, len(pts), 512)
	for i := 1; i < len(pts); i++ {
		assert.Less(t, Comparer.Compare(pts[i-1].Key, pts[i].Key), 0)
	}
}

func TestAnchorCollectorTightMaxBytesCap(t *testing.T) {
	dir := t.TempDir()
	const capBytes = 512
	w, err := NewWriter(dir, ID(2), WithAnchorCollector(AnchorConfig{
		Enabled:     true,
		SampleBytes: 256,
		MaxBytes:    capBytes,
	}))
	require.NoError(t, err)
	val := codec.EncodePKEntry(codec.PKEntry{PartitionID: 1})
	for i := 0; i < 5000; i++ {
		key := codec.EncodeVarcharPK(fmt.Sprintf("%0200d", i)) // > 128 B keys
		require.NoError(t, w.Add(key, val))
	}
	info, err := w.Close()
	require.NoError(t, err)

	r, err := OpenReader(filepath.Join(dir, FileName(info.ID)), nil)
	require.NoError(t, err)
	defer r.Close()

	raw := r.UserProperties()[AnchorPropertyKey]
	require.NotEmpty(t, raw)
	assert.LessOrEqual(t, len(raw), capBytes)
	pts, err := DecodeAnchors(raw)
	require.NoError(t, err)
	require.NotEmpty(t, pts)
}

func TestAnchorCollectorSmallAndEmptyTables(t *testing.T) {
	t.Run("empty table has no anchor property", func(t *testing.T) {
		dir := t.TempDir()
		w, err := NewWriter(dir, ID(3), WithAnchorCollector(AnchorConfig{Enabled: true}))
		require.NoError(t, err)
		info, err := w.Close()
		require.NoError(t, err)

		r, err := OpenReader(filepath.Join(dir, FileName(info.ID)), nil)
		require.NoError(t, err)
		defer r.Close()
		assert.Empty(t, r.UserProperties()[AnchorPropertyKey])
	})

	t.Run("small table below 1 MiB still emits final anchor with total weight", func(t *testing.T) {
		dir := t.TempDir()
		w, err := NewWriter(dir, ID(4), WithAnchorCollector(AnchorConfig{Enabled: true}))
		require.NoError(t, err)
		val := codec.EncodePKEntry(codec.PKEntry{PartitionID: 3})
		for i := 0; i < 10; i++ {
			require.NoError(t, w.Add(codec.EncodeInt64PK(int64(i)), val))
		}
		info, err := w.Close()
		require.NoError(t, err)

		r, err := OpenReader(filepath.Join(dir, FileName(info.ID)), nil)
		require.NoError(t, err)
		defer r.Close()

		pts, err := DecodeAnchors(r.UserProperties()[AnchorPropertyKey])
		require.NoError(t, err)
		require.Len(t, pts, 1)
		assert.Equal(t, codec.EncodeInt64PK(9), pts[0].Key)
		assert.True(t, pts[0].Complete)
		assert.Positive(t, pts[0].Weight)
	})

	t.Run("disabled collector writes no anchor property", func(t *testing.T) {
		dir := t.TempDir()
		info, path := writeFixtureID(t, dir, ID(5), 500)
		_ = info
		r, err := OpenReader(path, nil)
		require.NoError(t, err)
		defer r.Close()
		assert.Empty(t, r.UserProperties()[AnchorPropertyKey])
	})
}

func TestAnchorCollectorHotPrefixSkewRelaxation(t *testing.T) {
	dir := t.TempDir()
	// All keys share a 150-byte identical prefix (> 128 B MaxKeyLen), differing
	// only after byte 150. The collector's >= 25% skew relaxation must expand
	// samples up to 4 KiB so ComputeRangeBounds can partition them cleanly.
	prefix := bytes.Repeat([]byte("P"), 150)
	w, err := NewWriter(dir, ID(6), WithAnchorCollector(AnchorConfig{
		Enabled:     true,
		SampleBytes: 4 << 10,
		MaxBytes:    64 << 10,
	}))
	require.NoError(t, err)
	val := codec.EncodePKEntry(codec.PKEntry{PartitionID: 1})
	for i := 0; i < 4000; i++ {
		key := append(append([]byte{}, prefix...), []byte(fmt.Sprintf("%08d", i))...)
		require.NoError(t, w.Add(key, val))
	}
	info, err := w.Close()
	require.NoError(t, err)

	r, err := OpenReader(filepath.Join(dir, FileName(info.ID)), nil)
	require.NoError(t, err)
	defer r.Close()

	pts, err := DecodeAnchors(r.UserProperties()[AnchorPropertyKey])
	require.NoError(t, err)
	require.Greater(t, len(pts), 4, "hot-prefix skew relaxation must expand > 128 B prefix")
	for _, pt := range pts {
		assert.Greater(t, len(pt.Key), 128)
	}

	splits, rEff, err := ComputeRangeBounds([]TableAnchors{{SSTID: 6, Points: pts}}, 4, nil, nil)
	require.NoError(t, err)
	assert.Equal(t, 4, rEff)
	assert.Len(t, splits, 3)
}

func TestComputeRangeBoundsDeterminismOverflowAndShrinkage(t *testing.T) {
	t.Run("deterministic across shuffled table orders", func(t *testing.T) {
		var tables []TableAnchors
		for tbl := 0; tbl < 8; tbl++ {
			var pts []AnchorPoint
			for k := 0; k < 50; k++ {
				key := codec.EncodeInt64PK(int64(k*100 + tbl))
				pts = append(pts, AnchorPoint{Key: key, Complete: true, Weight: uint64(1000 + (k%7)*123)})
			}
			tables = append(tables, TableAnchors{SSTID: int64(tbl), Points: pts})
		}

		wantSplits, wantR, err := ComputeRangeBounds(tables, 16, nil, nil)
		require.NoError(t, err)
		require.Equal(t, 16, wantR)
		require.Len(t, wantSplits, 15)
		for i := 1; i < len(wantSplits); i++ {
			assert.Less(t, Comparer.Compare(wantSplits[i-1], wantSplits[i]), 0)
		}

		rng := rand.New(rand.NewSource(42))
		for iter := 0; iter < 10; iter++ {
			shuffled := append([]TableAnchors{}, tables...)
			rng.Shuffle(len(shuffled), func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] })
			gotSplits, gotR, err := ComputeRangeBounds(shuffled, 16, nil, nil)
			require.NoError(t, err)
			assert.Equal(t, wantR, gotR)
			assert.Equal(t, wantSplits, gotSplits)
		}
	})

	t.Run("integer overflow safety with MaxUint64/2 weights", func(t *testing.T) {
		const big = math.MaxUint64 / 2
		tables := []TableAnchors{
			{SSTID: 1, Points: []AnchorPoint{
				{Key: []byte("a"), Complete: true, Weight: big},
				{Key: []byte("b"), Complete: true, Weight: big},
				{Key: []byte("c"), Complete: true, Weight: big},
			}},
		}
		splits, rEff, err := ComputeRangeBounds(tables, 4, nil, nil)
		require.NoError(t, err)
		assert.GreaterOrEqual(t, rEff, 2)
		assert.Equal(t, len(splits)+1, rEff)
		for i := 1; i < len(splits); i++ {
			assert.Less(t, Comparer.Compare(splits[i-1], splits[i]), 0)
		}
	})

	t.Run("extreme skew shrinks R_eff dynamically", func(t *testing.T) {
		tables := []TableAnchors{
			{SSTID: 1, Points: []AnchorPoint{
				{Key: []byte("hot"), Complete: true, Weight: 1_000_000},
				{Key: []byte("tail"), Complete: true, Weight: 10},
			}},
		}
		splits, rEff, err := ComputeRangeBounds(tables, 32, nil, nil)
		require.NoError(t, err)
		assert.Equal(t, 2, rEff)
		assert.Equal(t, [][]byte{[]byte("hot")}, splits)
	})

	t.Run("empty or single reducer returns nil splits and R_eff=1", func(t *testing.T) {
		splits, rEff, err := ComputeRangeBounds(nil, 32, nil, nil)
		require.NoError(t, err)
		assert.Nil(t, splits)
		assert.Equal(t, 1, rEff)

		splits, rEff, err = ComputeRangeBounds([]TableAnchors{{SSTID: 1, Points: []AnchorPoint{{Key: []byte("a"), Weight: 100}}}}, 1, nil, nil)
		require.NoError(t, err)
		assert.Nil(t, splits)
		assert.Equal(t, 1, rEff)
	})
}

func TestComputeRangeBoundsExtremePrefixIndexBlockFallback(t *testing.T) {
	dir := t.TempDir()
	// Build a real multi-block SST whose keys all share an identical 200-byte
	// prefix of 0xFF bytes (also exercising PrefixUpperBound == nil / +inf!).
	sharedPrefix := bytes.Repeat([]byte{0xff}, 200)
	w, err := NewWriter(dir, ID(7))
	require.NoError(t, err)
	val := codec.EncodePKEntry(codec.PKEntry{PartitionID: 1})
	for i := 0; i < 3000; i++ {
		key := append(append([]byte{}, sharedPrefix...), []byte(fmt.Sprintf("%08d", i))...)
		require.NoError(t, w.Add(key, val))
	}
	info, err := w.Close()
	require.NoError(t, err)

	// Open via an instrumented readable to prove IndexSeparatorKeys reads ONLY
	// index blocks and ZERO data blocks.
	f, err := os.Open(filepath.Join(dir, FileName(info.ID)))
	require.NoError(t, err)
	baseReadable, err := sstable.NewSimpleReadable(f)
	require.NoError(t, err)
	spy := &readCountingReadable{Readable: baseReadable}

	r, err := OpenReaderFromReadable("extreme.sst", spy, nil, ExpectSize(info.Size))
	require.NoError(t, err)
	defer r.Close()

	// Synthesize a single truncated 128-byte all-0xFF anchor point (as if even
	// hot-prefix relaxation hit the cap), then run ComputeRangeBounds with
	// IndexSeparatorKeys as the PrefixRefiner.
	tables := []TableAnchors{{
		SSTID: 7,
		Points: []AnchorPoint{{
			Key:      sharedPrefix[:128],
			Complete: false,
			Weight:   uint64(info.Size),
		}},
	}}

	var refinerCalled bool
	var gotUpper []byte
	spy.readAtCalls.Store(0)
	splits, rEff, err := ComputeRangeBounds(tables, 8, nil, func(prefix, upper []byte) ([][]byte, error) {
		refinerCalled = true
		gotUpper = upper
		return r.IndexSeparatorKeys(context.Background(), prefix, upper)
	})
	require.NoError(t, err)
	refineReadAts := spy.readAtCalls.Load()
	assert.True(t, refinerCalled)
	assert.Nil(t, gotUpper, "all-0xFF prefix must produce nil (+inf) upper bound")
	assert.Equal(t, 8, rEff)
	require.Len(t, splits, 7)
	for i := 0; i < len(splits); i++ {
		assert.True(t, bytes.HasPrefix(splits[i], sharedPrefix[:128]))
		if i > 0 {
			assert.Less(t, Comparer.Compare(splits[i-1], splits[i]), 0)
		}
	}

	// Verify IndexSeparatorKeys read ONLY index blocks and zero data blocks.
	layout, err := r.r.Layout()
	require.NoError(t, err)
	assert.Greater(t, len(layout.Data), 20, "fixture should contain many data blocks")
	assert.LessOrEqual(t, refineReadAts, int64(len(layout.Index)*2+2),
		"IndexSeparatorKeys must read only index blocks, not data blocks (got %d ReadAt calls for %d index blocks and %d data blocks)",
		refineReadAts, len(layout.Index), len(layout.Data))
}

func TestAnchorExtensionHooksForDedup(t *testing.T) {
	// Exercise PR 3's Dedup extension contract:
	// - WithAnchorTruncator strips the 24-byte [ts(8)|rowID(8)|segID(8)] suffix
	// - SplitBoundBuilder pads complete PK anchors with 0x00^24
	const suffixLen = 24
	dedupTruncator := func(userKey []byte, maxLen int) ([]byte, bool) {
		pk := userKey
		if len(pk) > suffixLen {
			pk = pk[:len(pk)-suffixLen]
		}
		if len(pk) <= maxLen {
			return append([]byte{}, pk...), true
		}
		return append([]byte{}, pk[:maxLen]...), false
	}
	dedupBoundBuilder := func(pt AnchorPoint) []byte {
		if !pt.Complete {
			return append([]byte{}, pt.Key...)
		}
		out := make([]byte, len(pt.Key)+suffixLen)
		copy(out, pt.Key)
		return out
	}

	cfg := AnchorConfig{Enabled: true, SampleBytes: 256}
	WithAnchorTruncator(dedupTruncator)(&cfg)

	dir := t.TempDir()
	w, err := NewWriter(dir, ID(8), WithAnchorCollector(cfg))
	require.NoError(t, err)
	var suffix [suffixLen]byte
	for pk := int64(0); pk < 200; pk++ {
		for ver := uint64(0); ver < 3; ver++ {
			binary.BigEndian.PutUint64(suffix[0:8], ver)
			key := append(codec.EncodeInt64PK(pk), suffix[:]...)
			require.NoError(t, w.Add(key, []byte{1}))
		}
	}
	info, err := w.Close()
	require.NoError(t, err)

	r, err := OpenReader(filepath.Join(dir, FileName(info.ID)), nil)
	require.NoError(t, err)
	defer r.Close()

	pts, err := DecodeAnchors(r.UserProperties()[AnchorPropertyKey])
	require.NoError(t, err)
	require.NotEmpty(t, pts)
	for _, pt := range pts {
		assert.Len(t, pt.Key, 8, "dedup truncator must strip 24B suffix")
		assert.True(t, pt.Complete)
	}

	splits, rEff, err := ComputeRangeBounds([]TableAnchors{{SSTID: 8, Points: pts}}, 4, dedupBoundBuilder, nil)
	require.NoError(t, err)
	assert.Equal(t, 4, rEff)
	require.Len(t, splits, 3)
	for _, sk := range splits {
		assert.Len(t, sk, 8+suffixLen)
		assert.Equal(t, make([]byte, suffixLen), sk[8:], "complete dedup split key must carry 0x00^24 suffix")
	}
}

func TestReaderNewRangeIterAndIterSeekGE(t *testing.T) {
	dir := t.TempDir()
	_, path := writeFixtureID(t, dir, ID(9), 1000)

	r, err := OpenReader(path, nil)
	require.NoError(t, err)
	defer r.Close()

	// NewRangeIter [200, 350)
	it, err := r.NewRangeIter(codec.EncodeInt64PK(200), codec.EncodeInt64PK(350))
	require.NoError(t, err)
	var pks []int64
	for ok := it.First(); ok; ok = it.Next() {
		pk, err := codec.DecodeInt64PK(it.Key())
		require.NoError(t, err)
		pks = append(pks, pk)
	}
	require.NoError(t, it.Error())
	require.NoError(t, it.Close())
	require.Len(t, pks, 150)
	assert.Equal(t, int64(200), pks[0])
	assert.Equal(t, int64(349), pks[len(pks)-1])

	// Iter.SeekGE
	it2, err := r.NewIter()
	require.NoError(t, err)
	require.True(t, it2.SeekGE(codec.EncodeInt64PK(500)))
	pk, err := codec.DecodeInt64PK(it2.Key())
	require.NoError(t, err)
	assert.Equal(t, int64(500), pk)

	// SeekGE past end -> false, no error
	assert.False(t, it2.SeekGE(codec.EncodeInt64PK(9999)))
	assert.NoError(t, it2.Error())

	// SeekGE back to start after exhaustion works cleanly
	require.True(t, it2.SeekGE(codec.EncodeInt64PK(0)))
	pk, err = codec.DecodeInt64PK(it2.Key())
	require.NoError(t, err)
	assert.Equal(t, int64(0), pk)

	require.NoError(t, it2.Close())
	// SeekGE on closed iterator returns false and sets caller-bug error
	assert.False(t, it2.SeekGE(codec.EncodeInt64PK(0)))
	assert.Error(t, it2.Error())
}

func TestOpenReaderFromReadableClosesOnError(t *testing.T) {
	dir := t.TempDir()
	info, path := writeFixtureID(t, dir, ID(10), 100)

	f, err := os.Open(path)
	require.NoError(t, err)
	baseReadable, err := sstable.NewSimpleReadable(f)
	require.NoError(t, err)
	spy := &readCountingReadable{Readable: baseReadable}

	_, err = OpenReaderFromReadable("mismatch.sst", spy, nil, ExpectSize(info.Size+1))
	require.Error(t, err)
	assert.True(t, errors.Is(err, pkindex.ErrCorrupted))
	assert.True(t, spy.closed.Load(), "OpenReaderFromReadable must close readable on error")

	_, err = OpenReaderFromReadable("nil.sst", nil, nil)
	require.Error(t, err)
	assert.True(t, errors.Is(err, pkindex.ErrCorrupted))
}

type readCountingReadable struct {
	objstorage.Readable
	readAtCalls atomic.Int64
	closed      atomic.Bool
}

func (r *readCountingReadable) ReadAt(ctx context.Context, p []byte, off int64) error {
	r.readAtCalls.Add(1)
	return r.Readable.ReadAt(ctx, p, off)
}

func (r *readCountingReadable) Close() error {
	r.closed.Store(true)
	return r.Readable.Close()
}

func TestComputeRangeBoundsEmptyVarCharPK(t *testing.T) {
	// Legal empty VarChar PK "" (encoded as []byte{}) with heavy weight so the
	// first quantile cut lands on merged[0]. selectQuantileSplits must skip the
	// empty candidate so Reducer 0 [-inf, splitKeys[0]) owns "" without overlap.
	tables := []TableAnchors{{
		SSTID: 1,
		Points: []AnchorPoint{
			{Key: []byte{}, Complete: true, Weight: 500},
			{Key: []byte("alpha"), Complete: true, Weight: 200},
			{Key: []byte("beta"), Complete: true, Weight: 200},
			{Key: []byte("gamma"), Complete: true, Weight: 200},
		},
	}}
	splits, rEff, err := ComputeRangeBounds(tables, 4, nil, nil)
	require.NoError(t, err)
	assert.Equal(t, len(splits)+1, rEff)
	assert.GreaterOrEqual(t, rEff, 2)
	for i, k := range splits {
		assert.NotEmpty(t, k, "split key %d must never be empty []byte{}", i)
		if i > 0 {
			assert.Less(t, Comparer.Compare(splits[i-1], k), 0)
		}
	}

	// Single table containing only empty VarChar PK "" collapses to 1 reducer.
	singleEmpty := []TableAnchors{{
		SSTID:  2,
		Points: []AnchorPoint{{Key: []byte{}, Complete: true, Weight: 100}},
	}}
	splits, rEff, err = ComputeRangeBounds(singleEmpty, 4, nil, nil)
	require.NoError(t, err)
	assert.Empty(t, splits)
	assert.Equal(t, 1, rEff)
}

func TestIndexSeparatorKeysHonorsContextCancellation(t *testing.T) {
	dir := t.TempDir()
	info, path := writeFixtureID(t, dir, ID(11), 200)

	f, err := os.Open(path)
	require.NoError(t, err)
	baseReadable, err := sstable.NewSimpleReadable(f)
	require.NoError(t, err)
	spy := &readCountingReadable{Readable: baseReadable}

	r, err := OpenReaderFromReadable("ctx.sst", spy, nil, ExpectSize(info.Size))
	require.NoError(t, err)
	defer r.Close()

	spy.readAtCalls.Store(0)
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err = r.IndexSeparatorKeys(canceledCtx, nil, nil)
	require.Error(t, err)
	assert.True(t, errors.Is(err, pkindex.ErrUnavailable))
	assert.Zero(t, spy.readAtCalls.Load(), "canceled ctx must abort before issuing index block ReadAt")
}

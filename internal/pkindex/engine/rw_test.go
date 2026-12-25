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

package engine

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/pkindex/codec"
	"github.com/milvus-io/milvus/internal/pkindex/sst"
)

func TestWriteAndRead(t *testing.T) {
	e := newTestEngine(t)
	ctx := context.Background()

	require.NoError(t, e.Write(ctx, []Mutation{
		{Key: pk(1), Value: entry(100)},
		{Key: pk(2), Value: entry(200)},
	}))

	requireSegment(t, e, pk(1), 100)
	assert.Nil(t, getOne(t, e, pk(3)), "never-written key must be absent")

	// delete masks
	require.NoError(t, e.Write(ctx, []Mutation{{Key: pk(1), Delete: true}}))
	assert.Nil(t, getOne(t, e, pk(1)), "deleted key must be absent")

	// re-insert after delete
	require.NoError(t, e.Write(ctx, []Mutation{{Key: pk(1), Value: entry(101)}}))
	requireSegment(t, e, pk(1), 101)
}

// The tombstone encoding is reserved: a caller deletes with a nil Value, and a
// Value that happens to equal the tombstone is a caller bug, not a delete.
func TestWriteRejectsReservedTombstoneValue(t *testing.T) {
	e := newTestEngine(t)
	ctx := context.Background()
	require.NoError(t, e.Write(ctx, []Mutation{{Key: pk(1), Value: entry(10)}}))

	err := e.Write(ctx, []Mutation{
		{Key: pk(2), Value: entry(20)},
		{Key: pk(1), Value: codec.EncodeTombstone()},
	})
	require.Error(t, err)
	assert.True(t, errors.Is(err, errReservedTombstoneValue), "got %v", err)
	assert.Contains(t, err.Error(), "key ", "the offending key must be in the message")
	// a caller bug, so it belongs to no category a retry or a boundary acts on
	assert.False(t, errors.Is(err, pkindex.ErrUnavailable))
	assert.False(t, errors.Is(err, pkindex.ErrIO))
	assert.False(t, errors.Is(err, pkindex.ErrCorrupted))

	// the rejected batch leaves no trace
	requireSegment(t, e, pk(1), 10)
	assert.Nil(t, getOne(t, e, pk(2)))
}

func TestCommittedReadAndGenerationOverride(t *testing.T) {
	e := newTestEngine(t)
	ctx := context.Background()
	baseDir := t.TempDir()

	table := buildCommitted(t, baseDir, 1, map[int64][]byte{
		10: entry(1),
		20: entry(2),
		30: codec.EncodeTombstone(), // deleted in an earlier merge round
	})
	require.NoError(t, e.InstallCommitted(ctx, []CommittedTable{table}))

	requireSegment(t, e, pk(10), 1)

	// committed tombstone means absent
	assert.Nil(t, getOne(t, e, pk(30)))

	// outside every table's range: pruned, absent
	assert.Nil(t, getOne(t, e, pk(5)))
	assert.Nil(t, getOne(t, e, pk(35)))

	// the active generation overrides the committed set
	require.NoError(t, e.Write(ctx, []Mutation{{Key: pk(10), Value: entry(11)}}))
	requireSegment(t, e, pk(10), 11)

	// a delete in the active generation masks the committed set
	require.NoError(t, e.Write(ctx, []Mutation{{Key: pk(20), Delete: true}}))
	assert.Nil(t, getOne(t, e, pk(20)))
}

func TestCommittedRecencyOrder(t *testing.T) {
	e := newTestEngine(t)
	ctx := context.Background()

	older := buildCommitted(t, t.TempDir(), 1, map[int64][]byte{7: entry(1), 8: entry(1)})
	newer := buildCommitted(t, t.TempDir(), 2, map[int64][]byte{7: entry(2)})

	// newest-first: overlapping key 7 resolves from the newer table
	require.NoError(t, e.InstallCommitted(ctx, []CommittedTable{newer, older}))
	requireSegment(t, e, pk(7), 2)
	// key 8 only in the older table still resolves
	requireSegment(t, e, pk(8), 1)
}

func TestConcurrentInstallAndRead(t *testing.T) {
	e := newTestEngine(t)
	ctx := context.Background()

	t1 := buildCommitted(t, t.TempDir(), 1, map[int64][]byte{1: entry(10)})
	t2 := buildCommitted(t, t.TempDir(), 2, map[int64][]byte{1: entry(20)})

	var wg sync.WaitGroup
	stop := make(chan struct{})
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				vs, err := e.MultiGet(ctx, [][]byte{pk(1)})
				if !assert.NoError(t, err) || len(vs) != 1 || vs[0] == nil {
					continue // vs[0]==nil only before the first install
				}
				got, err := codec.DecodePKEntry(vs[0])
				assert.NoError(t, err)
				assert.Contains(t, []int64{10, 20}, got.PartitionID,
					"a read must always observe one complete committed set")
			}
		}()
	}
	for i := 0; i < 50; i++ {
		require.NoError(t, e.InstallCommitted(ctx, []CommittedTable{t1}))
		require.NoError(t, e.InstallCommitted(ctx, []CommittedTable{t2}))
	}
	close(stop)
	wg.Wait()
}

// A table whose largest key is the empty varchar key arrives with a nil MaxKey
// once its Info has been through a proto3 message, which carries an empty key
// as nil. The range check must still prune every non-empty key, and an empty
// table must be pruned outright.
func TestCommittedPruneTreatsNilBoundsAsEmptyKey(t *testing.T) {
	e := newTestEngine(t)
	ctx := context.Background()
	dir := t.TempDir()
	w, err := sst.NewWriter(dir, 1)
	require.NoError(t, err)
	require.NoError(t, w.Add(codec.EncodeVarcharPK(""), entry(10)))
	info, err := w.Close()
	require.NoError(t, err)
	info.MinKey, info.MaxKey = nil, nil
	emptyKeyTable := CommittedTable{Info: info, Path: filepath.Join(dir, sst.FileName(1))}

	ew, err := sst.NewWriter(dir, 2)
	require.NoError(t, err)
	emptyInfo, err := ew.Close()
	require.NoError(t, err)
	emptyTable := CommittedTable{Info: emptyInfo, Path: filepath.Join(dir, sst.FileName(2))}

	require.NoError(t, e.InstallCommitted(ctx, []CommittedTable{emptyTable, emptyKeyTable}))

	c := e.cfg.Shared.cache
	before := c.Metrics()
	assert.Nil(t, getOne(t, e, codec.EncodeVarcharPK("a")), "no table holds it")
	after := c.Metrics()
	assert.Equal(t, before.Hits+before.Misses, after.Hits+after.Misses,
		"a key above the empty key must be pruned without touching either reader")

	v := getOne(t, e, codec.EncodeVarcharPK(""))
	require.NotNil(t, v, "the empty key itself is still found")
	got, err := codec.DecodePKEntry(v)
	require.NoError(t, err)
	assert.Equal(t, int64(10), got.PartitionID)
}

func TestCommittedReadersShareNodeCache(t *testing.T) {
	e := newTestEngine(t)
	ctx := context.Background()
	table := buildCommitted(t, t.TempDir(), 1, map[int64][]byte{1: entry(10), 2: entry(20)})
	require.NoError(t, e.InstallCommitted(ctx, []CommittedTable{table}))

	c := e.cfg.Shared.cache
	before := c.Metrics()
	requireSegment(t, e, pk(1), 10)
	requireSegment(t, e, pk(1), 10)
	after := c.Metrics()
	assert.Greater(t, after.Count, before.Count, "baseline blocks must land in the node-level cache")
	assert.Greater(t, after.Hits, before.Hits, "a repeated baseline probe must hit the node-level cache")
}

func TestMultiGetEmptyBatch(t *testing.T) {
	e := newTestEngine(t)
	ctx := context.Background()

	out, err := e.MultiGet(ctx, nil)
	require.NoError(t, err)
	assert.Empty(t, out)

	out, err = e.MultiGet(ctx, [][]byte{})
	require.NoError(t, err)
	assert.Empty(t, out)
}

func TestMultiGetUnsortedDuplicatesAndNoCallerMutation(t *testing.T) {
	e := newTestEngine(t)
	ctx := context.Background()
	dir := t.TempDir()

	// Compacted non-overlapping run of 3 tables: [10..20], [30..40], [50..60].
	r1 := buildCommitted(t, dir, 1, map[int64][]byte{10: entry(10), 20: entry(20)})
	r2 := buildCommitted(t, dir, 2, map[int64][]byte{30: entry(30), 35: codec.EncodeTombstone(), 40: entry(40)})
	r3 := buildCommitted(t, dir, 3, map[int64][]byte{50: entry(50), 60: entry(60)})
	require.NoError(t, e.InstallCommitted(ctx, []CommittedTable{r1, r2, r3}))

	rawOrder := []int64{60, 10, 35, 30, 60, 99, 10, 35, 5, 30, 50, 25}
	keys := make([][]byte, len(rawOrder))
	snapshot := make([][]byte, len(rawOrder))
	for i, k := range rawOrder {
		keys[i] = pk(k)
		snapshot[i] = append([]byte(nil), keys[i]...)
	}

	out, err := e.MultiGet(ctx, keys)
	require.NoError(t, err)
	require.Len(t, out, len(keys))

	// Verify caller's keys slice was NOT mutated.
	assert.Equal(t, snapshot, keys)

	wantSeg := map[int64]int64{10: 10, 20: 20, 30: 30, 40: 40, 50: 50, 60: 60}
	for i, k := range rawOrder {
		seg, ok := wantSeg[k]
		if !ok {
			assert.Nil(t, out[i], "key %d at slot %d must be absent/tombstoned", k, i)
			continue
		}
		require.NotNil(t, out[i], "key %d at slot %d must be present", k, i)
		got, derr := codec.DecodePKEntry(out[i])
		require.NoError(t, derr)
		assert.Equal(t, seg, got.PartitionID)
	}

	// Mutating one duplicate result must not alias another duplicate slot.
	out[0][0] ^= 0xff
	gotDup, err := codec.DecodePKEntry(out[4])
	require.NoError(t, err)
	assert.Equal(t, int64(60), gotDup.PartitionID)

	// Duplicate keys with a non-nil empty value []byte{} (distinct from tombstone []byte{0})
	// must return non-nil []byte{} on every duplicate slot.
	emptyValTable := buildCommitted(t, dir, 4, map[int64][]byte{70: {}})
	require.NoError(t, e.InstallCommitted(ctx, []CommittedTable{emptyValTable}))
	dupEmptyOut, err := e.MultiGet(ctx, [][]byte{pk(70), pk(70)})
	require.NoError(t, err)
	require.Len(t, dupEmptyOut, 2)
	assert.NotNil(t, dupEmptyOut[0])
	assert.Empty(t, dupEmptyOut[0])
	assert.NotNil(t, dupEmptyOut[1])
	assert.Empty(t, dupEmptyOut[1])
}

func TestMultiGetLayerPrecedenceOverlappingL0AndCompactedRuns(t *testing.T) {
	e := newTestEngine(t)
	ctx := context.Background()
	dir := t.TempDir()

	// Older compacted run (non-overlapping): [1..10], [20..30], [40..50]
	oldRun1 := buildCommitted(t, dir, 1, map[int64][]byte{1: entry(1), 5: entry(5), 10: entry(10)})
	oldRun2 := buildCommitted(t, dir, 2, map[int64][]byte{20: entry(20), 25: entry(25), 30: entry(30)})
	oldRun3 := buildCommitted(t, dir, 3, map[int64][]byte{40: entry(40), 45: entry(45), 50: entry(50)})

	// Newer compacted run (non-overlapping): [5..25], [35..50]
	// Overrides key 5 (value), tombstones key 20 & key 45 (masking oldRun2 & oldRun3).
	newRun1 := buildCommitted(t, dir, 4, map[int64][]byte{5: entry(500), 20: codec.EncodeTombstone(), 25: entry(250)})
	newRun2 := buildCommitted(t, dir, 5, map[int64][]byte{35: entry(350), 45: codec.EncodeTombstone(), 50: entry(5000)})

	// Two overlapping L0 tables (newest first):
	// l0Older: [1..40], overrides key 10, tombstones key 25.
	// l0Newer: [1..30], overrides key 1, tombstones key 10 (masking l0Older and oldRun1!).
	l0Older := buildCommitted(t, dir, 6, map[int64][]byte{1: entry(101), 10: entry(1000), 25: codec.EncodeTombstone(), 40: entry(400)})
	l0Newer := buildCommitted(t, dir, 7, map[int64][]byte{1: entry(102), 10: codec.EncodeTombstone(), 30: entry(300)})

	installed := []CommittedTable{l0Newer, l0Older, newRun1, newRun2, oldRun1, oldRun2, oldRun3}
	require.NoError(t, e.InstallCommitted(ctx, installed))

	// Verify run partitioning: l0Newer (1), l0Older (1), newRun (2), oldRun (3).
	require.Len(t, e.committedRuns, 4)
	assert.Len(t, e.committedRuns[0], 1)
	assert.Len(t, e.committedRuns[1], 1)
	assert.Len(t, e.committedRuns[2], 2)
	assert.Len(t, e.committedRuns[3], 3)

	// Add frozen generation (overrides 40, tombstones 50) and active generation (tombstones 30, overrides 35).
	require.NoError(t, e.Write(ctx, []Mutation{
		{Key: pk(40), Value: entry(4000)},
		{Key: pk(50), Delete: true},
	}))
	_, err := e.RotateGeneration(ctx)
	require.NoError(t, err)
	require.NoError(t, e.Write(ctx, []Mutation{
		{Key: pk(30), Delete: true},
		{Key: pk(35), Value: entry(3500)},
	}))

	// Probe all keys in reverse/shuffled order including duplicates and out-of-range boundaries.
	probeKeys := []int64{55, 50, 45, 40, 35, 30, 25, 20, 15, 10, 5, 1, 0, 10, 20, 25, 30, 45, 50}
	keys := make([][]byte, len(probeKeys))
	for i, k := range probeKeys {
		keys[i] = pk(k)
	}
	out, err := e.MultiGet(ctx, keys)
	require.NoError(t, err)

	expected := map[int64]int64{
		1:  102,  // l0Newer overrides l0Older and oldRun1
		5:  500,  // newRun1 overrides oldRun1
		35: 3500, // active overrides newRun2
		40: 4000, // frozen overrides l0Older and oldRun3
	}
	// Keys 10 (l0Newer tombstone), 20 (newRun1 tombstone), 25 (l0Older tombstone),
	// 30 (active tombstone), 45 (newRun2 tombstone), 50 (frozen tombstone), 0/15/55 (absent) must all be nil!
	for i, k := range probeKeys {
		want, present := expected[k]
		if !present {
			assert.Nil(t, out[i], "key %d at slot %d must be nil (absent or tombstoned)", k, i)
			continue
		}
		require.NotNil(t, out[i], "key %d at slot %d must be present", k, i)
		got, derr := codec.DecodePKEntry(out[i])
		require.NoError(t, derr)
		assert.Equal(t, want, got.PartitionID, "key %d at slot %d", k, i)
	}
}

func TestMultiGetBoundaryMinMaxAndGaps(t *testing.T) {
	e := newTestEngine(t)
	ctx := context.Background()
	dir := t.TempDir()

	t1 := buildCommitted(t, dir, 1, map[int64][]byte{10: entry(10), 20: entry(20)})
	t2 := buildCommitted(t, dir, 2, map[int64][]byte{30: entry(30), 40: entry(40)})
	t3 := buildCommitted(t, dir, 3, map[int64][]byte{50: entry(50), 60: entry(60)})
	require.NoError(t, e.InstallCommitted(ctx, []CommittedTable{t1, t2, t3}))
	require.Len(t, e.committedRuns, 1)
	require.Len(t, e.committedRuns[0], 3)

	// Test below MinKey, exact MinKey/MaxKey of each table, in-gap keys, above MaxKey.
	probeKeys := []int64{9, 10, 15, 20, 25, 29, 30, 35, 40, 45, 49, 50, 55, 60, 61}
	keys := make([][]byte, len(probeKeys))
	for i, k := range probeKeys {
		keys[i] = pk(k)
	}
	out, err := e.MultiGet(ctx, keys)
	require.NoError(t, err)

	hits := map[int64]int64{10: 10, 20: 20, 30: 30, 40: 40, 50: 50, 60: 60}
	for i, k := range probeKeys {
		if want, ok := hits[k]; ok {
			require.NotNil(t, out[i], "boundary key %d must hit", k)
			got, derr := codec.DecodePKEntry(out[i])
			require.NoError(t, derr)
			assert.Equal(t, want, got.PartitionID)
		} else {
			assert.Nil(t, out[i], "gap/out-of-range key %d must miss", k)
		}
	}
}

func TestMultiGetReleasesPointProbeOnCorruptedTableError(t *testing.T) {
	e := newTestEngine(t)
	ctx := context.Background()
	dir := t.TempDir()

	// Build a multi-block SST and flip a byte in a data block so OpenReader/Preload succeed
	// while MultiGet hits ErrCorrupted mid-probe.
	const n = 10000
	w, err := sst.NewWriter(dir, 1)
	require.NoError(t, err)
	for i := int64(0); i < n; i++ {
		require.NoError(t, w.Add(pk(i), entry(i+1)))
	}
	info, err := w.Close()
	require.NoError(t, err)
	path := filepath.Join(dir, sst.FileName(info.ID))

	b, err := os.ReadFile(path)
	require.NoError(t, err)
	b[len(b)/10] ^= 0xff
	require.NoError(t, os.WriteFile(path, b, 0o600)) //nolint:gosec // test temp dir

	require.NoError(t, e.InstallCommitted(ctx, []CommittedTable{{Info: info, Path: path}}))

	keys := make([][]byte, n)
	for i := 0; i < n; i++ {
		keys[i] = pk(int64(i))
	}
	_, err = e.MultiGet(ctx, keys)
	require.Error(t, err)
	assert.True(t, errors.Is(err, pkindex.ErrCorrupted), "got %v", err)

	// Engine.Close closes every installed sst.Reader, which fails if any openIters > 0.
	require.NoError(t, e.Close())
}

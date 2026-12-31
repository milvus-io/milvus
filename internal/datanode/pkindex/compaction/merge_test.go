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

package compaction

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"sync"
	"testing"

	cerrors "github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/pkindex/codec"
	"github.com/milvus-io/milvus/internal/pkindex/sst"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// writeTable writes one table with the given key/value pairs, in key order,
// and opens it.
func writeTable(t *testing.T, dir string, id int64, kv ...string) *sst.Reader {
	t.Helper()
	w, err := sst.NewWriter(dir, sst.ID(id))
	require.NoError(t, err)
	for i := 0; i+1 < len(kv); i += 2 {
		require.NoError(t, w.Add([]byte(kv[i]), []byte(kv[i+1])))
	}
	_, err = w.Close()
	require.NoError(t, err)
	r, err := sst.OpenReader(filepath.Join(dir, sst.FileName(sst.ID(id))), nil)
	require.NoError(t, err)
	t.Cleanup(func() { r.Close() })
	return r
}

type memOutput struct{ kv [][2]string }

func (o *memOutput) Add(key, value []byte) error {
	o.kv = append(o.kv, [2]string{string(key), string(value)})
	return nil
}

func TestMergeLastWriterWins(t *testing.T) {
	dir := t.TempDir()
	tomb := string(codec.EncodeTombstone())
	newest := writeTable(t, dir, 3, "b", "b3", "c", tomb)
	middle := writeTable(t, dir, 2, "a", "a2", "b", "b2")
	oldest := writeTable(t, dir, 1, "a", "a1", "c", "c1", "d", "d1")

	out := &memOutput{}
	stats, err := Merge(context.Background(), []Source{newest, middle, oldest}, nil, false, out, nil)
	require.NoError(t, err)
	require.Equal(t, [][2]string{{"a", "a2"}, {"b", "b3"}, {"c", tomb}, {"d", "d1"}}, out.kv)
	require.Equal(t, Stats{Read: 7, Dropped: 3, Written: 4}, stats)

	out = &memOutput{}
	stats, err = Merge(context.Background(), []Source{newest, middle, oldest}, nil, true, out, nil)
	require.NoError(t, err)
	require.Equal(t, [][2]string{{"a", "a2"}, {"b", "b3"}, {"d", "d1"}}, out.kv)
	require.Equal(t, Stats{Read: 7, Dropped: 4, Written: 3}, stats)
}

func TestMergeEmptyAndSingleSources(t *testing.T) {
	dir := t.TempDir()
	empty := writeTable(t, dir, 5)
	one := writeTable(t, dir, 6, "k", "v")
	out := &memOutput{}
	stats, err := Merge(context.Background(), []Source{empty, one}, nil, false, out, nil)
	require.NoError(t, err)
	require.Equal(t, [][2]string{{"k", "v"}}, out.kv)
	require.Equal(t, Stats{Read: 1, Written: 1}, stats)
	stats, err = Merge(context.Background(), nil, nil, false, &memOutput{}, nil)
	require.NoError(t, err)
	require.Equal(t, Stats{}, stats)
}

type keepUpper struct{}

func (keepUpper) Apply(key, value []byte) ([]byte, bool, error) {
	if string(key) == "d" {
		return nil, false, nil
	}
	return append([]byte("X"), value...), true, nil
}

func TestMergeAppliesOperators(t *testing.T) {
	dir := t.TempDir()
	a := writeTable(t, dir, 1, "a", "1", "d", "4")
	out := &memOutput{}
	stats, err := Merge(context.Background(), []Source{a}, []Operator{keepUpper{}}, false, out, nil)
	require.NoError(t, err)
	require.Equal(t, [][2]string{{"a", "X1"}}, out.kv)
	require.Equal(t, Stats{Read: 2, Dropped: 1, Written: 1}, stats)
}

func TestMergeStopsOnCancel(t *testing.T) {
	dir := t.TempDir()
	a := writeTable(t, dir, 1, "a", "1", "b", "2")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := Merge(ctx, []Source{a}, nil, false, &memOutput{}, nil)
	require.ErrorIs(t, err, context.Canceled)
}

func TestSplitOutputCutsAtTargetSize(t *testing.T) {
	dir := t.TempDir()
	var closed []sst.Info
	o := &splitOutput{dir: dir, nextID: 10, endID: 100, maxBytes: 8 << 10, onClose: func(i sst.Info) error { closed = append(closed, i); return nil }}
	rng := rand.New(rand.NewSource(1))
	val := make([]byte, 1024)
	for i := 0; i < 20; i++ {
		rng.Read(val) // random values do not compress
		require.NoError(t, o.Add([]byte(fmt.Sprintf("k%04d", i)), val))
	}
	infos, err := o.Finish()
	require.NoError(t, err)
	require.GreaterOrEqual(t, len(infos), 2)
	require.LessOrEqual(t, len(infos), 5)
	require.Equal(t, infos, closed)
	var entries int64
	for i, info := range infos {
		require.Equal(t, sst.ID(10+i), info.ID)
		entries += info.NumEntries
		if i < len(infos)-1 {
			require.GreaterOrEqual(t, info.Size, int64(4<<10))
		}
	}
	require.EqualValues(t, 20, entries)
	require.Equal(t, "k0000", string(infos[0].MinKey))

	o = &splitOutput{dir: dir, nextID: 30, endID: 30, maxBytes: 8}
	require.ErrorIs(t, o.Add([]byte("a"), []byte("v")), errOutputIDsExhausted)

	// an output with no entries writes no table
	o = &splitOutput{dir: dir, nextID: 40, endID: 41, maxBytes: 8}
	infos, err = o.Finish()
	require.NoError(t, err)
	require.Empty(t, infos)
	require.Error(t, o.Add([]byte("a"), []byte("v"))) // after Finish

	o = &splitOutput{dir: dir, nextID: 50, endID: 51, maxBytes: 8}
	require.NoError(t, o.Add([]byte("a"), []byte("v")))
	o.Abort()
	_, err = o.Finish()
	require.Error(t, err)
}

func TestSplitOutputOnCloseFailure(t *testing.T) {
	boom := cerrors.New("boom")
	o := &splitOutput{dir: t.TempDir(), nextID: 1, endID: 9, maxBytes: 1, onClose: func(sst.Info) error { return boom }}
	require.ErrorIs(t, o.Add([]byte("a"), []byte("v")), boom)
}

type failOp struct{}

func (failOp) Apply(key, value []byte) ([]byte, bool, error) {
	return nil, false, cerrors.New("op failed")
}

func TestMergePropagatesOperatorError(t *testing.T) {
	a := writeTable(t, t.TempDir(), 1, "a", "1")
	_, err := Merge(context.Background(), []Source{a}, []Operator{failOp{}}, false, &memOutput{}, nil)
	require.ErrorContains(t, err, "op failed")
}

func TestMergeReportsCorruptTable(t *testing.T) {
	dir := t.TempDir()
	w, err := sst.NewWriter(dir, 8)
	require.NoError(t, err)
	for i := 0; i < 1000; i++ {
		require.NoError(t, w.Add([]byte(fmt.Sprintf("k%06d", i)), []byte("value")))
	}
	_, err = w.Close()
	require.NoError(t, err)
	path := filepath.Join(dir, sst.FileName(8))
	b, err := os.ReadFile(path)
	require.NoError(t, err)
	off := len(b) / 4 // inside the data blocks, well before the index and footer
	for i := off; i < off+64; i++ {
		b[i] ^= 0xff
	}
	require.NoError(t, os.WriteFile(path, b, 0o600)) //nolint:gosec // test store under t.TempDir()
	r, err := sst.OpenReader(path, nil)
	require.NoError(t, err)
	defer r.Close()
	_, err = Merge(context.Background(), []Source{r}, nil, false, &memOutput{}, nil)
	require.Error(t, err)
	require.True(t, cerrors.Is(err, pkindex.ErrCorrupted), "got %v", err)
}

type fakeStore struct {
	mu       sync.Mutex
	uploaded []string
	failKey  string
	block    chan struct{} // when set, UploadFile waits on it
	entered  chan struct{}
}

func (s *fakeStore) UploadFile(_ context.Context, key, _ string) error {
	if s.entered != nil {
		s.entered <- struct{}{}
	}
	if s.block != nil {
		<-s.block
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if key == s.failKey {
		return cerrors.New("upload failed")
	}
	s.uploaded = append(s.uploaded, key)
	return nil
}

func (s *fakeStore) DownloadFile(context.Context, string, string) error { return nil }

func touchTable(t *testing.T, dir string, id sst.ID) string {
	t.Helper()
	p := filepath.Join(dir, sst.FileName(id))
	require.NoError(t, os.WriteFile(p, []byte("x"), 0o600))
	return p
}

func TestUploaderUploadsAndRemovesLocalFiles(t *testing.T) {
	dir := t.TempDir()
	p1, p2 := touchTable(t, dir, 1), touchTable(t, dir, 2)
	store := &fakeStore{}
	u := startUploader(context.Background(), store, "base", dir)
	require.NoError(t, u.enqueue(sst.Info{ID: 1}))
	require.NoError(t, u.enqueue(sst.Info{ID: 2}))
	require.NoError(t, u.finish())
	require.Equal(t, []string{pkindex.SSTKey("base", 1), pkindex.SSTKey("base", 2)}, store.uploaded)
	require.NoFileExists(t, p1)
	require.NoFileExists(t, p2)
}

func TestUploaderKeepsFirstFailure(t *testing.T) {
	dir := t.TempDir()
	touchTable(t, dir, 1)
	touchTable(t, dir, 2)
	store := &fakeStore{failKey: pkindex.SSTKey("base", 1)}
	u := startUploader(context.Background(), store, "base", dir)
	require.NoError(t, u.enqueue(sst.Info{ID: 1}))
	// the failure shows once the upload ran; wait for it
	require.Eventually(t, func() bool { return u.failure() != nil }, 5e9, 1e6)
	require.Error(t, u.enqueue(sst.Info{ID: 2}))
	require.Error(t, u.finish())
	require.Empty(t, store.uploaded)
}

func TestUploaderEnqueueAfterFinishAndOnCancel(t *testing.T) {
	dir := t.TempDir()
	u := startUploader(context.Background(), &fakeStore{}, "base", dir)
	require.NoError(t, u.finish())
	require.Error(t, u.enqueue(sst.Info{ID: 1}))

	// the store blocks: one table is in upload, one fills the queue, the next waits
	ctx, cancel := context.WithCancel(context.Background())
	store := &fakeStore{block: make(chan struct{}), entered: make(chan struct{}, 1)}
	u = startUploader(ctx, store, "base", dir)
	touchTable(t, dir, 1)
	touchTable(t, dir, 2)
	require.NoError(t, u.enqueue(sst.Info{ID: 1}))
	<-store.entered
	require.NoError(t, u.enqueue(sst.Info{ID: 2}))
	cancel()
	require.ErrorIs(t, u.enqueue(sst.Info{ID: 3}), context.Canceled)
	close(store.block)
	require.ErrorIs(t, u.finish(), context.Canceled)
	require.Len(t, store.uploaded, 1, "do not start the queued upload after cancellation")
}

func TestMergeWithOptionsRejectDuplicates(t *testing.T) {
	dir := t.TempDir()
	// Distinct keys across sources succeed with RejectDuplicates=true.
	a := writeTable(t, dir, 1, "a", "va", "c", "vc")
	b := writeTable(t, dir, 2, "b", "vb", "d", "vd")
	out := &memOutput{}
	stats, err := MergeWithOptions(context.Background(), []Source{a, b}, nil, MergeOptions{RejectDuplicates: true}, out, nil)
	require.NoError(t, err)
	require.Equal(t, [][2]string{{"a", "va"}, {"b", "vb"}, {"c", "vc"}, {"d", "vd"}}, out.kv)
	require.Equal(t, Stats{Read: 4, Dropped: 0, Written: 4}, stats)

	// Duplicate key across sources fails fast with ErrDuplicatePrimaryKey (704).
	dupA := writeTable(t, dir, 3, "a", "va", "b", "vb1", "z", "vz")
	dupB := writeTable(t, dir, 4, "b", "vb2", "c", "vc")
	out = &memOutput{}
	stats, err = MergeWithOptions(context.Background(), []Source{dupA, dupB}, nil, MergeOptions{RejectDuplicates: true}, out, nil)
	require.Error(t, err)
	require.True(t, cerrors.Is(err, merr.ErrDuplicatePrimaryKey), "got %v", err)
	require.Equal(t, int32(704), merr.Code(err))
	require.Equal(t, merr.InputError, merr.GetErrorType(err))
	require.False(t, merr.IsRetryableErr(err))
	// Must fail fast upon hitting the duplicate "b", before reading "c" or "z".
	require.Equal(t, [][2]string{{"a", "va"}, {"b", "vb1"}}, out.kv)
	require.Equal(t, Stats{Read: 3, Dropped: 0, Written: 2}, stats)
}

func TestSplitOutputAbortRemovesClosedAndTempFiles(t *testing.T) {
	dir := t.TempDir()
	o := NewSplitOutput(dir, 10, 20, 4<<10, nil)
	rng := rand.New(rand.NewSource(7))
	val := make([]byte, 1024)
	for i := 0; i < 12; i++ {
		rng.Read(val)
		require.NoError(t, o.Add([]byte(fmt.Sprintf("k%04d", i)), val))
	}
	// At least one SST should already be closed and another open as temp.
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.NotEmpty(t, entries)

	o.Abort()
	_, err = o.Finish()
	require.Error(t, err)

	entries, err = os.ReadDir(dir)
	require.NoError(t, err)
	require.Empty(t, entries, "Abort without onClose uploader must clean up both closed and temp SSTs")
}

func TestExportedUploaderRoundTrip(t *testing.T) {
	dir := t.TempDir()
	p1 := touchTable(t, dir, 11)
	store := &fakeStore{}
	u := StartUploader(context.Background(), store, "base", dir)
	require.NoError(t, u.Enqueue(sst.Info{ID: 11}))
	require.NoError(t, u.Finish())
	require.Equal(t, []string{pkindex.SSTKey("base", 11)}, store.uploaded)
	require.NoFileExists(t, p1)
}

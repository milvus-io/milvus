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

package manifest

import (
	"context"
	"fmt"
	"maps"
	"math/rand"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/metastore/kv/streamingcoord"
	"github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/pkg/v3/proto/pkindexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// The tests use vchannel vch of collection 1; its pchannel is pch.
const (
	pch = "p"
	vch = "p_1v0"
)

const (
	testRoot          = "files"
	testIndexID int64 = 2
)

func newTestManager() (*Manager, *FakeMetaStore, *FakeObjectStore) {
	p, s := NewFakeMetaStore(), NewFakeObjectStore()
	return New(p, s, testRoot), p, s
}

// flush returns a flush of vch of collection 1 with an Int64 primary key.
func flush(term int64, tick uint64, ids ...int64) *pkindexpb.CommitFlushRequest {
	return flushOn(vch, term, tick, ids...)
}

// flushOn returns a flush of vchannel of collection 1 with an Int64 primary key.
func flushOn(vchannel string, term int64, tick uint64, ids ...int64) *pkindexpb.CommitFlushRequest {
	req := &pkindexpb.CommitFlushRequest{
		CollectionId: 1, IndexId: testIndexID, Vchannel: vchannel, PchannelTerm: term,
		CheckpointTimeTick: tick,
	}
	for _, id := range ids {
		req.AddSsts = append(req.AddSsts, &pkindexpb.SSTRef{Id: id})
	}
	return req
}

// get returns the current manifest of a vchannel as m sees it, and false when
// the vchannel has no manifest.
func get(ctx context.Context, m *Manager, collectionID int64, vchannel string) (*pkindexpb.Manifest, bool, error) {
	cur, err := m.load(ctx, PointerKey(collectionID, testIndexID, vchannel))
	if err != nil || cur == nil {
		return nil, false, err
	}
	return cur.pb, true, nil
}

func sstIDs(m *pkindexpb.Manifest) []int64 {
	out := []int64{}
	for _, s := range m.GetSsts() {
		out = append(out, s.GetId())
	}
	return out
}

// bodyKeys returns the manifest body keys of vch in the store.
func bodyKeys(t *testing.T, s *FakeObjectStore) []string {
	keys := []string{}
	err := s.Walk(context.Background(), pkindex.ManifestDir(testRoot, 1, testIndexID, vch)+"/", func(k string, _ time.Time) bool {
		keys = append(keys, k)
		return true
	})
	require.NoError(t, err)
	return keys
}

// assigned returns a manager on new stores whose pch is assigned at term in
// the pchannel meta.
func assigned(t *testing.T, term int64) (*Manager, *FakeMetaStore, *FakeObjectStore) {
	m, p, s := newTestManager()
	p.AssignPChannel(pch, term)
	return m, p, s
}

func TestCompactionBusyManifestReturnsUnavailable(t *testing.T) {
	m, _, s := assigned(t, 1)
	ctx := context.Background()
	_, err := m.CommitFlush(ctx, flush(1, 1, 2, 1))
	require.NoError(t, err)
	edit := Compaction{Inputs: []int64{2, 1}, Outputs: []*pkindexpb.SSTRef{
		{Id: 3, SortedRunId: 7, MinKey: []byte("a"), MaxKey: []byte("z")},
	}}
	key := PointerKey(1, testIndexID, vch)
	func() {
		// A slow flush/GC owns this same lock. Compaction must return while
		// it is still held, rather than stall the scheduler's polling round.
		m.locks.Lock(key)
		defer m.locks.Unlock(key)
		result := make(chan error, 1)
		go func() {
			_, err := m.CommitCompaction(ctx, 1, testIndexID, vch, edit)
			result <- err
		}()
		select {
		case err := <-result:
			require.True(t, errors.Is(err, pkindex.ErrUnavailable))
			require.True(t, errors.Is(pkindex.ToMerr(err), merr.ErrServiceUnavailable))
			require.Len(t, bodyKeys(t, s), 1, "busy commit writes nothing")
		case <-time.After(time.Second):
			t.Fatal("compaction waited for the held manifest lock")
		}
	}()
	got, err := m.CommitCompaction(ctx, 1, testIndexID, vch, edit)
	require.NoError(t, err)
	require.Equal(t, []int64{3}, sstIDs(got))
}

// A flush checks the pchannel meta but does not write it.
func TestFlushDoesNotWritePChannelMeta(t *testing.T) {
	m, p, _ := assigned(t, 3)
	_, err := m.CommitFlush(context.Background(), flush(3, 50, 9))
	require.NoError(t, err)
	assert.Len(t, p.LastSave, 1)
	assert.Contains(t, p.LastSave, PointerKey(1, testIndexID, vch))
}

// The first flush of a vchannel creates version 1 with the SST base path of
// the vchannel.
func TestFirstFlushCreatesVersion1(t *testing.T) {
	m, p, s := assigned(t, 3)
	ctx := context.Background()
	got, err := m.CommitFlush(ctx, flush(3, 50, 9))
	require.NoError(t, err)
	assert.EqualValues(t, 1, got.GetVersion())
	assert.Equal(t, "files/pk_index/1/2/p_1v0/sst", got.GetSstBasePath())
	assert.Equal(t, pkindex.SSTBasePath("files", 1, testIndexID, vch), got.GetSstBasePath())
	assert.EqualValues(t, 3, got.GetLastFlushTerm())
	assert.Equal(t, []int64{9}, sstIDs(got))

	// a new manager reads the same state back from the stores
	read, found, err := get(ctx, New(p, s, testRoot), 1, vch)
	require.NoError(t, err)
	require.True(t, found)
	assert.True(t, proto.Equal(got, read))
}

func TestFlushTermRules(t *testing.T) {
	ctx := context.Background()
	m, _, _ := newTestManager()
	_, err := m.CommitFlush(ctx, flush(1, 10))
	assert.True(t, errors.Is(err, ErrTermNotAssigned), "no pchannel meta")

	m, _, _ = assigned(t, 3)
	_, err = m.CommitFlush(ctx, flush(2, 10, 1))
	assert.True(t, errors.Is(err, ErrFenced), "a lower term is fenced")
	_, err = m.CommitFlush(ctx, flush(4, 10, 1))
	assert.True(t, errors.Is(err, ErrTermNotAssigned), "a higher term is not in the pchannel meta")
	_, found, err := get(ctx, m, 1, vch)
	require.NoError(t, err)
	assert.False(t, found)
}

// A flush term above the term of the first read of the pchannel meta reads
// the meta again.
func TestFlushHigherTermReadsAgain(t *testing.T) {
	m, p, _ := assigned(t, 3)
	p.AfterLoad = func() { p.AssignPChannel(pch, 4) }
	got, err := m.CommitFlush(context.Background(), flush(4, 10, 1))
	require.NoError(t, err)
	assert.EqualValues(t, 4, got.GetLastFlushTerm())
}

// The predicate of a flush holds only for the stored bytes of the pchannel
// meta that the term was checked against.
func TestCheckPChannelTermPredicate(t *testing.T) {
	ctx := context.Background()
	p := NewFakeMetaStore()
	p.AssignPChannel(pch, 3)
	key := streamingcoord.TopologyKey(pch)
	raw, _, err := p.Load(ctx, key)
	require.NoError(t, err)
	// A repeated scalar decodes to its last value. Re-encoding the topology
	// would lose the earlier revision and invalidate the transaction predicate.
	earlierRevision, err := proto.Marshal(&streamingpb.WALReplicaTopology{Revision: 1})
	require.NoError(t, err)
	stored := string(earlierRevision) + raw
	p.Put(key, stored)

	pred, err := checkPChannelTerm(ctx, p, pch, 3)
	require.NoError(t, err)
	assert.Equal(t, key, pred.Key())
	assert.True(t, pred.IsTrue(stored))
	assert.False(t, pred.IsTrue(raw))

	p.putTopology(&streamingpb.WALReplicaTopology{Pchannel: pch, Revision: 4, WriterTerm: 3})
	changed, _, err := p.Load(ctx, key)
	require.NoError(t, err)
	assert.False(t, pred.IsTrue(changed))
	guard, err := checkPChannelTerm(ctx, p, pch, 3)
	require.ErrorIs(t, err, ErrTermNotAssigned)
	require.Nil(t, guard)
}

// The pchannel meta does not decode, has term 0, or cannot be read.
func TestPChannelMetaLoadErrors(t *testing.T) {
	ctx := context.Background()
	m, p, _ := assigned(t, 3)

	p.LoadErr = errors.New("etcd down")
	_, err := m.CommitFlush(ctx, flush(3, 10))
	assert.True(t, errors.Is(err, pkindex.ErrUnavailable))

	zeroTerm, err := proto.Marshal(&streamingpb.WALReplicaTopology{Pchannel: pch, Revision: 1, WriterReplicaId: 1})
	require.NoError(t, err)
	for _, v := range []string{"\xff", "", string(zeroTerm)} {
		p.Put(streamingcoord.TopologyKey(pch), v)
		_, err = m.CommitFlush(ctx, flush(3, 10))
		assert.True(t, errors.Is(err, pkindex.ErrCorrupted), "meta %q", v)
	}
}

// A flush whose checkpoint does not move forward is a retry when its term is
// the last flush term, and a regression otherwise.
func TestFlushRetryVersusRegression(t *testing.T) {
	m, p, _ := assigned(t, 3)
	ctx := context.Background()
	first, err := m.CommitFlush(ctx, flush(3, 50, 9))
	require.NoError(t, err)

	again, err := m.CommitFlush(ctx, flush(3, 50, 9))
	require.NoError(t, err)
	assert.True(t, proto.Equal(first, again))

	p.AssignPChannel(pch, 4)
	_, err = m.CommitFlush(ctx, flush(4, 50, 10))
	assert.True(t, errors.Is(err, ErrCheckpointRegressed))
	_, err = m.CommitFlush(ctx, flush(3, 60, 10))
	assert.True(t, errors.Is(err, ErrFenced))

	up, err := m.CommitFlush(ctx, flush(4, 60, 10))
	require.NoError(t, err)
	assert.EqualValues(t, 2, up.GetVersion())
	assert.EqualValues(t, 4, up.GetLastFlushTerm())
}

// Every flush reads the pchannel meta: a flush sees a new term at once.
func TestFlushReadsPChannelMetaEveryTime(t *testing.T) {
	m, p, _ := assigned(t, 3)
	ctx := context.Background()
	_, err := m.CommitFlush(ctx, flush(3, 10, 1))
	require.NoError(t, err)
	p.AssignPChannel(pch, 4)

	_, err = m.CommitFlush(ctx, flush(3, 20, 2))
	assert.True(t, errors.Is(err, ErrFenced))
	got, err := m.CommitFlush(ctx, flush(4, 20, 2))
	require.NoError(t, err)
	assert.Equal(t, []int64{2, 1}, sstIDs(got))
}

// The pchannel meta changes between the term check of a flush and its write:
// the predicate fails, the error is retryable, and the retry checks the term
// again.
func TestFlushRetriesWhenPChannelMetaChangesBeforeWrite(t *testing.T) {
	t.Run("new term", func(t *testing.T) {
		m, p, s := assigned(t, 3)
		ctx := context.Background()
		_, err := m.CommitFlush(ctx, flush(3, 10, 1))
		require.NoError(t, err)

		p.BeforeWrite = func() { p.AssignPChannel(pch, 4) }
		_, err = m.CommitFlush(ctx, flush(3, 20, 2))
		assert.True(t, errors.Is(err, pkindex.ErrUnavailable), "%v", err)
		assert.True(t, errors.Is(err, ErrFakeValueMismatch), "%v", err)

		_, err = m.CommitFlush(ctx, flush(3, 20, 2))
		assert.True(t, errors.Is(err, ErrFenced))
		got, _, err := get(ctx, New(p, s, testRoot), 1, vch)
		require.NoError(t, err)
		assert.Equal(t, []int64{1}, sstIDs(got))
	})
	t.Run("same term", func(t *testing.T) {
		m, p, s := assigned(t, 3)
		ctx := context.Background()
		_, err := m.CommitFlush(ctx, flush(3, 10, 1))
		require.NoError(t, err)

		p.BeforeWrite = func() {
			p.putTopology(&streamingpb.WALReplicaTopology{
				Pchannel: pch, Revision: 4, WriterReplicaId: 1, WriterTerm: 3,
				Members: []*streamingpb.WALReplicaPlacement{{NodeId: 1, WalReplicaId: 1}, {NodeId: 2, WalReplicaId: 2}},
			})
		}
		_, err = m.CommitFlush(ctx, flush(3, 20, 2))
		assert.True(t, errors.Is(err, pkindex.ErrUnavailable), "%v", err)
		assert.True(t, errors.Is(err, ErrFakeValueMismatch), "%v", err)

		got, err := m.CommitFlush(ctx, flush(3, 20, 2))
		require.NoError(t, err)
		assert.EqualValues(t, 2, got.GetVersion())
		assert.Equal(t, []int64{2, 1}, sstIDs(got))
		read, _, err := get(ctx, New(p, s, testRoot), 1, vch)
		require.NoError(t, err)
		assert.True(t, proto.Equal(got, read))
	})
}

func TestCommitCompaction(t *testing.T) {
	m, p, _ := assigned(t, 1)
	ctx := context.Background()
	_, err := m.CommitCompaction(ctx, 1, testIndexID, vch, Compaction{Inputs: []int64{1}, Outputs: runOut(5, 2)})
	assert.True(t, errors.Is(err, ErrNoManifest), "no manifest before the first flush")

	_, err = m.CommitFlush(ctx, flush(1, 10, 3, 2, 1))
	require.NoError(t, err)
	got, err := m.CommitCompaction(ctx, 1, testIndexID, vch, Compaction{Inputs: []int64{2, 1}, Outputs: runOut(6, 10)})
	require.NoError(t, err)
	assert.EqualValues(t, 2, got.GetVersion())
	assert.Equal(t, []int64{3, 10}, sstIDs(got))

	_, err = m.CommitCompaction(ctx, 1, testIndexID, vch, Compaction{Inputs: []int64{2, 1}, Outputs: runOut(7, 11)})
	assert.True(t, errors.Is(err, ErrStaleEdit))

	// a compaction does not read or check the pchannel meta
	p.AssignPChannel(pch, 9)
	p.LoadErr, p.LoadErrKey = errors.New("must not be read"), streamingcoord.TopologyKey(pch)
	got, err = m.CommitCompaction(ctx, 1, testIndexID, vch, Compaction{Inputs: []int64{10}, Outputs: runOut(8, 11)})
	require.NoError(t, err)
	assert.Equal(t, []int64{3, 11}, sstIDs(got))
	assert.Equal(t, []string{PointerKey(1, testIndexID, vch)}, slices.Collect(maps.Keys(p.LastSave)))
	p.LoadErr, p.LoadErrKey = nil, ""
}

// The pointer write reports an error after it took effect, for the first
// version and for a later one: the commit reports a retryable error and drops
// its cache, and the retry of the same flush returns the applied version
// without another write.
func TestUncertainWriteThatApplied(t *testing.T) {
	for _, tc := range []struct {
		name    string
		before  []*pkindexpb.CommitFlushRequest
		version int64
	}{
		{name: "create", version: 1},
		{name: "swap", before: []*pkindexpb.CommitFlushRequest{flush(1, 1)}, version: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, p, s := assigned(t, 1)
			ctx := context.Background()
			observer := &recordingObserver{}
			m.SetObserver(observer)
			for _, req := range tc.before {
				_, err := m.CommitFlush(ctx, req)
				require.NoError(t, err)
			}
			p.WriteErr, p.WriteApplies = errors.New("timeout"), true
			_, err := m.CommitFlush(ctx, flush(1, 5, 1))
			assert.True(t, errors.Is(err, pkindex.ErrUnavailable))

			p.LastSave = nil
			got, err := m.CommitFlush(ctx, flush(1, 5, 1))
			require.NoError(t, err)
			assert.Equal(t, tc.version, got.GetVersion())
			assert.Equal(t, []int64{1}, sstIDs(got))
			assert.Nil(t, p.LastSave, "the retry does not write")
			require.NotEmpty(t, observer.versions)
			require.Equal(t, got.GetVersion(), observer.versions[len(observer.versions)-1], "retry must notify the applied version")

			read, found, err := get(ctx, New(p, s, testRoot), 1, vch)
			require.NoError(t, err)
			require.True(t, found)
			assert.True(t, proto.Equal(got, read))
		})
	}
}

// The first pointer write fails and did not take effect: the error is
// retryable and the next flush succeeds.
func TestCreateFailedIsRetryable(t *testing.T) {
	m, p, _ := assigned(t, 1)
	ctx := context.Background()
	cause := errors.New("timeout")
	p.WriteErr = cause
	_, err := m.CommitFlush(ctx, flush(1, 5, 1))
	assert.True(t, errors.Is(err, pkindex.ErrUnavailable))
	assert.True(t, errors.Is(err, cause), "the cause stays in the chain")

	got, err := m.CommitFlush(ctx, flush(1, 5, 1))
	require.NoError(t, err)
	assert.EqualValues(t, 1, got.GetVersion())
}

// The pointer swap fails and did not take effect: the error is retryable and
// the next commit succeeds.
func TestSwapFailedIsRetryable(t *testing.T) {
	m, p, _ := assigned(t, 1)
	ctx := context.Background()
	_, err := m.CommitFlush(ctx, flush(1, 1))
	require.NoError(t, err)
	cause := errors.New("timeout")
	p.WriteErr = cause
	_, err = m.CommitFlush(ctx, flush(1, 5, 1))
	assert.True(t, errors.Is(err, pkindex.ErrUnavailable))
	assert.True(t, errors.Is(err, cause), "the cause stays in the chain")
	got, err := m.CommitFlush(ctx, flush(1, 5, 1))
	require.NoError(t, err)
	assert.EqualValues(t, 2, got.GetVersion())
	assert.Equal(t, []int64{1}, sstIDs(got))
}

// A crash between the body write and the pointer swap leaves the old version
// current and an orphan body in the store.
func TestCrashBeforeSwap(t *testing.T) {
	m, p, s := assigned(t, 1)
	ctx := context.Background()
	old, err := m.CommitFlush(ctx, flush(1, 1))
	require.NoError(t, err)
	require.Len(t, bodyKeys(t, s), 1)

	p.WriteErr = errors.New("crash")
	_, err = m.CommitFlush(ctx, flush(1, 5, 1))
	require.Error(t, err)

	got, found, err := get(ctx, New(p, s, testRoot), 1, vch)
	require.NoError(t, err)
	require.True(t, found)
	assert.True(t, proto.Equal(old, got))

	keys := bodyKeys(t, s)
	require.Len(t, keys, 2)
	var orphans int
	for _, k := range keys {
		v, ok := pkindex.ParseManifestBodyKey(pkindex.ManifestDir(testRoot, 1, testIndexID, vch), k)
		require.True(t, ok)
		if v == 2 {
			orphans++
		}
	}
	assert.Equal(t, 1, orphans)
}

// Two managers on shared stores both create the first version: exactly one
// create succeeds, the other gets a retryable error, and its retry applies
// its flush on top of the winner's version.
func TestTwoManagersCreateFirstVersion(t *testing.T) {
	a, p, s := assigned(t, 1)
	b := New(p, s, testRoot)
	ctx := context.Background()

	var aGot *pkindexpb.Manifest
	var aErr error
	// b has loaded "not found" and written its body; a creates the first
	// version before b writes the pointer
	p.BeforeWrite = func() { aGot, aErr = a.CommitFlush(ctx, flush(1, 5, 1)) }
	_, err := b.CommitFlush(ctx, flush(1, 6, 2))
	assert.True(t, errors.Is(err, pkindex.ErrUnavailable))
	require.NoError(t, aErr)
	assert.EqualValues(t, 1, aGot.GetVersion())

	got, err := b.CommitFlush(ctx, flush(1, 6, 2))
	require.NoError(t, err)
	assert.EqualValues(t, 2, got.GetVersion())
	assert.Equal(t, []int64{2, 1}, sstIDs(got))

	read, found, err := get(ctx, New(p, s, testRoot), 1, vch)
	require.NoError(t, err)
	require.True(t, found)
	assert.True(t, proto.Equal(got, read))
}

// A pointer whose body has another version is corrupted.
func TestLoadVersionMismatch(t *testing.T) {
	m, p, s := assigned(t, 1)
	ctx := context.Background()
	body, err := proto.Marshal(&pkindexpb.Manifest{CollectionId: 1, Vchannel: vch, Version: 5})
	require.NoError(t, err)
	bodyKey := pkindex.ManifestBodyKey(pkindex.ManifestDir(testRoot, 1, testIndexID, vch), 5, "x")
	require.NoError(t, s.Write(ctx, bodyKey, body))
	ptr, err := proto.Marshal(&pkindexpb.ManifestPointer{Version: 6, BodyKey: bodyKey})
	require.NoError(t, err)
	p.Put(PointerKey(1, testIndexID, vch), string(ptr))

	_, _, err = get(ctx, m, 1, vch)
	assert.True(t, errors.Is(err, pkindex.ErrCorrupted))
	_, err = m.CommitFlush(ctx, flush(1, 5, 1))
	assert.True(t, errors.Is(err, pkindex.ErrCorrupted))
}

func TestLoadErrors(t *testing.T) {
	ctx := context.Background()
	m, p, s := assigned(t, 1)
	_, err := m.CommitFlush(ctx, flush(1, 1))
	require.NoError(t, err)

	// a fresh manager has no cache, so every read goes to the stores
	t.Run("pointer read fails", func(t *testing.T) {
		p.LoadErr = errors.New("etcd down")
		_, _, err := get(ctx, New(p, s, testRoot), 1, vch)
		assert.True(t, errors.Is(err, pkindex.ErrUnavailable))
	})
	t.Run("body read fails", func(t *testing.T) {
		s.ReadErr = errors.New("s3 down")
		_, _, err := get(ctx, New(p, s, testRoot), 1, vch)
		assert.True(t, errors.Is(err, pkindex.ErrUnavailable))
		assert.False(t, errors.Is(err, pkindex.ErrCorrupted))
	})
	t.Run("body missing", func(t *testing.T) {
		require.NoError(t, s.MultiRemove(ctx, bodyKeys(t, s)))
		_, _, err := get(ctx, New(p, s, testRoot), 1, vch)
		assert.True(t, errors.Is(err, pkindex.ErrCorrupted))
		assert.Equal(t, merr.Code(merr.ErrDataIntegrity), merr.Code(pkindex.ToMerr(err)), "a missing body is not retryable")
	})
	t.Run("pointer undecodable", func(t *testing.T) {
		p.Put(PointerKey(1, testIndexID, vch), "\xff")
		_, _, err := get(ctx, New(p, s, testRoot), 1, vch)
		assert.True(t, errors.Is(err, pkindex.ErrCorrupted))
	})
	t.Run("pointer names no body", func(t *testing.T) {
		zeroVersion, err := proto.Marshal(&pkindexpb.ManifestPointer{BodyKey: pkindex.ManifestBodyKey(pkindex.ManifestDir(testRoot, 1, testIndexID, vch), 1, "x")})
		require.NoError(t, err)
		for _, ptr := range []string{"", string(zeroVersion)} {
			p.Put(PointerKey(1, testIndexID, vch), ptr)
			// an object store rejects an empty key as a request error, not as a missing object
			s.ReadErr = errors.New("object name cannot be empty")
			_, _, err := get(ctx, New(p, s, testRoot), 1, vch)
			s.ReadErr = nil
			assert.True(t, errors.Is(err, pkindex.ErrCorrupted), "pointer %q", ptr)
			assert.False(t, errors.Is(err, pkindex.ErrUnavailable), "pointer %q", ptr)
		}
	})
}

func TestBodyWriteFails(t *testing.T) {
	m, p, s := assigned(t, 1)
	ctx := context.Background()
	s.WriteErr = errors.New("s3 down")
	_, err := m.CommitFlush(ctx, flush(1, 5, 1))
	assert.True(t, errors.Is(err, pkindex.ErrUnavailable))
	_, found, err := get(ctx, New(p, s, testRoot), 1, vch)
	require.NoError(t, err)
	assert.False(t, found)
}

// Edits on one manager apply one at a time. Compactions retry busy locks,
// as the coordinator task does; every edit eventually succeeds and none is lost.
func TestConcurrentEdits(t *testing.T) {
	m, p, s := assigned(t, 1)
	ctx := context.Background()
	const compacts, flushes = 16, 16
	base := make([]int64, 0, compacts)
	for i := compacts; i >= 1; i-- {
		base = append(base, int64(i))
	}
	_, err := m.CommitFlush(ctx, flush(1, 10, base...))
	require.NoError(t, err)
	// the L0 tables are compacted oldest first into one run each; the
	// concurrent compactions then replace these runs
	for i := 1; i <= compacts; i++ {
		_, err := m.CommitCompaction(ctx, 1, testIndexID, vch, Compaction{Inputs: []int64{int64(i)}, Outputs: runOut(int64(100+i), int64(500+i))})
		require.NoError(t, err)
	}

	var wg sync.WaitGroup
	for i := 1; i <= compacts; i++ {
		wg.Add(1)
		go func(id int64) {
			defer wg.Done()
			assert.Eventually(t, func() bool {
				_, err := m.CommitCompaction(ctx, 1, testIndexID, vch, Compaction{Inputs: []int64{500 + id}, Outputs: runOut(300+id, 1000+id)})
				if errors.Is(err, pkindex.ErrUnavailable) {
					return false
				}
				return assert.NoError(t, err)
			}, time.Second, time.Millisecond)
		}(int64(i))
	}
	// flushes need an increasing checkpoint, so one goroutine sends them in order
	wg.Add(1)
	go func() {
		defer wg.Done()
		for j := 1; j <= flushes; j++ {
			_, err := m.CommitFlush(ctx, flush(1, uint64(10+j), int64(2000+j)))
			assert.NoError(t, err)
		}
	}()
	wg.Wait()

	got, found, err := get(ctx, New(p, s, testRoot), 1, vch)
	require.NoError(t, err)
	require.True(t, found)
	// the first flush, then every concurrent edit
	assert.EqualValues(t, 1+2*compacts+flushes, got.GetVersion())
	assert.EqualValues(t, 10+flushes, got.GetCheckpointTimeTick())
	want := []int64{}
	for j := flushes; j >= 1; j-- {
		want = append(want, int64(2000+j))
	}
	for i := compacts; i >= 1; i-- {
		want = append(want, int64(1000+i))
	}
	assert.Equal(t, want, sstIDs(got))
}

// Flushes of the vchannels of one pchannel run in parallel without errors.
func TestParallelVChannelsOfOnePChannel(t *testing.T) {
	m, _, _ := assigned(t, 1)
	ctx := context.Background()
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(v string) {
			defer wg.Done()
			for j := 1; j <= 10; j++ {
				_, err := m.CommitFlush(ctx, flushOn(v, 1, uint64(j), int64(j)))
				assert.NoError(t, err)
			}
		}(fmt.Sprintf("%s_1v%d", pch, i))
	}
	wg.Wait()
}

// Two managers on the same stores model two active coordinators. Each commit
// either succeeds or returns a retryable error. The final pointer names a body
// with the pointer's version that holds exactly the SSTs of the applied
// commits.
func TestTwoWriters(t *testing.T) {
	a, p, s := assigned(t, 1)
	b := New(p, s, testRoot)
	ctx := context.Background()
	_, err := a.CommitFlush(ctx, flush(1, 1))
	require.NoError(t, err)

	type result struct {
		id      int64
		tick    uint64
		applied bool
	}
	results := make([][]result, 2)
	var wg sync.WaitGroup
	for i, mgr := range []*Manager{a, b} {
		wg.Add(1)
		go func(i int, mgr *Manager) {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				id := int64(i*1000 + j + 1)
				tick := uint64(id + 10)
				got, err := mgr.CommitFlush(ctx, flush(1, tick, id))
				if err != nil {
					assert.True(t, errors.Is(err, pkindex.ErrUnavailable), "%v", err)
					continue
				}
				// a flush whose checkpoint is not after the current one is an
				// applied retry and returns the current version without its SST
				applied := false
				for _, sid := range sstIDs(got) {
					applied = applied || sid == id
				}
				results[i] = append(results[i], result{id: id, tick: tick, applied: applied})
			}
		}(i, mgr)
	}
	wg.Wait()

	got, found, err := get(ctx, New(p, s, testRoot), 1, vch)
	require.NoError(t, err)
	require.True(t, found)

	want := map[int64]struct{}{}
	var maxTick uint64
	for _, rs := range results {
		for _, r := range rs {
			if r.applied {
				want[r.id] = struct{}{}
				maxTick = max(maxTick, r.tick)
			}
		}
	}
	require.NotEmpty(t, want)
	have := map[int64]struct{}{}
	for _, id := range sstIDs(got) {
		_, dup := have[id]
		assert.False(t, dup, "sst %d is listed twice", id)
		have[id] = struct{}{}
	}
	assert.Equal(t, want, have)
	assert.EqualValues(t, 1+len(want), got.GetVersion())
	assert.Equal(t, maxTick, got.GetCheckpointTimeTick())
}

// LoadPointers returns one result per target, in order: found, not found,
// and corrupted targets each get their own result.
func TestLoadPointers(t *testing.T) {
	m, p, _ := assigned(t, 1)
	ctx := context.Background()
	const n = 10
	targets := make([]Target, 0, n)
	for i := 0; i < n; i++ {
		v := fmt.Sprintf("%s_1v%d", pch, i)
		targets = append(targets, Target{CollectionID: 1, IndexID: testIndexID, VChannel: v})
		if i%3 == 0 {
			_, err := m.CommitFlush(ctx, flushOn(v, 1, 10, int64(i+1)))
			require.NoError(t, err)
		}
	}
	p.Put(PointerKey(1, testIndexID, targets[1].VChannel), "\xff")

	results := m.LoadPointers(ctx, targets)
	require.Len(t, results, n)
	for i, r := range results {
		switch {
		case i == 1:
			assert.True(t, errors.Is(r.Err, pkindex.ErrCorrupted), "target %d", i)
			assert.Nil(t, r.Pointer)
		case i%3 == 0:
			require.NoError(t, r.Err, "target %d", i)
			assert.EqualValues(t, 1, r.Pointer.GetVersion())
			assert.Contains(t, r.Pointer.GetBodyKey(), pkindex.ManifestDir(testRoot, 1, testIndexID, targets[i].VChannel)+"/")
		default:
			require.NoError(t, r.Err, "target %d", i)
			assert.Nil(t, r.Pointer)
		}
	}
}

// A failed read fails all targets with a retryable error.
func TestLoadPointersReadFailure(t *testing.T) {
	m, p, _ := assigned(t, 1)
	ctx := context.Background()
	_, err := m.CommitFlush(ctx, flush(1, 10, 1))
	require.NoError(t, err)

	p.MultiLoadErr = errors.New("etcd down")
	results := m.LoadPointers(ctx, []Target{{CollectionID: 1, IndexID: testIndexID, VChannel: vch}, {CollectionID: 1, IndexID: testIndexID, VChannel: pch + "_1v9"}})
	for _, r := range results {
		assert.True(t, errors.Is(r.Err, pkindex.ErrUnavailable))
		assert.Nil(t, r.Pointer)
	}
}

// LoadPointers reads the store, so it sees a commit of another manager.
func TestLoadPointersIgnoresCache(t *testing.T) {
	a, p, s := assigned(t, 1)
	ctx := context.Background()
	_, err := a.CommitFlush(ctx, flush(1, 10, 1))
	require.NoError(t, err)
	got, err := New(p, s, testRoot).CommitFlush(ctx, flush(1, 20, 2))
	require.NoError(t, err)

	results := a.LoadPointers(ctx, []Target{{CollectionID: 1, IndexID: testIndexID, VChannel: vch}})
	require.NoError(t, results[0].Err)
	assert.Equal(t, got.GetVersion(), results[0].Pointer.GetVersion())
}

// editFlush returns a flush of vchannel "v" of collection 1 with an Int64
// primary key.
func editFlush(term int64, tick uint64, ids ...int64) *pkindexpb.CommitFlushRequest {
	return &pkindexpb.CommitFlushRequest{
		CollectionId: 1, IndexId: testIndexID, Vchannel: "v",
		PchannelTerm: term, AddSsts: ssts(ids...), CheckpointTimeTick: tick,
	}
}

// applyEditFlush applies a flush with SST base path "b".
func applyEditFlush(cur *pkindexpb.Manifest, req *pkindexpb.CommitFlushRequest) (*pkindexpb.Manifest, error) {
	return applyFlush(cur, req, "b", 0)
}

// runOut returns the outputs of one compaction: tables with the given IDs,
// all in run sortedRunID, with ascending disjoint key ranges.
func runOut(sortedRunID int64, ids ...int64) []*pkindexpb.SSTRef {
	out := make([]*pkindexpb.SSTRef, 0, len(ids))
	for i, id := range ids {
		k := fmt.Sprintf("k%03d", i)
		out = append(out, sstRef(id, sortedRunID, k, k))
	}
	return out
}

func ssts(ids ...int64) []*pkindexpb.SSTRef {
	out := make([]*pkindexpb.SSTRef, 0, len(ids))
	for _, id := range ids {
		out = append(out, &pkindexpb.SSTRef{Id: id})
	}
	return out
}

// The first flush of a vchannel creates version 1 from the fields of the flush.
func TestFlushCreatesFirstVersion(t *testing.T) {
	m, err := applyEditFlush(nil, editFlush(5, 100, 2, 1))
	require.NoError(t, err)
	require.NotNil(t, m)
	assert.EqualValues(t, 1, m.GetVersion())
	assert.EqualValues(t, 1, m.GetCollectionId())
	assert.Equal(t, "v", m.GetVchannel())
	assert.Equal(t, "b", m.GetSstBasePath())
	assert.EqualValues(t, 5, m.GetLastFlushTerm())
	assert.EqualValues(t, 100, m.GetCheckpointTimeTick())
	assert.Equal(t, []int64{2, 1}, sstIDs(m))
}

func TestFlush(t *testing.T) {
	m1, err := applyEditFlush(nil, editFlush(5, 100, 2, 1))
	require.NoError(t, err)
	require.NotNil(t, m1)

	m2, err := applyEditFlush(m1, editFlush(5, 200, 3))
	require.NoError(t, err)
	assert.Equal(t, []int64{3, 2, 1}, sstIDs(m2), "new SSTs go first")
	assert.EqualValues(t, 2, m2.GetVersion())

	// a retry of an applied flush changes nothing
	again, err := applyEditFlush(m2, editFlush(5, 200, 3))
	require.NoError(t, err)
	assert.Nil(t, again)

	// the last flush term with an old checkpoint is an applied retry, whatever its SSTs are
	old, err := applyEditFlush(m2, editFlush(5, 150, 9))
	require.NoError(t, err)
	assert.Nil(t, old)
	_, err = applyEditFlush(m2, editFlush(5, 300, 1))
	assert.True(t, errors.Is(err, ErrDuplicateSST))

	up, err := applyEditFlush(m2, editFlush(6, 300, 9))
	require.NoError(t, err)
	assert.EqualValues(t, 6, up.GetLastFlushTerm(), "the flush term becomes the last flush term")
	assert.EqualValues(t, 5, m2.GetLastFlushTerm(), "input must not change")
	assert.Equal(t, []int64{3, 2, 1}, sstIDs(m2), "input must not change")
}

func TestFlushRetryAfterCompaction(t *testing.T) {
	m, err := applyEditFlush(nil, editFlush(5, 100, 2, 1))
	require.NoError(t, err)
	c, err := applyCompaction(m, Compaction{Inputs: []int64{2, 1}, Outputs: runOut(5, 10)})
	require.NoError(t, err)

	again, err := applyEditFlush(c, editFlush(5, 100, 2, 1))
	require.NoError(t, err)
	assert.Nil(t, again)
}

// A flush whose checkpoint does not move forward and whose term is not the
// last flush term is a regression, not a retry.
func TestFlushOtherTermOldCheckpoint(t *testing.T) {
	m, err := applyEditFlush(nil, editFlush(5, 100, 1))
	require.NoError(t, err)
	for _, term := range []int64{4, 6} {
		for _, tick := range []uint64{100, 50} {
			_, err = applyEditFlush(m, editFlush(term, tick, 1))
			assert.True(t, errors.Is(err, ErrCheckpointRegressed), "term %d tick %d", term, tick)
		}
	}
}

func TestFlushCheckpointOnly(t *testing.T) {
	m, err := applyEditFlush(nil, editFlush(5, 100, 1))
	require.NoError(t, err)

	adv, err := applyEditFlush(m, editFlush(5, 200))
	require.NoError(t, err)
	assert.NotNil(t, adv)
	assert.EqualValues(t, m.GetVersion()+1, adv.GetVersion())
	assert.EqualValues(t, 200, adv.GetCheckpointTimeTick())
	assert.Equal(t, []int64{1}, sstIDs(adv))

	// an empty flush that does not move the checkpoint is an applied retry
	same, err := applyEditFlush(adv, editFlush(5, 200))
	require.NoError(t, err)
	assert.Nil(t, same)
}

func TestFlushDuplicateInsideAddSSTs(t *testing.T) {
	_, err := applyEditFlush(nil, editFlush(5, 100, 7, 7))
	assert.True(t, errors.Is(err, ErrDuplicateSST))
}

func TestCompaction(t *testing.T) {
	m, err := applyEditFlush(nil, editFlush(1, 10, 4, 3, 2, 1))
	require.NoError(t, err)

	c, err := applyCompaction(m, Compaction{Inputs: []int64{2, 1}, Outputs: runOut(5, 10)})
	require.NoError(t, err)
	assert.NotNil(t, c)
	assert.Equal(t, []int64{4, 3, 10}, sstIDs(c))
	assert.EqualValues(t, m.GetVersion()+1, c.GetVersion())
	assert.EqualValues(t, 10, c.GetCheckpointTimeTick())
	assert.Equal(t, []int64{4, 3, 2, 1}, sstIDs(m), "input must not change")

	for _, in := range [][]int64{{3, 1}, {1, 2}, {5}, {}} {
		_, err := applyCompaction(m, Compaction{Inputs: in, Outputs: runOut(5, 10)})
		assert.True(t, errors.Is(err, ErrStaleEdit), "%v", in)
	}
	_, err = applyCompaction(m, Compaction{Inputs: []int64{2, 1}, Outputs: runOut(5, 4)})
	assert.True(t, errors.Is(err, ErrDuplicateSST))
	_, err = applyCompaction(nil, Compaction{Inputs: []int64{1}, Outputs: runOut(5, 10)})
	assert.True(t, errors.Is(err, ErrNoManifest))
}

// A retry of an applied compaction finds none of its inputs and all of its
// outputs in the list: it changes nothing.
func TestCompactionRetryOfApplied(t *testing.T) {
	m, err := applyEditFlush(nil, editFlush(1, 10, 4, 3, 2, 1))
	require.NoError(t, err)
	edit := Compaction{Inputs: []int64{2, 1}, Outputs: runOut(5, 11, 10)}
	c, err := applyCompaction(m, edit)
	require.NoError(t, err)
	require.NotNil(t, c)

	again, err := applyCompaction(c, edit)
	require.NoError(t, err)
	assert.Nil(t, again)

	// a flush after the compaction does not change the result
	f, err := applyEditFlush(c, editFlush(1, 20, 20))
	require.NoError(t, err)
	again, err = applyCompaction(f, edit)
	require.NoError(t, err)
	assert.Nil(t, again)
}

// Every other mismatch of the inputs and the outputs is a stale edit.
func TestEmptyCompactionRetryAfterCompetingReplacement(t *testing.T) {
	base := &pkindexpb.Manifest{Version: 1, Vchannel: vch, Ssts: []*pkindexpb.SSTRef{sstRef(1, 0, "a", "z")}}
	winner, err := applyCompaction(base, Compaction{Inputs: []int64{1}, Outputs: []*pkindexpb.SSTRef{sstRef(2, 20, "a", "z")}})
	require.NoError(t, err)
	before := proto.Clone(winner)
	// Empty outputs carry no identity proving which edit removed the inputs.
	// Preserve the current no-op success contract, including the winning SST.
	next, err := applyCompaction(winner, Compaction{Inputs: []int64{1}})
	require.NoError(t, err)
	require.Nil(t, next)
	require.True(t, proto.Equal(before, winner))
}

func TestCompactionMixedIsStale(t *testing.T) {
	m, err := applyEditFlush(nil, editFlush(1, 10, 4, 3, 2, 1))
	require.NoError(t, err)
	// list after this compaction: 4 3 11 10
	c, err := applyCompaction(m, Compaction{Inputs: []int64{2, 1}, Outputs: runOut(5, 11, 10)})
	require.NoError(t, err)

	cases := map[string]Compaction{
		"some inputs present, outputs present":  {Inputs: []int64{3, 2}, Outputs: ssts(11, 10)},
		"some inputs present, outputs absent":   {Inputs: []int64{3, 2}, Outputs: ssts(30)},
		"inputs present not contiguous":         {Inputs: []int64{4, 11}, Outputs: ssts(30)},
		"inputs absent, outputs absent":         {Inputs: []int64{2, 1}, Outputs: ssts(30)},
		"inputs absent, outputs partly present": {Inputs: []int64{2, 1}, Outputs: ssts(11, 30)},
		"no inputs, outputs present":            {Inputs: []int64{}, Outputs: ssts(11, 10)},
	}
	for name, edit := range cases {
		_, err := applyCompaction(c, edit)
		assert.True(t, errors.Is(err, ErrStaleEdit), name)
	}
}

func TestCompactionDuplicateInsideOutputs(t *testing.T) {
	m, err := applyEditFlush(nil, editFlush(1, 10, 2, 1))
	require.NoError(t, err)
	_, err = applyCompaction(m, Compaction{Inputs: []int64{2, 1}, Outputs: runOut(5, 10, 10)})
	assert.True(t, errors.Is(err, ErrDuplicateSST))
}

// Flush and Compaction commute: applying all compactions before all flushes, or
// interleaving them in any way that keeps each kind's own order, gives the same
// manifest.
func TestFlushAndCompactCommute(t *testing.T) {
	r := rand.New(rand.NewSource(1))
	for round := 0; round < 500; round++ {
		n := 2 + r.Intn(8)
		base := make([]int64, n)
		for i := range base {
			base[i] = int64(n - i)
		}
		start, err := applyEditFlush(nil, editFlush(1, 10, base...))
		require.NoError(t, err)
		// the oldest tables are single-table runs, the others are L0 tables
		l0 := r.Intn(n + 1)
		start = proto.Clone(start).(*pkindexpb.Manifest)
		for i := l0; i < n; i++ {
			start.Ssts[i].SortedRunId = 500 + start.Ssts[i].GetId()
		}

		nextID, nextRun := int64(1000), int64(1000)
		fresh := func(count int) []*pkindexpb.SSTRef {
			ids := make([]int64, 0, count)
			for i := 0; i < count; i++ {
				ids = append(ids, nextID)
				nextID++
			}
			nextRun++
			return runOut(nextRun, ids...)
		}

		flushes := make([]*pkindexpb.CommitFlushRequest, 1+r.Intn(4))
		for i := range flushes {
			flushes[i] = editFlush(1, uint64(20+10*i))
			flushes[i].AddSsts = fresh(r.Intn(3))
		}

		// compactions take disjoint contiguous ranges of the base list: the
		// range of the L0 tables ends at the last L0 table, the others are
		// among the runs
		var compacts []Compaction
		if l0 > 0 && r.Intn(2) == 0 {
			compacts = append(compacts, Compaction{Inputs: base[r.Intn(l0):l0], Outputs: fresh(1 + r.Intn(2))})
		}
		for pos, want := l0, 1+r.Intn(3); pos < n && len(compacts) < want; {
			from := pos + r.Intn(n-pos)
			to := from + 1 + r.Intn(n-from)
			compacts = append(compacts, Compaction{Inputs: base[from:to], Outputs: fresh(1 + r.Intn(2))})
			pos = to + 1
		}

		compactFirst := start
		for _, c := range compacts {
			compactFirst, err = applyCompaction(compactFirst, c)
			require.NoError(t, err)
		}
		for _, f := range flushes {
			compactFirst, err = applyEditFlush(compactFirst, f)
			require.NoError(t, err)
		}

		mixed := start
		for fi, ci := 0, 0; fi < len(flushes) || ci < len(compacts); {
			if ci == len(compacts) || (fi < len(flushes) && r.Intn(2) == 0) {
				mixed, err = applyEditFlush(mixed, flushes[fi])
				fi++
			} else {
				mixed, err = applyCompaction(mixed, compacts[ci])
				ci++
			}
			require.NoError(t, err)
		}

		assert.True(t, proto.Equal(compactFirst, mixed), "round %d: %v vs %v", round, sstIDs(compactFirst), sstIDs(mixed))
	}
}

func TestKeys(t *testing.T) {
	assert.Equal(t, "pkindex-meta/manifest/7/2/by-dev-dml_0_7v0", PointerKey(7, testIndexID, "by-dev-dml_0_7v0"))
	assert.Equal(t, "files/pk_index/7/2/by-dev-dml_0_7v0/sst", pkindex.SSTBasePath("files", 7, testIndexID, "by-dev-dml_0_7v0"))
	assert.Equal(t, "files/pk_index/7/2/by-dev-dml_0_7v0/sst/42.sst", pkindex.SSTKey("files/pk_index/7/2/by-dev-dml_0_7v0/sst", 42))
	assert.Equal(t, "files/pk_index/7/2/by-dev-dml_0_7v0/manifest/3-abc.pb", pkindex.ManifestBodyKey(pkindex.ManifestDir("files", 7, testIndexID, "by-dev-dml_0_7v0"), 3, "abc"))
}

func TestParsePointerKey(t *testing.T) {
	coll, indexID, vch, ok := ParsePointerKey("pkindex-meta/manifest/7/2/by-dev-dml_0_7v0")
	assert.True(t, ok)
	assert.EqualValues(t, 7, coll)
	assert.EqualValues(t, testIndexID, indexID)
	assert.Equal(t, "by-dev-dml_0_7v0", vch)
	for _, bad := range []string{
		"pkindex-meta/manifest/x/2/v",
		"pkindex-meta/manifest/7/x/v",
		"pkindex-meta/manifest/7/2/a/b",
		"pkindex-meta/manifest/7/2/",
		"pkindex-meta/manifest/7/2",
		"pkindex-meta/manifest/7/",
		"pkindex-meta/manifest/7",
	} {
		_, _, _, ok = ParsePointerKey(bad)
		assert.False(t, ok, bad)
	}
}

func TestParseSSTKey(t *testing.T) {
	base := "files/pk_index/7/v/sst"
	id, ok := pkindex.ParseSSTKey(base, base+"/42.sst")
	assert.True(t, ok)
	assert.EqualValues(t, 42, id)
	for _, bad := range []string{base + "/42.tmp", base + "/x.sst", "other/42.sst", base + "/sub/42.sst"} {
		_, ok := pkindex.ParseSSTKey(base, bad)
		assert.False(t, ok, bad)
	}
}

func TestParseManifestBodyKey(t *testing.T) {
	dir := pkindex.ManifestDir("files", 7, testIndexID, "v")
	v, ok := pkindex.ParseManifestBodyKey(dir, dir+"/12-abc.pb")
	assert.True(t, ok)
	assert.EqualValues(t, 12, v)
	v, ok = pkindex.ParseManifestBodyKey(dir, dir+"/13-0b2f6c1e-8d4a-4f7e-9c3b-5a1d2e3f4a5b.pb")
	assert.True(t, ok)
	assert.EqualValues(t, 13, v)
	for _, bad := range []string{dir + "/12.pb", dir + "/x-abc.pb", dir + "/12-abc.txt"} {
		_, ok := pkindex.ParseManifestBodyKey(dir, bad)
		assert.False(t, ok, bad)
	}
}

// A store failure that a retry does not fix keeps its own merr code. Other
// store failures, such as a throttle or a generic IO failure, are marked as
// pkindex.ErrUnavailable.
func TestStoreFailureClassification(t *testing.T) {
	cases := []struct {
		name        string
		err         error
		unavailable bool
		code        int32
	}{
		{"throttle", merr.WrapErrIoTooManyRequests("k", errors.New("slow down")), true, merr.Code(merr.ErrServiceUnavailable)},
		{"io failed", merr.WrapErrIoFailed("k", errors.New("connection refused")), true, merr.Code(merr.ErrServiceUnavailable)},
		{"untyped", errors.New("x"), true, merr.Code(merr.ErrServiceUnavailable)},
		{"permission denied", merr.WrapErrIoPermissionDenied("k", errors.New("access denied")), false, merr.Code(merr.ErrIoPermissionDenied)},
		{"bucket not found", merr.WrapErrIoBucketNotFound("k", errors.New("no such bucket")), false, merr.Code(merr.ErrIoBucketNotFound)},
		{"invalid credentials", merr.WrapErrIoInvalidCredentials("k", errors.New("expired token")), false, merr.Code(merr.ErrIoInvalidCredentials)},
		{"entity too large", merr.WrapErrIoEntityTooLarge("k", errors.New("too large")), false, merr.Code(merr.ErrIoEntityTooLarge)},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			m, _, s := assigned(t, 3)
			s.WriteErr = c.err
			_, err := m.CommitFlush(context.Background(), flush(3, 10, 1))
			require.Error(t, err)
			assert.Equal(t, c.unavailable, errors.Is(err, pkindex.ErrUnavailable), "%v", err)
			got := pkindex.ToMerr(err)
			assert.Equal(t, c.code, merr.Code(got), "%v", got)
			assert.Equal(t, c.unavailable, merr.IsRetryableErr(got), "%v", got)
		})
	}
}

func TestFlushReclaimedSST(t *testing.T) {
	base := &pkindexpb.Manifest{Version: 2, CheckpointTimeTick: 10, LastFlushTerm: 1, Ssts: ssts(3)}

	_, err := applyFlush(base, editFlush(1, 20, 9, 5), "b", 5)
	assert.True(t, errors.Is(err, ErrSSTReclaimed), "%v", err)

	next, err := applyFlush(base, editFlush(1, 20, 9, 6), "b", 5)
	require.NoError(t, err)
	assert.Equal(t, []int64{9, 6, 3}, sstIDs(next))

	// a duplicate is a caller bug and keeps its own error
	_, err = applyFlush(base, editFlush(1, 20, 3), "b", 5)
	assert.True(t, errors.Is(err, ErrDuplicateSST), "%v", err)

	// an applied retry is not checked: its SSTs are on the pointer chain
	next, err = applyFlush(base, editFlush(1, 10, 1), "b", 5)
	require.NoError(t, err)
	assert.Nil(t, next)
}

func TestAdvanceMaxReclaimedSSTID(t *testing.T) {
	ctx := context.Background()
	m, p, _ := assigned(t, 1)
	_, err := m.CommitFlush(ctx, flush(1, 10, 3))
	require.NoError(t, err)
	key := PointerKey(1, testIndexID, vch)
	read, _, err := p.Load(ctx, key)
	require.NoError(t, err)

	require.NoError(t, m.AdvanceMaxReclaimedSSTID(ctx, 1, testIndexID, vch, read, 7))
	raised, _, err := p.Load(ctx, key)
	require.NoError(t, err)
	ptr, err := decodePointer(key, raised)
	require.NoError(t, err)
	assert.EqualValues(t, 7, ptr.GetMaxReclaimedSstId())
	assert.EqualValues(t, 1, ptr.GetVersion())

	// the cache follows the raise: the next flush commits without a reload
	// and keeps the value, and an applied retry still succeeds
	_, err = m.CommitFlush(ctx, flush(1, 20, 6))
	assert.True(t, errors.Is(err, ErrSSTReclaimed), "%v", err)
	mf, err := m.CommitFlush(ctx, flush(1, 10, 3))
	require.NoError(t, err)
	assert.EqualValues(t, 1, mf.GetVersion())
	mf, err = m.CommitFlush(ctx, flush(1, 20, 8))
	require.NoError(t, err)
	assert.EqualValues(t, 2, mf.GetVersion())
	cur, _, err := p.Load(ctx, key)
	require.NoError(t, err)
	ptr, err = decodePointer(key, cur)
	require.NoError(t, err)
	assert.EqualValues(t, 7, ptr.GetMaxReclaimedSstId())

	// the pointer changed since the read: the raise fails and writes nothing
	err = m.AdvanceMaxReclaimedSSTID(ctx, 1, testIndexID, vch, raised, 9)
	assert.True(t, errors.Is(err, pkindex.ErrUnavailable), "%v", err)
	after, _, err := p.Load(ctx, key)
	require.NoError(t, err)
	assert.Equal(t, cur, after)

	// a value at or below the stored one writes nothing, even on a stale read
	p.WriteErr = errors.New("must not write")
	require.NoError(t, m.AdvanceMaxReclaimedSSTID(ctx, 1, testIndexID, vch, raised, 7))
	p.WriteErr = nil
}

func TestAdvanceAndFlushOnTwoManagers(t *testing.T) {
	ctx := context.Background()
	gcMgr, p, s := assigned(t, 1)
	_, err := gcMgr.CommitFlush(ctx, flush(1, 10))
	require.NoError(t, err)
	other := New(p, s, testRoot)
	key := PointerKey(1, testIndexID, vch)
	read, _, err := p.Load(ctx, key)
	require.NoError(t, err)

	// a flush on the other manager wins first: the raise fails
	_, err = other.CommitFlush(ctx, flush(1, 20, 7))
	require.NoError(t, err)
	assert.Error(t, gcMgr.AdvanceMaxReclaimedSSTID(ctx, 1, testIndexID, vch, read, 7))

	// the raise wins first: the flush on the other manager is rejected
	read, _, err = p.Load(ctx, key)
	require.NoError(t, err)
	require.NoError(t, gcMgr.AdvanceMaxReclaimedSSTID(ctx, 1, testIndexID, vch, read, 8))
	_, err = other.CommitFlush(ctx, flush(1, 30, 8))
	assert.True(t, errors.Is(err, pkindex.ErrUnavailable), "stale cache: %v", err)
	_, err = other.CommitFlush(ctx, flush(1, 30, 8))
	assert.True(t, errors.Is(err, ErrSSTReclaimed), "%v", err)
}

func sstRef(id, sortedRunID int64, minKey, maxKey string) *pkindexpb.SSTRef {
	return &pkindexpb.SSTRef{Id: id, SortedRunId: sortedRunID, Size: 10, MinKey: []byte(minKey), MaxKey: []byte(maxKey)}
}

func manifestWith(ssts ...*pkindexpb.SSTRef) *pkindexpb.Manifest {
	return &pkindexpb.Manifest{CollectionId: 1, Vchannel: vch, Version: 3, Ssts: ssts}
}

func TestApplyCompactionRunRules(t *testing.T) {
	// list (newest first): L0 9, L0 8, run 5 {7, 6}, run 4 {3}
	cur := manifestWith(sstRef(9, 0, "a", "z"), sstRef(8, 0, "a", "z"), sstRef(7, 5, "a", "m"), sstRef(6, 5, "n", "z"), sstRef(3, 4, "a", "z"))
	out := func(sortedRunID int64) []*pkindexpb.SSTRef {
		return []*pkindexpb.SSTRef{sstRef(20, sortedRunID, "a", "k"), sstRef(21, sortedRunID, "l", "z")}
	}

	t.Run("l0 to run keeps the l0 prefix", func(t *testing.T) {
		next, err := applyCompaction(cur, Compaction{Inputs: []int64{9, 8}, Outputs: out(6)})
		require.NoError(t, err)
		require.Equal(t, []int64{20, 21, 7, 6, 3}, sstIDs(next))
	})
	t.Run("inputs are exactly one run", func(t *testing.T) {
		next, err := applyCompaction(cur, Compaction{Inputs: []int64{7, 6}, Outputs: out(6)})
		require.NoError(t, err)
		require.Equal(t, []int64{9, 8, 20, 21, 3}, sstIDs(next))
	})
	t.Run("l0 tables plus a whole run", func(t *testing.T) {
		next, err := applyCompaction(cur, Compaction{Inputs: []int64{8, 7, 6}, Outputs: out(6)})
		require.NoError(t, err)
		require.Equal(t, []int64{9, 20, 21, 3}, sstIDs(next))
	})
	t.Run("inputs must not split a run at the start edge", func(t *testing.T) {
		_, err := applyCompaction(cur, Compaction{Inputs: []int64{6, 3}, Outputs: out(6)})
		require.ErrorIs(t, err, ErrStaleEdit)
	})
	t.Run("all inputs may vanish", func(t *testing.T) {
		next, err := applyCompaction(cur, Compaction{Inputs: []int64{7, 6}, Outputs: nil})
		require.NoError(t, err)
		require.Equal(t, []int64{9, 8, 3}, sstIDs(next))
		next, err = applyCompaction(cur, Compaction{Inputs: []int64{3}, Outputs: nil})
		require.NoError(t, err)
		require.Equal(t, []int64{9, 8, 7, 6}, sstIDs(next))
	})
	t.Run("inputs must not split a run", func(t *testing.T) {
		_, err := applyCompaction(cur, Compaction{Inputs: []int64{8, 7}, Outputs: out(6)})
		require.ErrorIs(t, err, ErrStaleEdit)
	})
	t.Run("outputs need one new run id", func(t *testing.T) {
		_, err := applyCompaction(cur, Compaction{Inputs: []int64{9, 8}, Outputs: out(0)})
		require.ErrorIs(t, err, ErrStaleEdit)
		_, err = applyCompaction(cur, Compaction{Inputs: []int64{9, 8}, Outputs: out(5)})
		require.ErrorIs(t, err, ErrStaleEdit)
		mixed := out(6)
		mixed[1].SortedRunId = 7
		_, err = applyCompaction(cur, Compaction{Inputs: []int64{9, 8}, Outputs: mixed})
		require.ErrorIs(t, err, ErrStaleEdit)
	})
	t.Run("outputs must be ascending and disjoint", func(t *testing.T) {
		overlap := []*pkindexpb.SSTRef{sstRef(20, 6, "a", "m"), sstRef(21, 6, "m", "z")}
		_, err := applyCompaction(cur, Compaction{Inputs: []int64{9, 8}, Outputs: overlap})
		require.ErrorIs(t, err, ErrStaleEdit)
	})
	t.Run("an output needs min key not above max key", func(t *testing.T) {
		inverted := []*pkindexpb.SSTRef{sstRef(20, 6, "k", "a")}
		_, err := applyCompaction(cur, Compaction{Inputs: []int64{9, 8}, Outputs: inverted})
		require.ErrorIs(t, err, ErrStaleEdit)
	})
	t.Run("an l0 table must not end up behind a run", func(t *testing.T) {
		_, err := applyCompaction(cur, Compaction{Inputs: []int64{9}, Outputs: []*pkindexpb.SSTRef{sstRef(20, 6, "a", "z")}})
		require.ErrorIs(t, err, ErrStaleEdit)
		single := manifestWith(sstRef(9, 0, "a", "z"), sstRef(8, 0, "a", "z"), sstRef(7, 0, "a", "z"))
		_, err = applyCompaction(single, Compaction{Inputs: []int64{8}, Outputs: []*pkindexpb.SSTRef{sstRef(20, 6, "a", "z")}})
		require.ErrorIs(t, err, ErrStaleEdit)
	})
}

func TestApplyFlushClearsRunID(t *testing.T) {
	req := &pkindexpb.CommitFlushRequest{
		CollectionId: 1, Vchannel: vch, PchannelTerm: 1, CheckpointTimeTick: 10,
		AddSsts: []*pkindexpb.SSTRef{sstRef(1, 99, "a", "z")},
	}
	next, err := applyFlush(nil, req, "base", 0)
	require.NoError(t, err)
	require.Zero(t, next.GetSsts()[0].GetSortedRunId())
}

type recordingObserver struct {
	mu       sync.Mutex
	versions []int64
	dropped  []Target
}

func (o *recordingObserver) ManifestDropped(_ context.Context, target Target) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.dropped = append(o.dropped, target)
}

func (o *recordingObserver) ManifestChanged(_ context.Context, m *pkindexpb.Manifest) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.versions = append(o.versions, m.GetVersion())
}

func TestManagerObserverAndCurrent(t *testing.T) {
	ctx := context.Background()
	m, _, _ := assigned(t, 1)
	obs := &recordingObserver{}
	m.SetObserver(obs)
	_, err := m.CommitFlush(ctx, flush(1, 10, 1))
	require.NoError(t, err)
	_, err = m.CommitFlush(ctx, flush(1, 20, 2))
	require.NoError(t, err)
	// An applied retry reports the current version without another write.
	_, err = m.CommitFlush(ctx, flush(1, 20, 2))
	require.NoError(t, err)
	require.Equal(t, []int64{1, 2, 2}, obs.versions)

	cur, err := m.Current(ctx, Target{CollectionID: 1, IndexID: testIndexID, VChannel: vch}, 0)
	require.NoError(t, err)
	require.EqualValues(t, 2, cur.GetVersion())
	none, err := m.Current(ctx, Target{CollectionID: 1, IndexID: testIndexID, VChannel: vch + "x"}, 0)
	require.NoError(t, err)
	require.Nil(t, none)
}

func TestCurrentRefreshesObservedVersionAndRetriesReadFailure(t *testing.T) {
	ctx := context.Background()
	m, meta, store := assigned(t, 1)
	first, err := m.CommitFlush(ctx, flush(1, 10, 1))
	require.NoError(t, err)
	other := New(meta, store, testRoot)
	newer, err := other.CommitFlush(ctx, flush(1, 20, 2))
	require.NoError(t, err)
	target := Target{CollectionID: 1, IndexID: testIndexID, VChannel: vch}
	// A matching observed version uses the cache even if storage is down.
	store.ReadErr = errors.New("temporarily unavailable")
	cur, err := m.Current(ctx, target, first.GetVersion())
	require.NoError(t, err)
	require.Same(t, first, cur)
	cur, err = m.Current(ctx, target, newer.GetVersion())
	require.Nil(t, cur)
	require.True(t, errors.Is(err, pkindex.ErrUnavailable))
	// A failed refresh must not restore the stale cache entry.
	cur, err = m.Current(ctx, target, newer.GetVersion())
	require.NoError(t, err)
	require.True(t, proto.Equal(newer, cur))
}

// A zero-output compaction that is applied a second time is an applied retry.
func TestZeroOutputCompactionRetry(t *testing.T) {
	m, err := applyEditFlush(nil, editFlush(1, 10, 2, 1))
	require.NoError(t, err)
	edit := Compaction{Inputs: []int64{2, 1}}
	c, err := applyCompaction(m, edit)
	require.NoError(t, err)
	require.NotNil(t, c)
	again, err := applyCompaction(c, edit)
	require.NoError(t, err)
	require.Nil(t, again)
}

// A commit whose pointer write fails is not reported.
func TestObserverNotCalledOnFailedCommit(t *testing.T) {
	ctx := context.Background()
	m, p, _ := assigned(t, 1)
	obs := &recordingObserver{}
	m.SetObserver(obs)
	_, err := m.CommitFlush(ctx, flush(1, 10, 1))
	require.NoError(t, err)
	p.WriteErr = errors.New("crash")
	_, err = m.CommitFlush(ctx, flush(1, 20, 2))
	require.Error(t, err)
	require.Equal(t, []int64{1}, obs.versions)
}

// An edit that is rejected as stale drops the cached manifest: the next read
// sees the version that another coordinator committed.
func TestStaleEditForgetsCache(t *testing.T) {
	ctx := context.Background()
	m, p, s := assigned(t, 1)
	_, err := m.CommitFlush(ctx, flush(1, 10, 2, 1))
	require.NoError(t, err)

	// another coordinator on the same stores flushes SST 3
	other := New(p, s, testRoot)
	_, err = other.CommitFlush(ctx, flush(1, 20, 3))
	require.NoError(t, err)

	cached, err := m.Current(ctx, Target{CollectionID: 1, IndexID: testIndexID, VChannel: vch}, 0)
	require.NoError(t, err)
	require.EqualValues(t, 1, cached.GetVersion())

	// the compaction plans SST 3, which the cached manifest does not hold
	_, err = m.CommitCompaction(ctx, 1, testIndexID, vch, Compaction{Inputs: []int64{3, 2}, Outputs: runOut(7, 11)})
	require.True(t, errors.Is(err, ErrStaleEdit))

	cur, err := m.Current(ctx, Target{CollectionID: 1, IndexID: testIndexID, VChannel: vch}, 0)
	require.NoError(t, err)
	require.EqualValues(t, 2, cur.GetVersion())
	assert.ElementsMatch(t, []int64{1, 2, 3}, sstIDs(cur))
}

func TestCompactionPreservesReclaimedSSTID(t *testing.T) {
	ctx := context.Background()
	m, meta, _ := assigned(t, 1)
	_, err := m.CommitFlush(ctx, flush(1, 10, 3))
	require.NoError(t, err)
	key := PointerKey(1, testIndexID, vch)
	pointer, _, err := meta.Load(ctx, key)
	require.NoError(t, err)
	require.NoError(t, m.AdvanceMaxReclaimedSSTID(ctx, 1, testIndexID, vch, pointer, 7))
	_, err = m.CommitCompaction(ctx, 1, testIndexID, vch, Compaction{Inputs: []int64{3}, Outputs: []*pkindexpb.SSTRef{sstRef(9, 11, "a", "z")}})
	require.NoError(t, err)
	pointer, _, err = meta.Load(ctx, key)
	require.NoError(t, err)
	got, err := decodePointer(key, pointer)
	require.NoError(t, err)
	require.EqualValues(t, 7, got.GetMaxReclaimedSstId())
	_, err = m.CommitFlush(ctx, flush(1, 20, 6))
	require.ErrorIs(t, err, ErrSSTReclaimed)
}

func TestCompactionRejectsReclaimedOutputs(t *testing.T) {
	ctx := context.Background()
	m, meta, _ := assigned(t, 1)
	_, err := m.CommitFlush(ctx, flush(1, 10, 3))
	require.NoError(t, err)
	key := PointerKey(1, testIndexID, vch)
	pointer, _, err := meta.Load(ctx, key)
	require.NoError(t, err)
	require.NoError(t, m.AdvanceMaxReclaimedSSTID(ctx, 1, testIndexID, vch, pointer, 7))
	edit := Compaction{Inputs: []int64{3}, Outputs: []*pkindexpb.SSTRef{sstRef(6, 11, "a", "z")}}
	_, err = m.CommitCompaction(ctx, 1, testIndexID, vch, edit)
	require.ErrorIs(t, err, ErrSSTReclaimed)
	edit.Outputs[0].Id = 8
	_, err = m.CommitCompaction(ctx, 1, testIndexID, vch, edit)
	require.NoError(t, err)
	pointer, _, err = meta.Load(ctx, key)
	require.NoError(t, err)
	require.NoError(t, m.AdvanceMaxReclaimedSSTID(ctx, 1, testIndexID, vch, pointer, 9))
	_, err = m.CommitCompaction(ctx, 1, testIndexID, vch, edit)
	require.NoError(t, err, "an applied retry is safe even below the watermark")
}

func TestCommitFlushResetTimeTick(t *testing.T) {
	ctx := context.Background()
	m, _, _ := assigned(t, 1)

	first, err := m.CommitFlush(ctx, flush(1, 10, 1, 2))
	require.NoError(t, err)
	assert.ElementsMatch(t, []int64{1, 2}, sstIDs(first))

	// A flush carrying reset_time_tick replaces the table set with only AddSsts,
	// even when AddSsts is empty.
	resetReq := flush(1, 20)
	resetReq.ResetTimeTick = 15
	afterReset, err := m.CommitFlush(ctx, resetReq)
	require.NoError(t, err)
	assert.EqualValues(t, 2, afterReset.GetVersion())
	assert.EqualValues(t, 20, afterReset.GetCheckpointTimeTick())
	assert.Empty(t, afterReset.GetSsts())

	// Retry of the same reset flush returns the committed manifest.
	retried, err := m.CommitFlush(ctx, resetReq)
	require.NoError(t, err)
	assert.True(t, proto.Equal(afterReset, retried))

	// Reset with new SSTs replaces previous tables and keeps only the new ones.
	resetWithSSTs := flush(1, 30, 5)
	resetWithSSTs.ResetTimeTick = 25
	replaced, err := m.CommitFlush(ctx, resetWithSSTs)
	require.NoError(t, err)
	assert.EqualValues(t, 3, replaced.GetVersion())
	assert.Equal(t, []int64{5}, sstIDs(replaced))
}

func TestDropIndexNotifiesObserver(t *testing.T) {
	ctx := context.Background()
	m, meta, _ := assigned(t, 1)
	obs := &recordingObserver{}
	m.SetObserver(obs)

	_, err := m.CommitFlush(ctx, flush(1, 10, 1))
	require.NoError(t, err)

	require.NoError(t, m.DropIndex(ctx, 1, testIndexID, []string{vch}))
	_, ok, err := meta.Load(ctx, PointerKey(1, testIndexID, vch))
	require.NoError(t, err)
	assert.False(t, ok)

	cur, err := m.Current(ctx, Target{CollectionID: 1, IndexID: testIndexID, VChannel: vch}, 0)
	require.NoError(t, err)
	assert.Nil(t, cur)

	assert.Equal(t, []Target{{CollectionID: 1, IndexID: testIndexID, VChannel: vch}}, obs.dropped)
}

func TestLoadPointersCached(t *testing.T) {
	ctx := context.Background()
	m, meta, store := assigned(t, 1)
	target := Target{CollectionID: 1, IndexID: testIndexID, VChannel: vch}

	// CommitFlush populates the pointer cache so LoadPointersCached makes 0 MultiLoad calls.
	_, err := m.CommitFlush(ctx, flush(1, 10, 1, 2))
	require.NoError(t, err)
	res := m.LoadPointersCached(ctx, []Target{target})
	require.Len(t, res, 1)
	require.NoError(t, res[0].Err)
	require.NotNil(t, res[0].Pointer)
	assert.EqualValues(t, 1, res[0].Pointer.GetVersion())
	assert.Equal(t, 0, meta.MultiLoadCalls)

	// CommitCompaction updates the pointer cache in place (still 0 MultiLoad calls).
	_, err = m.CommitCompaction(ctx, 1, testIndexID, vch, Compaction{
		Inputs:  []int64{1, 2},
		Outputs: []*pkindexpb.SSTRef{sstRef(10, 100, "a", "z")},
	})
	require.NoError(t, err)
	res = m.LoadPointersCached(ctx, []Target{target})
	require.NoError(t, res[0].Err)
	assert.EqualValues(t, 2, res[0].Pointer.GetVersion())
	assert.Equal(t, 0, meta.MultiLoadCalls)

	// AdvanceMaxReclaimedSSTID updates the cached pointer too.
	rawPtr, found, err := meta.Load(ctx, PointerKey(1, testIndexID, vch))
	require.NoError(t, err)
	require.True(t, found)
	require.NoError(t, m.AdvanceMaxReclaimedSSTID(ctx, 1, testIndexID, vch, rawPtr, 5))
	res = m.LoadPointersCached(ctx, []Target{target})
	require.NoError(t, res[0].Err)
	assert.EqualValues(t, 5, res[0].Pointer.GetMaxReclaimedSstId())
	assert.Equal(t, 0, meta.MultiLoadCalls)

	// Strong LoadPointers always bypasses the cache and calls MultiLoad.
	strong := m.LoadPointers(ctx, []Target{target})
	require.NoError(t, strong[0].Err)
	assert.EqualValues(t, 2, strong[0].Pointer.GetVersion())
	assert.Equal(t, 1, meta.MultiLoadCalls)

	// Fresh Manager (e.g. after DataCoord restart): first LoadPointersCached misses
	// once and warms the cache; second call hits cache with 0 extra MultiLoad calls.
	restarted := New(meta, store, "files")
	res = restarted.LoadPointersCached(ctx, []Target{target})
	require.NoError(t, res[0].Err)
	assert.EqualValues(t, 2, res[0].Pointer.GetVersion())
	assert.Equal(t, 2, meta.MultiLoadCalls)

	res = restarted.LoadPointersCached(ctx, []Target{target})
	require.NoError(t, res[0].Err)
	assert.EqualValues(t, 2, res[0].Pointer.GetVersion())
	assert.Equal(t, 2, meta.MultiLoadCalls)

	// DropIndex evicts the pointer cache; next cached lookup reloads and sees nil.
	require.NoError(t, restarted.DropIndex(ctx, 1, testIndexID, []string{vch}))
	res = restarted.LoadPointersCached(ctx, []Target{target})
	require.NoError(t, res[0].Err)
	assert.Nil(t, res[0].Pointer)
	assert.Equal(t, 3, meta.MultiLoadCalls)

	// Concurrent DropIndex completing after MultiLoad read the pre-drop pointer
	// must not resurrect the dropped pointer in the cache (dropEpoch guard).
	m2 := New(meta, store, "files")
	_, err = m2.CommitFlush(ctx, flush(1, 20, 20))
	require.NoError(t, err)
	cold := New(meta, store, "files")
	meta.AfterMultiLoad = func() {
		// DropIndex runs after MultiLoad already read the pre-drop pointer,
		// before LoadPointersCached refills cold.pointers.
		require.NoError(t, cold.DropIndex(ctx, 1, testIndexID, []string{vch}))
	}
	res = cold.LoadPointersCached(ctx, []Target{target})
	require.NoError(t, res[0].Err)
	require.NotNil(t, res[0].Pointer, "in-flight read saw the pre-drop pointer")
	// Cache must remain empty (dropEpoch prevented refilling stale entry).
	cold.mu.Lock()
	_, exists := cold.pointers[PointerKey(1, testIndexID, vch)]
	cold.mu.Unlock()
	assert.False(t, exists)
	// Next cached lookup reloads from meta and observes nil.
	res = cold.LoadPointersCached(ctx, []Target{target})
	require.NoError(t, res[0].Err)
	assert.Nil(t, res[0].Pointer)

	// Cold-start failover overlap:
	// 1. Current(observedVersion) evicts stale m.pointers[key] even when
	//    m.manifests[key] is nil and store.Read fails transiently.
	// 2. load clears ghost m.pointers[key] when meta.Load observes !found.
	m3 := New(meta, store, "files")
	_, err = m3.CommitFlush(ctx, flush(1, 30, 30))
	require.NoError(t, err)
	standby := New(meta, store, "files")
	// Warm standby.pointers[key] via LoadPointersCached while standby.manifests[key] stays nil.
	res = standby.LoadPointersCached(ctx, []Target{target})
	require.NoError(t, res[0].Err)
	require.NotNil(t, res[0].Pointer)
	assert.EqualValues(t, 1, res[0].Pointer.GetVersion())
	// Another coordinator advances the manifest to v2, then store.Read fails transiently.
	_, err = m3.CommitFlush(ctx, flush(1, 40, 40))
	require.NoError(t, err)
	store.ReadErr = errors.New("transient object store read error")
	_, err = standby.Current(ctx, target, 2)
	require.Error(t, err)
	standby.mu.Lock()
	_, stillCached := standby.pointers[PointerKey(1, testIndexID, vch)]
	standby.mu.Unlock()
	assert.False(t, stillCached, "Current(observedVersion) must evict stale pointer cache even when manifests map is empty")

	// Re-warm standby.pointers[key], then drop via m3 (simulating outgoing coordinator drop).
	res = standby.LoadPointersCached(ctx, []Target{target})
	require.NoError(t, res[0].Err)
	require.NotNil(t, res[0].Pointer)
	require.NoError(t, m3.DropIndex(ctx, 1, testIndexID, []string{vch}))
	cur, err := standby.Current(ctx, target, 0)
	require.NoError(t, err)
	assert.Nil(t, cur)
	standby.mu.Lock()
	_, ghostExists := standby.pointers[PointerKey(1, testIndexID, vch)]
	standby.mu.Unlock()
	assert.False(t, ghostExists, "load(!found) must evict ghost entry from pointer cache")
}

func TestLoadPointersCachedTTL(t *testing.T) {
	t.Run("failover overlap converges after TTL expiry", func(t *testing.T) {
		ctx := context.Background()
		a, meta, store := assigned(t, 1)
		b := New(meta, store, testRoot)
		now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
		b.now = func() time.Time { return now }

		target := Target{CollectionID: 1, IndexID: testIndexID, VChannel: vch}

		// A commits V1; B caches V1 via LoadPointersCached.
		v1, err := a.CommitFlush(ctx, flush(1, 10, 1))
		require.NoError(t, err)
		require.EqualValues(t, 1, v1.GetVersion())

		res := b.LoadPointersCached(ctx, []Target{target})
		require.Len(t, res, 1)
		require.NoError(t, res[0].Err)
		require.NotNil(t, res[0].Pointer)
		assert.EqualValues(t, 1, res[0].Pointer.GetVersion())
		assert.Equal(t, 1, meta.MultiLoadCalls)

		// A commits V2 during failover overlap while B still holds cached V1.
		v2, err := a.CommitFlush(ctx, flush(1, 20, 2))
		require.NoError(t, err)
		require.EqualValues(t, 2, v2.GetVersion())

		// Before minimum jittered TTL (0.8 * pointerCacheTTL), B still serves V1 from cache.
		now = now.Add(pointerCacheTTL*4/5 - time.Second)
		res = b.LoadPointersCached(ctx, []Target{target})
		require.NoError(t, res[0].Err)
		require.NotNil(t, res[0].Pointer)
		assert.EqualValues(t, 1, res[0].Pointer.GetVersion())
		assert.Equal(t, 1, meta.MultiLoadCalls)

		// Advance B's clock past maximum jittered TTL (1.2 * pointerCacheTTL).
		// B converges to V2 automatically without calling b.Current.
		now = now.Add(pointerCacheTTL*2/5 + 2*time.Second)
		res = b.LoadPointersCached(ctx, []Target{target})
		require.NoError(t, res[0].Err)
		require.NotNil(t, res[0].Pointer)
		assert.EqualValues(t, 2, res[0].Pointer.GetVersion())
		assert.Equal(t, 2, meta.MultiLoadCalls)

		// Subsequent call hits the refreshed cache (0 extra MultiLoad calls).
		res = b.LoadPointersCached(ctx, []Target{target})
		require.NoError(t, res[0].Err)
		require.NotNil(t, res[0].Pointer)
		assert.EqualValues(t, 2, res[0].Pointer.GetVersion())
		assert.Equal(t, 2, meta.MultiLoadCalls)
	})

	t.Run("unchanged quiet vchannel renews TTL after expiry", func(t *testing.T) {
		ctx := context.Background()
		m, meta, _ := assigned(t, 1)
		now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
		m.now = func() time.Time { return now }

		target := Target{CollectionID: 1, IndexID: testIndexID, VChannel: vch}
		key := PointerKey(1, testIndexID, vch)

		_, err := m.CommitFlush(ctx, flush(1, 10, 1))
		require.NoError(t, err)
		assert.Equal(t, 0, meta.MultiLoadCalls)

		m.mu.Lock()
		initialExpiry := m.pointers[key].expiresAt
		m.mu.Unlock()
		assert.False(t, initialExpiry.Before(now.Add(pointerCacheTTL*4/5)))
		assert.True(t, initialExpiry.Before(now.Add(pointerCacheTTL*6/5)))

		// Advance past 1.2 * pointerCacheTTL: entry expires, reloads once via MultiLoad and renews expiresAt.
		now = now.Add(pointerCacheTTL*6/5 + time.Second)
		res := m.LoadPointersCached(ctx, []Target{target})
		require.Len(t, res, 1)
		require.NoError(t, res[0].Err)
		require.NotNil(t, res[0].Pointer)
		assert.EqualValues(t, 1, res[0].Pointer.GetVersion())
		assert.Equal(t, 1, meta.MultiLoadCalls)

		m.mu.Lock()
		renewedExpiry := m.pointers[key].expiresAt
		m.mu.Unlock()
		assert.True(t, renewedExpiry.After(initialExpiry))
		assert.False(t, renewedExpiry.Before(now.Add(pointerCacheTTL*4/5)))
		assert.True(t, renewedExpiry.Before(now.Add(pointerCacheTTL*6/5)))

		// Next call hits the renewed cache entry with 0 extra MultiLoad calls.
		res = m.LoadPointersCached(ctx, []Target{target})
		require.NoError(t, res[0].Err)
		require.NotNil(t, res[0].Pointer)
		assert.EqualValues(t, 1, res[0].Pointer.GetVersion())
		assert.Equal(t, 1, meta.MultiLoadCalls)
	})

	t.Run("outgoing coordinator drop evicts ghost entry after TTL expiry", func(t *testing.T) {
		ctx := context.Background()
		a, meta, store := assigned(t, 1)
		b := New(meta, store, testRoot)
		now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
		b.now = func() time.Time { return now }

		target := Target{CollectionID: 1, IndexID: testIndexID, VChannel: vch}
		key := PointerKey(1, testIndexID, vch)

		_, err := a.CommitFlush(ctx, flush(1, 10, 1))
		require.NoError(t, err)

		res := b.LoadPointersCached(ctx, []Target{target})
		require.Len(t, res, 1)
		require.NoError(t, res[0].Err)
		require.NotNil(t, res[0].Pointer)
		assert.EqualValues(t, 1, res[0].Pointer.GetVersion())
		assert.Equal(t, 1, meta.MultiLoadCalls)

		// Outgoing coordinator A drops the index during failover overlap.
		require.NoError(t, a.DropIndex(ctx, 1, testIndexID, []string{vch}))

		// After TTL expires, B's LoadPointersCached returns nil and evicts the ghost entry.
		now = now.Add(pointerCacheTTL*6/5 + time.Second)
		res = b.LoadPointersCached(ctx, []Target{target})
		require.NoError(t, res[0].Err)
		assert.Nil(t, res[0].Pointer)
		assert.Equal(t, 2, meta.MultiLoadCalls)

		b.mu.Lock()
		_, exists := b.pointers[key]
		b.mu.Unlock()
		assert.False(t, exists, "expired ghost entry must be evicted when etcd reports !found")
	})

	t.Run("concurrent CommitFlush during AfterMultiLoad after TTL expiry is not regressed or evicted", func(t *testing.T) {
		ctx := context.Background()
		target := Target{CollectionID: 1, IndexID: testIndexID, VChannel: vch}
		key := PointerKey(1, testIndexID, vch)

		// Sub-case 1: MultiLoad reads expired V1 while B concurrently commits V2.
		// Refill must not regress B.pointers[key] from V2 back to V1.
		b, meta, _ := assigned(t, 1)
		now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
		b.now = func() time.Time { return now }

		_, err := b.CommitFlush(ctx, flush(1, 10, 1))
		require.NoError(t, err)

		now = now.Add(pointerCacheTTL*6/5 + time.Second)
		meta.AfterMultiLoad = func() {
			_, err := b.CommitFlush(ctx, flush(1, 20, 2))
			require.NoError(t, err)
		}
		res := b.LoadPointersCached(ctx, []Target{target})
		require.Len(t, res, 1)
		require.NoError(t, res[0].Err)
		require.NotNil(t, res[0].Pointer)
		assert.EqualValues(t, 1, res[0].Pointer.GetVersion(), "in-flight MultiLoad saw V1")
		assert.Equal(t, 1, meta.MultiLoadCalls)

		// Cache must hold V2 (not regressed to V1), and next call hits cache.
		res = b.LoadPointersCached(ctx, []Target{target})
		require.NoError(t, res[0].Err)
		require.NotNil(t, res[0].Pointer)
		assert.EqualValues(t, 2, res[0].Pointer.GetVersion())
		assert.Equal(t, 1, meta.MultiLoadCalls)

		// Sub-case 2: MultiLoad observes !found for an expired entry while B concurrently
		// commits a fresh manifest (or refills a newly created manifest without bumping dropEpoch).
		// Refill must not evict the fresh write from B.pointers[key].
		a2, meta2, store2 := assigned(t, 1)
		b2 := New(meta2, store2, testRoot)
		now2 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
		b2.now = func() time.Time { return now2 }

		_, err = a2.CommitFlush(ctx, flush(1, 10, 1))
		require.NoError(t, err)
		res = b2.LoadPointersCached(ctx, []Target{target})
		require.NoError(t, res[0].Err)
		require.NotNil(t, res[0].Pointer)
		require.NoError(t, a2.DropIndex(ctx, 1, testIndexID, []string{vch}))

		now2 = now2.Add(pointerCacheTTL*6/5 + time.Second)
		meta2.AfterMultiLoad = func() {
			_, err := b2.CommitFlush(ctx, flush(1, 20, 2))
			require.NoError(t, err)
		}
		res = b2.LoadPointersCached(ctx, []Target{target})
		require.NoError(t, res[0].Err)
		assert.Nil(t, res[0].Pointer, "in-flight MultiLoad observed !found before CommitFlush")
		assert.Equal(t, 2, meta2.MultiLoadCalls)

		b2.mu.Lock()
		cached, exists := b2.pointers[key]
		b2.mu.Unlock()
		require.True(t, exists, "fresh CommitFlush must not be evicted by in-flight !found MultiLoad")
		assert.EqualValues(t, 1, cached.ptr.GetVersion())

		// Next call hits cache (0 extra MultiLoad calls).
		res = b2.LoadPointersCached(ctx, []Target{target})
		require.NoError(t, res[0].Err)
		require.NotNil(t, res[0].Pointer)
		assert.EqualValues(t, 1, res[0].Pointer.GetVersion())
		assert.Equal(t, 2, meta2.MultiLoadCalls)

		// Sub-case 3: Same-dropEpoch guard — MultiLoad observes !found for an expired entry,
		// while another refill populates a fresh pointer without bumping dropEpoch.
		// The !lookupNow.Before(cur.expiresAt) guard prevents evicting the fresher entry.
		a3, meta3, store3 := assigned(t, 1)
		b3 := New(meta3, store3, testRoot)
		now3 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
		b3.now = func() time.Time { return now3 }

		_, err = a3.CommitFlush(ctx, flush(1, 10, 1))
		require.NoError(t, err)
		res = b3.LoadPointersCached(ctx, []Target{target})
		require.NoError(t, res[0].Err)
		require.NotNil(t, res[0].Pointer)
		oldBodyKey := res[0].Pointer.GetBodyKey()
		require.NoError(t, a3.DropIndex(ctx, 1, testIndexID, []string{vch}))

		now3 = now3.Add(pointerCacheTTL*6/5 + time.Second)
		meta3.AfterMultiLoad = func() {
			_, err := a3.CommitFlush(ctx, flush(1, 20, 2))
			require.NoError(t, err)
			// Concurrent LoadPointersCached reloads the new pointer into b3.pointers
			// with a fresh expiresAt > lookupNow, keeping b3.dropEpoch unchanged.
			refilled := b3.LoadPointersCached(ctx, []Target{target})
			require.NoError(t, refilled[0].Err)
			require.NotNil(t, refilled[0].Pointer)
		}
		res = b3.LoadPointersCached(ctx, []Target{target})
		require.NoError(t, res[0].Err)
		assert.Nil(t, res[0].Pointer)
		assert.Equal(t, 3, meta3.MultiLoadCalls)

		b3.mu.Lock()
		cached3, exists3 := b3.pointers[key]
		b3.mu.Unlock()
		require.True(t, exists3, "freshly refilled entry must not be evicted by stale !found MultiLoad")
		assert.EqualValues(t, 1, cached3.ptr.GetVersion())
		assert.NotEqual(t, oldBodyKey, cached3.ptr.GetBodyKey())

		res = b3.LoadPointersCached(ctx, []Target{target})
		require.NoError(t, res[0].Err)
		require.NotNil(t, res[0].Pointer)
		assert.EqualValues(t, 1, res[0].Pointer.GetVersion())
		assert.Equal(t, 3, meta3.MultiLoadCalls)
	})
}

func TestInstallBase_SuccessAndFirstFlush(t *testing.T) {
	ctx := context.Background()
	m, p, s := newTestManager()
	observer := &recordingObserver{}
	m.SetObserver(observer)

	baseSSTs := []*pkindexpb.SSTRef{
		{Id: 10, SortedRunId: 1, MinKey: []byte("a"), MaxKey: []byte("f"), Size: 100},
		{Id: 11, SortedRunId: 1, MinKey: []byte("g"), MaxKey: []byte("z"), Size: 200},
	}

	// InstallBase does NOT require pchannel topology assignment (coordinator-driven at LastFlushTerm=0).
	got, err := m.InstallBase(ctx, BaseManifestInstall{
		CollectionID:       1,
		IndexID:            testIndexID,
		VChannel:           vch,
		CheckpointTimeTick: 100,
		SSTs:               baseSSTs,
	})
	require.NoError(t, err)
	assert.EqualValues(t, 1, got.GetVersion())
	assert.EqualValues(t, 1, got.GetCollectionId())
	assert.EqualValues(t, testIndexID, got.GetIndexId())
	assert.Equal(t, vch, got.GetVchannel())
	assert.Equal(t, pkindex.SSTBasePath(testRoot, 1, testIndexID, vch), got.GetSstBasePath())
	assert.EqualValues(t, 0, got.GetLastFlushTerm())
	assert.EqualValues(t, 100, got.GetCheckpointTimeTick())
	assert.Equal(t, []int64{10, 11}, sstIDs(got))
	assert.EqualValues(t, 1, got.GetSsts()[0].GetSortedRunId())
	assert.EqualValues(t, 1, got.GetSsts()[1].GetSortedRunId())
	assert.Equal(t, []int64{1}, observer.versions)
	assert.Len(t, bodyKeys(t, s), 1)

	// Fresh manager reloads the persisted Version=1 manifest identically.
	read, found, err := get(ctx, New(p, s, testRoot), 1, vch)
	require.NoError(t, err)
	require.True(t, found)
	assert.True(t, proto.Equal(got, read))

	// A flush at <= T_cut with a live SN term is rejected as regressed (LastFlushTerm=0 != 5).
	p.AssignPChannel(pch, 5)
	_, err = m.CommitFlush(ctx, flush(5, 100, 19))
	require.ErrorIs(t, err, ErrCheckpointRegressed)

	// Subsequent CommitFlush with term=5 and tt > T_cut succeeds as Version=2 with L0 prepended before Run 1.
	flushed, err := m.CommitFlush(ctx, flush(5, 110, 20))
	require.NoError(t, err)
	assert.EqualValues(t, 2, flushed.GetVersion())
	assert.EqualValues(t, 5, flushed.GetLastFlushTerm())
	assert.EqualValues(t, 110, flushed.GetCheckpointTimeTick())
	assert.Equal(t, []int64{20, 10, 11}, sstIDs(flushed))
	assert.EqualValues(t, 0, flushed.GetSsts()[0].GetSortedRunId())
	assert.EqualValues(t, 1, flushed.GetSsts()[1].GetSortedRunId())
	assert.EqualValues(t, 1, flushed.GetSsts()[2].GetSortedRunId())
	assert.Equal(t, []int64{1, 2}, observer.versions)

	// Compaction replacing the L0 + Run 1 into a new allocator run succeeds cleanly.
	compacted, err := m.CommitCompaction(ctx, 1, testIndexID, vch, Compaction{
		Inputs: []int64{20, 10, 11},
		Outputs: []*pkindexpb.SSTRef{
			{Id: 30, SortedRunId: 500, MinKey: []byte("a"), MaxKey: []byte("z"), Size: 280},
		},
	})
	require.NoError(t, err)
	assert.EqualValues(t, 3, compacted.GetVersion())
	assert.Equal(t, []int64{30}, sstIDs(compacted))
}

func TestInstallBase_EmptyShard(t *testing.T) {
	ctx := context.Background()
	m, p, s := newTestManager()
	observer := &recordingObserver{}
	m.SetObserver(observer)

	got, err := m.InstallBase(ctx, BaseManifestInstall{
		CollectionID:       1,
		IndexID:            testIndexID,
		VChannel:           vch,
		CheckpointTimeTick: 200,
		SSTs:               nil,
	})
	require.NoError(t, err)
	assert.EqualValues(t, 1, got.GetVersion())
	assert.EqualValues(t, 0, got.GetLastFlushTerm())
	assert.EqualValues(t, 200, got.GetCheckpointTimeTick())
	assert.Empty(t, got.GetSsts())
	assert.Equal(t, []int64{1}, observer.versions)

	// Retry with non-nil empty slice is also idempotent.
	p.LastSave = nil
	again, err := m.InstallBase(ctx, BaseManifestInstall{
		CollectionID:       1,
		IndexID:            testIndexID,
		VChannel:           vch,
		CheckpointTimeTick: 200,
		SSTs:               []*pkindexpb.SSTRef{},
	})
	require.NoError(t, err)
	assert.True(t, proto.Equal(got, again))
	assert.Nil(t, p.LastSave)
	assert.Len(t, bodyKeys(t, s), 1)

	// Subsequent flush advances to Version=2.
	p.AssignPChannel(pch, 2)
	flushed, err := m.CommitFlush(ctx, flush(2, 210, 50))
	require.NoError(t, err)
	assert.EqualValues(t, 2, flushed.GetVersion())
	assert.Equal(t, []int64{50}, sstIDs(flushed))
}

func TestInstallBase_IdempotentRetry(t *testing.T) {
	ctx := context.Background()
	baseSSTs := []*pkindexpb.SSTRef{
		{Id: 10, SortedRunId: 1, MinKey: []byte("a"), MaxKey: []byte("m"), Size: 64},
		{Id: 11, SortedRunId: 1, MinKey: []byte("n"), MaxKey: []byte("z"), Size: 64},
	}
	req := BaseManifestInstall{
		CollectionID:       1,
		IndexID:            testIndexID,
		VChannel:           vch,
		CheckpointTimeTick: 100,
		SSTs:               baseSSTs,
	}

	t.Run("exact retry at Version 1 writes nothing and re-notifies observer", func(t *testing.T) {
		m, p, s := newTestManager()
		observer := &recordingObserver{}
		m.SetObserver(observer)

		first, err := m.InstallBase(ctx, req)
		require.NoError(t, err)
		assert.Len(t, bodyKeys(t, s), 1)

		p.LastSave = nil
		again, err := m.InstallBase(ctx, req)
		require.NoError(t, err)
		assert.True(t, proto.Equal(first, again))
		assert.Nil(t, p.LastSave, "idempotent retry must not write pointer")
		assert.Len(t, bodyKeys(t, s), 1, "idempotent retry must not write a new manifest body")
		assert.Equal(t, []int64{1, 1}, observer.versions, "idempotent retry must re-notify observer")
	})

	t.Run("uncertain pointer write that applied recovers idempotently on retry", func(t *testing.T) {
		m, p, s := newTestManager()
		observer := &recordingObserver{}
		m.SetObserver(observer)

		p.WriteErr, p.WriteApplies = errors.New("timeout"), true
		_, err := m.InstallBase(ctx, req)
		require.True(t, errors.Is(err, pkindex.ErrUnavailable), "unexpected error: %v", err)
		assert.Empty(t, observer.versions)

		p.LastSave = nil
		recovered, err := m.InstallBase(ctx, req)
		require.NoError(t, err)
		assert.EqualValues(t, 1, recovered.GetVersion())
		assert.Equal(t, []int64{10, 11}, sstIDs(recovered))
		assert.Nil(t, p.LastSave)
		assert.Len(t, bodyKeys(t, s), 1)
		assert.Equal(t, []int64{1}, observer.versions)
	})

	t.Run("retry after CommitFlush advanced to Version 2 returns Version 2", func(t *testing.T) {
		m, p, s := assigned(t, 3)
		observer := &recordingObserver{}
		m.SetObserver(observer)

		_, err := m.InstallBase(ctx, req)
		require.NoError(t, err)
		v2, err := m.CommitFlush(ctx, flush(3, 120, 20))
		require.NoError(t, err)
		require.EqualValues(t, 2, v2.GetVersion())
		bodiesBefore := len(bodyKeys(t, s))

		p.LastSave = nil
		got, err := m.InstallBase(ctx, req)
		require.NoError(t, err)
		assert.True(t, proto.Equal(v2, got))
		assert.Nil(t, p.LastSave)
		assert.Len(t, bodyKeys(t, s), bodiesBefore)
		assert.Equal(t, []int64{1, 2, 2}, observer.versions)
	})

	t.Run("retry after CommitCompaction advanced to Version 2 at same checkpoint returns Version 2", func(t *testing.T) {
		m, p, s := newTestManager()
		_, err := m.InstallBase(ctx, req)
		require.NoError(t, err)
		v2, err := m.CommitCompaction(ctx, 1, testIndexID, vch, Compaction{
			Inputs: []int64{10, 11},
			Outputs: []*pkindexpb.SSTRef{
				{Id: 30, SortedRunId: 500, MinKey: []byte("a"), MaxKey: []byte("z")},
			},
		})
		require.NoError(t, err)
		require.EqualValues(t, 2, v2.GetVersion())
		require.EqualValues(t, 100, v2.GetCheckpointTimeTick())
		bodiesBefore := len(bodyKeys(t, s))

		p.LastSave = nil
		got, err := m.InstallBase(ctx, req)
		require.NoError(t, err)
		assert.True(t, proto.Equal(v2, got))
		assert.Nil(t, p.LastSave)
		assert.Len(t, bodyKeys(t, s), bodiesBefore)
	})
}

func TestInstallBase_ConflictRejectsStaleEdit(t *testing.T) {
	ctx := context.Background()
	key := PointerKey(1, testIndexID, vch)

	assertCacheForgotten := func(t *testing.T, m *Manager) {
		t.Helper()
		m.mu.Lock()
		_, hasManifest := m.manifests[key]
		_, hasPointer := m.pointers[key]
		m.mu.Unlock()
		assert.False(t, hasManifest, "ErrStaleEdit must evict cached manifest")
		assert.False(t, hasPointer, "ErrStaleEdit must evict cached pointer")
	}

	t.Run("existing Version 1 with different SST IDs rejects and forgets cache", func(t *testing.T) {
		m, _, s := newTestManager()
		_, err := m.InstallBase(ctx, BaseManifestInstall{
			CollectionID: 1, IndexID: testIndexID, VChannel: vch, CheckpointTimeTick: 100,
			SSTs: []*pkindexpb.SSTRef{{Id: 10, SortedRunId: 1, MinKey: []byte("a"), MaxKey: []byte("z")}},
		})
		require.NoError(t, err)

		_, err = m.InstallBase(ctx, BaseManifestInstall{
			CollectionID: 1, IndexID: testIndexID, VChannel: vch, CheckpointTimeTick: 100,
			SSTs: []*pkindexpb.SSTRef{{Id: 99, SortedRunId: 1, MinKey: []byte("a"), MaxKey: []byte("z")}},
		})
		require.ErrorIs(t, err, ErrStaleEdit)
		assertCacheForgotten(t, m)
		assert.Len(t, bodyKeys(t, s), 1)
	})

	t.Run("existing Version 1 with different key range or checkpoint rejects and forgets cache", func(t *testing.T) {
		m, _, _ := newTestManager()
		_, err := m.InstallBase(ctx, BaseManifestInstall{
			CollectionID: 1, IndexID: testIndexID, VChannel: vch, CheckpointTimeTick: 100,
			SSTs: []*pkindexpb.SSTRef{{Id: 10, SortedRunId: 1, MinKey: []byte("a"), MaxKey: []byte("f")}},
		})
		require.NoError(t, err)

		_, err = m.InstallBase(ctx, BaseManifestInstall{
			CollectionID: 1, IndexID: testIndexID, VChannel: vch, CheckpointTimeTick: 100,
			SSTs: []*pkindexpb.SSTRef{{Id: 10, SortedRunId: 1, MinKey: []byte("a"), MaxKey: []byte("g")}},
		})
		require.ErrorIs(t, err, ErrStaleEdit)
		assertCacheForgotten(t, m)

		_, err = m.InstallBase(ctx, BaseManifestInstall{
			CollectionID: 1, IndexID: testIndexID, VChannel: vch, CheckpointTimeTick: 101,
			SSTs: []*pkindexpb.SSTRef{{Id: 10, SortedRunId: 1, MinKey: []byte("a"), MaxKey: []byte("f")}},
		})
		require.ErrorIs(t, err, ErrStaleEdit)
		assertCacheForgotten(t, m)
	})

	t.Run("existing Version 1 from CommitFlush (LastFlushTerm > 0) rejects and forgets cache", func(t *testing.T) {
		m, _, _ := assigned(t, 2)
		_, err := m.CommitFlush(ctx, flush(2, 100))
		require.NoError(t, err)

		_, err = m.InstallBase(ctx, BaseManifestInstall{
			CollectionID: 1, IndexID: testIndexID, VChannel: vch, CheckpointTimeTick: 100,
			SSTs: nil,
		})
		require.ErrorIs(t, err, ErrStaleEdit)
		assertCacheForgotten(t, m)
	})

	t.Run("existing Version > 1 with CheckpointTimeTick < req.CheckpointTimeTick rejects", func(t *testing.T) {
		m, _, _ := assigned(t, 2)
		_, err := m.CommitFlush(ctx, flush(2, 50, 1))
		require.NoError(t, err)
		_, err = m.CommitFlush(ctx, flush(2, 80, 2))
		require.NoError(t, err)

		_, err = m.InstallBase(ctx, BaseManifestInstall{
			CollectionID: 1, IndexID: testIndexID, VChannel: vch, CheckpointTimeTick: 100,
			SSTs: []*pkindexpb.SSTRef{{Id: 10, SortedRunId: 1, MinKey: []byte("a"), MaxKey: []byte("z")}},
		})
		require.ErrorIs(t, err, ErrStaleEdit)
		assertCacheForgotten(t, m)
	})

	t.Run("invalid arguments return ErrServiceInternal without touching stores", func(t *testing.T) {
		m, p, s := newTestManager()
		for _, tc := range []struct {
			name string
			req  BaseManifestInstall
		}{
			{name: "zero collection", req: BaseManifestInstall{CollectionID: 0, IndexID: testIndexID, VChannel: vch, CheckpointTimeTick: 10}},
			{name: "zero index", req: BaseManifestInstall{CollectionID: 1, IndexID: 0, VChannel: vch, CheckpointTimeTick: 10}},
			{name: "empty vchannel", req: BaseManifestInstall{CollectionID: 1, IndexID: testIndexID, VChannel: "", CheckpointTimeTick: 10}},
			{name: "zero checkpoint", req: BaseManifestInstall{CollectionID: 1, IndexID: testIndexID, VChannel: vch, CheckpointTimeTick: 0}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				_, err := m.InstallBase(ctx, tc.req)
				require.ErrorIs(t, err, merr.ErrServiceInternal)
				assert.Nil(t, p.LastSave)
				assert.Empty(t, bodyKeys(t, s))
			})
		}
	})

	t.Run("invalid SSTs return ErrStaleEdit, ErrDuplicateSST, or ErrSSTReclaimed", func(t *testing.T) {
		m, p, s := newTestManager()
		for _, tc := range []struct {
			name    string
			ssts    []*pkindexpb.SSTRef
			wantErr error
		}{
			{
				name:    "nil entry",
				ssts:    []*pkindexpb.SSTRef{nil},
				wantErr: ErrStaleEdit,
			},
			{
				name:    "sorted run id 0",
				ssts:    []*pkindexpb.SSTRef{{Id: 10, SortedRunId: 0, MinKey: []byte("a"), MaxKey: []byte("z")}},
				wantErr: ErrStaleEdit,
			},
			{
				name:    "sorted run id 2",
				ssts:    []*pkindexpb.SSTRef{{Id: 10, SortedRunId: 2, MinKey: []byte("a"), MaxKey: []byte("z")}},
				wantErr: ErrStaleEdit,
			},
			{
				name:    "min key above max key",
				ssts:    []*pkindexpb.SSTRef{{Id: 10, SortedRunId: 1, MinKey: []byte("z"), MaxKey: []byte("a")}},
				wantErr: ErrStaleEdit,
			},
			{
				name: "adjacent equal boundary keys",
				ssts: []*pkindexpb.SSTRef{
					{Id: 10, SortedRunId: 1, MinKey: []byte("a"), MaxKey: []byte("m")},
					{Id: 11, SortedRunId: 1, MinKey: []byte("m"), MaxKey: []byte("z")},
				},
				wantErr: ErrStaleEdit,
			},
			{
				name: "overlapping key ranges",
				ssts: []*pkindexpb.SSTRef{
					{Id: 10, SortedRunId: 1, MinKey: []byte("a"), MaxKey: []byte("p")},
					{Id: 11, SortedRunId: 1, MinKey: []byte("m"), MaxKey: []byte("z")},
				},
				wantErr: ErrStaleEdit,
			},
			{
				name: "out of order key ranges",
				ssts: []*pkindexpb.SSTRef{
					{Id: 10, SortedRunId: 1, MinKey: []byte("n"), MaxKey: []byte("z")},
					{Id: 11, SortedRunId: 1, MinKey: []byte("a"), MaxKey: []byte("m")},
				},
				wantErr: ErrStaleEdit,
			},
			{
				name: "duplicate SST IDs",
				ssts: []*pkindexpb.SSTRef{
					{Id: 10, SortedRunId: 1, MinKey: []byte("a"), MaxKey: []byte("m")},
					{Id: 10, SortedRunId: 1, MinKey: []byte("n"), MaxKey: []byte("z")},
				},
				wantErr: ErrDuplicateSST,
			},
			{
				name:    "non-positive SST ID",
				ssts:    []*pkindexpb.SSTRef{{Id: 0, SortedRunId: 1, MinKey: []byte("a"), MaxKey: []byte("z")}},
				wantErr: ErrSSTReclaimed,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				_, err := m.InstallBase(ctx, BaseManifestInstall{
					CollectionID: 1, IndexID: testIndexID, VChannel: vch, CheckpointTimeTick: 100,
					SSTs: tc.ssts,
				})
				require.ErrorIs(t, err, tc.wantErr)
				assert.Nil(t, p.LastSave)
				assert.Empty(t, bodyKeys(t, s))
			})
		}
	})
}

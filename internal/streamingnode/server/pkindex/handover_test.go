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

package pkindex

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	pkroot "github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/pkindex/codec"
	"github.com/milvus-io/milvus/internal/pkindex/engine"
	"github.com/milvus-io/milvus/internal/pkindex/sst"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func refIDs(refs []sst.Info) []int64 {
	ids := make([]int64, 0, len(refs))
	for _, r := range refs {
		ids = append(ids, int64(r.ID))
	}
	return ids
}

// storeIDs returns the SST IDs of the objects of store under basePath.
func storeIDs(t *testing.T, store *countingStore, basePath string) []int64 {
	var ids []int64
	for _, k := range store.Keys() {
		id, ok := pkroot.ParseSSTKey(basePath, k)
		require.True(t, ok, k)
		ids = append(ids, id)
	}
	return ids
}

func TestLinkSSTReusesExistingLink(t *testing.T) {
	src := filepath.Join(t.TempDir(), "staged.sst")
	require.NoError(t, os.WriteFile(src, []byte("x"), 0o600))
	dir := filepath.Join(t.TempDir(), "sst")
	s := engine.StagedTable{Info: sst.Info{ID: 42}, Path: src}

	p1, err := linkSST(dir, s)
	require.NoError(t, err)
	assert.Equal(t, filepath.Join(dir, "42.sst"), p1)
	p2, err := linkSST(dir, s)
	require.NoError(t, err)
	assert.Equal(t, p1, p2)

	_, err = linkSST(dir, engine.StagedTable{Info: sst.Info{ID: 43}, Path: filepath.Join(t.TempDir(), "missing")})
	assert.True(t, errors.Is(err, pkroot.ErrIO))
}

func TestHandoverNormal(t *testing.T) {
	ctx := context.Background()
	idx := newTestIndex(t)
	idx.insert(t, 10, 1, 2, 3)
	idx.observed.Store(50)

	p, err := idx.prepare(ctx)
	require.NoError(t, err)
	require.NotNil(t, p)
	require.NotNil(t, p.request)
	assert.Equal(t, uint64(50), p.covered)
	assert.Empty(t, idx.committer.requestList())
	assert.Zero(t, idx.LastCommittedTimeTick())
	assert.Equal(t, 0, idx.store.Len(), "prepare does not upload")
	assert.True(t, p.uploadedAt.IsZero())

	require.NoError(t, idx.uploadAndCommit(ctx, p))

	reqs := idx.committer.requestList()
	require.Len(t, reqs, 1)
	req := reqs[0]
	assert.Equal(t, uint64(50), req.CheckpointTimeTick)
	assert.Equal(t, testCollectionID, req.CollectionID)
	assert.Equal(t, testVChannel, req.VChannel)
	assert.Equal(t, testTerm, req.PChannelTerm)
	require.NotEmpty(t, req.AddSSTs)

	for _, ref := range req.AddSSTs {
		assert.Greater(t, ref.Size, int64(0))
		assert.Equal(t, int64(3), ref.NumEntries)
		assert.NotZero(t, ref.TableFormat)
		assert.Equal(t, codec.EncodeInt64PK(1), ref.MinKey)
		assert.Equal(t, codec.EncodeInt64PK(3), ref.MaxKey)
		path := sstPath(idx.sstStore.dir, ref.ID)
		assert.FileExists(t, path)
		assert.Equal(t, path, p.local[ref.ID])
	}
	addIDs := refIDs(req.AddSSTs)
	assert.ElementsMatch(t, addIDs, storeIDs(t, idx.store, idx.sstStore.sstBasePath))

	assert.Equal(t, int64(1), idx.sstStore.version(), "the first flush creates version 1")
	for _, pk := range []int64{1, 2, 3} {
		assert.EqualValues(t, 10, idx.partitionOf(t, pk))
	}
	stats := idx.eng.Stats()
	assert.Equal(t, 0, stats.FrozenGenerations)
	assert.Equal(t, len(addIDs), stats.CommittedTables)
	assert.Equal(t, uint64(50), idx.LastCommittedTimeTick())
}

// TestFirstHandoverCreatesTheManifest checks that a ready Index uploads under
// the SST base path that it computes, and creates the manifest with its first
// handover.
func TestFirstHandoverCreatesTheManifest(t *testing.T) {
	idx := newTestIndex(t)
	assert.Equal(t, "root/pk_index/100/200/v0/sst", idx.sstStore.sstBasePath)

	idx.insert(t, 10, 1)
	idx.observed.Store(10)
	require.True(t, idx.handover(t))
	reqs := idx.committer.requestList()
	require.Len(t, reqs, 1)
	m := idx.committer.manifest(testVChannel)
	assert.EqualValues(t, 1, m.Version)
	assert.Equal(t, idx.sstStore.sstBasePath, m.SSTBasePath)
	keys := idx.store.Keys()
	for _, ref := range m.SSTs {
		assert.Contains(t, keys, pkroot.SSTKey(idx.sstStore.sstBasePath, int64(ref.ID)))
	}
}

func TestTwoHandoversInOneProcess(t *testing.T) {
	idx := newTestIndex(t)

	idx.insert(t, 10, 1, 2, 3)
	idx.observed.Store(10)
	require.True(t, idx.handover(t))
	first := idx.committer.manifest(testVChannel)
	require.EqualValues(t, 1, first.Version, "the first flush creates the manifest")
	require.EqualValues(t, 10, first.CheckpointTimeTick)
	require.NotEmpty(t, first.SSTs)
	assert.EqualValues(t, 10, idx.LastCommittedTimeTick())
	assert.Empty(t, idx.eng.FrozenGenerations())

	idx.insert(t, 20, 4, 5)
	idx.observed.Store(20)
	require.True(t, idx.handover(t))
	second := idx.committer.manifest(testVChannel)
	require.EqualValues(t, 2, second.Version)
	// The second install holds the tables of the first, which come from installedPaths.
	assert.Subset(t, sstIDs(second), sstIDs(first))
	assert.Equal(t, len(second.SSTs), idx.eng.Stats().CommittedTables)
	assert.EqualValues(t, 20, idx.LastCommittedTimeTick())
	assert.EqualValues(t, 10, idx.partitionOf(t, 1))
	assert.EqualValues(t, 20, idx.partitionOf(t, 4))
	assert.Zero(t, idx.store.downloads.Load())
	assert.False(t, idx.dirty())
}

func TestHandoverNothingToPublish(t *testing.T) {
	ctx := context.Background()
	idx := newTestIndex(t)
	idx.lastCommitted.Store(10)
	idx.observed.Store(20)

	p, err := idx.prepare(ctx)
	require.NoError(t, err)
	require.NotNil(t, p)
	assert.Nil(t, p.request)
	assert.Equal(t, uint64(20), p.covered)
	assert.Len(t, p.gens, 1)

	idx.pending.Store(p)
	committed, err := idx.Index.handover(ctx)
	require.NoError(t, err)
	require.True(t, committed)

	assert.Empty(t, idx.committer.requestList())
	assert.Equal(t, 0, idx.store.Len())
	assert.Zero(t, idx.sstStore.version())
	assert.Equal(t, uint64(20), idx.LastCommittedTimeTick())
	assert.Equal(t, 0, idx.eng.Stats().FrozenGenerations)
}

func TestHandoverCommitFailsBeforeApplyThenRetry(t *testing.T) {
	ctx := context.Background()
	idx := newTestIndex(t)
	idx.insert(t, 10, 1, 2, 3)
	idx.observed.Store(50)

	p, err := idx.prepare(ctx)
	require.NoError(t, err)
	require.NotNil(t, p)

	idx.committer.set(func(c *fakeCommitter) { c.commitErrs = []error{pkroot.MarkIO(errors.New("disk gone"), "commit")} })
	err = idx.uploadAndCommit(ctx, p)
	require.Error(t, err)
	assert.True(t, errors.Is(err, pkroot.ErrIO))
	objects := idx.store.Len()
	assert.Equal(t, len(p.request.AddSSTs), objects)
	assert.Empty(t, idx.committer.appliedList())
	assert.Equal(t, 1, idx.eng.Stats().FrozenGenerations)
	assert.Zero(t, idx.sstStore.version())
	assert.Zero(t, idx.LastCommittedTimeTick())

	require.NoError(t, idx.uploadAndCommit(ctx, p))

	assert.Equal(t, objects, idx.store.Len())
	reqs := idx.committer.requestList()
	require.Len(t, reqs, 2)
	assert.Equal(t, reqs[0], reqs[1])
	assert.Equal(t, []bool{true}, idx.committer.appliedList())
	assert.Equal(t, uint64(50), idx.committer.manifest(testVChannel).CheckpointTimeTick)
	assert.Equal(t, 0, idx.eng.Stats().FrozenGenerations)
	assert.Equal(t, uint64(50), idx.LastCommittedTimeTick())
	for _, pk := range []int64{1, 2, 3} {
		assert.EqualValues(t, 10, idx.partitionOf(t, pk))
	}
}

func TestLostResponseRetriesTheSameRequest(t *testing.T) {
	ctx := context.Background()
	idx := newTestIndex(t)

	idx.insert(t, 10, 1, 2)
	idx.observed.Store(10)
	idx.committer.set(func(c *fakeCommitter) { c.loseNext = true })
	committed, err := idx.Handover(ctx)
	require.Error(t, err)
	assert.False(t, committed)
	assert.False(t, IsFatal(err))
	require.NotNil(t, idx.pending.Load())
	assert.Len(t, idx.eng.FrozenGenerations(), 1)

	// New writes and a new tick do not change the retried request.
	idx.insert(t, 20, 3)
	idx.observed.Store(20)
	require.True(t, idx.handover(t))
	reqs := idx.committer.requestList()
	require.Len(t, reqs, 2)
	assert.Equal(t, reqs[0], reqs[1])
	// The second request took the applied retry branch of the manifest service.
	assert.Equal(t, []bool{true, false}, idx.committer.appliedList())
	assert.EqualValues(t, 1, idx.committer.manifest(testVChannel).Version)
	assert.Nil(t, idx.pending.Load())
	assert.EqualValues(t, 10, idx.LastCommittedTimeTick())
	assert.Empty(t, idx.eng.FrozenGenerations())
	assert.True(t, idx.dirty(), "the write after the rotate is not committed")

	require.True(t, idx.handover(t))
	reqs = idx.committer.requestList()
	require.Len(t, reqs, 3)
	assert.EqualValues(t, 20, reqs[2].CheckpointTimeTick)
	assert.EqualValues(t, 20, idx.LastCommittedTimeTick())
}

// TestHandoverRejectsAManifestThatWentBack checks the safety check after the
// flush: a returned manifest below the installed version, or with a checkpoint
// below the covered time tick, does not have the request in effect. A
// manifest with another SST base path does not list the uploaded tables. It is
// rejected, nothing is installed, and the generations stay frozen.
func TestHandoverRejectsAManifestThatWentBack(t *testing.T) {
	cases := map[string]struct {
		installed int64
		rewrite   func(m ManifestView) ManifestView
	}{
		"zero version on first flush": {
			installed: 0,
			rewrite: func(m ManifestView) ManifestView {
				m.Version = 0
				return m
			},
		},
		"version below the installed one": {installed: 100},
		"checkpoint below the covered time tick": {rewrite: func(m ManifestView) ManifestView {
			m.CheckpointTimeTick = 49
			return m
		}},
		"another SST base path": {rewrite: func(m ManifestView) ManifestView {
			m.SSTBasePath = "other/sst"
			return m
		}},
		"unversioned codec version 0": {rewrite: func(m ManifestView) ManifestView {
			m.CodecVersion = 0
			return m
		}},
		"unsupported future codec version": {rewrite: func(m ManifestView) ManifestView {
			m.CodecVersion = codec.CurrentVersion + 1
			return m
		}},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			idx := newTestIndex(t)
			idx.committer.set(func(c *fakeCommitter) { c.rewrite = tc.rewrite })
			idx.insert(t, 10, 1)
			idx.observed.Store(50)
			idx.sstStore.installedVersion = tc.installed

			p, err := idx.prepare(ctx)
			require.NoError(t, err)
			require.NotNil(t, p)
			err = idx.uploadAndCommit(ctx, p)
			require.Error(t, err)
			assert.True(t, errors.Is(err, ErrRejected))
			assert.Equal(t, 0, idx.eng.Stats().CommittedTables, "nothing is installed")
			assert.Zero(t, idx.LastCommittedTimeTick())
			assert.Equal(t, tc.installed, idx.sstStore.version())
			assert.Equal(t, 1, idx.eng.Stats().FrozenGenerations)
		})
	}
}

// TestHandoverAcceptsTheSameVersion checks that a returned manifest at the
// installed version passes the safety check when its checkpoint covers the
// handover.
func TestHandoverAcceptsTheSameVersion(t *testing.T) {
	ctx := context.Background()
	idx := newTestIndex(t)
	idx.insert(t, 10, 1)
	idx.observed.Store(50)
	idx.sstStore.installedVersion = 1

	p, err := idx.prepare(ctx)
	require.NoError(t, err)
	require.NotNil(t, p)
	require.NoError(t, idx.uploadAndCommit(ctx, p))

	assert.Equal(t, int64(1), idx.sstStore.version())
	assert.Equal(t, 0, idx.eng.Stats().FrozenGenerations, "the generations of the handover retire")
	assert.Equal(t, uint64(50), idx.LastCommittedTimeTick())
}

func TestHandoverLastObservedDidNotMove(t *testing.T) {
	idx := newTestIndex(t)
	idx.insert(t, 10, 1, 2)
	idx.observed.Store(30)
	idx.lastCommitted.Store(30)

	p, err := idx.prepare(context.Background())
	require.NoError(t, err)
	assert.Nil(t, p)

	assert.Equal(t, 0, idx.store.Len())
	assert.Equal(t, uint64(30), idx.LastCommittedTimeTick())
	stats := idx.eng.Stats()
	assert.Equal(t, 0, stats.FrozenGenerations)
	assert.Greater(t, stats.ActiveBytes, uint64(0))
}

func TestUploadFailuresKeepThePending(t *testing.T) {
	ctx := context.Background()
	idx := newTestIndex(t)
	idx.insert(t, 10, 1, 2)
	idx.observed.Store(10)
	idx.store.FailUploads(3)

	_, err := idx.Handover(ctx)
	assert.True(t, errors.Is(err, pkroot.ErrIO))
	p := idx.pending.Load()
	require.NotNil(t, p, "the pending is recorded before the upload")
	gens := idx.eng.FrozenGenerations()
	require.Len(t, gens, 1)
	for i := 0; i < 2; i++ {
		idx.insert(t, 20, int64(3+i))
		idx.observed.Store(uint64(20 + i))
		_, err = idx.Handover(ctx)
		assert.True(t, errors.Is(err, pkroot.ErrIO))
		assert.Same(t, p, idx.pending.Load())
		assert.Equal(t, gens, idx.eng.FrozenGenerations(), "a failed upload does not rotate again")
	}
	assert.Empty(t, idx.committer.requestList())

	require.True(t, idx.handover(t))
	assert.Nil(t, idx.pending.Load())
	reqs := idx.committer.requestList()
	require.Len(t, reqs, 1)
	assert.EqualValues(t, 10, reqs[0].CheckpointTimeTick)
	assert.EqualValues(t, 10, idx.LastCommittedTimeTick())
	assert.Empty(t, idx.eng.FrozenGenerations(), "exactly one rotate happened")
	assert.Equal(t, len(reqs[0].AddSSTs), idx.store.Len())
	assert.EqualValues(t, 10, idx.partitionOf(t, 1))
}

func TestCommitReuploadFailureKeepsThePending(t *testing.T) {
	ctx := context.Background()
	idx := newTestIndex(t)
	idx.insert(t, 10, 1)
	idx.observed.Store(50)

	p, err := idx.prepare(ctx)
	require.NoError(t, err)
	old := time.Now().Add(-2 * time.Hour)
	p.uploadedAt = old
	idx.store.FailUploads(1)
	_, err = idx.upload(ctx, p)
	assert.True(t, errors.Is(err, pkroot.ErrIO))
	assert.Empty(t, idx.committer.requestList(), "no commit after a failed re-upload")
	assert.Equal(t, old, p.uploadedAt)
	assert.Equal(t, 1, idx.eng.Stats().FrozenGenerations)

	require.NoError(t, idx.uploadAndCommit(ctx, p))
	assert.Equal(t, uint64(50), idx.LastCommittedTimeTick())
}

func TestRetryReuploadsOldTables(t *testing.T) {
	ctx := context.Background()
	idx := newTestIndex(t)
	idx.insert(t, 10, 1, 2)
	idx.observed.Store(10)
	idx.committer.set(func(c *fakeCommitter) {
		c.commitErrs = []error{merr.WrapErrServiceUnavailable("down"), merr.WrapErrServiceUnavailable("down")}
	})
	_, err := idx.Handover(ctx)
	require.Error(t, err)
	p := idx.pending.Load()
	require.NotNil(t, p)
	uploads := idx.store.uploads.Load()
	objects := idx.store.Len()
	keys := idx.store.Keys()
	require.EqualValues(t, len(p.request.AddSSTs), uploads)

	// A recent upload is not repeated.
	_, err = idx.Handover(ctx)
	require.Error(t, err)
	require.Same(t, p, idx.pending.Load())
	assert.Equal(t, uploads, idx.store.uploads.Load())

	idx.params.Store(&Params{ReuploadAfter: 0})
	require.True(t, idx.handover(t))
	assert.Nil(t, idx.pending.Load())
	assert.EqualValues(t, uploads+int64(len(p.request.AddSSTs)), idx.store.uploads.Load())
	assert.Equal(t, objects, idx.store.Len())
	assert.Equal(t, keys, idx.store.Keys(), "the upload repeats under the same keys")
	reqs := idx.committer.requestList()
	require.Len(t, reqs, 3)
	assert.Equal(t, reqs[0], reqs[2])
	assert.EqualValues(t, 10, idx.LastCommittedTimeTick())
}

// TestHandoverRetiresSeveralEmptyGenerationsInOneCall checks that a handover
// with nothing to publish drops every frozen generation in one engine call:
// the engine retires only the oldest frozen generations as a whole.
func TestHandoverRetiresSeveralEmptyGenerationsInOneCall(t *testing.T) {
	ctx := context.Background()
	idx := newTestIndex(t)
	// A generation left frozen by an earlier failed handover.
	_, err := idx.eng.RotateGeneration(ctx)
	require.NoError(t, err)
	idx.lastCommitted.Store(10)
	idx.observed.Store(20)

	p, err := idx.prepare(ctx)
	require.NoError(t, err)
	require.NotNil(t, p)
	require.Nil(t, p.request)
	require.Len(t, p.gens, 2)

	idx.pending.Store(p)
	committed, err := idx.Index.handover(ctx)
	require.NoError(t, err)
	require.True(t, committed)
	assert.Equal(t, 0, idx.eng.Stats().FrozenGenerations)
	assert.Equal(t, uint64(20), idx.LastCommittedTimeTick())
}

// TestRetireCoveredDropsSeveralGenerationsInOneCall checks that the
// generations an older manifest covers are dropped in one engine call.
func TestRetireCoveredDropsSeveralGenerationsInOneCall(t *testing.T) {
	ctx := context.Background()
	idx := newTestIndex(t)
	idx.insert(t, 10, 1)
	_, err := idx.eng.RotateGeneration(ctx)
	require.NoError(t, err)
	idx.insert(t, 10, 2)
	_, err = idx.eng.RotateGeneration(ctx)
	require.NoError(t, err)
	gens := idx.eng.FrozenGenerations()
	require.Len(t, gens, 2)

	idx.sstStore.installedVersion = 5
	require.NoError(t, idx.sstStore.installIfNewer(ctx, idx.eng, ManifestView{Version: 3}, nil, installGuard{}, gens...))
	assert.Equal(t, 0, idx.eng.Stats().FrozenGenerations, "an older manifest retires the generations it covers")
}

// uploadAndCommit runs the upload and the commit of a prepared handover, the
// two steps that handover runs after prepare.
func (idx *testIndex) uploadAndCommit(ctx context.Context, p *pendingHandover) error {
	next, err := idx.upload(ctx, p)
	if err != nil {
		return err
	}
	return idx.commit(ctx, next)
}

// reclaimAt makes the fake manifest service reject a flush that adds a table
// at or below id, as after garbage collection raised the reclaimed SST ID.
func (ti *testIndex) reclaimAt(id sst.ID) {
	ti.committer.set(func(c *fakeCommitter) {
		cur := c.manifests[testVChannel]
		if cur == nil {
			cur = &fakeManifest{
				View: ManifestView{
					SSTBasePath:  ti.sstStore.sstBasePath,
					CodecVersion: codec.CurrentVersion,
				},
			}
			c.manifests[testVChannel] = cur
		}
		cur.MaxReclaimedSSTID = id
	})
}

// TestReclaimedTablesAreRenamed checks that a flush rejected with
// ErrSSTReclaimed is sent again at once, with the same tables and checkpoint
// under new IDs above every ID allocated before.
func TestReclaimedTablesAreRenamed(t *testing.T) {
	idx := newTestIndex(t)
	idx.insert(t, 10, 1, 2, 3)
	idx.observed.Store(50)
	idx.reclaimAt(5000)
	idx.syncFloor.Store(1_000_000)

	require.True(t, idx.handover(t))

	reqs := idx.committer.requestList()
	require.Len(t, reqs, 2)
	first, second := reqs[0], reqs[1]
	assert.Equal(t, first.CheckpointTimeTick, second.CheckpointTimeTick)
	require.Len(t, second.AddSSTs, len(first.AddSSTs))
	for i, ref := range second.AddSSTs {
		old := first.AddSSTs[i]
		assert.LessOrEqual(t, int64(old.ID), int64(5000))
		assert.Greater(t, int64(ref.ID), int64(1_000_000))
		old.ID = ref.ID
		assert.Equal(t, old, ref, "only the ID changes")
		assert.NoFileExists(t, sstPath(idx.sstStore.dir, first.AddSSTs[i].ID))
		assert.FileExists(t, sstPath(idx.sstStore.dir, ref.ID))
	}
	assert.EqualValues(t, 1, idx.syncs.Load())
	assert.EqualValues(t, 2*len(first.AddSSTs), idx.store.uploads.Load(), "the SSTs are uploaded again under the new keys")
	assert.Subset(t, storeIDs(t, idx.store, idx.sstStore.sstBasePath), refIDs(second.AddSSTs))

	assert.Nil(t, idx.pending.Load())
	assert.EqualValues(t, 50, idx.LastCommittedTimeTick())
	assert.Equal(t, int64(1), idx.sstStore.version())
	assert.Equal(t, 0, idx.eng.Stats().FrozenGenerations)
	for _, pk := range []int64{1, 2, 3} {
		assert.EqualValues(t, 10, idx.partitionOf(t, pk))
	}
}

// TestReclaimedTwiceBacksOff checks that a second ErrSSTReclaimed in one step
// fails the step with a non-fatal error, and that the pending request keeps
// the newest IDs for the next step.
func TestReclaimedTwiceBacksOff(t *testing.T) {
	ctx := context.Background()
	idx := newTestIndex(t)
	idx.insert(t, 10, 1, 2)
	idx.observed.Store(50)
	idx.reclaimAt(5000) // a sync does not get past it

	_, err := idx.Index.handover(ctx)
	require.True(t, errors.Is(err, ErrSSTReclaimed), "%v", err)
	assert.False(t, IsFatal(err))
	require.Len(t, idx.committer.requestList(), 2)
	p := idx.pending.Load()
	require.NotNil(t, p)
	assert.True(t, p.uploadedAt.IsZero())
	for _, ref := range p.request.AddSSTs {
		assert.FileExists(t, p.local[ref.ID])
	}

	idx.syncFloor.Store(1_000_000)
	require.True(t, idx.handover(t))
	reqs := idx.committer.requestList()
	require.Len(t, reqs, 4, "the pending IDs are still at or below the reclaimed sst ID once more")
	for _, ref := range reqs[3].AddSSTs {
		assert.Greater(t, int64(ref.ID), int64(1_000_000))
	}
	assert.EqualValues(t, 50, idx.LastCommittedTimeTick())
}

// TestAppliedRetryIsNotReclaimed checks that a retry of an applied flush
// whose response was lost succeeds with the same request after garbage
// collection raised the reclaimed SST ID above its tables.
func TestAppliedRetryIsNotReclaimed(t *testing.T) {
	ctx := context.Background()
	idx := newTestIndex(t)
	idx.insert(t, 10, 1, 2)
	idx.observed.Store(50)
	idx.committer.set(func(c *fakeCommitter) { c.loseNext = true })

	_, err := idx.Index.handover(ctx)
	require.Error(t, err)
	idx.reclaimAt(1_000_000)

	require.True(t, idx.handover(t))
	reqs := idx.committer.requestList()
	require.Len(t, reqs, 2)
	assert.Equal(t, reqs[0], reqs[1])
	assert.Zero(t, idx.syncs.Load())
	assert.EqualValues(t, 50, idx.LastCommittedTimeTick())
}

// TestReallocateSSTIDsCleansPartialLinksOnError checks that when AllocID fails
// partway through reallocating multiple SST IDs, hard-links created for the
// earlier SSTs are removed while the original pending links remain intact.
func TestReallocateSSTIDsCleansPartialLinksOnError(t *testing.T) {
	ctx := context.Background()
	idx := newTestIndex(t)
	// Create two frozen generations so the pending handover holds 2 SSTs.
	idx.insert(t, 10, 1, 2)
	_, err := idx.eng.RotateGeneration(ctx)
	require.NoError(t, err)
	idx.insert(t, 20, 3, 4)
	idx.observed.Store(50)

	p, err := idx.prepare(ctx)
	require.NoError(t, err)
	require.NotNil(t, p)
	require.Len(t, p.request.AddSSTs, 2)

	// 1st AllocID succeeds (nil error), 2nd AllocID fails.
	firstNewID := sst.ID(idx.nextID.Load() + 1)
	idx.allocMu.Lock()
	idx.allocErrs = []error{nil, merr.WrapErrServiceUnavailable("id allocator down")}
	idx.allocMu.Unlock()

	_, err = idx.reallocateSSTIDs(ctx, p)
	require.Error(t, err)
	assert.NoFileExists(t, sstPath(idx.sstStore.dir, firstNewID), "partial new hard-link must be cleaned up on error")
	for _, ref := range p.request.AddSSTs {
		assert.FileExists(t, p.local[ref.ID], "original pending links must stay intact")
	}
}

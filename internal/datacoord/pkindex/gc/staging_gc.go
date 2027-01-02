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

package gc

import (
	"cmp"
	"context"
	"slices"
	"time"

	"golang.org/x/time/rate"

	"github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
)

const stagingRemoveBatchSize = 1000

// StagingDeps are the datacoord facts that staging GC reads to decide whether
// objects under pk_index/_staging/<collectionID>/<jobID>/ can be reclaimed.
type StagingDeps struct {
	// JobAlive reports whether jobID is still active (non-terminal) in DataCoord meta.
	// Returning a non-nil error aborts deletion for that job (fail-closed).
	JobAlive func(ctx context.Context, jobID int64) (bool, error)
	// CollectionPaused reports whether GC of collectionID is paused (e.g. backup).
	CollectionPaused func(collectionID int64) bool
}

// EnableStagingGC makes each round also remove abandoned staging objects under
// pk_index/_staging/<collectionID>/<jobID>/ after MissingTolerance once their
// owning job is no longer active. Call it before Start.
func (g *GC) EnableStagingGC(deps StagingDeps) {
	g.stagingDeps = &deps
}

type stagingJobRef struct {
	collectionID int64
	jobID        int64
}

type stagingJobState struct {
	keys   []string
	newest time.Time
}

func (g *GC) isStagingCollectionPaused(collectionID int64) bool {
	if g.stagingDeps != nil && g.stagingDeps.CollectionPaused != nil && g.stagingDeps.CollectionPaused(collectionID) {
		return true
	}
	return g.isPaused(collectionID)
}

// runStagingGC removes abandoned staging objects under
// <rootPath>/pk_index/_staging/<collectionID>/<jobID>/ once their newest object
// is older than MissingTolerance and JobAlive reports the job is no longer active.
//
// Safety invariants:
//   - Unrecognized or malformed paths under _staging/ are logged and skipped.
//   - Nil or failing JobAlive fails closed (skips deletion).
//   - CollectionPaused and JobAlive are rechecked immediately before each
//     destructive MultiRemove batch.
func (g *GC) runStagingGC(ctx context.Context) error {
	if g.stagingDeps == nil {
		return nil
	}
	if g.stagingDeps.JobAlive == nil {
		mlog.Warn(ctx, "pkindex staging gc skipped: JobAlive callback is nil")
		return nil
	}

	root := pkindex.StagingRootDir(g.rootPath) + "/"
	jobs := map[stagingJobRef]*stagingJobState{}
	err := g.store.Walk(ctx, root, func(key string, mod time.Time) bool {
		if ctx.Err() != nil {
			return false
		}
		collectionID, jobID, ok := pkindex.ParseStagingObject(g.rootPath, key)
		if !ok {
			mlog.RatedWarn(ctx, rate.Limit(1), "pkindex staging gc skips unrecognized object key",
				mlog.String("key", key))
			return true
		}
		ref := stagingJobRef{collectionID: collectionID, jobID: jobID}
		st := jobs[ref]
		if st == nil {
			st = &stagingJobState{newest: mod}
			jobs[ref] = st
		} else if mod.After(st.newest) {
			st.newest = mod
		}
		st.keys = append(st.keys, key)
		return true
	})
	if ctx.Err() != nil {
		return nil
	}
	if err != nil {
		return markUnavailable(err, "walk staging objects under %s", root)
	}

	refs := make([]stagingJobRef, 0, len(jobs))
	for ref := range jobs {
		refs = append(refs, ref)
	}
	slices.SortFunc(refs, func(a, b stagingJobRef) int {
		return cmp.Or(cmp.Compare(a.collectionID, b.collectionID), cmp.Compare(a.jobID, b.jobID))
	})

	now := g.now()
	for _, ref := range refs {
		if ctx.Err() != nil {
			return nil
		}
		if g.isStagingCollectionPaused(ref.collectionID) {
			continue
		}
		st := jobs[ref]
		if now.Sub(st.newest) <= g.cfg.MissingTolerance {
			continue
		}
		alive, err := g.stagingDeps.JobAlive(ctx, ref.jobID)
		if err != nil {
			mlog.Warn(ctx, "pkindex staging gc skips job due to JobAlive check error",
				mlog.FieldCollectionID(ref.collectionID), mlog.FieldJobID(ref.jobID), mlog.Err(err))
			continue
		}
		if alive {
			continue
		}

		removed := 0
		for batch := range slices.Chunk(st.keys, stagingRemoveBatchSize) {
			if ctx.Err() != nil {
				return nil
			}
			if g.isStagingCollectionPaused(ref.collectionID) {
				mlog.Info(ctx, "pkindex staging gc skips removing objects, gc is paused",
					mlog.FieldCollectionID(ref.collectionID), mlog.FieldJobID(ref.jobID))
				break
			}
			alive, err := g.stagingDeps.JobAlive(ctx, ref.jobID)
			if err != nil {
				mlog.Warn(ctx, "pkindex staging gc aborts removal due to JobAlive recheck error",
					mlog.FieldCollectionID(ref.collectionID), mlog.FieldJobID(ref.jobID), mlog.Err(err))
				break
			}
			if alive {
				mlog.Info(ctx, "pkindex staging gc skips removing objects, job is alive on recheck",
					mlog.FieldCollectionID(ref.collectionID), mlog.FieldJobID(ref.jobID))
				break
			}
			if err := g.store.MultiRemove(ctx, batch); err != nil {
				mlog.Warn(ctx, "pkindex staging gc failed to remove objects",
					mlog.FieldCollectionID(ref.collectionID), mlog.FieldJobID(ref.jobID),
					mlog.Int("batchSize", len(batch)), mlog.Err(err))
				break
			}
			removed += len(batch)
		}
		if removed > 0 {
			mlog.Info(ctx, "pkindex staging gc removed objects",
				mlog.FieldCollectionID(ref.collectionID), mlog.FieldJobID(ref.jobID),
				mlog.Int("objects", removed))
		}
	}
	return nil
}

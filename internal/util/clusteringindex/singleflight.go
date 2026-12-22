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

package clusteringindex

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/singleflight"

	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
)

const defaultSharedHeadLoadTimeout = 2 * time.Minute

// SharedHeadLease holds one in-flight reference on a loaded Knowhere HeadIndex.
// Once the final active lease calls Release(), the underlying C++ index is destroyed
// immediately with zero background cache retention.
type SharedHeadLease struct {
	entry *sharedHeadEntry
	done  atomic.Bool
}

func (l *SharedHeadLease) Index() *Index {
	if l == nil || l.entry == nil {
		return nil
	}
	return l.entry.idx
}

func (l *SharedHeadLease) Release() {
	if l == nil || l.entry == nil || !l.done.CompareAndSwap(false, true) {
		return
	}
	l.entry.release()
}

type sharedHeadEntry struct {
	group *HeadSingleflight
	key   string
	idx   *Index
	refs  int
}

func (e *sharedHeadEntry) release() {
	if e.group != nil {
		e.group.releaseEntry(e)
		return
	}
	if e.idx != nil {
		e.idx.Close()
		e.idx = nil
	}
}

// HeadSingleflight deduplicates concurrent HeadIndex loads across in-flight DataNode
// shuffle tasks without retaining any idle cache entries after tasks finish.
type HeadSingleflight struct {
	mu      sync.Mutex
	sf      singleflight.Group
	active  map[string]*sharedHeadEntry
	waiters map[string]int
}

var defaultHeadSingleflight = NewHeadSingleflight()

func DefaultHeadSingleflight() *HeadSingleflight {
	return defaultHeadSingleflight
}

func NewHeadSingleflight() *HeadSingleflight {
	return &HeadSingleflight{
		active:  make(map[string]*sharedHeadEntry),
		waiters: make(map[string]int),
	}
}

func headFilesKey(snapshot *clusteringpb.ClusterStatsSnapshot) string {
	vec := snapshot.GetVector()
	if vec == nil {
		return ""
	}
	return strings.Join(vec.GetHeadIndexFiles(), "\x00")
}

// Acquire loads snapshot's HeadIndex at most once across concurrent callers and shares
// the live C++ handle only while at least one caller holds an unreleased SharedHeadLease.
func (g *HeadSingleflight) Acquire(
	ctx context.Context,
	cm storage.ChunkManager,
	snapshot *clusteringpb.ClusterStatsSnapshot,
) (*SharedHeadLease, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	key := headFilesKey(snapshot)

	// Strictly enforce lock order g.mu -> g.sf internal mutex.
	g.mu.Lock()
	if entry, ok := g.active[key]; ok {
		entry.refs++
		g.mu.Unlock()
		return &SharedHeadLease{entry: entry}, nil
	}
	g.waiters[key]++
	ch := g.sf.DoChan(key, func() (any, error) {
		loadCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), defaultSharedHeadLoadTimeout)
		defer cancel()
		idx, err := Load(loadCtx, cm, snapshot)

		g.mu.Lock()
		w := g.waiters[key]
		delete(g.waiters, key)
		g.sf.Forget(key)
		if err != nil {
			g.mu.Unlock()
			return nil, err
		}
		if w <= 0 {
			g.mu.Unlock()
			idx.Close()
			return nil, context.Canceled
		}
		if existing, ok := g.active[key]; ok {
			existing.refs += w
			g.mu.Unlock()
			idx.Close()
			return existing, nil
		}
		entry := &sharedHeadEntry{
			group: g,
			key:   key,
			idx:   idx,
			refs:  w,
		}
		g.active[key] = entry
		g.mu.Unlock()
		return entry, nil
	})
	g.mu.Unlock()

	select {
	case res := <-ch:
		if res.Err != nil {
			return nil, res.Err
		}
		return &SharedHeadLease{entry: res.Val.(*sharedHeadEntry)}, nil
	case <-ctx.Done():
		g.mu.Lock()
		if g.waiters[key] > 0 {
			g.waiters[key]--
			g.mu.Unlock()
			return nil, ctx.Err()
		}
		g.mu.Unlock()
		res := <-ch
		if res.Err == nil && res.Val != nil {
			res.Val.(*sharedHeadEntry).release()
		}
		return nil, ctx.Err()
	}
}

func (g *HeadSingleflight) releaseEntry(e *sharedHeadEntry) {
	var toClose *Index
	g.mu.Lock()
	if e.refs > 0 {
		e.refs--
	}
	if e.refs == 0 {
		if g.active[e.key] == e {
			delete(g.active, e.key)
		}
		toClose = e.idx
		e.idx = nil
	}
	g.mu.Unlock()
	if toClose != nil {
		toClose.Close()
	}
}

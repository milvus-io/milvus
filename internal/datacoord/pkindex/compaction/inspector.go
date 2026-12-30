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
	"sort"
	"sync"
	"time"

	"github.com/milvus-io/milvus/internal/datacoord/pkindex/gc"
	"github.com/milvus-io/milvus/internal/datacoord/pkindex/manifest"
	"github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/pkindexpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
)

const (
	inspectInterval       = 10 * time.Second
	failureCooldown       = 600 * time.Second
	manifestLookupTimeout = 10 * time.Second
)

// TimestampAllocator allocates a current TSO timestamp and honors ctx cancellation.
type TimestampAllocator func(ctx context.Context) (uint64, error)

// Inspector plans compactions. It keeps a summary of every manifest it was
// told of, scores the ones that changed on every inspection, and puts the
// best plans into the scheduler, at most Config.MaxConcurrent in flight and
// one per vchannel. It is the manifest.Observer of the manager and the GC,
// and the source of the in-flight outputs of the GC. It re-reads the
// configuration on every inspection.
type Inspector struct {
	ctx        context.Context
	taskCtx    context.Context // the parent context: tasks outlive Close
	cancel     context.CancelFunc
	wg         sync.WaitGroup
	loadConfig func() Config
	alloc      IDAllocator
	allocTS    TimestampAllocator
	committer  Committer
	sched      task.GlobalScheduler

	mu        sync.Mutex
	summaries map[manifest.Target]*summary
	dirty     map[manifest.Target]struct{}
	cooldown  map[manifest.Target]time.Time
	table     *taskTable
}

// New returns an inspector that is not running. Call Start.
func New(ctx context.Context, loadConfig func() Config, alloc IDAllocator, committer Committer, sched task.GlobalScheduler) *Inspector {
	loopCtx, cancel := context.WithCancel(ctx)
	return &Inspector{
		ctx: loopCtx, taskCtx: ctx, cancel: cancel, loadConfig: loadConfig, alloc: alloc, committer: committer, sched: sched,
		summaries: map[manifest.Target]*summary{},
		dirty:     map[manifest.Target]struct{}{},
		cooldown:  map[manifest.Target]time.Time{},
		table:     newTaskTable(),
	}
}

func (i *Inspector) config() Config { return i.loadConfig().normalized() }

// SetTimestampAllocator configures the TSO allocator used to compute safe
// expire_before_us watermarks for compaction plans. Call before Start.
func (i *Inspector) SetTimestampAllocator(allocTS TimestampAllocator) { i.allocTS = allocTS }

// Start runs one inspection every inspectInterval until Close.
func (i *Inspector) Start() {
	i.wg.Add(1)
	go func() {
		defer i.wg.Done()
		ticker := time.NewTicker(inspectInterval)
		defer ticker.Stop()
		mlog.Info(i.ctx, "pkindex compaction inspector started", mlog.Duration("interval", inspectInterval))
		for {
			select {
			case <-i.ctx.Done():
				return
			case now := <-ticker.C:
				i.inspect(now)
			}
		}
	}()
}

// Close stops the inspection loop. The tasks in the scheduler keep their own
// context and go on until the scheduler stops.
func (i *Inspector) Close() {
	i.cancel()
	i.wg.Wait()
}

// ManifestChanged records a manifest and marks its vchannel for inspection.
// It keeps the highest version per vchannel and returns at once; it never
// calls the manager (see manifest.Observer).
func (i *Inspector) ManifestChanged(_ context.Context, m *pkindexpb.Manifest) {
	i.observe(m, time.Now())
}

// ManifestDropped removes the summary, dirty mark and cooldown of a dropped
// index on a vchannel (see manifest.Observer).
func (i *Inspector) ManifestDropped(_ context.Context, target manifest.Target) {
	i.mu.Lock()
	defer i.mu.Unlock()
	delete(i.summaries, target)
	delete(i.dirty, target)
	delete(i.cooldown, target)
}

func (i *Inspector) observe(m *pkindexpb.Manifest, now time.Time) {
	target := manifest.Target{CollectionID: m.GetCollectionId(), IndexID: m.GetIndexId(), VChannel: m.GetVchannel()}
	i.mu.Lock()
	defer i.mu.Unlock()
	if old := i.summaries[target]; old != nil {
		if old.version >= m.GetVersion() {
			return
		}
		if _, dirty := i.dirty[target]; dirty {
			// Keep the first unplanned change: frequent flushes must not reset
			// its age and starve this vchannel among equally scored candidates.
			now = old.dirtyAt
		}
	}
	i.summaries[target] = summarize(m, now)
	i.dirty[target] = struct{}{}
}

// InFlightOutputs is the gc.InFlightOutputs of this inspector. A task records
// its output range when the dispatch succeeds, so a node may upload for a
// moment before its outputs are listed here; the grace window of the GC
// covers that moment.
func (i *Inspector) InFlightOutputs(_ context.Context, collectionID, indexID int64, vchannel string) (gc.OutputRange, error) {
	return i.table.inFlightOutputs(manifest.Target{CollectionID: collectionID, IndexID: indexID, VChannel: vchannel}), nil
}

// Known reports whether the inspector holds a manifest summary of the
// index on the vchannel. It is for tests and diagnostics.
func (i *Inspector) Known(collectionID, indexID int64, vchannel string) bool {
	i.mu.Lock()
	defer i.mu.Unlock()
	_, ok := i.summaries[manifest.Target{CollectionID: collectionID, IndexID: indexID, VChannel: vchannel}]
	return ok
}

type candidate struct {
	target  manifest.Target
	score   float64
	dirtyAt time.Time
}

type dirtySnapshot struct {
	target  manifest.Target
	summary *summary
}

// inspect scores the changed vchannels and launches the best plans up to the
// free capacity. A vchannel with a task stays marked and is scored again
// after its task ends.
func (i *Inspector) inspect(now time.Time) {
	cfg := i.config()
	i.mu.Lock()
	free := cfg.MaxConcurrent - i.table.len()
	if free <= 0 || len(i.dirty) == 0 {
		i.mu.Unlock()
		metrics.DataCoordPKIndexCompactionTaskNum.Set(float64(i.table.len()))
		return
	}
	snaps := make([]dirtySnapshot, 0, len(i.dirty))
	for target := range i.dirty {
		if i.table.has(target) {
			continue
		}
		if until, ok := i.cooldown[target]; ok {
			if now.Before(until) {
				continue
			}
			delete(i.cooldown, target)
		}
		if s := i.summaries[target]; s != nil {
			snaps = append(snaps, dirtySnapshot{target: target, summary: s})
		}
	}
	i.mu.Unlock()

	cands := make([]candidate, 0, len(snaps))
	var clean []dirtySnapshot
	for _, snap := range snaps {
		c, ok := evaluate(snap.summary.groups, cfg)
		if !ok {
			clean = append(clean, snap)
			continue
		}
		cands = append(cands, candidate{target: snap.target, score: c.score, dirtyAt: snap.summary.dirtyAt})
	}
	if len(clean) > 0 {
		i.mu.Lock()
		for _, snap := range clean {
			if cur := i.summaries[snap.target]; cur != nil && cur.version == snap.summary.version {
				delete(i.dirty, snap.target)
			}
		}
		i.mu.Unlock()
	}

	sort.Slice(cands, func(a, b int) bool {
		if cands[a].score != cands[b].score {
			return cands[a].score > cands[b].score
		}
		return cands[a].dirtyAt.Before(cands[b].dirtyAt)
	})
	for _, c := range cands {
		if free <= 0 || i.ctx.Err() != nil {
			break
		}
		if i.launch(c.target, cfg, now) {
			free--
		}
	}
	metrics.DataCoordPKIndexCompactionTaskNum.Set(float64(i.table.len()))
}

// launch reads the current manifest of target, plans on it and puts the task
// into the scheduler. It returns false when nothing was launched. It does not
// hold i.mu across Current or Enqueue: the manager calls the observer, which
// takes i.mu, while it holds its own key lock, and Current takes that lock.
func (i *Inspector) launch(target manifest.Target, cfg Config, now time.Time) bool {
	// A commit may report a newer manifest while Current runs. The marks are
	// cleared below only when no newer summary arrived than the one used.
	i.mu.Lock()
	var seen int64
	if s := i.summaries[target]; s != nil {
		seen = s.version
	}
	i.mu.Unlock()
	// One stalled object-store read must not stop planning other vchannels.
	ctx, cancel := context.WithTimeout(i.ctx, manifestLookupTimeout)
	m, err := i.committer.Current(ctx, target, seen)
	cancel()
	if err != nil {
		mlog.Warn(i.ctx, "pkindex compaction cannot read the manifest", mlog.FieldCollectionID(target.CollectionID), mlog.FieldVChannel(target.VChannel), mlog.Err(err))
		i.mu.Lock()
		i.cooldown[target] = now.Add(failureCooldown)
		i.mu.Unlock()
		return false
	}
	if m == nil {
		i.mu.Lock()
		if s := i.summaries[target]; s != nil && s.version <= seen {
			delete(i.summaries, target)
			delete(i.dirty, target)
		}
		i.mu.Unlock()
		return false
	}
	i.observe(m, now)
	p, ok := makePlan(m, cfg)
	if !ok {
		i.mu.Lock()
		if s := i.summaries[target]; s == nil || s.version <= m.GetVersion() {
			delete(i.dirty, target)
		}
		i.mu.Unlock()
		return false
	}
	// Allocate the task ID and sorted run ID together. Both survive retries
	// and redispatch; only the output SST ID range changes on each dispatch.
	// stale checks the sorted run ID and that range to reject old attempts.
	begin, _, err := i.alloc(i.ctx, 2)
	if err != nil {
		mlog.Warn(i.ctx, "pkindex compaction cannot allocate ids", mlog.FieldCollectionID(target.CollectionID), mlog.FieldVChannel(target.VChannel), mlog.Err(err))
		return false
	}
	if i.allocTS != nil {
		nowTSO, err := i.allocTS(i.ctx)
		if err != nil {
			mlog.Warn(i.ctx, "pkindex compaction cannot allocate timestamp", mlog.FieldCollectionID(target.CollectionID), mlog.FieldVChannel(target.VChannel), mlog.Err(err))
			return false
		}
		p.expireBeforeUs = safeExpireBeforeUs(m.GetCheckpointTimeTick(), nowTSO, defaultTTLPurgeGrace)
	}
	if i.ctx.Err() != nil {
		return false
	}
	t := newTask(i.taskCtx, p, begin, begin+1, cfg, i.alloc, i.committer, i.onTerminal)
	i.mu.Lock()
	ok = i.table.add(t)
	if ok {
		delete(i.dirty, target)
	}
	i.mu.Unlock()
	if !ok {
		return false
	}
	i.sched.Enqueue(t)
	mlog.Info(i.ctx, "pkindex compaction planned", t.logFields(mlog.Float64("score", p.score), mlog.Int64("baseVersion", p.baseVersion), mlog.Bool("dropTombstones", p.dropTombstones))...)
	return true
}

// onTerminal takes a finished or failed task out of the table and marks its
// vchannel for inspection: a success changed the manifest, and after a
// failure the same inputs are still there. A failed vchannel is not planned
// again before failureCooldown. It runs under the scheduler's per-task
// lock (see Task), so it only touches the inspector's own state.
func (i *Inspector) onTerminal(t *Task) {
	state := t.GetTaskState()
	i.mu.Lock()
	i.table.remove(t.taskID)
	if i.summaries[t.target] != nil {
		if state == taskcommon.Failed {
			i.cooldown[t.target] = time.Now().Add(failureCooldown)
		}
		i.dirty[t.target] = struct{}{}
	}
	i.mu.Unlock()

	result := "finished"
	if state == taskcommon.Failed {
		result = "failed"
	}
	metrics.DataCoordPKIndexCompactionTotal.WithLabelValues(t.rule.String(), result).Inc()
	if state == taskcommon.Finished {
		metrics.DataCoordPKIndexCompactionBytes.WithLabelValues("in").Add(float64(t.inputBytes))
		var out int64
		t.mu.Lock()
		for _, s := range t.outputs {
			out += s.GetSize()
		}
		t.mu.Unlock()
		metrics.DataCoordPKIndexCompactionBytes.WithLabelValues("out").Add(float64(out))
	}
	metrics.DataCoordPKIndexCompactionTaskNum.Set(float64(i.table.len()))
}

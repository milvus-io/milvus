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

package importv2

import (
	"context"
	"fmt"
	"slices"
	"sync"

	"github.com/milvus-io/milvus/internal/datanode/taskcost"
	"github.com/milvus-io/milvus/internal/flushcommon/metacache"
	"github.com/milvus-io/milvus/internal/flushcommon/syncmgr"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
)

// Files may route to the same segment. Serialize selection materialization
// and handoff per segment, leaving other segments free to progress.
type segmentWriter struct {
	mu          sync.Mutex
	segment     *datapb.ImportRequestSegment
	buffer      storage.OutputBuffer
	commits     storage.OutputCommits[*syncmgr.SyncTask]
	globalStats []*datapb.GlobalStatsDelta
}

type importOutputs struct {
	ctx      context.Context
	cancel   context.CancelCauseFunc
	spill    storage.OutputSpill
	plan     taskcost.WriterPlan
	writers  map[int64]*segmentWriter
	segments []*datapb.ImportRequestSegment
	syncMgr  syncmgr.SyncManager
	cm       storage.ChunkManager
	build    func(context.Context, *segmentWriter, storage.OutputBatch) (*syncmgr.SyncTask, error)
}

func newImportOutputs(ctx context.Context, req *datapb.ImportRequest, budget taskcost.Budget,
	mgr syncmgr.SyncManager, cm storage.ChunkManager, cipher hookutil.ImportCipherContext,
	build func(context.Context, *segmentWriter, storage.OutputBatch) (*syncmgr.SyncTask, error),
) *importOutputs {
	// Several files can feed one segment, and a channel/partition pair
	// may have several segments. Count the assigned outputs once per task.
	count := len(req.GetRequestSegments())
	if count == 0 {
		count = len(req.GetVchannels()) * len(req.GetPartitionIDs())
	}
	writers := make(map[int64]*segmentWriter, len(req.GetRequestSegments()))
	for _, segment := range req.GetRequestSegments() {
		writers[segment.GetSegmentID()] = &segmentWriter{segment: segment}
	}
	plan := budget.Writers(count, false)
	ctx, cancel := context.WithCancelCause(ctx)
	return &importOutputs{
		ctx:      ctx,
		cancel:   cancel,
		writers:  writers,
		segments: req.GetRequestSegments(),
		spill: storage.OutputSpill{
			Share:     plan.Share,
			Encrypted: cipher.Source != nil || cipher.Target != nil,
		},
		plan:    plan,
		syncMgr: mgr,
		cm:      cm,
		build:   build,
	}
}

func (o *importOutputs) failFile(file *internalpb.ImportFile, err error) error {
	o.cancel(fmt.Errorf("error: %w, file: %s", err, file.String()))
	return err
}

func (o *importOutputs) append(id, size int64, gather func() (storage.Record, error)) error {
	w := o.writers[id]
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := o.ctx.Err(); err != nil {
		return err
	}
	return w.buffer.Append(&o.spill, size, gather, o.sender(w))
}

func (o *importOutputs) sender(w *segmentWriter) func(storage.OutputBatch) error {
	if o.plan.Stage {
		return nil
	}
	return func(batch storage.OutputBatch) error {
		return w.commits.Seal(func() (*syncmgr.SyncTask, error) {
			defer batch.Release()
			task, err := o.write(o.ctx, w, batch)
			if err != nil {
				o.cancel(err)
			}
			return task, err
		})
	}
}

// The caller owns the batch until the sync finishes, including during replay.
func (o *importOutputs) write(ctx context.Context, w *segmentWriter, batch storage.OutputBatch) (*syncmgr.SyncTask, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	task, err := o.build(ctx, w, batch)
	if err != nil {
		return nil, err
	}
	task.WithWriteBufferSize(o.plan.Share)
	future, err := o.syncMgr.SyncDataWithChunkManager(ctx, task, o.cm)
	if err != nil {
		return nil, err
	}
	return task, future.Err()
}

// Join outside the reader pool. Only the last file can know which segments
// need replay. Never publish a partial result on a read or sync failure.
func (o *importOutputs) finish(readers []*conc.Future[any], manager TaskManager, taskID int64, caches map[string]metacache.MetaCache) []*conc.Future[any] {
	return []*conc.Future[any]{conc.Go(func() (any, error) {
		defer o.cancel(nil)
		if err := conc.BlockOnAll(readers...); err != nil {
			o.cancel(err)
		}
		// Futures are joined in submission order. A canceled sibling may
		// return before the file or write that caused the cancellation.
		writes, err := o.drain(context.Cause(o.ctx))
		if cause := context.Cause(o.ctx); cause != nil {
			err = cause
		}
		actions := make([]UpdateAction, 0, len(writes))
		for _, task := range writes {
			info, infoErr := NewImportSegmentInfo(task, caches)
			if infoErr != nil {
				err = infoErr
				break
			}
			info.GlobalStats = o.writers[task.SegmentID()].globalStats
			actions = append(actions, UpdateSegmentInfo(info))
		}
		if err != nil {
			manager.Update(taskID, UpdateState(datapb.ImportTaskStateV2_Failed), UpdateReason(err.Error()))
		} else if len(actions) > 0 {
			manager.Update(taskID, actions...)
		}
		return nil, err
	})}
}

func (o *importOutputs) drain(err error) ([]*syncmgr.SyncTask, error) {
	defer o.spill.Close()
	for _, segment := range o.segments {
		w := o.writers[segment.GetSegmentID()]
		if err == nil {
			// A tail spill can fail before submit. Stop sibling retries before
			// waiting for them and preserve the first failure as the cause.
			if err = w.buffer.Flush(&o.spill, o.sender(w)); err != nil {
				o.cancel(err)
			}
		}
		w.buffer.Release()
	}
	if err == nil && o.plan.Stage {
		return o.replay()
	}
	var writes []*syncmgr.SyncTask
	for _, segment := range o.segments {
		tasks, writeErr := o.writers[segment.GetSegmentID()].commits.Wait()
		if err == nil {
			err = writeErr
		}
		writes = append(writes, tasks...)
	}
	if err != nil {
		return nil, err
	}
	return writes, nil
}

func (o *importOutputs) replay() ([]*syncmgr.SyncTask, error) {
	// Each writer owns one segment through its last sync. Publish in request order.
	writes := make([][]*syncmgr.SyncTask, len(o.segments))
	err := o.spill.ReplayWriters(o.ctx, o.plan.ReplayConcurrency(0), func(replay *storage.OutputReplay) error {
		for i, segment := range o.segments {
			w := o.writers[segment.GetSegmentID()]
			if err := replay.Submit(func(ctx context.Context) error {
				return replay.ForEach(&w.buffer, func(batch storage.OutputBatch) error {
					task, err := o.write(ctx, w, batch)
					if err != nil {
						return err
					}
					writes[i] = append(writes[i], task)
					return nil
				})
			}); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return slices.Concat(writes...), nil
}

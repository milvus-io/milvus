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
	"sync"

	"github.com/milvus-io/milvus/internal/datanode/taskcost"
	"github.com/milvus-io/milvus/internal/flushcommon/metacache"
	"github.com/milvus-io/milvus/internal/flushcommon/syncmgr"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// Files may route to the same segment. Serialize selection materialization
// and handoff per segment, leaving other segments free to progress.
type segmentWriter struct {
	mu      sync.Mutex
	segment *datapb.ImportRequestSegment
	buffer  storage.OutputBuffer
	commits storage.OutputCommits[*syncmgr.SyncTask]
}

type importOutputs struct {
	ctx          context.Context
	cancel       context.CancelCauseFunc
	spill        storage.OutputSpill
	replayBuffer int64
	writers      map[int64]*segmentWriter
	segments     []*datapb.ImportRequestSegment
	syncMgr      syncmgr.SyncManager
	cm           storage.ChunkManager
	build        func(*datapb.ImportRequestSegment, storage.OutputBatch) (*syncmgr.SyncTask, error)
}

func newImportOutputs(ctx context.Context, req *datapb.ImportRequest, budget taskcost.Budget,
	mgr syncmgr.SyncManager, cm storage.ChunkManager,
	build func(*datapb.ImportRequestSegment, storage.OutputBatch) (*syncmgr.SyncTask, error),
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
	fragmentSize := paramtable.Get().DataCoordCfg.ImportFragmentSizeInMB.GetAsInt64() << 20
	ctx, cancel := context.WithCancelCause(ctx)
	return &importOutputs{
		ctx:          ctx,
		cancel:       cancel,
		writers:      writers,
		segments:     req.GetRequestSegments(),
		spill:        storage.OutputSpill{Share: budget.WriteBufferBytes(count), ReplayBatch: budget.ImportReplayBatchBytes(fragmentSize)},
		replayBuffer: budget.WriteBufferBytes(1),
		syncMgr:      mgr,
		cm:           cm,
		build:        build,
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
	return func(batch storage.OutputBatch) error {
		return o.submit(&w.commits, w.segment, batch, o.spill.Share)
	}
}

func (o *importOutputs) submit(commits *storage.OutputCommits[*syncmgr.SyncTask], segment *datapb.ImportRequestSegment,
	batch storage.OutputBatch, bufferSize int64,
) error {
	return commits.Seal(func() (task *syncmgr.SyncTask, err error) {
		defer batch.Release()
		defer func() {
			if err != nil {
				o.cancel(err)
			}
		}()
		if err := o.ctx.Err(); err != nil {
			return nil, err
		}
		task, err = o.build(segment, batch)
		if err != nil {
			return nil, err
		}
		task.WithWriteBufferSize(bufferSize)
		future, err := o.syncMgr.SyncDataWithChunkManager(o.ctx, task, o.cm)
		if err != nil {
			return nil, err
		}
		return task, future.Err()
	})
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
	buffers := make([]*storage.OutputBuffer, len(o.segments))
	for i, segment := range o.segments {
		w := o.writers[segment.GetSegmentID()]
		buffers[i] = &w.buffer
		if err == nil {
			err = w.buffer.Flush(&o.spill, o.sender(w))
		}
		w.buffer.Release()
	}
	var writes []*syncmgr.SyncTask
	for _, w := range o.writers {
		tasks, writeErr := w.commits.Wait()
		if err == nil {
			err = writeErr
		}
		writes = append(writes, tasks...)
	}
	if err != nil {
		return nil, err
	}
	tasks, err := storage.ReplayOutputs(o.ctx, &o.spill, buffers,
		func(commits *storage.OutputCommits[*syncmgr.SyncTask], i int, batch storage.OutputBatch) error {
			return o.submit(commits, o.segments[i], batch, o.replayBuffer)
		})
	if err != nil {
		return nil, err
	}
	return append(writes, tasks...), nil
}

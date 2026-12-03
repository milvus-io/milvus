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

package datanode

import (
	"context"
	"sync"
	"time"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/compaction"
	pkcompaction "github.com/milvus-io/milvus/internal/datanode/pkindex/compaction"
	"github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/pkindex/objstore"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/pkindexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// lazyStore shares one initialization attempt across tasks. Each task can
// cancel its wait independently; the client uses the node lifetime because
// credential providers may retain the constructor context. Failed attempts
// are not cached, so a later task can try initialization again. Only the
// initialization is timed; a successful client's context lives until close.
type lazyStore struct {
	newChunkManager func(ctx context.Context) (storage.ChunkManager, error)
	initTimeout     time.Duration // zero uses storeInitializationTimeout
	ctx             context.Context
	cancel          context.CancelFunc
	mu              sync.Mutex
	store           *objstore.Store
	initializing    *storeInitialization
}

const storeInitializationTimeout = time.Minute

type storeInitialization struct {
	done  chan struct{}
	store *objstore.Store
	err   error
}

func (s *lazyStore) get(ctx context.Context) (*objstore.Store, error) {
	s.mu.Lock()
	if err := s.ctx.Err(); err != nil {
		s.mu.Unlock()
		return nil, err
	}
	if s.store != nil {
		store := s.store
		s.mu.Unlock()
		return store, nil
	}
	attempt := s.initializing
	if attempt == nil {
		attempt = &storeInitialization{done: make(chan struct{})}
		s.initializing = attempt
		go s.initialize(attempt)
	}
	s.mu.Unlock()
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-attempt.done:
		return attempt.store, attempt.err
	}
}

func (s *lazyStore) initialize(attempt *storeInitialization) {
	ctx, cancel := context.WithCancelCause(s.ctx)
	timeout := s.initTimeout
	if timeout == 0 {
		timeout = storeInitializationTimeout
	}
	// A fixed context deadline would later break credential providers that
	// retain the constructor context. Stop the timer on success instead.
	timer := time.AfterFunc(timeout, func() { cancel(context.DeadlineExceeded) })
	cm, err := s.newChunkManager(ctx)
	if !timer.Stop() {
		// The callback may have started without executing cancel yet. Do not
		// cache a client whose context is about to expire in that race.
		cancel(context.DeadlineExceeded)
	}
	if cause := context.Cause(ctx); cause != nil {
		err = cause
	}
	if err != nil {
		cancel(err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err != nil {
		attempt.err = pkindex.MarkRemote(storage.MapObjectStorageError("pkindex storage", err), "create pkindex chunk manager")
	} else {
		attempt.store = objstore.New(cm)
		s.store = attempt.store
	}
	s.initializing = nil
	close(attempt.done)
}

func (s *lazyStore) close() {
	s.cancel()
	s.mu.Lock()
	attempt := s.initializing
	s.mu.Unlock()
	if attempt != nil {
		<-attempt.done
	}
}

func (s *lazyStore) UploadFile(ctx context.Context, key, path string) error {
	store, err := s.get(ctx)
	if err != nil {
		return err
	}
	return store.UploadFile(ctx, key, path)
}

func (s *lazyStore) DownloadFile(ctx context.Context, key, path string) error {
	store, err := s.get(ctx)
	if err != nil {
		return err
	}
	return store.DownloadFile(ctx, key, path)
}

// initPKIndexCompaction builds the primary key index compaction executor.
// The first task creates the chunk manager, whose factory resolves provider
// defaults and connection strings; an empty address alone is not invalid.
func (node *DataNode) initPKIndexCompaction() error {
	storeCtx, cancel := context.WithCancel(node.ctx)
	store := &lazyStore{
		ctx: storeCtx, cancel: cancel,
		newChunkManager: func(ctx context.Context) (storage.ChunkManager, error) {
			return node.storageFactory.NewChunkManager(ctx, compaction.CreateStorageConfig())
		},
	}
	cfg := pkcompaction.ConfigFromParams()
	exec, err := pkcompaction.New(storeCtx, cfg, store)
	if err != nil {
		cancel()
		return err
	}
	exec.SetNodeID(node.GetNodeID())
	node.pkindexCompaction = exec
	node.pkindexCompactionStore = store
	return nil
}

// Cancel shared initialization before waiting for executor tasks to exit.
func (node *DataNode) closePKIndexCompaction() {
	if node.pkindexCompactionStore != nil {
		node.pkindexCompactionStore.close()
	}
	if node.pkindexCompaction != nil {
		node.pkindexCompaction.Close()
	}
}

// pkindexCompactionSlots returns the slots that the running primary key index
// compaction tasks use. It returns 0 before the executor exists.
func (node *DataNode) pkindexCompactionSlots() int64 {
	if node.pkindexCompaction == nil {
		return 0
	}
	return node.pkindexCompaction.Slots()
}

// pkindexCompactionResource includes accepted tasks waiting for a worker.
func (node *DataNode) pkindexCompactionResource() taskcommon.Resource {
	if node.pkindexCompaction == nil {
		return taskcommon.Resource{}
	}
	return node.pkindexCompaction.Resource()
}

func (node *DataNode) pkindexCompactionNotReady() error {
	if node.pkindexCompaction == nil {
		return merr.WrapErrServiceNotReady(paramtable.GetRole(), node.GetNodeID(), "pkindex compaction not initialized")
	}
	return nil
}

func (node *DataNode) createPKIndexCompaction(ctx context.Context, req *pkindexpb.CompactionRequest, resource taskcommon.Resource) (*commonpb.Status, error) {
	if err := node.pkindexCompactionNotReady(); err != nil {
		return merr.Status(err), nil
	}
	if err := node.pkindexCompaction.Create(ctx, req, resource); err != nil {
		mlog.Warn(ctx, "pkindex compaction task rejected", mlog.FieldTaskID(req.GetTaskId()), mlog.Err(err))
		return merr.Status(pkindex.ToMerr(err)), nil
	}
	return merr.Success(), nil
}

// queryPKIndexCompaction answers a QueryTask. A task this node does not know
// is reported as None: the coordinator dispatches it again.
func (node *DataNode) queryPKIndexCompaction(_ context.Context, taskID int64) (*workerpb.QueryTaskResponse, error) {
	if err := node.pkindexCompactionNotReady(); err != nil {
		return &workerpb.QueryTaskResponse{Status: merr.Status(err)}, nil
	}
	state, reason, result, ok := node.pkindexCompaction.Query(taskID)
	if !ok || result == nil {
		result = &pkindexpb.CompactionResult{}
	}
	if !ok {
		state = taskcommon.None
	}
	result.Status = merr.Success()
	properties := taskcommon.NewProperties(nil)
	properties.AppendTaskState(state)
	properties.AppendReason(reason)
	return wrapQueryTaskResult(result, properties)
}

func (node *DataNode) dropPKIndexCompaction(_ context.Context, taskID int64) (*commonpb.Status, error) {
	if err := node.pkindexCompactionNotReady(); err != nil {
		return merr.Status(err), nil
	}
	node.pkindexCompaction.Drop(taskID)
	return merr.Success(), nil
}

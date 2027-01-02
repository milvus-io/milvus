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
	"time"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	pkcompaction "github.com/milvus-io/milvus/internal/datanode/pkindex/compaction"
	"github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/pkindex/objstore"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/pkindexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

const storeInitializationTimeout = time.Minute

// initializePKIndexStore bounds construction without expiring the context of a
// successful client: credential providers may retain it for later token refresh.
// The caller owns the task context and cancels it when execution ends.
func initializePKIndexStore(ctx context.Context, timeout time.Duration, create func(context.Context) (storage.ChunkManager, error)) (pkcompaction.Store, error) {
	ctx, cancel := context.WithCancelCause(ctx)
	timer := time.AfterFunc(timeout, func() { cancel(context.DeadlineExceeded) })
	cm, err := create(ctx)
	if !timer.Stop() {
		// The callback may have started without calling cancel yet.
		cancel(context.DeadlineExceeded)
	}
	if cause := context.Cause(ctx); cause != nil && (err == nil || errors.IsAny(err, context.Canceled, context.DeadlineExceeded)) {
		err = cause
	}
	if err != nil {
		cancel(err)
		return nil, pkindex.MarkRemote(objectstorage.ToMilvusIoError("pkindex storage", err), "create pkindex chunk manager")
	}
	return objstore.New(cm, objstore.WithCipherProvider(func() pkindex.Cipher {
		return pkindex.AdaptHookCipher(hookutil.GetCipher())
	})), nil
}

func hasPKIndexEZK(pluginCtx []*commonpb.KeyValuePair) bool {
	for _, kv := range pluginCtx {
		if kv.GetKey() == hookutil.CipherConfigUnsafeEZK && kv.GetValue() != "" {
			return true
		}
	}
	return false
}

// Each task creates its own store from the submitting cluster's configuration.
// An empty address is resolved by the provider factory, not by this worker.
func (node *DataNode) initPKIndexCompaction() error {
	exec, err := pkcompaction.New(node.ctx, pkcompaction.ConfigFromParams(), func(ctx context.Context, config *indexpb.StorageConfig) (pkcompaction.Store, error) {
		if config == nil {
			return nil, merr.WrapErrServiceInternalMsg("pkindex compaction request has no storage config")
		}
		return initializePKIndexStore(ctx, storeInitializationTimeout, func(ctx context.Context) (storage.ChunkManager, error) {
			return node.storageFactory.NewChunkManager(ctx, config)
		})
	})
	if err != nil {
		return err
	}
	exec.SetNodeID(node.GetNodeID())
	node.pkindexCompaction = exec
	return nil
}

func (node *DataNode) closePKIndexCompaction() {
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

func (node *DataNode) createPKIndexCompaction(ctx context.Context, clusterID string, req *pkindexpb.CompactionRequest, slot int64, resource taskcommon.Resource) (*commonpb.Status, error) {
	if err := node.pkindexCompactionNotReady(); err != nil {
		return merr.Status(err), nil
	}
	if err := node.pkindexCompaction.Create(ctx, clusterID, req, slot, resource); err != nil {
		mlog.Warn(ctx, "pkindex compaction task rejected", mlog.FieldTaskID(req.GetTaskId()), mlog.Err(err))
		return merr.Status(pkindex.ToMerr(err)), nil
	}
	return merr.Success(), nil
}

// queryPKIndexCompaction answers a QueryTask. A task this node does not know
// is reported as None: the coordinator dispatches it again.
func (node *DataNode) queryPKIndexCompaction(_ context.Context, clusterID string, taskID int64) (*workerpb.QueryTaskResponse, error) {
	if err := node.pkindexCompactionNotReady(); err != nil {
		return &workerpb.QueryTaskResponse{Status: merr.Status(err)}, nil
	}
	state, reason, result, ok := node.pkindexCompaction.Query(clusterID, taskID)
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

func (node *DataNode) dropPKIndexCompaction(_ context.Context, clusterID string, taskID int64) (*commonpb.Status, error) {
	if err := node.pkindexCompactionNotReady(); err != nil {
		return merr.Status(err), nil
	}
	node.pkindexCompaction.Drop(clusterID, taskID)
	return merr.Success(), nil
}

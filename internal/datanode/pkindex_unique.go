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
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	pkunique "github.com/milvus-io/milvus/internal/datanode/pkindex/unique"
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

// initializePKUniqueStore bounds storage client construction without expiring
// the context of a successful client (matching initializePKIndexStore).
func initializePKUniqueStore(
	ctx context.Context,
	timeout time.Duration,
	create func(context.Context) (storage.ChunkManager, error),
) (pkunique.Store, storage.ChunkManager, error) {
	ctx, cancel := context.WithCancelCause(ctx)
	timer := time.AfterFunc(timeout, func() { cancel(context.DeadlineExceeded) })
	cm, err := create(ctx)
	if !timer.Stop() {
		cancel(context.DeadlineExceeded)
	}
	if cause := context.Cause(ctx); cause != nil && (err == nil || errors.IsAny(err, context.Canceled, context.DeadlineExceeded)) {
		err = cause
	}
	if err != nil {
		cancel(err)
		return nil, nil, pkindex.MarkRemote(objectstorage.ToMilvusIoError("pkindex unique storage", err), "create pkindex unique chunk manager")
	}
	store := objstore.New(cm, objstore.WithCipherProvider(func() pkindex.Cipher {
		return pkindex.AdaptHookCipher(hookutil.GetCipher())
	}))
	return store, cm, nil
}

func (node *DataNode) initPKUniqueExecutor() error {
	exec, err := pkunique.New(node.ctx, pkunique.ConfigFromParams(), func(ctx context.Context, config *indexpb.StorageConfig) (pkunique.Store, storage.ChunkManager, error) {
		if config == nil {
			return nil, nil, merr.WrapErrServiceInternalMsg("pkindex unique task request has no storage config")
		}
		return initializePKUniqueStore(ctx, storeInitializationTimeout, func(ctx context.Context) (storage.ChunkManager, error) {
			return node.storageFactory.NewChunkManager(ctx, config)
		})
	})
	if err != nil {
		return err
	}
	exec.SetNodeID(node.GetNodeID())
	node.pkUniqueExecutor = exec
	return nil
}

func (node *DataNode) closePKUniqueExecutor() {
	if node.pkUniqueExecutor != nil {
		node.pkUniqueExecutor.Close()
	}
}

func (node *DataNode) pkUniqueSlots() int64 {
	if node.pkUniqueExecutor == nil {
		return 0
	}
	return node.pkUniqueExecutor.Slots()
}

func (node *DataNode) pkUniqueResource() taskcommon.Resource {
	if node.pkUniqueExecutor == nil {
		return taskcommon.Resource{}
	}
	return node.pkUniqueExecutor.Resource()
}

func (node *DataNode) pkUniqueNotReady() error {
	if node.pkUniqueExecutor == nil {
		return merr.WrapErrServiceNotReady(paramtable.GetRole(), node.GetNodeID(), "pkindex unique executor not initialized")
	}
	return nil
}

func registerPKUniqueCipherContext(cipherCtx *pkindexpb.CipherContext) error {
	ezID := cipherCtx.GetEzId()
	if ezID < 0 {
		return merr.WrapErrServiceInternalMsg("invalid pkindex unique ez_id %d", ezID)
	}
	pluginCtx := cipherCtx.GetPluginContext()
	if len(pluginCtx) > 0 {
		if err := hookutil.RegisterEZsFromPluginContext(pluginCtx); err != nil {
			return err
		}
	}
	if ezID > 0 && !hasPKIndexEZK(pluginCtx) {
		return merr.WrapErrServiceUnavailableMsg("pkindex unique request for ez %d is missing %s in plugin context", ezID, hookutil.CipherConfigUnsafeEZK)
	}
	return nil
}

func parsePKUniqueCreateProps(properties taskcommon.Properties, taskType taskcommon.Type, reqTaskID int64) (clusterID string, slot, runID int64, err error) {
	clusterID, err = properties.GetClusterID()
	if err != nil {
		return "", 0, 0, merr.Wrapf(err, "read %s cluster ID", taskType)
	}
	if propTaskID, idErr := properties.GetTaskID(); idErr == nil && propTaskID != reqTaskID {
		return "", 0, 0, merr.WrapErrServiceInternalMsg("%s task ID mismatch: property=%d payload=%d", taskType, propTaskID, reqTaskID)
	} else if _, hasTaskID := properties[taskcommon.TaskIDKey]; hasTaskID && idErr != nil {
		return "", 0, 0, merr.WrapErrServiceInternalErr(idErr, "invalid %s task ID property", taskType)
	}
	if parsed, slotErr := properties.GetTaskSlot(); slotErr == nil {
		slot = parsed
	} else if _, hasSlot := properties[taskcommon.SlotKey]; hasSlot {
		return "", 0, 0, merr.WrapErrServiceInternalErr(slotErr, "invalid %s task slot", taskType)
	}
	runID = properties.GetTaskVersion()
	return clusterID, slot, runID, nil
}

// wrapPKUniqueQueryResult marshals a PKUnique task result into Payload while
// ALWAYS setting outer QueryTaskResponse.Status = merr.Success().
//
// CRITICAL Hummer invariant: Hummer inspects outer resp.Status to distinguish
// transport/RPC errors (JobStateRetry) from task-level terminal failures.
// Putting ErrDuplicatePrimaryKey (704) into outer resp.Status would cause
// Hummer to retry a deterministic 704 failure indefinitely. Instead, outer
// Status is always Success and inner result.Status carries the typed merr error.
func wrapPKUniqueQueryResult(result proto.Message, state taskcommon.State, reason string) (*workerpb.QueryTaskResponse, error) {
	payload, err := proto.Marshal(result)
	if err != nil {
		return &workerpb.QueryTaskResponse{
			Status: merr.Status(merr.WrapErrServiceInternalErr(err, "marshal pkindex unique query result")),
		}, nil
	}
	properties := taskcommon.NewProperties(nil)
	properties.AppendTaskState(state)
	properties.AppendReason(reason)
	return &workerpb.QueryTaskResponse{
		Status:     merr.Success(),
		Payload:    payload,
		Properties: properties,
	}, nil
}

func (node *DataNode) createPKScanSort(ctx context.Context, clusterID string, req *pkindexpb.PKScanSortRequest, slot int64, resource taskcommon.Resource) (*commonpb.Status, error) {
	if err := node.pkUniqueNotReady(); err != nil {
		return merr.Status(err), nil
	}
	if err := node.pkUniqueExecutor.CreateScanSort(ctx, clusterID, req, slot, resource); err != nil {
		mlog.Warn(ctx, "pkindex scan sort task rejected", mlog.FieldTaskID(req.GetTaskId()), mlog.Err(err))
		return merr.Status(pkindex.ToMerr(err)), nil
	}
	return merr.Success(), nil
}

func (node *DataNode) createPKPlanSplit(ctx context.Context, clusterID string, req *pkindexpb.PKPlanSplitRequest, runID, slot int64, resource taskcommon.Resource) (*commonpb.Status, error) {
	if err := node.pkUniqueNotReady(); err != nil {
		return merr.Status(err), nil
	}
	if err := node.pkUniqueExecutor.CreatePlanSplit(ctx, clusterID, req, runID, slot, resource); err != nil {
		mlog.Warn(ctx, "pkindex plan split task rejected", mlog.FieldTaskID(req.GetTaskId()), mlog.Err(err))
		return merr.Status(pkindex.ToMerr(err)), nil
	}
	return merr.Success(), nil
}

func (node *DataNode) createPKRangeMerge(ctx context.Context, clusterID string, req *pkindexpb.PKRangeMergeRequest, slot int64, resource taskcommon.Resource) (*commonpb.Status, error) {
	if err := node.pkUniqueNotReady(); err != nil {
		return merr.Status(err), nil
	}
	if err := node.pkUniqueExecutor.CreateRangeMerge(ctx, clusterID, req, slot, resource); err != nil {
		mlog.Warn(ctx, "pkindex range merge task rejected", mlog.FieldTaskID(req.GetTaskId()), mlog.Err(err))
		return merr.Status(pkindex.ToMerr(err)), nil
	}
	return merr.Success(), nil
}

func (node *DataNode) queryPKScanSort(_ context.Context, clusterID string, taskID int64) (*workerpb.QueryTaskResponse, error) {
	if err := node.pkUniqueNotReady(); err != nil {
		return &workerpb.QueryTaskResponse{Status: merr.Status(err)}, nil
	}
	state, reason, result, ok := node.pkUniqueExecutor.QueryScanSort(clusterID, taskID)
	if !ok || result == nil {
		result = &pkindexpb.PKScanSortResult{Status: merr.Success()}
	}
	if !ok {
		state = taskcommon.None
	}
	return wrapPKUniqueQueryResult(result, state, reason)
}

func (node *DataNode) queryPKPlanSplit(_ context.Context, clusterID string, taskID int64) (*workerpb.QueryTaskResponse, error) {
	if err := node.pkUniqueNotReady(); err != nil {
		return &workerpb.QueryTaskResponse{Status: merr.Status(err)}, nil
	}
	state, reason, result, ok := node.pkUniqueExecutor.QueryPlanSplit(clusterID, taskID)
	if !ok || result == nil {
		result = &pkindexpb.PKPlanSplitResult{Status: merr.Success()}
	}
	if !ok {
		state = taskcommon.None
	}
	return wrapPKUniqueQueryResult(result, state, reason)
}

func (node *DataNode) queryPKRangeMerge(_ context.Context, clusterID string, taskID int64) (*workerpb.QueryTaskResponse, error) {
	if err := node.pkUniqueNotReady(); err != nil {
		return &workerpb.QueryTaskResponse{Status: merr.Status(err)}, nil
	}
	state, reason, result, ok := node.pkUniqueExecutor.QueryRangeMerge(clusterID, taskID)
	if !ok || result == nil {
		result = &pkindexpb.PKRangeMergeResult{Status: merr.Success()}
	}
	if !ok {
		state = taskcommon.None
	}
	return wrapPKUniqueQueryResult(result, state, reason)
}

func (node *DataNode) dropPKUniqueTask(_ context.Context, clusterID string, taskID int64, taskType taskcommon.Type) (*commonpb.Status, error) {
	if err := node.pkUniqueNotReady(); err != nil {
		return merr.Status(err), nil
	}
	node.pkUniqueExecutor.Drop(clusterID, taskID, taskType)
	return merr.Success(), nil
}

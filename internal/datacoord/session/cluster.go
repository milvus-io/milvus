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

package session

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/pkindexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// WorkerSlots represents the slot information for a worker node
type WorkerSlots struct {
	NodeID         int64
	AvailableSlots int64
	// Two-dimensional report. TotalMemory == 0 means the worker predates it
	// and must be placed on AvailableSlots alone.
	TotalCPU        int64
	AvailableCPU    int64
	TotalMemory     int64
	AvailableMemory int64
	Idle            bool
}

// Cluster defines the interface for tasks
type Cluster interface {
	// QuerySlot returns the slot information for all worker nodes
	QuerySlot() map[int64]*WorkerSlots

	// CreateCompaction creates a new compaction task on the specified node
	CreateCompaction(nodeID int64, in *datapb.CompactionPlan, collectionID int64, resource taskcommon.Resource) error
	// QueryCompaction queries the status of a compaction task
	QueryCompaction(nodeID int64, in *datapb.CompactionStateRequest) (*datapb.CompactionPlanResult, error)
	// DropCompaction drops a compaction task
	DropCompaction(nodeID int64, planID int64) error

	// CreatePreImport creates a pre-import task
	CreatePreImport(nodeID int64, in *datapb.PreImportRequest, taskSlot int64, resource taskcommon.Resource) error
	// CreateImport creates an import task
	CreateImport(nodeID int64, in *datapb.ImportRequest, taskSlot int64, resource taskcommon.Resource) error
	// QueryPreImport queries the status of a pre-import task
	QueryPreImport(nodeID int64, in *datapb.QueryPreImportRequest) (*datapb.QueryPreImportResponse, error)
	// QueryImport queries the status of an import task
	QueryImport(nodeID int64, in *datapb.QueryImportRequest) (*datapb.QueryImportResponse, error)
	// DropImport drops an import task
	DropImport(nodeID int64, taskID int64) error

	// CreatePreImportV3 creates an Import V3 count-only pre-import task
	CreatePreImportV3(nodeID int64, in *datapb.PreImportRequest, taskSlot int64, resource taskcommon.Resource) error
	// QueryPreImportV3 queries the status of an Import V3 count-only pre-import task
	QueryPreImportV3(nodeID int64, in *datapb.QueryPreImportV3Request) (*datapb.QueryPreImportV3Response, error)
	// DropPreImportV3 drops an Import V3 count-only pre-import task
	DropPreImportV3(nodeID int64, taskID int64) error

	// CreateReshard creates a reshard task
	CreateReshard(nodeID int64, in *datapb.ReshardTaskRequest, collectionID int64, resource taskcommon.Resource) error
	// QueryReshard queries the status of a reshard task
	QueryReshard(nodeID int64, in *datapb.QueryReshardTaskRequest) (*datapb.QueryReshardTaskResponse, error)
	// DropReshard drops a reshard task
	DropReshard(nodeID int64, in *datapb.DropReshardTaskRequest) error
	// CreateImportV3 creates an import v3 task
	CreateImportV3(nodeID int64, in *datapb.ImportTaskV3Request, collectionID int64, resource taskcommon.Resource) error
	// QueryImportV3 queries the status of an import v3 task
	QueryImportV3(nodeID int64, in *datapb.QueryImportTaskV3Request) (*datapb.QueryImportTaskV3Response, error)
	// DropImportV3 drops an import v3 task
	DropImportV3(nodeID int64, in *datapb.DropImportTaskV3Request) error

	// CreateIndex creates an index building task
	CreateIndex(nodeID int64, in *workerpb.CreateJobRequest, resource taskcommon.Resource) error
	// QueryIndex queries the status of index building tasks
	QueryIndex(nodeID int64, in *workerpb.QueryJobsRequest) (*workerpb.IndexJobResults, error)
	// DropIndex drops an index building task
	DropIndex(nodeID int64, taskID int64) error

	// CreateStats creates a statistics collection task
	CreateStats(nodeID int64, in *workerpb.CreateStatsRequest, resource taskcommon.Resource) error
	// QueryStats queries the status of statistics collection tasks
	QueryStats(nodeID int64, in *workerpb.QueryJobsRequest) (*workerpb.StatsResults, error)
	// DropStats drops a statistics collection task
	DropStats(nodeID int64, taskID int64) error

	// CreateAnalyze creates an analysis task
	CreateAnalyze(nodeID int64, in *workerpb.AnalyzeRequest, resource taskcommon.Resource) error
	// QueryAnalyze queries the status of analysis tasks
	QueryAnalyze(nodeID int64, in *workerpb.QueryJobsRequest) (*workerpb.AnalyzeResults, error)
	// DropAnalyze drops an analysis task
	DropAnalyze(nodeID int64, taskID int64) error

	// CreateRefreshExternalCollectionTask dispatches a refresh-external-collection task to the worker
	CreateRefreshExternalCollectionTask(nodeID int64, req *datapb.RefreshExternalCollectionTaskRequest, resource taskcommon.Resource) error
	// QueryRefreshExternalCollectionTask queries the status of a refresh-external-collection task
	QueryRefreshExternalCollectionTask(nodeID int64, taskID int64) (*datapb.RefreshExternalCollectionTaskResponse, error)
	// DropRefreshExternalCollectionTask drops a refresh-external-collection task
	DropRefreshExternalCollectionTask(nodeID int64, taskID int64) error

	// CreateCopySegment creates a copy segment task
	CreateCopySegment(nodeID int64, in *datapb.CopySegmentRequest, collectionID int64, external bool, resource taskcommon.Resource) error
	// QueryCopySegment queries the status of a copy segment task
	QueryCopySegment(nodeID int64, in *datapb.QueryCopySegmentRequest) (*datapb.QueryCopySegmentResponse, error)
	// DropCopySegment drops a copy segment task
	DropCopySegment(nodeID int64, taskID int64) error
	DropCopySegmentAttempt(nodeID int64, in *datapb.DropCopySegmentRequest) error
	// CreatePKIndexCompaction creates a primary key index compaction task.
	// A non-nil error is a transport failure, or a node that cannot be reached (merr.ErrNodeNotFound).
	CreatePKIndexCompaction(nodeID int64, in *pkindexpb.CompactionRequest, slot int64, resource taskcommon.Resource) error
	// QueryPKIndexCompaction queries a primary key index compaction task.
	// A non-nil error is a transport failure, or a node that cannot be reached (merr.ErrNodeNotFound).
	// State taskcommon.None with a nil error means the node does not know the task
	// (it restarted, or it deleted a finished task that nobody queried in time); the caller treats the task as lost.
	// The result status is always Success, because the DataNode turns a non-success payload status into an RPC error.
	// A failed task carries its class in result.retriable and its text in the returned reason.
	QueryPKIndexCompaction(nodeID int64, taskID int64) (*pkindexpb.CompactionResult, taskcommon.State, string, error)
	// DropPKIndexCompaction drops a primary key index compaction task.
	// A non-nil error is a transport failure, or a node that cannot be reached (merr.ErrNodeNotFound).
	DropPKIndexCompaction(nodeID int64, taskID int64) error

	// CreatePKScanSort creates a PKUniqueJob scan-and-sort task on nodeID.
	CreatePKScanSort(nodeID int64, in *pkindexpb.PKScanSortRequest, slot int64, resource taskcommon.Resource) error
	// QueryPKScanSort queries a PKUniqueJob scan-and-sort task on nodeID.
	// Unknown/deleted Hummer tasks are normalized to (nil, taskcommon.None, reason, nil).
	// Failed tasks with an empty payload (e.g. after Hummer restart) return (nil, taskcommon.Failed, reason, nil).
	QueryPKScanSort(nodeID int64, taskID int64) (*pkindexpb.PKScanSortResult, taskcommon.State, string, error)
	// DropPKScanSort drops a PKUniqueJob scan-and-sort task on nodeID.
	DropPKScanSort(nodeID int64, taskID int64) error

	// CreatePKPlanSplit creates a PKUniqueJob split-planning task on nodeID.
	CreatePKPlanSplit(nodeID int64, in *pkindexpb.PKPlanSplitRequest, runID, slot int64, resource taskcommon.Resource) error
	// QueryPKPlanSplit queries a PKUniqueJob split-planning task on nodeID.
	QueryPKPlanSplit(nodeID int64, taskID int64) (*pkindexpb.PKPlanSplitResult, taskcommon.State, string, error)
	// DropPKPlanSplit drops a PKUniqueJob split-planning task on nodeID.
	DropPKPlanSplit(nodeID int64, taskID int64) error

	// CreatePKRangeMerge creates a PKUniqueJob range-merge task on nodeID.
	CreatePKRangeMerge(nodeID int64, in *pkindexpb.PKRangeMergeRequest, slot int64, resource taskcommon.Resource) error
	// QueryPKRangeMerge queries a PKUniqueJob range-merge task on nodeID.
	QueryPKRangeMerge(nodeID int64, taskID int64) (*pkindexpb.PKRangeMergeResult, taskcommon.State, string, error)
	// DropPKRangeMerge drops a PKUniqueJob range-merge task on nodeID.
	DropPKRangeMerge(nodeID int64, taskID int64) error
}

var _ Cluster = (*cluster)(nil)

// CollectionLabels names the collection a task works on, besides its ID.
type CollectionLabels struct {
	CollectionName string
	DatabaseID     int64
	DatabaseName   string
}

// CollectionLabelLookup resolves a collection's names for task dispatch. It
// reports false for a collection it does not know; it must not block, as it
// runs on every dispatch.
type CollectionLabelLookup func(collectionID int64) (CollectionLabels, bool)

// ClusterOption configures a cluster.
type ClusterOption func(*cluster)

// WithCollectionLabels stamps the collection and database names onto
// every task dispatched for a collection the lookup knows.
func WithCollectionLabels(lookup CollectionLabelLookup) ClusterOption {
	return func(c *cluster) {
		c.lookupCollectionLabels = lookup
	}
}

// cluster implements the Cluster interface
type cluster struct {
	nm                     NodeManager
	lookupCollectionLabels CollectionLabelLookup
}

// NewCluster creates a new instance of cluster
func NewCluster(nm NodeManager, opts ...ClusterOption) Cluster {
	c := &cluster{
		nm: nm,
	}
	for _, opt := range opts {
		opt(c)
	}
	return c
}

// appendCollection stamps the collection a task works on into its
// properties: always its ID, and its names when the lookup knows them.
func (c *cluster) appendCollection(properties taskcommon.Properties, collectionID int64) {
	properties.AppendCollectionID(collectionID)
	if c.lookupCollectionLabels == nil {
		return
	}
	labels, ok := c.lookupCollectionLabels(collectionID)
	if !ok {
		return
	}
	properties.AppendCollectionName(labels.CollectionName)
	properties.AppendDatabaseID(labels.DatabaseID)
	properties.AppendDatabaseName(labels.DatabaseName)
}

func (c *cluster) createTask(nodeID int64, in proto.Message, properties taskcommon.Properties) error {
	timeout := paramtable.Get().DataCoordCfg.RequestTimeoutSeconds.GetAsDuration(time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	cli, err := c.nm.GetClient(nodeID)
	if err != nil {
		mlog.Warn(ctx, "failed to get client", mlog.Err(err))
		return err
	}

	payload, err := proto.Marshal(in)
	if err != nil {
		mlog.Warn(ctx, "marshal request failed", mlog.Err(err))
		return err
	}

	status, err := cli.CreateTask(ctx, &workerpb.CreateTaskRequest{
		Payload:    payload,
		Properties: properties,
	})
	return merr.CheckRPCCall(status, err)
}

func (c *cluster) queryTask(nodeID int64, properties taskcommon.Properties) (*workerpb.QueryTaskResponse, error) {
	timeout := paramtable.Get().DataCoordCfg.RequestTimeoutSeconds.GetAsDuration(time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	cli, err := c.nm.GetClient(nodeID)
	if err != nil {
		mlog.Warn(ctx, "failed to get client", mlog.Err(err))
		return nil, err
	}

	resp, err := cli.QueryTask(ctx, &workerpb.QueryTaskRequest{
		Properties: properties,
	})
	if err = merr.CheckRPCCall(resp.GetStatus(), err); err != nil {
		return nil, err
	}
	return resp, nil
}

func (c *cluster) dropTask(nodeID int64, properties taskcommon.Properties) error {
	timeout := paramtable.Get().DataCoordCfg.RequestTimeoutSeconds.GetAsDuration(time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	cli, err := c.nm.GetClient(nodeID)
	if err != nil {
		mlog.Warn(ctx, "failed to get client", mlog.Err(err))
		return err
	}

	status, err := cli.DropTask(ctx, &workerpb.DropTaskRequest{
		Properties: properties,
	})
	return merr.CheckRPCCall(status, err)
}

func (c *cluster) QuerySlot() map[int64]*WorkerSlots {
	var (
		mu                 = &sync.Mutex{}
		wg                 = &sync.WaitGroup{}
		availableNodeSlots = make(map[int64]*WorkerSlots)
	)
	for _, nodeID := range c.nm.GetClientIDs() {
		wg.Add(1)
		nodeID := nodeID
		go func() {
			defer wg.Done()
			timeout := paramtable.Get().DataCoordCfg.RequestTimeoutSeconds.GetAsDuration(time.Second)
			ctx, cancel := context.WithTimeout(context.Background(), timeout)
			defer cancel()
			cli, err := c.nm.GetClient(nodeID)
			if err != nil {
				mlog.Warn(ctx, "failed to get client", mlog.Err(err))
				return
			}
			resp, err := cli.QuerySlot(ctx, &datapb.QuerySlotRequest{})
			if err = merr.CheckRPCCall(resp.GetStatus(), err); err != nil {
				mlog.Warn(ctx, "failed to get node slot", mlog.FieldNodeID(nodeID), mlog.Err(err))
				return
			}
			mu.Lock()
			defer mu.Unlock()
			availableNodeSlots[nodeID] = &WorkerSlots{
				NodeID:          nodeID,
				AvailableSlots:  resp.GetAvailableSlots(),
				TotalCPU:        resp.GetTotalCpu(),
				AvailableCPU:    resp.GetAvailableCpu(),
				TotalMemory:     resp.GetTotalMemory(),
				AvailableMemory: resp.GetAvailableMemory(),
				Idle:            resp.GetIdle(),
			}
		}()
	}
	wg.Wait()
	mlog.Debug(context.TODO(), "query slot done", mlog.Any("nodeSlots", availableNodeSlots))
	return availableNodeSlots
}

func (c *cluster) CreateCompaction(nodeID int64, in *datapb.CompactionPlan, collectionID int64, resource taskcommon.Resource) error {
	properties := taskcommon.NewProperties(nil)
	properties.AppendClusterID(paramtable.Get().CommonCfg.ClusterPrefix.GetValue())
	properties.AppendTaskID(in.GetPlanID())
	properties.AppendType(taskcommon.Compaction)
	properties.AppendTaskSlot(in.GetSlotUsage())
	properties.AppendTaskResource(resource)
	c.appendCollection(properties, collectionID)
	return c.createTask(nodeID, in, properties)
}

func (c *cluster) QueryCompaction(nodeID int64, in *datapb.CompactionStateRequest) (*datapb.CompactionPlanResult, error) {
	reqProperties := taskcommon.NewProperties(nil)
	reqProperties.AppendClusterID(paramtable.Get().CommonCfg.ClusterPrefix.GetValue())
	reqProperties.AppendTaskID(in.GetPlanID())
	reqProperties.AppendType(taskcommon.Compaction)
	resp, err := c.queryTask(nodeID, reqProperties)
	if err != nil {
		return nil, err
	}

	resProperties := taskcommon.NewProperties(resp.GetProperties())
	state, err := resProperties.GetTaskState()
	if err != nil {
		return nil, err
	}

	defaultResult := &datapb.CompactionPlanResult{State: taskcommon.ToCompactionState(state)}
	payloadResultF := func() (*datapb.CompactionPlanResult, error) {
		result := &datapb.CompactionStateResponse{}
		err = proto.Unmarshal(resp.GetPayload(), result)
		if err != nil {
			return nil, err
		}
		var ret *datapb.CompactionPlanResult
		for _, rst := range result.GetResults() {
			if rst.GetPlanID() != in.GetPlanID() {
				continue
			}
			ret = rst
			break
		}
		if ret == nil {
			return nil, nil
		}
		return ret, nil
	}

	switch state {
	case taskcommon.None, taskcommon.Init, taskcommon.Retry:
		return defaultResult, nil
	case taskcommon.InProgress:
		if len(resp.GetPayload()) > 0 {
			return payloadResultF()
		}
		return defaultResult, nil
	case taskcommon.Finished:
		if len(resp.GetPayload()) > 0 {
			return payloadResultF()
		}
		return nil, merr.WrapErrCompactionResultNotFound(fmt.Sprintf(
			"compaction task %d on node %d finished without result payload", in.GetPlanID(), nodeID))
	case taskcommon.Failed:
		if len(resp.GetPayload()) > 0 {
			return payloadResultF()
		}
		return defaultResult, nil
	default:
		panic("should not happen")
	}
}

func (c *cluster) DropCompaction(nodeID int64, planID int64) error {
	properties := taskcommon.NewProperties(nil)
	properties.AppendClusterID(paramtable.Get().CommonCfg.ClusterPrefix.GetValue())
	properties.AppendTaskID(planID)
	properties.AppendType(taskcommon.Compaction)
	return c.dropTask(nodeID, properties)
}

func (c *cluster) CreatePreImport(nodeID int64, in *datapb.PreImportRequest, taskSlot int64, resource taskcommon.Resource) error {
	properties := taskcommon.NewProperties(nil)
	properties.AppendClusterID(paramtable.Get().CommonCfg.ClusterPrefix.GetValue())
	properties.AppendTaskID(in.GetTaskID())
	properties.AppendType(taskcommon.PreImport)
	properties.AppendTaskSlot(taskSlot)
	properties.AppendTaskResource(resource)
	c.appendCollection(properties, in.GetCollectionID())
	return c.createTask(nodeID, in, properties)
}

func (c *cluster) CreateImport(nodeID int64, in *datapb.ImportRequest, taskSlot int64, resource taskcommon.Resource) error {
	properties := taskcommon.NewProperties(nil)
	properties.AppendClusterID(paramtable.Get().CommonCfg.ClusterPrefix.GetValue())
	properties.AppendTaskID(in.GetTaskID())
	properties.AppendType(taskcommon.Import)
	properties.AppendTaskSlot(taskSlot)
	properties.AppendTaskResource(resource)
	c.appendCollection(properties, in.GetCollectionID())
	return c.createTask(nodeID, in, properties)
}

func (c *cluster) QueryPreImport(nodeID int64, in *datapb.QueryPreImportRequest) (*datapb.QueryPreImportResponse, error) {
	repProperties := taskcommon.NewProperties(nil)
	repProperties.AppendClusterID(paramtable.Get().CommonCfg.ClusterPrefix.GetValue())
	repProperties.AppendTaskID(in.GetTaskID())
	repProperties.AppendType(taskcommon.PreImport)
	resp, err := c.queryTask(nodeID, repProperties)
	if err != nil {
		return nil, err
	}

	resProperties := taskcommon.NewProperties(resp.GetProperties())
	state, err := resProperties.GetTaskState()
	if err != nil {
		return nil, err
	}
	reason := resProperties.GetTaskReason()

	defaultResult := &datapb.QueryPreImportResponse{State: taskcommon.ToImportState(state), Reason: reason}
	payloadResultF := func() (*datapb.QueryPreImportResponse, error) {
		result := &datapb.QueryPreImportResponse{}
		err = proto.Unmarshal(resp.GetPayload(), result)
		if err != nil {
			return nil, err
		}
		return result, nil
	}

	switch state {
	case taskcommon.None, taskcommon.Init, taskcommon.Retry:
		return defaultResult, nil
	case taskcommon.InProgress:
		if resp.GetPayload() != nil {
			return payloadResultF()
		}
		return defaultResult, nil
	case taskcommon.Finished, taskcommon.Failed:
		if resp.GetPayload() != nil {
			return payloadResultF()
		}
		mlog.Warn(context.TODO(), "the preImport result payload must not be empty",
			mlog.FieldTaskID(in.GetTaskID()), mlog.String("state", state.String()))
		panic("the preImport result payload must not be empty with Finished/Failed state")
	default:
		panic("should not happen")
	}
}

func (c *cluster) CreatePreImportV3(nodeID int64, in *datapb.PreImportRequest, taskSlot int64, resource taskcommon.Resource) error {
	properties := taskcommon.NewProperties(nil)
	properties.AppendClusterID(paramtable.Get().CommonCfg.ClusterPrefix.GetValue())
	properties.AppendTaskID(in.GetTaskID())
	properties.AppendType(taskcommon.PreImportV3)
	properties.AppendTaskSlot(taskSlot)
	properties.AppendTaskResource(resource)
	c.appendCollection(properties, in.GetCollectionID())
	return c.createTask(nodeID, in, properties)
}

func (c *cluster) QueryPreImportV3(nodeID int64, in *datapb.QueryPreImportV3Request) (*datapb.QueryPreImportV3Response, error) {
	repProperties := taskcommon.NewProperties(nil)
	repProperties.AppendClusterID(paramtable.Get().CommonCfg.ClusterPrefix.GetValue())
	repProperties.AppendTaskID(in.GetTaskId())
	repProperties.AppendType(taskcommon.PreImportV3)
	resp, err := c.queryTask(nodeID, repProperties)
	if err != nil {
		return nil, err
	}
	resProperties := taskcommon.NewProperties(resp.GetProperties())
	state, err := resProperties.GetTaskState()
	if err != nil {
		return nil, err
	}
	reason := resProperties.GetTaskReason()
	defaultResult := &datapb.QueryPreImportV3Response{State: taskcommon.ToImportState(state), Reason: reason}
	switch state {
	case taskcommon.None, taskcommon.Init, taskcommon.Retry:
		return defaultResult, nil
	case taskcommon.InProgress, taskcommon.Finished, taskcommon.Failed:
		if resp.GetPayload() != nil {
			result := &datapb.QueryPreImportV3Response{}
			if err := proto.Unmarshal(resp.GetPayload(), result); err != nil {
				return nil, err
			}
			return result, nil
		}
		return defaultResult, nil
	default:
		panic("should not happen")
	}
}

func (c *cluster) DropPreImportV3(nodeID int64, taskID int64) error {
	properties := taskcommon.NewProperties(nil)
	properties.AppendClusterID(paramtable.Get().CommonCfg.ClusterPrefix.GetValue())
	properties.AppendTaskID(taskID)
	properties.AppendType(taskcommon.PreImportV3)
	return c.dropTask(nodeID, properties)
}

func (c *cluster) QueryImport(nodeID int64, in *datapb.QueryImportRequest) (*datapb.QueryImportResponse, error) {
	reqProperties := taskcommon.NewProperties(nil)
	reqProperties.AppendClusterID(paramtable.Get().CommonCfg.ClusterPrefix.GetValue())
	reqProperties.AppendTaskID(in.GetTaskID())
	reqProperties.AppendType(taskcommon.Import)
	resp, err := c.queryTask(nodeID, reqProperties)
	if err != nil {
		return nil, err
	}

	resProperties := taskcommon.NewProperties(resp.GetProperties())
	state, err := resProperties.GetTaskState()
	if err != nil {
		return nil, err
	}
	reason := resProperties.GetTaskReason()

	defaultResult := &datapb.QueryImportResponse{State: taskcommon.ToImportState(state), Reason: reason}
	payloadResultF := func() (*datapb.QueryImportResponse, error) {
		result := &datapb.QueryImportResponse{}
		err = proto.Unmarshal(resp.GetPayload(), result)
		if err != nil {
			return nil, err
		}
		return result, nil
	}

	switch state {
	case taskcommon.None, taskcommon.Init, taskcommon.Retry:
		return defaultResult, nil
	case taskcommon.InProgress:
		if resp.GetPayload() != nil {
			return payloadResultF()
		}
		return defaultResult, nil
	case taskcommon.Finished, taskcommon.Failed:
		if resp.GetPayload() != nil {
			return payloadResultF()
		}
		mlog.Warn(context.TODO(), "the import result payload must not be empty",
			mlog.FieldTaskID(in.GetTaskID()), mlog.String("state", state.String()))
		panic("the import result payload must not be empty with Finished/Failed state")
	default:
		panic("should not happen")
	}
}

func (c *cluster) DropImport(nodeID int64, taskID int64) error {
	properties := taskcommon.NewProperties(nil)
	properties.AppendClusterID(paramtable.Get().CommonCfg.ClusterPrefix.GetValue())
	properties.AppendTaskID(taskID)
	properties.AppendType(taskcommon.Import)
	return c.dropTask(nodeID, properties)
}

func (c *cluster) CreateReshard(nodeID int64, in *datapb.ReshardTaskRequest, collectionID int64, resource taskcommon.Resource) error {
	properties := taskcommon.NewProperties(nil)
	properties.AppendClusterID(paramtable.Get().CommonCfg.ClusterPrefix.GetValue())
	properties.AppendTaskID(in.GetTaskId())
	properties.AppendType(taskcommon.Reshard)
	properties.AppendTaskSlot(in.GetSlot())
	properties.AppendTaskResource(resource)
	properties.AppendTaskVersion(in.GetRunId())
	c.appendCollection(properties, collectionID)
	return c.createTask(nodeID, in, properties)
}

func (c *cluster) QueryReshard(nodeID int64, in *datapb.QueryReshardTaskRequest) (*datapb.QueryReshardTaskResponse, error) {
	reqProperties := taskcommon.NewProperties(nil)
	reqProperties.AppendClusterID(paramtable.Get().CommonCfg.ClusterPrefix.GetValue())
	reqProperties.AppendTaskID(in.GetTaskId())
	reqProperties.AppendType(taskcommon.Reshard)
	reqProperties.AppendTaskVersion(in.GetRunId())
	resp, err := c.queryTask(nodeID, reqProperties)
	if err != nil {
		return nil, err
	}

	resProperties := taskcommon.NewProperties(resp.GetProperties())
	state, err := resProperties.GetTaskState()
	if err != nil {
		return nil, err
	}
	reason := resProperties.GetTaskReason()

	defaultResult := &datapb.QueryReshardTaskResponse{State: taskcommon.ToImportState(state), Reason: reason}
	payloadResultF := func() (*datapb.QueryReshardTaskResponse, error) {
		result := &datapb.QueryReshardTaskResponse{}
		err = proto.Unmarshal(resp.GetPayload(), result)
		if err != nil {
			return nil, err
		}
		return result, nil
	}

	switch state {
	case taskcommon.None, taskcommon.Init, taskcommon.Retry:
		return defaultResult, nil
	case taskcommon.InProgress:
		if resp.GetPayload() != nil {
			return payloadResultF()
		}
		return defaultResult, nil
	case taskcommon.Finished, taskcommon.Failed:
		if resp.GetPayload() != nil {
			return payloadResultF()
		}
		mlog.Warn(context.TODO(), "the reshard result payload must not be empty",
			mlog.FieldTaskID(in.GetTaskId()), mlog.String("state", state.String()))
		panic("the reshard result payload must not be empty with Finished/Failed state")
	default:
		panic("should not happen")
	}
}

func (c *cluster) DropReshard(nodeID int64, in *datapb.DropReshardTaskRequest) error {
	properties := taskcommon.NewProperties(nil)
	properties.AppendClusterID(paramtable.Get().CommonCfg.ClusterPrefix.GetValue())
	properties.AppendTaskID(in.GetTaskId())
	properties.AppendType(taskcommon.Reshard)
	properties.AppendTaskVersion(in.GetRunId())
	return c.dropTask(nodeID, properties)
}

func (c *cluster) CreateImportV3(nodeID int64, in *datapb.ImportTaskV3Request, collectionID int64, resource taskcommon.Resource) error {
	properties := taskcommon.NewProperties(nil)
	properties.AppendClusterID(paramtable.Get().CommonCfg.ClusterPrefix.GetValue())
	properties.AppendTaskID(in.GetTaskId())
	properties.AppendType(taskcommon.ImportV3)
	properties.AppendTaskSlot(in.GetSlot())
	properties.AppendTaskResource(resource)
	properties.AppendTaskVersion(in.GetRunId())
	c.appendCollection(properties, collectionID)
	return c.createTask(nodeID, in, properties)
}

func (c *cluster) QueryImportV3(nodeID int64, in *datapb.QueryImportTaskV3Request) (*datapb.QueryImportTaskV3Response, error) {
	reqProperties := taskcommon.NewProperties(nil)
	reqProperties.AppendClusterID(paramtable.Get().CommonCfg.ClusterPrefix.GetValue())
	reqProperties.AppendTaskID(in.GetTaskId())
	reqProperties.AppendType(taskcommon.ImportV3)
	reqProperties.AppendTaskVersion(in.GetRunId())
	resp, err := c.queryTask(nodeID, reqProperties)
	if err != nil {
		return nil, err
	}

	resProperties := taskcommon.NewProperties(resp.GetProperties())
	state, err := resProperties.GetTaskState()
	if err != nil {
		return nil, err
	}
	reason := resProperties.GetTaskReason()

	defaultResult := &datapb.QueryImportTaskV3Response{State: taskcommon.ToImportState(state), Reason: reason}
	payloadResultF := func() (*datapb.QueryImportTaskV3Response, error) {
		result := &datapb.QueryImportTaskV3Response{}
		err = proto.Unmarshal(resp.GetPayload(), result)
		if err != nil {
			return nil, err
		}
		return result, nil
	}

	switch state {
	case taskcommon.None, taskcommon.Init, taskcommon.Retry:
		return defaultResult, nil
	case taskcommon.InProgress:
		if resp.GetPayload() != nil {
			return payloadResultF()
		}
		return defaultResult, nil
	case taskcommon.Finished, taskcommon.Failed:
		if resp.GetPayload() != nil {
			return payloadResultF()
		}
		mlog.Warn(context.TODO(), "the import v3 result payload must not be empty",
			mlog.FieldTaskID(in.GetTaskId()), mlog.String("state", state.String()))
		panic("the import v3 result payload must not be empty with Finished/Failed state")
	default:
		panic("should not happen")
	}
}

func (c *cluster) DropImportV3(nodeID int64, in *datapb.DropImportTaskV3Request) error {
	properties := taskcommon.NewProperties(nil)
	properties.AppendClusterID(paramtable.Get().CommonCfg.ClusterPrefix.GetValue())
	properties.AppendTaskID(in.GetTaskId())
	properties.AppendType(taskcommon.ImportV3)
	properties.AppendTaskVersion(in.GetRunId())
	return c.dropTask(nodeID, properties)
}

func (c *cluster) CreateIndex(nodeID int64, in *workerpb.CreateJobRequest, resource taskcommon.Resource) error {
	properties := taskcommon.NewProperties(nil)
	properties.AppendClusterID(paramtable.Get().CommonCfg.ClusterPrefix.GetValue())
	properties.AppendTaskID(in.GetBuildID())
	properties.AppendType(taskcommon.Index)
	properties.AppendTaskSlot(in.GetTaskSlot())
	properties.AppendTaskResource(resource)
	properties.AppendNumRows(in.GetNumRows())
	properties.AppendTaskVersion(in.GetIndexVersion())
	c.appendCollection(properties, in.GetCollectionID())
	return c.createTask(nodeID, in, properties)
}

func (c *cluster) QueryIndex(nodeID int64, in *workerpb.QueryJobsRequest) (*workerpb.IndexJobResults, error) {
	reqProperties := taskcommon.NewProperties(nil)
	reqProperties.AppendClusterID(paramtable.Get().CommonCfg.ClusterPrefix.GetValue())
	reqProperties.AppendTaskID(in.GetTaskIDs()[0])
	reqProperties.AppendType(taskcommon.Index)
	resp, err := c.queryTask(nodeID, reqProperties)
	if err != nil {
		return nil, err
	}

	resProperties := taskcommon.NewProperties(resp.GetProperties())
	state, err := resProperties.GetTaskState()
	if err != nil {
		return nil, err
	}
	reason := resProperties.GetTaskReason()

	defaultResult := &workerpb.IndexJobResults{
		Results: []*workerpb.IndexTaskInfo{
			{
				BuildID:    in.GetTaskIDs()[0],
				State:      commonpb.IndexState(state),
				FailReason: reason,
			},
		},
	}

	payloadResultF := func() (*workerpb.IndexJobResults, error) {
		result := &workerpb.QueryJobsV2Response{}
		err = proto.Unmarshal(resp.GetPayload(), result)
		if err != nil {
			return nil, err
		}
		return result.GetIndexJobResults(), nil
	}

	switch state {
	case taskcommon.None, taskcommon.Init, taskcommon.Retry:
		return defaultResult, nil
	case taskcommon.InProgress:
		if resp.GetPayload() != nil {
			return payloadResultF()
		}
		return defaultResult, nil
	case taskcommon.Finished, taskcommon.Failed:
		if resp.GetPayload() != nil {
			return payloadResultF()
		}
		mlog.Warn(context.TODO(), "the index result payload must not be empty",
			mlog.FieldTaskID(in.GetTaskIDs()[0]), mlog.String("state", state.String()))
		panic("the index result payload must not be empty with Finished/Failed state")
	default:
		panic("should not happen")
	}
}

func (c *cluster) DropIndex(nodeID int64, taskID int64) error {
	properties := taskcommon.NewProperties(nil)
	properties.AppendClusterID(paramtable.Get().CommonCfg.ClusterPrefix.GetValue())
	properties.AppendTaskID(taskID)
	properties.AppendType(taskcommon.Index)
	return c.dropTask(nodeID, properties)
}

func (c *cluster) CreateStats(nodeID int64, in *workerpb.CreateStatsRequest, resource taskcommon.Resource) error {
	properties := taskcommon.NewProperties(nil)
	properties.AppendClusterID(paramtable.Get().CommonCfg.ClusterPrefix.GetValue())
	properties.AppendTaskID(in.GetTaskID())
	properties.AppendType(taskcommon.Stats)
	properties.AppendSubType(in.GetSubJobType().String())
	properties.AppendTaskSlot(in.GetTaskSlot())
	properties.AppendTaskResource(resource)
	properties.AppendNumRows(in.GetNumRows())
	properties.AppendTaskVersion(in.GetTaskVersion())
	c.appendCollection(properties, in.GetCollectionID())
	return c.createTask(nodeID, in, properties)
}

func (c *cluster) QueryStats(nodeID int64, in *workerpb.QueryJobsRequest) (*workerpb.StatsResults, error) {
	reqProperties := taskcommon.NewProperties(nil)
	reqProperties.AppendClusterID(paramtable.Get().CommonCfg.ClusterPrefix.GetValue())
	reqProperties.AppendTaskID(in.GetTaskIDs()[0])
	reqProperties.AppendType(taskcommon.Stats)
	resp, err := c.queryTask(nodeID, reqProperties)
	if err != nil {
		return nil, err
	}

	resProperties := taskcommon.NewProperties(resp.GetProperties())
	state, err := resProperties.GetTaskState()
	if err != nil {
		return nil, err
	}
	reason := resProperties.GetTaskReason()

	defaultResult := &workerpb.StatsResults{
		Results: []*workerpb.StatsResult{
			{
				TaskID:     in.GetTaskIDs()[0],
				State:      state,
				FailReason: reason,
			},
		},
	}
	payloadResultF := func() (*workerpb.StatsResults, error) {
		result := &workerpb.QueryJobsV2Response{}
		err = proto.Unmarshal(resp.GetPayload(), result)
		if err != nil {
			return nil, err
		}
		return result.GetStatsJobResults(), nil
	}

	switch state {
	case taskcommon.None, taskcommon.Init, taskcommon.Retry:
		return defaultResult, nil
	case taskcommon.InProgress:
		if resp.GetPayload() != nil {
			return payloadResultF()
		}
		return defaultResult, nil

	case taskcommon.Finished, taskcommon.Failed:
		if resp.GetPayload() != nil {
			return payloadResultF()
		}
		mlog.Warn(context.TODO(), "the stats result payload must not be empty",
			mlog.FieldTaskID(in.GetTaskIDs()[0]), mlog.String("state", state.String()))
		panic("the stats result payload must not be empty with Finished/Failed state")
	default:
		panic("should not happen")
	}
}

func (c *cluster) DropStats(nodeID int64, taskID int64) error {
	properties := taskcommon.NewProperties(nil)
	properties.AppendClusterID(paramtable.Get().CommonCfg.ClusterPrefix.GetValue())
	properties.AppendTaskID(taskID)
	properties.AppendType(taskcommon.Stats)
	return c.dropTask(nodeID, properties)
}

func (c *cluster) CreateAnalyze(nodeID int64, in *workerpb.AnalyzeRequest, resource taskcommon.Resource) error {
	properties := taskcommon.NewProperties(nil)
	properties.AppendClusterID(paramtable.Get().CommonCfg.ClusterPrefix.GetValue())
	properties.AppendTaskID(in.GetTaskID())
	properties.AppendType(taskcommon.Analyze)
	properties.AppendTaskSlot(in.GetTaskSlot())
	properties.AppendTaskResource(resource)
	properties.AppendTaskVersion(in.GetVersion())
	c.appendCollection(properties, in.GetCollectionID())
	return c.createTask(nodeID, in, properties)
}

func (c *cluster) QueryAnalyze(nodeID int64, in *workerpb.QueryJobsRequest) (*workerpb.AnalyzeResults, error) {
	reqProperties := taskcommon.NewProperties(nil)
	reqProperties.AppendClusterID(paramtable.Get().CommonCfg.ClusterPrefix.GetValue())
	reqProperties.AppendTaskID(in.GetTaskIDs()[0])
	reqProperties.AppendType(taskcommon.Analyze)
	resp, err := c.queryTask(nodeID, reqProperties)
	if err != nil {
		return nil, err
	}

	resProperties := taskcommon.NewProperties(resp.GetProperties())
	state, err := resProperties.GetTaskState()
	if err != nil {
		return nil, err
	}
	reason := resProperties.GetTaskReason()

	defaultResult := &workerpb.AnalyzeResults{
		Results: []*workerpb.AnalyzeResult{
			{
				TaskID:     in.GetTaskIDs()[0],
				State:      state,
				FailReason: reason,
			},
		},
	}
	payloadResultF := func() (*workerpb.AnalyzeResults, error) {
		result := &workerpb.QueryJobsV2Response{}
		err = proto.Unmarshal(resp.GetPayload(), result)
		if err != nil {
			return nil, err
		}
		return result.GetAnalyzeJobResults(), nil
	}

	switch state {
	case taskcommon.None, taskcommon.Init, taskcommon.Retry:
		return defaultResult, nil
	case taskcommon.InProgress:
		if resp.GetPayload() != nil {
			return payloadResultF()
		}
		return defaultResult, nil
	case taskcommon.Finished, taskcommon.Failed:
		if resp.GetPayload() != nil {
			return payloadResultF()
		}
		mlog.Warn(context.TODO(), "the analyze result payload must not be empty",
			mlog.FieldTaskID(in.GetTaskIDs()[0]), mlog.String("state", state.String()))
		panic("the analyze result payload must not be empty with Finished/Failed state")
	default:
		panic("should not happen")
	}
}

func (c *cluster) DropAnalyze(nodeID int64, taskID int64) error {
	properties := taskcommon.NewProperties(nil)
	properties.AppendClusterID(paramtable.Get().CommonCfg.ClusterPrefix.GetValue())
	properties.AppendTaskID(taskID)
	properties.AppendType(taskcommon.Analyze)
	return c.dropTask(nodeID, properties)
}

func (c *cluster) CreateRefreshExternalCollectionTask(nodeID int64, req *datapb.RefreshExternalCollectionTaskRequest, resource taskcommon.Resource) error {
	timeout := paramtable.Get().DataCoordCfg.RequestTimeoutSeconds.GetAsDuration(time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	cli, err := c.nm.GetClient(nodeID)
	if err != nil {
		mlog.Warn(ctx, "failed to get client", mlog.Err(err))
		return err
	}

	properties := taskcommon.NewProperties(nil)
	properties.AppendClusterID(req.GetClusterID())
	properties.AppendTaskID(req.GetTaskID())
	properties.AppendType(taskcommon.RefreshExternalCollection)
	properties.AppendTaskSlot(1)
	properties.AppendTaskResource(resource)
	c.appendCollection(properties, req.GetCollectionID())

	payload, err := proto.Marshal(req)
	if err != nil {
		mlog.Warn(ctx, "marshal request failed", mlog.Err(err))
		return err
	}

	// Submit task to worker - task will execute asynchronously in worker's goroutine pool
	status, err := cli.CreateTask(ctx, &workerpb.CreateTaskRequest{
		Payload:    payload,
		Properties: properties,
	})
	if err != nil {
		mlog.Warn(ctx, "create refresh-external-collection task failed", mlog.Err(err))
		return err
	}

	if err := merr.Error(status); err != nil {
		mlog.Warn(ctx, "create refresh-external-collection task returned error", mlog.Err(err))
		return err
	}

	return nil
}

func (c *cluster) QueryRefreshExternalCollectionTask(nodeID int64, taskID int64) (*datapb.RefreshExternalCollectionTaskResponse, error) {
	properties := taskcommon.NewProperties(nil)
	properties.AppendClusterID(paramtable.Get().CommonCfg.ClusterPrefix.GetValue())
	properties.AppendTaskID(taskID)
	properties.AppendType(taskcommon.RefreshExternalCollection)

	resp, err := c.queryTask(nodeID, properties)
	if err != nil {
		return nil, err
	}

	resProperties := taskcommon.NewProperties(resp.GetProperties())
	state, err := resProperties.GetTaskState()
	if err != nil {
		return nil, err
	}
	reason := resProperties.GetTaskReason()
	if state != taskcommon.Finished {
		// Only a finished task needs segment results from the payload.
		return &datapb.RefreshExternalCollectionTaskResponse{Status: resp.GetStatus(), State: state, FailReason: reason}, nil
	}

	result := &datapb.RefreshExternalCollectionTaskResponse{}
	if err := proto.Unmarshal(resp.GetPayload(), result); err != nil {
		return nil, err
	}
	// An empty payload decodes to None. Only a finished worker result can
	// supply the segment changes that DataCoord will publish.
	if result.GetState() != taskcommon.Finished {
		return nil, merr.WrapErrServiceInternalMsg("finished refresh task %d has result payload in state %s", taskID, result.GetState())
	}
	result.FailReason = reason
	return result, nil
}

func (c *cluster) DropRefreshExternalCollectionTask(nodeID int64, taskID int64) error {
	properties := taskcommon.NewProperties(nil)
	properties.AppendClusterID(paramtable.Get().CommonCfg.ClusterPrefix.GetValue())
	properties.AppendTaskID(taskID)
	properties.AppendType(taskcommon.RefreshExternalCollection)
	return c.dropTask(nodeID, properties)
}

func (c *cluster) CreateCopySegment(nodeID int64, in *datapb.CopySegmentRequest, collectionID int64, external bool, resource taskcommon.Resource) error {
	properties := taskcommon.NewProperties(nil)
	properties.AppendClusterID(paramtable.Get().CommonCfg.ClusterPrefix.GetValue())
	properties.AppendTaskID(in.GetTaskID())
	taskType := taskcommon.CopySegment
	if external {
		taskType = taskcommon.ExternalCopySegment
	}
	properties.AppendType(taskType)
	properties.AppendTaskSlot(in.GetTaskSlot())
	properties.AppendTaskResource(resource)
	c.appendCollection(properties, collectionID)
	// Query the selected worker, rather than infer capability from a version
	// string. Unknown workers retain the original wire representation.
	if len(in.GetTargetIndexes()) > 0 {
		timeout := paramtable.Get().DataCoordCfg.RequestTimeoutSeconds.GetAsDuration(time.Second)
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		cli, err := c.nm.GetClient(nodeID)
		if err != nil {
			return err
		}
		caps, err := cli.QuerySlot(ctx, &datapb.QuerySlotRequest{})
		if err := merr.CheckRPCCall(caps.GetStatus(), err); err != nil {
			return err
		}
		if !caps.GetCopySegmentSharedIndexes() {
			in = proto.Clone(in).(*datapb.CopySegmentRequest)
			for _, target := range in.GetTargets() {
				target.TargetIndexes = in.GetTargetIndexes()
			}
			in.TargetIndexes = nil
		}
	}
	err := c.createTask(nodeID, in, properties)
	if external {
		return normalizeExternalCopyCreateError(err)
	}
	return err
}

// normalizeExternalCopyCreateError translates the response emitted by workers
// that predate ErrServiceUnimplemented into the typed capability error used by
// current coordinators. The reason check intentionally narrows the legacy code
// 5 match so unrelated ServiceInternal failures remain retryable.
func normalizeExternalCopyCreateError(err error) error {
	if err == nil || errors.Is(err, merr.ErrServiceUnimplemented) {
		return err
	}

	legacyReason := "unrecognized task type '" + taskcommon.ExternalCopySegment + "'"
	if errors.Is(err, merr.ErrServiceInternal) && strings.Contains(err.Error(), legacyReason) {
		return merr.WrapErrServiceUnimplemented(err)
	}
	return err
}

func (c *cluster) QueryCopySegment(nodeID int64, in *datapb.QueryCopySegmentRequest) (*datapb.QueryCopySegmentResponse, error) {
	reqProperties := taskcommon.NewProperties(nil)
	reqProperties.AppendClusterID(paramtable.Get().CommonCfg.ClusterPrefix.GetValue())
	reqProperties.AppendTaskID(in.GetTaskID())
	reqProperties.AppendType(taskcommon.CopySegment)
	reqProperties.AppendTaskVersion(in.GetTaskVersion())
	resp, err := c.queryTask(nodeID, reqProperties)
	if err != nil {
		return nil, err
	}

	resProperties := taskcommon.NewProperties(resp.GetProperties())
	state, err := resProperties.GetTaskState()
	if err != nil {
		return nil, err
	}
	result := &datapb.QueryCopySegmentResponse{
		TaskVersion: resProperties.GetTaskVersion(),
		State:       taskcommon.ToCopySegmentState(state),
		Reason:      resProperties.GetTaskReason(),
	}
	if state == taskcommon.None || state == taskcommon.Init || state == taskcommon.Retry {
		return result, nil
	}
	if len(resp.GetPayload()) == 0 {
		if state == taskcommon.Finished {
			return nil, merr.WrapErrServiceInternalMsg("completed copy task %d on node %d is missing its result", in.GetTaskID(), nodeID)
		}
		// A legacy worker may report a failure reason without a typed status.
		return result, nil
	}
	version := result.TaskVersion
	if err := proto.Unmarshal(resp.GetPayload(), result); err != nil {
		return nil, merr.Wrapf(err, "decode copy task %d on node %d", in.GetTaskID(), nodeID)
	}
	// Never lose a positive fence when only the envelope carries it. A
	// contradictory reply must be re-polled before any result is installed.
	if result.TaskVersion == 0 {
		result.TaskVersion = version
	} else if version > 0 && result.TaskVersion != version {
		return nil, merr.WrapErrServiceInternalMsg("copy task %d has conflicting versions %d and %d", in.GetTaskID(), version, result.TaskVersion)
	}
	return result, nil
}

func (c *cluster) DropCopySegment(nodeID int64, taskID int64) error {
	return c.DropCopySegmentAttempt(nodeID, &datapb.DropCopySegmentRequest{TaskID: taskID})
}

func (c *cluster) DropCopySegmentAttempt(nodeID int64, in *datapb.DropCopySegmentRequest) error {
	properties := taskcommon.NewProperties(nil)
	properties.AppendClusterID(paramtable.Get().CommonCfg.ClusterPrefix.GetValue())
	properties.AppendTaskID(in.GetTaskID())
	properties.AppendTaskVersion(in.GetTaskVersion())
	properties.AppendType(taskcommon.CopySegment)
	return c.dropTask(nodeID, properties)
}

func pkindexCompactionProperties(taskID int64) taskcommon.Properties {
	properties := taskcommon.NewProperties(nil)
	properties.AppendClusterID(paramtable.Get().CommonCfg.ClusterPrefix.GetValue())
	properties.AppendTaskID(taskID)
	properties.AppendType(taskcommon.PKIndexCompaction)
	return properties
}

func (c *cluster) CreatePKIndexCompaction(nodeID int64, in *pkindexpb.CompactionRequest, slot int64, resource taskcommon.Resource) error {
	properties := pkindexCompactionProperties(in.GetTaskId())
	properties.AppendTaskSlot(slot)
	properties.AppendCollectionID(in.GetCollectionId())
	properties.AppendTaskResource(resource)
	if err := c.createTask(nodeID, in, properties); err != nil {
		return merr.Wrapf(err, "create pkindex compaction %d on node %d", in.GetTaskId(), nodeID)
	}
	return nil
}

func (c *cluster) QueryPKIndexCompaction(nodeID int64, taskID int64) (*pkindexpb.CompactionResult, taskcommon.State, string, error) {
	resp, err := c.queryTask(nodeID, pkindexCompactionProperties(taskID))
	if err != nil {
		return nil, taskcommon.None, "", merr.Wrapf(err, "query pkindex compaction %d on node %d", taskID, nodeID)
	}
	resProperties := taskcommon.NewProperties(resp.GetProperties())
	state, err := resProperties.GetTaskState()
	if err != nil {
		return nil, taskcommon.None, "", merr.Wrapf(err, "query pkindex compaction %d on node %d", taskID, nodeID)
	}
	if (state == taskcommon.Finished || state == taskcommon.Failed) && len(resp.GetPayload()) == 0 {
		return nil, taskcommon.None, "", merr.WrapErrServiceInternalMsg("pkindex compaction %d on node %d: %s state without payload", taskID, nodeID, state.String())
	}
	result := &pkindexpb.CompactionResult{}
	if err := proto.Unmarshal(resp.GetPayload(), result); err != nil {
		return nil, taskcommon.None, "", merr.WrapErrServiceInternalErr(err, "unmarshal the result of pkindex compaction %d on node %d", taskID, nodeID)
	}
	return result, state, resProperties.GetTaskReason(), nil
}

func (c *cluster) DropPKIndexCompaction(nodeID int64, taskID int64) error {
	if err := c.dropTask(nodeID, pkindexCompactionProperties(taskID)); err != nil {
		return merr.Wrapf(err, "drop pkindex compaction %d on node %d", taskID, nodeID)
	}
	return nil
}

func pkUniqueProperties(taskType taskcommon.Type, taskID int64) taskcommon.Properties {
	properties := taskcommon.NewProperties(nil)
	properties.AppendClusterID(paramtable.Get().CommonCfg.ClusterPrefix.GetValue())
	properties.AppendTaskID(taskID)
	properties.AppendType(taskType)
	return properties
}

func (c *cluster) createPKUniqueTask(
	nodeID int64,
	taskType taskcommon.Type,
	in proto.Message,
	taskID, collectionID, runID, slot int64,
	resource taskcommon.Resource,
) error {
	if slot <= 0 {
		return merr.WrapErrServiceInternalMsg("%s task %d requires positive task_slot, got %d", taskType, taskID, slot)
	}
	properties := pkUniqueProperties(taskType, taskID)
	properties.AppendTaskSlot(slot)
	properties.AppendTaskVersion(runID)
	properties.AppendTaskResource(resource)
	c.appendCollection(properties, collectionID)
	if err := c.createTask(nodeID, in, properties); err != nil {
		return merr.Wrapf(err, "create %s %d on node %d", taskType, taskID, nodeID)
	}
	return nil
}

// isHummerTaskMissingErr recognizes Hummer's RPC error replies when a task is
// unknown or already deleted, so QueryPK* normalizes them to taskcommon.None
// identically to a direct DataNode.
func isHummerTaskMissingErr(err error, taskID int64) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, fmt.Sprintf("task '%d' not found", taskID)) ||
		strings.Contains(msg, fmt.Sprintf("task '%d' deleted", taskID))
}

func queryPKUniqueTask[T proto.Message](
	c *cluster,
	nodeID int64,
	taskType taskcommon.Type,
	taskID int64,
	newResult func() T,
) (T, taskcommon.State, string, error) {
	var zero T
	resp, err := c.queryTask(nodeID, pkUniqueProperties(taskType, taskID))
	if err != nil {
		if isHummerTaskMissingErr(err, taskID) {
			return zero, taskcommon.None, err.Error(), nil
		}
		return zero, taskcommon.None, "", merr.Wrapf(err, "query %s %d on node %d", taskType, taskID, nodeID)
	}
	resProperties := taskcommon.NewProperties(resp.GetProperties())
	state, err := resProperties.GetTaskState()
	if err != nil {
		return zero, taskcommon.None, "", merr.Wrapf(err, "query %s %d on node %d", taskType, taskID, nodeID)
	}
	reason := resProperties.GetTaskReason()
	switch state {
	case taskcommon.None, taskcommon.Init, taskcommon.Retry:
		return zero, state, reason, nil
	case taskcommon.InProgress:
		result := newResult()
		if len(resp.GetPayload()) > 0 {
			if err := proto.Unmarshal(resp.GetPayload(), result); err != nil {
				return zero, taskcommon.None, "", merr.WrapErrServiceInternalErr(err, "unmarshal the progress of %s %d on node %d", taskType, taskID, nodeID)
			}
		}
		return result, state, reason, nil
	case taskcommon.Finished:
		if len(resp.GetPayload()) == 0 {
			return zero, taskcommon.None, "", merr.WrapErrServiceInternalMsg("%s %d on node %d: %s state without payload", taskType, taskID, nodeID, state.String())
		}
		result := newResult()
		if err := proto.Unmarshal(resp.GetPayload(), result); err != nil {
			return zero, taskcommon.None, "", merr.WrapErrServiceInternalErr(err, "unmarshal the result of %s %d on node %d", taskType, taskID, nodeID)
		}
		return result, state, reason, nil
	case taskcommon.Failed:
		// Hummer strips ResultPayload before etcd persistence and only restores
		// Finished payloads after restart, so a Failed reply may have an empty
		// payload. Surface (nil, Failed, reason, nil) so the caller can rotate
		// attempt_task_id instead of poll-looping forever.
		if len(resp.GetPayload()) == 0 {
			return zero, taskcommon.Failed, reason, nil
		}
		result := newResult()
		if err := proto.Unmarshal(resp.GetPayload(), result); err != nil {
			return zero, taskcommon.None, "", merr.WrapErrServiceInternalErr(err, "unmarshal the failed result of %s %d on node %d", taskType, taskID, nodeID)
		}
		return result, state, reason, nil
	default:
		return zero, state, reason, nil
	}
}

func (c *cluster) dropPKUniqueTask(nodeID int64, taskType taskcommon.Type, taskID int64) error {
	if err := c.dropTask(nodeID, pkUniqueProperties(taskType, taskID)); err != nil {
		return merr.Wrapf(err, "drop %s %d on node %d", taskType, taskID, nodeID)
	}
	return nil
}

func (c *cluster) CreatePKScanSort(nodeID int64, in *pkindexpb.PKScanSortRequest, slot int64, resource taskcommon.Resource) error {
	return c.createPKUniqueTask(nodeID, taskcommon.PKScanSort, in, in.GetTaskId(), in.GetCollectionId(), in.GetRunId(), slot, resource)
}

func (c *cluster) QueryPKScanSort(nodeID int64, taskID int64) (*pkindexpb.PKScanSortResult, taskcommon.State, string, error) {
	return queryPKUniqueTask(c, nodeID, taskcommon.PKScanSort, taskID, func() *pkindexpb.PKScanSortResult {
		return &pkindexpb.PKScanSortResult{}
	})
}

func (c *cluster) DropPKScanSort(nodeID int64, taskID int64) error {
	return c.dropPKUniqueTask(nodeID, taskcommon.PKScanSort, taskID)
}

func (c *cluster) CreatePKPlanSplit(nodeID int64, in *pkindexpb.PKPlanSplitRequest, runID, slot int64, resource taskcommon.Resource) error {
	return c.createPKUniqueTask(nodeID, taskcommon.PKPlanSplit, in, in.GetTaskId(), in.GetCollectionId(), runID, slot, resource)
}

func (c *cluster) QueryPKPlanSplit(nodeID int64, taskID int64) (*pkindexpb.PKPlanSplitResult, taskcommon.State, string, error) {
	return queryPKUniqueTask(c, nodeID, taskcommon.PKPlanSplit, taskID, func() *pkindexpb.PKPlanSplitResult {
		return &pkindexpb.PKPlanSplitResult{}
	})
}

func (c *cluster) DropPKPlanSplit(nodeID int64, taskID int64) error {
	return c.dropPKUniqueTask(nodeID, taskcommon.PKPlanSplit, taskID)
}

func (c *cluster) CreatePKRangeMerge(nodeID int64, in *pkindexpb.PKRangeMergeRequest, slot int64, resource taskcommon.Resource) error {
	return c.createPKUniqueTask(nodeID, taskcommon.PKRangeMerge, in, in.GetTaskId(), in.GetCollectionId(), in.GetRunId(), slot, resource)
}

func (c *cluster) QueryPKRangeMerge(nodeID int64, taskID int64) (*pkindexpb.PKRangeMergeResult, taskcommon.State, string, error) {
	return queryPKUniqueTask(c, nodeID, taskcommon.PKRangeMerge, taskID, func() *pkindexpb.PKRangeMergeResult {
		return &pkindexpb.PKRangeMergeResult{}
	})
}

func (c *cluster) DropPKRangeMerge(nodeID int64, taskID int64) error {
	return c.dropPKUniqueTask(nodeID, taskcommon.PKRangeMerge, taskID)
}

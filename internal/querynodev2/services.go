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

package querynodev2

import (
	"context"
	"reflect"
	"sync"
	"time"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/featureusage"
	"github.com/milvus-io/milvus/internal/querynodev2/tasks"
	"github.com/milvus-io/milvus/internal/util/analyzer"
	"github.com/milvus-io/milvus/internal/util/fileresource"
	"github.com/milvus-io/milvus/internal/util/materialize"
	"github.com/milvus-io/milvus/internal/util/searchutil/scheduler"
	"github.com/milvus-io/milvus/internal/util/textmatch"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metricsinfo"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// GetComponentStates returns information about whether the node is healthy
func (node *QueryNode) GetComponentStates(ctx context.Context, req *milvuspb.GetComponentStatesRequest) (*milvuspb.ComponentStates, error) {
	stats := &milvuspb.ComponentStates{
		Status: merr.Success(),
	}

	code := node.lifetime.GetState()
	nodeID := common.NotRegisteredID

	if node.session != nil && node.session.Registered() {
		nodeID = node.GetNodeID()
	}
	mlog.Debug(ctx, "QueryNode current state", mlog.Int64("NodeID", nodeID), mlog.String("StateCode", code.String()))

	info := &milvuspb.ComponentInfo{
		NodeID:    nodeID,
		Role:      typeutil.QueryNodeRole,
		StateCode: code,
	}
	stats.State = info
	return stats, nil
}

// GetTimeTickChannel returns the time tick channel
// TimeTickChannel contains many time tick messages, which will be sent by query nodes
func (node *QueryNode) GetTimeTickChannel(ctx context.Context, req *internalpb.GetTimeTickChannelRequest) (*milvuspb.StringResponse, error) {
	return &milvuspb.StringResponse{
		Status: merr.Success(),
		Value:  paramtable.Get().CommonCfg.QueryCoordTimeTick.GetValue(),
	}, nil
}

// GetStatisticsChannel returns the statistics channel
// Statistics channel contains statistics infos of query nodes, such as segment infos, memory infos
func (node *QueryNode) GetStatisticsChannel(ctx context.Context, req *internalpb.GetStatisticsChannelRequest) (*milvuspb.StringResponse, error) {
	return &milvuspb.StringResponse{
		Status: merr.Success(),
	}, nil
}

// ShowConfigurations returns the configurations of queryNode matching req.Pattern
func (node *QueryNode) ShowConfigurations(ctx context.Context, req *internalpb.ShowConfigurationsRequest) (*internalpb.ShowConfigurationsResponse, error) {
	if err := node.lifetime.Add(merr.IsHealthy); err != nil {
		mlog.Warn(ctx, "QueryNode.ShowConfigurations failed",
			mlog.Int64("nodeId", node.GetNodeID()),
			mlog.String("req", req.Pattern),
			mlog.Err(err))

		return &internalpb.ShowConfigurationsResponse{
			Status:        merr.Status(err),
			Configuations: nil,
		}, nil
	}
	defer node.lifetime.Done()

	configList := make([]*commonpb.KeyValuePair, 0)
	for key, value := range paramtable.Get().GetComponentConfigurations("querynode", req.Pattern) {
		configList = append(configList,
			&commonpb.KeyValuePair{
				Key:   key,
				Value: value,
			})
	}

	return &internalpb.ShowConfigurationsResponse{
		Status:        merr.Success(),
		Configuations: configList,
	}, nil
}

// GetFeatureUsage returns this QueryNode's view: the node-level configuration
// switches in effect (config group). No counter is owned by the QueryNode role
// today: the execution features of a request, two-stage search and segment
// pruning included, travel back on its results as feature_bits and are counted
// by the Proxy, which also counts run_analyzer.
func (node *QueryNode) GetFeatureUsage(ctx context.Context, req *internalpb.GetFeatureUsageRequest) (*internalpb.GetFeatureUsageResponse, error) {
	if err := merr.CheckHealthy(node.lifetime.GetState()); err != nil {
		return &internalpb.GetFeatureUsageResponse{Status: merr.Status(err)}, nil
	}
	entries := queryNodeConfigEntries()
	entries = append(entries, featureusage.SnapshotFor(featureusage.RoleQueryNode)...)
	return &internalpb.GetFeatureUsageResponse{
		Status:        merr.Success(),
		Role:          typeutil.QueryNodeRole,
		NodeId:        node.GetNodeID(),
		NodeStartTime: paramtable.GetCreateTime().Unix(),
		CollectedAt:   time.Now().Unix(),
		Entries:       entries,
	}, nil
}

// queryNodeConfigEntries reports the boolean QueryNode configuration items that
// switch a capability on or off, as key=true/false. Only booleans: the value is
// then drawn from a closed set and cannot carry an operator string.
func queryNodeConfigEntries() []*internalpb.FeatureEntry {
	items := queryNodeConfigItems()
	entries := make([]*internalpb.FeatureEntry, 0, len(items))
	for _, item := range items {
		value, ok := startConfigValues.Load(item.Key)
		if !ok {
			// Refreshable, or no start snapshot (a test): the live value is
			// the one in effect.
			value = item.GetAsBool()
		}
		entries = append(entries, featureusage.BoolConfigEntry(item.Key, value.(bool)))
	}
	return entries
}

func queryNodeConfigItems() []*paramtable.ParamItem {
	cfg := &paramtable.Get().QueryNodeCfg
	return []*paramtable.ParamItem{
		&cfg.EnableDisk,
		&cfg.EnableInterminSegmentIndex,
		&cfg.TieredEvictionEnabled,
		&cfg.TieredBackgroundEvictionEnabled,
		&cfg.MultipleChunkedEnable,
		&cfg.EnableGeometryCache,
		&cfg.EnableGISSplitFusion,
		&cfg.MmapVectorField,
		&cfg.MmapVectorIndex,
		&cfg.MmapScalarField,
		&cfg.MmapScalarIndex,
		&cfg.GrowingMmapEnabled,
		&cfg.MmapJSONStats,
		&cfg.ExprResCacheEnabled,
		&cfg.EnableSegmentPrune,
		&cfg.EnableSegmentFilter,
		&cfg.SkipGrowingSegmentBF,
		&cfg.EnableResultZeroCopy,
		&cfg.PreferFieldDataWhenIndexHasRawData,
		&cfg.IDFPreload,
	}
}

// startConfigValues holds, for the non-refreshable items above, the value the
// node started with: the config manager serves the current value, but a
// non-refreshable item keeps its start value until a restart, and the report
// describes what the node runs with.
var startConfigValues sync.Map

// captureStartConfig takes that snapshot. It runs once, at init, before any
// report can be served; the refreshable tag is read from the config struct
// so the list of items here never has to say which are which.
func captureStartConfig() {
	cfg := &paramtable.Get().QueryNodeCfg
	refreshable := make(map[*paramtable.ParamItem]bool)
	v := reflect.ValueOf(cfg).Elem()
	for i := 0; i < v.NumField(); i++ {
		if f := v.Field(i); f.CanAddr() && f.Type() == reflect.TypeOf(paramtable.ParamItem{}) {
			refreshable[f.Addr().Interface().(*paramtable.ParamItem)] = v.Type().Field(i).Tag.Get("refreshable") != "false"
		}
	}
	for _, item := range queryNodeConfigItems() {
		if !refreshable[item] {
			startConfigValues.Store(item.Key, item.GetAsBool())
		}
	}
}

// GetMetrics return system infos of the query node, such as total memory, memory usage, cpu usage ...
func (node *QueryNode) GetMetrics(ctx context.Context, req *milvuspb.GetMetricsRequest) (*milvuspb.GetMetricsResponse, error) {
	if err := node.lifetime.Add(merr.IsHealthy); err != nil {
		mlog.Warn(ctx, "QueryNode.GetMetrics failed",
			mlog.Int64("nodeId", node.GetNodeID()),
			mlog.String("req", req.Request),
			mlog.Err(err))

		return &milvuspb.GetMetricsResponse{
			Status:   merr.Status(err),
			Response: "",
		}, nil
	}
	defer node.lifetime.Done()

	resp := &milvuspb.GetMetricsResponse{
		Status:        merr.Success(),
		ComponentName: metricsinfo.ConstructComponentName(typeutil.QueryNodeRole, paramtable.GetNodeID()),
	}

	ret, err := node.metricsRequest.ExecuteMetricsRequest(ctx, req)
	if err != nil {
		resp.Status = merr.Status(err)
		return resp, nil
	}

	resp.Response = ret
	return resp, nil
}

func (node *QueryNode) runAnalyzer(req *querypb.RunAnalyzerRequest) ([]*milvuspb.AnalyzerResult, error) {
	tokenizer, err := analyzer.NewAnalyzer(req.GetAnalyzerParams(), `{"check_file_access":true}`)
	if err != nil {
		return nil, err
	}

	defer tokenizer.Destroy()

	results := make([]*milvuspb.AnalyzerResult, len(req.GetPlaceholder()))
	for i, text := range req.GetPlaceholder() {
		stream, err := tokenizer.NewTokenStream(string(text))
		if err != nil {
			return nil, err
		}

		results[i] = &milvuspb.AnalyzerResult{
			Tokens: make([]*milvuspb.AnalyzerToken, 0),
		}

		for stream.Advance() {
			var token *milvuspb.AnalyzerToken
			if req.GetWithDetail() {
				token = stream.DetailedToken()
			} else {
				token = &milvuspb.AnalyzerToken{Token: stream.Token()}
			}

			if req.GetWithHash() {
				token.Hash = typeutil.HashString2LessUint32(token.GetToken())
			}
			results[i].Tokens = append(results[i].Tokens, token)
		}
		stream.Destroy()
	}
	return results, nil
}

func (node *QueryNode) RunAnalyzer(ctx context.Context, req *querypb.RunAnalyzerRequest) (*milvuspb.RunAnalyzerResponse, error) {
	// check node healthy
	if err := node.lifetime.Add(merr.IsHealthy); err != nil {
		return &milvuspb.RunAnalyzerResponse{
			Status: merr.Status(err),
		}, nil
	}
	defer node.lifetime.Done()

	// build and run analyzer by analyzer params
	// if channel not set
	if req.GetChannel() == "" {
		result, err := node.runAnalyzer(req)
		return &milvuspb.RunAnalyzerResponse{
			Status:  merr.Status(err),
			Results: result,
		}, nil
	}

	return &milvuspb.RunAnalyzerResponse{
		Status: merr.Status(merr.Wrap(merr.ErrServiceUnimplemented, "delegator RunAnalyzer is no longer supported")),
	}, nil
}

func (node *QueryNode) SyncFileResource(ctx context.Context, req *internalpb.SyncFileResourceRequest) (*commonpb.Status, error) {
	log := mlog.With(mlog.Uint64("version", req.GetVersion()))
	log.Info(ctx, "sync file resource")

	if err := node.lifetime.Add(merr.IsHealthy); err != nil {
		log.Warn(ctx, "failed to sync file resource, QueryNode is not healthy")
		return merr.Status(err), nil
	}
	defer node.lifetime.Done()

	err := fileresource.Sync(context.TODO(), req.GetVersion(), req.GetResources())
	if err != nil {
		return merr.Status(err), nil
	}
	return merr.Success(), nil
}

func (node *QueryNode) ClearReadTaskQueue(ctx context.Context, req *internalpb.ClearReadTaskQueueRequest) (*internalpb.ClearReadTaskQueueResponse, error) {
	resp := &internalpb.ClearReadTaskQueueResponse{Status: merr.Success()}
	if err := node.lifetime.Add(merr.IsHealthy); err != nil {
		resp.Status = merr.Status(err)
		return resp, nil
	}
	defer node.lifetime.Done()

	filter, err := queryNodeReadTaskFilter(req.GetTaskType())
	if err != nil {
		resp.Status = merr.Status(err)
		return resp, nil
	}
	result, err := node.scheduler.ClearQueued(ctx, filter, req.GetReason())
	if err != nil {
		resp.Status = merr.Status(err)
		return resp, nil
	}

	resp.QuerynodeQueuedCleared = result.QueuedCleared
	resp.QueuedNqCleared = result.QueuedNQCleared
	resp.Results = append(resp.Results, &internalpb.ClearReadTaskQueueComponentResult{
		Status:          merr.Success(),
		Role:            typeutil.QueryNodeRole,
		NodeID:          node.GetNodeID(),
		QueuedCleared:   result.QueuedCleared,
		QueuedNqCleared: result.QueuedNQCleared,
	})
	mlog.Info(ctx, "cleared querynode read task queue",
		mlog.String("taskType", req.GetTaskType()),
		mlog.String("reason", req.GetReason()),
		mlog.Int64("queuedCleared", result.QueuedCleared),
		mlog.Int64("queuedNQCleared", result.QueuedNQCleared))
	return resp, nil
}

func queryNodeReadTaskFilter(taskType string) (scheduler.TaskFilter, error) {
	switch taskType {
	case "", "all":
		return nil, nil
	case "search":
		return func(task scheduler.Task) bool {
			_, ok := task.(*tasks.SearchTask)
			return ok
		}, nil
	case "query":
		return func(task scheduler.Task) bool {
			_, ok := task.(*tasks.QueryTask)
			return ok
		}, nil
	case "query_stream":
		return func(scheduler.Task) bool { return false }, nil
	default:
		return nil, merr.WrapErrParameterInvalidMsg("unsupported task_type %q", taskType)
	}
}

func (node *QueryNode) ComputePhraseMatchSlop(ctx context.Context, req *querypb.ComputePhraseMatchSlopRequest) (*querypb.ComputePhraseMatchSlopResponse, error) {
	// check node healthy
	if err := node.lifetime.Add(merr.IsHealthy); err != nil {
		return &querypb.ComputePhraseMatchSlopResponse{
			Status: merr.Status(err),
		}, nil
	}
	defer node.lifetime.Done()

	return node.computePhraseMatchSlopByParams(req)
}

func (node *QueryNode) computePhraseMatchSlopByParams(req *querypb.ComputePhraseMatchSlopRequest) (*querypb.ComputePhraseMatchSlopResponse, error) {
	query := req.GetQueryText()
	datas := req.GetDataTexts()

	if query == "" || len(datas) == 0 {
		return &querypb.ComputePhraseMatchSlopResponse{
			Status: merr.Success(), // Empty result
		}, nil
	}

	isMatches := make([]bool, len(datas))
	slops := make([]int64, len(datas))

	for i, data := range datas {
		slop, err := textmatch.ComputePhraseMatchSlop(req.GetAnalyzerParams(), query, data)
		if err != nil {
			isMatches[i] = false
			slops[i] = -1
		} else {
			isMatches[i] = true
			slops[i] = int64(slop)
		}
	}

	return &querypb.ComputePhraseMatchSlopResponse{
		Status:  merr.Success(),
		IsMatch: isMatches,
		Slops:   slops,
	}, nil
}

func (node *QueryNode) WatchDmChannels(ctx context.Context, req *querypb.WatchDmChannelsRequest) (*commonpb.Status, error) {
	return merr.Status(merr.Wrap(merr.ErrServiceUnimplemented, "WatchDmChannels")), nil
}

func (node *QueryNode) UnsubDmChannel(ctx context.Context, req *querypb.UnsubDmChannelRequest) (*commonpb.Status, error) {
	return merr.Status(merr.Wrap(merr.ErrServiceUnimplemented, "UnsubDmChannel")), nil
}

func (node *QueryNode) LoadPartitions(ctx context.Context, req *querypb.LoadPartitionsRequest) (*commonpb.Status, error) {
	return merr.Status(merr.Wrap(merr.ErrServiceUnimplemented, "LoadPartitions")), nil
}

func (node *QueryNode) LoadSegments(ctx context.Context, req *querypb.LoadSegmentsRequest) (*commonpb.Status, error) {
	return merr.Status(merr.Wrap(merr.ErrServiceUnimplemented, "LoadSegments")), nil
}

func (node *QueryNode) UpdateSchema(ctx context.Context, req *querypb.UpdateSchemaRequest) (*commonpb.Status, error) {
	return merr.Status(merr.Wrap(merr.ErrServiceUnimplemented, "UpdateSchema")), nil
}

func (node *QueryNode) ReleaseCollection(ctx context.Context, in *querypb.ReleaseCollectionRequest) (*commonpb.Status, error) {
	return merr.Status(merr.Wrap(merr.ErrServiceUnimplemented, "ReleaseCollection")), nil
}

func (node *QueryNode) ReleasePartitions(ctx context.Context, req *querypb.ReleasePartitionsRequest) (*commonpb.Status, error) {
	return merr.Status(merr.Wrap(merr.ErrServiceUnimplemented, "ReleasePartitions")), nil
}

func (node *QueryNode) ReleaseSegments(ctx context.Context, req *querypb.ReleaseSegmentsRequest) (*commonpb.Status, error) {
	return merr.Status(merr.Wrap(merr.ErrServiceUnimplemented, "ReleaseSegments")), nil
}

func (node *QueryNode) GetSegmentInfo(ctx context.Context, in *querypb.GetSegmentInfoRequest) (*querypb.GetSegmentInfoResponse, error) {
	return &querypb.GetSegmentInfoResponse{Status: merr.Status(merr.Wrap(merr.ErrServiceUnimplemented, "GetSegmentInfo"))}, nil
}

func (node *QueryNode) GetStatistics(ctx context.Context, req *querypb.GetStatisticsRequest) (*internalpb.GetStatisticsResponse, error) {
	return &internalpb.GetStatisticsResponse{Status: merr.Status(merr.Wrap(merr.ErrServiceUnimplemented, "GetStatistics"))}, nil
}

func (node *QueryNode) SearchSegments(ctx context.Context, req *querypb.SearchRequest) (*internalpb.SearchResults, error) {
	return &internalpb.SearchResults{Status: merr.Status(merr.Wrap(merr.ErrServiceUnimplemented, "SearchSegments"))}, nil
}

func (node *QueryNode) Search(ctx context.Context, req *querypb.SearchRequest) (*internalpb.SearchResults, error) {
	return &internalpb.SearchResults{Status: merr.Status(merr.Wrap(merr.ErrServiceUnimplemented, "Search"))}, nil
}

func (node *QueryNode) QuerySegments(ctx context.Context, req *querypb.QueryRequest) (*internalpb.RetrieveResults, error) {
	return &internalpb.RetrieveResults{Status: merr.Status(merr.Wrap(merr.ErrServiceUnimplemented, "QuerySegments"))}, nil
}

func (node *QueryNode) Materialize(ctx context.Context, req *querypb.QueryRequest) (*internalpb.MaterializeResults, error) {
	return &internalpb.MaterializeResults{Header: &internalpb.MaterializeHeader{Status: merr.Status(merr.Wrap(merr.ErrServiceUnimplemented, "Materialize")), FormatVersion: materialize.FormatVersion}}, nil
}

func (node *QueryNode) MaterializeSegments(ctx context.Context, req *querypb.QueryRequest) (*internalpb.MaterializeResults, error) {
	return &internalpb.MaterializeResults{Header: &internalpb.MaterializeHeader{Status: merr.Status(merr.Wrap(merr.ErrServiceUnimplemented, "MaterializeSegments")), FormatVersion: materialize.FormatVersion}}, nil
}

func (node *QueryNode) Query(ctx context.Context, req *querypb.QueryRequest) (*internalpb.RetrieveResults, error) {
	return &internalpb.RetrieveResults{Status: merr.Status(merr.Wrap(merr.ErrServiceUnimplemented, "Query"))}, nil
}

func (node *QueryNode) QueryStream(req *querypb.QueryRequest, srv querypb.QueryNode_QueryStreamServer) error {
	return srv.Send(&internalpb.RetrieveResults{Status: merr.Status(merr.Wrap(merr.ErrServiceUnimplemented, "QueryStream"))})
}

func (node *QueryNode) QueryStreamSegments(req *querypb.QueryRequest, srv querypb.QueryNode_QueryStreamSegmentsServer) error {
	return srv.Send(&internalpb.RetrieveResults{Status: merr.Status(merr.Wrap(merr.ErrServiceUnimplemented, "QueryStreamSegments"))})
}

func (node *QueryNode) SyncReplicaSegments(ctx context.Context, req *querypb.SyncReplicaSegmentsRequest) (*commonpb.Status, error) {
	return merr.Status(merr.Wrap(merr.ErrServiceUnimplemented, "SyncReplicaSegments")), nil
}

func (node *QueryNode) GetDataDistribution(ctx context.Context, req *querypb.GetDataDistributionRequest) (*querypb.GetDataDistributionResponse, error) {
	return &querypb.GetDataDistributionResponse{Status: merr.Status(merr.Wrap(merr.ErrServiceUnimplemented, "GetDataDistribution"))}, nil
}

func (node *QueryNode) SyncDistribution(ctx context.Context, req *querypb.SyncDistributionRequest) (*commonpb.Status, error) {
	return merr.Status(merr.Wrap(merr.ErrServiceUnimplemented, "SyncDistribution")), nil
}

func (node *QueryNode) Delete(ctx context.Context, req *querypb.DeleteRequest) (*commonpb.Status, error) {
	return merr.Status(merr.Wrap(merr.ErrServiceUnimplemented, "Delete")), nil
}

func (node *QueryNode) DeleteBatch(ctx context.Context, req *querypb.DeleteBatchRequest) (*querypb.DeleteBatchResponse, error) {
	return &querypb.DeleteBatchResponse{Status: merr.Status(merr.Wrap(merr.ErrServiceUnimplemented, "DeleteBatch"))}, nil
}

func (node *QueryNode) ValidateAnalyzer(ctx context.Context, req *querypb.ValidateAnalyzerRequest) (*querypb.ValidateAnalyzerResponse, error) {
	return &querypb.ValidateAnalyzerResponse{Status: merr.Status(merr.Wrap(merr.ErrServiceUnimplemented, "ValidateAnalyzer"))}, nil
}

func (node *QueryNode) UpdateIndex(ctx context.Context, req *querypb.UpdateIndexRequest) (*commonpb.Status, error) {
	return merr.Status(merr.Wrap(merr.ErrServiceUnimplemented, "UpdateIndex")), nil
}

func (node *QueryNode) GetHighlight(ctx context.Context, req *querypb.GetHighlightRequest) (*querypb.GetHighlightResponse, error) {
	return &querypb.GetHighlightResponse{Status: merr.Status(merr.Wrap(merr.ErrServiceUnimplemented, "GetHighlight"))}, nil
}

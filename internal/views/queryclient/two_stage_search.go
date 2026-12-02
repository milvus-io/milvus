package queryclient

import (
	"context"
	"strconv"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/featureusage"
	"github.com/milvus-io/milvus/internal/util/querymeter"
	"github.com/milvus-io/milvus/internal/util/searchutil/optimizers"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/extension"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

const collectionIndexMetaCacheTTL = 2 * time.Second

type cachedCollectionIndexMeta struct {
	mu              sync.Mutex
	expiresAt       time.Time
	fieldIndexTypes map[int64]string
	fieldVectorDims map[int64]int64
}

func (s *shardViewQueryClient) resolveCollectionIndexMeta(ctx context.Context, collectionID int64) (map[int64]string, map[int64]int64) {
	if collectionID == 0 || s.loadChecks == nil || s.loadChecks.client == nil {
		return nil, nil
	}
	val, _ := s.indexMetaCache.LoadOrStore(collectionID, &cachedCollectionIndexMeta{})
	entry := val.(*cachedCollectionIndexMeta)
	entry.mu.Lock()
	defer entry.mu.Unlock()
	now := time.Now()
	if entry.fieldIndexTypes != nil && now.Before(entry.expiresAt) {
		return entry.fieldIndexTypes, entry.fieldVectorDims
	}
	loadInfo, err := s.loadChecks.client.GetQueryViewLoadInfo(ctx, &querypb.GetQueryViewLoadInfoRequest{CollectionID: collectionID})
	if merr.CheckRPCCall(loadInfo, err) != nil {
		return entry.fieldIndexTypes, entry.fieldVectorDims
	}
	types := make(map[int64]string, len(loadInfo.GetIndexInfoList()))
	dims := make(map[int64]int64, len(loadInfo.GetIndexInfoList()))
	for _, idx := range loadInfo.GetIndexInfoList() {
		if idx == nil {
			continue
		}
		idxType := common.GetIndexType(idx.GetIndexParams())
		if idxType == "" {
			idxType = "SCALAR_INDEX"
		}
		types[idx.GetFieldID()] = idxType
		for _, kv := range idx.GetTypeParams() {
			if kv.GetKey() == common.DimKey {
				if d, parseErr := strconv.ParseInt(kv.GetValue(), 10, 64); parseErr == nil && d > 0 {
					dims[idx.GetFieldID()] = d
				}
			}
		}
	}
	entry.fieldIndexTypes = types
	entry.fieldVectorDims = dims
	entry.expiresAt = now.Add(collectionIndexMetaCacheTTL)
	return types, dims
}

func estimatePlanSealedSegments(plan *viewpb.QueryPlan, info *viewpb.SearchOptimizationInfo) int {
	if info != nil && info.GetSealedSegmentCount() > 0 {
		return int(info.GetSealedSegmentCount())
	}
	total := 0
	for _, wn := range plan.GetWorkNodes() {
		if wn.GetQueryNode() != nil {
			total += len(wn.GetSegmentSelection().GetSegmentIds())
		}
	}
	return max(1, total)
}

// A new value is constructed for every shard attempt. Only successful ANN
// responses enter reduction; filter counts never enter the search reducer.
type twoStageSearch struct {
	options   *viewpb.SearchExecutionOptions
	filters   map[int64]*internalpb.SearchResults
	completed bool
}

func (s *shardViewQueryClient) prepareTwoStageSearch(ctx context.Context, response *viewpb.PlannedQuery, shardID qviews.ShardID, channelNum int32, stage *twoStageSearch) error {
	plan := response.GetPlan()
	info := response.GetClientOptimizeInfo().GetSearchOptimization()
	req := plan.GetLegacySearchRequest()
	if req == nil || req.GetIsAdvanced() {
		return nil
	}
	vecIndexType := info.GetIndexType()
	useHook := s.queryHook != nil && paramtable.Get().AutoIndexConfig.Enable.GetAsBool()
	var loadedTypes map[int64]string
	var loadedDims map[int64]int64
	var loadedOnce sync.Once
	getMeta := func() (map[int64]string, map[int64]int64) {
		loadedOnce.Do(func() {
			loadedTypes, loadedDims = s.resolveCollectionIndexMeta(ctx, req.GetCollectionID())
		})
		return loadedTypes, loadedDims
	}
	var scalarIndexTypeFunc func(int64) string
	if useHook {
		if vecIndexType == "" {
			if m, _ := getMeta(); m != nil {
				vecIndexType = m[req.GetFieldId()]
			}
		}
		if _, hasPolicyHook := s.queryHook.(extension.IterativeFilterQueryHook); hasPolicyHook {
			scalarIndexTypeFunc = func(fieldID int64) string {
				if m, _ := getMeta(); m != nil {
					return m[fieldID]
				}
				return ""
			}
		}
	}
	skipTwoStage, err := optimizers.ResolveSearchFilterStrategy(
		ctx,
		&querypb.SearchRequest{Req: req},
		s.queryHook,
		vecIndexType,
		scalarIndexTypeFunc,
	)
	if err != nil {
		return err
	}
	if skipTwoStage || info.GetSealedSegmentCount() == 0 ||
		!optimizers.ShouldUseTwoStageSearch(&querypb.SearchRequest{Req: req}, int(info.GetSealedSegmentCount())) {
		if useHook && len(req.GetSerializedExprPlan()) > 0 {
			numSegments := estimatePlanSealedSegments(plan, info)
			dimFunc := func(fieldID int64) int64 {
				if info != nil && info.GetVectorDim() > 0 {
					return info.GetVectorDim()
				}
				if _, dims := getMeta(); dims != nil {
					return dims[fieldID]
				}
				return 0
			}
			optimized, optErr := optimizers.OptimizeSearchParams(ctx, &querypb.SearchRequest{
				Req: proto.Clone(req).(*internalpb.SearchRequest), TotalChannelNum: max(1, channelNum),
			}, s.queryHook, numSegments, false, dimFunc, vecIndexType)
			if optErr != nil {
				return optErr
			}
			plan.Request = &viewpb.QueryPlan_LegacySearchRequest{LegacySearchRequest: optimized.Req}
		}
		return nil
	}

	nodes := make([]qviews.WorkNode, 0, len(plan.GetWorkNodes()))
	for _, node := range workNodesFromPlan(plan) {
		if node.NodeType() == qviews.NodeTypeQueryNode {
			nodes = append(nodes, node)
		}
	}
	stage.filters = make(map[int64]*internalpb.SearchResults, len(nodes))
	var mu sync.Mutex
	err = s.fanOutToWorkNodes(ctx, nodes, plan, shardID, func(ctx context.Context, node qviews.WorkNode, plan *viewpb.QueryPlan, shardID qviews.ShardID) error {
		response, err := s.queryServiceClient.SearchOnView(ctx, node, &viewpb.SearchOnViewRequest{
			LegacyReq: legacySearchRequestForNode(plan, node),
			ShardId:   shardID.IntoProto(), Version: plan.Version, Mvcc: plan.GetMvcc(),
			SegmentSelection: qviews.WorkNodeSelection(plan, node).GetSegmentSelection(),
			ExecutionOptions: &viewpb.SearchExecutionOptions{FilterOnly: true, EnableExprCache: true},
		})
		if err != nil {
			return err
		}
		result := response.GetLegacyResults()
		if result == nil {
			return merr.WrapErrServiceInternalMsg("filter-only search returned no result")
		}
		if err := merr.Error(result.GetStatus()); err != nil {
			return err
		}
		mu.Lock()
		stage.filters[node.(qviews.QueryNode).ID] = result
		mu.Unlock()
		return nil
	})
	if err != nil {
		return err
	}

	counts := make([]int64, 0, info.GetSealedSegmentCount())
	seen := make(map[int64]struct{}, info.GetSealedSegmentCount())
	for _, result := range stage.filters {
		if len(result.GetFilterValidCounts()) != len(result.GetSealedSegmentIDsSearched()) {
			// Old executors may not supply statistics. Search normally rather
			// than tuning against partial cardinalities.
			return nil
		}
		for i, count := range result.GetFilterValidCounts() {
			if count < 0 {
				return merr.WrapErrServiceInternalMsg("filter-only search returned negative count %d", count)
			}
			id := result.GetSealedSegmentIDsSearched()[i]
			if _, duplicate := seen[id]; duplicate {
				return merr.WrapErrServiceInternalMsg("filter-only search returned duplicate segment %d", id)
			}
			seen[id] = struct{}{}
			counts = append(counts, count)
		}
	}
	if len(counts) != int(info.GetSealedSegmentCount()) {
		return nil
	}

	effective := optimizers.CalculateEffectiveSegmentNum(s.queryHook, counts, req.GetTopk())
	optimized, err := optimizers.OptimizeSearchParams(ctx, &querypb.SearchRequest{
		Req: proto.Clone(req).(*internalpb.SearchRequest), TotalChannelNum: max(1, channelNum),
	}, s.queryHook, effective, true, func(int64) int64 { return info.GetVectorDim() }, info.GetIndexType())
	if err != nil {
		return err
	}
	plan.Request = &viewpb.QueryPlan_LegacySearchRequest{LegacySearchRequest: optimized.Req}
	stage.options = &viewpb.SearchExecutionOptions{EnableExprCache: true}
	stage.completed = true
	return nil
}

func (s *twoStageSearch) mergeReadUsage(node qviews.WorkNode, result *internalpb.SearchResults) error {
	qn, ok := node.(qviews.QueryNode)
	if !ok {
		return nil
	}
	if filter := s.filters[qn.ID]; filter != nil {
		usage, err := querymeter.CollectSearchUsage([]*internalpb.SearchResults{result, filter})
		if err != nil {
			return err
		}
		result.SearchReadUsage = usage
	}
	return nil
}

func (s *twoStageSearch) mergeFeatures(node qviews.WorkNode, response *viewpb.SearchOnViewResponse) {
	result := response.GetLegacyResults()
	if result == nil {
		return
	}
	if qn, ok := node.(qviews.QueryNode); ok {
		if filter := s.filters[qn.ID]; filter != nil {
			result.FeatureBits |= filter.GetFeatureBits()
			result.ScannedRemoteBytes += filter.GetScannedRemoteBytes()
			result.ScannedTotalBytes += filter.GetScannedTotalBytes()
			if cost := filter.GetCostAggregation(); cost != nil {
				if result.CostAggregation == nil {
					result.CostAggregation = &internalpb.CostAggregation{}
				}
				result.CostAggregation.ServiceTime += cost.GetServiceTime()
			}
		}
	}
	if s.completed {
		bit, _ := featureusage.ExecBit(featureusage.FeatureTwoStageSearch)
		result.FeatureBits |= bit
	}
}

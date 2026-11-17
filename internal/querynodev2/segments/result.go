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

package segments

import (
	"context"
	"math"

	"github.com/samber/lo"
	"go.opentelemetry.io/otel"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/featureusage"
	"github.com/milvus-io/milvus/internal/util/explain"
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/internal/util/searchutil/hitlocation"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/explainpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/segcorepb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/resource"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

var _ typeutil.ResultWithID = &internalpb.RetrieveResults{}

var _ typeutil.ResultWithID = &segcorepb.RetrieveResults{}

func ReduceSearchOnQueryNode(ctx context.Context, results []*internalpb.SearchResults, info *reduce.ResultInfo) (*internalpb.SearchResults, error) {
	if info.GetIsAdvance() {
		return ReduceAdvancedSearchResults(ctx, results)
	}
	return ReduceSearchResults(ctx, results, info)
}

func ReduceSearchResults(ctx context.Context, results []*internalpb.SearchResults, info *reduce.ResultInfo) (*internalpb.SearchResults, error) {
	allResults := results
	results = lo.Filter(results, func(result *internalpb.SearchResults, _ int) bool {
		return result != nil && (result.GetSlicedBlob() != nil || result.GetResultData() != nil)
	})

	if len(results) == 1 {
		if rd := results[0].GetResultData(); rd != nil {
			maxOutputSize := paramtable.Get().QuotaConfig.MaxOutputSize.GetAsInt64()
			if typeutil.CalcFieldDataPayloadSize(rd.GetFieldsData()...) > maxOutputSize {
				return nil, merr.WrapErrParameterInvalidMsg("search results exceed the maxOutputSize Limit %d", maxOutputSize)
			}
		}
		mlog.Debug(ctx, "Shortcut return ReduceSearchResults", mlog.Any("result info", info))
		if len(allResults) > 1 {
			if mergedExplain := mergeExplains(allResults); mergedExplain != nil {
				results[0].Explain = mergedExplain
			}
		}
		return results[0], nil
	}
	mergedExplain := mergeExplains(allResults)

	ctx, sp := otel.Tracer(typeutil.QueryNodeRole).Start(ctx, "ReduceSearchResults")
	defer sp.End()

	channelsMvcc := make(map[string]uint64)
	isTopkReduce := false
	isRecallEvaluation := false
	for _, r := range results {
		for ch, ts := range r.GetChannelsMvcc() {
			channelsMvcc[ch] = ts
		}
		if r.GetIsTopkReduce() {
			isTopkReduce = true
		}
		if r.GetIsRecallEvaluation() {
			isRecallEvaluation = true
		}
		// shouldn't let new SearchResults.MetricType to be empty, though the req.MetricType is empty
		if info.GetMetricType() == "" {
			info.SetMetricType(r.MetricType)
		}
	}

	searchResultData, err := DecodeSearchResults(ctx, results)
	if err != nil {
		mlog.Warn(ctx, "shard leader decode search results errors", mlog.Err(err))
		return nil, err
	}
	mlog.Debug(ctx, "shard leader get valid search results", mlog.Int("numbers", len(searchResultData)))

	for i, sData := range searchResultData {
		normalized, err := reduce.NormalizeSearchResultTopks(sData, info.GetNq())
		if err != nil {
			return nil, merr.Wrapf(err, "decode worker search result %d", i)
		}
		searchResultData[i] = normalized
		mlog.Debug(ctx, "reduceSearchResultData",
			mlog.Int("result No.", i),
			mlog.Int64("nq", sData.NumQueries),
			mlog.Int64("topk", sData.TopK),
			mlog.Int("ids.len", typeutil.GetSizeOfIDs(sData.Ids)),
			mlog.Int("fieldsData.len", len(sData.FieldsData)))
	}

	var selected hitlocation.Builder
	var selectRow func(int, int64)
	for i, result := range results {
		if result.HitLocations != nil {
			if err := hitlocation.Validate(result.HitLocations, len(searchResultData[i].Scores)); err != nil {
				return nil, err
			}
			if selectRow == nil {
				selectRow = func(source int, row int64) { selected.Append(results[source].HitLocations, row) }
			}
		}
	}
	searchReduce := searchReducerWithSelection(info, selectRow)
	reducedResultData, err := searchReduce.ReduceSearchResultData(ctx, searchResultData, info)
	if err != nil {
		mlog.Warn(ctx, "shard leader reduce errors", mlog.Err(err))
		return nil, err
	}
	searchResults, err := EncodeSearchResultData(ctx, reducedResultData, info.GetNq(), info.GetTopK(), info.GetMetricType())
	if err != nil {
		mlog.Warn(ctx, "shard leader encode search result errors", mlog.Err(err))
		return nil, err
	}

	searchResults.HitLocations = selected.Locations()

	requestCosts := lo.FilterMap(results, func(result *internalpb.SearchResults, _ int) (*internalpb.CostAggregation, bool) {
		// delegator node won't be used to load sealed segment if stream node is enabled
		// and if growing segment doesn't exists, delegator won't produce any cost metrics
		// so we deprecate the EnableWorkerSQCostMetrics param
		return result.GetCostAggregation(), true
	})
	searchResults.CostAggregation = mergeRequestCost(requestCosts)
	if searchResults.CostAggregation == nil {
		searchResults.CostAggregation = &internalpb.CostAggregation{}
	}
	relatedDataSize := lo.Reduce(results, func(acc int64, result *internalpb.SearchResults, _ int) int64 {
		return acc + result.GetCostAggregation().GetTotalRelatedDataSize()
	}, 0)
	storageCost := lo.Reduce(results, func(acc segcore.StorageCost, result *internalpb.SearchResults, _ int) segcore.StorageCost {
		acc.ScannedRemoteBytes += result.GetScannedRemoteBytes()
		acc.ScannedTotalBytes += result.GetScannedTotalBytes()
		return acc
	}, segcore.StorageCost{})
	searchResults.CostAggregation.TotalRelatedDataSize = relatedDataSize
	searchResults.ChannelsMvcc = channelsMvcc
	searchResults.IsTopkReduce = isTopkReduce
	searchResults.IsRecallEvaluation = isRecallEvaluation
	searchResults.ScannedRemoteBytes = storageCost.ScannedRemoteBytes
	searchResults.ScannedTotalBytes = storageCost.ScannedTotalBytes
	searchResults.FeatureBits = orFeatureBits(results)
	searchResults.Explain = mergedExplain
	return searchResults, nil
}

func ReduceAdvancedSearchResults(ctx context.Context, results []*internalpb.SearchResults) (*internalpb.SearchResults, error) {
	_, sp := otel.Tracer(typeutil.QueryNodeRole).Start(ctx, "ReduceAdvancedSearchResults")
	defer sp.End()

	channelsMvcc := make(map[string]uint64)
	relatedDataSize := int64(0)
	isTopkReduce := false
	searchResults := &internalpb.SearchResults{
		IsAdvanced: true,
	}
	storageCost := segcore.StorageCost{}
	for index, result := range results {
		if result.GetIsTopkReduce() {
			isTopkReduce = true
		}
		relatedDataSize += result.GetCostAggregation().GetTotalRelatedDataSize()
		storageCost.ScannedRemoteBytes += result.GetScannedRemoteBytes()
		storageCost.ScannedTotalBytes += result.GetScannedTotalBytes()
		for ch, ts := range result.GetChannelsMvcc() {
			channelsMvcc[ch] = ts
		}
		searchResults.NumQueries = result.GetNumQueries()
		// we just append here, no need to split subResult and reduce
		// defer this reduction to proxy
		subResult := &internalpb.SubSearchResults{
			HitLocations:   result.HitLocations,
			MetricType:     result.GetMetricType(),
			NumQueries:     result.GetNumQueries(),
			TopK:           result.GetTopK(),
			SlicedBlob:     result.GetSlicedBlob(),
			ResultData:     result.GetResultData(),
			SlicedNumCount: result.GetSlicedNumCount(),
			SlicedOffset:   result.GetSlicedOffset(),
			ReqIndex:       int64(index),
		}
		searchResults.SubResults = append(searchResults.SubResults, subResult)
	}
	searchResults.ChannelsMvcc = channelsMvcc
	requestCosts := lo.FilterMap(results, func(result *internalpb.SearchResults, _ int) (*internalpb.CostAggregation, bool) {
		// delegator node won't be used to load sealed segment if stream node is enabled
		// and if growing segment doesn't exists, delegator won't produce any cost metrics
		// so we deprecate the EnableWorkerSQCostMetrics param
		return result.GetCostAggregation(), true
	})
	searchResults.CostAggregation = mergeRequestCost(requestCosts)
	if searchResults.CostAggregation == nil {
		searchResults.CostAggregation = &internalpb.CostAggregation{}
	}
	searchResults.CostAggregation.TotalRelatedDataSize = relatedDataSize
	searchResults.IsTopkReduce = isTopkReduce
	searchResults.ScannedRemoteBytes = storageCost.ScannedRemoteBytes
	searchResults.ScannedTotalBytes = storageCost.ScannedTotalBytes
	searchResults.FeatureBits = orFeatureBits(results)
	return searchResults, nil
}

// orFeatureBits merges the execution feature bits of results that make up
// one request: a feature any of them used, the request used.
func orFeatureBits[T interface{ GetFeatureBits() uint64 }](results []T) uint64 {
	var bits uint64
	for _, r := range results {
		bits |= r.GetFeatureBits()
	}
	return bits
}

// mergeExplains folds the execution explain payloads of results that make up
// one request into a single merged ExecutionExplain, or nil when none recorded.
func mergeExplains[T interface {
	GetExplain() *explainpb.ExecutionExplain
}](results []T) *explainpb.ExecutionExplain {
	var explains []*explainpb.ExecutionExplain
	for _, r := range results {
		if exp := r.GetExplain(); exp != nil {
			explains = append(explains, exp)
		}
	}
	if len(explains) == 0 {
		return nil
	}
	if len(explains) == 1 {
		return explains[0]
	}
	return explain.Merge(explains...)
}

// ColdReadFeatureBit is the execution feature bit for a request that read
// data from remote storage, or 0.
func ColdReadFeatureBit(scannedRemoteBytes int64) uint64 {
	if scannedRemoteBytes <= 0 {
		return 0
	}
	bit, _ := featureusage.ExecBit(featureusage.FeatureTieredStorageColdRead)
	return bit
}

func SelectSearchResultData(dataArray []*schemapb.SearchResultData, resultOffsets [][]int64, offsets []int64, qi int64) int {
	var (
		sel                 = -1
		maxDistance         = -float32(math.MaxFloat32)
		resultDataIdx int64 = -1
	)
	for i, offset := range offsets { // query num, the number of ways to merge
		if offset >= dataArray[i].Topks[qi] {
			continue
		}

		idx := resultOffsets[i][qi] + offset
		distance := dataArray[i].Scores[idx]

		if distance > maxDistance {
			sel = i
			maxDistance = distance
			resultDataIdx = idx
		} else if distance == maxDistance {
			if sel == -1 {
				// A bad case happens where knowhere returns distance == +/-maxFloat32
				// by mistake.
				mlog.Warn(context.TODO(), "a bad distance is found, something is wrong here!", mlog.Float32("score", distance))
			} else if typeutil.CompareSearchResultTieKey(
				dataArray[i], idx,
				dataArray[sel], resultDataIdx) {
				sel = i
				maxDistance = distance
				resultDataIdx = idx
			}
		}
	}
	return sel
}

func DecodeSearchResults(ctx context.Context, searchResults []*internalpb.SearchResults) ([]*schemapb.SearchResultData, error) {
	_, sp := otel.Tracer(typeutil.QueryNodeRole).Start(ctx, "DecodeSearchResults")
	defer sp.End()

	results := make([]*schemapb.SearchResultData, 0)
	for _, partialSearchResult := range searchResults {
		if partialSearchResult.ResultData != nil {
			// Pre-decoded by delegator — use directly, no unmarshal needed.
			results = append(results, partialSearchResult.ResultData)
		} else if partialSearchResult.SlicedBlob != nil {
			var partialResultData schemapb.SearchResultData
			// Decode with the configured fast or standard protobuf decoder.
			err := resource.UnmarshalSearchResultData(partialSearchResult.SlicedBlob, &partialResultData)
			if err != nil {
				return nil, err
			}
			results = append(results, &partialResultData)
		}
	}
	return results, nil
}

func EncodeSearchResultData(ctx context.Context, searchResultData *schemapb.SearchResultData,
	nq int64, topk int64, metricType string,
) (searchResults *internalpb.SearchResults, err error) {
	_, sp := otel.Tracer(typeutil.QueryNodeRole).Start(ctx, "EncodeSearchResultData")
	defer sp.End()

	searchResults = &internalpb.SearchResults{
		Status:     merr.Success(),
		NumQueries: nq,
		TopK:       topk,
		MetricType: metricType,
	}

	if searchResultData != nil && paramtable.Get().QueryNodeCfg.EnableResultZeroCopy.GetAsBool() {
		// New path: embed struct directly, skip marshal
		searchResults.ResultData = searchResultData
	} else if searchResultData != nil {
		// Legacy path: marshal to SlicedBlob
		slicedBlob, err := proto.Marshal(searchResultData)
		if err != nil {
			return nil, err
		}
		searchResults.SlicedBlob = slicedBlob
	}
	return searchResults, err
}

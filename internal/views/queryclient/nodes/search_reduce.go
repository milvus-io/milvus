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

package nodes

import (
	"context"
	"slices"

	"go.opentelemetry.io/otel"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/resource"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// reduceMode classifies a reduce request into the three disjoint execution
// paths below. Kept local to the dispatcher so the switch makes the coverage
// matrix explicit rather than nesting HasGroupBy / IsAdvance conditions.
//
// reduceModeGroupBy subsumes both legacy single-field and new multi-field
// group-by; the unified entry reduceSearchResultDataWithGroupBy branches on
// len(groupByFieldIDs) internally for bucket storage.
type reduceMode int

const (
	reduceModeNoGroupBy reduceMode = iota
	reduceModeGroupBy
	reduceModeAdvanceGroupBy
)

func selectReduceMode(r *reduce.ResultInfo) reduceMode {
	switch {
	case r.HasGroupBy() && r.GetIsAdvance():
		// hybrid-search sub-path: per-search-path scores are not yet fused,
		// so offset/groupSize cannot be applied here.
		return reduceModeAdvanceGroupBy
	case r.HasGroupBy():
		return reduceModeGroupBy
	default:
		return reduceModeNoGroupBy
	}
}

// ReduceSearchData applies the requested window and group policy to decoded shards.
func ReduceSearchData(ctx context.Context, subSearchResultData []*schemapb.SearchResultData, reduceInfo *reduce.ResultInfo, scoreRewritten bool) (*schemapb.SearchResultData, error) {
	switch selectReduceMode(reduceInfo) {
	case reduceModeGroupBy:
		return reduceSearchResultDataWithGroupBy(ctx,
			subSearchResultData,
			reduceInfo.GetNq(),
			reduceInfo.GetTopK(),
			reduceInfo.GetMetricType(),
			reduceInfo.GetPkType(),
			reduceInfo.EffectiveOffset(),
			reduceInfo.GetGroupSize(),
			reduceInfo.GetGroupByFieldIds(),
			reduceInfo.GetIsSearchAggregation(), scoreRewritten)
	case reduceModeAdvanceGroupBy:
		return reduceAdvanceGroupBy(ctx,
			subSearchResultData,
			reduceInfo.GetNq(),
			reduceInfo.GetTopK(),
			reduceInfo.GetPkType(),
			reduceInfo.GetMetricType(),
			reduceInfo.GetGroupByFieldIds(), scoreRewritten)
	default:
		return reduceSearchResultDataNoGroupBy(ctx,
			subSearchResultData,
			reduceInfo.GetNq(),
			reduceInfo.GetTopK(),
			reduceInfo.GetMetricType(),
			reduceInfo.GetPkType(),
			reduceInfo.GetOffset(), scoreRewritten)
	}
}

// reduceSearchResultDataWithGroupBy emits plural group_by_field_values.
// N=1 uses a typed Go map; N>=2 uses a uint64 hash + values-equality chain
// (because []any is not a valid map key). Non-agg requests regroup N>=2
// rows by bucket at emit to match the N=1 shape; agg requests stream in
// walk order since the downstream aggOp reorganizes anyway.
func reduceSearchResultDataWithGroupBy(
	ctx context.Context,
	subSearchResultData []*schemapb.SearchResultData,
	nq, topk int64,
	metricType string,
	pkType schemapb.DataType,
	offset int64,
	groupSize int64,
	groupByFieldIDs []int64,
	isSearchAggregation bool,
	scoreRewritten bool,
) (*schemapb.SearchResultData, error) {
	tr := timerecord.NewTimeRecorder("reduceSearchResultDataWithGroupBy")
	defer func() { tr.CtxElapse(ctx, "done") }()

	limit := topk - offset
	mlog.Debug(ctx, "reduceSearchResultDataWithGroupBy",
		mlog.Int("subSearchCount", len(subSearchResultData)),
		mlog.Int64("nq", nq),
		mlog.Int64("offset", offset),
		mlog.Int64("limit", limit),
		mlog.Int64("groupSize", groupSize),
		mlog.Int("groupByFieldCount", len(groupByFieldIDs)),
		mlog.String("metricType", metricType))

	ret := &schemapb.SearchResultData{
		NumQueries: nq,
		TopK:       topk,
		FieldsData: []*schemapb.FieldData{},
		Scores:     []float32{},
		Ids:        &schemapb.IDs{},
		Topks:      []int64{},
	}
	groupBound := groupSize * limit
	if err := setupIdListForSearchResult(ret, pkType, groupBound); err != nil {
		return ret, err
	}
	allSearchCount, hitNum, err := checkResultDatas(ctx, subSearchResultData, nq, topk)
	if err != nil {
		mlog.Warn(ctx, "invalid search results", mlog.Err(err))
		return ret, err
	}
	ret.AllSearchCount = allSearchCount

	rowCap := reduce.PresizeRows(subSearchResultData, nq*groupBound)
	for _, result := range subSearchResultData {
		if len(result.GetFieldsData()) > 0 {
			ret.FieldsData = typeutil.PrepareResultFieldData(result.GetFieldsData(), rowCap)
			break
		}
	}

	singleFieldGroupBy := len(groupByFieldIDs) == 1
	if err := reduce.ValidateGroupByFieldsPresent(subSearchResultData, groupByFieldIDs, singleFieldGroupBy); err != nil {
		return ret, merr.Wrap(err, "failed to construct group by field data builder")
	}
	if hitNum == 0 {
		ret.Topks = make([]int64, nq)
		return ret, nil
	}

	subSearchNum := len(subSearchResultData)
	subSearchNqOffset := make([][]int64, subSearchNum)
	for i := 0; i < subSearchNum; i++ {
		subSearchNqOffset[i] = make([]int64, subSearchResultData[i].GetNumQueries())
		for j := int64(1); j < nq; j++ {
			subSearchNqOffset[i][j] = subSearchNqOffset[i][j-1] + subSearchResultData[i].Topks[j-1]
		}
	}

	idxComputers := make([]*typeutil.FieldDataIdxComputer, subSearchNum)
	for i, srd := range subSearchResultData {
		idxComputers[i] = typeutil.NewFieldDataIdxComputer(srd.FieldsData)
	}

	maxOutputSize := paramtable.Get().QuotaConfig.MaxOutputSize.GetAsInt64()

	var acceptedRows []reduce.RowRef
	if len(groupByFieldIDs) == 1 {
		acceptedRows, err = runSingleFieldGroupByHotLoop(ctx, ret, subSearchResultData, subSearchNqOffset, idxComputers,
			nq, offset, groupSize, limit, groupBound, groupByFieldIDs[0], maxOutputSize)
	} else {
		acceptedRows, err = runMultiFieldGroupByHotLoop(ctx, ret, subSearchResultData, subSearchNqOffset, idxComputers,
			nq, offset, groupSize, limit, groupBound, groupByFieldIDs, maxOutputSize, isSearchAggregation)
	}
	if err != nil {
		return nil, err
	}

	if err := reduce.WriteGroupByFieldValues(ret, acceptedRows, subSearchResultData, groupByFieldIDs); err != nil {
		return ret, merr.Wrap(err, "failed to construct group by field data builder")
	}

	if shouldRestoreDistance(metricType, scoreRewritten) {
		for k := range ret.Scores {
			ret.Scores[k] *= -1
		}
	}
	return ret, nil
}

// runSingleFieldGroupByHotLoop handles the N=1 case using a typed Go map.
// Reads the group-by column from whichever channel it is present in: the
// legacy singular channel (GroupByFieldValue) for legacy wire, or plural[0]
// for 1-field SearchAggregation wire.
func runSingleFieldGroupByHotLoop(
	ctx context.Context,
	ret *schemapb.SearchResultData,
	subSearchResultData []*schemapb.SearchResultData,
	subSearchNqOffset [][]int64,
	idxComputers []*typeutil.FieldDataIdxComputer,
	nq, offset, groupSize, limit, groupBound int64,
	groupByFieldID int64,
	maxOutputSize int64,
) ([]reduce.RowRef, error) {
	subSearchNum := len(subSearchResultData)
	subSearchGroupByValIterator := make([]func(int) any, subSearchNum)
	for i := range subSearchResultData {
		fd := reduce.FindGroupByFieldData(subSearchResultData[i], groupByFieldID, true)
		subSearchGroupByValIterator[i] = typeutil.GetDataIterator(fd)
	}

	acceptedRows := make([]reduce.RowRef, 0, nq*groupBound)
	var realTopK int64 = -1
	var retSize int64

	for i := int64(0); i < nq; i++ {
		cursors := make([]int64, subSearchNum)
		// Bucket stores just (subIdx, rowIdx) — id and score are re-fetched
		// from the source shard at emit time. Saves 24B per accepted row
		// plus interface-boxing allocs for int64/string pk values.
		groupByValMap := make(map[any][]reduce.RowRef)
		skipOffsetMap := make(map[any]bool)
		groupByValList := make([]any, 0, limit)

		var j int64
		for j = 0; j < groupBound; {
			subSearchIdx, resultDataIdx := selectHighestScoreIndex(subSearchResultData, subSearchNqOffset, cursors, i)
			if subSearchIdx == -1 {
				break
			}
			groupByVal := subSearchGroupByValIterator[subSearchIdx](int(resultDataIdx))

			if int64(len(skipOffsetMap)) < offset || skipOffsetMap[groupByVal] {
				skipOffsetMap[groupByVal] = true
			} else if bucket, exists := groupByValMap[groupByVal]; !exists && int64(len(groupByValMap)) >= limit {
				// topK distinct groups reached; drop new groups
			} else if exists && int64(len(bucket)) >= groupSize {
				// group full
			} else {
				if !exists {
					groupByValList = append(groupByValList, groupByVal)
				}
				groupByValMap[groupByVal] = append(groupByValMap[groupByVal], reduce.RowRef{
					ResultIdx: subSearchIdx, RowIdx: resultDataIdx,
				})
				j++
			}
			cursors[subSearchIdx]++
		}

		for _, key := range groupByValList {
			for _, ref := range groupByValMap[key] {
				subResData := subSearchResultData[ref.ResultIdx]
				if len(ret.FieldsData) > 0 {
					fieldIdxs := idxComputers[ref.ResultIdx].Compute(ref.RowIdx)
					retSize += typeutil.AppendFieldData(ret.FieldsData, subResData.FieldsData, ref.RowIdx, fieldIdxs...)
				}
				typeutil.AppendPKs(ret.Ids, typeutil.GetPK(subResData.GetIds(), ref.RowIdx))
				ret.Scores = append(ret.Scores, subResData.GetScores()[ref.RowIdx])
				if subResData.ElementIndices != nil {
					if ret.ElementIndices == nil {
						ret.ElementIndices = &schemapb.LongArray{Data: make([]int64, 0, limit)}
					}
					ret.ElementIndices.Data = append(ret.ElementIndices.Data, subResData.ElementIndices.GetData()[ref.RowIdx])
				}
				acceptedRows = append(acceptedRows, ref)
			}
		}

		if realTopK != -1 && realTopK != j {
			mlog.Warn(ctx, "Proxy Reduce Search Result", mlog.Err(merr.WrapErrServiceInternalMsg("the length (topk) between all result of query is different")))
		}
		realTopK = j
		ret.Topks = append(ret.Topks, realTopK)

		if retSize > maxOutputSize {
			return nil, merr.WrapErrParameterInvalidMsg("search results exceed the maxOutputSize Limit %d", maxOutputSize)
		}
	}

	ret.TopK = realTopK
	return acceptedRows, nil
}

// runMultiFieldGroupByHotLoop handles N>=2 group-by. Non-agg regroups by
// bucket at emit (match N=1 shape); agg streams in walk order.
func runMultiFieldGroupByHotLoop(
	ctx context.Context,
	ret *schemapb.SearchResultData,
	subSearchResultData []*schemapb.SearchResultData,
	subSearchNqOffset [][]int64,
	idxComputers []*typeutil.FieldDataIdxComputer,
	nq, offset, groupSize, limit, groupBound int64,
	groupByFieldIDs []int64,
	maxOutputSize int64,
	isSearchAggregation bool,
) ([]reduce.RowRef, error) {
	subSearchNum := len(subSearchResultData)
	subSearchKeyExtractors := make([]multiGroupKeyExtractor, subSearchNum)
	for i := range subSearchResultData {
		subSearchKeyExtractors[i] = buildMultiGroupKeyExtractor(subSearchResultData[i], groupByFieldIDs)
	}

	acceptedRows := make([]reduce.RowRef, 0, nq*groupBound)
	var realTopK int64 = -1
	var retSize int64

	for i := int64(0); i < nq; i++ {
		cursors := make([]int64, subSearchNum)
		groupBuckets := make(map[uint64][]*multiGroupEntry)
		skipGroups := make(map[uint64][]*multiGroupEntry)
		distinctSkipped := int64(0)
		totalGroups := int64(0)
		perNqAccepted := make([]reduce.RowRef, 0, groupBound)
		// Non-agg only: insertion-order list for regroup-on-emit.
		var groupOrder []*multiGroupEntry
		if !isSearchAggregation {
			groupOrder = make([]*multiGroupEntry, 0, limit)
		}

		var j int64
		for j = 0; j < groupBound; {
			subSearchIdx, resultDataIdx := selectHighestScoreIndex(subSearchResultData, subSearchNqOffset, cursors, i)
			if subSearchIdx == -1 {
				break
			}
			hash, values := subSearchKeyExtractors[subSearchIdx](int(resultDataIdx))

			if offset > 0 {
				if findMultiGroupEntry(skipGroups[hash], values) != nil {
					cursors[subSearchIdx]++
					continue
				}
				if distinctSkipped < offset {
					skipGroups[hash] = append(skipGroups[hash], &multiGroupEntry{values: values})
					distinctSkipped++
					cursors[subSearchIdx]++
					continue
				}
			}

			entry := findMultiGroupEntry(groupBuckets[hash], values)
			isNewGroup := entry == nil
			switch {
			case isNewGroup && totalGroups >= limit:
				// topK distinct groups reached
			case !isNewGroup && entry.count >= groupSize:
				// group full
			default:
				if isNewGroup {
					entry = &multiGroupEntry{values: values}
					groupBuckets[hash] = append(groupBuckets[hash], entry)
					totalGroups++
					if !isSearchAggregation {
						groupOrder = append(groupOrder, entry)
					}
				}
				entry.count++
				ref := reduce.RowRef{ResultIdx: subSearchIdx, RowIdx: resultDataIdx}
				if isSearchAggregation {
					perNqAccepted = append(perNqAccepted, ref)
				} else {
					entry.refs = append(entry.refs, ref)
				}
				j++
			}
			cursors[subSearchIdx]++
		}

		if !isSearchAggregation {
			for _, entry := range groupOrder {
				perNqAccepted = append(perNqAccepted, entry.refs...)
			}
		}

		for _, ref := range perNqAccepted {
			subResData := subSearchResultData[ref.ResultIdx]
			if len(ret.FieldsData) > 0 {
				fieldIdxs := idxComputers[ref.ResultIdx].Compute(ref.RowIdx)
				retSize += typeutil.AppendFieldData(ret.FieldsData, subResData.FieldsData, ref.RowIdx, fieldIdxs...)
			}
			typeutil.AppendPKs(ret.Ids, typeutil.GetPK(subResData.GetIds(), ref.RowIdx))
			ret.Scores = append(ret.Scores, subResData.GetScores()[ref.RowIdx])
			if subResData.ElementIndices != nil {
				if ret.ElementIndices == nil {
					ret.ElementIndices = &schemapb.LongArray{Data: make([]int64, 0, limit)}
				}
				ret.ElementIndices.Data = append(ret.ElementIndices.Data, subResData.ElementIndices.GetData()[ref.RowIdx])
			}
		}
		acceptedRows = append(acceptedRows, perNqAccepted...)

		if realTopK != -1 && realTopK != j {
			mlog.Warn(ctx, "Proxy Reduce Search Result", mlog.Err(merr.WrapErrServiceInternalMsg("the length (topk) between all result of query is different")))
		}
		realTopK = j
		ret.Topks = append(ret.Topks, realTopK)

		if retSize > maxOutputSize {
			return nil, merr.WrapErrParameterInvalidMsg("search results exceed the maxOutputSize Limit %d", maxOutputSize)
		}
	}

	ret.TopK = realTopK
	return acceptedRows, nil
}

func checkResultDatas(ctx context.Context, subSearchResultData []*schemapb.SearchResultData,
	nq int64, topK int64,
) (int64, int, error) {
	var allSearchCount int64
	var hitNum int
	for i, sData := range subSearchResultData {
		pkLength := typeutil.GetSizeOfIDs(sData.GetIds())
		mlog.Debug(ctx, "subSearchResultData",
			mlog.Int("result No.", i),
			mlog.Int64("nq", sData.NumQueries),
			mlog.Int64("topk", sData.TopK),
			mlog.Int("length of pks", pkLength),
			mlog.Int("length of FieldsData", len(sData.FieldsData)))
		allSearchCount += sData.GetAllSearchCount()
		hitNum += pkLength
		if err := checkSearchResultData(sData, nq, topK, pkLength); err != nil {
			mlog.Warn(ctx, "invalid search results", mlog.Err(err))
			return allSearchCount, hitNum, err
		}
	}
	return allSearchCount, hitNum, nil
}

func reduceAdvanceGroupBy(ctx context.Context, subSearchResultData []*schemapb.SearchResultData,
	nq int64, topK int64, pkType schemapb.DataType, metricType string, groupByFieldIDs []int64,
	scoreRewritten bool,
) (*schemapb.SearchResultData, error) {
	allowSingularFallback := len(groupByFieldIDs) == 1
	if err := reduce.ValidateGroupByFieldsPresent(subSearchResultData, groupByFieldIDs, allowSingularFallback); err != nil {
		return &schemapb.SearchResultData{}, err
	}

	// for advance group by, offset is not applied, so just return when there's only one channel
	if len(subSearchResultData) == 1 {
		subResult := frame.CopySearchData(subSearchResultData[0])
		groupByFieldValues := make([]*schemapb.FieldData, 0, len(groupByFieldIDs))
		for _, fieldID := range groupByFieldIDs {
			gbv := reduce.FindGroupByFieldData(subResult, fieldID, allowSingularFallback)
			if gbv == nil {
				continue
			}
			if validData := typeutil.GetFieldDataValidData(gbv); validData != nil {
				fieldName := gbv.GetFieldName()
				totalRows := len(validData)
				gpFieldBuilder, err := typeutil.NewFieldDataBuilder(gbv.GetType(), true, totalRows)
				if err != nil {
					return nil, err
				}
				iter := typeutil.GetDataIterator(gbv)
				for i := 0; i < totalRows; i++ {
					gpFieldBuilder.Add(iter(i))
				}
				gbv = gpFieldBuilder.Build()
				gbv.FieldName = fieldName
			} else {
				gbv = typeutil.CopyFieldDataMetadata([]*schemapb.FieldData{gbv})[0]
			}
			gbv.FieldId = fieldID
			groupByFieldValues = append(groupByFieldValues, gbv)
		}
		// segcore returns scores already negated for distance metrics (L2,
		// HAMMING, JACCARD, ...). The multi-shard path below applies a final
		// negation at the end of the function to restore the metric's natural
		// direction (smaller = better) before passing data to downstream
		// rerank/chain code. The single-shard early return must do the same,
		// otherwise the chain receives -L2 and any normalization expression
		// (1 − 2·atan(d)/π) gets applied to a negated value, producing a
		// monotonically inverted score and silently flipping result ordering.
		if shouldRestoreDistance(metricType, scoreRewritten) {
			subResult.Scores = slices.Clone(subResult.Scores)
			for k := range subResult.Scores {
				subResult.Scores[k] *= -1
			}
		}
		if len(groupByFieldValues) > 0 {
			subResult.GroupByFieldValues = groupByFieldValues
			subResult.GroupByFieldValue = nil
		}
		return subResult, nil
	}

	ret := &schemapb.SearchResultData{
		NumQueries: nq,
		TopK:       topK,
		Scores:     []float32{},
		Ids:        &schemapb.IDs{},
		Topks:      []int64{},
	}

	var limit int64
	if allSearchCount, hitNum, err := checkResultDatas(ctx, subSearchResultData, nq, topK); err != nil {
		mlog.Warn(ctx, "invalid search results", mlog.Err(err))
		return ret, err
	} else {
		ret.AllSearchCount = allSearchCount
		limit = int64(hitNum)
		// Find the first non-empty FieldsData as template
		for _, result := range subSearchResultData {
			if len(result.GetFieldsData()) > 0 {
				ret.FieldsData = typeutil.PrepareResultFieldData(result.GetFieldsData(), limit)
				break
			}
		}
	}

	if err := setupIdListForSearchResult(ret, pkType, limit); err != nil {
		return ret, err
	}

	var (
		subSearchNum = len(subSearchResultData)
		// for results of each subSearchResultData, storing the start offset of each query of nq queries
		subSearchNqOffset = make([][]int64, subSearchNum)
	)
	idxComputers := make([]*typeutil.FieldDataIdxComputer, subSearchNum)
	for i := 0; i < subSearchNum; i++ {
		idxComputers[i] = typeutil.NewFieldDataIdxComputer(subSearchResultData[i].GetFieldsData())
		subSearchNqOffset[i] = make([]int64, subSearchResultData[i].GetNumQueries())
		for j := int64(1); j < nq; j++ {
			subSearchNqOffset[i][j] = subSearchNqOffset[i][j-1] + subSearchResultData[i].Topks[j-1]
		}
	}

	acceptedRows := make([]reduce.RowRef, 0, limit)
	// reducing nq * topk results
	for nqIdx := int64(0); nqIdx < nq; nqIdx++ {
		dataCount := int64(0)
		for subIdx := 0; subIdx < subSearchNum; subIdx += 1 {
			subData := subSearchResultData[subIdx]
			nqTopK := subData.Topks[nqIdx]
			if nqTopK == 0 {
				continue
			}
			subPks := subData.GetIds()
			subScores := subData.GetScores()

			for i := int64(0); i < nqTopK; i++ {
				innerIdx := subSearchNqOffset[subIdx][nqIdx] + i
				pk := typeutil.GetPK(subPks, innerIdx)
				score := subScores[innerIdx]
				acceptedRows = append(acceptedRows, reduce.RowRef{ResultIdx: subIdx, RowIdx: innerIdx})
				typeutil.AppendPKs(ret.Ids, pk)
				ret.Scores = append(ret.Scores, score)
				if len(ret.FieldsData) > 0 {
					// Keep output fields aligned with the concatenated IDs for
					// reranking and assembly when hybrid search skips requery.
					fieldIdxs := idxComputers[subIdx].Compute(innerIdx)
					typeutil.AppendFieldData(ret.FieldsData, subData.GetFieldsData(), innerIdx, fieldIdxs...)
				}

				// Handle ElementIndices if present
				if subData.ElementIndices != nil {
					if ret.ElementIndices == nil {
						ret.ElementIndices = &schemapb.LongArray{
							Data: make([]int64, 0, limit),
						}
					}
					elemIdx := subData.ElementIndices.GetData()[innerIdx]
					ret.ElementIndices.Data = append(ret.ElementIndices.Data, elemIdx)
				}

				dataCount += 1
			}
		}
		ret.Topks = append(ret.Topks, dataCount)
	}

	if err := reduce.WriteGroupByFieldValues(ret, acceptedRows, subSearchResultData, groupByFieldIDs); err != nil {
		return ret, merr.Wrap(err, "failed to write group by field values")
	}
	ret.TopK = topK // realTopK is the topK of the nq-th query
	if shouldRestoreDistance(metricType, scoreRewritten) {
		for k := range ret.Scores {
			ret.Scores[k] *= -1
		}
	}
	return ret, nil
}

type multiGroupKeyExtractor func(idx int) (uint64, []any)

type multiGroupEntry struct {
	values []any
	count  int64
	// Non-agg only: rows accumulated for regroup-on-emit. Nil for agg and
	// for skip-set entries.
	refs []reduce.RowRef
}

func findMultiGroupEntry(bucket []*multiGroupEntry, values []any) *multiGroupEntry {
	for _, e := range bucket {
		if reduce.EqualGroupValues(e.values, values) {
			return e
		}
	}
	return nil
}

func buildMultiGroupKeyExtractor(data *schemapb.SearchResultData, groupByFieldIDs []int64) multiGroupKeyExtractor {
	iters := make([]func(int) any, len(groupByFieldIDs))
	for i, fid := range groupByFieldIDs {
		fd := reduce.FindGroupByFieldData(data, fid, len(groupByFieldIDs) == 1)
		if fd != nil {
			iters[i] = typeutil.GetDataIterator(fd)
		}
	}
	return reduce.MakeCompositeKeyExtractor(iters)
}

func reduceSearchResultDataNoGroupBy(ctx context.Context, subSearchResultData []*schemapb.SearchResultData, nq int64, topk int64, metricType string, pkType schemapb.DataType, offset int64, scoreRewritten bool) (*schemapb.SearchResultData, error) {
	tr := timerecord.NewTimeRecorder("reduceSearchResultData")
	defer func() {
		tr.CtxElapse(ctx, "done")
	}()

	limit := topk - offset
	mlog.Debug(ctx, "reduceSearchResultData",
		mlog.Int("len(subSearchResultData)", len(subSearchResultData)),
		mlog.Int64("nq", nq),
		mlog.Int64("offset", offset),
		mlog.Int64("limit", limit),
		mlog.String("metricType", metricType))

	ret := &schemapb.SearchResultData{
		NumQueries: nq,
		TopK:       topk,
		FieldsData: []*schemapb.FieldData{},
		Scores:     []float32{},
		Ids:        &schemapb.IDs{},
		Topks:      []int64{},
	}

	if err := setupIdListForSearchResult(ret, pkType, limit); err != nil {
		return ret, err
	}

	if allSearchCount, _, err := checkResultDatas(ctx, subSearchResultData, nq, topk); err != nil {
		mlog.Warn(ctx, "invalid search results", mlog.Err(err))
		return ret, err
	} else {
		ret.AllSearchCount = allSearchCount
	}

	subSearchNum := len(subSearchResultData)
	if subSearchNum == 1 && offset == 0 {
		// sorting is not needed if there is only one shard and no offset, assigning the result directly.
		//  we still need to adjust the scores later.
		ret = frame.CopySearchData(subSearchResultData[0])
		if shouldRestoreDistance(metricType, scoreRewritten) {
			ret.Scores = slices.Clone(ret.Scores)
		}
		// realTopK is the topK of the nq-th query, it is used in proxy but not handled by delegator.
		topks := subSearchResultData[0].Topks
		if len(topks) > 0 {
			ret.TopK = topks[len(topks)-1]
		}
	} else {
		// Find the first non-empty FieldsData as template.
		rowCap := reduce.PresizeRows(subSearchResultData, nq*limit)
		for _, result := range subSearchResultData {
			if len(result.GetFieldsData()) > 0 {
				ret.FieldsData = typeutil.PrepareResultFieldData(result.GetFieldsData(), rowCap)
				break
			}
		}

		var realTopK int64 = -1
		var retSize int64

		// for results of each subSearchResultData, storing the start offset of each query of nq queries
		subSearchNqOffset := make([][]int64, subSearchNum)
		for i := 0; i < subSearchNum; i++ {
			subSearchNqOffset[i] = make([]int64, subSearchResultData[i].GetNumQueries())
			for j := int64(1); j < nq; j++ {
				subSearchNqOffset[i][j] = subSearchNqOffset[i][j-1] + subSearchResultData[i].Topks[j-1]
			}
		}

		idxComputers := make([]*typeutil.FieldDataIdxComputer, subSearchNum)
		for i, srd := range subSearchResultData {
			idxComputers[i] = typeutil.NewFieldDataIdxComputer(srd.FieldsData)
		}

		maxOutputSize := paramtable.Get().QuotaConfig.MaxOutputSize.GetAsInt64()
		// reducing nq * topk results
		for i := int64(0); i < nq; i++ {
			var (
				// cursor of current data of each subSearch for merging the j-th data of TopK.
				// sum(cursors) == j
				cursors = make([]int64, subSearchNum)
				j       int64
			)

			// skip offset results
			for k := int64(0); k < offset; k++ {
				subSearchIdx, _ := selectHighestScoreIndex(subSearchResultData, subSearchNqOffset, cursors, i)
				if subSearchIdx == -1 {
					break
				}

				cursors[subSearchIdx]++
			}

			// keep limit results
			for j = 0; j < limit; j++ {
				// From all the sub-query result sets of the i-th query vector,
				//   find the sub-query result set index of the score j-th data,
				//   and the index of the data in schemapb.SearchResultData
				subSearchIdx, resultDataIdx := selectHighestScoreIndex(subSearchResultData, subSearchNqOffset, cursors, i)
				if subSearchIdx == -1 {
					break
				}
				score := subSearchResultData[subSearchIdx].Scores[resultDataIdx]

				if len(ret.FieldsData) > 0 {
					fieldsData := subSearchResultData[subSearchIdx].FieldsData
					fieldIdxs := idxComputers[subSearchIdx].Compute(resultDataIdx)
					retSize += typeutil.AppendFieldData(ret.FieldsData, fieldsData, resultDataIdx, fieldIdxs...)
				}
				typeutil.CopyPk(ret.Ids, subSearchResultData[subSearchIdx].GetIds(), int(resultDataIdx))
				ret.Scores = append(ret.Scores, score)

				// Handle ElementIndices if present
				if subSearchResultData[subSearchIdx].ElementIndices != nil {
					if ret.ElementIndices == nil {
						ret.ElementIndices = &schemapb.LongArray{
							Data: make([]int64, 0, limit),
						}
					}
					elemIdx := subSearchResultData[subSearchIdx].ElementIndices.GetData()[resultDataIdx]
					ret.ElementIndices.Data = append(ret.ElementIndices.Data, elemIdx)
				}

				cursors[subSearchIdx]++
			}
			if realTopK != -1 && realTopK != j {
				mlog.Warn(ctx, "Proxy Reduce Search Result", mlog.Err(merr.WrapErrParameterInvalidMsg("the length (topk) between all result of query is different")))
			}
			realTopK = j
			ret.Topks = append(ret.Topks, realTopK)

			// limit search result to avoid oom
			if retSize > maxOutputSize {
				return nil, merr.WrapErrParameterInvalidMsg("search results exceed the maxOutputSize Limit %d", maxOutputSize)
			}
		}
		ret.TopK = realTopK // realTopK is the topK of the nq-th query
	}

	if shouldRestoreDistance(metricType, scoreRewritten) {
		for k := range ret.Scores {
			ret.Scores[k] *= -1
		}
	}
	return ret, nil
}

func setupIdListForSearchResult(searchResult *schemapb.SearchResultData, pkType schemapb.DataType, capacity int64) error {
	switch pkType {
	case schemapb.DataType_Int64:
		searchResult.Ids.IdField = &schemapb.IDs_IntId{
			IntId: &schemapb.LongArray{
				Data: make([]int64, 0, capacity),
			},
		}
	case schemapb.DataType_VarChar:
		searchResult.Ids.IdField = &schemapb.IDs_StrId{
			StrId: &schemapb.StringArray{
				Data: make([]string, 0, capacity),
			},
		}
	default:
		return merr.WrapErrServiceInternalMsg("unsupported pk type")
	}
	return nil
}

func shouldRestoreDistance(metricType string, scoreRewritten bool) bool {
	return !(frame.ScoreInfo{MetricType: metricType, ScoreRewritten: scoreRewritten}).LargerIsBetter()
}

// ReduceSearchPath merges the shards of one ordinary search or hybrid path.
// The result stays in the internal data representation until the host returns it.
func ReduceSearchPath(ctx context.Context, shards []*internalpb.SearchResults, info *reduce.ResultInfo, scoreRewritten bool) (*schemapb.SearchResultData, error) {
	ctx, sp := otel.Tracer(typeutil.ProxyRole).Start(ctx, "reduceResults")
	defer sp.End()
	parts, err := decodeSearchResults(ctx, shards, info.GetNq())
	if err != nil {
		mlog.Warn(ctx, "failed to decode search results", mlog.Err(err))
		return nil, err
	}
	if len(parts) == 0 {
		return &schemapb.SearchResultData{NumQueries: info.GetNq(), Topks: make([]int64, info.GetNq())}, nil
	}
	return ReduceSearchData(ctx, parts, info, scoreRewritten)
}

func decodeSearchResults(ctx context.Context, searchResults []*internalpb.SearchResults, nq int64) ([]*schemapb.SearchResultData, error) {
	ctx, sp := otel.Tracer(typeutil.ProxyRole).Start(ctx, "decodeSearchResults")
	defer sp.End()
	tr := timerecord.NewTimeRecorder("decodeSearchResults")
	results := make([]*schemapb.SearchResultData, 0)
	for i, partialSearchResult := range searchResults {
		// The delegator can provide either decoded data or serialized bytes.
		data := partialSearchResult.GetResultData()
		if data == nil {
			blob := partialSearchResult.GetSlicedBlob()
			if blob == nil {
				continue
			}
			data = &schemapb.SearchResultData{}
			if err := resource.UnmarshalSearchResultData(blob, data); err != nil {
				return nil, err
			}
		}
		normalized, err := reduce.NormalizeSearchResultTopks(data, nq)
		if err != nil {
			return nil, merr.Wrapf(err, "decode search result %d", i)
		}
		results = append(results, normalized)
	}
	tr.CtxElapse(ctx, "decodeSearchResults done")
	return results, nil
}

func checkSearchResultData(data *schemapb.SearchResultData, nq int64, topk int64, pkHitNum int) error {
	if data.NumQueries != nq {
		// The result shape comes from querynode/segcore, never from the request:
		// a mismatch is an internal protocol violation, not user input.
		return merr.WrapErrServiceInternalMsg("search result's nq(%d) mis-match with %d", data.NumQueries, nq)
	}
	if data.TopK != topk {
		return merr.WrapErrServiceInternalMsg("search result's topk(%d) mis-match with %d", data.TopK, topk)
	}

	if len(data.Scores) != pkHitNum {
		return merr.WrapErrServiceInternalMsg("search result's score length invalid, score length=%d, expectedLength=%d",
			len(data.Scores), pkHitNum)
	}
	return nil
}

func selectHighestScoreIndex(subSearchResultData []*schemapb.SearchResultData, subSearchNqOffset [][]int64, cursors []int64, qi int64) (int, int64) {
	var (
		subSearchIdx        = -1
		resultDataIdx int64 = -1
	)
	var maxScore float32
	for i := range cursors {
		if cursors[i] >= subSearchResultData[i].Topks[qi] {
			continue
		}
		sIdx := subSearchNqOffset[i][qi] + cursors[i]
		sScore := subSearchResultData[i].Scores[sIdx]

		// The first available hit also handles scores at the float32 minimum.
		if subSearchIdx == -1 || sScore > maxScore || (sScore == maxScore && typeutil.CompareSearchResultTieKey(
			subSearchResultData[i], sIdx, subSearchResultData[subSearchIdx], resultDataIdx)) {
			subSearchIdx, resultDataIdx, maxScore = i, sIdx, sScore
		}
	}
	return subSearchIdx, resultDataIdx
}

// RegroupFinalSearchResult arranges already-selected hits by group without ranking them again.
func RegroupFinalSearchResult(data *schemapb.SearchResultData, groupByFieldIDs []int64) (*schemapb.SearchResultData, error) {
	if typeutil.GetSizeOfIDs(data.GetIds()) == 0 {
		return data, nil
	}
	extractKey := buildMultiGroupKeyExtractor(data, groupByFieldIDs)
	rows := make([]reduce.RowRef, 0, len(data.GetScores()))
	var start int64
	for _, count := range data.GetTopks() {
		groups := make(map[uint64][]*multiGroupEntry)
		var groupOrder []*multiGroupEntry
		for row := start; row < start+count; row++ {
			hash, values := extractKey(int(row))
			group := findMultiGroupEntry(groups[hash], values)
			if group == nil {
				group = &multiGroupEntry{values: values}
				groups[hash] = append(groups[hash], group)
				groupOrder = append(groupOrder, group)
			}
			group.refs = append(group.refs, reduce.RowRef{RowIdx: row})
		}
		for _, group := range groupOrder {
			rows = append(rows, group.refs...)
		}
		start += count
	}
	grouped := &schemapb.SearchResultData{
		NumQueries: data.GetNumQueries(), TopK: data.GetTopK(), Topks: data.GetTopks(),
		Ids: &schemapb.IDs{}, Scores: make([]float32, 0, len(rows)),
		FieldsData:   typeutil.PrepareResultFieldData(data.GetFieldsData(), int64(len(rows))),
		OutputFields: data.GetOutputFields(), PrimaryFieldName: data.GetPrimaryFieldName(),
		AllSearchCount: data.GetAllSearchCount(),
	}
	computer := typeutil.NewFieldDataIdxComputer(data.GetFieldsData())
	for _, row := range rows {
		typeutil.AppendPKs(grouped.Ids, typeutil.GetPK(data.GetIds(), row.RowIdx))
		grouped.Scores = append(grouped.Scores, data.GetScores()[row.RowIdx])
		if len(grouped.FieldsData) > 0 {
			typeutil.AppendFieldData(grouped.FieldsData, data.GetFieldsData(), row.RowIdx, computer.Compute(row.RowIdx)...)
		}
		if data.GetElementIndices() != nil {
			if grouped.ElementIndices == nil {
				grouped.ElementIndices = &schemapb.LongArray{}
			}
			grouped.ElementIndices.Data = append(grouped.ElementIndices.Data, data.GetElementIndices().GetData()[row.RowIdx])
		}
	}
	if err := reduce.WriteGroupByFieldValues(grouped, rows, []*schemapb.SearchResultData{data}, groupByFieldIDs); err != nil {
		return nil, merr.Wrap(err, "assemble final Search Group By fields")
	}
	return grouped, nil
}

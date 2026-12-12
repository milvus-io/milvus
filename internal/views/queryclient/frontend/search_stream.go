package frontend

import (
	"context"
	"io"
	"math"
	"sync"

	"github.com/cockroachdb/errors"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/function/chain"
	"github.com/milvus-io/milvus/internal/util/reduce"
	searchreducestream "github.com/milvus-io/milvus/internal/util/searchutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/views/viewquery"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func getLastBound(result *milvuspb.SearchResults, incomingLastBound *float32, metricType string) float32 {
	len := len(result.Results.Scores)
	if len > 0 && result.GetResults().GetNumQueries() == 1 {
		return result.Results.Scores[len-1]
	}
	// if no results found and incoming last bound is not nil, return it
	if incomingLastBound != nil {
		return *incomingLastBound
	}
	// if no results found and it is the first call, return the closest bound
	if metric.PositivelyRelated(metricType) {
		return math.MaxFloat32
	}
	return -math.MaxFloat32
}

// appendFinalSearchChunk appends one already-reduced, ordered CHUNK to the final unary Search response.
// It does not rank or reduce hits. It applies offset and limit per query across CHUNK boundaries,
// copies the selected result data and metadata, restores non-rewritten distances,
// and returns appended field-data bytes for maxOutputSize accounting.
func appendFinalSearchChunk(
	output *schemapb.SearchResultData,
	chunk *schemapb.SearchResultData,
	seenPerQuery []int64,
	offset int64,
	limit int64,
	scoreInfo searchScoreInfo,
	preserveCandidates bool,
) (int64, error) {
	if chunk.GetNumQueries() != output.GetNumQueries() {
		return 0, merr.WrapErrServiceInternalMsg("Search CHUNK nq %d does not match final result nq %d", chunk.GetNumQueries(), output.GetNumQueries())
	}
	chunkTopks := chunk.GetTopks()
	if len(chunkTopks) != len(seenPerQuery) || len(chunkTopks) != len(output.Topks) {
		return 0, merr.WrapErrServiceInternalMsg("Search CHUNK has %d per-query hit counts, expected %d counters and %d output counts", len(chunkTopks), len(seenPerQuery), len(output.Topks))
	}

	hitCount := typeutil.GetSizeOfIDs(chunk.GetIds())
	if len(chunk.GetScores()) != hitCount {
		return 0, merr.WrapErrServiceInternalMsg("Search CHUNK score count %d does not match hit count %d", len(chunk.GetScores()), hitCount)
	}
	if chunk.GetElementIndices() != nil && len(chunk.GetElementIndices().GetData()) != hitCount {
		return 0, merr.WrapErrServiceInternalMsg("Search CHUNK element index count %d does not match hit count %d", len(chunk.GetElementIndices().GetData()), hitCount)
	}

	totalTopK := int64(0)
	for _, count := range chunkTopks {
		if count < 0 {
			return 0, merr.WrapErrServiceInternalMsg("Search CHUNK contains a negative per-query hit count %d", count)
		}
		totalTopK += count
	}
	if totalTopK != int64(hitCount) {
		return 0, merr.WrapErrServiceInternalMsg("Search CHUNK Topks total %d does not match hit count %d", totalTopK, hitCount)
	}

	if len(output.GetOutputFields()) == 0 {
		output.OutputFields = append([]string(nil), chunk.GetOutputFields()...)
	}
	if output.GetPrimaryFieldName() == "" {
		output.PrimaryFieldName = chunk.GetPrimaryFieldName()
	}
	output.AllSearchCount += chunk.GetAllSearchCount()

	var fieldIndexComputer *typeutil.FieldDataIdxComputer
	if len(chunk.GetFieldsData()) > 0 {
		if len(output.GetFieldsData()) == 0 {
			output.FieldsData = typeutil.PrepareResultFieldData(chunk.GetFieldsData(), output.GetNumQueries()*limit)
		}
		if len(output.GetFieldsData()) != len(chunk.GetFieldsData()) {
			return 0, merr.WrapErrServiceInternalMsg("Search CHUNK field count %d does not match final result field count %d", len(chunk.GetFieldsData()), len(output.GetFieldsData()))
		}
		fieldIndexComputer = typeutil.NewFieldDataIdxComputer(chunk.GetFieldsData())
	} else if len(output.GetFieldsData()) > 0 && hitCount > 0 {
		return 0, merr.WrapErrServiceInternalMsg("Search CHUNK is missing fields present in earlier CHUNKs")
	}
	chunkGroups := chunk.GetGroupByFieldValues()
	if len(chunkGroups) == 0 && chunk.GetGroupByFieldValue() != nil {
		chunkGroups = []*schemapb.FieldData{chunk.GetGroupByFieldValue()}
	}
	var groupIndexComputer *typeutil.FieldDataIdxComputer
	if len(chunkGroups) > 0 {
		if len(output.GetGroupByFieldValues()) == 0 {
			output.GroupByFieldValues = typeutil.PrepareResultFieldData(chunkGroups, output.GetNumQueries()*limit)
		}
		if len(output.GetGroupByFieldValues()) != len(chunkGroups) {
			return 0, merr.WrapErrServiceInternalMsg("Search Chunk group-by field count changed")
		}
		groupIndexComputer = typeutil.NewFieldDataIdxComputer(chunkGroups)
	} else if len(output.GetGroupByFieldValues()) > 0 && hitCount > 0 {
		return 0, merr.WrapErrServiceInternalMsg("Search Chunk is missing group-by fields")
	}

	negateScore := shouldRestoreDistance(scoreInfo.MetricType, scoreInfo.Rewritten)
	rowIndex := int64(0)
	var appendedSize int64
	for queryIndex := range seenPerQuery {
		seen := &seenPerQuery[queryIndex]
		count := chunkTopks[queryIndex]
		for i := int64(0); i < count; i++ {
			include := preserveCandidates || (*seen >= offset && output.Topks[queryIndex] < limit)
			*seen++
			if !include {
				rowIndex++
				continue
			}

			if fieldIndexComputer != nil {
				fieldIndexes := fieldIndexComputer.Compute(rowIndex)
				appendedSize += typeutil.AppendFieldData(output.FieldsData, chunk.GetFieldsData(), rowIndex, fieldIndexes...)
			}
			if groupIndexComputer != nil {
				// A Chunk with no nulls may omit validity; keep it aligned across Chunks.
				for i, field := range chunkGroups {
					dst := output.GroupByFieldValues[i]
					valid := typeutil.GetFieldDataValidData(dst)
					if len(typeutil.GetFieldDataValidData(field)) == 0 {
						if len(valid) > 0 {
							typeutil.SetFieldDataValidData(dst, append(valid, true))
						}
					} else if len(valid) == 0 {
						valid = make([]bool, typeutil.GetSizeOfIDs(output.Ids))
						for j := range valid {
							valid[j] = true
						}
						typeutil.SetFieldDataValidData(dst, valid)
					}
				}
				fieldIndexes := groupIndexComputer.Compute(rowIndex)
				appendedSize += typeutil.AppendFieldData(output.GroupByFieldValues, chunkGroups, rowIndex, fieldIndexes...)
			}
			typeutil.AppendPKs(output.Ids, typeutil.GetPK(chunk.GetIds(), rowIndex))
			score := chunk.GetScores()[rowIndex]
			if negateScore {
				score *= -1
			}
			output.Scores = append(output.Scores, score)
			if chunk.GetElementIndices() != nil {
				if output.ElementIndices == nil {
					output.ElementIndices = &schemapb.LongArray{Data: make([]int64, 0, output.GetNumQueries()*limit)}
				}
				output.ElementIndices.Data = append(output.ElementIndices.Data, chunk.GetElementIndices().GetData()[rowIndex])
			}
			output.Topks[queryIndex]++
			rowIndex++
		}
	}
	return appendedSize, nil
}

func (t *SearchPlan) consumeSearchResultStream(
	stream searchreducestream.ReduceStream,
	request *internalpb.SearchRequest,
	scoreInfo searchScoreInfo,
	collectMetadata func(*internalpb.SearchResults),
) (*milvuspb.SearchResults, searchScoreInfo, error) {
	preserveCandidates := t.GetIsAdvanced() && (t.GetGroupByFieldId() > 0 || len(t.GetGroupByFieldIds()) > 0 || request.GetGroupByFieldId() > 0 || len(request.GetGroupByFieldIds()) > 0)
	offset := request.GetOffset()
	limit := request.GetTopk() - offset
	groupByFieldIDs := request.GetGroupByFieldIds()
	if len(groupByFieldIDs) == 0 && request.GetGroupByFieldId() > 0 {
		groupByFieldIDs = []int64{request.GetGroupByFieldId()}
	}
	if len(groupByFieldIDs) > 0 {
		offset = 0 // The final ReduceStream applies group offset before emitting hits.
		if len(t.orderByFields) > 0 {
			limit = request.GetTopk()
		}
		limit *= max(1, request.GetGroupSize())
	} else if len(t.orderByFields) > 0 {
		offset = 0
		limit = request.GetTopk()
	}
	if limit <= 0 {
		return nil, scoreInfo, merr.WrapErrServiceInternalMsg("invalid final Search limit %d", limit)
	}

	data := &schemapb.SearchResultData{
		NumQueries: request.GetNq(),
		TopK:       limit,
		Ids:        &schemapb.IDs{},
		Scores:     make([]float32, 0, request.GetNq()*limit),
		Topks:      make([]int64, request.GetNq()),
	}
	seenPerQuery := make([]int64, request.GetNq())
	var resultSize int64
	for {
		chunk, recvErr := stream.Recv()
		if errors.Is(recvErr, io.EOF) {
			break
		}
		if recvErr != nil {
			return nil, scoreInfo, recvErr
		}
		if chunk == nil || chunk.GetResultData() == nil {
			return nil, scoreInfo, merr.WrapErrServiceInternalMsg("final ReduceStream returned a CHUNK without result data")
		}

		collectMetadata(chunk)
		if chunk.GetMetricType() != "" {
			scoreInfo = newSearchScoreInfo(chunk.GetMetricType(), scoreInfo.Rewritten)
		}
		appendedSize, appendErr := appendFinalSearchChunk(
			data,
			chunk.GetResultData(),
			seenPerQuery,
			offset,
			limit,
			scoreInfo,
			preserveCandidates,
		)
		if appendErr != nil {
			return nil, scoreInfo, appendErr
		}
		resultSize += appendedSize
		if resultSize > t.Runtime.MaxOutputSize {
			return nil, scoreInfo, merr.WrapErrParameterInvalidMsg(
				"search results exceed the maxOutputSize Limit %d", t.Runtime.MaxOutputSize)
		}

		// Hits arrive in query order: earlier vectors are complete even if they had fewer hits.
		if !preserveCandidates && (len(data.Topks) == 0 || data.Topks[len(data.Topks)-1] == limit) {
			break
		}
	}
	if preserveCandidates {
		data.TopK = request.GetTopk()
	} else if len(data.GetTopks()) > 0 {
		data.TopK = data.GetTopks()[len(data.GetTopks())-1]
	}
	// Composite-key aggregation preserves Batch's accepted-hit walk order.
	if !preserveCandidates && len(groupByFieldIDs) > 0 && (t.aggCtx == nil || len(groupByFieldIDs) == 1) {
		var err error
		data, err = regroupFinalSearchResult(data, groupByFieldIDs)
		if err != nil {
			return nil, scoreInfo, err
		}
	}
	return &milvuspb.SearchResults{
		Status:  merr.Success(),
		Results: data,
	}, scoreInfo, nil
}

func (t *SearchPlan) consumeHybridResultStreams(
	request *internalpb.SearchRequest,
	streams []searchreducestream.ReduceStream,
	collectMetadata func(*internalpb.SearchResults),
) (results []*milvuspb.SearchResults, scoreInfos []searchScoreInfo, err error) {
	var closeOnce, failOnce sync.Once
	var closeErr, receiveErr error
	closeStreams := func() {
		closeOnce.Do(func() {
			for _, stream := range streams {
				if stream != nil {
					closeErr = merr.Combine(closeErr, stream.Close())
				}
			}
		})
	}
	defer func() {
		closeStreams()
		if err == nil {
			err = closeErr
		} else if closeErr != nil {
			mlog.Warn(context.Background(), "failed to close Hybrid Search result streams", mlog.Err(closeErr))
		}
	}()
	requests, err := viewquery.BuildSubSearchRequests(request)
	if err != nil {
		return nil, nil, err
	}
	if len(streams) != len(requests) {
		return nil, nil, merr.WrapErrServiceInternalMsg("Hybrid result stream count does not match sub-search count")
	}
	for _, stream := range streams {
		if stream == nil {
			return nil, nil, merr.WrapErrServiceInternalMsg("Hybrid result contains a nil sub-search stream")
		}
	}
	results = make([]*milvuspb.SearchResults, len(streams))
	scoreInfos = make([]searchScoreInfo, len(streams))
	rewritten := t.subSearchScoresRewritten()
	var metadataMu sync.Mutex
	var group errgroup.Group
	for index, stream := range streams {
		group.Go(func() error {
			var recvErr error
			scoreInfo := newSearchScoreInfo(requests[index].GetMetricType(), scoreRewrittenAt(rewritten, index))
			results[index], scoreInfos[index], recvErr = t.consumeSearchResultStream(stream, requests[index], scoreInfo, func(chunk *internalpb.SearchResults) {
				metadataMu.Lock()
				defer metadataMu.Unlock()
				collectMetadata(chunk)
			})
			if recvErr != nil {
				failOnce.Do(func() {
					receiveErr = recvErr
					closeStreams()
				})
			}
			return recvErr
		})
	}
	if group.Wait() != nil {
		return nil, nil, receiveErr
	}
	return results, scoreInfos, nil
}

// regroupFinalSearchResult arranges already-selected hits by group without ranking them again.
func regroupFinalSearchResult(data *schemapb.SearchResultData, groupByFieldIDs []int64) (*schemapb.SearchResultData, error) {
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

// ScanRequest preserves the user's ORDER BY offset for final sorting.
func (p *SearchPlan) ScanRequest(req *internalpb.SearchRequest) *internalpb.SearchRequest {
	if len(p.orderByFields) > 0 && (req.GetGroupByFieldId() > 0 || len(req.GetGroupByFieldIds()) > 0) {
		req = proto.CloneOf(req)
		req.Offset = 0
	}
	return req
}

// ConsumeSearchStreams joins all stream receivers before returning, including
// failed receivers whose shard selection could still be changing.
func (p *SearchPlan) ConsumeSearchStreams(req *internalpb.SearchRequest, s searchreducestream.ReduceStream, subs []searchreducestream.ReduceStream, metadata func(*internalpb.SearchResults)) (*Candidates, error, error) {
	if subs != nil {
		results, scores, err := p.consumeHybridResultStreams(req, subs, metadata)
		for _, r := range results {
			fillFieldNames(p.schema.CollectionSchema, r.GetResults())
		}
		return &Candidates{results, scores}, err, nil
	}
	info := newSearchScoreInfo(req.GetMetricType(), chain.QueryNodeChainsWriteScore(p.request.GetFunctionChains()))
	r, info, err := p.consumeSearchResultStream(s, req, info, metadata)
	closeErr := s.Close()
	if err == nil && closeErr == nil {
		fillFieldNames(p.schema.CollectionSchema, r.Results)
	}
	return &Candidates{[]*milvuspb.SearchResults{r}, []searchScoreInfo{info}}, err, closeErr
}

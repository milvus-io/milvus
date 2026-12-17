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
	"sort"
	"strings"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// ElementCollapseNode preserves native (PK, element index) keys for paths
// searching elements of a single struct. Mixed searches fuse document scores.
func ElementCollapseNode(id dag.NodeID, input dag.Ref[*frame.SearchFrame], infos []frame.HybridSubSearchInfo) dag.Node[*frame.SearchFrame] {
	elementLevel := frame.InferElementLevelHybrid(infos)
	return searchNode(id, frame.KindCompute, input, func(_ context.Context, f *frame.SearchFrame) (*frame.SearchFrame, error) {
		if len(f.Scores) != len(f.Results) {
			return nil, merr.WrapErrServiceInternalMsg("element best collapse: score info length (%d) does not match results length (%d)", len(f.Scores), len(f.Results))
		}
		collapsed := make([]*schemapb.SearchResultData, len(f.Results))
		for i, result := range f.Results {
			var err error
			if elementLevel {
				collapsed[i], err = normalizeElementLevelHybridResult(result)
			} else {
				info := f.Scores[i]
				var config frame.ElementCollapseSpec
				if i < len(infos) {
					config = infos[i].Collapse
				}
				// Strategy eligibility follows the original metric, even for rewritten scores.
				if err := frame.ValidateElementCollapseMetricType(config, info.MetricType); err != nil {
					return nil, err
				}
				collapsed[i], err = collapseElements(result, info, config)
			}
			if err != nil {
				return nil, merr.Wrapf(err, "element best collapse: result[%d]", i)
			}
		}
		return withResults(f, collapsed...), nil
	})
}

type bestElementHit struct {
	rowIdx    int64
	score     float32
	order     int
	aggregate float32
}

type rowIdxComputeItem struct {
	outputIdx int
	rowIdx    int64
}

func computeFieldIdxsByOriginalOrder(rowIdxs []int64, compute func(int64) []int64) [][]int64 {
	items := make([]rowIdxComputeItem, 0, len(rowIdxs))
	for i, rowIdx := range rowIdxs {
		items = append(items, rowIdxComputeItem{
			outputIdx: i,
			rowIdx:    rowIdx,
		})
	}
	sort.SliceStable(items, func(i, j int) bool {
		return items[i].rowIdx < items[j].rowIdx
	})

	fieldIdxsByOutput := make([][]int64, len(rowIdxs))
	for _, item := range items {
		fieldIdxsByOutput[item.outputIdx] = append([]int64(nil), compute(item.rowIdx)...)
	}
	return fieldIdxsByOutput
}

func collapseElements(data *schemapb.SearchResultData, info frame.ScoreInfo, config frame.ElementCollapseSpec) (*schemapb.SearchResultData, error) {
	if data.GetElementIndices() == nil {
		return data, nil
	}
	largerScoreIsBetter := info.LargerIsBetter()
	topks := data.GetTopks()
	totalRows := int64(0)
	for _, topk := range topks {
		totalRows += topk
	}

	if totalRows == 0 {
		return &schemapb.SearchResultData{
			NumQueries:              data.GetNumQueries(),
			TopK:                    0,
			Topks:                   append([]int64(nil), topks...),
			FieldsData:              []*schemapb.FieldData{},
			Scores:                  []float32{},
			OutputFields:            append([]string(nil), data.GetOutputFields()...),
			AllSearchCount:          data.GetAllSearchCount(),
			PrimaryFieldName:        data.GetPrimaryFieldName(),
			SearchIteratorV2Results: data.GetSearchIteratorV2Results(),
		}, nil
	}

	if strings.TrimSpace(info.MetricType) == "" {
		return nil, merr.WrapErrServiceInternal("element best collapse: missing metric type for element-level result")
	}

	if typeutil.GetSizeOfIDs(data.GetIds()) < int(totalRows) {
		return nil, merr.WrapErrServiceInternalMsg("element best collapse: ids length (%d) is less than total rows (%d)",
			typeutil.GetSizeOfIDs(data.GetIds()), totalRows)
	}
	if int64(len(data.GetScores())) < totalRows {
		return nil, merr.WrapErrServiceInternalMsg("element best collapse: scores length (%d) is less than total rows (%d)",
			len(data.GetScores()), totalRows)
	}
	if int64(len(data.GetElementIndices().GetData())) < totalRows {
		return nil, merr.WrapErrServiceInternalMsg("element best collapse: element_indices length (%d) is less than total rows (%d)",
			len(data.GetElementIndices().GetData()), totalRows)
	}
	if len(data.GetDistances()) > 0 && int64(len(data.GetDistances())) < totalRows {
		return nil, merr.WrapErrServiceInternalMsg("element best collapse: distances length (%d) is less than total rows (%d)",
			len(data.GetDistances()), totalRows)
	}
	if len(data.GetRecalls()) > 0 && int64(len(data.GetRecalls())) < totalRows {
		return nil, merr.WrapErrServiceInternalMsg("element best collapse: recalls length (%d) is less than total rows (%d)",
			len(data.GetRecalls()), totalRows)
	}

	output := &schemapb.SearchResultData{
		NumQueries:              data.GetNumQueries(),
		Topks:                   make([]int64, 0, len(topks)),
		FieldsData:              typeutil.PrepareResultFieldData(data.GetFieldsData(), totalRows),
		Scores:                  make([]float32, 0, totalRows),
		Ids:                     &schemapb.IDs{},
		OutputFields:            append([]string(nil), data.GetOutputFields()...),
		AllSearchCount:          data.GetAllSearchCount(),
		PrimaryFieldName:        data.GetPrimaryFieldName(),
		SearchIteratorV2Results: data.GetSearchIteratorV2Results(),
	}
	if len(data.GetDistances()) > 0 {
		output.Distances = make([]float32, 0, totalRows)
	}
	if len(data.GetRecalls()) > 0 {
		output.Recalls = make([]float32, 0, totalRows)
	}

	idxComputer := typeutil.NewFieldDataIdxComputer(data.GetFieldsData())
	offset := int64(0)
	for _, topk := range topks {
		grouped := make(map[any][]bestElementHit)
		groupOrder := make(map[any]int)
		for i := int64(0); i < topk; i++ {
			rowIdx := offset + i
			pk := typeutil.GetPK(data.GetIds(), rowIdx)
			if pk == nil {
				continue
			}
			score := data.GetScores()[rowIdx]
			if _, ok := grouped[pk]; !ok {
				groupOrder[pk] = int(i)
			}
			grouped[pk] = append(grouped[pk], bestElementHit{
				rowIdx: rowIdx,
				score:  score,
				order:  int(i),
			})
		}

		hits := make([]bestElementHit, 0, len(grouped))
		for pk, pkHits := range grouped {
			hit := aggregateElementHits(pkHits, config, largerScoreIsBetter)
			hit.order = groupOrder[pk]
			hits = append(hits, hit)
		}
		sort.SliceStable(hits, func(i, j int) bool {
			if hits[i].aggregate != hits[j].aggregate {
				return isBetterElementScore(hits[i].aggregate, hits[j].aggregate, largerScoreIsBetter)
			}
			return hits[i].order < hits[j].order
		})

		output.Topks = append(output.Topks, int64(len(hits)))
		if int64(len(hits)) > output.TopK {
			output.TopK = int64(len(hits))
		}

		var fieldIdxsByOutput [][]int64
		if len(data.GetFieldsData()) > 0 {
			rowIdxs := make([]int64, 0, len(hits))
			for _, hit := range hits {
				rowIdxs = append(rowIdxs, hit.rowIdx)
			}
			fieldIdxsByOutput = computeFieldIdxsByOriginalOrder(rowIdxs, idxComputer.Compute)
		}

		for i, hit := range hits {
			typeutil.AppendIDs(output.Ids, data.GetIds(), int(hit.rowIdx))
			output.Scores = append(output.Scores, hit.aggregate)
			// For aggregate collapse strategies, Score is the row aggregate while
			// Distance/Recall keep the representative best element's values.
			if len(data.GetDistances()) > 0 {
				output.Distances = append(output.Distances, data.GetDistances()[hit.rowIdx])
			}
			if len(data.GetRecalls()) > 0 {
				output.Recalls = append(output.Recalls, data.GetRecalls()[hit.rowIdx])
			}
			if len(data.GetFieldsData()) > 0 {
				typeutil.AppendFieldData(output.FieldsData, data.GetFieldsData(), hit.rowIdx, fieldIdxsByOutput[i]...)
			}
		}
		offset += topk
	}

	return output, nil
}

func aggregateElementHits(hits []bestElementHit, config frame.ElementCollapseSpec, largerScoreIsBetter bool) bestElementHit {
	if len(hits) == 0 {
		return bestElementHit{}
	}

	bestHits := append([]bestElementHit(nil), hits...)
	sort.SliceStable(bestHits, func(i, j int) bool {
		if bestHits[i].score != bestHits[j].score {
			return isBetterElementScore(bestHits[i].score, bestHits[j].score, largerScoreIsBetter)
		}
		return bestHits[i].order < bestHits[j].order
	})

	switch config.Strategy {
	case frame.ElementCollapseSum, frame.ElementCollapseAvg:
		sum := float32(0)
		for _, hit := range hits {
			sum += hit.score
		}
		selected := bestHits[0]
		selected.aggregate = sum
		if config.Strategy == frame.ElementCollapseAvg {
			selected.aggregate = sum / float32(len(hits))
		}
		return selected
	case frame.ElementCollapseTopKSum, frame.ElementCollapseTopKAvg:
		k := config.TopK
		if k <= 0 || k > len(bestHits) {
			k = len(bestHits)
		}
		sum := float32(0)
		for _, hit := range bestHits[:k] {
			sum += hit.score
		}
		selected := bestHits[0]
		selected.aggregate = sum
		if config.Strategy == frame.ElementCollapseTopKAvg {
			selected.aggregate = sum / float32(k)
		}
		return selected
	default:
		selected := bestHits[0]
		selected.aggregate = selected.score
		return selected
	}
}

func normalizeElementLevelHybridResult(data *schemapb.SearchResultData) (*schemapb.SearchResultData, error) {
	if data == nil {
		return nil, nil
	}
	totalRows := int64(0)
	for _, topk := range data.GetTopks() {
		totalRows += topk
	}
	if totalRows == 0 {
		if data.GetElementIndices() != nil {
			return data, nil
		}
		output := frame.CopySearchData(data)
		output.ElementIndices = &schemapb.LongArray{}
		return output, nil
	}
	if typeutil.GetSizeOfIDs(data.GetIds()) < int(totalRows) {
		return nil, merr.WrapErrServiceInternalMsg("element-level hybrid: ids length (%d) is less than total rows (%d)",
			typeutil.GetSizeOfIDs(data.GetIds()), totalRows)
	}
	if data.GetElementIndices() == nil {
		return nil, merr.WrapErrServiceInternal("element-level hybrid: missing element_indices")
	}
	if int64(len(data.GetElementIndices().GetData())) < totalRows {
		return nil, merr.WrapErrServiceInternalMsg("element-level hybrid: element_indices length (%d) is less than total rows (%d)",
			len(data.GetElementIndices().GetData()), totalRows)
	}

	return data, nil
}

func isBetterElementScore(candidate, current float32, largerScoreIsBetter bool) bool {
	if largerScoreIsBetter {
		return candidate > current
	}
	return candidate < current
}

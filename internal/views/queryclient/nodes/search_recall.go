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

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// RecallComputeNode annotates a copy of the winning results. The ground
// truth contributes only IDs, never its read binding, plans or scan cost.
type RecallComputeNode struct {
	ID          dag.NodeID
	Primary     dag.Ref[*frame.SearchFrame]
	GroundTruth dag.Ref[*frame.SearchFrame]
	// Masks refer to the same original PK positions, even if the page
	// and the ground truth were collected on different read bindings.
	PrimaryValid, TruthValid []bool
}

func (n RecallComputeNode) Spec() dag.NodeSpec {
	return dag.NodeSpec{ID: n.ID, Kind: frame.KindCompute}.WithDeps(n.Primary, n.GroundTruth)
}

func (n RecallComputeNode) Run(_ context.Context, _ *dag.ExecContext, in dag.Inputs) (dag.Result[*frame.SearchFrame], error) {
	primary, err := dag.MustRead(in, n.Primary)
	if err != nil {
		return dag.Result[*frame.SearchFrame]{}, err
	}
	gt, err := dag.MustRead(in, n.GroundTruth)
	if err != nil {
		return dag.Result[*frame.SearchFrame]{}, err
	}
	if len(primary.Results) == 0 || primary.Results[0] == nil || len(gt.Results) == 0 || gt.Results[0] == nil {
		return dag.Result[*frame.SearchFrame]{}, merr.WrapErrServiceInternalMsg("recall requires primary and ground truth search results")
	}
	data := frame.CopySearchData(primary.Results[0])
	if err := n.compute(data, gt.Results[0]); err != nil {
		return dag.Result[*frame.SearchFrame]{}, err
	}
	out := *primary
	out.Results = slices.Clone(primary.Results)
	out.Results[0] = data
	return dag.Continue(&out), nil
}

// Only query boundaries need realignment after a change in NULL positions.
// Keep the hits flat and return recalls in the winner's compact layout.
func (n RecallComputeNode) compute(primary, truth *schemapb.SearchResultData) error {
	if slices.Equal(n.PrimaryValid, n.TruthValid) {
		return ComputeRecall(primary, truth)
	}
	page, err := recallRows(primary, n.PrimaryValid)
	if err != nil {
		return err
	}
	gt, err := recallRows(truth, n.TruthValid)
	if err != nil {
		return err
	}
	if err := ComputeRecall(page, gt); err != nil {
		return err
	}
	if len(n.PrimaryValid) > 0 {
		primary.Recalls = page.Recalls[:0]
		for i, valid := range n.PrimaryValid {
			if valid {
				primary.Recalls = append(primary.Recalls, page.Recalls[i])
			}
		}
	}
	return nil
}

func recallRows(data *schemapb.SearchResultData, valid []bool) (*schemapb.SearchResultData, error) {
	if len(valid) == 0 {
		return data, nil
	}
	topks, err := expandQueryValues(data.Topks, valid, "topks")
	if err != nil {
		return nil, err
	}
	return &schemapb.SearchResultData{NumQueries: int64(len(valid)), Topks: topks, Ids: data.Ids}, nil
}

// ComputeRecall writes per-query recall into an owned result envelope.
// The denominator is the actual hit count, including duplicate hits.
func ComputeRecall(results, gts *schemapb.SearchResultData) error {
	nq := results.GetNumQueries()
	if nq != gts.GetNumQueries() {
		return merr.WrapErrParameterInvalidMsg("num of queries is inconsistent between search results(%d) and ground truth(%d)", nq, gts.GetNumQueries())
	}
	ids, truth := results.GetIds(), gts.GetIds()
	if ids.GetIdField() == nil || truth.GetIdField() == nil {
		results.Recalls = make([]float32, nq)
		return nil
	}
	switch ids.GetIdField().(type) {
	case *schemapb.IDs_IntId:
		if _, ok := truth.GetIdField().(*schemapb.IDs_IntId); !ok {
			return merr.WrapErrParameterInvalidMsg("pk type is inconsistent between search results(int64) and ground truth(string)")
		}
		return recallByQuery(results, gts, ids.GetIntId().GetData(), truth.GetIntId().GetData())
	case *schemapb.IDs_StrId:
		if _, ok := truth.GetIdField().(*schemapb.IDs_StrId); !ok {
			return merr.WrapErrParameterInvalidMsg("pk type is inconsistent between search results(string) and ground truth(int64)")
		}
		return recallByQuery(results, gts, ids.GetStrId().GetData(), truth.GetStrId().GetData())
	default:
		return merr.WrapErrParameterInvalidMsg("unsupported pk type")
	}
}

func recallByQuery[T string | int64](results, gts *schemapb.SearchResultData, ids, truth []T) error {
	nq := results.GetNumQueries()
	if int64(len(results.Topks)) < nq || int64(len(gts.Topks)) < nq {
		return merr.WrapErrServiceInternalMsg("recall requires hit counts for %d queries", nq)
	}
	recalls := make([]float32, nq)
	for i := range recalls {
		k, g := results.Topks[i], gts.Topks[i]
		if k < 0 || k > int64(len(ids)) || g < 0 || g > int64(len(truth)) {
			return merr.WrapErrServiceInternalMsg("invalid recall hit counts for query %d", i)
		}
		if k > 0 {
			set := make(map[T]struct{}, g)
			for _, id := range truth[:g] {
				set[id] = struct{}{}
			}
			hits := 0
			for _, id := range ids[:k] {
				if _, ok := set[id]; ok {
					hits++
				}
			}
			recalls[i] = float32(hits) / float32(k)
		}
		ids, truth = ids[k:], truth[g:]
	}
	results.Recalls = recalls
	return nil
}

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

	"github.com/milvus-io/milvus/internal/util/function/embedding"
	"github.com/milvus-io/milvus/internal/util/function/models"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// EmbeddingNode runs only for functions producing a searched field. A nil
// output on bypass leaves the scan's original placeholders in effect.
type EmbeddingNode struct {
	ID            dag.NodeID
	Input         dag.Ref[*internalpb.SearchRequest]
	Binding       *frame.ReadBinding
	QueryFieldIDs []int64
}

func (n EmbeddingNode) Spec() dag.NodeSpec {
	return dag.NodeSpec{ID: n.ID, Kind: frame.KindModel}.WithDeps(n.Input)
}

func (n EmbeddingNode) Run(ctx context.Context, _ *dag.ExecContext, in dag.Inputs) (dag.Result[*frame.PackedPlaceholder], error) {
	req, err := dag.MustRead(in, n.Input)
	if err != nil {
		return dag.Result[*frame.PackedPlaceholder]{}, err
	}
	return n.Embed(ctx, req)
}

// Embed prepares placeholders only for the ANN paths that need a model.
func (n EmbeddingNode) Embed(ctx context.Context, req *internalpb.SearchRequest) (dag.Result[*frame.PackedPlaceholder], error) {
	schema := n.Binding.ReadSchema
	// The helper treats an empty ID list as a wildcard.
	if len(n.QueryFieldIDs) == 0 || !embedding.HasNonBM25AndMinHashFunctions(schema.GetFunctions(), n.QueryFieldIDs) {
		return dag.Skip[*frame.PackedPlaceholder](nil), nil
	}

	name := "Proxy-Search-call-function-udf"
	if len(req.SubReqs) > 0 {
		name = "Proxy-AdvancedSearch-call-function-udf"
	}
	ctx, span := otel.Tracer(typeutil.ProxyRole).Start(ctx, name)
	defer span.End()
	exec, err := embedding.NewFunctionExecutor(schema, nil, &models.ModelExtraInfo{
		ClusterID: paramtable.Get().CommonCfg.ClusterPrefix.GetValue(),
		DBName:    n.Binding.DBName,
	})
	if err != nil {
		return dag.Result[*frame.PackedPlaceholder]{}, err
	}
	span.AddEvent("Create-function-udf")

	// ProcessSearch writes the request, including individual hybrid paths.
	work := frame.CopySearchRequest(req)
	work.IsAdvanced = len(work.SubReqs) > 0
	work.PlaceholderGroup = slices.Clone(work.PlaceholderGroup)
	for _, sub := range work.SubReqs {
		sub.PlaceholderGroup = slices.Clone(sub.PlaceholderGroup)
	}
	if err := exec.ProcessSearch(ctx, work); err != nil {
		return dag.Result[*frame.PackedPlaceholder]{}, err
	}
	span.AddEvent("Call-function-udf")

	if len(work.SubReqs) == 0 {
		if err := frame.ValidateFunctionOutputDimensions(schema, work.PlaceholderGroup, work.FieldId); err != nil {
			return dag.Result[*frame.PackedPlaceholder]{}, err
		}
	}

	packed := &frame.PackedPlaceholder{
		Source:           frame.PlaceholderFromEmbedding,
		CollectionID:     n.Binding.CollectionID,
		SchemaVersion:    schema.GetVersion(),
		OrigNQ:           req.Nq,
		ValidNQ:          work.Nq,
		PlaceholderGroup: work.PlaceholderGroup,
		Nq:               work.Nq,
	}
	if len(work.SubReqs) > 0 {
		packed.SubPlaceholders = make([]frame.PackedPath, len(work.SubReqs))
		for i, sub := range work.SubReqs {
			// Raw paths were already checked by the compiler.
			if embedding.HasNonBM25AndMinHashFunctions(schema.GetFunctions(), []int64{sub.GetFieldId()}) {
				if err := frame.ValidateFunctionOutputDimensions(schema, sub.GetPlaceholderGroup(), sub.GetFieldId()); err != nil {
					return dag.Result[*frame.PackedPlaceholder]{}, err
				}
			}
			packed.SubPlaceholders[i] = frame.PackedPath{PlaceholderGroup: sub.PlaceholderGroup, Nq: sub.Nq}
		}
	}
	return dag.Continue(packed), nil
}

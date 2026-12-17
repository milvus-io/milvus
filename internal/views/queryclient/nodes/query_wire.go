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

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	resultutil "github.com/milvus-io/milvus/internal/util/typeutil"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type QueryWireFinalizeNode struct {
	ID    dag.NodeID
	Input dag.Ref[*frame.QueryFrame]
	Wire  frame.QueryWireSpec
}

func (n QueryWireFinalizeNode) Spec() dag.NodeSpec {
	return dag.NodeSpec{ID: n.ID, Kind: frame.KindShape}.WithDeps(n.Input)
}

func (n QueryWireFinalizeNode) Run(ctx context.Context, _ *dag.ExecContext, in dag.Inputs) (dag.Result[*frame.QueryResponse], error) {
	f, err := dag.MustRead(in, n.Input)
	if err != nil {
		return dag.Result[*frame.QueryResponse]{}, err
	}
	out, err := n.Finalize(ctx, f)
	if err != nil {
		return dag.Result[*frame.QueryResponse]{}, err
	}
	return dag.Continue(out), nil
}

// QueryResults is also the legacy QueryPipeline.Execute boundary. Append
// computed columns only after filling the stored columns for an empty page.
func (n QueryWireFinalizeNode) QueryResults(output *internalpb.RetrieveResults, schema *schemapb.CollectionSchema) (*milvuspb.QueryResults, error) {
	result := &milvuspb.QueryResults{Status: merr.Success(), FieldsData: typeutil.CopyFieldDataMetadata(output.GetFieldsData())}
	if output.GetElementLevel() {
		for _, indices := range output.GetElementIndices() {
			result.ElementIndices = append(result.ElementIndices, ConvertInternalElementIndicesToMilvus(indices))
		}
	}
	if err := resultutil.FillRetrieveResultIfEmpty(resultutil.NewMilvusResult(result), n.Wire.OutputFieldIDs, schema); err != nil {
		return nil, err
	}
	result.FieldsData = append(result.FieldsData, typeutil.CopyFieldDataMetadata(output.GetComputedResults())...)
	return result, nil
}

func (n QueryWireFinalizeNode) Finalize(ctx context.Context, f *frame.QueryFrame) (*frame.QueryResponse, error) {
	w := n.Wire
	schema := f.Binding.ReadSchema
	result, err := n.QueryResults(f.Result, schema)
	if err != nil {
		return nil, err
	}
	if err := convertGeometry(ctx, result.FieldsData); err != nil {
		return nil, err
	}
	result.OutputFields = slices.Clone(w.OutputFields)
	if w.CalcDistanceOutputName != "" {
		// Append the resolved distance column name only when the column actually
		// survived reduction (old QueryNodes in mixed-version clusters emit none).
		if RewriteCalcDistanceColumn(result, w.CalcDistanceOutputName) {
			result.OutputFields = append(result.OutputFields, w.CalcDistanceOutputName)
		}
	}
	if !w.Requery {
		result.FieldsData, result.OutputFields = ReconstructStructFieldData(ctx, result.FieldsData, result.OutputFields, schema)
		// QueryScan and PostProcess exports have no schema ID. Struct reconstruction
		// may already include them, and aggregates can also have a zero field ID.
		for _, field := range result.FieldsData {
			if field.GetFieldId() == 0 && !slices.Contains(result.OutputFields, field.GetFieldName()) {
				result.OutputFields = append(result.OutputFields, field.GetFieldName())
			}
		}
	}
	result.CollectionName = w.CollectionName
	result.PrimaryFieldName = w.PrimaryFieldName
	if w.OnReduced != nil {
		w.OnReduced()
	}
	if w.IsIterator && w.GuaranteeTimestamp == 0 {
		result.SessionTs = w.SessionTs
	}
	out := &frame.QueryResponse{QueryMeta: f.QueryMeta, Result: result}
	if w.Requery {
		return out, nil
	}
	components := w.TimeFields
	if len(components) == 0 {
		components = nil
	}
	if err := FormatTimeFields(ctx, result.FieldsData, w.Timezone, components); err != nil {
		return nil, err
	}
	if w.MaxOutputSize > 0 && int64(proto.Size(result)) > w.MaxOutputSize {
		return nil, merr.WrapErrParameterInvalidMsg("query results exceed the maxOutputSize Limit %d", w.MaxOutputSize)
	}
	if w.MeasureReturnedBytes {
		out.ReturnedBytes, err = storage.LogicalQueryResultBytes(result, schema)
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

// RewriteCalcDistanceColumn rewrites the reserved-FieldId synthetic column of a
// reduced query result into the Float32 distance column with the resolved name.
// It is needed for zero-row results where FillRetrieveResultIfEmpty fabricates a
// nameless Int64 column for the negative system FieldId; on non-empty results it
// is an idempotent no-op preserving FloatData and ValidData.
func RewriteCalcDistanceColumn(result *milvuspb.QueryResults, outputName string) bool {
	for i, fd := range result.GetFieldsData() {
		if fd.GetFieldId() != common.CalcDistanceFieldID {
			continue
		}
		var data *schemapb.FloatArray
		if floatData := fd.GetScalars().GetFloatData(); floatData != nil {
			data = floatData
		} else {
			data = &schemapb.FloatArray{}
		}
		rewritten := &schemapb.FieldData{
			Type:      schemapb.DataType_Float,
			FieldName: outputName,
			FieldId:   common.CalcDistanceFieldID,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_FloatData{FloatData: data},
				},
			},
		}
		typeutil.SetFieldDataValidData(rewritten, typeutil.GetFieldDataValidData(fd))
		result.FieldsData[i] = rewritten
		return true
	}
	return false
}

func ConvertInternalElementIndicesToMilvus(src *internalpb.ElementIndices) *milvuspb.ElementIndices {
	if src == nil {
		return nil
	}
	indices := src.GetIndices()
	data := make([]int64, len(indices))
	for i, v := range indices {
		data[i] = int64(v)
	}
	return &milvuspb.ElementIndices{Indices: &schemapb.LongArray{Data: data}}
}

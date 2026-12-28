package dql

import (
	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/function/chain"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// rerankMeta provides access to common rerank metadata.
// A nil rerankMeta means no reranking is configured.
type rerankMeta interface {
	GetInputFieldNames() []string
	GetInputFieldIDs() []int64
	GetInputPlan() *chain.DataFrameInputPlan
}

// Only MMR consumes stored vectors, and the chain can contain it once.
// Its inputs form one contiguous block in declaration order. Keep all
// scalar inputs in the initial search, including those consumed after MMR.
func splitMMRInputs(plan *chain.DataFrameInputPlan) (*chain.DataFrameInputPlan, []chain.ResolvedChainInput) {
	if plan == nil {
		return nil, nil
	}
	for start, input := range plan.Inputs {
		if input.VectorField == nil {
			continue
		}
		end := start + 1
		for end < len(plan.Inputs) && plan.Inputs[end].VectorField != nil {
			end++
		}
		// Clip the prefix so adding later scalars cannot overwrite the vectors.
		scalars := append(plan.Inputs[:start:start], plan.Inputs[end:]...)
		return &chain.DataFrameInputPlan{Inputs: scalars}, plan.Inputs[start:end:end]
	}
	return plan, nil
}

func queryNodeRerankFields(meta rerankMeta) []int64 {
	if meta == nil {
		return nil
	}
	plan, vectors := splitMMRInputs(meta.GetInputPlan())
	if len(vectors) == 0 {
		return meta.GetInputFieldIDs()
	}
	return plan.PhysicalFieldIDs()
}

// funcScoreRerankMeta holds rerank configuration from a FunctionScore proto.
type funcScoreRerankMeta struct {
	inputFieldNames []string
	inputFieldIDs   []int64
	inputPlan       *chain.DataFrameInputPlan
	funcScore       *schemapb.FunctionScore
	preparedMMR     *chain.MMRConfig
}

func (m *funcScoreRerankMeta) GetInputFieldNames() []string { return m.inputFieldNames }
func (m *funcScoreRerankMeta) GetInputFieldIDs() []int64    { return m.inputFieldIDs }
func (m *funcScoreRerankMeta) GetInputPlan() *chain.DataFrameInputPlan {
	return m.inputPlan
}

// legacyRerankMeta holds rerank configuration from legacy rank parameters.
type legacyRerankMeta struct {
	legacyParams []*commonpb.KeyValuePair
}

func (m *legacyRerankMeta) GetInputFieldNames() []string { return nil }
func (m *legacyRerankMeta) GetInputFieldIDs() []int64    { return nil }
func (m *legacyRerankMeta) GetInputPlan() *chain.DataFrameInputPlan {
	return nil
}

// newRerankMeta creates a rerankMeta from a FunctionScore proto.
// Returns nil if funcScore is nil, has no functions, or all functions are boost
// (boost is pushed down to QueryNode and doesn't need proxy-level reranking).
func newRerankMeta(schema *schemaInfo, funcScore *schemapb.FunctionScore) (rerankMeta, error) {
	upstream, mmr, err := chain.SplitRerankFunctions(funcScore)
	if err != nil || (upstream == nil && mmr == nil) {
		return nil, err
	}
	plan, err := newDataFrameInputPlanFromFieldNames(schema.SchemaHelper, upstream.GetInputFieldNames(), mmr)
	if err != nil {
		return nil, err
	}
	return &funcScoreRerankMeta{
		funcScore:       funcScore,
		inputFieldNames: plan.PhysicalFieldNames(),
		inputFieldIDs:   plan.PhysicalFieldIDs(),
		inputPlan:       plan,
	}, nil
}

// FunctionScore names refer to whole schema fields. Only the MMR stage can
// consume a vector. Use the cached schema lookup for both stages.
func newDataFrameInputPlanFromFieldNames(
	schema *typeutil.SchemaHelper,
	fieldNames []string,
	mmr *schemapb.FunctionSchema,
) (*chain.DataFrameInputPlan, error) {
	plan := &chain.DataFrameInputPlan{Inputs: make([]chain.ResolvedChainInput, 0, len(fieldNames)+len(mmr.GetInputFieldNames()))}
	add := func(name string, vector bool) error {
		field, err := schema.GetUserFieldFromName(name)
		if err != nil {
			return merr.WrapErrParameterInvalidMsg("function score input field %s not found in collection schema", name)
		}
		input := chain.ResolvedChainInput{
			LogicalName:   name,
			SourceFieldID: field.GetFieldID(),
			FieldName:     field.GetName(),
			DataType:      field.GetDataType(),
			Nullable:      field.GetNullable(),
		}
		if vector {
			if err := chain.ValidateMMRInputField(schema, field); err != nil {
				return err
			}
			input.VectorField = field
		} else if _, err := chain.ToArrowType(input.DataType); err != nil || input.DataType == schemapb.DataType_JSON {
			return merr.WrapErrParameterInvalidMsg("function score input field %q has unsupported field type %s", name, input.DataType.String())
		}
		plan.Inputs = append(plan.Inputs, input)
		return nil
	}
	seen := make(map[string]struct{}, len(fieldNames))
	for _, name := range fieldNames {
		if _, ok := seen[name]; ok {
			continue
		}
		if err := add(name, false); err != nil {
			return nil, err
		}
		seen[name] = struct{}{}
	}
	if mmr != nil {
		if err := chain.ValidateMMRFieldNames(mmr.GetInputFieldNames()); err != nil {
			return nil, err
		}
		for _, name := range mmr.GetInputFieldNames() {
			if err := add(name, true); err != nil {
				return nil, err
			}
		}
	}
	return plan, nil
}

// newRerankMetaFromLegacy creates a rerankMeta from legacy search rank parameters.
func newRerankMetaFromLegacy(params []*commonpb.KeyValuePair) rerankMeta {
	return &legacyRerankMeta{
		legacyParams: params,
	}
}

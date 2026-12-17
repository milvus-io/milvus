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
	"strings"

	"github.com/samber/lo"
	"github.com/tidwall/gjson"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/function/highlight"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// HighlightNode creates all analyzer requests and response columns per run.
// Empty field templates do not imply that there are any hits to highlight.
func HighlightNode(id dag.NodeID, input dag.Ref[*frame.SearchFrame], spec frame.HighlightSpec) dag.Node[*frame.SearchFrame] {
	kind := frame.KindAnalyzer
	if spec.Semantic != nil {
		kind = frame.KindModel
	}
	return dag.NewFuncNode(dag.NodeSpec{ID: id, Kind: kind}.WithDeps(input), func(ctx context.Context, _ *dag.ExecContext, in dag.Inputs) (dag.Result[*frame.SearchFrame], error) {
		f, err := dag.MustRead(in, input)
		if err != nil {
			return dag.Result[*frame.SearchFrame]{}, err
		}
		data := f.Results[0]
		rows := 0
		for _, n := range data.GetTopks() {
			rows += int(n)
		}
		if rows == 0 {
			return dag.Skip(f), nil
		}
		if len(data.GetFieldsData()) == 0 {
			return dag.Result[*frame.SearchFrame]{}, merr.WrapErrServiceInternalMsg("get highlight failed, field data is empty for non-empty search result")
		}
		out := frame.CopySearchData(data)
		if spec.Semantic != nil {
			out.HighlightResults, err = semanticHighlight(ctx, spec.Semantic, data, rows)
		} else {
			out.HighlightResults, err = lexicalHighlight(ctx, spec, data, rows)
		}
		if err != nil {
			return dag.Result[*frame.SearchFrame]{}, err
		}
		return dag.Continue(withResults(f, out)), nil
	})
}

func rowAlignedStringFieldData(fieldData *schemapb.FieldData, rowNum int) ([]string, error) {
	if fieldData == nil {
		return nil, merr.WrapErrServiceInternalMsg("get highlight failed, field data is nil")
	}

	data := fieldData.GetScalars().GetStringData().GetData()
	validData := typeutil.GetFieldDataValidData(fieldData)
	if len(validData) == 0 {
		if len(data) != rowNum {
			return nil, merr.WrapErrServiceInternalMsg(
				"get highlight failed, string field %s:%d has %d rows, expected %d",
				fieldData.GetFieldName(), fieldData.GetFieldId(), len(data), rowNum)
		}
		return append([]string(nil), data...), nil
	}

	if len(validData) != rowNum {
		return nil, merr.WrapErrServiceInternalMsg(
			"get highlight failed, string field %s:%d has ValidData length %d, expected %d",
			fieldData.GetFieldName(), fieldData.GetFieldId(), len(validData), rowNum)
	}

	validCount := lo.CountBy(validData, func(valid bool) bool { return valid })
	if len(data) != rowNum && len(data) != validCount {
		return nil, merr.WrapErrServiceInternalMsg(
			"get highlight failed, string field %s:%d has %d compact rows, expected %d valid rows",
			fieldData.GetFieldName(), fieldData.GetFieldId(), len(data), validCount)
	}

	iterator := typeutil.GetDataIterator(fieldData)
	texts := make([]string, rowNum)
	for i := range texts {
		if value := iterator(i); value != nil {
			text, ok := value.(string)
			if !ok {
				return nil, merr.WrapErrServiceInternalMsg(
					"get highlight failed, string field %s:%d has non-string data at row %d",
					fieldData.GetFieldName(), fieldData.GetFieldId(), i)
			}
			texts[i] = text
		}
	}
	return texts, nil
}

func lexicalHighlight(ctx context.Context, spec frame.HighlightSpec, data *schemapb.SearchResultData, rowNum int) ([]*commonpb.HighlightResult, error) {
	datas := data.GetFieldsData()
	req := &querypb.GetHighlightRequest{Topks: slices.Clone(data.GetTopks()), Tasks: make([]*querypb.HighlightTask, len(spec.Tasks))}
	for i, def := range spec.Tasks {
		task := proto.Clone(def.HighlightTask).(*querypb.HighlightTask)
		req.Tasks[i] = task
		textFieldDatas, ok := lo.Find(datas, func(data *schemapb.FieldData) bool { return data.FieldId == task.GetFieldId() })
		if !ok {
			return nil, merr.WrapErrParameterInvalidMsg("get highlight failed, text field not in output field %s: %d", task.GetFieldName(), task.GetFieldId())
		}
		texts, err := rowAlignedStringFieldData(textFieldDatas, rowNum)
		if err != nil {
			return nil, err
		}
		task.Texts = append(task.Texts, texts...)
		task.CorpusTextNum = int64(len(texts))

		nameFieldID := def.AnalyzerNameFieldID
		if nameFieldID > 0 {
			analyzerFieldDatas, ok := lo.Find(datas, func(data *schemapb.FieldData) bool { return data.FieldId == nameFieldID })
			if !ok {
				return nil, merr.WrapErrParameterInvalidMsg("get highlight failed, analyzer name field: %d for multi analyzer not in output field", nameFieldID)
			}
			analyzerNames, err := rowAlignedStringFieldData(analyzerFieldDatas, rowNum)
			if err != nil {
				return nil, err
			}
			for i, name := range analyzerNames {
				if name == "" {
					analyzerNames[i] = "default"
				}
			}
			task.AnalyzerNames = append(task.AnalyzerNames, analyzerNames...)
		}
	}

	response, err := spec.Analyzer.RunAnalyzer(ctx, req)
	if err != nil {
		return nil, err
	}
	if len(response.GetResults()) != len(req.Tasks)*rowNum {
		return nil, merr.WrapErrServiceInternalMsg("get highlight failed, result count %d does not match task count %d and row count %d", len(response.GetResults()), len(req.Tasks), rowNum)
	}
	out := make([]*commonpb.HighlightResult, len(req.Tasks))
	for i, task := range req.Tasks {
		def := spec.Tasks[i]
		def.HighlightTask = task
		rows := make([]*commonpb.HighlightData, rowNum)
		for j := range rows {
			rows[j] = buildStringFragments(def, j, response.Results[i*rowNum+j].GetFragments())
		}
		out[i] = &commonpb.HighlightResult{FieldName: task.GetFieldName(), Datas: rows}
	}
	return out, nil
}

func buildStringFragments(task frame.HighlightTaskSpec, idx int, frags []*querypb.HighlightFragment) *commonpb.HighlightData {
	startOffset := int(task.GetSearchTextNum()) + len(task.Queries)
	text := []rune(task.Texts[startOffset+idx])
	preTagsNum := len(task.PreTags)
	postTagsNum := len(task.PostTags)
	result := &commonpb.HighlightData{Fragments: make([]string, 0)}
	for _, frag := range frags {
		var fragString strings.Builder
		cursor := int(frag.GetStartOffset())
		for i := 0; i < len(frag.GetOffsets())/2; i++ {
			startOffset := int(frag.Offsets[i<<1])
			endOffset := int(frag.Offsets[(i<<1)+1])
			if cursor < startOffset {
				fragString.WriteString(string(text[cursor:startOffset]))
			}
			fragString.WriteString(string(task.PreTags[i%preTagsNum]))
			fragString.WriteString(string(text[startOffset:endOffset]))
			fragString.WriteString(string(task.PostTags[i%postTagsNum]))
			cursor = endOffset
		}
		if cursor < int(frag.GetEndOffset()) {
			fragString.WriteString(string(text[cursor:frag.GetEndOffset()]))
		}
		result.Fragments = append(result.Fragments, fragString.String())
	}
	return result
}

func semanticHighlight(ctx context.Context, model *highlight.SemanticHighlight, data *schemapb.SearchResultData, rowNum int) ([]*commonpb.HighlightResult, error) {
	datas := data.GetFieldsData()
	topks := data.GetTopks()
	var highlightResults []*commonpb.HighlightResult
	// Process schema fields
	for _, fieldID := range model.FieldIDs() {
		fieldDatas, ok := lo.Find(datas, func(data *schemapb.FieldData) bool { return data.FieldId == fieldID })
		if !ok {
			return nil, merr.WrapErrParameterInvalidMsg("get highlight failed, text field not in output field %d", fieldID)
		}
		texts, err := rowAlignedStringFieldData(fieldDatas, rowNum)
		if err != nil {
			return nil, err
		}
		fieldName := model.GetFieldName(fieldID)

		highlightResult, err := processFieldHighlight(ctx, model, fieldName, texts, topks)
		if err != nil {
			return nil, err
		}
		highlightResults = append(highlightResults, highlightResult)
	}

	// Process dynamic fields
	if model.HasDynamicFields() {
		// Find $meta field data
		dynamicFieldID := model.DynamicFieldID()
		metaFieldData, ok := lo.Find(datas, func(data *schemapb.FieldData) bool {
			return data.FieldId == dynamicFieldID || data.FieldName == common.MetaFieldName
		})
		if !ok {
			return nil, merr.WrapErrParameterInvalidMsg("get highlight failed, dynamic field ($meta) not in output field")
		}

		// Safely get JSON data with nil checks
		scalars := metaFieldData.GetScalars()
		if scalars == nil {
			return nil, merr.WrapErrServiceInternalMsg("get highlight failed, dynamic field ($meta) has no scalar data")
		}
		jsonData := scalars.GetJsonData()
		if jsonData == nil {
			return nil, merr.WrapErrServiceInternalMsg("get highlight failed, dynamic field ($meta) has no JSON data")
		}
		jsonDataBytes := jsonData.GetData()
		dynFieldNames := model.DynamicFieldNames()

		// Extract all dynamic fields in one pass to avoid parsing JSON multiple times
		allDynFieldTexts, err := extractMultipleDynamicFieldTexts(jsonDataBytes, dynFieldNames)
		if err != nil {
			return nil, err
		}

		for _, dynFieldName := range dynFieldNames {
			texts := allDynFieldTexts[dynFieldName]
			// Process slices documents by topks without checking that they sum to
			// len(documents), so an undersized $meta payload would go out of range
			// there. Fail with the same error the schema branch returns instead.
			if len(texts) != rowNum {
				return nil, merr.WrapErrServiceInternalMsg(
					"get highlight failed, dynamic field %s has %d rows, expected %d",
					dynFieldName, len(texts), rowNum)
			}

			highlightResult, err := processFieldHighlight(ctx, model, dynFieldName, texts, topks)
			if err != nil {
				return nil, err
			}
			highlightResults = append(highlightResults, highlightResult)
		}
	}

	return highlightResults, nil
}

// processFieldHighlight processes highlight for a single field and returns the result
func processFieldHighlight(ctx context.Context, model *highlight.SemanticHighlight, fieldName string, texts []string, topks []int64) (*commonpb.HighlightResult, error) {
	highlights, scores, err := model.Process(ctx, topks, texts)
	if err != nil {
		return nil, err
	}

	if len(highlights) != len(scores) {
		return nil, merr.WrapErrServiceInternalMsg("Highlights size must equal to scores size, but got highlights size [%d], scores size [%d]", len(highlights), len(scores))
	}

	result := &commonpb.HighlightResult{
		FieldName: fieldName,
		Datas:     make([]*commonpb.HighlightData, len(highlights)),
	}
	for i := range highlights {
		result.Datas[i] = &commonpb.HighlightData{Fragments: highlights[i], Scores: scores[i]}
	}
	return result, nil
}

// extractMultipleDynamicFieldTexts extracts text values from JSON data for multiple field names in one pass
// This avoids parsing JSON multiple times when there are multiple dynamic fields
func extractMultipleDynamicFieldTexts(jsonDataBytes [][]byte, fieldNames []string) (map[string][]string, error) {
	result := make(map[string][]string, len(fieldNames))
	for _, fieldName := range fieldNames {
		result[fieldName] = make([]string, len(jsonDataBytes))
	}

	for i, jsonBytes := range jsonDataBytes {
		if len(jsonBytes) == 0 {
			// JSON is empty, all fields use empty string (graceful degradation)
			continue
		}

		if !gjson.ValidBytes(jsonBytes) {
			return nil, merr.WrapErrDataIntegrityMsg("failed to unmarshal JSON at index %d: invalid JSON", i)
		}

		for _, fieldName := range fieldNames {
			r := gjson.GetBytes(jsonBytes, fieldName)
			if !r.Exists() {
				// field missing, use empty string (graceful degradation)
				continue
			}

			if r.Type != gjson.String {
				return nil, merr.WrapErrParameterInvalidMsg("dynamic field %s is not a string type, got %s", fieldName, r.Type.String())
			}
			result[fieldName][i] = r.String()
		}
	}
	return result, nil
}

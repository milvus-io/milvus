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

package queryclient

import (
	"context"
	"encoding/json"
	"strconv"

	"github.com/samber/lo"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/function/highlight"
	"github.com/milvus-io/milvus/internal/util/function/models"
	"github.com/milvus-io/milvus/internal/util/schemautil"
	status "github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const (
	PreTagsKey             = "pre_tags"
	PostTagsKey            = "post_tags"
	HighlightSearchTextKey = "highlight_search_text"
	HighlightQueryKey      = "highlight_query"
	FragmentOffsetKey      = "fragment_offset"
	FragmentSizeKey        = "fragment_size"
	FragmentNumKey         = "num_of_fragments"
	DefaultFragmentSize    = 100
	DefaultFragmentNum     = 5
	DefaultPreTag          = "<em>"
	DefaultPostTag         = "</em>"
)

type Highlighter interface {
	PipelineSpec(t *searchCompiler) (frame.HighlightSpec, error)
	FieldIDs() []int64
	RequiredFieldIDs() []int64
	DynamicFieldNames() []string
}

// highlight task for one field
type highlightTask struct {
	*querypb.HighlightTask
	preTags  [][]byte
	postTags [][]byte
}

type highlightQuery struct {
	text          string
	fieldName     string
	highlightType querypb.HighlightQueryType
}

type LexicalHighlighter struct {
	tasks       map[int64]*highlightTask // fieldID -> highlightTask
	extraFields []int64                  // extra fields id for fetch analyzer name of multi analyzers
	// option for all highlight task
	// TODO: support set option for each task
	preTags         [][]byte
	postTags        [][]byte
	highlightSearch bool
	options         *querypb.HighlightOptions
	queries         []*highlightQuery
}

// add highlight task with search
// must used before addTaskWithQuery
func (h *LexicalHighlighter) addTaskWithSearchText(collInfo *schemautil.SchemaInfo, fieldID int64, fieldName string, analyzerName string, texts []string) error {
	_, ok := h.tasks[fieldID]
	if ok {
		return merr.WrapErrParameterInvalidMsg("not support hybrid search with highlight now. fieldID: %d", fieldID)
	}

	task := &highlightTask{
		preTags:  h.preTags,
		postTags: h.postTags,
		HighlightTask: &querypb.HighlightTask{
			FieldName: fieldName,
			FieldId:   fieldID,
			Options:   h.options,
		},
	}
	h.tasks[fieldID] = task

	task.Texts = texts
	task.SearchTextNum = int64(len(texts))

	// try get multi analyzer name field id
	nameFieldID, err := collInfo.GetMultiAnalyzerNameFieldID(fieldID)
	if err != nil {
		return err
	}
	// set analyzer name and extra field id for multi analyzer
	if nameFieldID > 0 {
		// if multi analyzer name field id is found, set analyzer name to default
		if analyzerName == "" {
			analyzerName = "default"
		}

		task.AnalyzerNames = []string{}
		for i := 0; i < len(texts); i++ {
			task.AnalyzerNames = append(task.AnalyzerNames, analyzerName)
		}
		h.extraFields = append(h.extraFields, nameFieldID)
	}
	return nil
}

func (h *LexicalHighlighter) addTaskWithQuery(collInfo *schemautil.SchemaInfo, fieldID int64, query *highlightQuery, analyzerName string) error {
	task, ok := h.tasks[fieldID]
	if !ok {
		task = &highlightTask{
			HighlightTask: &querypb.HighlightTask{
				Texts:     []string{},
				FieldId:   fieldID,
				FieldName: query.fieldName,
				Options:   h.options,
			},
			preTags:  h.preTags,
			postTags: h.postTags,
		}
		h.tasks[fieldID] = task
	}

	task.Texts = append(task.Texts, query.text)
	task.Queries = append(task.Queries, &querypb.HighlightQuery{
		Type: query.highlightType,
	})

	nameFieldID, err := collInfo.GetMultiAnalyzerNameFieldID(fieldID)
	if err != nil {
		return err
	}
	if nameFieldID > 0 {
		if analyzerName == "" {
			analyzerName = "default"
		}
		task.AnalyzerNames = append(task.AnalyzerNames, analyzerName)
		if !lo.Contains(h.extraFields, nameFieldID) {
			h.extraFields = append(h.extraFields, nameFieldID)
		}
	}
	return nil
}

func (h *LexicalHighlighter) initHighlightQueries(t *searchCompiler, analyzerName string) error {
	// add query to highlight tasks
	for _, query := range h.queries {
		field, err := t.schema.SchemaHelper.GetUserFieldFromName(query.fieldName)
		if err != nil {
			return merr.Wrapf(err, "highlight field not found in schema: %s", query.fieldName)
		}
		if field.GetDataType() != schemapb.DataType_VarChar && field.GetDataType() != schemapb.DataType_Text {
			return merr.WrapErrParameterInvalidMsg("lexical highlighting requires a VarChar or Text field, got %s (%s)", query.fieldName, field.GetDataType())
		}
		if !typeutil.CreateFieldSchemaHelper(field).EnableAnalyzer() && !typeutil.IsBm25FunctionInputField(t.schema.CollectionSchema, field) {
			return merr.WrapErrParameterInvalidMsg("analyzer is not enabled for highlight field %s", query.fieldName)
		}
		if err := h.addTaskWithQuery(t.schema, field.GetFieldID(), query, analyzerName); err != nil {
			return err
		}
	}
	return nil
}

func (h *LexicalHighlighter) PipelineSpec(t *searchCompiler) (frame.HighlightSpec, error) {
	return newLexicalHighlightSpec(t, lo.Values(h.tasks))
}

func (h *LexicalHighlighter) FieldIDs() []int64 {
	return append(lo.Keys(h.tasks), h.extraFields...)
}

func (h *LexicalHighlighter) RequiredFieldIDs() []int64 {
	return h.FieldIDs()
}

func (h *LexicalHighlighter) DynamicFieldNames() []string {
	return []string{}
}

func NewLexicalHighlighter(highlighter *HighlightRequest) (*LexicalHighlighter, error) {
	params := highlighter.Params
	h := &LexicalHighlighter{
		tasks:       make(map[int64]*highlightTask),
		options:     &querypb.HighlightOptions{},
		extraFields: make([]int64, 0),
	}

	// set pre_tags and post_tags
	if value, ok := params[PreTagsKey]; ok {
		tags := []string{}
		if err := json.Unmarshal([]byte(value), &tags); err != nil {
			return nil, merr.WrapErrParameterInvalidMsg("unmarshal pre_tags as string array failed: %v", err)
		}
		if len(tags) == 0 {
			return nil, merr.WrapErrParameterInvalidMsg("pre_tags cannot be empty list")
		}

		h.preTags = make([][]byte, len(tags))
		for i, tag := range tags {
			h.preTags[i] = []byte(tag)
		}
	} else {
		h.preTags = [][]byte{[]byte(DefaultPreTag)}
	}

	if value, ok := params[PostTagsKey]; ok {
		tags := []string{}
		if err := json.Unmarshal([]byte(value), &tags); err != nil {
			return nil, merr.WrapErrParameterInvalidMsg("unmarshal post_tags as string list failed: %v", err)
		}
		if len(tags) == 0 {
			return nil, merr.WrapErrParameterInvalidMsg("post_tags cannot be empty list")
		}
		h.postTags = make([][]byte, len(tags))
		for i, tag := range tags {
			h.postTags[i] = []byte(tag)
		}
	} else {
		h.postTags = [][]byte{[]byte(DefaultPostTag)}
	}

	// set fragment config
	if value, ok := params[FragmentSizeKey]; ok {
		fragmentSize, err := strconv.ParseInt(value, 10, 64)
		if err != nil || fragmentSize <= 0 {
			return nil, merr.WrapErrParameterInvalidMsg("invalid fragment_size: %s", value)
		}
		h.options.FragmentSize = fragmentSize
	} else {
		h.options.FragmentSize = DefaultFragmentSize
	}

	if value, ok := params[FragmentNumKey]; ok {
		fragmentNum, err := strconv.ParseInt(value, 10, 64)
		if err != nil || fragmentNum < 0 {
			return nil, merr.WrapErrParameterInvalidMsg("invalid num_of_fragments: %s", value)
		}
		h.options.NumOfFragments = fragmentNum
	} else {
		h.options.NumOfFragments = DefaultFragmentNum
	}

	if value, ok := params[FragmentOffsetKey]; ok {
		fragmentOffset, err := strconv.ParseInt(value, 10, 64)
		if err != nil || fragmentOffset < 0 {
			return nil, merr.WrapErrParameterInvalidMsg("invalid fragment_offset: %s", value)
		}
		h.options.FragmentOffset = fragmentOffset
	}

	if value, ok := params[HighlightSearchTextKey]; ok {
		enable, err := strconv.ParseBool(value)
		if err != nil {
			return nil, merr.WrapErrParameterInvalidMsg("unmarshal highlight_search_text as bool failed: %v", err)
		}

		h.highlightSearch = enable
	}

	if value, ok := params[HighlightQueryKey]; ok {
		queries := []any{}
		if err := json.Unmarshal([]byte(value), &queries); err != nil {
			return nil, merr.WrapErrParameterInvalidMsg("unmarshal highlight queries as json array failed: %v", err)
		}

		for _, query := range queries {
			m, ok := query.(map[string]any)
			if !ok {
				return nil, merr.WrapErrParameterInvalidMsg("unmarshal highlight queries failed: item in array is not json object")
			}

			text, ok := m["text"]
			if !ok {
				return nil, merr.WrapErrParameterInvalidMsg("unmarshal highlight queries failed: must set `text` in query")
			}

			textStr, ok := text.(string)
			if !ok {
				return nil, merr.WrapErrParameterInvalidMsg("unmarshal highlight queries failed: `text` must be string")
			}

			t, ok := m["type"]
			if !ok {
				return nil, merr.WrapErrParameterInvalidMsg("unmarshal highlight queries failed: must set `type` in query")
			}

			typeStr, ok := t.(string)
			if !ok {
				return nil, merr.WrapErrParameterInvalidMsg("unmarshal highlight queries failed: `type` must be string")
			}

			typeEnum, ok := querypb.HighlightQueryType_value[typeStr]
			if !ok {
				return nil, merr.WrapErrParameterInvalidMsg("unmarshal highlight queries failed: invalid highlight query type: %s", typeStr)
			}

			f, ok := m["field"]
			if !ok {
				return nil, merr.WrapErrParameterInvalidMsg("unmarshal highlight queries failed: must set `field` in query")
			}
			fieldStr, ok := f.(string)
			if !ok {
				return nil, merr.WrapErrParameterInvalidMsg("unmarshal highlight queries failed: `field` must be string")
			}

			h.queries = append(h.queries, &highlightQuery{
				text:          textStr,
				highlightType: querypb.HighlightQueryType(typeEnum),
				fieldName:     fieldStr,
			})
		}
	}
	return h, nil
}

// boundAnalyzer pins every field analysis to the schema used by the scan.
type boundAnalyzer struct {
	client  frame.AnalyzerClient
	binding *frame.ReadBinding
}

func newLexicalHighlightSpec(t *searchCompiler, tasks []*highlightTask) (frame.HighlightSpec, error) {
	spec := frame.HighlightSpec{Analyzer: &boundAnalyzer{client: t.analyzer, binding: t.binding}}
	for _, task := range tasks {
		nameID, err := t.schema.GetMultiAnalyzerNameFieldID(task.GetFieldId())
		if err != nil {
			return frame.HighlightSpec{}, merr.Wrapf(err, "cannot resolve planned highlight field %d", task.GetFieldId())
		}
		spec.Tasks = append(spec.Tasks, frame.HighlightTaskSpec{HighlightTask: task.HighlightTask, PreTags: task.preTags, PostTags: task.postTags, AnalyzerNameFieldID: nameID})
	}
	return spec, nil
}

func (op *boundAnalyzer) RunAnalyzer(ctx context.Context, req *querypb.GetHighlightRequest) (*querypb.GetHighlightResponse, error) {
	b := op.binding
	if len(b.VChannels) == 0 {
		return nil, merr.WrapErrServiceNotReadyMsg("collection has no analyzer channel")
	}
	if op.client == nil {
		return nil, merr.WrapErrServiceInternalMsg("lexical highlight requires an analyzer client")
	}
	version := b.ReadSchema.GetVersion()
	result := &querypb.GetHighlightResponse{Status: merr.Success()}
	for _, task := range req.GetTasks() {
		texts := make([][]byte, len(task.GetTexts()))
		for i, text := range task.GetTexts() {
			texts[i] = []byte(text)
		}
		response, err := op.client.RunAnalyzer(ctx, &streamingpb.StreamingNodeRunAnalyzerRequest{
			Placeholder: texts,
			Source: &streamingpb.StreamingNodeRunAnalyzerRequest_FieldAnalyzer{FieldAnalyzer: &streamingpb.StreamingFieldAnalyzer{
				CollectionId: b.CollectionID, Vchannel: b.VChannels[0], FieldId: task.GetFieldId(), AnalyzerNames: task.GetAnalyzerNames(), ReadSchemaVersion: &version,
			}},
			Operation: &streamingpb.StreamingNodeRunAnalyzerRequest_Highlight{Highlight: &streamingpb.HighlightOptions{
				SearchTextNum: task.GetSearchTextNum(), CorpusTextNum: task.GetCorpusTextNum(),
				QueryTextNum: int64(len(task.GetQueries())), Topks: req.GetTopks(),
				FragmentSize: task.GetOptions().GetFragmentSize(), FragmentOffset: task.GetOptions().GetFragmentOffset(), NumOfFragments: task.GetOptions().GetNumOfFragments(),
			}},
		})
		if err != nil {
			if status.IsCanceled(err) {
				return nil, err
			}
			return nil, merr.WrapErrServiceUnavailableErr(err, "highlight analyzer transport")
		}
		if err := merr.Error(response.GetStatus()); err != nil {
			return nil, err
		}
		fragments := response.GetHighlight().GetResults()
		if int64(len(fragments)) != task.GetCorpusTextNum() {
			return nil, merr.WrapErrServiceInternalMsg("highlight result count does not match corpus count")
		}
		for _, row := range fragments {
			converted := &querypb.HighlightResult{}
			for _, fragment := range row.GetFragments() {
				converted.Fragments = append(converted.Fragments, &querypb.HighlightFragment{StartOffset: fragment.GetStartOffset(), EndOffset: fragment.GetEndOffset(), Offsets: fragment.GetOffsets()})
			}
			result.Results = append(result.Results, converted)
		}
	}

	return result, nil
}

type SemanticHighlighter struct {
	highlight *highlight.SemanticHighlight
}

func newSemanticHighlighter(t *searchCompiler, extraInfo *models.ModelExtraInfo) (*SemanticHighlighter, error) {
	conf := paramtable.Get().FunctionCfg.ZillizProviders.GetValue()
	highlight, err := highlight.NewSemanticHighlight(t.schema.CollectionSchema, funcutil.Map2KeyValuePair(t.request.Highlight.Params), conf, extraInfo)
	if err != nil {
		return nil, err
	}
	return &SemanticHighlighter{highlight: highlight}, nil
}

func (h *SemanticHighlighter) FieldIDs() []int64 {
	return h.highlight.FieldIDs()
}

func (h *SemanticHighlighter) RequiredFieldIDs() []int64 {
	return h.highlight.RequiredFieldIDs()
}

func (h *SemanticHighlighter) DynamicFieldNames() []string {
	return h.highlight.DynamicFieldNames()
}

func (h *SemanticHighlighter) PipelineSpec(_ *searchCompiler) (frame.HighlightSpec, error) {
	return frame.HighlightSpec{Semantic: h.highlight}, nil
}

func (t *searchCompiler) getBM25SearchTexts(placeholder []byte) ([]string, error) {
	pb := &commonpb.PlaceholderGroup{}
	if err := proto.Unmarshal(placeholder, pb); err != nil {
		return nil, merr.WrapErrParameterInvalidMsg("failed to unmarshal BM25 search placeholder group: %v", err)
	}

	if len(pb.Placeholders) != 1 || len(pb.Placeholders[0].Values) == 0 {
		return nil, merr.WrapErrParameterInvalidMsg("please provide varchar/text for BM25 Function based search")
	}

	holder := pb.Placeholders[0]
	if holder.Type != commonpb.PlaceholderType_VarChar {
		return nil, merr.WrapErrParameterInvalidMsg("please provide varchar/text for BM25 Function based search, got %s", holder.Type.String())
	}

	texts := funcutil.GetVarCharFromPlaceholder(holder)
	return texts, nil
}

func (t *searchCompiler) createLexicalHighlighter(highlighter *HighlightRequest, metricType string, annsField int64, placeholder []byte, analyzerName string) error {
	h, err := NewLexicalHighlighter(highlighter)
	if err != nil {
		return err
	}
	t.highlighter = h
	if h.highlightSearch {
		if metricType != metric.BM25 {
			return merr.WrapErrParameterInvalidMsg(`Search highlight only support with metric type "BM25" but was: %s`, t.GetMetricType())
		}
		function, ok := getBM25FunctionOfAnnsField(annsField, t.schema.GetFunctions())
		if !ok || len(function.InputFieldIds) == 0 || len(function.InputFieldNames) == 0 {
			return merr.WrapErrServiceInternal(`Search with highlight failed, input field of BM25 annsField not found`)
		}
		fieldId := function.InputFieldIds[0]
		fieldName := function.InputFieldNames[0]
		// set bm25 search text as highlight search texts
		texts, err := t.getBM25SearchTexts(placeholder)
		if err != nil {
			return err
		}
		err = h.addTaskWithSearchText(t.schema, fieldId, fieldName, analyzerName, texts)
		if err != nil {
			return err
		}
	}
	return h.initHighlightQueries(t, analyzerName)
}

func (t *searchCompiler) addHighlightTask(highlighter *HighlightRequest, metricType string, annsField int64, placeholder []byte, analyzerName string) error {
	if highlighter == nil {
		return nil
	}

	switch highlighter.Type {
	case commonpb.HighlightType_Lexical:
		return t.createLexicalHighlighter(highlighter, metricType, annsField, placeholder, analyzerName)
	case commonpb.HighlightType_Semantic:
		h, err := newSemanticHighlighter(t, &models.ModelExtraInfo{ClusterID: paramtable.Get().CommonCfg.ClusterPrefix.GetValue(), DBName: t.request.DBName})
		if err != nil {
			return merr.WrapErrParameterInvalidMsg("Create SemanticHighlight failed: %v ", err)
		}
		t.highlighter = h
		return nil
	default:
		return merr.WrapErrParameterInvalidMsg("unsupported highlight type: %v", highlighter.Type)
	}
}

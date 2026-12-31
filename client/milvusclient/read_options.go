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

package milvusclient

import (
	"encoding/json"
	"fmt"
	"maps"
	"reflect"
	"strconv"
	"strings"

	"github.com/cockroachdb/errors"
	"github.com/samber/lo"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/client/v3/column"
	"github.com/milvus-io/milvus/client/v3/entity"
	"github.com/milvus-io/milvus/client/v3/functionchain"
	"github.com/milvus-io/milvus/client/v3/index"
)

const (
	spAnnsField       = `anns_field`
	spTopK            = `topk`
	spOffset          = `offset`
	spLimit           = `limit`
	spParams          = `params`
	spMetricsType     = `metric_type`
	spRoundDecimal    = `round_decimal`
	spIgnoreGrowing   = `ignore_growing`
	spGroupBy         = `group_by_field`
	spGroupSize       = `group_size`
	spStrictGroupSize = `strict_group_size`
	spOrderByFields   = `order_by_fields`
	spTimezone        = `timezone`
	spTimeFields      = `time_fields`
	spGroupByFields   = `group_by_fields`
	spIndexHints      = `index_hints`
	spIndexHintStrict = `index_hint_strict`
	spExplain         = `explain`
	spExplainFormat   = `explain_format`
)

func withExplainParams(kvs []*commonpb.KeyValuePair, explain ExplainOption) ([]*commonpb.KeyValuePair, error) {
	level := explain.Level
	if level == "" {
		level = ExplainLevelSummary
	}
	switch level {
	case ExplainLevelSummary, ExplainLevelDetail:
	default:
		return nil, fmt.Errorf("invalid explain level %q: expected %q or %q", level, ExplainLevelSummary, ExplainLevelDetail)
	}
	out := make([]*commonpb.KeyValuePair, 0, len(kvs)+2)
	for _, kv := range kvs {
		switch kv.GetKey() {
		case spExplain, spExplainFormat:
			continue
		}
		out = append(out, kv)
	}
	out = append(out, &commonpb.KeyValuePair{Key: spExplain, Value: string(level)})
	if explain.Format != "" {
		out = append(out, &commonpb.KeyValuePair{Key: spExplainFormat, Value: string(explain.Format)})
	}
	return out, nil
}

func explainResultFromPB(pb *milvuspb.ExplainResult) *ExplainResult {
	if pb == nil {
		return nil
	}
	return &ExplainResult{
		Format: ExplainFormat(pb.GetFormat()),
		Text:   pb.GetText(),
	}
}

func encodeIndexHints(indexNames []string) string {
	if indexNames == nil {
		indexNames = []string{}
	}
	bs, _ := json.Marshal(indexNames)
	return string(bs)
}

type indexHintParams struct {
	hints  string
	strict string
}

func (p *indexHintParams) setHints(indexNames []string) {
	p.hints = encodeIndexHints(indexNames)
}

func (p *indexHintParams) setStrict(strict bool) {
	p.strict = strconv.FormatBool(strict)
}

func (p indexHintParams) applyToMap(params map[string]string) {
	if p.hints != "" {
		params[spIndexHints] = p.hints
	}
	if p.strict != "" {
		params[spIndexHintStrict] = p.strict
	}
}

func (p indexHintParams) appendToKvPairs(params []*commonpb.KeyValuePair) []*commonpb.KeyValuePair {
	if p.hints != "" {
		params = append(params, &commonpb.KeyValuePair{Key: spIndexHints, Value: p.hints})
	}
	if p.strict != "" {
		params = append(params, &commonpb.KeyValuePair{Key: spIndexHintStrict, Value: p.strict})
	}
	return params
}

type SearchOption interface {
	Request() (*milvuspb.SearchRequest, error)
}

var _ SearchOption = (*searchOption)(nil)

type searchOption struct {
	annRequest                 *AnnRequest
	collectionName             string
	partitionNames             []string
	namespace                  *string
	rlsPrincipal               string
	skipRLS                    bool
	outputFields               []string
	searchAggregation          *SearchAggregation
	consistencyLevel           entity.ConsistencyLevel
	useDefaultConsistencyLevel bool
	// highlighter configures the search highlighter (lexical or semantic).
	// Standalone search only: the server's hybrid-search path does not
	// propagate per-leg highlighters yet.
	highlighter entity.Highlighter
	// timezone is the IANA time zone ID used to render timestamptz output fields.
	// Standalone search only: the server reads timezone from the hybrid main
	// request params, not the sub-search params.
	timezone string
	// timeFields is a comma-separated list of time-field elements to extract
	// from timestamptz fields, e.g. "year, month, day". Passed through verbatim
	// in the search params; the server renders the listed components.
	timeFields string
	// orderByFields sorts search hits by the given scalar fields, each spec
	// "fieldName" or "fieldName:asc" / "fieldName:desc" (default asc).
	// Standalone search only: order_by is not supported for hybrid search.
	orderByFields []string
}

type AnnRequest struct {
	vectors []entity.Vector
	ids     column.Column // Primary key IDs for search by ID

	annField        string
	metricsType     entity.MetricType
	searchParam     map[string]string
	groupByField    string
	groupSize       int
	strictGroupSize bool
	annParam        index.AnnParam
	ignoreGrowing   bool
	expr            string
	topK            int
	offset          int
	templateParams  map[string]any
	indexHints      indexHintParams

	// roundDecimal is the number of decimal places scores are rounded to.
	// -1 (the default) disables rounding. Unlike timezone and order_by_fields,
	// it is parsed per sub-search by the server, so it stays available on
	// hybrid-search legs.
	roundDecimal int

	functionScore  *entity.FunctionScore
	functionChains []*functionchain.FunctionChain
}

func NewAnnRequest(annField string, limit int, vectors ...entity.Vector) *AnnRequest {
	return &AnnRequest{
		annField:       annField,
		vectors:        vectors,
		topK:           limit,
		searchParam:    make(map[string]string),
		templateParams: make(map[string]any),
		roundDecimal:   -1,
	}
}

func (r *AnnRequest) searchRequest() (*milvuspb.SearchRequest, error) {
	chains, err := buildFunctionChains(r.functionChains, "search", r.functionScore != nil)
	if err != nil {
		return nil, err
	}
	request := &milvuspb.SearchRequest{
		FunctionChains: chains,
		Dsl:            r.expr,
		DslType:        commonpb.DslType_BoolExprV1,
	}

	// Determine search mode and build request accordingly
	if r.ids != nil {
		// Search by primary key IDs mode
		if r.ids.Len() == 0 {
			return nil, errors.New("IDs column for search cannot be empty")
		}

		request.Nq = int64(r.ids.Len())

		// Convert IDs to protobuf format
		pbIDs, err := column2IDs(r.ids)
		if err != nil {
			return nil, errors.Wrap(err, "failed to convert IDs column")
		}
		request.SearchInput = &milvuspb.SearchRequest_Ids{
			Ids: pbIDs,
		}
	} else {
		// Traditional search by vectors mode
		request.Nq = int64(len(r.vectors))

		// Convert vectors to placeholder group
		placeHolderGroupBytes, err := vector2PlaceholderGroupBytes(r.vectors)
		if err != nil {
			return nil, err
		}
		request.SearchInput = &milvuspb.SearchRequest_PlaceholderGroup{
			PlaceholderGroup: placeHolderGroupBytes,
		}
	}

	topK := r.topK
	params := map[string]string{
		spAnnsField:     r.annField,
		spTopK:          strconv.Itoa(topK),
		spOffset:        strconv.Itoa(r.offset),
		spMetricsType:   string(r.metricsType),
		spRoundDecimal:  strconv.Itoa(r.roundDecimal),
		spIgnoreGrowing: strconv.FormatBool(r.ignoreGrowing),
	}
	if r.groupByField != "" {
		params[spGroupBy] = r.groupByField
	}
	if r.groupSize != 0 {
		params[spGroupSize] = strconv.Itoa(r.groupSize)
	}
	if r.strictGroupSize {
		params[spStrictGroupSize] = "true"
	}
	r.indexHints.applyToMap(params)
	// ann param
	if r.annParam != nil {
		bs, _ := json.Marshal(r.annParam.Params())
		params[spParams] = string(bs)
	} else {
		params[spParams] = "{}"
	}
	// use custom search param to overwrite
	for k, v := range r.searchParam {
		params[k] = v
	}
	request.SearchParams = entity.MapKvPairs(params)

	request.ExprTemplateValues = make(map[string]*schemapb.TemplateValue)
	for key, value := range r.templateParams {
		tmplVal, err := any2TmplValue(value)
		if err != nil {
			return nil, err
		}
		request.ExprTemplateValues[key] = tmplVal
	}

	if r.functionScore != nil {
		if len(r.functionScore.Functions) == 0 {
			return nil, errors.New("FunctionScore has no functions")
		}
		request.FunctionScore = r.functionScore.ProtoMessage()
	}

	return request, nil
}

// appendSearchParam appends a search param only when the key is not already
// present, so a raw WithSearchParam override is never duplicated.
func appendSearchParam(params []*commonpb.KeyValuePair, key, value string) []*commonpb.KeyValuePair {
	for _, kv := range params {
		if kv.GetKey() == key {
			return params
		}
	}
	return append(params, &commonpb.KeyValuePair{Key: key, Value: value})
}

func any2TmplValue(val any) (*schemapb.TemplateValue, error) {
	result := &schemapb.TemplateValue{}
	switch v := val.(type) {
	case int, int8, int16, int32:
		result.Val = &schemapb.TemplateValue_Int64Val{Int64Val: reflect.ValueOf(v).Int()}
	case int64:
		result.Val = &schemapb.TemplateValue_Int64Val{Int64Val: v}
	case float32:
		result.Val = &schemapb.TemplateValue_FloatVal{FloatVal: float64(v)}
	case float64:
		result.Val = &schemapb.TemplateValue_FloatVal{FloatVal: v}
	case bool:
		result.Val = &schemapb.TemplateValue_BoolVal{BoolVal: v}
	case string:
		result.Val = &schemapb.TemplateValue_StringVal{StringVal: v}
	case BloomFilterBlob:
		// A client pre-built filter blob travels as raw bytes: proto3 bytes has
		// no UTF-8 constraint, so the ~32 MB blob rides the wire with zero
		// base64 inflation.
		result.Val = &schemapb.TemplateValue_BytesVal{BytesVal: v}
	case RoaringBitmapBlob:
		// Same raw-bytes carriage as BloomFilterBlob. The blobs are distinct Go
		// types rather than one []byte alias so the builders cannot be mixed up
		// where a concrete type is expected. Note this does NOT catch pairing a
		// bloom blob with membership_match(..., type=roaring): WithTemplateParam takes
		// any and the expression is a string, so nothing ties the two together
		// at the call site. That mismatch is rejected by the Proxy on the
		// envelope magic.
		result.Val = &schemapb.TemplateValue_BytesVal{BytesVal: v}
	case ValueSetBlob:
		result.Val = &schemapb.TemplateValue_BytesVal{BytesVal: v}
	default:
		valueType := reflect.TypeOf(val)
		if valueType != nil && valueType.Kind() == reflect.Slice {
			return slice2TmplValue(val)
		}
		return nil, fmt.Errorf("unsupported template value type: %T", val)
	}
	return result, nil
}

func slice2TmplValue(val any) (*schemapb.TemplateValue, error) {
	arrVal := &schemapb.TemplateValue_ArrayVal{
		ArrayVal: &schemapb.TemplateArrayValue{},
	}

	// Fast paths for the concrete slice types callers actually pass. The
	// reflect path below rebuilds the slice element by element, which for a
	// large `in {list}` membership set duplicates the whole list on the heap
	// (~180 MiB for 24M int64) purely to change its static type.
	//
	// These paths alias the caller's backing array instead of copying it. The
	// request is marshaled inside the Search/Query call, so the contract is
	// the usual one for a value handed to a client call: do not mutate the
	// slice while the call is in flight.
	switch v := val.(type) {
	case []int64:
		arrVal.ArrayVal.Data = &schemapb.TemplateArrayValue_LongData{LongData: &schemapb.LongArray{Data: v}}
		return &schemapb.TemplateValue{Val: arrVal}, nil
	case []string:
		arrVal.ArrayVal.Data = &schemapb.TemplateArrayValue_StringData{StringData: &schemapb.StringArray{Data: v}}
		return &schemapb.TemplateValue{Val: arrVal}, nil
	case []float64:
		arrVal.ArrayVal.Data = &schemapb.TemplateArrayValue_DoubleData{DoubleData: &schemapb.DoubleArray{Data: v}}
		return &schemapb.TemplateValue{Val: arrVal}, nil
	case []bool:
		arrVal.ArrayVal.Data = &schemapb.TemplateArrayValue_BoolData{BoolData: &schemapb.BoolArray{Data: v}}
		return &schemapb.TemplateValue{Val: arrVal}, nil
	}

	rv := reflect.ValueOf(val)
	switch t := reflect.TypeOf(val).Elem().Kind(); t {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		data := make([]int64, 0, rv.Len())
		for i := 0; i < rv.Len(); i++ {
			data = append(data, rv.Index(i).Int())
		}
		arrVal.ArrayVal.Data = &schemapb.TemplateArrayValue_LongData{
			LongData: &schemapb.LongArray{
				Data: data,
			},
		}
	case reflect.Bool:
		data := make([]bool, 0, rv.Len())
		for i := 0; i < rv.Len(); i++ {
			data = append(data, rv.Index(i).Bool())
		}
		arrVal.ArrayVal.Data = &schemapb.TemplateArrayValue_BoolData{
			BoolData: &schemapb.BoolArray{
				Data: data,
			},
		}
	case reflect.Float32, reflect.Float64:
		data := make([]float64, 0, rv.Len())
		for i := 0; i < rv.Len(); i++ {
			data = append(data, rv.Index(i).Float())
		}
		arrVal.ArrayVal.Data = &schemapb.TemplateArrayValue_DoubleData{
			DoubleData: &schemapb.DoubleArray{
				Data: data,
			},
		}
	case reflect.String:
		data := make([]string, 0, rv.Len())
		for i := 0; i < rv.Len(); i++ {
			data = append(data, rv.Index(i).String())
		}
		arrVal.ArrayVal.Data = &schemapb.TemplateArrayValue_StringData{
			StringData: &schemapb.StringArray{
				Data: data,
			},
		}
	default:
		return nil, fmt.Errorf("unsupported template type: slice of %v", t)
	}

	return &schemapb.TemplateValue{
		Val: arrVal,
	}, nil
}

func (r *AnnRequest) WithANNSField(annsField string) *AnnRequest {
	r.annField = annsField
	return r
}

// WithIDs sets the primary key IDs for search by ID functionality.
// When IDs are provided, the search will use these IDs to fetch vectors
// internally and perform ANN search with those vectors.
// Note: vectors field will be ignored when IDs are set.
func (r *AnnRequest) WithIDs(ids column.Column) *AnnRequest {
	r.ids = ids
	return r
}

func (r *AnnRequest) WithGroupByField(groupByField string) *AnnRequest {
	r.groupByField = groupByField
	return r
}

func (r *AnnRequest) WithGroupSize(groupSize int) *AnnRequest {
	r.groupSize = groupSize
	return r
}

func (r *AnnRequest) WithStrictGroupSize(strictGroupSize bool) *AnnRequest {
	r.strictGroupSize = strictGroupSize
	return r
}

func (r *AnnRequest) WithSearchParam(key, value string) *AnnRequest {
	r.searchParam[key] = value
	return r
}

func (r *AnnRequest) WithAnnParam(ap index.AnnParam) *AnnRequest {
	r.annParam = ap
	return r
}

func (r *AnnRequest) WithFilter(expr string) *AnnRequest {
	r.expr = expr
	return r
}

// A slice value (the value in `field in {the value}`) is NOT copied: the request built
// by Request() aliases the caller's backing array for []int64, []string,
// []float64 and []bool. This avoids duplicating a membership list that can
// reach hundreds of megabytes, at the cost of a lifetime rule:
//
//	DO NOT mutate a slice passed here until the Search/Query call using it has
//	returned. Mutating it earlier changes what the server sees, and mutating it
//	after Request() changes an already-returned protobuf message.
//
// Pass a copy if the caller intends to keep writing to the slice.
func (r *AnnRequest) WithTemplateParam(key string, val any) *AnnRequest {
	r.templateParams[key] = val
	return r
}

func (r *AnnRequest) WithOffset(offset int) *AnnRequest {
	r.offset = offset
	return r
}

func (r *AnnRequest) WithIgnoreGrowing(ignoreGrowing bool) *AnnRequest {
	r.ignoreGrowing = ignoreGrowing
	return r
}

// WithRoundDecimal sets the number of decimal places scores are rounded to
// before being returned. The default is -1 (no rounding).
func (r *AnnRequest) WithRoundDecimal(roundDecimal int) *AnnRequest {
	r.roundDecimal = roundDecimal
	return r
}

// WithIndexHints specifies scalar index names to prefer for this ANN request.
// Calling WithIndexHints() with no arguments encodes an empty list ("[]"),
// which in a HybridSearch sub-request opts out of outer hybrid index hints.
// Servers without query-hint support ignore this parameter.
func (r *AnnRequest) WithIndexHints(indexNames ...string) *AnnRequest {
	r.indexHints.setHints(indexNames)
	return r
}

// WithIndexHintStrict controls whether missing or unusable hinted scalar
// indexes fail the request instead of falling back. Setting strict=true
// without index hints is rejected by the server; servers without query-hint
// support ignore this parameter.
func (r *AnnRequest) WithIndexHintStrict(strict bool) *AnnRequest {
	r.indexHints.setStrict(strict)
	return r
}

// WithFunctionReranker adds a scoring function to this ANN request.
// Hybrid sub-requests accept only Boost. Other ANN requests may use their
// own chains, and a top-level L2 chain may merge the results.
func (r *AnnRequest) WithFunctionReranker(fr *entity.Function) *AnnRequest {
	if r.functionScore == nil {
		r.functionScore = entity.NewFunctionScore()
	}
	r.functionScore.AddFunction(fr)
	return r
}

// WithFunctionScore sets the search FunctionScore (functions plus score
// options such as boost_mode / function_mode). It replaces any functions
// accumulated via WithFunctionReranker, and stores a copy so the caller's
// FunctionScore is never mutated or shared with other options.
func (r *AnnRequest) WithFunctionScore(fs *entity.FunctionScore) *AnnRequest {
	if fs == nil {
		r.functionScore = nil
		return r
	}
	r.functionScore = fs.Clone()
	return r
}

// The returned request is NOT a snapshot of slice-valued template parameters:
// it aliases the caller's backing arrays (see WithTemplateParam). Treat it as
// valid only while those slices are unmodified.
func (opt *searchOption) Request() (*milvuspb.SearchRequest, error) {
	request, err := opt.annRequest.searchRequest()
	if err != nil {
		return nil, err
	}

	request.CollectionName = opt.collectionName
	request.PartitionNames = opt.partitionNames
	request.Namespace = opt.namespace
	request.RlsPrincipal = opt.rlsPrincipal
	request.SkipRls = opt.skipRLS
	request.ConsistencyLevel = commonpb.ConsistencyLevel(opt.consistencyLevel)
	request.UseDefaultConsistency = opt.useDefaultConsistencyLevel
	request.OutputFields = opt.outputFields
	if opt.highlighter != nil {
		highlighter, err := opt.highlighter.ProtoMessage()
		if err != nil {
			return nil, err
		}
		request.Highlighter = highlighter
	}
	if opt.timezone != "" {
		request.SearchParams = appendSearchParam(request.SearchParams, spTimezone, opt.timezone)
	}
	if opt.timeFields != "" {
		request.SearchParams = appendSearchParam(request.SearchParams, spTimeFields, opt.timeFields)
	}
	if len(opt.orderByFields) > 0 {
		request.SearchParams = appendSearchParam(request.SearchParams, spOrderByFields, strings.Join(opt.orderByFields, ","))
	}
	if opt.searchAggregation != nil {
		if opt.annRequest.groupByField != "" || opt.annRequest.groupSize != 0 || opt.annRequest.strictGroupSize {
			return nil, errors.New("search_aggregation and group_by_field/group_size are mutually exclusive")
		}
		if opt.annRequest.offset > 0 {
			return nil, errors.New("offset is not supported with search_aggregation")
		}
		if rawOffset := strings.TrimSpace(opt.annRequest.searchParam[spOffset]); rawOffset != "" && rawOffset != "0" {
			return nil, errors.New("offset is not supported with search_aggregation")
		}
		if strings.TrimSpace(opt.annRequest.searchParam[spGroupBy]) != "" {
			return nil, errors.New("group_by_field and search_aggregation cannot be used simultaneously")
		}
		if strings.TrimSpace(opt.annRequest.searchParam["group_by_fields"]) != "" {
			return nil, errors.New("group_by_fields and search_aggregation cannot be used simultaneously")
		}
		searchAggregation, err := opt.searchAggregation.protoMessage()
		if err != nil {
			return nil, err
		}
		request.SearchAggregation = searchAggregation
	}

	return request, nil
}

func (opt *searchOption) WithPartitions(partitionNames ...string) *searchOption {
	opt.partitionNames = partitionNames
	return opt
}

// WithNamespace sets the collection namespace on the request.
//
// Deprecated: Collection namespace has been removed and is no longer supported by Milvus.
func (opt *searchOption) WithNamespace(namespace string) *searchOption {
	opt.namespace = &namespace
	return opt
}

func (opt *searchOption) WithRLSPrincipal(principal string) *searchOption {
	opt.rlsPrincipal = principal
	return opt
}

func (opt *searchOption) WithSkipRLS(skip bool) *searchOption {
	opt.skipRLS = skip
	return opt
}

func (opt *searchOption) WithFilter(expr string) *searchOption {
	opt.annRequest.WithFilter(expr)
	return opt
}

// A slice value (the value in `field in {the value}`) is NOT copied: the request built
// by Request() aliases the caller's backing array for []int64, []string,
// []float64 and []bool. This avoids duplicating a membership list that can
// reach hundreds of megabytes, at the cost of a lifetime rule:
//
//	DO NOT mutate a slice passed here until the Search/Query call using it has
//	returned. Mutating it earlier changes what the server sees, and mutating it
//	after Request() changes an already-returned protobuf message.
//
// Pass a copy if the caller intends to keep writing to the slice.
func (opt *searchOption) WithTemplateParam(key string, val any) *searchOption {
	opt.annRequest.WithTemplateParam(key, val)
	return opt
}

func (opt *searchOption) WithOffset(offset int) *searchOption {
	opt.annRequest.WithOffset(offset)
	return opt
}

func (opt *searchOption) WithOutputFields(fieldNames ...string) *searchOption {
	opt.outputFields = fieldNames
	return opt
}

func (opt *searchOption) WithConsistencyLevel(consistencyLevel entity.ConsistencyLevel) *searchOption {
	opt.consistencyLevel = consistencyLevel
	opt.useDefaultConsistencyLevel = false
	return opt
}

func (opt *searchOption) WithANNSField(annsField string) *searchOption {
	opt.annRequest.WithANNSField(annsField)
	return opt
}

func (opt *searchOption) WithGroupByField(groupByField string) *searchOption {
	opt.annRequest.WithGroupByField(groupByField)
	return opt
}

func (opt *searchOption) WithGroupSize(groupSize int) *searchOption {
	opt.annRequest.WithGroupSize(groupSize)
	return opt
}

func (opt *searchOption) WithStrictGroupSize(strictGroupSize bool) *searchOption {
	opt.annRequest.WithStrictGroupSize(strictGroupSize)
	return opt
}

func (opt *searchOption) WithIgnoreGrowing(ignoreGrowing bool) *searchOption {
	opt.annRequest.WithIgnoreGrowing(ignoreGrowing)
	return opt
}

// WithRoundDecimal sets the number of decimal places scores are rounded to.
// The default is -1 (no rounding).
func (opt *searchOption) WithRoundDecimal(roundDecimal int) *searchOption {
	opt.annRequest.WithRoundDecimal(roundDecimal)
	return opt
}

// WithTimezone sets the IANA time zone ID used to render timestamptz output
// fields. The default is the collection timezone. Standalone search only; the
// server reads timezone from the hybrid main request params.
func (opt *searchOption) WithTimezone(timezone string) *searchOption {
	opt.timezone = timezone
	return opt
}

// WithTimeFields sets a comma-separated list of time-field elements to extract
// from timestamptz output fields, e.g. "year, month, day". The server renders
// the listed components into the result. Standalone search only.
func (opt *searchOption) WithTimeFields(timeFields string) *searchOption {
	opt.timeFields = timeFields
	return opt
}

// WithOrderByFields sorts search hits by the given scalar fields, each spec
// "fieldName" or "fieldName:asc" / "fieldName:desc" (default asc). Standalone
// search only; order_by is not supported for hybrid search.
func (opt *searchOption) WithOrderByFields(fields ...string) *searchOption {
	opt.orderByFields = fields
	return opt
}

// WithHighlighter configures the search highlighter. Standalone search only;
// the server does not propagate per-leg highlighters on hybrid search yet.
func (opt *searchOption) WithHighlighter(highlighter entity.Highlighter) *searchOption {
	opt.highlighter = highlighter
	return opt
}

func (opt *searchOption) WithAnnParam(ap index.AnnParam) *searchOption {
	opt.annRequest.WithAnnParam(ap)
	return opt
}

func (opt *searchOption) WithSearchParam(key, value string) *searchOption {
	opt.annRequest.WithSearchParam(key, value)
	return opt
}

// WithIndexHints specifies scalar index names to prefer during filter execution.
// Calling WithIndexHints() with no arguments sends an explicit empty list ("[]").
// Servers without query-hint support ignore this parameter.
func (opt *searchOption) WithIndexHints(indexNames ...string) *searchOption {
	opt.annRequest.WithIndexHints(indexNames...)
	return opt
}

// WithIndexHintStrict controls whether missing or unusable hinted scalar
// indexes fail the search instead of falling back. Setting strict=true without
// index hints is rejected by the server; servers without query-hint support
// ignore this parameter.
func (opt *searchOption) WithIndexHintStrict(strict bool) *searchOption {
	opt.annRequest.WithIndexHintStrict(strict)
	return opt
}

func (opt *searchOption) WithSearchAggregation(agg *SearchAggregation) *searchOption {
	opt.searchAggregation = agg
	return opt
}

func (opt *searchOption) WithFunctionReranker(fr *entity.Function) *searchOption {
	opt.annRequest.WithFunctionReranker(fr)
	return opt
}

func (opt *searchOption) WithFunctionScore(fs *entity.FunctionScore) *searchOption {
	opt.annRequest.WithFunctionScore(fs)
	return opt
}

// NewSearchOption creates a new search option for traditional vector search.
// Provide the query vectors to search for similar vectors in the collection.
// For search by primary key IDs, use NewSearchByIDsOption instead.
func NewSearchOption(collectionName string, limit int, vectors []entity.Vector) *searchOption {
	return &searchOption{
		annRequest:                 NewAnnRequest("", limit, vectors...),
		collectionName:             collectionName,
		useDefaultConsistencyLevel: true,
		consistencyLevel:           entity.ClBounded,
	}
}

// NewSearchByIDsOption creates a new search option for searching by primary key IDs.
// When using this option, the search will use the provided IDs to fetch vectors
// internally and perform ANN search with those vectors.
func NewSearchByIDsOption(collectionName string, limit int, ids column.Column) *searchOption {
	opt := NewSearchOption(collectionName, limit, nil)
	opt.annRequest.WithIDs(ids)
	return opt
}

func vector2PlaceholderGroupBytes(vectors []entity.Vector) ([]byte, error) {
	phv, err := vector2Placeholder(vectors)
	if err != nil {
		return nil, err
	}
	phg := &commonpb.PlaceholderGroup{
		Placeholders: []*commonpb.PlaceholderValue{
			phv,
		},
	}

	bs, err := proto.Marshal(phg)
	return bs, err
}

func vector2Placeholder(vectors []entity.Vector) (*commonpb.PlaceholderValue, error) {
	var placeHolderType commonpb.PlaceholderType
	ph := &commonpb.PlaceholderValue{
		Tag:    "$0",
		Values: make([][]byte, 0, len(vectors)),
	}
	if len(vectors) == 0 {
		return ph, nil
	}
	switch vectors[0].(type) {
	case entity.FloatVector:
		placeHolderType = commonpb.PlaceholderType_FloatVector
	case entity.BinaryVector:
		placeHolderType = commonpb.PlaceholderType_BinaryVector
	case entity.BFloat16Vector:
		placeHolderType = commonpb.PlaceholderType_BFloat16Vector
	case entity.Float16Vector:
		placeHolderType = commonpb.PlaceholderType_Float16Vector
	case entity.SparseEmbedding:
		placeHolderType = commonpb.PlaceholderType_SparseFloatVector
	case entity.Int8Vector:
		placeHolderType = commonpb.PlaceholderType_Int8Vector
	case entity.Text:
		placeHolderType = commonpb.PlaceholderType_VarChar
	case entity.FloatVectorArray:
		placeHolderType = commonpb.PlaceholderType_EmbListFloatVector
	case entity.Float16VectorArray:
		placeHolderType = commonpb.PlaceholderType_EmbListFloat16Vector
	case entity.BFloat16VectorArray:
		placeHolderType = commonpb.PlaceholderType_EmbListBFloat16Vector
	case entity.BinaryVectorArray:
		placeHolderType = commonpb.PlaceholderType_EmbListBinaryVector
	case entity.Int8VectorArray:
		placeHolderType = commonpb.PlaceholderType_EmbListInt8Vector
	default:
		return nil, errors.Newf("unsupported search data type: %T", vectors[0])
	}
	ph.Type = placeHolderType
	for _, vector := range vectors {
		ph.Values = append(ph.Values, vector.Serialize())
	}
	return ph, nil
}

type HybridSearchOption interface {
	HybridRequest() (*milvuspb.HybridSearchRequest, error)
}

type hybridSearchOption struct {
	collectionName string
	partitionNames []string
	namespace      *string
	rlsPrincipal   string
	skipRLS        bool

	reqs []*AnnRequest

	outputFields          []string
	useDefaultConsistency bool
	consistencyLevel      entity.ConsistencyLevel

	limit          int
	offset         int
	reranker       Reranker
	indexHints     indexHintParams
	functionScore  *entity.FunctionScore
	functionChains []*functionchain.FunctionChain

	timezone   string
	timeFields string
}

func (opt *hybridSearchOption) WithConsistencyLevel(cl entity.ConsistencyLevel) *hybridSearchOption {
	opt.consistencyLevel = cl
	opt.useDefaultConsistency = false
	return opt
}

// Deprecated: typo, use WithPartitions instead
func (opt *hybridSearchOption) WithPartitons(partitions ...string) *hybridSearchOption {
	return opt.WithPartitions(partitions...)
}

func (opt *hybridSearchOption) WithPartitions(partitions ...string) *hybridSearchOption {
	opt.partitionNames = partitions
	return opt
}

// WithNamespace sets the collection namespace on the request.
//
// Deprecated: Collection namespace has been removed and is no longer supported by Milvus.
func (opt *hybridSearchOption) WithNamespace(namespace string) *hybridSearchOption {
	opt.namespace = &namespace
	return opt
}

func (opt *hybridSearchOption) WithRLSPrincipal(principal string) *hybridSearchOption {
	opt.rlsPrincipal = principal
	return opt
}

func (opt *hybridSearchOption) WithSkipRLS(skip bool) *hybridSearchOption {
	opt.skipRLS = skip
	return opt
}

func (opt *hybridSearchOption) WithOutputFields(outputFields ...string) *hybridSearchOption {
	opt.outputFields = outputFields
	return opt
}

func (opt *hybridSearchOption) WithReranker(reranker Reranker) *hybridSearchOption {
	opt.reranker = reranker
	return opt
}

// WithTimezone sets the IANA time zone ID used to render timestamptz output
// fields. The default is the collection timezone. The timezone is carried in
// the hybrid request rank params.
func (opt *hybridSearchOption) WithTimezone(timezone string) *hybridSearchOption {
	opt.timezone = timezone
	return opt
}

// WithTimeFields sets a comma-separated list of time-field elements to extract
// from timestamptz output fields, e.g. "year, month, day". The server renders
// the listed components into the result. The time fields are carried in the
// hybrid request rank params.
func (opt *hybridSearchOption) WithTimeFields(timeFields string) *hybridSearchOption {
	opt.timeFields = timeFields
	return opt
}

// WithFunctionRerankers adds a function to the top-level FunctionScore.
// A top-level Boost applies to every ANN request and conflicts with any
// sub-request Boost. To boost one leg, use AnnRequest.WithFunctionReranker.
func (opt *hybridSearchOption) WithFunctionRerankers(functionReranker *entity.Function) *hybridSearchOption {
	if opt.functionScore == nil {
		opt.functionScore = entity.NewFunctionScore()
	}
	opt.functionScore.AddFunction(functionReranker)
	return opt
}

// WithFunctionScore sets the search FunctionScore (functions plus score
// options such as boost_mode / function_mode). It replaces any functions
// accumulated via WithFunctionRerankers, and stores a copy so the caller's
// FunctionScore is never mutated or shared with other options.
// A top-level FunctionScore excludes chains at both levels of the request.
func (opt *hybridSearchOption) WithFunctionScore(fs *entity.FunctionScore) *hybridSearchOption {
	if fs == nil {
		opt.functionScore = nil
		return opt
	}
	opt.functionScore = fs.Clone()
	return opt
}

func (opt *hybridSearchOption) WithOffset(offset int) *hybridSearchOption {
	opt.offset = offset
	return opt
}

// WithIndexHints specifies default scalar index names applied to sub-requests
// of this HybridSearch unless overridden on an individual AnnRequest (for
// example, calling AnnRequest.WithIndexHints() with no arguments opts out).
// Servers without query-hint support ignore this parameter.
func (opt *hybridSearchOption) WithIndexHints(indexNames ...string) *hybridSearchOption {
	opt.indexHints.setHints(indexNames)
	return opt
}

// WithIndexHintStrict controls whether missing or unusable hinted scalar
// indexes fail the hybrid search instead of falling back. Setting strict=true
// without index hints is rejected by the server; servers without query-hint
// support ignore this parameter.
func (opt *hybridSearchOption) WithIndexHintStrict(strict bool) *hybridSearchOption {
	opt.indexHints.setStrict(strict)
	return opt
}

func (opt *hybridSearchOption) HybridRequest() (*milvuspb.HybridSearchRequest, error) {
	chains, err := buildFunctionChains(opt.functionChains, "hybrid", opt.reranker != nil || opt.functionScore != nil)
	if err != nil {
		return nil, err
	}
	requests := make([]*milvuspb.SearchRequest, 0, len(opt.reqs))
	for _, annRequest := range opt.reqs {
		req, err := annRequest.searchRequest()
		if err != nil {
			return nil, err
		}
		if len(req.FunctionChains) > 0 && opt.functionScore != nil {
			return nil, errors.New("function score cannot be used with sub-search function chains")
		}
		seen := map[schemapb.FunctionChainStage]bool{}
		for _, chain := range req.FunctionChains {
			if seen[chain.Stage] {
				return nil, errors.New("duplicate stage in hybrid sub-search function chains")
			}
			if len(chain.Ops) == 0 {
				return nil, errors.New("hybrid sub-search function chain must contain an operation")
			}
			seen[chain.Stage] = true
		}
		requests = append(requests, req)
	}

	var params []*commonpb.KeyValuePair
	if opt.reranker != nil {
		params = append(params, opt.reranker.GetParams()...)
	}
	params = append(params, &commonpb.KeyValuePair{Key: spLimit, Value: strconv.FormatInt(int64(opt.limit), 10)})
	if opt.offset > 0 {
		params = append(params, &commonpb.KeyValuePair{Key: spOffset, Value: strconv.FormatInt(int64(opt.offset), 10)})
	}
	if opt.timezone != "" {
		params = append(params, &commonpb.KeyValuePair{Key: spTimezone, Value: opt.timezone})
	}
	if opt.timeFields != "" {
		params = append(params, &commonpb.KeyValuePair{Key: spTimeFields, Value: opt.timeFields})
	}
	params = opt.indexHints.appendToKvPairs(params)

	r := &milvuspb.HybridSearchRequest{
		FunctionChains:        chains,
		CollectionName:        opt.collectionName,
		PartitionNames:        opt.partitionNames,
		Namespace:             opt.namespace,
		RlsPrincipal:          opt.rlsPrincipal,
		SkipRls:               opt.skipRLS,
		Requests:              requests,
		UseDefaultConsistency: opt.useDefaultConsistency,
		ConsistencyLevel:      commonpb.ConsistencyLevel(opt.consistencyLevel),
		OutputFields:          opt.outputFields,
		RankParams:            params,
	}

	if opt.functionScore != nil {
		if len(opt.functionScore.Functions) == 0 {
			return nil, errors.New("FunctionScore has no functions")
		}
		r.FunctionScore = opt.functionScore.ProtoMessage()
	}

	return r, nil
}

func NewHybridSearchOption(collectionName string, limit int, annRequests ...*AnnRequest) *hybridSearchOption {
	return &hybridSearchOption{
		collectionName:        collectionName,
		reqs:                  annRequests,
		useDefaultConsistency: true,
		limit:                 limit,
	}
}

type QueryOption interface {
	Request() (*milvuspb.QueryRequest, error)
}

type queryOption struct {
	functionChains             []*functionchain.FunctionChain
	collectionName             string
	partitionNames             []string
	namespace                  *string
	rlsPrincipal               string
	skipRLS                    bool
	queryParams                map[string]string
	outputFields               []string
	consistencyLevel           entity.ConsistencyLevel
	useDefaultConsistencyLevel bool
	expr                       string
	templateParams             map[string]any
	timezone                   string
	timeFields                 string
	ignoreGrowing              bool
	ignoreGrowingSet           bool
	groupByFields              []string
	err                        error
}

// The returned request is NOT a snapshot of slice-valued template parameters:
// it aliases the caller's backing arrays (see WithTemplateParam). Treat it as
// valid only while those slices are unmodified.
func (opt *queryOption) Request() (*milvuspb.QueryRequest, error) {
	if opt.err != nil {
		return nil, opt.err
	}
	chains, err := buildFunctionChains(opt.functionChains, "query", false)
	if err != nil {
		return nil, err
	}
	if opt.timezone != "" {
		if opt.queryParams == nil {
			opt.queryParams = make(map[string]string)
		}
		opt.queryParams[spTimezone] = opt.timezone
	}
	if opt.timeFields != "" {
		if opt.queryParams == nil {
			opt.queryParams = make(map[string]string)
		}
		opt.queryParams[spTimeFields] = opt.timeFields
	}
	if opt.ignoreGrowingSet {
		if opt.queryParams == nil {
			opt.queryParams = make(map[string]string)
		}
		opt.queryParams[spIgnoreGrowing] = strconv.FormatBool(opt.ignoreGrowing)
	}
	if len(opt.groupByFields) > 0 {
		if opt.queryParams == nil {
			opt.queryParams = make(map[string]string)
		}
		opt.queryParams[spGroupByFields] = strings.Join(opt.groupByFields, ",")
	}
	req := &milvuspb.QueryRequest{
		FunctionChains: chains,
		CollectionName: opt.collectionName,
		PartitionNames: opt.partitionNames,
		Namespace:      opt.namespace,
		RlsPrincipal:   opt.rlsPrincipal,
		SkipRls:        opt.skipRLS,
		OutputFields:   opt.outputFields,

		Expr:                  opt.expr,
		QueryParams:           entity.MapKvPairs(opt.queryParams),
		ConsistencyLevel:      opt.consistencyLevel.CommonConsistencyLevel(),
		UseDefaultConsistency: opt.useDefaultConsistencyLevel,
	}

	req.ExprTemplateValues = make(map[string]*schemapb.TemplateValue)
	for key, value := range opt.templateParams {
		tmplVal, err := any2TmplValue(value)
		if err != nil {
			return nil, err
		}
		req.ExprTemplateValues[key] = tmplVal
	}

	return req, nil
}

func (opt *queryOption) WithFilter(expr string) *queryOption {
	opt.expr = expr
	return opt
}

// A slice value (the value in `field in {the value}`) is NOT copied: the request built
// by Request() aliases the caller's backing array for []int64, []string,
// []float64 and []bool. This avoids duplicating a membership list that can
// reach hundreds of megabytes, at the cost of a lifetime rule:
//
//	DO NOT mutate a slice passed here until the Search/Query call using it has
//	returned. Mutating it earlier changes what the server sees, and mutating it
//	after Request() changes an already-returned protobuf message.
//
// Pass a copy if the caller intends to keep writing to the slice.
func (opt *queryOption) WithTemplateParam(key string, val any) *queryOption {
	opt.templateParams[key] = val
	return opt
}

func (opt *queryOption) WithOffset(offset int) *queryOption {
	if opt.queryParams == nil {
		opt.queryParams = make(map[string]string)
	}
	opt.queryParams[spOffset] = strconv.Itoa(offset)
	return opt
}

func (opt *queryOption) WithLimit(limit int) *queryOption {
	if opt.queryParams == nil {
		opt.queryParams = make(map[string]string)
	}
	opt.queryParams[spLimit] = strconv.Itoa(limit)
	return opt
}

// WithOrderByFields sorts query results by the given scalar fields.
// Each spec is "fieldName" or "fieldName:asc" / "fieldName:desc" (default asc).
// A grouped query can also sort by aggregate expressions such as
// "count(*):desc", even when they are not output fields.
// The server requires an explicit limit unless a grouped query sorts by an
// aggregate expression.
func (opt *queryOption) WithOrderByFields(fields ...string) *queryOption {
	if opt.queryParams == nil {
		opt.queryParams = make(map[string]string)
	}
	opt.queryParams[spOrderByFields] = strings.Join(fields, ",")
	return opt
}

// WithIndexHints specifies scalar index names to prefer during query execution.
// Calling WithIndexHints() with no arguments sends an explicit empty list ("[]").
// Servers without query-hint support ignore this parameter.
func (opt *queryOption) WithIndexHints(indexNames ...string) *queryOption {
	opt.queryParams[spIndexHints] = encodeIndexHints(indexNames)
	return opt
}

// WithIndexHintStrict controls whether missing or unusable hinted scalar
// indexes fail the query instead of falling back. Setting strict=true without
// index hints is rejected by the server; servers without query-hint support
// ignore this parameter.
func (opt *queryOption) WithIndexHintStrict(strict bool) *queryOption {
	opt.queryParams[spIndexHintStrict] = strconv.FormatBool(strict)
	return opt
}

func (opt *queryOption) WithOutputFields(fieldNames ...string) *queryOption {
	opt.outputFields = fieldNames
	return opt
}

// WithTimezone sets the IANA time zone ID used to render timestamptz output
// fields. The default is the collection timezone.
func (opt *queryOption) WithTimezone(timezone string) *queryOption {
	opt.timezone = timezone
	return opt
}

// WithTimeFields sets a comma-separated list of time-field elements to extract
// from timestamptz output fields, e.g. "year, month, day". The server renders
// the listed components into the result.
func (opt *queryOption) WithTimeFields(timeFields string) *queryOption {
	opt.timeFields = timeFields
	return opt
}

// WithIgnoreGrowing sets whether the query ignores growing segments. The
// default is false.
func (opt *queryOption) WithIgnoreGrowing(ignoreGrowing bool) *queryOption {
	opt.ignoreGrowing = ignoreGrowing
	opt.ignoreGrowingSet = true
	return opt
}

// WithGroupByFields groups query rows by the given scalar fields.
func (opt *queryOption) WithGroupByFields(fields ...string) *queryOption {
	opt.groupByFields = fields
	return opt
}

func (opt *queryOption) WithConsistencyLevel(consistencyLevel entity.ConsistencyLevel) *queryOption {
	opt.consistencyLevel = consistencyLevel
	opt.useDefaultConsistencyLevel = false
	return opt
}

func (opt *queryOption) WithPartitions(partitionNames ...string) *queryOption {
	opt.partitionNames = partitionNames
	return opt
}

// WithNamespace sets the collection namespace on the request.
//
// Deprecated: Collection namespace has been removed and is no longer supported by Milvus.
func (opt *queryOption) WithNamespace(namespace string) *queryOption {
	opt.namespace = &namespace
	return opt
}

func (opt *queryOption) WithRLSPrincipal(principal string) *queryOption {
	opt.rlsPrincipal = principal
	return opt
}

func (opt *queryOption) WithSkipRLS(skip bool) *queryOption {
	opt.skipRLS = skip
	return opt
}

// WithCalcDistance requests a per-row distance/similarity column for the query.
// The params map mirrors the server's calc_distance query param:
//
//	metric_type, field, vector, output_name
//
// The map is JSON-marshaled into the request's calc_distance query param
// verbatim. The vector value may be a []float32 (dense), a []byte or []int
// (binary), a map (sparse), or a string (single-row expression). A []byte
// binary reference is rewritten to a numeric slice before encoding, because
// json would otherwise base64-mangle it into a string the server misreads as
// the expression form. The marshal fails — and Request() returns the error —
// when vector contains NaN/Inf, which the server would reject anyway.
func (opt *queryOption) WithCalcDistance(params map[string]any) *queryOption {
	// A prior failed marshal (e.g. a NaN/Inf reference) must not poison this
	// builder forever: reset the error so a corrected call can recover.
	opt.err = nil
	// json.Marshal encodes []byte as a base64 string, which the server's
	// parseCalcDistance would read as the expression form; rewrite it to the
	// numeric-slice wire contract for BinaryVector references before encoding.
	// A shallow copy keeps the caller's map unmodified.
	if raw, ok := params["vector"].([]byte); ok {
		vec := make([]int, len(raw))
		for i, b := range raw {
			vec[i] = int(b)
		}
		params = maps.Clone(params)
		params["vector"] = vec
	}
	s, err := json.Marshal(params)
	if err != nil {
		opt.err = err
		return opt
	}
	if opt.queryParams == nil {
		opt.queryParams = make(map[string]string)
	}
	opt.queryParams["calc_distance"] = string(s)
	return opt
}

func (opt *queryOption) WithIDs(ids column.Column) *queryOption {
	opt.expr = pks2Expr(ids)
	return opt
}

func pks2Expr(ids column.Column) string {
	var expr string
	pkName := ids.Name()
	switch ids.Type() {
	case entity.FieldTypeInt64:
		expr = fmt.Sprintf("%s in %s", pkName, strings.Join(strings.Fields(fmt.Sprint(ids.FieldData().GetScalars().GetLongData().GetData())), ","))
	case entity.FieldTypeVarChar:
		data := ids.FieldData().GetScalars().GetData().(*schemapb.ScalarField_StringData).StringData.GetData()
		data = lo.Map(data, func(id string, _ int) string { return fmt.Sprintf("%q", id) })
		expr = fmt.Sprintf("%s in [%s]", pkName, strings.Join(data, ","))
	}
	return expr
}

// column2IDs converts a column.Column of primary keys to schemapb.IDs
// Used for search by primary key functionality
func column2IDs(ids column.Column) (*schemapb.IDs, error) {
	if ids == nil {
		return nil, errors.New("ids column cannot be nil")
	}

	result := &schemapb.IDs{}
	switch ids.Type() {
	case entity.FieldTypeInt64:
		data := ids.FieldData().GetScalars().GetLongData().GetData()
		result.IdField = &schemapb.IDs_IntId{
			IntId: &schemapb.LongArray{
				Data: data,
			},
		}
	case entity.FieldTypeVarChar, entity.FieldTypeString:
		data := ids.FieldData().GetScalars().GetStringData().GetData()
		result.IdField = &schemapb.IDs_StrId{
			StrId: &schemapb.StringArray{
				Data: data,
			},
		}
	default:
		return nil, fmt.Errorf("unsupported primary key type %v for search by IDs", ids.Type())
	}

	return result, nil
}

func NewQueryOption(collectionName string) *queryOption {
	return &queryOption{
		collectionName:             collectionName,
		useDefaultConsistencyLevel: true,
		consistencyLevel:           entity.ClBounded,
		queryParams:                make(map[string]string),
		templateParams:             make(map[string]any),
	}
}

type RunAnalyzerOption interface {
	Request() (*milvuspb.RunAnalyzerRequest, error)
}

type runAnalyzerOption struct {
	text           []string
	collectionName string
	fieldName      string
	analyzerNames  []string
	analyzerParams string
	withDetail     bool
	withHash       bool
	err            error
}

func (opt *runAnalyzerOption) Request() (*milvuspb.RunAnalyzerRequest, error) {
	if opt.err != nil {
		return nil, opt.err
	}
	return &milvuspb.RunAnalyzerRequest{
		Placeholder:    lo.Map(opt.text, func(str string, _ int) []byte { return []byte(str) }),
		AnalyzerParams: opt.analyzerParams,
		CollectionName: opt.collectionName,
		FieldName:      opt.fieldName,
		AnalyzerNames:  opt.analyzerNames,
		WithDetail:     opt.withDetail,
		WithHash:       opt.withHash,
	}, nil
}

func (opt *runAnalyzerOption) WithAnalyzerParamsStr(params string) *runAnalyzerOption {
	opt.analyzerParams = params
	return opt
}

func (opt *runAnalyzerOption) WithAnalyzerParams(params map[string]any) *runAnalyzerOption {
	s, err := json.Marshal(params)
	if err != nil {
		opt.err = err
	}
	opt.analyzerParams = string(s)
	return opt
}

func (opt *runAnalyzerOption) WithDetail() *runAnalyzerOption {
	opt.withDetail = true
	return opt
}

func (opt *runAnalyzerOption) WithHash() *runAnalyzerOption {
	opt.withHash = true
	return opt
}

func (opt *runAnalyzerOption) WithField(collectionName, fieldName string) *runAnalyzerOption {
	opt.collectionName = collectionName
	opt.fieldName = fieldName
	return opt
}

func (opt *runAnalyzerOption) WithAnalyzerName(names ...string) *runAnalyzerOption {
	opt.analyzerNames = names
	return opt
}

func NewRunAnalyzerOption(text ...string) *runAnalyzerOption {
	return &runAnalyzerOption{
		text: text,
	}
}

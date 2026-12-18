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

package frame

import (
	"context"
	"strings"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/function/chain"
	"github.com/milvus-io/milvus/internal/util/function/highlight"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
)

type ScoreInfo struct {
	MetricType     string
	ScoreRewritten bool
}

// LargerIsBetter uses the metric reported by the shard. A chain that replaced
// the score has already converted it to a similarity.
func (s ScoreInfo) LargerIsBetter() bool {
	return s.ScoreRewritten || metric.PositivelyRelated(s.MetricType)
}

type SearchLayout struct {
	IsAdvanced         bool                           // len(SubReqs)>0, including a single hybrid sub-search
	SubReqs            []*internalpb.SubSearchRequest // request order, including per-path NQ and windows
	NQ                 int64
	TopK               int64
	Offset             int64
	Scores             []ScoreInfo
	GroupByFieldIDs    []int64
	GroupSize          int64
	PreserveCandidates bool
}

type SearchBatch struct {
	ExecutionMeta
	SearchLayout
	Results   []*internalpb.SearchResults
	ReadUsage *internalpb.QueryReadUsage
}

type SearchMode uint8

const (
	SearchUnfused SearchMode = iota
	SearchFused
	SearchAgg
)

// SearchTrace retains diagnostic stage values only when the caller requests
// them. It follows the winning branch and is released after projection.
type SearchTrace struct {
	IDs    []dag.NodeID
	Values []any
}

// SearchFrame.Results is in sub-request order until fusion, then contains
// one result. IDs and ElementIndices jointly identify rows. Aggregate mode
// uses AggBuckets and AggTopks in place of ordinary hits.
type SearchFrame struct {
	ExecutionMeta
	SearchLayout
	Trace          *SearchTrace
	Mode           SearchMode
	Results        []*schemapb.SearchResultData
	AllSearchCount int64  // recorded before reranking
	CollectionName string // public request name, which may be an alias
}

// CopySearchData does not copy protobuf runtime state or column buffers.
// Callers replacing cells must detach the corresponding columns separately.
func CopySearchData(d *schemapb.SearchResultData) *schemapb.SearchResultData {
	out := &schemapb.SearchResultData{
		NumQueries:              d.NumQueries,
		TopK:                    d.TopK,
		FieldsData:              d.FieldsData,
		Scores:                  d.Scores,
		Ids:                     d.Ids,
		Topks:                   d.Topks,
		OutputFields:            d.OutputFields,
		GroupByFieldValue:       d.GroupByFieldValue,
		GroupByFieldValues:      d.GroupByFieldValues,
		AllSearchCount:          d.AllSearchCount,
		Distances:               d.Distances,
		SearchIteratorV2Results: d.SearchIteratorV2Results,
		Recalls:                 d.Recalls,
		PrimaryFieldName:        d.PrimaryFieldName,
		HighlightResults:        d.HighlightResults,
		ElementIndices:          d.ElementIndices,
		AggBuckets:              d.AggBuckets,
		AggTopks:                d.AggTopks,
	}
	out.ProtoReflect().SetUnknown(d.ProtoReflect().GetUnknown())
	return out
}

// InsufficientSearchHits checks the final per-query window before null
// placeholders are restored. Aggregate bucket counts are not hit counts.
func InsufficientSearchHits(topks []int64, limit int64) bool {
	for _, n := range topks {
		if n < limit {
			return true
		}
	}
	return false
}

type SearchResponse struct {
	Report ExecutionReport
	ExecutionMeta
	Result        *milvuspb.SearchResults
	ReturnedBytes uint64
}

type FieldSource uint8

const (
	FieldsFromReduce FieldSource = iota
	FieldsFromRetainedRead
)

type FieldBatch struct {
	Source         FieldSource
	Fields         []*schemapb.FieldData
	IDs            *schemapb.IDs
	ElementIndices []int64
	RowMapping     []int // hit index to field row
}

type PlaceholderSource uint8

const (
	PlaceholderFromPK PlaceholderSource = iota
	PlaceholderFromEmbedding
)

type PackedPath struct {
	PlaceholderGroup []byte
	Nq               int64
}

// PackedPlaceholder belongs to one read binding. PK lookups retain a row mask
// in request order. Hybrid embedding keeps every path, including unmodified
// paths, in sub-request order. All payloads are read-only once published.
type PackedPlaceholder struct {
	Source        PlaceholderSource
	CollectionID  int64
	SchemaVersion int32
	PKType        schemapb.DataType
	OrigNQ        int64
	ValidNQ       int64
	ValidData     []bool

	PlaceholderGroup []byte
	Nq               int64
	SubPlaceholders  []PackedPath
}

func (p *PackedPlaceholder) AllNull() bool {
	return len(p.ValidData) > 0 && p.ValidNQ == 0
}

// ApplyToSearchRequest pairs each payload with the NQ produced alongside it.
// Never reuse a packed result across a collection or schema change, even if
// the old schema version was zero.
func (p *PackedPlaceholder) ApplyToSearchRequest(req *internalpb.SearchRequest) (*internalpb.SearchRequest, error) {
	if p.CollectionID != req.CollectionID || p.SchemaVersion != req.SchemaVersion {
		return nil, merr.WrapErrServiceInternalMsg("packed placeholder binding (%d, %d) differs from search binding (%d, %d)",
			p.CollectionID, p.SchemaVersion, req.CollectionID, req.SchemaVersion)
	}
	if len(p.SubPlaceholders) != len(req.SubReqs) {
		return nil, merr.WrapErrServiceInternalMsg("packed placeholder has %d sub-requests, expected %d", len(p.SubPlaceholders), len(req.SubReqs))
	}
	out := CopySearchRequest(req)
	out.PlaceholderGroup, out.Nq = p.PlaceholderGroup, p.Nq
	for i, sub := range p.SubPlaceholders {
		out.SubReqs[i].PlaceholderGroup, out.SubReqs[i].Nq = sub.PlaceholderGroup, sub.Nq
	}
	return out, nil
}

// CopySearchRequest detaches the request and sub-request envelopes. Serialized
// plans, placeholder buffers and other unchanged fields remain borrowed, as in
// CopySearchData. Copying a protobuf struct directly would copy runtime state.
func CopySearchRequest(req *internalpb.SearchRequest) *internalpb.SearchRequest {
	out := &internalpb.SearchRequest{
		Base:                    req.Base,
		ReqID:                   req.ReqID,
		DbID:                    req.DbID,
		CollectionID:            req.CollectionID,
		PartitionIDs:            req.PartitionIDs,
		Dsl:                     req.Dsl,
		PlaceholderGroup:        req.PlaceholderGroup,
		DslType:                 req.DslType,
		SerializedExprPlan:      req.SerializedExprPlan,
		OutputFieldsId:          req.OutputFieldsId,
		MvccTimestamp:           req.MvccTimestamp,
		GuaranteeTimestamp:      req.GuaranteeTimestamp,
		TimeoutTimestamp:        req.TimeoutTimestamp,
		Nq:                      req.Nq,
		Topk:                    req.Topk,
		MetricType:              req.MetricType,
		IgnoreGrowing:           req.IgnoreGrowing,
		Username:                req.Username,
		IsAdvanced:              req.IsAdvanced,
		Offset:                  req.Offset,
		ConsistencyLevel:        req.ConsistencyLevel,
		GroupByFieldId:          req.GroupByFieldId,
		GroupSize:               req.GroupSize,
		FieldId:                 req.FieldId,
		IsTopkReduce:            req.IsTopkReduce,
		IsRecallEvaluation:      req.IsRecallEvaluation,
		IsIterator:              req.IsIterator,
		AnalyzerName:            req.AnalyzerName,
		CollectionTtlTimestamps: req.CollectionTtlTimestamps,
		EntityTtlPhysicalTime:   req.EntityTtlPhysicalTime,
		PkFilter:                req.PkFilter,
		SearchType:              req.SearchType,
		GroupByFieldIds:         req.GroupByFieldIds,
		SchemaVersion:           req.SchemaVersion,
		CollectSearchReadUsage:  req.CollectSearchReadUsage,
		SearchReadFieldIds:      req.SearchReadFieldIds,
	}
	out.ProtoReflect().SetUnknown(req.ProtoReflect().GetUnknown())
	if req.SubReqs != nil {
		out.SubReqs = make([]*internalpb.SubSearchRequest, len(req.SubReqs))
	}
	for i, sub := range req.SubReqs {
		out.SubReqs[i] = &internalpb.SubSearchRequest{
			Dsl:                sub.Dsl,
			PlaceholderGroup:   sub.PlaceholderGroup,
			DslType:            sub.DslType,
			SerializedExprPlan: sub.SerializedExprPlan,
			Nq:                 sub.Nq,
			PartitionIDs:       sub.PartitionIDs,
			Topk:               sub.Topk,
			Offset:             sub.Offset,
			MetricType:         sub.MetricType,
			GroupByFieldId:     sub.GroupByFieldId,
			GroupSize:          sub.GroupSize,
			FieldId:            sub.FieldId,
			IgnoreGrowing:      sub.IgnoreGrowing,
			AnalyzerName:       sub.AnalyzerName,
			SearchType:         sub.SearchType,
			Skip:               sub.Skip,
		}
		out.SubReqs[i].ProtoReflect().SetUnknown(sub.ProtoReflect().GetUnknown())
	}
	return out
}

// RequeryFunc reads retained candidates using the winning scan's schema and
// shard plans. Its cost covers only this additional read.
type RequeryFunc func(context.Context, ExecutionMeta, *schemapb.IDs, []string) (*FieldBatch, segcore.StorageCost, error)

// AnalyzerRunner isolates lexical analysis from task scheduling and metadata.
type AnalyzerRunner interface {
	RunAnalyzer(context.Context, *querypb.GetHighlightRequest) (*querypb.GetHighlightResponse, error)
}

type HighlightTaskSpec struct {
	*querypb.HighlightTask
	PreTags, PostTags   [][]byte
	AnalyzerNameFieldID int64
}

type HighlightSpec struct {
	Tasks    []HighlightTaskSpec
	Analyzer AnalyzerRunner
	Semantic *highlight.SemanticHighlight
}

// SearchReduceSpec contains only the parameters fixed at compilation.
// The runtime request layout, score provenance and raw results travel together.
type SearchReduceSpec struct {
	Schema       *schemapb.CollectionSchema
	PKType       schemapb.DataType
	QueryInfos   []*planpb.QueryInfo
	CollectionID int64
	PartitionIDs []int64
	ReduceOffset int64
	Aggregation  bool
}

type RerankSpec struct {
	Schema                          *schemapb.CollectionSchema
	DBName                          string
	NQ, Limit, Offset, RoundDecimal int64
	GroupByField                    string
	GroupSize                       int64
	GroupScorer                     string
	InputPlan                       *chain.DataFrameInputPlan
	FunctionScore                   *schemapb.FunctionScore
	LegacyParams                    []*commonpb.KeyValuePair
	Chain                           *chain.ChainRepr
}

type OrganizeFieldsSpec struct {
	Schema       *schemapb.CollectionSchema
	PrimaryField *schemapb.FieldSchema
	CollectionID int64
}

type SearchProjectSpec struct {
	Schema                 *schemapb.CollectionSchema
	TranslatedOutputFields []string
	// A physical projection stops after filtering the candidate columns.
	// PostExecute supplies Output for the user-visible logical result.
	Output *SearchOutputSpec
}

type SearchOutputSpec struct {
	PrimaryField      *schemapb.FieldSchema
	CollectionName    string
	UserOutputFields  []string
	IncludePrimaryKey bool
}

type OrderBySpec struct {
	Fields         []OrderByField
	GroupByFieldID int64
	GroupSize      int64
	Limit, Offset  int64
}

type OrderByField struct {
	FieldName       string // Top-level field name for result lookup (e.g., "metadata" or "$meta" for dynamic fields)
	FieldID         int64  // Field ID for validation
	JSONPath        string // JSON Pointer format: "/price" or "/user/age" (empty for non-JSON fields)
	Ascending       bool   // true for ASC, false for DESC
	NullsFirst      bool   // true for NULLS FIRST, false for NULLS LAST
	OutputFieldName string // Field name to request in requery (e.g., "age" for dynamic fields, "metadata" for JSON fields)
	IsDynamicField  bool   // true if this is a dynamic field (uses $meta extraction at QueryNode)
}

const (
	ElementScopeKey        = "element_scope"
	ElementCollapseMax     = "max"
	ElementCollapseSum     = "sum"
	ElementCollapseAvg     = "avg"
	ElementCollapseTopKSum = "topk_sum"
	ElementCollapseTopKAvg = "topk_avg"
)

type ElementCollapseSpec struct {
	Strategy string
	TopK     int
}

type HybridSubSearchKind int

const (
	HybridSubSearchNormal HybridSubSearchKind = iota
	HybridSubSearchStructEmbList
	HybridSubSearchStructElement
)

type HybridSubSearchInfo struct {
	Kind                  HybridSubSearchKind
	ParentStructFieldName string
	ElementScopeProvided  bool
	Collapse              ElementCollapseSpec
}

func IsElementCollapseSumFamily(strategy string) bool {
	return strategy == ElementCollapseSum || strategy == ElementCollapseTopKSum
}

func ValidateElementCollapseMetricType(config ElementCollapseSpec, metricType string) error {
	if config.Strategy == "" ||
		!IsElementCollapseSumFamily(config.Strategy) ||
		strings.TrimSpace(metricType) == "" ||
		metric.PositivelyRelated(metricType) {
		return nil
	}
	return merr.WrapErrParameterInvalidMsg(
		"%s.collapse.strategy %s is only supported for positively related metrics",
		ElementScopeKey, config.Strategy)
}

func InferElementLevelHybrid(infos []HybridSubSearchInfo) bool {
	if len(infos) == 0 {
		return false
	}
	parent := ""
	for _, info := range infos {
		if info.Kind != HybridSubSearchStructElement {
			return false
		}
		if parent == "" {
			parent = info.ParentStructFieldName
			continue
		}
		if info.ParentStructFieldName != parent {
			return false
		}
	}
	return true
}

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
	"time"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/agg"
	"github.com/milvus-io/milvus/internal/util/reduce/orderby"
	"github.com/milvus-io/milvus/internal/util/schemautil"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

// Request values (including slices, maps and message payloads) are read-only.
// Names, expressions and templates survive a rebind without carrying field IDs
// or a serialized plan from a previous schema.
type ReadRequest struct {
	DBName           string
	CollectionName   string
	CollectionID     int64 // Optional identity check, e.g. an iterator or DML target.
	PartitionNames   []string
	OutputFields     []string // Includes query aggregate and percentile expressions.
	Timezone         string
	Time             TimeSpec
	Iterator         *IteratorSpec // nil for non-iterator reads.
	Wire             WireOptions
	CollectReadUsage bool
}

type ConsistencySpec struct {
	Level                 commonpb.ConsistencyLevel
	UseDefaultConsistency bool
	GuaranteeTimestamp    uint64 // Original caller value, including legacy sentinels.
}

// Ordinary reads sample by consistency. Fixed reads select one scalar barrier,
// one pair of exact WAL frontiers, or a prior execution's binding and plans.
// A non-nil empty Plans slice is an authoritative empty selection.
type TimeSpec struct {
	ConsistencySpec
	BeginTs     uint64 // Optional host-assigned timestamp. Zero lets the client stamp the read.
	BarrierMVCC uint64
	MVCC        *viewpb.QueryPlanMVCC
	Retained    *frame.ExecutionMeta
}

type IteratorSpec struct {
	SearchV2    *planpb.SearchIteratorV2Info
	QueryCursor *planpb.QueryIteratorCursor
	// An untyped cursor from an SDK is decoded against the bound PK type.
	LastPK            *string
	LastElementOffset int64
	ReduceStopForBest bool
}

type WireOptions struct {
	Raw                  bool // Internal reads skip public result formatting.
	NotReturnAllMeta     bool
	LegacyGroupByWire    bool
	TimeFields           []string
	MeasureReturnedBytes bool
	MaxOutputSize        int64
	OnReduced            func()
}

type Filter struct {
	Expr           string
	TemplateValues map[string]*schemapb.TemplateValue
}

type OrderByField = orderby.FieldSpec

type GroupByRequest struct {
	Fields          []string
	GroupSize       int64
	StrictGroupSize bool
	JSONPath        string
	JSONType        schemapb.DataType
	StrictCast      bool
	Scorer          string
}

// SubSearchRequest is one ANN path. Params contains the index-specific JSON
// and range options. Each hybrid path retains its own filters and scorers.
type SubSearchRequest struct {
	Filter
	DSLType          commonpb.DslType
	AnnsField        string
	PlaceholderGroup []byte
	NQ               int64
	TopK             int64
	RoundDecimal     int64 // -1 disables rounding. Each hybrid path has its own precision.
	MetricType       string
	Params           json.RawMessage
	Hints            string
	Analyzer         string
	IgnoreGrowing    bool
	ElementScope     *frame.ElementCollapseSpec
	// Hybrid paths may carry their own collection identity, ordering
	// validation or unsupported iterator options from an older SDK.
	PathCollectionID int64
	PathIterator     *IteratorSpec
	PathOrderBy      []OrderByField
	FunctionScore    *schemapb.FunctionScore
	FunctionChains   []*schemapb.FunctionChain
}

// SearchRequest uses the embedded path for a single search, with IDs in
// place of a placeholder for search-by-PK. Any non-empty SubRequests selects
// hybrid search, including a single sub-request. Top-level scoring then runs
// across paths. The embedded TopK and RoundDecimal then describe the final
// window and precision after fusion.
type SearchRequest struct {
	ReadRequest
	SubSearchRequest
	IDs                  *schemapb.IDs
	SubRequests          []SubSearchRequest
	Offset               int64
	OrderBy              []OrderByField
	GroupBy              *GroupByRequest
	SearchAgg            *commonpb.SearchAggregationSpec
	Rerank               *RerankRequest
	Highlight            *HighlightRequest
	AllowOptimizedSearch bool
	RecallEvaluation     bool
	RetryHooks           RetryHooks
	Observer             SearchObserver
	CollectFeatureBits   bool
	Username             string
	MessageID            func() int64
	TraceEnabled         bool
}

// SearchPathInfo describes an ANN path before model execution and quota clamping.
type SearchPathInfo struct {
	Schema                                 *schemapb.CollectionSchema
	Plan                                   *planpb.QueryInfo
	Placeholder                            commonpb.PlaceholderType
	PlaceholderGroup                       []byte
	NQ, RequestedLimit                     int64
	Iterator, RangeSearch, IterativeFilter bool
}

// SearchObserver reports a single request's work. Observers must treat all
// payloads as read-only. They never provide data or schedule nested reads.
type SearchObserver struct {
	OnParsedExpr func(*planpb.Expr)
	OnParse      func(time.Duration, error, map[string]*schemapb.TemplateValue)
	OnProjection func(*schemautil.SchemaInfo, []string, []string)
	OnPath       func(SearchPathInfo)
	OnCompiled   func(*frame.ReadBinding, *internalpb.SearchRequest, []*planpb.QueryInfo)
	OnScanned    func(frame.ExecutionMeta)
	OnFallback   func(bool)
	OnRecall     func()
	// OnAttempt receives the physical ANN page before nullable PK expansion.
	// An all-null lookup has no ANN attempt to report.
	OnAttempt func(context.Context, *frame.SearchResponse)
	OnTrace   func(context.Context, string, []dag.NodeID, []any)
}

// RerankRequest carries the legacy ranking strategy and its JSON options.
type RerankRequest struct {
	Strategy string
	Params   json.RawMessage
}

type HighlightRequest struct {
	Type   commonpb.HighlightType
	Params map[string]string
}

// ReadPurpose distinguishes the DML read contracts before building the DAG.
// Delete needs a fresh barrier on each attempt. Upsert reads by primary key
// with Strong consistency and may collect snapshots for a later CAS check.
type ReadPurpose uint8

const (
	QueryRead ReadPurpose = iota
	DeleteRead
	UpsertRead
	searchRead // Selected by Search, never supplied by Query callers.
)

type QueryRequest struct {
	ReadRequest
	Filter
	IDs                *schemapb.IDs
	Limit              int64 // typeutil.Unlimited for an unbounded read.
	Offset             int64
	IgnoreGrowing      bool
	GroupBy            []string
	OrderBy            []OrderByField
	PostProcess        *PostProcessRequest
	CalcDistance       *CalcDistanceRequest
	Purpose            ReadPurpose
	ReadFields         []string // Additional source fields to meter, e.g. the conditional upsert version.
	RequireComplete    bool     // Reject truncated batches before any mutation.
	RetryHooks         RetryHooks
	Observer           QueryObserver
	CollectFeatureBits bool
	Username           string
	MessageID          func() (int64, error) // Optional host ID for this attempt.
	DBID               int64
	// A write may require a particular set of published input columns.
	// Check before planning each attempt, against the exact read schema.
	ValidateReadSchema func(*schemautil.SchemaInfo) error
	// A reference lookup is part of its parent attempt and cannot rebind.
	parent *boundRead
}

// QueryObserver receives synchronous compilation and execution events. All
// arguments are read-only and belong to the current attempt.
type QueryObserver struct {
	OnParsedExpr    func(*planpb.Expr)
	OnParse         func(time.Duration, error)
	OnProjection    func(*schemautil.SchemaInfo, []string, []string, []agg.AggregateBase)
	OnBound         func(*frame.ReadBinding)
	OnScanned       func(frame.QueryMeta)
	OnCompleteShard func(count, remote, total int64)
}

type PostProcessRequest struct {
	FunctionChains []*schemapb.FunctionChain
}

// CalcDistanceRequest selects exactly one reference input. Vector encoding
// depends on the field's data type and dimension at bind time.
type CalcDistanceRequest struct {
	FieldName  string
	MetricType string
	OutputName string
	Vector     json.RawMessage
	Expression string
}

// StatisticsRequest contains the host's loaded scope. The host handles any
// unloaded partitions separately. A zero barrier selects Strong sampling.
type StatisticsRequest struct {
	CollectionID int64
	PartitionIDs []int64
	BarrierMVCC  uint64
}

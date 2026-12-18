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

// Package plan represents the logical DQL graph, its deterministic rewrites,
// and lowering to executable, typed DAG nodes.
package plan

import (
	"maps"
	"reflect"
	"slices"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/agg"
	"github.com/milvus-io/milvus/internal/util/function/chain"
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/internal/util/reduce/orderby"
	searchagg "github.com/milvus-io/milvus/internal/util/searchutil/agg"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/internal/views/queryclient/nodes"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type (
	LogicalID   uint32 // Zero denotes an absent optional edge.
	LogicalKind string
)

type ColRef struct {
	FieldID  int64
	Name     string
	DataType schemapb.DataType
	Virtual  bool
}

type LogicalSchema struct {
	Cols                           []ColRef
	HasScore, HasPK, HasElementIdx bool
}

// LogicalSpec permits value literals at the builder boundary. WithID returns
// an owned node, copying mutable planning slices. Parsed expressions, schemas,
// and prepared function/aggregation descriptors are shared immutable inputs.
type LogicalSpec interface {
	WithID(LogicalID) LogicalNode
}

type LogicalNode interface {
	LogicalSpec
	ID() LogicalID
	Kind() LogicalKind
	Inputs() []LogicalID
	OutputSchema() LogicalSchema
	RequiredInputs() [][]ColRef
	Explain() string

	// Only the builder and optimizer assign inferred schemas before publication.
	setSchema(LogicalSchema)
}

type nodeMeta struct {
	id     LogicalID
	output LogicalSchema
}

func (n nodeMeta) ID() LogicalID { return n.id }
func (n nodeMeta) OutputSchema() LogicalSchema {
	out := n.output
	out.Cols = slices.Clone(out.Cols)
	return out
}
func (n *nodeMeta) setSchema(s LogicalSchema) { n.output = s }

// LogicalGraph is immutable once built. IDs remain stable across rewrites,
// so the topological position of a node need not equal its ID.
type LogicalGraph struct {
	Nodes   []LogicalNode
	Outputs []LogicalID
	Named   map[string]LogicalID
}

func (g *LogicalGraph) Node(id LogicalID) (LogicalNode, bool) {
	for _, n := range g.Nodes {
		if n.ID() == id {
			return n, true
		}
	}
	return nil, false
}

func (g *LogicalGraph) Clone() *LogicalGraph {
	out := &LogicalGraph{Nodes: make([]LogicalNode, len(g.Nodes)), Outputs: slices.Clone(g.Outputs), Named: maps.Clone(g.Named)}
	for i, n := range g.Nodes {
		out.Nodes[i] = n.WithID(n.ID())
	}
	return out
}

func (g *LogicalGraph) Validate() error {
	if g == nil || len(g.Outputs) == 0 {
		return merr.WrapErrServiceInternalMsg("logical graph requires at least one output")
	}
	seen := make(map[LogicalID]bool, len(g.Nodes))
	for i, n := range g.Nodes {
		if n == nil || reflect.ValueOf(n).IsNil() || n.ID() == 0 || seen[n.ID()] {
			return merr.WrapErrServiceInternalMsg("invalid or duplicate logical node at position %d", i)
		}
		for _, id := range n.Inputs() {
			if !seen[id] {
				return merr.WrapErrServiceInternalMsg("logical %s %d requires an earlier input %d", n.Kind(), n.ID(), id)
			}
		}
		// The frame specs are also used by physical nodes. Runtime fields belong
		// to LowerEnv and must never capture a client or observer in a logical plan.
		switch v := n.(type) {
		case *LogicalHighlight:
			if v.Spec.Analyzer != nil || v.Spec.Semantic != nil {
				return merr.WrapErrServiceInternalMsg("highlight runtime belongs in LowerEnv")
			}
		case *LogicalProject:
			if v.SearchWire.OnReduced != nil || v.QueryWire.OnReduced != nil {
				return merr.WrapErrServiceInternalMsg("wire observer belongs in LowerEnv")
			}
		case *LogicalPostProcess:
			if v.Plan != nil && v.Plan.Chain != nil {
				return merr.WrapErrServiceInternalMsg("PostProcess requires a static chain representation")
			}
		}
		seen[n.ID()] = true
	}
	for _, id := range g.Outputs {
		if !seen[id] {
			return merr.WrapErrServiceInternalMsg("invalid logical output %d", id)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(g.Named)) {
		if name == "" || !seen[g.Named[name]] {
			return merr.WrapErrServiceInternalMsg("invalid logical definition %q", name)
		}
	}
	return nil
}

type LogicalBuilder struct {
	nodes []LogicalNode
	named map[string]LogicalID
}

func (b *LogicalBuilder) Add(spec LogicalSpec) LogicalID {
	id := LogicalID(len(b.nodes) + 1)
	b.nodes = append(b.nodes, spec.WithID(id))
	return id
}

func (b *LogicalBuilder) Define(name string, id LogicalID) {
	if b.named == nil {
		b.named = make(map[string]LogicalID)
	}
	b.named[name] = id
}

func (b *LogicalBuilder) Build(outputs ...LogicalID) (*LogicalGraph, error) {
	g := &LogicalGraph{Nodes: b.nodes, Outputs: outputs, Named: b.named}
	return g.Clone().finish()
}

func (g *LogicalGraph) finish() (*LogicalGraph, error) {
	if err := g.Validate(); err != nil {
		return nil, err
	}
	g.inferSchemas()
	return g, nil
}

type LookupPurpose uint8

const (
	LookupSearchByPK LookupPurpose = iota + 1
	LookupCalcDistanceRef
	LookupReference
)

type CalcDistanceLookupSpec struct {
	FieldName, MetricType, OutputName string
}

type LogicalLookup struct {
	nodeMeta
	Purpose                LookupPurpose
	DBName, CollectionName string
	IDs                    *schemapb.IDs
	Expr                   string
	Predicates             []*planpb.Expr
	OutputFields           []string
	PrimaryField           *schemapb.FieldSchema
	TargetField            string
	BM25, CollectReadUsage bool
	Username               string
	IgnoreGrowing          bool
	CalcDistance           *CalcDistanceLookupSpec
}

type LogicalEmbed struct {
	nodeMeta
	Input         LogicalID
	QueryFieldIDs []int64
	CollectionID  int64
	SchemaVersion int32
	Signature     string
}

type FallbackPolicy struct {
	Enabled bool
	// ExpectedLimit can supply the final hybrid window independently of any
	// sub-search window. Otherwise lowering uses the ranking spec's limit.
	ExpectedLimit int64
}

type RecallPolicy struct {
	Allowed, Requested bool
}

// ExecutionPolicy describes the branches eligible for a given scan.
type ExecutionPolicy struct {
	Fallback FallbackPolicy
	Recall   RecallPolicy
}

type LogicalVectorScan struct {
	nodeMeta
	Input                      LogicalID
	IsAdvanced                 bool
	Schema                     *schemapb.CollectionSchema
	CollectionID               int64
	Predicates                 []*planpb.Expr
	TopK, Offset, ReduceOffset int64
	GroupByFieldIDs            []int64
	GroupSize                  int64
	Scores                     []frame.ScoreInfo
	SubSearches                []frame.HybridSubSearchInfo
	QueryInfos                 []*planpb.QueryInfo
	MetricType                 string
	PartitionIDs               []int64
	SubPartitionIDs            [][]int64
	ScanOutputCols             []ColRef
	AllowScanOutputFields      bool
	RequireRetainedRead        bool // An explicit requery policy also applies to ID-only pages.
	AllowOptimizedSearch       bool // Top-k reduction may be allowed independently of fallback.
	IsAggregation              bool
	CollectReadUsage           bool
	SingleShardComplete        bool
	Fallback                   *FallbackPolicy
	Recall                     *RecallPolicy
}

func (s LogicalVectorScan) ExecutionPolicy() ExecutionPolicy {
	var p ExecutionPolicy
	if !s.IsAggregation {
		if s.Fallback != nil {
			p.Fallback = *s.Fallback
		}
		if !s.IsAdvanced && s.Recall != nil {
			p.Recall = *s.Recall
		}
	}
	return p
}

type LogicalScalarScan struct {
	nodeMeta
	Input                   LogicalID
	Schema                  *schemapb.CollectionSchema
	CollectionID            int64
	Purpose                 frame.QueryPurpose
	Public, RequireComplete bool
	CompletePurpose         string
	Predicates              []*planpb.Expr
	PartitionIDs            []int64
	Limit, Offset           int64
	ReduceType              reduce.IReduceType
	GroupByFieldIDs         []int64
	Aggregates              []*planpb.Aggregate
	OrderByFields           []*orderby.OrderByField
	CollectReadUsage        bool
	HasRetainedPlans        bool
	SingleShardComplete     bool
	CalcDistanceOutputName  string
	OutputFieldIDs          []int64
}

type LogicalCollapse struct {
	nodeMeta
	Input       LogicalID
	SubSearches []frame.HybridSubSearchInfo
}

type LogicalRerank struct {
	nodeMeta
	Input, ScanInput, FetchInput LogicalID
	Spec                         frame.RerankSpec
	InputFieldIDs                []int64
	IsHybrid, ElementLevel       bool
}

type LogicalSearchAgg struct {
	nodeMeta
	Input        LogicalID
	AggCtx       *searchagg.SearchAggregationContext
	Schema       *schemapb.CollectionSchema
	RoundDecimal int64
}

type LogicalGroupAgg struct {
	nodeMeta
	Input              LogicalID
	Spec               nodes.GroupSpec
	HasPercentile      bool
	Order              nodes.OrderSpec
	Limit, Offset      int64
	EmitRawGroupLayout bool
}

type LogicalSort struct {
	nodeMeta
	Input            LogicalID
	IsSearch         bool
	SearchOrder      frame.OrderBySpec
	RequiredFieldIDs []int64
	RequiredFields   []string
	QueryOrder       nodes.OrderSpec
	TopK             int64
}

type LogicalSlice struct {
	nodeMeta
	Input         LogicalID
	Limit, Offset int64
}

type LogicalPostProcess struct {
	nodeMeta
	Input LogicalID
	Plan  *chain.QueryPostProcessPlan
}

type FetchMode string

const (
	FetchRetainedBeforeRerank FetchMode = "retained_before_rerank"
	FetchRetainedAfterRerank  FetchMode = "retained_after_rerank"
	FetchHybridAssemble       FetchMode = "hybrid_assemble"
	FetchReducedExtract       FetchMode = "reduced_extract"
)

type LogicalFetchFields struct {
	nodeMeta
	Input, SourceScan LogicalID
	Mode              FetchMode
	Fields            []string
	FieldIDs          []int64
	Organize          frame.OrganizeFieldsSpec
	ReuseAfterRerank  bool
}

type LogicalHighlight struct {
	nodeMeta
	Input            LogicalID
	Spec             frame.HighlightSpec
	RequiredFieldIDs []int64
	RequiredFields   []string
}

type LogicalProject struct {
	nodeMeta
	Input                  LogicalID
	IsSearch               bool
	SearchProject          frame.SearchProjectSpec
	UserOutputFields       []string
	TranslatedOutputFields []string
	RequiredFieldIDs       []int64
	KeepCols, PruneCols    []ColRef
	HasWire                bool
	SearchWire             frame.SearchWireSpec
	RoundDecimal           int64
	IsSearchAgg            bool

	QueryRemap, ComplementFields bool
	Schema                       *schemapb.CollectionSchema
	OutputFieldIDs               []int64
	OutputMap                    *agg.AggregationFieldMap
	QueryWire                    frame.QueryWireSpec
	IsDelete                     bool
}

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

// Package frame contains the read contracts shared by graph compilers,
// scanners, and nodes. All published data, including referenced messages,
// slices and maps, is immutable for the lifetime of the query.
package frame

import (
	"context"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/featureusage"
	"github.com/milvus-io/milvus/internal/util/querymeter"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const (
	KindControl  dag.NodeKind = "control"
	KindScan     dag.NodeKind = "scan"
	KindRequery  dag.NodeKind = "requery"
	KindModel    dag.NodeKind = "model"
	KindAnalyzer dag.NodeKind = "analyzer"
	KindCompute  dag.NodeKind = "compute"
	KindShape    dag.NodeKind = "shape"
)

// ShardPlan retains the exact Phase 1 selection and frontiers. A percentile
// rescan clones PlannedRetrieve before changing the aggregate request.
type ShardPlan struct {
	WALReplica       *types.PChannelInfoAssigned
	PlannedRetrieve  *internalpb.RetrieveRequest
	Selections       []*viewpb.QueryPlanWorkNode
	ExecutionSummary *viewpb.ExecutionSummary
	ShardID          qviews.ShardID
	Version          *viewpb.QueryViewVersion
	Mvcc             *viewpb.QueryPlanMVCC
	WorkNodes        []qviews.WorkNode
}

// ReadBinding is pinned across related reads, fallback and evaluation.
// ReadSchema.Version is exact, including zero. A non-nil RetainedPlans
// (even empty) forbids new planning. Otherwise use either an explicit pair
// of frontiers, a scalar barrier, or ordinary consistency sampling.
type ReadBinding struct {
	DBName                  string
	ResolvedCollectionName  string
	VChannels               []string
	CollectionID            int64
	ReadSchema              *schemapb.CollectionSchema
	PartitionIDs            []int64
	BeginTs                 uint64 // Request stamp before consistency and schema timestamp normalization.
	ConsistencyLevel        commonpb.ConsistencyLevel
	GuaranteeTimestamp      uint64
	BarrierMVCC             uint64
	MVCC                    *viewpb.QueryPlanMVCC
	RetainedPlans           []ShardPlan
	IsIterator              bool
	SessionTs               uint64
	CollectionTTLTimestamps uint64
	EntityTTLPhysicalTime   uint64
}

// ExecutionMeta belongs to one selected attempt. It never accumulates
// request-level usage over retries.
type ExecutionMeta struct {
	Binding                *ReadBinding
	Plans                  []ShardPlan
	ChannelSnapshots       map[string]uint64
	FeatureBits            uint64
	ScanCost               segcore.StorageCost
	RelatedDataSize        int64
	IsTopkReduce           bool
	IsRecallEvaluation     bool
	ResultSizeInsufficient bool
}

func NewExecutionMeta(binding *ReadBinding, plans []ShardPlan) ExecutionMeta {
	m := ExecutionMeta{Binding: binding}
	m.AttachPlans(plans)
	return m
}

// AttachPlans fills in frontiers for empty shards after all producers stop.
// A timestamp reported by a Search chunk takes precedence over the plan.
func (m *ExecutionMeta) AttachPlans(plans []ShardPlan) {
	m.Plans = plans
	if plans != nil && m.ChannelSnapshots == nil {
		m.ChannelSnapshots = make(map[string]uint64, len(plans))
	}
	for _, p := range plans {
		m.FeatureBits |= ExecutionSummaryFeatureBits(p.ExecutionSummary)
		if _, ok := m.ChannelSnapshots[p.ShardID.VChannel]; !ok {
			m.ChannelSnapshots[p.ShardID.VChannel] = max(p.Mvcc.GetGrowingTimetick(), p.Mvcc.GetTransformingTimetick())
		}
	}
}

type QueryPurpose uint8

const (
	QueryOrdinary QueryPurpose = iota
	QueryRetained
	QueryPercentile
	QueryDML
)

type QueryMode uint8

const (
	QueryPlain QueryMode = iota
	QueryOrderBy
	QueryGroupRaw
	QueryGroupFinal
	QueryPercentileFinal
)

type QueryMeta struct {
	ExecutionMeta
	AllRetrieveCount int64
	Purpose          QueryPurpose
	Public           bool
	ReadUsage        *internalpb.QueryReadUsage // unrounded, nil when not collected
}

// QueryBatch keeps every raw shard, including empty shards. HasMoreResult,
// computed columns and per-shard usage stay on the original messages.
type QueryBatch struct {
	QueryMeta
	Results []*internalpb.RetrieveResults
}

func NewQueryBatch(results []*internalpb.RetrieveResults, binding *ReadBinding, plans []ShardPlan, purpose QueryPurpose) *QueryBatch {
	b := &QueryBatch{Results: results, QueryMeta: QueryMeta{ExecutionMeta: NewExecutionMeta(binding, plans), Purpose: purpose}}
	for _, r := range results {
		b.AllRetrieveCount += r.GetAllRetrieveCount()
		b.FeatureBits |= r.GetFeatureBits()
		b.ScanCost.ScannedRemoteBytes += r.GetScannedRemoteBytes()
		b.ScanCost.ScannedTotalBytes += r.GetScannedTotalBytes()
		b.RelatedDataSize += r.GetCostAggregation().GetTotalRelatedDataSize()
	}
	return b
}

// CollectReadUsage retains unrounded validity counts. An empty metered
// selection reports explicit zero usage, while an unmetered read keeps nil.
func (b *QueryBatch) CollectReadUsage() error {
	usage := &internalpb.QueryReadUsage{}
	for _, r := range b.Results {
		if err := querymeter.AddReadUsage(usage, r.GetCostAggregation().GetQueryReadUsage()); err != nil {
			return err
		}
	}
	b.ReadUsage = usage
	return nil
}

// QueryFrame keeps computed fields and element indices on the same
// RetrieveResults as the selected rows, never on parallel stale copies.
type QueryFrame struct {
	QueryMeta
	Result *internalpb.RetrieveResults
	Mode   QueryMode
}

type QueryResponse struct {
	Report ExecutionReport
	QueryMeta
	ShardIDs      []*schemapb.IDs // Original primary keys of a complete Delete read.
	Result        *milvuspb.QueryResults
	ReturnedBytes uint64
}

type AnalyzerClient interface {
	RunAnalyzer(context.Context, *streamingpb.StreamingNodeRunAnalyzerRequest) (*streamingpb.StreamingNodeRunAnalyzerResponse, error)
}

// StorageCostMerger folds value deltas without modifying an inner result.
func StorageCostMerger(total, delta any) (any, error) {
	sum, ok := total.(segcore.StorageCost)
	if !ok && total != nil {
		return nil, merr.WrapErrServiceInternalMsg("unexpected storage cost total %T", total)
	}
	d, ok := delta.(segcore.StorageCost)
	if !ok {
		return nil, merr.WrapErrServiceInternalMsg("unexpected storage cost delta %T", delta)
	}
	sum.ScannedRemoteBytes += d.ScannedRemoteBytes
	sum.ScannedTotalBytes += d.ScannedTotalBytes
	return sum, nil
}

// Metrics own their bit allocation. Only known statistics-pruning facts map to
// SegmentPrune usage; partition filtering and unknown summary bits do not.
func ExecutionSummaryFeatureBits(summary *viewpb.ExecutionSummary) uint64 {
	const pruningMask uint32 = 1<<viewpb.GlobalOptimizerExecutionSummary_PrunedByScalarFiltering | 1<<viewpb.GlobalOptimizerExecutionSummary_PrunedByVectorFiltering
	if summary.GetGlobalOptimizer().GetFlags()&pruningMask != 0 {
		bit, _ := featureusage.ExecBit(featureusage.FeatureSegmentPrune)
		return bit
	}
	return 0
}

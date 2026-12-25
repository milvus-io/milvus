package delegator

import (
	"context"
	"fmt"
	"math"
	"sort"
	"strconv"
	"sync"

	"go.opentelemetry.io/otel"
	"golang.org/x/exp/maps"
	"golang.org/x/time/rate"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/clustering"
	"github.com/milvus-io/milvus/internal/util/exprutil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/distance"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

var gPrunePrinted bool = false

type PruneInfo struct {
	filterRatio   float64
	centroidIndex *CentroidIndex
	// flexible enables adaptive per-query segment count (tie-count rule) instead of
	// the fixed sqrt(count)*filterRatio target. When false, behavior is unchanged.
	flexible  bool
	flexScale float64
	flexTau   float64
}

// flexibleTargetSegNum computes an adaptive number of segments to probe for a
// single query, based on how many segments are "near-tied" with the nearest one.
//
// sortedDist must be the per-segment centroid distances sorted nearest-first
// (ascending for L2, descending for IP/COSINE). tieCount is the number of
// leading segments whose distance is within tau of the nearest segment's
// distance (metric-aware). The result is round(scale*tieCount) clipped to
// [max(1, baseFixed/4), 3*baseFixed] so the average stays near the fixed budget
// (baseFixed = sqrt(count)*filterRatio) while hard queries probe more.
//
// The extra work is a single O(count) pass over distances already computed for
// routing (no sqrt, no extra sort), so the decision overhead is negligible.
func flexibleTargetSegNum(sortedDist []float32, metricType string, scale, tau float64, baseFixed int) int {
	if baseFixed < 1 {
		baseFixed = 1
	}
	if len(sortedDist) == 0 {
		return baseFixed
	}
	if tau < 1.0 {
		tau = 1.0
	}
	dNearest := float64(sortedDist[0])
	tie := 0
	for _, d := range sortedDist {
		near := false
		switch metricType {
		case distance.IP, distance.COSINE:
			// larger score = nearer; near-tied when within dNearest/tau
			near = float64(d) >= dNearest/tau
		default: // distance.L2 and any distance-like metric: smaller = nearer
			near = float64(d) <= tau*dNearest
		}
		if !near {
			// sortedDist is nearest-first, so once a segment is not near-tied,
			// none of the following ones are either.
			break
		}
		tie++
	}
	n := int(math.Round(scale * float64(tie)))
	lo := baseFixed / 4
	if lo < 1 {
		lo = 1
	}
	hi := baseFixed * 3
	if n < lo {
		n = lo
	}
	if n > hi {
		n = hi
	}
	return n
}

func PruneSegments(ctx context.Context,
	partitionStats map[UniqueID]*storage.PartitionStatsSnapshot,
	searchReq *internalpb.SearchRequest,
	queryReq *internalpb.RetrieveRequest,
	schema *schemapb.CollectionSchema,
	sealedSegments []SnapshotItem,
	info PruneInfo,
) (pruned bool) {
	_, span := otel.Tracer(typeutil.QueryNodeRole).Start(ctx, "segmentPrune")
	defer span.End()
	if partitionStats == nil {
		return
	}
	// 1. select collection, partitions and expr
	clusteringKeyField := clustering.GetClusteringKeyField(schema)
	if clusteringKeyField == nil {
		// no need to prune
		return
	}
	tr := timerecord.NewTimeRecorder("PruneSegments")
	var collectionID int64
	var expr []byte
	var partitionIDs []int64
	if searchReq != nil {
		collectionID = searchReq.CollectionID
		expr = searchReq.GetSerializedExprPlan()
		partitionIDs = searchReq.GetPartitionIDs()
	} else {
		collectionID = queryReq.CollectionID
		expr = queryReq.GetSerializedExprPlan()
		partitionIDs = queryReq.GetPartitionIDs()
	}

	filteredSegments := make(map[UniqueID]struct{}, 0)
	pruneType := "scalar"
	// currently we only prune based on one column
	if typeutil.IsVectorType(clusteringKeyField.GetDataType()) {
		// parse searched vectors
		var vectorsHolder commonpb.PlaceholderGroup
		err := proto.Unmarshal(searchReq.GetPlaceholderGroup(), &vectorsHolder)
		if err != nil || len(vectorsHolder.GetPlaceholders()) == 0 {
			return
		}
		// centroids are float32; convert float16/bfloat16/int8 query vectors to match
		queryVectors, err := clustering.DeserializeQueryVectors(vectorsHolder.GetPlaceholders()[0].GetValues(),
			vectorsHolder.GetPlaceholders()[0].GetType())
		if err != nil {
			return
		}
		// parse dim
		dimStr, err := funcutil.GetAttrByKeyFromRepeatedKV(common.DimKey, clusteringKeyField.GetTypeParams())
		if err != nil {
			return
		}
		dimValue, err := strconv.ParseInt(dimStr, 10, 64)
		if err != nil {
			return
		}
		if info.centroidIndex != nil {
			// Fast path: use HNSW index for O(log n) centroid lookup.
			FilterSegmentsByVectorHNSW(info.centroidIndex, partitionStats, queryVectors,
				searchReq.GetMetricType(), filteredSegments, info)
		} else {
			// Fallback: brute-force distance computation.
			for _, partStats := range partitionStats {
				mlog.Debug(ctx, "partStats segment IDS", mlog.Int64s("segmentIDs", maps.Keys(partStats.SegmentStats)))
				FilterSegmentsByVector(partStats, searchReq, queryVectors, dimValue, clusteringKeyField, filteredSegments, info)
			}
		}
		pruneType = "vector"
	} else {
		// 0. parse expr from plan
		plan := planpb.PlanNode{}
		err := proto.Unmarshal(expr, &plan)
		if err != nil {
			mlog.Error(ctx, "failed to unmarshall serialized expr from bytes, failed the operation")
			return
		}
		exprPb, err := exprutil.ParseExprFromPlan(&plan)
		if err != nil {
			mlog.Error(ctx, "failed to parse expr from plan, failed the operation")
			return
		}

		// 1. parse expr for prune
		expr, err := ParseExpr(exprPb, NewParseContext(clusteringKeyField.GetFieldID(), clusteringKeyField.GetDataType()))
		if err != nil {
			mlog.RatedWarn(ctx, rate.Limit(10), "failed to parse expr for segment prune, fallback to common search/query", mlog.Err(err))
			return
		}

		// 2. prune segments by scalar field
		targetSegmentStats := make([]storage.SegmentStats, 0, 32)
		targetSegmentIDs := make([]int64, 0, 32)
		if len(partitionIDs) > 0 {
			for _, partID := range partitionIDs {
				partStats, exist := partitionStats[partID]
				if exist && partStats != nil {
					for segID, segStat := range partStats.SegmentStats {
						targetSegmentIDs = append(targetSegmentIDs, segID)
						targetSegmentStats = append(targetSegmentStats, segStat)
					}
				}
			}
		} else {
			for _, partStats := range partitionStats {
				if partStats != nil {
					for segID, segStat := range partStats.SegmentStats {
						targetSegmentIDs = append(targetSegmentIDs, segID)
						targetSegmentStats = append(targetSegmentStats, segStat)
					}
				}
			}
		}

		PruneByScalarField(expr, targetSegmentStats, targetSegmentIDs, filteredSegments)
	}

	// 2. remove filtered segments from sealed segment list
	if len(filteredSegments) > 0 {
		realFilteredSegments := 0
		totalSegNum := 0
		minSegmentCount := math.MaxInt
		maxSegmentCount := 0
		for idx, item := range sealedSegments {
			newSegments := make([]SegmentEntry, 0)
			totalSegNum += len(item.Segments)
			for _, segment := range item.Segments {
				_, exist := filteredSegments[segment.SegmentID]
				if exist {
					realFilteredSegments++
				} else {
					newSegments = append(newSegments, segment)
				}
				mlog.Debug(context.TODO(), "Filter segment id", mlog.Int64("segmentID", segment.SegmentID), mlog.Int64("NodeID", item.NodeID), mlog.Bool("exist", exist))
			}
			item.Segments = newSegments
			sealedSegments[idx] = item
			segmentCount := len(item.Segments)
			if segmentCount > maxSegmentCount {
				maxSegmentCount = segmentCount
			}
			if segmentCount < minSegmentCount {
				minSegmentCount = segmentCount
			}
		}
		bias := 1.0
		if maxSegmentCount != 0 && minSegmentCount != math.MaxInt {
			bias = float64(maxSegmentCount) / float64(minSegmentCount)
		}
		metrics.QueryNodeSegmentPruneBias.
			WithLabelValues(paramtable.GetStringNodeID(),
				fmt.Sprint(collectionID),
				pruneType,
			).Set(bias)

		filterRatio := float32(realFilteredSegments) / float32(totalSegNum)
		metrics.QueryNodeSegmentPruneRatio.
			WithLabelValues(paramtable.GetStringNodeID(),
				fmt.Sprint(collectionID),
				pruneType,
			).Set(float64(filterRatio))
		pruned = realFilteredSegments > 0
		mlog.Debug(ctx, "Pruned segment for search/query",
			mlog.Int("filtered_segment_num[stats]", len(filteredSegments)),
			mlog.Int("filtered_segment_num[excluded]", realFilteredSegments),
			mlog.Int("total_segment_num", totalSegNum),
			mlog.Float32("filtered_ratio", filterRatio),
		)
	}

	metrics.QueryNodeSegmentPruneLatency.WithLabelValues(
		paramtable.GetStringNodeID(),
		fmt.Sprint(collectionID),
		pruneType).
		Observe(float64(tr.ElapseSpan().Milliseconds()))
	mlog.Debug(ctx, "Pruned segment for search/query",
		mlog.Duration("duration", tr.ElapseSpan()))
	return pruned
}

type segmentDisStruct struct {
	segmentID UniqueID
	distance  float32
	rows      int // for keep track of sufficiency of topK
}

func DistanceToCentroid(vectorFloat []float32,
	fieldStat storage.FieldStats,
	keyField *schemapb.FieldSchema,
	numRows int, metricType string,
	neededSegments map[UniqueID]struct{},
	segId UniqueID,
	segmentsToSearch map[string]segmentDisStruct,
	lock1 *sync.Mutex,
	lock2 *sync.Mutex,
	wg *sync.WaitGroup,
) {
	defer wg.Done()
	if fieldStat.Centroids == nil || len(fieldStat.Centroids) == 0 {
		lock1.Lock()
		neededSegments[segId] = struct{}{}
		lock1.Unlock()
		return
	}
	// Determine metric comparator once
	var computeDistance func(a, b []float32) float32
	if !typeutil.IsClusteringKeyVectorType(keyField.GetDataType()) {
		lock1.Lock()
		neededSegments[segId] = struct{}{}
		lock1.Unlock()
		return
	}
	switch metricType {
	case distance.L2:
		computeDistance = distance.L2Impl
	case distance.IP, distance.COSINE:
		if metricType == distance.IP {
			computeDistance = distance.IPImpl
		} else {
			computeDistance = distance.CosineImpl
		}
	default:
		mlog.Error(context.TODO(), "unsupported metric type", mlog.String("metricType", metricType))
		lock1.Lock()
		neededSegments[segId] = struct{}{}
		lock1.Unlock()
		return
	}

	var dis float32
	for i := 0; i < len(fieldStat.Centroids); i++ {
		dis = computeDistance(vectorFloat, fieldStat.Centroids[i].GetValue().([]float32))
		mlog.Debug(context.TODO(), "Segment distance", mlog.Int64("segId", segId), mlog.Int("i", i), mlog.Float32("distance", dis))
		lock2.Lock()
		key := fmt.Sprintf("%d%d", segId, i)
		segmentsToSearch[key] = segmentDisStruct{
			segmentID: segId,
			distance:  dis,
			rows:      numRows,
		}
		lock2.Unlock()
	}
}

func FilterSegmentsByVector(partitionStats *storage.PartitionStatsSnapshot,
	searchReq *internalpb.SearchRequest,
	queryVectors [][]float32,
	dim int64,
	keyField *schemapb.FieldSchema,
	filteredSegments map[UniqueID]struct{},
	info PruneInfo,
) {
	filterRatio := info.filterRatio
	// 1. calculate vectors' distances
	neededSegments := make(map[UniqueID]struct{})
	for _, floatVector := range queryVectors {
		segmentsToSearchMap := make(map[string]segmentDisStruct)
		var wg sync.WaitGroup
		lock1 := &sync.Mutex{}
		lock2 := &sync.Mutex{}
		for segId, segStats := range partitionStats.SegmentStats {
			// here, we do not skip needed segments required by former query vector
			// meaning that repeated calculation will be carried and the larger the nq is
			// the more segments have to be included and prune effect will decline
			// 1. calculate distances from centroids
			for _, fieldStat := range segStats.FieldStats {
				if fieldStat.FieldID == keyField.GetFieldID() {
					wg.Add(1)
					go DistanceToCentroid(floatVector, fieldStat, keyField, segStats.NumRows, searchReq.GetMetricType(),
						neededSegments, segId, segmentsToSearchMap, lock1, lock2, &wg)
				}
			}
		}
		wg.Wait()
		segmentsToSearch := maps.Values(segmentsToSearchMap)

		// 1. sort segments by geometry score
		switch searchReq.GetMetricType() {
		case distance.L2:
			sort.SliceStable(segmentsToSearch, func(i, j int) bool {
				return segmentsToSearch[i].distance < segmentsToSearch[j].distance
			})
		case distance.IP, distance.COSINE:
			sort.SliceStable(segmentsToSearch, func(i, j int) bool {
				return segmentsToSearch[i].distance > segmentsToSearch[j].distance
			})
		}

		// 2. segmentsToSearch has one entry per (segment, centroid). An origin segment and the tail that
		// extends it carry the same centroids, so their entries have identical distances. Group the
		// entries by distance: segmentsByCentroid[i] lists every segment carrying the i-th nearest centroid.
		//
		// targetCentroids is how many of the nearest centroids to select, computed from the number of
		// distinct centroids. Selecting a centroid selects all its segments (the origin and its tail).
		// A centroid whose segments are all selected already (a segment's second centroid) is skipped
		// and does not count.
		segmentsByCentroid := groupByDistance(segmentsToSearch)
		centroidCount := len(segmentsByCentroid)
		targetCentroids := int(math.Sqrt(float64(centroidCount)) * filterRatio)
		if targetCentroids <= 0 {
			targetCentroids = 1
		}
		if targetCentroids > centroidCount {
			targetCentroids = centroidCount
		}
		// 2b. flexible pruning: adapt targetCentroids per query from the near-tied
		// centroid count. segmentsByCentroid is already sorted nearest-first above.
		if info.flexible && centroidCount > 0 {
			dists := make([]float32, centroidCount)
			for i := range segmentsByCentroid {
				dists[i] = segmentsByCentroid[i][0].distance
			}
			targetCentroids = flexibleTargetSegNum(dists, searchReq.GetMetricType(), info.flexScale, info.flexTau, targetCentroids)
			if targetCentroids > centroidCount {
				targetCentroids = centroidCount
			}
		}
		if !gPrunePrinted {
			mlog.Warn(context.TODO(), "Pruning segments", mlog.Int("targetSegNum", targetCentroids), mlog.Int("segmentCount", centroidCount))
			gPrunePrinted = true
		}
		// added counts the centroids counted toward targetCentroids. Each query vector selects its own nearest
		// targetCentroids centroids: a centroid whose segments were selected for a prior query vector
		// (soFarNeededSegments) counts too, since this vector needs them as well. selected holds the segments
		// already counted for this vector, so a segment's second centroid does not count.
		added := 0
		soFarNeededSegments := maps.Clone(neededSegments)
		selected := make(map[UniqueID]struct{})
		for _, centroidSegments := range segmentsByCentroid {
			counts := false
			for _, seg := range centroidSegments {
				if _, ok := selected[seg.segmentID]; ok {
					continue
				}
				selected[seg.segmentID] = struct{}{}
				counts = true
				if _, ok := soFarNeededSegments[seg.segmentID]; !ok {
					neededSegments[seg.segmentID] = struct{}{}
				}
			}
			if counts {
				added++
				if added >= targetCentroids {
					break
				}
			}
		}

		mlog.Debug(context.TODO(), "Needed Segments", mlog.Int("count", len(neededSegments)), mlog.Any("segments", maps.Keys(neededSegments)))
	}

	// 3. set not needed segments as removed
	for segId := range partitionStats.SegmentStats {
		if _, ok := neededSegments[segId]; !ok {
			filteredSegments[segId] = struct{}{}
		}
	}
}

// groupByDistance splits the (segment, centroid) entries, sorted nearest-first, into runs of identical
// distance. Identical centroids (an origin's and its tail's copy) always give identical distances, so
// each run is one distinct centroid with all the segments carrying it, or an exact tie between
// centroids that are selected together.
func groupByDistance(sorted []segmentDisStruct) [][]segmentDisStruct {
	groups := make([][]segmentDisStruct, 0, len(sorted))
	for i := 0; i < len(sorted); {
		j := i + 1
		for j < len(sorted) && sorted[j].distance == sorted[i].distance {
			j++
		}
		groups = append(groups, sorted[i:j])
		i = j
	}
	return groups
}

func FilterSegmentsOnScalarField(partitionStats *storage.PartitionStatsSnapshot,
	targetRanges []*exprutil.PlanRange,
	keyField *schemapb.FieldSchema,
	filteredSegments map[UniqueID]struct{},
) {
	// 1. try to filter segments
	overlap := func(min storage.ScalarFieldValue, max storage.ScalarFieldValue) bool {
		for _, tRange := range targetRanges {
			switch keyField.DataType {
			case schemapb.DataType_Int8:
				targetRange := tRange.ToIntRange()
				statRange := exprutil.NewIntRange(int64(min.GetValue().(int8)), int64(max.GetValue().(int8)), true, true)
				return exprutil.IntRangeOverlap(targetRange, statRange)
			case schemapb.DataType_Int16:
				targetRange := tRange.ToIntRange()
				statRange := exprutil.NewIntRange(int64(min.GetValue().(int16)), int64(max.GetValue().(int16)), true, true)
				return exprutil.IntRangeOverlap(targetRange, statRange)
			case schemapb.DataType_Int32:
				targetRange := tRange.ToIntRange()
				statRange := exprutil.NewIntRange(int64(min.GetValue().(int32)), int64(max.GetValue().(int32)), true, true)
				return exprutil.IntRangeOverlap(targetRange, statRange)
			case schemapb.DataType_Int64:
				targetRange := tRange.ToIntRange()
				statRange := exprutil.NewIntRange(min.GetValue().(int64), max.GetValue().(int64), true, true)
				return exprutil.IntRangeOverlap(targetRange, statRange)
			// todo: add float/double/timestmaptz pruner
			case schemapb.DataType_String, schemapb.DataType_VarChar:
				targetRange := tRange.ToStrRange()
				statRange := exprutil.NewStrRange(min.GetValue().(string), max.GetValue().(string), true, true)
				return exprutil.StrRangeOverlap(targetRange, statRange)
			}
		}
		return false
	}
	for segID, segStats := range partitionStats.SegmentStats {
		for _, fieldStat := range segStats.FieldStats {
			if keyField.FieldID == fieldStat.FieldID && !overlap(fieldStat.Min, fieldStat.Max) {
				filteredSegments[segID] = struct{}{}
			}
		}
	}
}

// PruneSealedSegmentsByPKFilter prunes sealedSegments in-place by evaluating the
// PK predicate from serializedExprPlan against each segment's bloom-filter candidate.
// Segments whose candidate data proves they cannot contain a matching PK are removed.
// Workers that end up with no segments are skipped entirely by organizeSubTask.
func PruneSealedSegmentsByPKFilter(
	ctx context.Context,
	serializedExprPlan []byte,
	pkFilter int32,
	sealedSegments []SnapshotItem,
	collectionID int64,
	queryType string,
) {
	if pkFilter == common.PkFilterNoPkFilter {
		return
	}

	plan := &planpb.PlanNode{}
	if err := proto.Unmarshal(serializedExprPlan, plan); err != nil {
		mlog.Warn(ctx, "PruneSealedSegmentsByPKFilter: failed to unmarshal plan, skipping",
			mlog.Err(err))
		return
	}

	expr := BuildPKFilterExpr(plan, pkFilter)
	if expr == nil {
		return
	}

	totalCount := 0
	skippedCount := 0

	for idx, item := range sealedSegments {
		totalCount += len(item.Segments)

		// Collect candidates with valid BF data as PKFilterTargets.
		targets := make([]PKFilterTarget, 0, len(item.Segments))
		for _, entry := range item.Segments {
			if entry.Candidate != nil {
				targets = append(targets, entry.Candidate)
			}
		}

		ids, all := CheckPKFilter(expr, targets)
		if all {
			continue
		}

		newSegs := make([]SegmentEntry, 0, len(item.Segments))
		for _, entry := range item.Segments {
			if entry.Candidate == nil || ids.Contain(entry.SegmentID) {
				newSegs = append(newSegs, entry)
			} else {
				skippedCount++
			}
		}
		item.Segments = newSegs
		sealedSegments[idx] = item
	}

	observePKFilterMetrics(collectionID, queryType, totalCount, skippedCount)
}

func observePKFilterMetrics(collectionID int64, queryType string, totalCount, skippedCount int) {
	nodeID := paramtable.GetStringNodeID()
	collectionIDLabel := fmt.Sprint(collectionID)

	metrics.QueryNodeSegmentFilterTotalSegmentNum.
		WithLabelValues(nodeID, collectionIDLabel, queryType).
		Observe(float64(totalCount))
	metrics.QueryNodeSegmentFilterSkippedSegmentNum.
		WithLabelValues(nodeID, collectionIDLabel, queryType).
		Observe(float64(skippedCount))
	metrics.QueryNodeSegmentFilterHitSegmentNum.
		WithLabelValues(nodeID, collectionIDLabel, queryType).
		Observe(float64(totalCount - skippedCount))
}

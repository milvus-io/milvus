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

package querynodev2

import (
	"context"
	"fmt"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/distributed/streaming"
	"github.com/milvus-io/milvus/internal/json"
	"github.com/milvus-io/milvus/internal/querynodev2/segmentload"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/hardware"
	"github.com/milvus-io/milvus/pkg/v3/util/metricsinfo"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// getQuotaMetrics returns QueryNodeQuotaMetrics.
func getQuotaMetrics(node *QueryNode) (*metricsinfo.QueryNodeQuotaMetrics, error) {
	nodeID := fmt.Sprint(node.GetNodeID())
	collectionIDs := node.manager.Collection.List()
	aggregateCollectionMetrics := metrics.IsCollectionLevelMetricsAggregateMode()

	growingStatsByCollection := make(map[int64]segmentMetricStats, len(collectionIDs))
	node.manager.Segment.RangeBy(func(seg segments.Segment) bool {
		collectionID := seg.Collection()
		stats := growingStatsByCollection[collectionID]
		stats.size += seg.MemSize()
		stats.rows += seg.RowNum()
		growingStatsByCollection[collectionID] = stats
		return true
	}, segments.WithType(segments.SegmentTypeGrowing))

	var totalGrowingSize int64
	growingRowsByDB := make(map[string]int64)
	for _, collection := range collectionIDs {
		coll := node.manager.Collection.Get(collection)
		if coll == nil {
			continue
		}
		stats := growingStatsByCollection[collection]
		totalGrowingSize += stats.size
		if aggregateCollectionMetrics {
			growingRowsByDB[coll.GetDBName()] += stats.rows
		} else {
			metrics.QueryNodeEntitiesSize.WithLabelValues(nodeID, fmt.Sprint(collection),
				segments.SegmentTypeGrowing.String()).Set(float64(stats.size))

			metrics.QueryNodeNumEntities.WithLabelValues(
				coll.GetDBName(),
				coll.Schema().GetName(),
				nodeID,
				fmt.Sprint(collection),
				segments.SegmentTypeGrowing.String(),
			).Set(float64(stats.rows))
		}
	}

	sealedStatsByCollection := make(map[int64]segmentMetricStats, len(collectionIDs))
	node.manager.Segment.RangeBy(func(seg segments.Segment) bool {
		collectionID := seg.Collection()
		stats := sealedStatsByCollection[collectionID]
		stats.size += seg.MemSize()
		stats.rows += seg.RowNum()
		sealedStatsByCollection[collectionID] = stats
		return true
	}, segments.WithType(segments.SegmentTypeSealed))
	var totalSealedSize int64
	sealedRowsByDB := make(map[string]int64)
	for _, collection := range collectionIDs {
		coll := node.manager.Collection.Get(collection)
		if coll == nil {
			continue
		}
		stats := sealedStatsByCollection[collection]
		totalSealedSize += stats.size
		if aggregateCollectionMetrics {
			sealedRowsByDB[coll.GetDBName()] += stats.rows
		} else {
			metrics.QueryNodeEntitiesSize.WithLabelValues(nodeID, fmt.Sprint(collection),
				segments.SegmentTypeSealed.String()).Set(float64(stats.size))

			metrics.QueryNodeNumEntities.WithLabelValues(
				coll.GetDBName(),
				coll.Schema().GetName(),
				nodeID,
				fmt.Sprint(collection),
				segments.SegmentTypeSealed.String(),
			).Set(float64(stats.rows))
		}
	}
	if aggregateCollectionMetrics {
		publishAggregateEntityMetrics(node, nodeID, totalGrowingSize, growingRowsByDB, totalSealedSize, sealedRowsByDB)
	}

	// QueryViews keep their collections outside the segment manager. Report
	// them too, so that QuotaCenter's node-level protections reach them.
	effectCollectionIDs := collectionIDs
	if queryViewSegments := node.queryViewSegments.Load(); queryViewSegments != nil {
		effectCollectionIDs = append(effectCollectionIDs, queryViewSegments.CollectionIDs()...)
	}
	return &metricsinfo.QueryNodeQuotaMetrics{
		Hms:                 metricsinfo.HardwareMetrics{},
		GrowingSegmentsSize: totalGrowingSize,
		LoadedBinlogSize:    node.manager.Segment.GetLoadedBinlogSize(),
		Effect: metricsinfo.NodeEffect{
			NodeID:        node.GetNodeID(),
			CollectionIDs: effectCollectionIDs,
		},
		StreamingQuota: getStreamingQuotaMetrics(),
	}, nil
}

type segmentMetricStats struct {
	size int64
	rows int64
}

// publishAggregateEntityMetrics replaces this node's aggregate entity gauges
// with the growing and sealed values of one refresh. Callers finish both
// segment scans first, so scrapes keep the previous values until this short
// cleanup-and-set phase; collectionMetricsMu keeps concurrent refreshes from
// interleaving their cleanups and writes.
func publishAggregateEntityMetrics(
	node *QueryNode,
	nodeID string,
	growingSize int64,
	growingRowsByDB map[string]int64,
	sealedSize int64,
	sealedRowsByDB map[string]int64,
) {
	node.collectionMetricsMu.Lock()
	defer node.collectionMetricsMu.Unlock()

	metrics.CleanupQueryNodeAggregateEntityMetrics(node.GetNodeID())
	publish := func(segmentType segments.SegmentType, size int64, rowsByDB map[string]int64) {
		state := segmentType.String()
		metrics.QueryNodeEntitiesSize.WithLabelValues(nodeID, metrics.AllLabel, state).Set(float64(size))
		for dbName, rows := range rowsByDB {
			metrics.QueryNodeNumEntities.WithLabelValues(
				dbName, metrics.AllLabel, nodeID, metrics.AllLabel, state).Set(float64(rows))
		}
	}
	publish(segments.SegmentTypeGrowing, growingSize, growingRowsByDB)
	publish(segments.SegmentTypeSealed, sealedSize, sealedRowsByDB)
}

// getStreamingQuotaMetrics returns the streaming quota metrics of the QueryNode.
func getStreamingQuotaMetrics() *metricsinfo.StreamingQuotaMetrics {
	if streamingMetrics, err := streaming.WAL().Local().GetMetricsIfLocal(context.Background()); err == nil {
		walMetrics := make([]metricsinfo.WALMetrics, 0, len(streamingMetrics.WALMetrics))
		for channel, metric := range streamingMetrics.WALMetrics {
			if rwMetric, ok := metric.(types.RWWALMetrics); ok {
				walMetrics = append(walMetrics, metricsinfo.WALMetrics{
					Channel:          channel,
					RecoveryTimeTick: rwMetric.RecoveryTimeTick,
				})
			}
		}
		return &metricsinfo.StreamingQuotaMetrics{
			WALs: walMetrics,
		}
	}
	return nil
}

func getCollectionMetrics(node *QueryNode) (*metricsinfo.QueryNodeCollectionMetrics, error) {
	ret := &metricsinfo.QueryNodeCollectionMetrics{
		CollectionRows: make(map[int64]int64),
	}
	node.manager.Segment.RangeBy(func(segment segments.Segment) bool {
		collectionID := segment.Collection()
		ret.CollectionRows[collectionID] += segment.RowNum()
		return true
	})
	return ret, nil
}

// getSegmentJSON returns the JSON string of segments
func getSegmentJSON(node *QueryNode, collectionID int64) string {
	allSegments := node.manager.Segment.GetBy()
	var ms []*metricsinfo.Segment
	for _, s := range allSegments {
		if collectionID > 0 && s.Collection() != collectionID {
			continue
		}

		indexes := make([]*metricsinfo.IndexedField, 0, len(s.Indexes()))
		for _, index := range s.Indexes() {
			indexes = append(indexes, &metricsinfo.IndexedField{
				IndexFieldID: index.IndexInfo.FieldID,
				IndexID:      index.IndexInfo.IndexID,
				IndexSize:    index.IndexInfo.IndexSize,
				BuildID:      index.IndexInfo.BuildID,
				IsLoaded:     index.IsLoaded,
				HasRawData:   s.HasRawData(index.IndexInfo.FieldID),
			})
		}

		ms = append(ms, &metricsinfo.Segment{
			SegmentID:            s.ID(),
			CollectionID:         s.Collection(),
			PartitionID:          s.Partition(),
			MemSize:              s.MemSize(),
			IndexedFields:        indexes,
			State:                s.Type().String(),
			ResourceGroup:        s.ResourceGroup(),
			LoadedInsertRowCount: s.InsertCount(),
			NodeID:               node.GetNodeID(),
		})
	}

	if resources := node.queryViewSegments.Load(); resources != nil {
		ms = append(ms, resources.SegmentMetrics(collectionID, node.GetNodeID())...)
	}
	ret, err := json.Marshal(ms)
	if err != nil {
		mlog.Warn(context.TODO(), "failed to marshal segments", mlog.Err(err))
		return ""
	}
	return string(ret)
}

func getLocalStorageMetrics(loader *segmentload.Loader) *metricsinfo.QueryNodeLocalStorageMetrics {
	if loader == nil {
		return nil
	}
	diskUsed, err := loader.GetLocalDiskUsage()
	if err != nil || diskUsed < 0 {
		return nil
	}
	capacity := paramtable.Get().QueryNodeCfg.DiskCapacityLimit.GetAsInt64()
	if capacity <= 0 {
		return nil
	}
	return &metricsinfo.QueryNodeLocalStorageMetrics{
		CapacityBytes: capacity,
		UsedBytes:     diskUsed,
	}
}

// getSystemInfoMetrics returns metrics info of QueryNode
func getSystemInfoMetrics(ctx context.Context, req *milvuspb.GetMetricsRequest, node *QueryNode) (string, error) {
	usedMem := hardware.GetUsedMemoryCount()
	totalMem := hardware.GetMemoryCount()

	usedDiskGB, totalDiskGB, err := hardware.GetDiskUsage(paramtable.Get().LocalStorageCfg.Path.GetValue())
	if err != nil {
		mlog.Warn(ctx, "get disk usage failed", mlog.Err(err))
	}

	ioWait, err := hardware.GetIOWait()
	if err != nil {
		mlog.Warn(ctx, "get iowait failed", mlog.Err(err))
	}

	// Get jemalloc memory statistics
	jemallocStats := segcore.GetJemallocStats()

	hardwareInfos := metricsinfo.HardwareMetrics{
		IP:               node.session.Address,
		CPUCoreCount:     hardware.GetCPUNum(),
		CPUCoreUsage:     hardware.GetCPUUsage(),
		Memory:           totalMem,
		MemoryUsage:      usedMem,
		Disk:             totalDiskGB,
		DiskUsage:        usedDiskGB,
		IOWaitPercentage: ioWait,
		// Jemalloc memory statistics (comprehensive metrics)
		JemallocAllocated:     jemallocStats.Allocated,
		JemallocActive:        jemallocStats.Active,
		JemallocMetadata:      jemallocStats.Metadata,
		JemallocResident:      jemallocStats.Resident,
		JemallocMapped:        jemallocStats.Mapped,
		JemallocRetained:      jemallocStats.Retained,
		JemallocFragmentation: jemallocStats.Fragmentation,
		JemallocOverhead:      jemallocStats.Overhead,
		JemallocSuccess:       jemallocStats.Success,
	}
	localStorage := getLocalStorageMetrics(node.loader)

	quotaMetrics, err := getQuotaMetrics(node)
	if err != nil {
		return "", err
	}

	quotaMetrics.Hms = hardwareInfos

	collectionMetrics, err := getCollectionMetrics(node)
	if err != nil {
		return "", err
	}

	nodeInfos := metricsinfo.QueryNodeInfos{
		BaseComponentInfos: metricsinfo.BaseComponentInfos{
			Name:          metricsinfo.ConstructComponentName(typeutil.QueryNodeRole, node.GetNodeID()),
			HardwareInfos: hardwareInfos,
			SystemInfo:    metricsinfo.DeployMetrics{},
			CreatedTime:   paramtable.GetCreateTime().String(),
			UpdatedTime:   paramtable.GetUpdateTime().String(),
			Type:          typeutil.QueryNodeRole,
			ID:            node.session.ServerID,
		},
		SystemConfigurations: metricsinfo.QueryNodeConfiguration{
			SimdType: paramtable.Get().CommonCfg.SimdType.GetValue(),
		},
		QuotaMetrics:      quotaMetrics,
		CollectionMetrics: collectionMetrics,
		LocalStorage:      localStorage,
	}
	metricsinfo.FillDeployMetricsWithEnv(&nodeInfos.SystemInfo)

	return metricsinfo.MarshalComponentInfos(nodeInfos)
}

// collectPoolStats returns current stats for all goroutine pools.
// Called by PoolMetricsCollector at Prometheus scrape time (pull model).
func collectPoolStats() []metrics.PoolStats {
	type poolRef struct {
		name string
		pool interface {
			Cap() int
			Running() int
			Waiting() int
		}
	}

	refs := []poolRef{
		{"SQPool", segments.GetSQPool()},
		{"ChainPool", segments.GetChainPool()},
		{"DynamicPool", segments.GetDynamicPool()},
		{"LoadPool", segmentload.GetLoadPool()},
		{"MutatePool", segments.GetMutatePool()},
	}

	stats := make([]metrics.PoolStats, 0, len(refs))
	for _, r := range refs {
		stats = append(stats, metrics.PoolStats{
			Name:    r.name,
			Cap:     r.pool.Cap(),
			Running: r.pool.Running(),
			Waiting: r.pool.Waiting(),
		})
	}
	return stats
}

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

package datacoord

import (
	"context"
	"sync"
	"time"

	"github.com/tidwall/gjson"
	"golang.org/x/sync/errgroup"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/json"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/hardware"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metricsinfo"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
	"github.com/milvus-io/milvus/pkg/v3/util/uniquegenerator"
)

// indexInfoRefreshInterval bounds how often indexed rows are recounted. That
// reads the index state of every flushed segment, and build progress does not
// need the resolution of the quota round that reports it.
const indexInfoRefreshInterval = 2 * time.Minute

// indexInfoCache holds the indexed rows of every collection as last counted.
type indexInfoCache struct {
	mu          sync.Mutex
	refreshedAt time.Time
	collections map[int64][]*metricsinfo.DataCoordIndexInfo
}

// getQuotaMetrics returns DataCoordQuotaMetrics.
func (s *Server) getQuotaMetrics() *metricsinfo.DataCoordQuotaMetrics {
	info := s.meta.GetQuotaInfo()
	return info
}

// getCollectionMetrics returns the total rows of every collection and the
// indexed rows of each of its indexes.
func (s *Server) getCollectionMetrics(ctx context.Context) *metricsinfo.DataCoordCollectionMetrics {
	totalNumRows := s.meta.GetAllCollectionNumRows()
	indexInfo := s.getIndexInfo()
	ret := &metricsinfo.DataCoordCollectionMetrics{
		Collections: make(map[int64]*metricsinfo.DataCoordCollectionInfo, len(totalNumRows)),
	}
	for collectionID, total := range totalNumRows {
		ret.Collections[collectionID] = &metricsinfo.DataCoordCollectionInfo{
			NumEntitiesTotal: total,
			IndexInfo:        indexInfo[collectionID],
		}
	}
	return ret
}

// getIndexInfo returns the indexed rows of every collection, counted at most
// indexInfoRefreshInterval ago. Callers must not modify the result.
func (s *Server) getIndexInfo() map[int64][]*metricsinfo.DataCoordIndexInfo {
	s.indexInfo.mu.Lock()
	defer s.indexInfo.mu.Unlock()
	if s.indexInfo.collections == nil || time.Since(s.indexInfo.refreshedAt) >= indexInfoRefreshInterval {
		s.indexInfo.collections = s.countIndexInfo()
		s.indexInfo.refreshedAt = time.Now()
	}
	return s.indexInfo.collections
}

// countIndexInfo counts the indexed rows of all collections in one pass over the
// segments. Like the total rows it counts healthy segments only: the index
// records of a compacted segment stay until garbage collection and would be
// counted a second time.
func (s *Server) countIndexInfo() map[int64][]*metricsinfo.DataCoordIndexInfo {
	type flushedSegments struct {
		ids  []int64
		rows []int64
	}
	collections := make(map[int64]*flushedSegments)
	s.meta.Segments.RangeReused(func(segment *meta.SegmentInfo) bool {
		if !meta.IsSegmentHealthy(segment) {
			return true
		}
		flushed, ok := collections[segment.GetCollectionID()]
		if !ok {
			flushed = &flushedSegments{}
			collections[segment.GetCollectionID()] = flushed
		}
		if meta.IsFlush(segment) && segment.GetLevel() != datapb.SegmentLevel_L0 {
			flushed.ids = append(flushed.ids, segment.GetID())
			flushed.rows = append(flushed.rows, segment.GetNumOfRows())
		}
		return true
	})

	ret := make(map[int64][]*metricsinfo.DataCoordIndexInfo, len(collections))
	for collectionID, flushed := range collections {
		indexes := s.indexMeta.GetIndexesForCollection(collectionID, "")
		collection := s.meta.GetCollection(collectionID)
		if len(indexes) == 0 || collection == nil {
			continue
		}
		var flushedRows int64
		indexedRows := make(map[int64]int64, len(indexes))
		states := s.indexMeta.GetSegmentsIndexStates(collectionID, flushed.ids)
		for i, segmentID := range flushed.ids {
			flushedRows += flushed.rows[i]
			for indexID, state := range states[segmentID] {
				if state.GetState() == commonpb.IndexState_Finished {
					indexedRows[indexID] += flushed.rows[i]
				}
			}
		}
		isJSONFlat := s.indexMeta.JSONFlatIndexFilter(collectionID)
		for _, index := range indexes {
			field := typeutil.GetFieldByID(collection.Schema, index.FieldID)
			if field == nil {
				continue
			}
			rows := indexedRows[index.IndexID]
			if isJSONFlat(index) {
				// It has no builds and covers every flushed row, see completeIndexInfo.
				rows = flushedRows
			}
			ret[collectionID] = append(ret[collectionID], &metricsinfo.DataCoordIndexInfo{
				NumEntitiesIndexed: rows,
				IndexName:          index.IndexName,
				FieldID:            index.FieldID,
				IsVectorIndex:      typeutil.IsVectorType(field.GetDataType()),
			})
		}
	}
	return ret
}

func (s *Server) getChannelsJSON(ctx context.Context, req *milvuspb.GetMetricsRequest) (string, error) {
	channels, err := getMetrics[*metricsinfo.Channel](ctx, s, req)
	// fill checkpoint timestamp
	channel2Checkpoints := s.meta.GetChannelCheckpoints()
	for _, channel := range channels {
		if cp, ok := channel2Checkpoints[channel.Name]; ok {
			channel.CheckpointTS = tsoutil.PhysicalTimeFormat(cp.GetTimestamp())
		} else {
			mlog.Warn(ctx, "channel not found in meta cache", mlog.String("channel", channel.Name))
		}
	}
	return metricsinfo.MarshalGetMetricsValues(channels, err)
}

func (s *Server) getSegmentsJSON(ctx context.Context, req *milvuspb.GetMetricsRequest, jsonReq gjson.Result) (string, error) {
	v := jsonReq.Get(metricsinfo.MetricRequestParamINKey)
	if !v.Exists() {
		// default to get all segments from datanode
		return s.getDataNodeSegmentsJSON(ctx, req)
	}

	in := v.String()
	if in == metricsinfo.MetricsRequestParamsInDN {
		return s.getDataNodeSegmentsJSON(ctx, req)
	}

	if in == metricsinfo.MetricsRequestParamsInDC {
		collectionID := metricsinfo.GetCollectionIDFromRequest(jsonReq)
		segments := s.meta.GetSegmentsMetrics(collectionID)
		for _, seg := range segments {
			isIndexed, indexedFields := s.indexMeta.GetSegmentIndexedFields(seg.CollectionID, seg.SegmentID)
			seg.IndexedFields = indexedFields
			seg.IsIndexed = isIndexed
		}

		bs, err := json.Marshal(segments)
		if err != nil {
			mlog.Warn(ctx, "marshal segment value failed", mlog.FieldCollectionID(collectionID), mlog.String("err", err.Error()))
			return "", nil
		}
		return string(bs), nil
	}
	return "", merr.WrapErrParameterInvalidMsg("invalid param value in=[%s], it should be dc or dn", in)
}

func (s *Server) getDistJSON(ctx context.Context, req *milvuspb.GetMetricsRequest) string {
	segments := s.meta.GetSegmentsMetrics(-1)
	dist := &metricsinfo.DataCoordDist{
		Segments: segments,
	}

	bs, err := json.Marshal(dist)
	if err != nil {
		mlog.Warn(ctx, "marshal dist value failed", mlog.String("err", err.Error()))
		return ""
	}
	return string(bs)
}

func (s *Server) getDataNodeSegmentsJSON(ctx context.Context, req *milvuspb.GetMetricsRequest) (string, error) {
	ret, err := getMetrics[*metricsinfo.Segment](ctx, s, req)
	return metricsinfo.MarshalGetMetricsValues(ret, err)
}

func (s *Server) getSyncTaskJSON(ctx context.Context, req *milvuspb.GetMetricsRequest) (string, error) {
	ret, err := getMetrics[*metricsinfo.SyncTask](ctx, s, req)
	return metricsinfo.MarshalGetMetricsValues(ret, err)
}

// getSystemInfoMetrics composes data cluster metrics
func (s *Server) getSystemInfoMetrics(
	ctx context.Context,
	req *milvuspb.GetMetricsRequest,
) (string, error) {
	coordTopology := s.getDataCoordTopology(ctx, req)
	ret, err := metricsinfo.MarshalTopology(coordTopology)
	if err != nil {
		return "", err
	}
	return ret, nil
}

// getDataCoordTopology returns DataCoord topology directly without JSON serialization
// This is optimized for in-process calls in MixCoord mode to avoid marshal/unmarshal overhead
func (s *Server) getDataCoordTopology(
	ctx context.Context,
	req *milvuspb.GetMetricsRequest,
) metricsinfo.DataCoordTopology {
	// TODO(dragondriver): add more detail metrics

	// get datacoord info
	clusterTopology := metricsinfo.DataClusterTopology{
		Self:               s.getDataCoordMetrics(ctx),
		ConnectedDataNodes: s.getConnectedDataNodeMetrics(ctx, req),
	}

	// compose topology struct
	return metricsinfo.DataCoordTopology{
		Cluster: clusterTopology,
		Connections: metricsinfo.ConnTopology{
			Name: metricsinfo.ConstructComponentName(typeutil.DataCoordRole, paramtable.GetNodeID()),
			// TODO(dragondriver): fill ConnectedComponents if necessary
			ConnectedComponents: []metricsinfo.ConnectionInfo{},
		},
	}
}

func (s *Server) getConnectedDataNodeMetrics(ctx context.Context, req *milvuspb.GetMetricsRequest) []metricsinfo.DataNodeInfos {
	nodes := s.nodeManager.GetClientIDs()
	connectedDataNodes := make([]metricsinfo.DataNodeInfos, 0, len(nodes))

	for _, node := range nodes {
		infos, err := s.getDataNodeMetrics(ctx, req, node)
		if err != nil {
			mlog.Warn(ctx, "fails to get DataNode metrics", mlog.Err(err))
			continue
		}
		connectedDataNodes = append(connectedDataNodes, infos)
	}

	return connectedDataNodes
}

// getDataCoordMetrics composes datacoord infos
func (s *Server) getDataCoordMetrics(ctx context.Context) metricsinfo.DataCoordInfos {
	used, total, err := hardware.GetDiskUsage(paramtable.Get().LocalStorageCfg.Path.GetValue())
	if err != nil {
		mlog.Warn(ctx, "get disk usage failed", mlog.Err(err))
	}

	ioWait, err := hardware.GetIOWait()
	if err != nil {
		mlog.Warn(ctx, "get iowait failed", mlog.Err(err))
	}

	ret := metricsinfo.DataCoordInfos{
		BaseComponentInfos: metricsinfo.BaseComponentInfos{
			Name: metricsinfo.ConstructComponentName(typeutil.DataCoordRole, paramtable.GetNodeID()),
			HardwareInfos: metricsinfo.HardwareMetrics{
				IP:               s.session.GetAddress(),
				CPUCoreCount:     hardware.GetCPUNum(),
				CPUCoreUsage:     hardware.GetCPUUsage(),
				Memory:           hardware.GetMemoryCount(),
				MemoryUsage:      hardware.GetUsedMemoryCount(),
				Disk:             total,
				DiskUsage:        used,
				IOWaitPercentage: ioWait,
			},
			SystemInfo:  metricsinfo.DeployMetrics{},
			CreatedTime: paramtable.GetCreateTime().String(),
			UpdatedTime: paramtable.GetUpdateTime().String(),
			Type:        typeutil.DataCoordRole,
			ID:          paramtable.GetNodeID(),
		},
		SystemConfigurations: metricsinfo.DataCoordConfiguration{
			SegmentMaxSize:                  Params.DataCoordCfg.SegmentMaxSize.GetAsFloat(),
			ForceMergeDataNodeMemoryFactor:  Params.DataCoordCfg.CompactionForceMergeDataNodeMemoryFactor.GetAsFloat(),
			ForceMergeQueryNodeMemoryFactor: Params.DataCoordCfg.CompactionForceMergeQueryNodeMemoryFactor.GetAsFloat(),
		},
		QuotaMetrics:      s.getQuotaMetrics(),
		CollectionMetrics: s.getCollectionMetrics(ctx),
	}

	metricsinfo.FillDeployMetricsWithEnv(&ret.SystemInfo)

	return ret
}

// getDataNodeMetrics composes DataNode infos
// this function will invoke GetMetrics with DataNode specified in NodeInfo
func (s *Server) getDataNodeMetrics(ctx context.Context, req *milvuspb.GetMetricsRequest, node int64) (metricsinfo.DataNodeInfos, error) {
	infos := metricsinfo.DataNodeInfos{
		BaseComponentInfos: metricsinfo.BaseComponentInfos{
			HasError: true,
			ID:       int64(uniquegenerator.GetUniqueIntGeneratorIns().GetInt()),
		},
	}
	cli, err := s.nodeManager.GetClient(node)
	if err != nil {
		return infos, err
	}

	metrics, err := cli.GetMetrics(ctx, req)
	if err != nil {
		mlog.Warn(ctx, "invalid metrics of DataNode was found",
			mlog.Err(err))
		infos.ErrorReason = err.Error()
		// err handled, returns nil
		return infos, nil
	}
	infos.Name = metrics.GetComponentName()

	if metrics.GetStatus().GetErrorCode() != commonpb.ErrorCode_Success {
		mlog.Warn(ctx, "invalid metrics of DataNode was found",
			mlog.Any("error_code", metrics.GetStatus().GetErrorCode()),
			mlog.Any("error_reason", metrics.GetStatus().GetReason()))
		infos.ErrorReason = metrics.GetStatus().GetReason()
		return infos, nil
	}

	err = metricsinfo.UnmarshalComponentInfos(metrics.GetResponse(), &infos)
	if err != nil {
		mlog.Warn(ctx, "invalid metrics of DataNode found",
			mlog.Err(err))
		infos.ErrorReason = err.Error()
		return infos, nil
	}
	infos.HasError = false
	return infos, nil
}

// getMetrics retrieves and aggregates the metrics of the datanode to a slice
func getMetrics[T any](ctx context.Context, s *Server, req *milvuspb.GetMetricsRequest) ([]T, error) {
	var metrics []T
	var mu sync.Mutex
	errorGroup, ctx := errgroup.WithContext(ctx)

	nodes := s.nodeManager.GetClientIDs()
	for _, node := range nodes {
		errorGroup.Go(func() error {
			cli, err := s.nodeManager.GetClient(node)
			if err != nil {
				return err
			}
			resp, err := cli.GetMetrics(ctx, req)
			if err != nil {
				mlog.Warn(ctx, "failed to get metric from DataNode", mlog.FieldNodeID(node))
				return err
			}

			if resp.Response == "" {
				return nil
			}

			var infos []T
			err = json.Unmarshal([]byte(resp.Response), &infos)
			if err != nil {
				mlog.Warn(ctx, "invalid metrics of data node was found", mlog.Err(err))
				return err
			}

			mu.Lock()
			metrics = append(metrics, infos...)
			mu.Unlock()
			return nil
		})
	}

	err := errorGroup.Wait()
	return metrics, err
}

// GetDataCoordTopology returns DataCoord topology directly without JSON serialization
// This is optimized for in-process calls in MixCoord mode to avoid marshal/unmarshal overhead
func (s *Server) GetDataCoordTopology(ctx context.Context, req *milvuspb.GetMetricsRequest) (*metricsinfo.DataCoordTopology, error) {
	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		return nil, err
	}
	topology := s.getDataCoordTopology(ctx, req)
	return &topology, nil
}

// GetConnectedDataNodeMetrics returns metrics for all DataNodes connected to DataCoord.
func (s *Server) GetConnectedDataNodeMetrics(ctx context.Context, req *milvuspb.GetMetricsRequest) ([]metricsinfo.DataNodeInfos, error) {
	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		return nil, err
	}
	return s.getConnectedDataNodeMetrics(ctx, req), nil
}

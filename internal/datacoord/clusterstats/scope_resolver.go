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

package clusterstats

import (
	"slices"
	"strings"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

var Params = paramtable.Get()

// HasPendingTruncate reports whether collectionID has an in-flight TruncateCollection WAL broadcast.
func HasPendingTruncate(collectionID int64) bool {
	return broadcast.HasPendingBroadcast(collectionID, message.MessageTypeTruncateCollection)
}

// IsCollectionTruncating reports whether coll has an in-flight TruncateCollection
// WAL broadcast or carries the legacy CollectionOnTruncatingKey barrier property.
func IsCollectionTruncating(coll *meta.CollectionInfo) bool {
	if coll == nil || HasPendingTruncate(coll.ID) {
		return true
	}
	if _, ok := common.GetStringValue(coll.Properties, common.CollectionOnTruncatingKey); ok {
		return true
	}
	return false
}

// IsCollectionClusterEligible evaluates the shared hard blockers common to ClusterStatsInit,
// ClusterStatsRefresh, and ClusterShuffleCompaction (non-external, non-CMEK, non-snapshot-blocked,
// and non-truncating). Callers layer operation-specific toggles (such as auto-compaction) on top.
func IsCollectionClusterEligible(mt *meta.Meta, coll *meta.CollectionInfo) bool {
	if mt == nil || coll == nil || coll.IsExternal() || coll.Schema == nil {
		return false
	}
	// TODO(cluster-index): support CMEK-encrypted collections.
	if hookutil.ContainsCipherProperties(coll.Schema.GetProperties(), nil) {
		return false
	}
	if mt.IsCollectionCompactionBlocked(coll.ID) || IsCollectionTruncating(coll) {
		return false
	}
	return true
}

// ForEachLiveDataViewPartition visits every shard/partition pair in dv that still belongs to coll.
// Returning false from visit stops traversal early.
func ForEachLiveDataViewPartition(
	coll *meta.CollectionInfo,
	dv *viewpb.DataViewOfCollection,
	visit func(channel string, part *viewpb.DataViewOfPartition) bool,
) {
	if coll == nil || dv == nil || visit == nil {
		return
	}
	for _, shard := range dv.GetShards() {
		channel := shard.GetVchannel()
		if channel == "" || (len(coll.VChannelNames) > 0 && !slices.Contains(coll.VChannelNames, channel)) {
			continue
		}
		for _, part := range shard.GetPartitions() {
			partID := part.GetPartitionId()
			if partID <= 0 || (len(coll.Partitions) > 0 && !slices.Contains(coll.Partitions, partID)) {
				continue
			}
			if !visit(channel, part) {
				return
			}
		}
	}
}

// ResolvePublishedScope validates a published PartitionClusterStats against coll.Schema and
// deterministically reconstructs its full ClusterSnapshotRef from enclosing DataView coordinates.
func ResolvePublishedScope(
	root string,
	coll *meta.CollectionInfo,
	partID int64,
	channel string,
	cs *viewpb.PartitionClusterStats,
) (*clusteringpb.ClusterScope, *schemapb.FieldSchema, *clusteringpb.ClusterSnapshotRef, bool) {
	if coll == nil || coll.Schema == nil || cs == nil || cs.GetFieldId() <= 0 || cs.GetVersion() <= 0 {
		return nil, nil, nil, false
	}
	keyField := typeutil.GetFieldByID(coll.Schema, cs.GetFieldId())
	if keyField == nil {
		return nil, nil, nil, false
	}
	ref := dataview.PartitionStatsToSnapshotRef(root, coll.ID, partID, channel, cs)
	if ref == nil {
		return nil, nil, nil, false
	}
	return ref.GetScope(), keyField, ref, true
}

// ResolveScopeVectorIndex inspects live vector indexes on (collectionID, fieldID).
// Returns (metricType, hasIndex, supported, err).
func ResolveScopeVectorIndex(indexMeta *index.IndexMeta, collectionID, fieldID int64) (string, bool, bool, error) {
	if indexMeta == nil {
		return "", false, false, nil
	}
	for _, idx := range indexMeta.GetIndexesForCollection(collectionID, "") {
		if idx == nil || idx.FieldID != fieldID || idx.IsDeleted {
			continue
		}
		params := append(slices.Clone(idx.TypeParams), idx.IndexParams...)
		if idxType := strings.TrimSpace(meta.GetIndexType(params)); idxType == "" || strings.EqualFold(idxType, meta.InvalidIndexType) {
			return "", true, false, nil
		}
		m, mErr := funcutil.GetAttrByKeyFromRepeatedKV(common.MetricTypeKey, params)
		if mErr != nil || m == "" {
			return "", true, false, merr.WrapErrParameterInvalidMsg("missing metric_type on vector clustering index %s", idx.IndexName)
		}
		normMetric, nErr := clusterutil.NormalizeMetricType(m)
		if nErr != nil {
			return "", true, false, nErr
		}
		return normMetric, true, true, nil
	}
	return "", false, false, nil
}

// SegmentGateTimestamp returns the earliest authoritative timestamp for gating
// pre-analyze_time unclustered segments across ClusterStatsRefresh and ClusterIndexPolicy.
func SegmentGateTimestamp(seg *meta.SegmentInfo) uint64 {
	if seg == nil {
		return 0
	}
	if ts := meta.SegmentEffectiveTs(seg.SegmentInfo); ts > 0 {
		return ts
	}
	if ts := meta.SegmentEffectiveDmlTs(seg.SegmentInfo); ts > 0 {
		return ts
	}
	if ts := seg.GetCreateTs(); ts > 0 {
		return ts
	}
	return seg.GetLastExpireTime()
}

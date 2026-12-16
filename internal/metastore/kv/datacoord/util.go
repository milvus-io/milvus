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
	"fmt"
	"net/url"
	"strconv"
	"strings"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/metastore/kv/binlog"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/segmentutil"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func ValidateSegment(segment *datapb.SegmentInfo) error {
	log := mlog.With(
		mlog.Int64("collection", segment.GetCollectionID()),
		mlog.Int64("partition", segment.GetPartitionID()),
		mlog.Int64("segment", segment.GetID()))
	// check stats log and bin log size match

	// check L0 Segment
	if segment.GetLevel() == datapb.SegmentLevel_L0 {
		// L0 segment should only have delta logs
		if len(segment.GetBinlogs()) > 0 || len(segment.GetStatslogs()) > 0 {
			log.Warn(context.TODO(), "find invalid segment while L0 segment get more than delta logs",
				mlog.Any("binlogs", segment.GetBinlogs()),
				mlog.Any("stats", segment.GetBinlogs()),
			)
			return merr.WrapErrServiceInternalMsg("segment can not be saved because of L0 segment get more than delta logs: collection %v, segment %v",
				segment.GetCollectionID(), segment.GetID())
		}
		return nil
	}
	// check L1 and Legacy Segment

	if len(segment.GetBinlogs()) == 0 && len(segment.GetStatslogs()) == 0 {
		return nil
	}

	if len(segment.GetBinlogs()) == 0 || len(segment.GetStatslogs()) == 0 {
		log.Warn(context.TODO(), "find segment binlog or statslog was empty",
			mlog.Any("binlogs", segment.GetBinlogs()),
			mlog.Any("stats", segment.GetBinlogs()),
		)
		return merr.WrapErrServiceInternalMsg("segment can not be saved because of binlog file or stat log file lack: collection %v, segment %v",
			segment.GetCollectionID(), segment.GetID())
	}

	// if segment not merge status log(growing or new flushed by old version)
	// segment num of binlog should same with statslogs.
	binlogNum := len(segment.GetBinlogs()[0].GetBinlogs())
	statslogNum := len(segment.GetStatslogs()[0].GetBinlogs())

	if len(segment.GetCompactionFrom()) == 0 && statslogNum != binlogNum && !hasSpecialStatslog(segment) {
		log.Warn(context.TODO(), "find invalid segment while bin log size didn't match stat log size",
			mlog.Any("binlogs", segment.GetBinlogs()),
			mlog.Any("stats", segment.GetStatslogs()),
		)
		return merr.WrapErrServiceInternalMsg("segment can not be saved because of binlog file not match stat log number: collection %v, segment %v",
			segment.GetCollectionID(), segment.GetID())
	}

	return nil
}

func hasSpecialStatslog(segment *datapb.SegmentInfo) bool {
	for _, statslog := range segment.GetStatslogs()[0].GetBinlogs() {
		logidx := fmt.Sprint(statslog.LogID)
		if logidx == storage.CompoundStatsType.LogIdx() {
			return true
		}
	}
	return false
}

func buildBinlogKvsWithLogID(collectionID, partitionID, segmentID typeutil.UniqueID,
	binlogs, deltalogs, statslogs, bm25logs []*datapb.FieldBinlog,
) (map[string]string, error) {
	// all the FieldBinlog will only have logid
	kvs, err := buildBinlogKvs(collectionID, partitionID, segmentID, binlogs, deltalogs, statslogs, bm25logs)
	if err != nil {
		return nil, err
	}

	return kvs, nil
}

// isV3Segment reports whether a segment is V3 (manifest-backed). Used as
// the gate for skipping per-FieldBinlog KV writes and binlog-array-based
// row-count recomputation: V3 segments resolve paths via the LOON manifest
// and aggregate metrics via SegmentInfo.Stats, so the per-FieldBinlog KVs
// are pure write-amplification and the array-iterating ReCalcRowCount
// would zero out NumOfRows on a freshly-loaded V3 segment whose arrays
// were never persisted.
func isV3Segment(segment *datapb.SegmentInfo) bool {
	return segment.GetManifestPath() != ""
}

func buildSegmentAndBinlogsKvs(segment *datapb.SegmentInfo) (map[string]string, error) {
	noBinlogsSegment, binlogs, deltalogs, statslogs, bm25logs := CloneSegmentWithExcludeBinlogs(segment)

	kvs := make(map[string]string)
	if !isV3Segment(segment) {
		// Row-count reconciliation is a V2 concern — V3 segments carry
		// the truth on SegmentInfo.NumOfRows, and their arrays may
		// legitimately be empty.
		segmentutil.ReCalcRowCount(segment, noBinlogsSegment)
		binlogKvs, err := buildBinlogKvsWithLogID(noBinlogsSegment.CollectionID, noBinlogsSegment.PartitionID, noBinlogsSegment.ID, binlogs, deltalogs, statslogs, bm25logs)
		if err != nil {
			return nil, err
		}
		kvs = binlogKvs
	}

	// save segment info
	k, v, err := buildSegmentKv(noBinlogsSegment)
	if err != nil {
		return nil, err
	}
	kvs[k] = v

	return kvs, nil
}

func resetBinlogFields(segment *datapb.SegmentInfo) {
	segment.Binlogs = nil
	segment.Deltalogs = nil
	segment.Statslogs = nil
	segment.Bm25Statslogs = nil
}

func cloneLogs(binlogs []*datapb.FieldBinlog) []*datapb.FieldBinlog {
	var res []*datapb.FieldBinlog
	for _, log := range binlogs {
		res = append(res, proto.Clone(log).(*datapb.FieldBinlog))
	}
	return res
}

func buildBinlogKvs(collectionID, partitionID, segmentID typeutil.UniqueID, binlogs, deltalogs, statslogs, bm25logs []*datapb.FieldBinlog) (map[string]string, error) {
	kv := make(map[string]string)

	checkLogID := func(fieldBinlog *datapb.FieldBinlog) error {
		for _, binlog := range fieldBinlog.GetBinlogs() {
			if binlog.GetLogID() == 0 {
				return merr.WrapErrServiceInternalMsg("invalid log id, binlog:%v", binlog)
			}
			if binlog.GetLogPath() != "" {
				return merr.WrapErrServiceInternalMsg("fieldBinlog no need to store logpath, binlog:%v", binlog)
			}
		}
		return nil
	}

	// binlog kv
	for _, binlog := range binlogs {
		if err := checkLogID(binlog); err != nil {
			return nil, err
		}
		binlogBytes, err := proto.Marshal(binlog)
		if err != nil {
			return nil, merr.WrapErrSerializationFailed(err, "marshal binlogs failed, collectionID:%d, segmentID:%d, fieldID:%d", collectionID, segmentID, binlog.FieldID)
		}
		key := buildFieldBinlogPath(collectionID, partitionID, segmentID, binlog.FieldID)
		kv[key] = string(binlogBytes)
	}

	// deltalog
	for _, deltalog := range deltalogs {
		if err := checkLogID(deltalog); err != nil {
			return nil, err
		}
		binlogBytes, err := proto.Marshal(deltalog)
		if err != nil {
			return nil, merr.WrapErrSerializationFailed(err, "marshal deltalogs failed, collectionID:%d, segmentID:%d, fieldID:%d", collectionID, segmentID, deltalog.FieldID)
		}
		key := buildFieldDeltalogPath(collectionID, partitionID, segmentID, deltalog.FieldID)
		kv[key] = string(binlogBytes)
	}

	// statslog
	for _, statslog := range statslogs {
		if err := checkLogID(statslog); err != nil {
			return nil, err
		}
		binlogBytes, err := proto.Marshal(statslog)
		if err != nil {
			return nil, merr.WrapErrSerializationFailed(err, "marshal statslogs failed, collectionID:%d, segmentID:%d, fieldID:%d", collectionID, segmentID, statslog.FieldID)
		}
		key := buildFieldStatslogPath(collectionID, partitionID, segmentID, statslog.FieldID)
		kv[key] = string(binlogBytes)
	}

	// bm25log
	for _, bm25log := range bm25logs {
		if err := checkLogID(bm25log); err != nil {
			return nil, err
		}
		binlogBytes, err := proto.Marshal(bm25log)
		if err != nil {
			return nil, merr.WrapErrSerializationFailed(err, "marshal bm25log failed, collectionID:%d, segmentID:%d, fieldID:%d", collectionID, segmentID, bm25log.FieldID)
		}
		key := buildFieldBM25StatslogPath(collectionID, partitionID, segmentID, bm25log.FieldID)
		kv[key] = string(binlogBytes)
	}

	return kv, nil
}

func CloneSegmentWithExcludeBinlogs(segment *datapb.SegmentInfo) (*datapb.SegmentInfo, []*datapb.FieldBinlog, []*datapb.FieldBinlog, []*datapb.FieldBinlog, []*datapb.FieldBinlog) {
	clonedSegment := proto.Clone(segment).(*datapb.SegmentInfo)
	binlogs := clonedSegment.Binlogs
	deltalogs := clonedSegment.Deltalogs
	statlogs := clonedSegment.Statslogs
	bm25logs := clonedSegment.Bm25Statslogs

	clonedSegment.Binlogs = nil
	clonedSegment.Deltalogs = nil
	clonedSegment.Statslogs = nil
	clonedSegment.Bm25Statslogs = nil
	return clonedSegment, binlogs, deltalogs, statlogs, bm25logs
}

func marshalSegmentInfo(segment *datapb.SegmentInfo) (string, error) {
	// Keep etcd metadata compact and format-stable. Runtime paths are rebuilt after loading.
	metautil.ExtractTextLogFilenames(segment.GetTextStatsLogs())
	metautil.ExtractJSONKeyStatsRelativePaths(segment.GetJsonKeyStats())
	if isV3Segment(segment) {
		segment.VectorClusterLogs = nil
	} else if err := binlog.CompressFieldBinlogs(segment.VectorClusterLogs); err != nil {
		return "", err
	}

	segBytes, err := proto.Marshal(segment)
	if err != nil {
		return "", merr.WrapErrSerializationFailed(err, "marshal segment: %d", segment.ID)
	}

	return string(segBytes), nil
}

func buildSegmentKv(segment *datapb.SegmentInfo) (string, string, error) {
	segBytes, err := marshalSegmentInfo(segment)
	if err != nil {
		return "", "", err
	}
	key := buildSegmentPath(segment.GetCollectionID(), segment.GetPartitionID(), segment.GetID())
	return key, segBytes, nil
}

func buildCompactionTaskKV(task *datapb.CompactionTask) (string, string, error) {
	valueBytes, err := proto.Marshal(task)
	if err != nil {
		return "", "", merr.WrapErrSerializationFailed(err, "marshal CompactionTask: %d/%d/%d", task.TriggerID, task.PlanID, task.CollectionID)
	}
	key := buildCompactionTaskPath(task)
	return key, string(valueBytes), nil
}

func buildCompactionTaskPath(task *datapb.CompactionTask) string {
	return fmt.Sprintf("%s/%s/%d/%d", CompactionTaskPrefix, task.GetType(), task.TriggerID, task.PlanID)
}

func buildCompactionTargetKV(record *datapb.CompactionTarget) (string, string, error) {
	valueBytes, err := proto.Marshal(record)
	if err != nil {
		return "", "", merr.WrapErrSerializationFailed(err, "marshal CompactionTarget: %d/%d", record.GetTargetID(), record.GetCollectionID())
	}
	key := buildCompactionTargetPath(record.GetTargetID())
	return key, string(valueBytes), nil
}

func buildCompactionTargetPath(targetID int64) string {
	return fmt.Sprintf("%s/%d", CompactionTargetPrefix, targetID)
}

func buildPartitionStatsInfoKv(info *datapb.PartitionStatsInfo) (string, string, error) {
	valueBytes, err := proto.Marshal(info)
	if err != nil {
		return "", "", merr.WrapErrSerializationFailed(err, "marshal collection clustering compaction info: %d", info.CollectionID)
	}
	key := buildPartitionStatsInfoPath(info)
	return key, string(valueBytes), nil
}

// buildPartitionStatsInfoPath
func buildPartitionStatsInfoPath(info *datapb.PartitionStatsInfo) string {
	return fmt.Sprintf("%s/%d/%d/%s/%d", PartitionStatsInfoPrefix, info.CollectionID, info.PartitionID, info.VChannel, info.Version)
}

func buildCurrentPartitionStatsVersionPath(collID, partID int64, channel string) string {
	return fmt.Sprintf("%s/%d/%d/%s", PartitionStatsCurrentVersionPrefix, collID, partID, channel)
}

// buildSegmentPath common logic mapping segment info to corresponding key in kv store
func buildSegmentPath(collectionID typeutil.UniqueID, partitionID typeutil.UniqueID, segmentID typeutil.UniqueID) string {
	return fmt.Sprintf("%s/%d/%d/%d", SegmentPrefix, collectionID, partitionID, segmentID)
}

func buildFieldBinlogPath(collectionID typeutil.UniqueID, partitionID typeutil.UniqueID, segmentID typeutil.UniqueID, fieldID typeutil.UniqueID) string {
	return fmt.Sprintf("%s/%d/%d/%d/%d", SegmentBinlogPathPrefix, collectionID, partitionID, segmentID, fieldID)
}

// TODO: There's no need to include fieldID in the delta log path key.
func buildFieldDeltalogPath(collectionID typeutil.UniqueID, partitionID typeutil.UniqueID, segmentID typeutil.UniqueID, fieldID typeutil.UniqueID) string {
	return fmt.Sprintf("%s/%d/%d/%d/%d", SegmentDeltalogPathPrefix, collectionID, partitionID, segmentID, fieldID)
}

// TODO: There's no need to include fieldID in the stats log path key.
func buildFieldStatslogPath(collectionID typeutil.UniqueID, partitionID typeutil.UniqueID, segmentID typeutil.UniqueID, fieldID typeutil.UniqueID) string {
	return fmt.Sprintf("%s/%d/%d/%d/%d", SegmentStatslogPathPrefix, collectionID, partitionID, segmentID, fieldID)
}

func buildFieldBM25StatslogPath(collectionID typeutil.UniqueID, partitionID typeutil.UniqueID, segmentID typeutil.UniqueID, fieldID typeutil.UniqueID) string {
	return fmt.Sprintf("%s/%d/%d/%d/%d", SegmentBM25logPathPrefix, collectionID, partitionID, segmentID, fieldID)
}

func buildFieldBinlogPathPrefix(collectionID typeutil.UniqueID, partitionID typeutil.UniqueID, segmentID typeutil.UniqueID) string {
	return fmt.Sprintf("%s/%d/%d/%d/", SegmentBinlogPathPrefix, collectionID, partitionID, segmentID)
}

func buildFieldDeltalogPathPrefix(collectionID typeutil.UniqueID, partitionID typeutil.UniqueID, segmentID typeutil.UniqueID) string {
	return fmt.Sprintf("%s/%d/%d/%d/", SegmentDeltalogPathPrefix, collectionID, partitionID, segmentID)
}

func buildFieldStatslogPathPrefix(collectionID typeutil.UniqueID, partitionID typeutil.UniqueID, segmentID typeutil.UniqueID) string {
	return fmt.Sprintf("%s/%d/%d/%d/", SegmentStatslogPathPrefix, collectionID, partitionID, segmentID)
}

// buildChannelRemovePath builds vchannel remove flag path
func buildChannelRemovePath(channel string) string {
	return fmt.Sprintf("%s/%s", ChannelRemovePrefix, channel)
}

func buildChannelCPKey(vChannel string) string {
	return fmt.Sprintf("%s/%s", ChannelCheckpointPrefix, vChannel)
}

func BuildIndexKey(collectionID, indexID int64) string {
	return fmt.Sprintf("%s/%d/%d", util.FieldIndexPrefix, collectionID, indexID)
}

func BuildSegmentIndexKey(collectionID, partitionID, segmentID, buildID int64) string {
	return fmt.Sprintf("%s/%d/%d/%d/%d", util.SegmentIndexPrefix, collectionID, partitionID, segmentID, buildID)
}

func buildSegmentIndexCollectionPrefix(collectionID typeutil.UniqueID) string {
	return fmt.Sprintf("%s/%d/", util.SegmentIndexPrefix, collectionID)
}

func buildCollectionPrefix(collectionID typeutil.UniqueID) string {
	return fmt.Sprintf("%s/%d/", SegmentPrefix, collectionID)
}

func buildPartitionPrefix(collectionID, partitionID typeutil.UniqueID) string {
	return fmt.Sprintf("%s/%d/%d/", SegmentPrefix, collectionID, partitionID)
}

func buildImportJobKey(jobID int64) string {
	return fmt.Sprintf("%s/%d", ImportJobPrefix, jobID)
}

func buildImportTaskKey(taskID int64) string {
	return fmt.Sprintf("%s/%d", ImportTaskPrefix, taskID)
}

func buildReshardTaskKey(taskID int64) string {
	return fmt.Sprintf("%s/%d", ReshardTaskPrefix, taskID)
}

func buildImportTaskV3Key(taskID int64) string {
	return fmt.Sprintf("%s/%d", ImportTaskV3Prefix, taskID)
}

func buildPreImportTaskKey(taskID int64) string {
	return fmt.Sprintf("%s/%d", PreImportTaskPrefix, taskID)
}

func buildPreImportTaskV3Key(taskID int64) string {
	return fmt.Sprintf("%s/%d", PreImportTaskV3Prefix, taskID)
}

func buildCopySegmentJobKey(jobID int64) string {
	return fmt.Sprintf("%s/%d", CopySegmentJobPrefix, jobID)
}

func buildCopySegmentTaskKey(taskID int64) string {
	return fmt.Sprintf("%s/%d", CopySegmentTaskPrefix, taskID)
}

func buildStatsTaskKey(taskID int64) string {
	return fmt.Sprintf("%s/%d", StatsTaskPrefix, taskID)
}

func buildExternalCollectionRefreshJobKey(jobID int64) string {
	return fmt.Sprintf("%s/%d", ExternalCollectionRefreshJobPrefix, jobID)
}

func buildExternalCollectionRefreshTaskKey(taskID int64) string {
	return fmt.Sprintf("%s/%d", ExternalCollectionRefreshTaskPrefix, taskID)
}

func buildSnapshotKey(collectionID int64, snapshotID int64) string {
	return fmt.Sprintf("%s/%d/%d", SnapshotPrefix, collectionID, snapshotID)
}

func buildExportSnapshotJobKey(jobID int64) string {
	return fmt.Sprintf("%s/%d", ExportSnapshotJobPrefix, jobID)
}

func buildDataViewVersionPrefix(collectionID int64) string {
	return fmt.Sprintf("%s/%d/versions/", DataViewPrefix, collectionID)
}

func buildDataViewVersionKey(collectionID, streamingVersion, compactVersion int64) string {
	return fmt.Sprintf("%s/%d/versions/%d/%d", DataViewPrefix, collectionID, streamingVersion, compactVersion)
}

func escapeClusterLedgerChannel(channel string) string {
	ch := url.PathEscape(channel)
	if ch == "." || ch == ".." {
		ch = strings.ReplaceAll(ch, ".", "%2E")
	}
	return ch
}

func buildClusterDeltaLedgerKey(scope *clusteringpb.ClusterScope) (string, error) {
	if scope == nil || scope.GetCollectionId() <= 0 || scope.GetPartitionId() <= 0 || scope.GetChannel() == "" || scope.GetFieldId() <= 0 {
		return "", merr.WrapErrServiceInternalMsg("datacoord catalog: invalid cluster delta ledger scope %v", scope)
	}
	return fmt.Sprintf("%s/%d/%d/%s/%d",
		ClusterDeltaLedgerPrefix,
		scope.GetCollectionId(),
		scope.GetPartitionId(),
		escapeClusterLedgerChannel(scope.GetChannel()),
		scope.GetFieldId(),
	), nil
}

func buildClusterDeltaLedgerCollectionPrefix(collectionID int64) (string, error) {
	if collectionID <= 0 {
		return "", merr.WrapErrServiceInternalMsg("datacoord catalog: invalid collectionID %d for cluster delta ledger prefix", collectionID)
	}
	return fmt.Sprintf("%s/%d/", ClusterDeltaLedgerPrefix, collectionID), nil
}

func buildClusterDeltaLedgerPartitionPrefix(collectionID, partitionID int64) (string, error) {
	if collectionID <= 0 || partitionID <= 0 {
		return "", merr.WrapErrServiceInternalMsg("datacoord catalog: invalid collection/partition %d/%d for cluster delta ledger prefix", collectionID, partitionID)
	}
	return fmt.Sprintf("%s/%d/%d/", ClusterDeltaLedgerPrefix, collectionID, partitionID), nil
}

func parseClusterDeltaLedgerKey(metaRootpath, rawKey string) (*clusteringpb.ClusterScope, error) {
	trimmed := strings.TrimPrefix(rawKey, rootPrefix(metaRootpath))
	trimmed = strings.TrimPrefix(trimmed, "/")
	prefix := ClusterDeltaLedgerPrefix + "/"
	idx := strings.Index(trimmed, prefix)
	if idx < 0 {
		return nil, merr.WrapErrDataIntegrityMsg("invalid cluster delta ledger key %q", rawKey)
	}
	rest := trimmed[idx+len(prefix):]
	parts := strings.Split(rest, "/")
	if len(parts) != 4 {
		return nil, merr.WrapErrDataIntegrityMsg("invalid cluster delta ledger key %q", rawKey)
	}
	collID, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil || collID <= 0 {
		return nil, merr.WrapErrDataIntegrityMsg("invalid collectionID in cluster delta ledger key %q", rawKey)
	}
	partID, err := strconv.ParseInt(parts[1], 10, 64)
	if err != nil || partID <= 0 {
		return nil, merr.WrapErrDataIntegrityMsg("invalid partitionID in cluster delta ledger key %q", rawKey)
	}
	channel, err := url.PathUnescape(parts[2])
	if err != nil || channel == "" {
		return nil, merr.WrapErrDataIntegrityMsg("invalid channel in cluster delta ledger key %q", rawKey)
	}
	fieldID, err := strconv.ParseInt(parts[3], 10, 64)
	if err != nil || fieldID <= 0 {
		return nil, merr.WrapErrDataIntegrityMsg("invalid fieldID in cluster delta ledger key %q", rawKey)
	}
	return &clusteringpb.ClusterScope{
		CollectionId: collID,
		PartitionId:  partID,
		Channel:      channel,
		FieldId:      fieldID,
	}, nil
}

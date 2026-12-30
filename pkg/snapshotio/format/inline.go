// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package format

import (
	"strconv"
	"strings"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/storagev2"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// InlineV3Segments indexes inline metadata entries by segment ID.
func InlineV3Segments(storageManifests []*datapb.StorageV2SegmentManifest) map[int64]*datapb.SnapshotSegmentMeta {
	segments := make(map[int64]*datapb.SnapshotSegmentMeta)
	for _, mapping := range storageManifests {
		if meta := mapping.GetSegmentMeta(); meta != nil {
			segments[mapping.GetSegmentId()] = meta
		}
	}
	return segments
}

// ExportSegmentCount returns the total number of exportable segments in the
// persisted shard order: Avro-backed segments first, then inline V3 mappings.
func ExportSegmentCount(manifestPaths []string, storageManifests []*datapb.StorageV2SegmentManifest) int64 {
	count := int64(len(manifestPaths))
	for _, mapping := range storageManifests {
		if mapping.GetSegmentMeta() != nil {
			count++
		}
	}
	return count
}

// SliceSnapshotExportRange slices [start, end) across Avro manifests followed
// by inline V3 mappings, keeping legacy non-inline native mappings so the
// visitor can bind them by Avro identity.
func SliceSnapshotExportRange(
	manifestPaths []string,
	storageManifests []*datapb.StorageV2SegmentManifest,
	start, end int64,
) ([]string, []*datapb.StorageV2SegmentManifest) {
	offset := int64(len(manifestPaths))
	paths := manifestPaths[min(start, offset):min(end, offset)]
	var mappings []*datapb.StorageV2SegmentManifest
	for _, mapping := range storageManifests {
		if mapping.GetSegmentMeta() == nil {
			mappings = append(mappings, mapping)
			continue
		}
		if offset >= start && offset < end {
			mappings = append(mappings, mapping)
		}
		offset++
	}
	return paths, mappings
}

// ApplyStorageManifestEntries binds top-level StorageV2/V3 manifest descriptors
// onto Avro-backed segment descriptions and reconstructs inline V3 segments
// carried via SegmentMeta.
func ApplyStorageManifestEntries(
	manifestMappings []*datapb.StorageV2SegmentManifest,
	channels []string,
	segments []*datapb.SegmentDescription,
) ([]*datapb.SegmentDescription, error) {
	segmentsByID := make(map[int64]*datapb.SegmentDescription, len(segments))
	for _, segment := range segments {
		segmentsByID[segment.GetSegmentId()] = segment
	}
	seen := make(map[int64]struct{}, len(manifestMappings))
	for index, mapping := range manifestMappings {
		if mapping == nil {
			return nil, merr.WrapErrDataIntegrityMsg("storage manifest mapping at index %d cannot be nil", index)
		}
		segmentID := mapping.GetSegmentId()
		if strings.TrimSpace(mapping.GetManifest()) == "" {
			return nil, merr.WrapErrDataIntegrityMsg("storage manifest mapping for segment %d cannot be empty", segmentID)
		}
		if _, ok := seen[segmentID]; ok {
			return nil, merr.WrapErrDataIntegrityMsg("duplicate storage manifest mapping for segment %d", segmentID)
		}
		seen[segmentID] = struct{}{}
		segment, ok := segmentsByID[segmentID]
		if mapping.GetSegmentMeta() != nil {
			if ok {
				return nil, merr.WrapErrDataIntegrityMsg("snapshot segment %d appears in both manifest_list and segment_meta", segmentID)
			}
			inlineSegment, err := ReconstructInlineV3Segment(mapping, channels)
			if err != nil {
				return nil, err
			}
			segments = append(segments, inlineSegment)
			continue
		}
		if !ok {
			return nil, merr.WrapErrDataIntegrityMsg("storage manifest mapping references unknown segment %d", segmentID)
		}
		segment.ManifestPath = mapping.GetManifest()
	}
	return segments, nil
}

// PopulateInlineSegmentManifestStats replaces inline text/JSON build-ID
// placeholders on a reconstructed V3 segment with the full stats metadata read
// from the pinned native manifest while preserving the snapshot's BuildIDs.
func PopulateInlineSegmentManifestStats(
	segment *datapb.SegmentDescription,
	textStats map[int64]*datapb.TextIndexStats,
	jsonStats map[int64]*datapb.JsonKeyStats,
) error {
	if len(segment.GetTextIndexFiles()) > 0 {
		resolved := make(map[int64]*datapb.TextIndexStats, len(segment.TextIndexFiles))
		for field, captured := range segment.TextIndexFiles {
			stats := textStats[field]
			if stats == nil {
				return merr.WrapErrDataIntegrityMsg("missing text index for field %d in segment %d manifest", field, segment.GetSegmentId())
			}
			cloned := proto.Clone(stats).(*datapb.TextIndexStats)
			cloned.BuildID = captured.GetBuildID()
			resolved[field] = cloned
		}
		segment.TextIndexFiles = resolved
	}
	if len(segment.GetJsonKeyIndexFiles()) > 0 {
		resolved := make(map[int64]*datapb.JsonKeyStats, len(segment.JsonKeyIndexFiles))
		for field, captured := range segment.JsonKeyIndexFiles {
			stats := jsonStats[field]
			if stats == nil {
				return merr.WrapErrDataIntegrityMsg("missing JSON stats for field %d in segment %d manifest", field, segment.GetSegmentId())
			}
			cloned := proto.Clone(stats).(*datapb.JsonKeyStats)
			cloned.BuildID = captured.GetBuildID()
			resolved[field] = cloned
		}
		segment.JsonKeyIndexFiles = resolved
	}
	return nil
}

// PopulateSnapshotIndexInfo copies collection-level index definition fields
// onto a resolved manifest index record.
func PopulateSnapshotIndexInfo(info *indexpb.IndexFilePathInfo, definition *indexpb.IndexInfo) {
	info.IndexName = definition.GetIndexName()
	info.IndexParams = common.CloneKeyValuePairs(definition.GetIndexParams())
	info.IndexParams = append(info.IndexParams, common.CloneKeyValuePairs(definition.GetTypeParams())...)
	for _, param := range info.IndexParams {
		if param.GetKey() == common.IndexTypeKey {
			param.Value = info.GetIndexType()
		}
	}
}

// CanInlineV3Segment returns true only when the pinned native manifest owns
// every omitted file reference for the segment.
func CanInlineV3Segment(segment *datapb.SegmentDescription) bool {
	return InlineV3Fallback(segment) == ""
}

// InlineV3Fallback returns the first reason a segment needs an Avro file.
func InlineV3Fallback(segment *datapb.SegmentDescription) string {
	if segment.GetStorageVersion() != storageV3 {
		return "storage_version"
	}
	if segment.GetSegmentLevel() == datapb.SegmentLevel_L0 {
		return "level_zero"
	}
	if segment.ManifestHasIndex == nil {
		return "legacy_manifest"
	}
	if len(segment.GetDeltalogs()) != 0 {
		return "delta_logs"
	}
	if len(segment.GetStatslogs()) != 0 || len(segment.GetBm25Statslogs()) != 0 {
		return "stats_logs"
	}
	// Explicit records include catalog artifacts and legacy completions
	// without files. Only Avro preserves those records.
	if len(segment.GetIndexFiles()) != 0 {
		return "explicit_index_files"
	}
	channel := segment.GetChannelName()
	for _, position := range []*msgpb.MsgPosition{segment.GetStartPosition(), segment.GetDmlPosition()} {
		if name := position.GetChannelName(); name != "" && name != channel {
			return "channel_mismatch"
		}
	}
	base, version, err := storagev2.UnmarshalManifestPath(segment.GetManifestPath())
	if err != nil || strings.TrimSpace(base) == "" || version <= storagev2.ManifestEarliest {
		return "invalid_manifest"
	}
	if len(segment.GetTextIndexFiles()) == 0 && len(segment.GetJsonKeyIndexFiles()) == 0 {
		return ""
	}
	prefix := strings.TrimRight(base, "/") + "/_stats/"
	for fieldID, stats := range segment.GetTextIndexFiles() {
		if stats == nil {
			return "text_stats_path"
		}
		if len(stats.GetFiles()) == 0 {
			// Normalized committed V3 segments clear manifest-owned Files slices
			// while retaining BuildID; inline metadata only stores BuildIDs and
			// resolves files from the pinned native manifest on restore/export.
			if stats.GetBuildID() <= 0 {
				return "text_stats_path"
			}
			continue
		}
		if !filesUnderStatField(stats.GetFiles(), prefix+"text_index.", fieldID) {
			return "text_stats_path"
		}
	}
	for fieldID, stats := range segment.GetJsonKeyIndexFiles() {
		if stats == nil {
			return "json_stats_path"
		}
		if len(stats.GetFiles()) == 0 {
			if stats.GetBuildID() <= 0 {
				return "json_stats_path"
			}
			continue
		}
		if !filesUnderStatField(stats.GetFiles(), prefix+"json_stats.", fieldID) {
			return "json_stats_path"
		}
	}
	return ""
}

func filesUnderStatField(files []string, prefix string, fieldID int64) bool {
	dir := prefix + strconv.FormatInt(fieldID, 10) + "/"
	matched := false
	for _, file := range files {
		if file == "" {
			continue
		}
		if !strings.HasPrefix(file, dir) {
			return false
		}
		matched = true
	}
	return matched
}

// InlineV3SegmentMeta projects an eligible V3 segment into its compact top-level representation.
func InlineV3SegmentMeta(segment *datapb.SegmentDescription, channelIndexes map[string]int32) *datapb.SnapshotSegmentMeta {
	meta := &datapb.SnapshotSegmentMeta{
		PartitionId: segment.GetPartitionId(), SegmentLevel: segment.GetSegmentLevel(),
		NumOfRows: segment.GetNumOfRows(), IsSorted: segment.GetIsSorted(),
		StartPosition:     inlineSnapshotPosition(segment.GetStartPosition()),
		DmlPosition:       inlineSnapshotPosition(segment.GetDmlPosition()),
		CommitTimestamp:   segment.GetCommitTimestamp(),
		ManifestHasIndex:  segment.GetManifestHasIndex(),
		FieldLogicalSizes: cloneFieldLogicalSizes(segment.GetFieldLogicalSizes()),
		Stats:             cloneSegmentStatistics(segment.GetStats()),
	}
	if len(segment.TextIndexFiles) > 0 {
		meta.TextIndexBuildIds = make(map[int64]int64, len(segment.TextIndexFiles))
		for field, stats := range segment.TextIndexFiles {
			meta.TextIndexBuildIds[field] = stats.GetBuildID()
		}
	}
	if len(segment.JsonKeyIndexFiles) > 0 {
		meta.JsonKeyIndexBuildIds = make(map[int64]int64, len(segment.JsonKeyIndexFiles))
		for field, stats := range segment.JsonKeyIndexFiles {
			meta.JsonKeyIndexBuildIds[field] = stats.GetBuildID()
		}
	}
	if index, ok := channelIndexes[segment.GetChannelName()]; ok {
		meta.ChannelIndex = proto.Int32(index)
	} else {
		meta.ChannelName = segment.GetChannelName()
	}
	return meta
}

func inlineSnapshotPosition(position *msgpb.MsgPosition) *datapb.SnapshotMsgPosition {
	if position == nil {
		return nil
	}
	return &datapb.SnapshotMsgPosition{
		MsgId: position.GetMsgID(), MsgGroup: position.GetMsgGroup(), Timestamp: position.GetTimestamp(), WalName: position.GetWALName(),
	}
}

func reconstructSnapshotPosition(position *datapb.SnapshotMsgPosition, channel string) *msgpb.MsgPosition {
	if position == nil {
		return nil
	}
	return &msgpb.MsgPosition{
		ChannelName: channel, MsgID: position.GetMsgId(), MsgGroup: position.GetMsgGroup(), Timestamp: position.GetTimestamp(), WALName: position.GetWalName(),
	}
}

// ReconstructInlineV3Segment rebuilds a SegmentDescription from a top-level inline V3 mapping.
func ReconstructInlineV3Segment(mapping *datapb.StorageV2SegmentManifest, channels []string) (*datapb.SegmentDescription, error) {
	meta := mapping.GetSegmentMeta()
	base, version, err := storagev2.UnmarshalManifestPath(mapping.GetManifest())
	if err != nil || strings.TrimSpace(base) == "" || version <= storagev2.ManifestEarliest || meta == nil || meta.GetSegmentLevel() == datapb.SegmentLevel_L0 {
		return nil, merr.WrapErrDataIntegrityMsg("invalid inline metadata for snapshot segment %d", mapping.GetSegmentId())
	}
	channel := meta.GetChannelName()
	if meta.ChannelIndex != nil {
		index := meta.GetChannelIndex()
		if index < 0 || int64(index) >= int64(len(channels)) {
			return nil, merr.WrapErrDataIntegrityMsg("invalid virtual channel index %d for snapshot segment %d", index, mapping.GetSegmentId())
		}
		channel = channels[index]
	}
	var segStats *datapb.Statistics
	if meta.GetStats() != nil {
		if err := validateSegmentStatistics(meta.GetStats(), mapping.GetSegmentId(), meta.GetNumOfRows()); err != nil {
			return nil, err
		}
		segStats = cloneSegmentStatistics(meta.GetStats())
	}
	segment := &datapb.SegmentDescription{
		SegmentId: mapping.GetSegmentId(), ManifestPath: mapping.GetManifest(), StorageVersion: storageV3,
		PartitionId: meta.GetPartitionId(), SegmentLevel: meta.GetSegmentLevel(), ChannelName: channel,
		NumOfRows: meta.GetNumOfRows(), IsSorted: meta.GetIsSorted(), CommitTimestamp: meta.GetCommitTimestamp(),
		StartPosition:     reconstructSnapshotPosition(meta.GetStartPosition(), channel),
		DmlPosition:       reconstructSnapshotPosition(meta.GetDmlPosition(), channel),
		ManifestHasIndex:  proto.Bool(meta.GetManifestHasIndex()),
		FieldLogicalSizes: cloneFieldLogicalSizes(meta.GetFieldLogicalSizes()),
		Stats:             segStats,
	}
	if len(meta.TextIndexBuildIds) > 0 {
		segment.TextIndexFiles = make(map[int64]*datapb.TextIndexStats, len(meta.TextIndexBuildIds))
		for field, build := range meta.TextIndexBuildIds {
			segment.TextIndexFiles[field] = &datapb.TextIndexStats{FieldID: field, BuildID: build}
		}
	}
	if len(meta.JsonKeyIndexBuildIds) > 0 {
		segment.JsonKeyIndexFiles = make(map[int64]*datapb.JsonKeyStats, len(meta.JsonKeyIndexBuildIds))
		for field, build := range meta.JsonKeyIndexBuildIds {
			segment.JsonKeyIndexFiles[field] = &datapb.JsonKeyStats{FieldID: field, BuildID: build}
		}
	}
	return segment, nil
}

func cloneFieldLogicalSizes(sizes *datapb.FieldLogicalSizes) *datapb.FieldLogicalSizes {
	if sizes == nil {
		return nil
	}
	return proto.Clone(sizes).(*datapb.FieldLogicalSizes)
}

func cloneSegmentStatistics(stats *datapb.Statistics) *datapb.Statistics {
	if stats == nil {
		return nil
	}
	return proto.Clone(stats).(*datapb.Statistics)
}

// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package storage

import (
	"bytes"
	"context"
	"slices"
	"sort"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	snapshotio "github.com/milvus-io/milvus/pkg/v3/snapshotio/format"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// PrepareSnapshotPayload freezes snapshot metadata and Avro manifests without
// writing to object storage or changing the caller's snapshot. Normalized V3
// inline stats are verified against their pinned native manifests before inlining.
func (w *SnapshotWriter) PrepareSnapshotPayload(
	ctx context.Context,
	snapshot *SnapshotData,
	maxBytes int64,
) (*datapb.SnapshotMetaKVPayload, bool, error) {
	if maxBytes <= 0 {
		return nil, false, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	if snapshot == nil || snapshot.SnapshotInfo == nil || snapshot.Collection == nil {
		return nil, false, merr.WrapErrServiceInternalMsg("snapshot info and collection are required")
	}
	collectionID := snapshot.SnapshotInfo.GetCollectionId()
	snapshotID := snapshot.SnapshotInfo.GetId()
	if collectionID <= 0 || snapshotID <= 0 {
		return nil, false, merr.WrapErrServiceInternalMsg("invalid snapshot identity: collection=%d snapshot=%d", collectionID, snapshotID)
	}
	if w == nil || w.chunkManager == nil {
		return nil, false, merr.WrapErrServiceInternalMsg("snapshot chunk manager cannot be nil")
	}
	if int64(len(snapshot.Segments)) > maxBytes {
		return nil, false, nil
	}
	segmentIDs, buildIDs, fits := snapshotPayloadReferenceIDs(snapshot, maxBytes)
	if !fits {
		return nil, false, nil
	}

	layout := snapshot.Layout
	if layout == datapb.SnapshotLayout_SnapshotLayoutUnknown {
		layout = datapb.SnapshotLayout_SnapshotLayoutReferenced
	}
	rootPath := w.chunkManager.RootPath()
	manifestDir, metadataPath := GetSnapshotPaths(rootPath, collectionID, snapshotID)
	inline := w.inlineV3Metadata != nil && w.inlineV3Metadata()
	var channelIndexes map[string]int32
	if inline {
		channels := snapshot.Collection.GetVirtualChannelNames()
		// Each channel name needs at least two JSON quote bytes. Reject a
		// guaranteed oversize channel inventory before duplicating it in a map.
		if int64(len(channels)) > maxBytes/2 {
			return nil, false, nil
		}
		channelIndexes = make(map[string]int32, len(channels))
		for i, channel := range channels {
			channelIndexes[channel] = int32(i)
		}
	}

	metadata := &datapb.SnapshotMetadata{
		FormatVersion:          int32(SnapshotFormatVersion),
		SnapshotInfo:           snapshotInfoPayloadView(snapshot.SnapshotInfo, metadataPath),
		Collection:             snapshot.Collection,
		Indexes:                snapshot.Indexes,
		SegmentIds:             segmentIDs,
		BuildIds:               buildIDs,
		Layout:                 layout,
		IndexFilesFromManifest: snapshot.IndexFilesFromManifest,
	}

	// Reject snapshots whose static lower-bound size already exceeds maxBytes
	// before performing any manifest verification I/O.
	minEstimatedBytes := int64(len(segmentIDs) + len(buildIDs))
	for _, segment := range snapshot.Segments {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		if segment.GetManifestPath() != "" {
			minEstimatedBytes += int64(len(segment.GetManifestPath())) + 16
			if inline && snapshotio.CanInlineV3Segment(segment) {
				indexCount := int64(len(segment.GetTextIndexFiles()) + len(segment.GetJsonKeyIndexFiles()))
				if indexCount > maxBytes || minEstimatedBytes+indexCount*16 > maxBytes {
					return nil, false, nil
				}
				minEstimatedBytes += indexCount * 16
				continue
			}
		}
		manifestPath := GetSegmentManifestPath(manifestDir, segment.GetSegmentId())
		minEstimatedBytes += int64(len(manifestPath)) + 4
		if minEstimatedBytes > maxBytes {
			return nil, false, nil
		}
	}

	verifyCache, err := w.prefetchInlineV3NormalizedStats(ctx, snapshot.Segments, inline)
	if err != nil {
		return nil, false, err
	}

	var artifacts []*datapb.SegmentDescription
	estimatedBytes := int64(len(segmentIDs) + len(buildIDs))
	for _, segment := range snapshot.Segments {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		if segment.GetManifestPath() != "" {
			mapping := &datapb.StorageV2SegmentManifest{SegmentId: segment.GetSegmentId(), Manifest: segment.GetManifestPath()}
			metadata.Storagev2ManifestList = append(metadata.Storagev2ManifestList, mapping)
			estimatedBytes += int64(len(segment.GetManifestPath())) + 16
			if useInlineV3(ctx, segment, inline, verifyCache) {
				indexCount := int64(len(segment.GetTextIndexFiles()) + len(segment.GetJsonKeyIndexFiles()))
				if estimatedBytes > maxBytes || indexCount > (maxBytes-estimatedBytes)/16 {
					return nil, false, nil
				}
				estimatedBytes += indexCount * 16
				mapping.SegmentMeta = snapshotio.InlineV3SegmentMeta(segment, channelIndexes)
				continue
			}
		} else {
			ObserveWrite(ctx, "missing_manifest")
		}
		manifestPath := GetSegmentManifestPath(manifestDir, segment.GetSegmentId())
		estimatedBytes += int64(len(manifestPath)) + 4
		if estimatedBytes > maxBytes {
			return nil, false, nil
		}
		metadata.ManifestList = append(metadata.ManifestList, manifestPath)
		artifacts = append(artifacts, segment)
	}

	// Even an empty OCF must carry its complete schema. Avoid encoding
	// metadata and manifests that cannot fit in the remaining KV budget.
	if len(artifacts) != 0 {
		schemaBytes, err := snapshotio.ManifestSchemaBytes()
		if err != nil {
			return nil, false, merr.Wrap(err, "get snapshot writer schema")
		}
		if schemaBytes > (maxBytes-estimatedBytes)/int64(len(artifacts)) {
			return nil, false, nil
		}
	}
	metadataJSON, err := marshalSnapshotMetadataMessage(metadata)
	if err != nil {
		return nil, false, err
	}
	base := &datapb.SnapshotMetaKVPayload{
		FormatVersion: int32(SnapshotFormatVersion),
		MetadataJson:  metadataJSON,
		SegmentIds:    append([]int64(nil), segmentIDs...),
		BuildIds:      append([]int64(nil), buildIDs...),
	}
	used := int64(proto.Size(base))
	if used > maxBytes {
		return nil, false, nil
	}

	for _, segment := range artifacts {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		manifestBytes, err := snapshotio.MarshalSegmentManifest(segment)
		if err != nil {
			return nil, false, merr.Wrap(err, "failed to marshal snapshot segment manifest")
		}
		item := &datapb.SnapshotMetaKVSegmentManifest{
			SegmentId: segment.GetSegmentId(),
			AvroBytes: manifestBytes,
		}
		entrySize := int64(proto.Size(&datapb.SnapshotMetaKVPayload{
			Manifests: []*datapb.SnapshotMetaKVSegmentManifest{item},
		}))
		if entrySize > maxBytes-used {
			return nil, false, nil
		}
		base.Manifests = append(base.Manifests, item)
		used += entrySize
	}
	if int64(proto.Size(base)) > maxBytes {
		return nil, false, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	return base, true, nil
}

// ReadSnapshotFromPayload reconstructs snapshot metadata and Avro manifests
// exclusively from the immutable inline payload. It never reads object storage.
func (r *SnapshotReader) ReadSnapshotFromPayload(
	ctx context.Context,
	payload *datapb.SnapshotMetaKVPayload,
	includeSegments bool,
) (*SnapshotData, error) {
	if r == nil || r.chunkManager == nil {
		return nil, merr.WrapErrServiceInternalMsg("snapshot chunk manager cannot be nil")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	metadata, _, manifestByPath, err := validateSnapshotInlinePayload(payload, r.chunkManager.RootPath())
	if err != nil {
		return nil, err
	}
	// Validation above matched every metadata path to a nonempty payload manifest.
	readManifest := func(_ context.Context, path string, formatVersion int) (*datapb.SegmentDescription, error) {
		return snapshotio.ParseSegmentManifest(manifestByPath[path], formatVersion)
	}
	return r.readSnapshotFromMetadata(ctx, metadata.GetSnapshotInfo().GetS3Location(), metadata, includeSegments, readManifest)
}

// PublishSnapshotPayload publishes frozen manifest bytes before the metadata
// object. A failed write is accepted only when reading the exact key proves
// that the intended bytes became visible.
func (w *SnapshotWriter) PublishSnapshotPayload(ctx context.Context, payload *datapb.SnapshotMetaKVPayload) (string, error) {
	if w == nil || w.chunkManager == nil {
		return "", merr.WrapErrServiceInternalMsg("snapshot chunk manager cannot be nil")
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	metadata, manifestDir, _, err := validateSnapshotInlinePayload(payload, w.chunkManager.RootPath())
	if err != nil {
		return "", err
	}
	for _, manifest := range payload.GetManifests() {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		key := GetSegmentManifestPath(manifestDir, manifest.GetSegmentId())
		// Skip already-published immutable manifests on retry so large multi-Avro
		// materializations make forward progress instead of restarting from key 0.
		if exists, existErr := w.chunkManager.Exist(ctx, key); existErr == nil && exists {
			continue
		}
		if err := writeAndConfirmPayloadObject(ctx, w.chunkManager, key, manifest.GetAvroBytes()); err != nil {
			return "", merr.Wrapf(err, "failed to publish snapshot manifest %q", key)
		}
	}
	metadataPath := metadata.GetSnapshotInfo().GetS3Location()
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if err := writeAndConfirmPayloadObject(ctx, w.chunkManager, metadataPath, payload.GetMetadataJson()); err != nil {
		return "", merr.Wrapf(err, "failed to publish snapshot metadata %q", metadataPath)
	}
	return metadataPath, nil
}

func writeAndConfirmPayloadObject(ctx context.Context, cm interface {
	Write(context.Context, string, []byte) error
	Read(context.Context, string) ([]byte, error)
}, key string, expected []byte,
) error {
	writeErr := cm.Write(ctx, key, expected)
	if writeErr == nil {
		return nil
	}
	actual, readErr := cm.Read(ctx, key)
	if readErr == nil && bytes.Equal(actual, expected) {
		return nil
	}
	if readErr != nil {
		return merr.Wrapf(writeErr, "write failed and readback failed: %v", readErr)
	}
	return merr.Wrap(writeErr, "write failed and readback bytes did not match")
}

func validateSnapshotInlinePayload(payload *datapb.SnapshotMetaKVPayload, rootPath string) (
	*datapb.SnapshotMetadata, string, map[string][]byte, error,
) {
	if payload == nil {
		return nil, "", nil, merr.WrapErrDataIntegrityMsg("snapshot payload cannot be nil")
	}
	if v := payload.GetFormatVersion(); v < int32(snapshotio.SelfDescribingManifestVersion) || v > int32(SnapshotFormatVersion) {
		return nil, "", nil, merr.WrapErrDataIntegrityMsg("unsupported snapshot payload format version %d", v)
	}
	metadata, err := snapshotio.ParseSnapshotMetadata(payload.GetMetadataJson())
	if err != nil {
		return nil, "", nil, err
	}
	if metadata.GetFormatVersion() != payload.GetFormatVersion() {
		return nil, "", nil, merr.WrapErrDataIntegrityMsg("snapshot metadata format version %d does not match payload format version %d", metadata.GetFormatVersion(), payload.GetFormatVersion())
	}
	info := metadata.GetSnapshotInfo()
	if info == nil || metadata.GetCollection() == nil {
		return nil, "", nil, merr.WrapErrDataIntegrityMsg("snapshot payload metadata requires snapshot info and collection")
	}
	collectionID, snapshotID := info.GetCollectionId(), info.GetId()
	if collectionID <= 0 || snapshotID <= 0 {
		return nil, "", nil, merr.WrapErrDataIntegrityMsg("invalid snapshot payload identity: collection=%d snapshot=%d", collectionID, snapshotID)
	}
	manifestDir, expectedMetadataPath := GetSnapshotPaths(rootPath, collectionID, snapshotID)
	if info.GetS3Location() != expectedMetadataPath {
		return nil, "", nil, merr.WrapErrDataIntegrityMsg("snapshot payload metadata path %q does not match identity path %q", info.GetS3Location(), expectedMetadataPath)
	}
	if !slices.Equal(payload.GetSegmentIds(), metadata.GetSegmentIds()) || !slices.Equal(payload.GetBuildIds(), metadata.GetBuildIds()) {
		return nil, "", nil, merr.WrapErrDataIntegrityMsg("snapshot payload reference IDs do not match metadata")
	}
	if len(payload.GetManifests()) != len(metadata.GetManifestList()) {
		return nil, "", nil, merr.WrapErrDataIntegrityMsg("snapshot payload has %d manifests for %d metadata paths", len(payload.GetManifests()), len(metadata.GetManifestList()))
	}
	segmentIDs := make(map[int64]struct{}, len(metadata.GetSegmentIds()))
	for _, id := range metadata.GetSegmentIds() {
		segmentIDs[id] = struct{}{}
	}
	manifestByPath := make(map[string][]byte, len(payload.GetManifests()))
	for _, manifest := range payload.GetManifests() {
		if manifest == nil || manifest.GetSegmentId() <= 0 || len(manifest.GetAvroBytes()) == 0 {
			return nil, "", nil, merr.WrapErrDataIntegrityMsg("snapshot payload contains an invalid Avro manifest")
		}
		id := manifest.GetSegmentId()
		if _, ok := segmentIDs[id]; !ok {
			return nil, "", nil, merr.WrapErrDataIntegrityMsg("snapshot manifest segment %d is absent from segment IDs", id)
		}
		path := GetSegmentManifestPath(manifestDir, id)
		if _, ok := manifestByPath[path]; ok {
			return nil, "", nil, merr.WrapErrDataIntegrityMsg("snapshot payload contains duplicate manifest for segment %d", id)
		}
		manifestByPath[path] = manifest.GetAvroBytes()
	}
	seenPaths := make(map[string]struct{}, len(metadata.GetManifestList()))
	for _, manifestPath := range metadata.GetManifestList() {
		if _, ok := manifestByPath[manifestPath]; !ok {
			return nil, "", nil, merr.WrapErrDataIntegrityMsg("snapshot metadata manifest path %q has no matching payload Avro", manifestPath)
		}
		if _, ok := seenPaths[manifestPath]; ok {
			return nil, "", nil, merr.WrapErrDataIntegrityMsg("snapshot metadata contains duplicate manifest path %q", manifestPath)
		}
		seenPaths[manifestPath] = struct{}{}
	}
	return metadata, manifestDir, manifestByPath, nil
}

// CollectSnapshotReferenceIDs extracts the snapshot's segment IDs and
// deduplicated, sorted build IDs referenced by vector, text, and JSON indexes.
func CollectSnapshotReferenceIDs(snapshot *SnapshotData) (segmentIDs, buildIDs []int64) {
	if snapshot == nil {
		return nil, nil
	}
	segmentIDs = make([]int64, 0, len(snapshot.Segments))
	buildSet := make(map[int64]struct{}, len(snapshot.BuildIDs))
	for _, buildID := range snapshot.BuildIDs {
		buildSet[buildID] = struct{}{}
	}
	for _, segment := range snapshot.Segments {
		segmentIDs = append(segmentIDs, segment.GetSegmentId())
		for _, indexFile := range segment.GetIndexFiles() {
			buildSet[indexFile.GetBuildID()] = struct{}{}
		}
		for _, textIndex := range segment.GetTextIndexFiles() {
			if textIndex.GetBuildID() != 0 {
				buildSet[textIndex.GetBuildID()] = struct{}{}
			}
		}
		for _, jsonIndex := range segment.GetJsonKeyIndexFiles() {
			if jsonIndex.GetBuildID() != 0 {
				buildSet[jsonIndex.GetBuildID()] = struct{}{}
			}
		}
	}
	buildIDs = make([]int64, 0, len(buildSet))
	for buildID := range buildSet {
		buildIDs = append(buildIDs, buildID)
	}
	sort.Slice(buildIDs, func(i, j int) bool { return buildIDs[i] < buildIDs[j] })
	return segmentIDs, buildIDs
}

func snapshotPayloadReferenceIDs(snapshot *SnapshotData, maxBytes int64) ([]int64, []int64, bool) {
	if int64(len(snapshot.Segments)) > maxBytes {
		return nil, nil, false
	}
	// Fast path: SaveSnapshot already computed and sorted SegmentIDs/BuildIDs once.
	if len(snapshot.SegmentIDs) == len(snapshot.Segments) && snapshot.BuildIDs != nil {
		if int64(len(snapshot.SegmentIDs)+len(snapshot.BuildIDs)) > maxBytes {
			return nil, nil, false
		}
		return snapshot.SegmentIDs, snapshot.BuildIDs, true
	}
	segmentIDs, buildIDs := CollectSnapshotReferenceIDs(snapshot)
	if int64(len(segmentIDs)+len(buildIDs)) > maxBytes {
		return nil, nil, false
	}
	return segmentIDs, buildIDs, true
}

func snapshotInfoPayloadView(source *datapb.SnapshotInfo, metadataPath string) *datapb.SnapshotInfo {
	view := proto.Clone(source).(*datapb.SnapshotInfo)
	view.S3Location = metadataPath
	clearSnapshotCatalogFields(view)
	return view
}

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

package importutilv2

import (
	"context"
	"math"
	"sort"
	"strconv"
	"strings"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/parameterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// SnapshotExpandOptions controls shared snapshot expansion behavior across V2
// (catalog-embedded, 256 KiB ceiling) and V3 (object-storage plan, parallel
// manifest reads with per-segment sizing).
type SnapshotExpandOptions struct {
	// MaxPlanBytes enforces an upper bound on the expanded file/L0 descriptors.
	// Zero disables the catalog-oriented byte cap (used when V3 persists the
	// expanded plan to object storage).
	MaxPlanBytes int
	// ManifestReadPermits bounds concurrent Avro manifest reads via
	// SnapshotReader.WithManifestReadPermits. Values <= 1 read sequentially.
	ManifestReadPermits int
	// LoadMetadata allows ExpandSnapshotImportSource to read metadata.json via
	// the resolved source chunk manager when the caller passes metadata == nil.
	// Callers that expect pre-parsed metadata (V2 Pending preparation) leave
	// this false so a nil metadata fails immediately without storage I/O.
	LoadMetadata bool
	// IncludeSizes extracts per-segment packing/decoded byte hints and row
	// counts from the expanded SegmentDescriptions.
	IncludeSizes bool
	// StorageConfig is passed to ResolveSnapshotImportStorage and only used for
	// the rare legacy fallback that reads a manifest's fragment list when a
	// StorageV3 segment carries neither size statistics nor row counts.
	StorageConfig *indexpb.StorageConfig
}

// SnapshotExpandedFile pairs one expanded segment ImportFile with its
// metadata-derived sizing hints.
type SnapshotExpandedFile struct {
	File         *internalpb.ImportFile
	PackingBytes int64
	DecodedBytes int64
	NumRows      int64
}

// SnapshotExpandResult is the complete, deterministic expansion output for one
// snapshot import job.
type SnapshotExpandResult struct {
	Files     []SnapshotExpandedFile
	Options   Options
	L0Sources []*internalpb.SnapshotImportL0Source
}

// ReadSnapshotImportMetadata reopens the exact snapshot metadata reference
// captured at job admission.
func ReadSnapshotImportMetadata(ctx context.Context, cm storage.ChunkManager, options Options) (*datapb.SnapshotMetadata, error) {
	uri, _ := funcutil.GetAttrByKeyFromRepeatedKV(SnapshotSourceURI, options)
	if !HasExternalSource(options) {
		if err := snapshotstorage.ValidateInstanceSnapshotImportURI(snapshotstorage.InstanceConfigFromParamtable(paramtable.Get()), uri); err != nil {
			return nil, err
		}
	}
	resolvedCM, _, err := ResolveSnapshotImportStorage(ctx, cm, nil, uri, options)
	if err != nil {
		return nil, err
	}
	return snapshotstorage.NewSnapshotReader(resolvedCM).ReadMetadata(ctx, uri)
}

// ExpandSnapshotImportSource converts parsed snapshot metadata into one
// deterministic ImportFile per data segment plus deduplicated L0 inventories.
// Caller-owned options are never modified.
func ExpandSnapshotImportSource(
	ctx context.Context,
	targetPartitionIDs []int64,
	cm storage.ChunkManager,
	targetSchema *schemapb.CollectionSchema,
	metadataURI string,
	options Options,
	metadata *datapb.SnapshotMetadata,
	expandOpts SnapshotExpandOptions,
) (*SnapshotExpandResult, error) {
	if err := ValidateImportSourceOptions(options); err != nil {
		return nil, err
	}
	// An empty map means the job cuts at its single end_ts.
	pchannelEndTS, err := GetSnapshotPChannelEndTs(options)
	if err != nil {
		return nil, err
	}
	if cm == nil {
		return nil, merr.WrapErrServiceInternalMsg("chunk manager cannot be nil")
	}
	if metadata == nil && !expandOpts.LoadMetadata {
		return nil, merr.WrapErrDataIntegrityMsg("snapshot metadata is missing")
	}

	metadataPath := strings.TrimSpace(metadataURI)
	bucket, _, _, err := snapshotstorage.ParseForeignURI(metadataPath)
	if err != nil {
		return nil, err
	}
	if HasExternalSource(options) {
		if bucket == "" {
			return nil, merr.WrapErrParameterInvalidMsg("snapshot-source import with external_spec requires a complete metadata URI; bare object keys are not supported")
		}
	} else {
		if err := snapshotstorage.ValidateInstanceSnapshotImportURI(snapshotstorage.InstanceConfigFromParamtable(paramtable.Get()), metadataPath); err != nil {
			return nil, err
		}
	}
	sourceCM, sourceCfg, err := ResolveSnapshotImportStorage(ctx, cm, expandOpts.StorageConfig, metadataPath, options)
	if err != nil {
		return nil, err
	}
	if err := snapshotstorage.ValidateSnapshotObjectPathForBucket(sourceCM, "snapshot_source", metadataPath, ""); err != nil {
		return nil, err
	}
	var readerOpts []snapshotstorage.SnapshotReaderOption
	if expandOpts.ManifestReadPermits > 1 {
		readerOpts = append(readerOpts, snapshotstorage.WithManifestReadPermits(make(chan struct{}, expandOpts.ManifestReadPermits)))
	}
	reader := snapshotstorage.NewSnapshotReader(sourceCM, readerOpts...)
	if metadata == nil {
		metadata, err = reader.ReadMetadata(ctx, metadataPath)
		if err != nil {
			if !merr.IsMilvusError(err) && !merr.IsCanceledOrTimeout(err) {
				err = storage.ToMilvusIoError(metadataPath, err)
			}
			return nil, merr.Wrap(err, "failed to read snapshot import metadata")
		}
	}
	snapshot, err := reader.ReadSnapshotFromMetadata(ctx, metadataPath, metadata, true)
	if err != nil {
		if !merr.IsMilvusError(err) && !merr.IsCanceledOrTimeout(err) {
			err = storage.ToMilvusIoError(metadataPath, err)
		}
		return nil, merr.Wrap(err, "failed to read snapshot import source")
	}
	if snapshot == nil {
		return nil, merr.WrapErrImportSysFailed("snapshot reader returned no data")
	}
	if err := snapshotstorage.RebaseBareImportSelfContainedSnapshot(metadataPath, metadata.GetSnapshotInfo().GetS3Location(), snapshot); err != nil {
		return nil, err
	}
	if err := snapshotstorage.ValidateSnapshotMetadataLocation(metadataPath, snapshot.SnapshotInfo); err != nil {
		return nil, err
	}
	if snapshot.Layout != datapb.SnapshotLayout_SnapshotLayoutReferenced &&
		snapshot.Layout != datapb.SnapshotLayout_SnapshotLayoutSelfContained {
		return nil, merr.WrapErrImportFailedMsg("unsupported snapshot layout: %s", snapshot.Layout.String())
	}
	options, err = PrepareSnapshotImportOptions(targetSchema, snapshot.Collection.GetSchema(), options)
	if err != nil {
		return nil, err
	}
	partitionMapping, err := ResolveSnapshotPartitionMapping(snapshot.Collection.GetPartitions(), targetPartitionIDs, targetSchema, options)
	if err != nil {
		return nil, err
	}

	manifestBySegment := snapshot.SegmentManifestPaths

	segments := make([]*datapb.SegmentDescription, 0)
	for _, segment := range snapshot.Segments {
		if segment == nil {
			return nil, merr.WrapErrImportFailed("snapshot contains a nil segment")
		}
		if segment.GetSegmentLevel() != datapb.SegmentLevel_L0 {
			if partitionMapping != nil && partitionMapping[segment.GetPartitionId()] == 0 {
				return nil, merr.WrapErrImportFailedMsg("snapshot segment %d belongs to an unknown source partition %d", segment.GetSegmentId(), segment.GetPartitionId())
			}
			segments = append(segments, segment)
		}
	}
	if len(segments) == 0 {
		return nil, merr.WrapErrImportFailedMsg("snapshot contains no data segments")
	}
	sort.Slice(segments, func(i, j int) bool {
		return segments[i].GetSegmentId() < segments[j].GetSegmentId()
	})
	if err := ValidateSnapshotPChannelEndTS(pchannelEndTS, segments); err != nil {
		return nil, err
	}
	maxFiles := paramtable.Get().DataCoordCfg.MaxFilesPerImportReq.GetAsInt()
	if len(segments) > maxFiles {
		return nil, merr.WrapErrImportFailedMsg("The max number of import files should not exceed %d, but got %d",
			maxFiles, len(segments))
	}

	hasV2 := false
	seenManifests := make(map[string]struct{}, len(segments))
	result := make([]*internalpb.ImportFile, 0, len(segments))
	for _, segment := range segments {
		if segment.GetStorageVersion() == storage.StorageV2 {
			hasV2 = true
			manifestPath := manifestBySegment[segment.GetSegmentId()]
			if manifestPath == "" {
				return nil, merr.WrapErrDataIntegrityMsg("missing Avro manifest for StorageV2 segment %d", segment.GetSegmentId())
			}
			ref := &internalpb.SnapshotImportV2Reference{
				SegmentId:             segment.GetSegmentId(),
				SnapshotManifestPath:  manifestPath,
				SnapshotFormatVersion: metadata.GetFormatVersion(),
			}
			if snapshot.Layout == datapb.SnapshotLayout_SnapshotLayoutSelfContained {
				if prefix, found := snapshotstorage.DeriveSnapshotRootPath(metadata.GetSnapshotInfo().GetS3Location()); found {
					ref.OriginalKeyPrefix = &prefix
				}
			}
			result = append(result, &internalpb.ImportFile{SnapshotSource: &internalpb.SnapshotImportSource{V2Reference: ref}})
			continue
		}
		if segment.GetStorageVersion() != storage.StorageV3 {
			return nil, merr.WrapErrOperationNotSupportedMsg(
				"snapshot-source import only supports StorageV2 and StorageV3 segments, segment %d uses storage version %d",
				segment.GetSegmentId(), segment.GetStorageVersion(),
			)
		}
		manifestPath := segment.GetManifestPath()
		if manifestPath == "" {
			return nil, merr.WrapErrImportFailedMsg(
				"StorageV3 segment %d has no manifest path", segment.GetSegmentId(),
			)
		}
		_, version, err := packed.UnmarshalManifestPath(manifestPath)
		if err != nil {
			return nil, merr.WrapErrImportFailedMsg(
				"invalid manifest path for StorageV3 segment %d: %s", segment.GetSegmentId(), err,
			)
		}
		if version == packed.ManifestLatest {
			return nil, merr.WrapErrImportFailedMsg(
				"snapshot segment %d must reference an exact manifest version", segment.GetSegmentId(),
			)
		}
		if _, ok := seenManifests[manifestPath]; ok {
			return nil, merr.WrapErrImportFailedMsg(
				"snapshot source contains duplicate manifest for segment %d", segment.GetSegmentId(),
			)
		}
		seenManifests[manifestPath] = struct{}{}
		result = append(result, &internalpb.ImportFile{Paths: []string{manifestPath}})
	}
	applicable, err := SnapshotImportL0Segments(snapshot.Segments, segments)
	if err != nil {
		return nil, err
	}
	validationSegments := append([]*datapb.SegmentDescription(nil), segments...)
	validationSegments = append(validationSegments, applicable...)
	refs := make([]snapshotstorage.SnapshotFileRef, 0, len(validationSegments))
	for _, segment := range validationSegments {
		if segment.GetManifestPath() == "" {
			continue
		}
		base := segment.GetManifestPath()
		// V2 also permits a plain manifest object key in snapshot metadata.
		if segment.GetStorageVersion() != storage.StorageV2 || strings.HasPrefix(strings.TrimSpace(base), "{") {
			base, _, err = packed.UnmarshalManifestPath(base)
			if err != nil {
				return nil, err
			}
		}
		refs = append(refs, snapshotstorage.SnapshotFileRef{Path: base, NormalizedPath: snapshotstorage.NormalizeSnapshotObjectPath(base)})
	}
	if err := snapshotstorage.ValidateSnapshotImportPaths(metadataPath, snapshot, refs); err != nil {
		return nil, err
	}
	needsSourceContext := hasV2 || len(applicable) != 0
	for _, segment := range segments {
		needsSourceContext = needsSourceContext || segment.GetCommitTimestamp() != 0
	}
	// Per-PChannel end bounds need each file's source channel even when the
	// collection has no deletes to bind.
	withSourceScope := len(pchannelEndTS) != 0
	var l0Sources []*internalpb.SnapshotImportL0Source
	if needsSourceContext || withSourceScope {
		l0Sources, err = AttachSnapshotImportSources(ctx, sourceCM, metadataPath, snapshot, segments, applicable, result, withSourceScope, expandOpts.MaxPlanBytes)
		if err != nil {
			return nil, err
		}
	}
	// Encode the complete job-wide capabilities once, after attaching source context.
	external := HasExternalSource(options)
	if needsSourceContext || external || partitionMapping != nil || withSourceScope {
		version := EncodeSnapshotSourceVersion(SnapshotSourceCapabilities{
			ExternalStorage:  external,
			PartitionMapping: partitionMapping != nil,
			SharedL0:         len(l0Sources) != 0,
			V2Reference:      hasV2,
			Bounded:          withSourceScope,
		})
		for i, file := range result {
			if file.SnapshotSource == nil {
				file.SnapshotSource = &internalpb.SnapshotImportSource{ManifestPath: file.GetPaths()[0]}
			}
			// Preserve the commit timestamp and source scope attached above.
			file.SnapshotSource.Version = version
			if partitionMapping != nil {
				file.SnapshotSource.TargetPartitionId = partitionMapping[segments[i].GetPartitionId()]
			}
			file.Paths = nil
		}
	}

	expanded := make([]SnapshotExpandedFile, len(result))
	sourceSchema := snapshot.Collection.GetSchema()
	for i, file := range result {
		entry := SnapshotExpandedFile{File: file}
		if expandOpts.IncludeSizes {
			entry.PackingBytes, entry.DecodedBytes, entry.NumRows = EstimateSnapshotSegmentSize(
				ctx, sourceCM, sourceCfg, sourceSchema, segments[i],
			)
		}
		expanded[i] = entry
	}
	return &SnapshotExpandResult{
		Files:     expanded,
		Options:   options,
		L0Sources: l0Sources,
	}, nil
}

// EstimateSnapshotSegmentSize derives BFD packing size and optional decoded
// size directly from SegmentDescription metadata without scanning row data or
// reading deltalogs. Only legacy StorageV3 segments that carry neither size
// statistics nor row counts fall back to object-store HEAD sizing.
func EstimateSnapshotSegmentSize(
	ctx context.Context,
	sourceCM storage.ChunkManager,
	sourceCfg *indexpb.StorageConfig,
	sourceSchema *schemapb.CollectionSchema,
	segment *datapb.SegmentDescription,
) (packingBytes, decodedBytes, numRows int64) {
	if segment == nil {
		return 0, 0, 0
	}
	numRows = max(segment.GetNumOfRows(), 0)

	if logical := sumFieldLogicalSizes(segment.GetFieldLogicalSizes()); logical > 0 {
		return logical, logical, numRows
	}
	if stats := segment.GetStats(); stats != nil {
		if logical := sumFieldLogicalSizes(stats.GetFieldLogicalSizes()); logical > 0 {
			return logical, logical, numRows
		}
		if insertSize := stats.GetInsertBinlogSize(); insertSize > 0 {
			return insertSize, insertSize, numRows
		}
	}
	if memBytes, logBytes := sumFieldBinlogSizes(segment.GetBinlogs()); memBytes > 0 {
		return memBytes, memBytes, numRows
	} else if logBytes > 0 {
		return logBytes, 0, numRows
	}
	if numRows > 0 && sourceSchema != nil {
		if width, err := typeutil.EstimateSizePerRecord(sourceSchema); err == nil && width > 0 {
			return saturatingMulInt64(numRows, int64(width)), 0, numRows
		}
	}
	// Legacy StorageV3 segment without stats or row count: fall back to sizing
	// manifest fragment objects (best-effort HEAD only, never decrypts payloads).
	if segment.GetStorageVersion() == storage.StorageV3 && segment.GetManifestPath() != "" && sourceCM != nil {
		if fragments, err := packed.ReadFragmentsFromManifest(segment.GetManifestPath(), sourceCfg, nil); err == nil && len(fragments) > 0 {
			paths := make([]string, 0, len(fragments))
			seen := make(map[string]struct{}, len(fragments))
			for _, f := range fragments {
				if p := strings.TrimSpace(f.FilePath); p != "" {
					p = snapshotstorage.NormalizeSnapshotObjectPath(p)
					if _, ok := seen[p]; !ok {
						seen[p] = struct{}{}
						paths = append(paths, p)
					}
				}
			}
			if size, err := storage.GetFilesSize(ctx, paths, sourceCM); err == nil && size > 0 {
				return size, 0, numRows
			}
		}
	}
	return 0, 0, numRows
}

func sumFieldLogicalSizes(fls *datapb.FieldLogicalSizes) int64 {
	if fls == nil || len(fls.GetFields()) == 0 {
		return 0
	}
	var total, remainingBits int64
	for _, field := range fls.GetFields() {
		if field == nil {
			continue
		}
		payload := int64(min(field.GetPayloadBytes(), uint64(math.MaxInt64)))
		validityBytes := int64(min(field.GetValidityBits()/8, uint64(math.MaxInt64)))
		total = saturatingAddInt64(total, payload)
		total = saturatingAddInt64(total, validityBytes)
		remainingBits += int64(field.GetValidityBits() % 8)
	}
	if remainingBits > 0 {
		total = saturatingAddInt64(total, (remainingBits+7)/8)
	}
	return total
}

func sumFieldBinlogSizes(fieldBinlogs []*datapb.FieldBinlog) (memorySize, logSize int64) {
	allHaveMem := len(fieldBinlogs) > 0
	for _, group := range fieldBinlogs {
		for _, b := range group.GetBinlogs() {
			if b.GetMemorySize() <= 0 {
				allHaveMem = false
			} else {
				memorySize = saturatingAddInt64(memorySize, b.GetMemorySize())
			}
			if b.GetLogSize() > 0 {
				logSize = saturatingAddInt64(logSize, b.GetLogSize())
			}
		}
	}
	if !allHaveMem {
		memorySize = 0
	}
	return memorySize, logSize
}

func saturatingAddInt64(a, b int64) int64 {
	if b > 0 && a > math.MaxInt64-b {
		return math.MaxInt64
	}
	return a + b
}

func saturatingMulInt64(a, b int64) int64 {
	if a <= 0 || b <= 0 {
		return 0
	}
	if a > math.MaxInt64/b {
		return math.MaxInt64
	}
	return a * b
}

// ResolveSnapshotPartitionMapping resolves source partition names to validated
// target partition IDs.
func ResolveSnapshotPartitionMapping(sourcePartitions map[string]int64, targetIDs []int64,
	schema *schemapb.CollectionSchema, options Options,
) (map[int64]int64, error) {
	mapping, err := GetPartitionMapping(options)
	if err != nil || mapping == nil {
		return nil, err
	}
	if typeutil.HasPartitionKey(schema) {
		return nil, merr.WrapErrImportFailedMsg("partition_mapping does not support a partition-key target collection")
	}
	if len(mapping) != len(sourcePartitions) {
		return nil, merr.WrapErrImportFailedMsg("partition_mapping must cover every source snapshot partition")
	}
	names := PartitionMappingTargets(mapping)
	if len(names) != len(targetIDs) {
		return nil, merr.WrapErrServiceInternalMsg("partition_mapping target IDs do not match Proxy's resolved destinations")
	}
	targets := make(map[string]int64, len(names))
	for i := 0; i < len(names) && i < len(targetIDs); i++ {
		if targetIDs[i] <= 0 {
			return nil, merr.WrapErrServiceInternalMsg("partition_mapping contains an invalid resolved target ID")
		}
		targets[names[i]] = targetIDs[i]
	}
	result := make(map[int64]int64, len(mapping))
	for source, target := range mapping {
		id, ok := sourcePartitions[source]
		if !ok {
			return nil, merr.WrapErrImportFailedMsg("partition_mapping source partition %s does not exist in the snapshot", source)
		}
		if id <= 0 || result[id] != 0 {
			return nil, merr.WrapErrImportFailedMsg("snapshot contains invalid or duplicate source partition IDs")
		}
		result[id] = targets[target]
	}
	return result, nil
}

// SnapshotImportL0Segments matches L0 segments against original source
// partitions/channels, including collection-wide deletes.
func SnapshotImportL0Segments(all, data []*datapb.SegmentDescription) ([]*datapb.SegmentDescription, error) {
	var result []*datapb.SegmentDescription
	for _, delta := range all {
		if delta.GetSegmentLevel() != datapb.SegmentLevel_L0 {
			continue
		}
		for _, segment := range data {
			if delta.GetPartitionId() != common.AllPartitionsID && delta.GetPartitionId() != segment.GetPartitionId() {
				continue
			}
			if delta.GetChannelName() == "" || segment.GetChannelName() == "" {
				return nil, merr.WrapErrImportFailedMsg("snapshot L0 matching requires source channel identity")
			}
			if delta.GetChannelName() != segment.GetChannelName() {
				continue
			}
			switch delta.GetStorageVersion() {
			case storage.StorageV1, storage.StorageV2:
			case storage.StorageV3:
				base, version, err := packed.UnmarshalManifestPath(delta.GetManifestPath())
				if err != nil || base == "" || version == packed.ManifestLatest {
					return nil, merr.WrapErrImportFailedMsg("snapshot L0 requires an exact manifest")
				}
			default:
				return nil, merr.WrapErrOperationNotSupportedMsg("unsupported snapshot L0 storage version %d", delta.GetStorageVersion())
			}
			result = append(result, delta)
			break
		}
	}
	return result, nil
}

// ValidateSnapshotPChannelEndTS refuses a cut that does not name the channel of
// every data segment.
func ValidateSnapshotPChannelEndTS(bounds map[string]uint64, segments []*datapb.SegmentDescription) error {
	if len(bounds) == 0 {
		return nil
	}
	for _, segment := range segments {
		channel := segment.GetChannelName()
		if strings.TrimSpace(channel) == "" {
			return merr.WrapErrImportFailedMsg(
				"snapshot segment %d carries no source channel for the per-PChannel end bounds", segment.GetSegmentId())
		}
		if _, ok := SnapshotPChannelEnd(bounds, channel); !ok {
			return merr.WrapErrImportFailedMsg(
				"snapshot end bounds do not cover source channel %s of segment %d", channel, segment.GetSegmentId())
		}
	}
	return nil
}

// AttachSnapshotImportSources attaches per-segment timestamp/scope context and
// deduplicates L0 paths once per source scope. When maxPlanBytes > 0, it
// enforces the incremental plan size ceiling (used by catalog-embedded V2).
func AttachSnapshotImportSources(ctx context.Context, cm storage.ChunkManager, metadataPath string,
	snapshot *snapshotstorage.SnapshotData, data, deltas []*datapb.SegmentDescription, files []*internalpb.ImportFile,
	withSourceScope bool, maxPlanBytes int,
) ([]*internalpb.SnapshotImportL0Source, error) {
	type scope struct {
		channel     string
		partitionID int64
	}
	groups := make(map[scope]*internalpb.SnapshotImportL0Source)
	seen := make(map[scope]map[string]bool)
	planSize := 0
	groupFor := func(channel string, partitionID int64) *internalpb.SnapshotImportL0Source {
		key := scope{channel, partitionID}
		if group := groups[key]; group != nil {
			return group
		}
		group := &internalpb.SnapshotImportL0Source{SourceChannel: channel, SourcePartitionId: partitionID}
		groups[key] = group
		seen[key] = make(map[string]bool)
		planSize += proto.Size(group) + 16
		return group
	}
	for i, segment := range data {
		source := files[i].GetSnapshotSource()
		if source == nil {
			source = &internalpb.SnapshotImportSource{ManifestPath: segment.GetManifestPath()}
		}
		source.SourceCommitTimestamp = segment.GetCommitTimestamp()
		if len(deltas) != 0 || withSourceScope {
			source.SourceChannel = segment.GetChannelName()
			source.SourcePartitionId = segment.GetPartitionId()
		}
		if len(deltas) != 0 {
			groupFor(source.SourceChannel, source.SourcePartitionId)
		}
		files[i].SnapshotSource = source
		files[i].Paths = nil // Old workers must not ignore timestamp/delete semantics.
		planSize += proto.Size(files[i]) + 16
		if maxPlanBytes > 0 && planSize > maxPlanBytes {
			return nil, merr.WrapErrImportFailedMsg("snapshot source plan exceeds 256 KiB")
		}
	}
	kinds := make(map[string]bool)
	pathBoundary := &snapshotstorage.SnapshotData{Layout: snapshot.Layout}
	for _, delta := range deltas {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		group := groupFor(delta.GetChannelName(), delta.GetPartitionId())
		groupSeen := seen[scope{delta.GetChannelName(), delta.GetPartitionId()}]
		packedDelta := delta.GetStorageVersion() == storage.StorageV3
		var paths []string
		if packedDelta {
			base, version, err := packed.UnmarshalManifestPath(delta.GetManifestPath())
			if err != nil || base == "" || version == packed.ManifestLatest {
				return nil, merr.WrapErrDataIntegrityMsg("snapshot L0 requires an exact manifest version")
			}
			paths = []string{delta.GetManifestPath()}
		} else {
			for _, field := range delta.GetDeltalogs() {
				for _, log := range field.GetBinlogs() {
					// A legacy zero count does not imply an empty object.
					if strings.TrimSpace(log.GetLogPath()) == "" {
						return nil, merr.WrapErrDataIntegrityMsg("snapshot L0 deltalog has no object path")
					}
					paths = append(paths, log.GetLogPath())
				}
			}
		}
		for _, p := range paths {
			objectPath := p
			if packedDelta {
				objectPath, _, _ = packed.UnmarshalManifestPath(p)
			}
			if err := snapshotstorage.ValidateSnapshotObjectPathForBucket(cm, "snapshot L0", objectPath, ""); err != nil {
				return nil, err
			}
			if err := snapshotstorage.ValidateSnapshotImportPaths(metadataPath, pathBoundary, []snapshotstorage.SnapshotFileRef{{
				Path: objectPath, NormalizedPath: snapshotstorage.NormalizeSnapshotObjectPath(objectPath), Type: snapshotstorage.SnapshotFileTypeDeltaBinlog,
			}}); err != nil {
				return nil, err
			}
			if packedDelta {
				_, version, _ := packed.UnmarshalManifestPath(p)
				p = packed.MarshalManifestPath(snapshotstorage.NormalizeSnapshotObjectPath(objectPath), version)
			} else {
				p = snapshotstorage.NormalizeSnapshotObjectPath(p)
			}
			if previous, ok := kinds[p]; ok && previous != packedDelta {
				return nil, merr.WrapErrDataIntegrityMsg("snapshot delete object has conflicting decoder contracts")
			}
			kinds[p] = packedDelta
			if _, ok := groupSeen[p]; ok {
				continue
			}
			planSize += len(p) + 16
			if maxPlanBytes > 0 && planSize > maxPlanBytes {
				return nil, merr.WrapErrImportFailedMsg("snapshot source plan exceeds 256 KiB")
			}
			groupSeen[p] = packedDelta
			if packedDelta {
				group.ManifestL0Paths = append(group.ManifestL0Paths, p)
			} else {
				group.LegacyL0Deltalogs = append(group.LegacyL0Deltalogs, p)
			}
		}
	}
	sources := make([]*internalpb.SnapshotImportL0Source, 0, len(groups))
	for _, group := range groups {
		sort.Strings(group.LegacyL0Deltalogs)
		sort.Strings(group.ManifestL0Paths)
		sources = append(sources, group)
	}
	sort.Slice(sources, func(i, j int) bool {
		if sources[i].SourceChannel != sources[j].SourceChannel {
			return sources[i].SourceChannel < sources[j].SourceChannel
		}
		return sources[i].SourcePartitionId < sources[j].SourcePartitionId
	})
	return sources, nil
}

// PrepareSnapshotImportOptions applies schema admission and source-key
// normalization at both RPC admission and expansion time.
func PrepareSnapshotImportOptions(target, source *schemapb.CollectionSchema, options Options) (Options, error) {
	if source == nil {
		return nil, merr.WrapErrImportFailedMsg("snapshot source schema is missing")
	}
	if typeutil.IsExternalCollection(source) || source.GetExternalSource() != "" || source.GetExternalSpec() != "" {
		return nil, merr.WrapErrOperationNotSupportedMsg("external collection snapshots cannot be used as import sources")
	}
	options, err := normalizeSnapshotImportEncryption(source, options)
	if err != nil {
		return nil, err
	}
	if target == nil {
		return nil, merr.WrapErrImportSysFailed("target collection schema is missing")
	}
	if typeutil.IsExternalCollection(target) ||
		target.GetExternalSource() != "" ||
		target.GetExternalSpec() != "" {
		return nil, merr.WrapErrOperationNotSupportedMsg(
			"snapshot-source import does not support an external target collection",
		)
	}
	if err := validateSnapshotSchema(target, source); err != nil {
		return nil, err
	}
	return options, nil
}

func normalizeSnapshotImportEncryption(sourceSchema *schemapb.CollectionSchema, options Options) (Options, error) {
	var (
		sourceEzID int64
		encrypted  bool
	)
	for _, property := range sourceSchema.GetProperties() {
		if property.GetKey() != common.EncryptionEzIDKey {
			continue
		}
		parsed, err := strconv.ParseInt(property.GetValue(), 10, 64)
		if err != nil {
			return nil, merr.WrapErrImportFailedMsg(
				"snapshot source has an invalid %s property", common.EncryptionEzIDKey,
			)
		}
		sourceEzID = parsed
		encrypted = true
		break
	}

	if !encrypted {
		normalized := make(Options, 0, len(options))
		for _, option := range options {
			if option.GetKey() != EZK {
				normalized = append(normalized, option)
			}
		}
		return normalized, nil
	}
	importEzk, _ := GetEZK(options)
	if importEzk == "" {
		return nil, merr.WrapErrImportFailedMsg(
			"CMEK-protected snapshot-source import requires ezk",
		)
	}

	importEzID, err := hookutil.GetEzIDByImportEzk(importEzk)
	if err != nil {
		return nil, merr.WrapErrImportFailedMsg("snapshot-source import received an invalid ezk")
	}
	if importEzID != sourceEzID {
		return nil, merr.WrapErrImportFailedMsg(
			"snapshot-source ezk belongs to encryption zone %d, source requires zone %d",
			importEzID,
			sourceEzID,
		)
	}
	if typeutil.HasTextField(sourceSchema) {
		return nil, merr.WrapErrOperationNotSupportedMsg(
			"CMEK-protected snapshot-source import does not support TEXT/LOB fields",
		)
	}
	return options, nil
}

func validateSnapshotSchema(target, source *schemapb.CollectionSchema) error {
	sourceFields := make(map[int64]*schemapb.FieldSchema)
	for _, field := range typeutil.GetAllFieldSchemas(source) {
		sourceFields[field.GetFieldID()] = field
	}
	for _, field := range typeutil.GetAllFieldSchemas(target) {
		sourceField := sourceFields[field.GetFieldID()]
		if sourceField == nil {
			continue // Missing columns retain reader validation and default filling.
		}
		if sourceField.GetNullable() != field.GetNullable() {
			return merr.WrapErrImportFailedMsg(
				"nullable mismatch for field %s (ID %d): source %t, target %t",
				field.GetName(), field.GetFieldID(), sourceField.GetNullable(), field.GetNullable())
		}
		if sourceField.GetDataType() == schemapb.DataType_VarChar && field.GetDataType() == schemapb.DataType_VarChar {
			sourceLength, err := parameterutil.GetMaxLength(sourceField)
			if err != nil {
				return merr.Wrapf(err, "snapshot source field %s", sourceField.GetName())
			}
			targetLength, err := parameterutil.GetMaxLength(field)
			if err != nil {
				return merr.Wrapf(merr.WrapErrAsSysError(err), "snapshot target field %s", field.GetName())
			}
			if sourceLength > targetLength {
				return merr.WrapErrImportFailedMsg(
					"source max_length exceeds target for field %s (ID %d): source %d, target %d",
					field.GetName(), field.GetFieldID(), sourceLength, targetLength)
			}
			continue
		}
		if sourceField.GetDataType() != field.GetDataType() &&
			(typeutil.IsVectorType(sourceField.GetDataType()) || typeutil.IsVectorType(field.GetDataType())) {
			return merr.WrapErrImportFailedMsg(
				"vector data type mismatch for field %s (ID %d): source %s, target %s",
				field.GetName(), field.GetFieldID(), sourceField.GetDataType(), field.GetDataType())
		}
		if !typeutil.IsFixDimVectorType(field.GetDataType()) && !typeutil.IsVectorArrayType(field.GetDataType()) {
			continue
		}
		if typeutil.IsVectorArrayType(field.GetDataType()) && sourceField.GetElementType() != field.GetElementType() {
			return merr.WrapErrImportFailedMsg(
				"vector element type mismatch for field %s (ID %d): source %s, target %s",
				field.GetName(), field.GetFieldID(), sourceField.GetElementType(), field.GetElementType())
		}
		if typeutil.IsVectorArrayType(field.GetDataType()) && sourceField.GetElementNullable() != field.GetElementNullable() {
			return merr.WrapErrImportFailedMsg(
				"vector element nullable mismatch for field %s (ID %d): source %t, target %t",
				field.GetName(), field.GetFieldID(), sourceField.GetElementNullable(), field.GetElementNullable())
		}
		sourceDim, err := typeutil.GetDim(sourceField)
		if err != nil {
			return merr.Wrapf(err, "snapshot source field %s", sourceField.GetName())
		}
		targetDim, err := typeutil.GetDim(field)
		if err != nil {
			return merr.Wrapf(merr.WrapErrAsSysError(err), "snapshot target field %s", field.GetName())
		}
		if sourceDim != targetDim {
			return merr.WrapErrImportFailedMsg(
				"vector dimension mismatch for field %s (ID %d): source %d, target %d",
				field.GetName(), field.GetFieldID(), sourceDim, targetDim)
		}
	}
	return nil
}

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
	"sort"
	"strings"

	"google.golang.org/protobuf/proto"

	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// SnapshotSourcePlanMaxBytes bounds the expanded source inventory in the
// catalog, leaving room for schema, options, IDs and encoding overhead.
// The producer separately checks the encoded WAL reference message.
const SnapshotSourcePlanMaxBytes = 256 * 1024

// SnapshotPreparationVersion is a Pending-only descriptor. It cannot be sent
// to workers; old consumers reject the version rather than losing semantics.
const SnapshotPreparationVersion = 9

// SnapshotBoundedVersionStart begins the bounded descriptor family: versions
// 18-25 (V3) and 26-33 (V2/mixed) mirror the 1-8 and 10-17 contracts with a
// per-PChannel end bound. A separate family rather than a reuse of 5-8 or
// 10-17, because a worker that does not know the bound must reject the job
// instead of importing the bundle past the point replication resumes and
// duplicating the tail. Workers predating this contract reject versions > 17.
const SnapshotBoundedVersionStart = 18

func IsSnapshotPreparation(files []*internalpb.ImportFile) bool {
	return len(files) == 1 && files[0].GetSnapshotSource().GetVersion() == SnapshotPreparationVersion
}

// SnapshotPathValidator is pure: opening the exact manifest is sufficient to
// establish existence. Validate discovered object references before a reader
// can dereference them, using the source boundary captured at job creation.
func SnapshotPathValidator(options Options, cm storage.ChunkManager) (func(string) error, error) {
	layout, err := funcutil.GetAttrByKeyFromRepeatedKV(SnapshotLayout, options)
	if err != nil {
		return nil, nil // Already-expanded jobs from before deferred validation.
	}
	if err := ValidateImportSourceOptions(options); err != nil {
		return nil, err
	}
	uri, _ := funcutil.GetAttrByKeyFromRepeatedKV(SnapshotSourceURI, options)
	snapshot := &snapshotstorage.SnapshotData{Layout: datapb.SnapshotLayout_SnapshotLayoutReferenced}
	if layout == "self-contained" {
		snapshot.Layout = datapb.SnapshotLayout_SnapshotLayoutSelfContained
	}
	return func(path string) error {
		if err := snapshotstorage.ValidateSnapshotObjectPathForBucket(cm, "snapshot reference", path, ""); err != nil {
			return err
		}
		return snapshotstorage.ValidateSnapshotImportPaths(uri, snapshot, []snapshotstorage.SnapshotFileRef{{
			Path: path, NormalizedPath: snapshotstorage.NormalizeSnapshotObjectPath(path),
		}})
	}, nil
}

// ResolveSnapshotImportStorage only replaces reader dependencies, never the
// task's target storage config or chunk manager. A resolution/access failure
// must propagate: falling back could import a same-named object in the target.
func ResolveSnapshotImportStorage(ctx context.Context, cm storage.ChunkManager,
	cfg *indexpb.StorageConfig, metadataURI string, options Options,
) (storage.ChunkManager, *indexpb.StorageConfig, error) {
	if !HasExternalSource(options) {
		return cm, cfg, nil
	}
	spec, _ := funcutil.GetAttrByKeyFromRepeatedKV(ExternalSpec, options)
	resolved, err := snapshotstorage.ResolveSnapshotReadStorage(ctx,
		snapshotstorage.InstanceConfigFromParamtable(paramtable.Get()), metadataURI, spec)
	if err != nil {
		if !merr.IsMilvusError(err) && !merr.IsCanceledOrTimeout(err) {
			err = storage.ToMilvusIoError(metadataURI, err)
		}
		return nil, nil, merr.Wrap(err, "failed to resolve snapshot import storage")
	}
	return resolved.ForeignCM, resolved.ForeignStorageConfig, nil
}

// snapshotReadEnd resolves the inclusive end timestamp that cuts one snapshot
// source file or delete scope: the lower of the job's single end_ts and the
// source channel's per-PChannel bound. Data and deletes use the same bound so
// the imported state ends exactly where replication resumes: post-bound rows
// are not imported, and post-bound deletes are not applied early. Jobs without
// the per-PChannel option keep the job's end_ts and never decode JSON; the
// option is parsed at reader creation, not per row.
func snapshotReadEnd(options Options, jobEnd uint64, sourceChannel string) (uint64, error) {
	bounds, err := GetSnapshotPChannelEndTs(options)
	if err != nil {
		return 0, err
	}
	if len(bounds) == 0 {
		return jobEnd, nil
	}
	if sourceChannel == "" {
		return 0, merr.WrapErrServiceInternalMsg("snapshot import carries per-PChannel end bounds but the file names no source channel")
	}
	end, ok := SnapshotPChannelEnd(bounds, sourceChannel)
	if !ok {
		return 0, merr.WrapErrServiceInternalMsg("snapshot import carries no end bound for source channel %s", sourceChannel)
	}

	return min(jobEnd, end), nil
}

// ValidateSnapshotImportFiles runs on expanded/persisted input, not on the
// public metadata URI. Losing the descriptor must fail even on an old ACK path
// that preserves only the deliberately empty legacy paths.
func ValidateSnapshotImportFiles(files []*internalpb.ImportFile, options Options) error {
	return ValidateSnapshotImportFilesWithLimit(files, options, SnapshotSourcePlanMaxBytes)
}

// ValidateSnapshotImportFilesWithLimit validates snapshot file descriptors with
// an optional byte ceiling (maxPlanBytes <= 0 disables the catalog 256 KiB cap
// for object-storage-backed Import V3 plans).
func ValidateSnapshotImportFilesWithLimit(files []*internalpb.ImportFile, options Options, maxPlanBytes int) error {
	typed := false
	for _, file := range files {
		typed = typed || file.GetSnapshotSource() != nil
	}
	if !typed && !IsSnapshotSource(options) {
		return nil
	}
	if err := ValidateImportSourceOptions(options); err != nil {
		return err
	}
	if !IsSnapshotSource(options) || len(files) == 0 {
		return merr.WrapErrServiceInternalMsg("snapshot descriptors require a nonempty snapshot backup job")
	}
	if IsSnapshotPreparation(files) {
		source := files[0].GetSnapshotSource()
		uri, _ := funcutil.GetAttrByKeyFromRepeatedKV(SnapshotSourceURI, options)
		layout, _ := funcutil.GetAttrByKeyFromRepeatedKV(SnapshotLayout, options)
		if uri == "" || layout == "" ||
			len(files[0].GetPaths()) != 0 || source.GetManifestPath() != "" || source.GetV2Reference() != nil ||
			source.GetSourceCommitTimestamp() != 0 || source.GetTargetPartitionId() != 0 ||
			source.GetSourceChannel() != "" || source.GetSourcePartitionId() != 0 ||
			len(source.GetLegacyL0Deltalogs())+len(source.GetManifestL0Deltalogs()) != 0 {
			return merr.WrapErrServiceInternalMsg("invalid snapshot preparation descriptor")
		}
		return nil
	}
	size := 0
	// The option contracts were validated above; only presence matters when
	// checking the coordinator-produced descriptors.
	_, mappingErr := funcutil.GetAttrByKeyFromRepeatedKV(PartitionMapping, options)
	_, pchannelEndErr := funcutil.GetAttrByKeyFromRepeatedKV(SnapshotPChannelEndTs, options)
	for _, file := range files {
		source := file.GetSnapshotSource()
		capabilities, valid := DecodeSnapshotSourceVersion(source.GetVersion())
		if source != nil && !valid {
			return merr.Wrapf(merr.ErrServiceUnimplemented, "unsupported snapshot import source version %d", source.GetVersion())
		}
		// Development versions persisted L0 paths in every segment descriptor.
		// Do not migrate or replay those tasks: all L0 must now be task-shared.
		// Keep the wire fields so recovery can reject them rather than silently
		// dropping deletes. Versions 1-4 remain valid without inline L0.
		if len(source.GetLegacyL0Deltalogs())+len(source.GetManifestL0Deltalogs()) != 0 {
			return merr.Wrapf(merr.ErrServiceUnimplemented, "snapshot import tasks with inline L0 are no longer supported; resubmit the snapshot import")
		}
		if capabilities.SharedL0 || capabilities.Bounded {
			if source.GetSourceChannel() == "" || source.GetSourcePartitionId() <= 0 {
				if capabilities.SharedL0 {
					return merr.WrapErrServiceInternalMsg("invalid task-shared snapshot source descriptor")
				}
				return merr.WrapErrServiceInternalMsg("invalid bounded snapshot source descriptor")
			}
		} else if source.GetSourceChannel() != "" || source.GetSourcePartitionId() != 0 {
			return merr.WrapErrServiceInternalMsg("legacy snapshot descriptor contains shared source scope")
		}
		if (pchannelEndErr == nil) != capabilities.Bounded {
			return merr.WrapErrServiceInternalMsg("snapshot import per-PChannel bound and bounded descriptor disagree")
		}
		external := capabilities.ExternalStorage
		if HasExternalSource(options) {
			uri, err := funcutil.GetAttrByKeyFromRepeatedKV(SnapshotSourceURI, options)
			if err != nil || strings.TrimSpace(uri) == "" || !external {
				return merr.WrapErrServiceInternalMsg("external snapshot import lost its source storage descriptor")
			}
		} else if external {
			return merr.WrapErrServiceInternalMsg("external snapshot descriptor lost its credentials")
		}
		mapped := capabilities.PartitionMapping
		if (mappingErr == nil) != mapped || (mapped && source.GetTargetPartitionId() <= 0) || (!mapped && source.GetTargetPartitionId() != 0) {
			return merr.WrapErrServiceInternalMsg("snapshot import lost its partition mapping descriptor")
		}
		if !typed {
			if len(file.GetPaths()) != 1 || strings.TrimSpace(file.GetPaths()[0]) == "" {
				return merr.WrapErrServiceInternalMsg("snapshot import file lost its source descriptor or manifest")
			}
			continue
		}
		if source == nil || len(file.GetPaths()) != 0 {
			return merr.WrapErrServiceInternalMsg("mixed snapshot import source representations")
		}
		if ref := source.GetV2Reference(); ref != nil {
			if !capabilities.V2Reference || source.GetManifestPath() != "" || ref.GetSegmentId() <= 0 ||
				strings.TrimSpace(ref.GetSnapshotManifestPath()) == "" || ref.GetSnapshotFormatVersion() < 0 {
				return merr.WrapErrServiceInternalMsg("invalid snapshot V2 reference")
			}
			layout, _ := funcutil.GetAttrByKeyFromRepeatedKV(SnapshotLayout, options)
			if ref.OriginalKeyPrefix != nil && layout != "self-contained" {
				return merr.WrapErrServiceInternalMsg("original_key_prefix requires a self-contained snapshot")
			}
		} else {
			base, version, err := packed.UnmarshalManifestPath(source.GetManifestPath())
			if err != nil || base == "" || version == packed.ManifestLatest {
				return merr.WrapErrServiceInternalMsg("snapshot descriptor requires an exact data manifest")
			}
		}
		size += proto.Size(file)
		if maxPlanBytes > 0 && size > maxPlanBytes {
			return merr.WrapErrImportFailedMsg("snapshot source plan exceeds 256 KiB")
		}
	}
	return nil
}

// SnapshotSourceCapabilities describes requirements, not the segment's storage
// format. Mixed jobs require V2Reference even on their V3 descriptors.
type SnapshotSourceCapabilities struct {
	ExternalStorage  bool
	PartitionMapping bool
	SharedL0         bool
	V2Reference      bool
	Bounded          bool
}

// EncodeSnapshotSourceVersion preserves the persisted 1-8, 10-17, and bounded
// 18-33 contracts. Version 9 belongs exclusively to Pending preparation.
func EncodeSnapshotSourceVersion(c SnapshotSourceCapabilities) uint32 {
	if c.Bounded {
		version := uint32(SnapshotBoundedVersionStart)
		if c.ExternalStorage {
			version++
		}
		if c.PartitionMapping {
			version += 2
		}
		if c.SharedL0 {
			version += 4
		}
		if c.V2Reference {
			version += 8
		}
		return version
	}
	version := uint32(1)
	if c.ExternalStorage {
		version++
	}
	if c.PartitionMapping {
		version += 2
	}
	if c.SharedL0 {
		version += 4
	}
	if c.V2Reference {
		version += 9
	}
	return version
}

// DecodeSnapshotSourceVersion rejects Pending and unknown worker contracts.
func DecodeSnapshotSourceVersion(version uint32) (SnapshotSourceCapabilities, bool) {
	c := SnapshotSourceCapabilities{}
	if version < 1 || version > 33 || version == SnapshotPreparationVersion {
		return c, false
	}
	if version >= SnapshotBoundedVersionStart {
		c.Bounded = true
		flags := version - SnapshotBoundedVersionStart
		c.ExternalStorage = flags&1 != 0
		c.PartitionMapping = flags&2 != 0
		c.SharedL0 = flags&4 != 0
		c.V2Reference = flags&8 != 0
		return c, true
	}
	if version >= 10 {
		c.V2Reference = true
		version -= 9
	}
	flags := version - 1
	c.ExternalStorage = flags&1 != 0
	c.PartitionMapping = flags&2 != 0
	c.SharedL0 = flags&4 != 0
	return c, true
}

func SnapshotSourceUsesSharedL0(source *internalpb.SnapshotImportSource) bool {
	c, _ := DecodeSnapshotSourceVersion(source.GetVersion())
	return c.SharedL0
}

// SnapshotSourceBounded reports whether the descriptor's files are cut at a
// per-PChannel end bound. The cut itself is applied to the reader's timestamp
// range; the descriptor only carries the channel that picks the bound.
func SnapshotSourceBounded(source *internalpb.SnapshotImportSource) bool {
	c, _ := DecodeSnapshotSourceVersion(source.GetVersion())
	return c.Bounded
}

// SnapshotSourceScoped reports whether the descriptor names its file's source
// channel and partition, either to bind a shared L0 inventory or to resolve a
// per-PChannel end bound.
func SnapshotSourceScoped(source *internalpb.SnapshotImportSource) bool {
	c, _ := DecodeSnapshotSourceVersion(source.GetVersion())
	return c.SharedL0 || c.Bounded
}

// SnapshotSourceContractVersion adapts a validated descriptor to the legacy
// reader contract without changing the durable descriptor.
func SnapshotSourceContractVersion(source *internalpb.SnapshotImportSource) uint32 {
	c, valid := DecodeSnapshotSourceVersion(source.GetVersion())
	if !valid {
		return source.GetVersion()
	}
	c.SharedL0, c.V2Reference, c.Bounded = false, false, false
	return EncodeSnapshotSourceVersion(c)
}

type snapshotSourceScope struct {
	channel     string
	partitionID int64
}

// ValidateImportPlan checks the complete durable representation before
// publication and after ACK/recovery. Empty exact-scope entries are intentional:
// a missing inventory is corruption, not evidence that a segment has no L0.
func ValidateImportPlan(files []*internalpb.ImportFile, options Options, sources []*internalpb.SnapshotImportL0Source) error {
	return ValidateImportPlanWithLimit(files, options, sources, SnapshotSourcePlanMaxBytes)
}

// ValidateImportPlanWithLimit checks expanded files and L0 inventories with an
// optional byte ceiling (maxPlanBytes <= 0 disables the catalog 256 KiB cap for
// object-storage-backed Import V3 plans).
func ValidateImportPlanWithLimit(files []*internalpb.ImportFile, options Options, sources []*internalpb.SnapshotImportL0Source, maxPlanBytes int) error {
	if err := ValidateSnapshotImportFilesWithLimit(files, options, maxPlanBytes); err != nil {
		return err
	}
	scopes := make(map[snapshotSourceScope]bool)
	channels := make(map[string]bool)
	size := 0
	sharedFiles := 0
	for _, file := range files {
		size += proto.Size(file)
		if source := file.GetSnapshotSource(); SnapshotSourceUsesSharedL0(source) {
			sharedFiles++
			scopes[snapshotSourceScope{source.GetSourceChannel(), source.GetSourcePartitionId()}] = false
			channels[source.GetSourceChannel()] = true
		}
	}
	seen := make(map[snapshotSourceScope]bool)
	if len(scopes) == 0 && len(sources) == 0 {
		// Historical snapshots without commit timestamps or L0 can use plain
		// file paths. They still need the job-wide limit; ordinary imports do not.
		if IsSnapshotSource(options) && maxPlanBytes > 0 && size > maxPlanBytes {
			return merr.WrapErrImportFailedMsg("snapshot source plan exceeds 256 KiB")
		}
		return nil // Ordinary imports and snapshot jobs without shared L0.
	}
	if sharedFiles != len(files) {
		return merr.WrapErrServiceInternalMsg("mixed snapshot plan source representations")
	}
	kinds := make(map[string]bool)
	for _, source := range sources {
		scope := snapshotSourceScope{source.GetSourceChannel(), source.GetSourcePartitionId()}
		_, exact := scopes[scope]
		applicable := exact || (scope.partitionID == common.AllPartitionsID && channels[scope.channel])
		if seen[scope] || !applicable {
			return merr.WrapErrServiceInternalMsg("duplicate or unreferenced snapshot L0 scope")
		}
		seen[scope] = true
		if exact {
			scopes[scope] = true
		}
		for kind, paths := range [][]string{source.GetLegacyL0Deltalogs(), source.GetManifestL0Paths()} {
			for _, path := range paths {
				if strings.TrimSpace(path) == "" {
					return merr.WrapErrServiceInternalMsg("snapshot inventory contains an empty delete path")
				}
				if kind == 1 {
					base, version, err := packed.UnmarshalManifestPath(path)
					if err != nil || base == "" || version == packed.ManifestLatest {
						return merr.WrapErrServiceInternalMsg("snapshot L0 inventory requires exact manifests")
					}
				}
				if previous, ok := kinds[path]; ok && previous != (kind == 1) {
					return merr.WrapErrServiceInternalMsg("snapshot delete path has conflicting decoder contracts")
				}
				kinds[path] = kind == 1
			}
		}
		size += proto.Size(source)
	}
	for _, present := range scopes {
		if !present {
			return merr.WrapErrServiceInternalMsg("snapshot import lost its shared L0 inventory")
		}
	}
	if maxPlanBytes > 0 && size > maxPlanBytes {
		return merr.WrapErrImportFailedMsg("snapshot source plan exceeds 256 KiB")
	}
	return nil
}

// SnapshotTaskL0Source merges partition-local and channel-wide paths once per
// task, not per segment. Tasks may be split by size/count but never mix source
// scopes. Persisted jobs retain the unmerged inventories for retries/recovery.
func SnapshotTaskL0Source(files []*internalpb.ImportFile, sources []*internalpb.SnapshotImportL0Source) (*internalpb.SnapshotImportL0Source, error) {
	if len(files) == 0 || !SnapshotSourceUsesSharedL0(files[0].GetSnapshotSource()) {
		for _, file := range files {
			if SnapshotSourceUsesSharedL0(file.GetSnapshotSource()) {
				return nil, merr.WrapErrServiceInternalMsg("mixed snapshot task source representations")
			}
		}
		return nil, nil
	}
	first := files[0].GetSnapshotSource()
	result := &internalpb.SnapshotImportL0Source{SourceChannel: first.GetSourceChannel(), SourcePartitionId: first.GetSourcePartitionId()}
	for _, file := range files {
		source := file.GetSnapshotSource()
		if !SnapshotSourceUsesSharedL0(source) || source.GetSourceChannel() != result.SourceChannel || source.GetSourcePartitionId() != result.SourcePartitionId {
			return nil, merr.WrapErrServiceInternalMsg("snapshot task mixes source scopes")
		}
	}
	found := false
	seen := make(map[string]bool)
	for _, source := range sources {
		if source.GetSourceChannel() != result.SourceChannel ||
			(source.GetSourcePartitionId() != result.SourcePartitionId && source.GetSourcePartitionId() != common.AllPartitionsID) {
			continue
		}
		found = found || source.GetSourcePartitionId() == result.SourcePartitionId
		for kind, paths := range [][]string{source.GetLegacyL0Deltalogs(), source.GetManifestL0Paths()} {
			for _, path := range paths {
				if previous, ok := seen[path]; ok {
					if previous != (kind == 1) {
						return nil, merr.WrapErrServiceInternalMsg("snapshot delete path has conflicting decoder contracts")
					}
					continue
				}
				seen[path] = kind == 1
				if kind == 1 {
					result.ManifestL0Paths = append(result.ManifestL0Paths, path)
				} else {
					result.LegacyL0Deltalogs = append(result.LegacyL0Deltalogs, path)
				}
			}
		}
	}
	if !found {
		return nil, merr.WrapErrServiceInternalMsg("snapshot task lost its shared L0 inventory")
	}
	sort.Strings(result.LegacyL0Deltalogs)
	sort.Strings(result.ManifestL0Paths)
	return result, nil
}

func ValidateSnapshotImportTask(files []*internalpb.ImportFile, options Options, source *internalpb.SnapshotImportL0Source) error {
	return ValidateSnapshotImportTaskWithLimit(files, options, source, SnapshotSourcePlanMaxBytes)
}

// ValidateSnapshotImportTaskWithLimit validates one single-scope snapshot task
// with an optional byte ceiling (maxPlanBytes <= 0 disables the catalog 256 KiB
// cap for worker-side V3 Reshard scopes).
func ValidateSnapshotImportTaskWithLimit(files []*internalpb.ImportFile, options Options, source *internalpb.SnapshotImportL0Source, maxPlanBytes int) error {
	if IsSnapshotPreparation(files) {
		return merr.Wrapf(merr.ErrServiceUnimplemented, "snapshot preparation must finish before worker dispatch")
	}
	var sources []*internalpb.SnapshotImportL0Source
	if source != nil {
		sources = []*internalpb.SnapshotImportL0Source{source}
	}
	// A task has exactly one exact-scope inventory. Plan validation therefore
	// also rejects any file from a different scope, without copying the lists.
	return ValidateImportPlanWithLimit(files, options, sources, maxPlanBytes)
}

// ValidateSnapshotTaskPartitions guards the coordinator-to-worker routing
// contract. A reader alone cannot detect a task accidentally using all job
// partitions, which would silently violate the explicit file mapping.
func ValidateSnapshotTaskPartitions(files []*internalpb.ImportFile, partitions []int64) error {
	for _, file := range files {
		if id := file.GetSnapshotSource().GetTargetPartitionId(); id != 0 {
			if len(partitions) != 1 || partitions[0] != id {
				return merr.WrapErrServiceInternalMsg("snapshot file target partition does not match its task")
			}
		}
	}
	return nil
}

// FilterSnapshotTaskL0Sources selects the exact-scope and channel-wide L0
// inventories needed by a ReshardTask whose files may span multiple source
// scopes. The returned slice is deterministically sorted.
func FilterSnapshotTaskL0Sources(files []*internalpb.ImportFile, sources []*internalpb.SnapshotImportL0Source) ([]*internalpb.SnapshotImportL0Source, error) {
	if len(files) == 0 || !SnapshotSourceUsesSharedL0(files[0].GetSnapshotSource()) {
		for _, file := range files {
			if SnapshotSourceUsesSharedL0(file.GetSnapshotSource()) {
				return nil, merr.WrapErrServiceInternalMsg("mixed snapshot task source representations")
			}
		}
		return nil, nil
	}
	scopes := make(map[snapshotSourceScope]bool)
	channels := make(map[string]bool)
	for _, file := range files {
		source := file.GetSnapshotSource()
		if !SnapshotSourceUsesSharedL0(source) {
			return nil, merr.WrapErrServiceInternalMsg("mixed snapshot task source representations")
		}
		scopes[snapshotSourceScope{source.GetSourceChannel(), source.GetSourcePartitionId()}] = false
		channels[source.GetSourceChannel()] = true
	}
	selected := make([]*internalpb.SnapshotImportL0Source, 0, len(scopes))
	seen := make(map[snapshotSourceScope]bool)
	for _, source := range sources {
		key := snapshotSourceScope{source.GetSourceChannel(), source.GetSourcePartitionId()}
		_, exact := scopes[key]
		if !exact && !(key.partitionID == common.AllPartitionsID && channels[key.channel]) {
			continue
		}
		if seen[key] {
			return nil, merr.WrapErrServiceInternalMsg("duplicate snapshot L0 scope")
		}
		seen[key] = true
		if exact {
			scopes[key] = true
		}
		selected = append(selected, source)
	}
	for _, present := range scopes {
		if !present {
			return nil, merr.WrapErrServiceInternalMsg("snapshot task lost its shared L0 inventory")
		}
	}
	sort.Slice(selected, func(i, j int) bool {
		if selected[i].GetSourceChannel() != selected[j].GetSourceChannel() {
			return selected[i].GetSourceChannel() < selected[j].GetSourceChannel()
		}
		return selected[i].GetSourcePartitionId() < selected[j].GetSourcePartitionId()
	})
	return selected, nil
}

// ValidateSnapshotReshardTask validates a multi-scope Import V3 ReshardTask's
// snapshot files, options, and L0 inventories without enforcing the catalog
// 256 KiB cap.
func ValidateSnapshotReshardTask(files []*internalpb.ImportFile, options Options, sources []*internalpb.SnapshotImportL0Source) error {
	if IsSnapshotPreparation(files) {
		return merr.Wrapf(merr.ErrServiceUnimplemented, "snapshot preparation must finish before worker dispatch")
	}
	return ValidateImportPlanWithLimit(files, options, sources, 0)
}

// ValidateSnapshotReshardTaskPartitions validates that every mapped snapshot
// file in a ReshardTask targets one of the task's planned destination
// partitions, and that mapped/unmapped files are never mixed.
func ValidateSnapshotReshardTaskPartitions(files []*internalpb.ImportFile, partitions []int64) error {
	if len(files) == 0 {
		return nil
	}
	partSet := make(map[int64]struct{}, len(partitions))
	for _, id := range partitions {
		partSet[id] = struct{}{}
	}
	mapped := files[0].GetSnapshotSource().GetTargetPartitionId() != 0
	for _, file := range files {
		id := file.GetSnapshotSource().GetTargetPartitionId()
		if (id != 0) != mapped {
			return merr.WrapErrServiceInternalMsg("reshard task mixes mapped and unmapped snapshot files")
		}
		if mapped {
			if _, ok := partSet[id]; !ok {
				return merr.WrapErrServiceInternalMsg("snapshot file target partition %d is not in reshard task partitions", id)
			}
		}
	}
	return nil
}

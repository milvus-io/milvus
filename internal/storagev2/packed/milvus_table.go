// Copyright 2023 Zilliz
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package packed

import (
	"encoding/json"
	"net/url"
	"path"
	"sort"
	"strings"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	snapshotio "github.com/milvus-io/milvus/pkg/v3/snapshotio/format"
	"github.com/milvus-io/milvus/pkg/v3/util/externalspec"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const milvusTableExploreManifestFile = "milvus-table-explore.json"

var errMilvusTableStorageV2ManifestListMissing = errors.New(
	"milvus-table requires storagev2_manifest_list in snapshot metadata; " +
		"create the source snapshot from a StorageV3 collection " +
		"(enable common.storage.useLoonFFI=true before writing source data)",
)

func IsMilvusTableStorageV2ManifestListMissing(err error) bool {
	return errors.Is(err, errMilvusTableStorageV2ManifestListMissing)
}

// milvusTableExploreManifest is the Go-side explore result persisted for
// milvus-table sources. Its FileInfo.NumRows stores source segment row counts,
// not parquet file row counts.
type milvusTableExploreManifest struct {
	Format string     `json:"format"`
	Files  []FileInfo `json:"files"`
}

func isMilvusTableFormat(format string) bool {
	return format == externalspec.FormatMilvusTable
}

// IsMilvusTableStorageV3DeltalogPath reports whether the path points to a
// StorageV3 packed deltalog under a segment manifest base path.
func IsMilvusTableStorageV3DeltalogPath(sourcePath string) bool {
	// An external root can itself contain "_delta". Only the immediate
	// parent of the log ID identifies a native manifest delta.
	slash := strings.LastIndexByte(sourcePath, '/')
	if slash < 0 || slash == len(sourcePath)-1 {
		return false
	}
	parent := sourcePath[:slash]
	return parent == "_delta" || strings.HasSuffix(parent, "/_delta")
}

// IsMilvusTableLegacyL0DeltalogPath reports whether the path points to a
// snapshot L0 overlay. The historical path is shared by both encodings.
func IsMilvusTableLegacyL0DeltalogPath(sourcePath string) bool {
	return strings.Contains(sourcePath, "/delta_log/") || strings.HasPrefix(sourcePath, "delta_log/")
}

// ValidateMilvusTableStorageV3DeltalogPath rejects legacy source deltalogs in
// milvus-table snapshots. The format requires StorageV3 packed deltalogs.
func ValidateMilvusTableStorageV3DeltalogPath(sourcePath string) error {
	if IsMilvusTableStorageV3DeltalogPath(sourcePath) {
		return nil
	}
	return merr.WrapErrServiceInternalMsg("milvus-table only supports StorageV3 source deltalogs under _delta, got %s", sourcePath)
}

// ValidateMilvusTableSourceDeltalogPath accepts the two deltalog shapes a
// StorageV3 milvus-table snapshot can currently expose: StorageV3 segment
// deltas under _delta and explicit L0 delete overlays under delta_log.
func ValidateMilvusTableSourceDeltalogPath(sourcePath string) error {
	if IsMilvusTableStorageV3DeltalogPath(sourcePath) || IsMilvusTableLegacyL0DeltalogPath(sourcePath) {
		return nil
	}
	return merr.WrapErrServiceInternalMsg("milvus-table only supports StorageV3 source deltalogs under _delta or explicit L0 deltalogs under delta_log, got %s", sourcePath)
}

// resolveMilvusTableSnapshotMetadataPath validates the milvus-table external
// spec and returns the snapshot metadata JSON path carried by external_source.
func resolveMilvusTableSnapshotMetadataPath(externalSource, externalSpec string) (string, error) {
	if _, err := externalspec.ParseExternalSpec(externalSpec); err != nil {
		return "", err
	}
	sourceURL, err := url.Parse(externalSource)
	if err == nil &&
		sourceURL.RawQuery == "" &&
		!sourceURL.ForceQuery &&
		sourceURL.Fragment == "" &&
		!strings.Contains(externalSource, "#") &&
		strings.HasSuffix(strings.ToLower(sourceURL.Path), ".json") {
		return externalSource, nil
	}
	return "", merr.WrapErrParameterInvalidMsg("milvus-table requires external_source to be a snapshot metadata JSON path without query or fragment components")
}

type milvusTableURIIdentity struct {
	scheme   string
	bucket   string
	endpoint string
}

type milvusTableSnapshotRootRebaser struct {
	oldRoot        string
	newRoot        string
	newHasURI      bool
	sourceIdentity *milvusTableURIIdentity
}

func canonicalMilvusTableScheme(scheme string) string {
	scheme = strings.ToLower(strings.TrimSpace(scheme))
	switch scheme {
	case "gcs":
		return "gs"
	case "az":
		return "azure"
	default:
		return scheme
	}
}

func parseMilvusTableObjectPath(raw string) (string, milvusTableURIIdentity, bool, error) {
	if raw == "" {
		return "", milvusTableURIIdentity{}, false, nil
	}
	bucket, key, endpoint, err := snapshotio.ParseObjectURI(raw, false)
	if err != nil {
		return "", milvusTableURIIdentity{}, false, merr.WrapErrDataIntegrityMsg("invalid snapshot object path")
	}
	scheme, _, hasURI := strings.Cut(raw, "://")
	if !hasURI {
		return key, milvusTableURIIdentity{}, false, nil
	}
	return key, milvusTableURIIdentity{
		scheme:   canonicalMilvusTableScheme(scheme),
		bucket:   bucket,
		endpoint: strings.ToLower(endpoint),
	}, true, nil
}

func newMilvusTableSnapshotRootRebaser(metadataBytes []byte, metadataPath string) (*milvusTableSnapshotRootRebaser, error) {
	metadata, err := snapshotio.ParseSnapshotMetadata(metadataBytes)
	if err != nil {
		return nil, merr.Wrap(err, "parse milvus snapshot metadata")
	}
	if metadata.GetLayout() != datapb.SnapshotLayout_SnapshotLayoutSelfContained {
		return nil, nil
	}
	key, newIdentity, newHasURI, err := parseMilvusTableObjectPath(metadataPath)
	if err != nil {
		return nil, err
	}
	return newMilvusTableSnapshotRootRebaserForMetadata(metadata, key, newIdentity, newHasURI)
}

func newMilvusTableSnapshotRootRebaserForMetadata(
	metadata *datapb.SnapshotMetadata,
	key string,
	newIdentity milvusTableURIIdentity,
	newHasURI bool,
) (*milvusTableSnapshotRootRebaser, error) {
	newRoot, _, _, found := snapshotio.SnapshotBundleAnchor(key)
	if !found {
		return nil, merr.WrapErrDataIntegrityMsg("self-contained snapshot metadata requires a bundle anchor")
	}
	oldKey, oldIdentity, oldHasURI, err := parseMilvusTableObjectPath(metadata.GetSnapshotInfo().GetS3Location())
	if err != nil {
		return nil, err
	}
	oldRoot, _, _, oldFound := snapshotio.SnapshotBundleAnchor(oldKey)
	var sourceIdentity *milvusTableURIIdentity
	if oldFound {
		if oldHasURI {
			sourceIdentity = &oldIdentity
		}
	} else {
		// Like Restore, do not infer relocation without an export-time anchor.
		oldRoot = newRoot
		if newHasURI {
			sourceIdentity = &newIdentity
		}
	}
	return &milvusTableSnapshotRootRebaser{
		oldRoot:        oldRoot,
		newRoot:        newRoot,
		newHasURI:      newHasURI,
		sourceIdentity: sourceIdentity,
	}, nil
}

func (r *milvusTableSnapshotRootRebaser) rebasePath(src string) (string, error) {
	if r == nil || src == "" {
		return src, nil
	}
	key, identity, hasURI, err := parseMilvusTableObjectPath(src)
	if err != nil {
		return "", err
	}
	// Reject URI references pointing at a different scheme/bucket/endpoint than
	// the snapshot's own storage identity before stripping the URI prefix.
	if hasURI && (r.sourceIdentity == nil || identity != *r.sourceIdentity) {
		return "", merr.WrapErrDataIntegrityMsg("snapshot path is outside its bundle")
	}
	// Require a strict, non-empty child path inside oldRoot:
	// - Reject exact oldRoot ("old") and trailing-slash ("old/"), which would
	//   point at the bundle root itself or collapse to "" when newRoot == "".
	// - Reject a leading "/" in the relative suffix ("old//...") or in a
	//   bucket-root key ("/..."), because resolveExternalRelativePath treats
	//   any leading-"/" path as an absolute local filesystem path instead of
	//   an object key in the external bucket.
	if r.oldRoot != "" {
		if !strings.HasPrefix(key, r.oldRoot+"/") {
			return "", merr.WrapErrDataIntegrityMsg("snapshot path is outside its bundle")
		}
		relative := strings.TrimPrefix(key, r.oldRoot+"/")
		if relative == "" || strings.HasPrefix(relative, "/") {
			return "", merr.WrapErrDataIntegrityMsg("snapshot path is outside its bundle")
		}
	} else if key == "" || strings.HasPrefix(key, "/") {
		return "", merr.WrapErrDataIntegrityMsg("snapshot path is outside its bundle")
	}
	// V5 stores complete keys. Rebase before external filesystem resolution so
	// a moved bundle uses its current root and bucket for Avro, native manifest
	// entry points and L0 deltalogs. Native manifest contents remain unchanged.
	rebased := snapshotio.RebaseObjectPath(key, r.oldRoot, r.newRoot)
	// Final fail-closed guard: never emit an empty path or a leading-"/" local
	// path when resolving against a remote external object store.
	if rebased == "" || (r.newHasURI && strings.HasPrefix(rebased, "/")) {
		return "", merr.WrapErrDataIntegrityMsg("snapshot path is outside its bundle")
	}
	return rebased, nil
}

// buildMilvusTableFileInfosFromSnapshotMetadata converts snapshot metadata into
// one FileInfo per source StorageV3 segment manifest. L0 deltalogs are attached
// to every source segment because they are snapshot-level delete overlays.
func buildMilvusTableFileInfosFromSnapshotMetadata(
	metadataBytes []byte,
	getSegmentDescription func(string, int32) (*datapb.SegmentDescription, error),
	resolveManifestPath func(string) (string, error),
) ([]FileInfo, error) {
	metadata, err := snapshotio.ParseSnapshotMetadata(metadataBytes)
	if err != nil {
		return nil, merr.Wrap(err, "parse milvus snapshot metadata")
	}
	manifestList := metadata.GetStoragev2ManifestList()
	if len(manifestList) == 0 {
		return nil, errMilvusTableStorageV2ManifestListMissing
	}
	if resolveManifestPath == nil {
		resolveManifestPath = func(manifestPath string) (string, error) {
			return manifestPath, nil
		}
	}

	if len(metadata.GetManifestList()) > 0 && getSegmentDescription == nil {
		return nil, merr.WrapErrServiceInternalMsg("milvus-table requires source segment manifests to read source segment row counts")
	}

	sourceSegments := make(map[int64]*datapb.SegmentDescription)
	var l0Deltalogs []*datapb.FieldBinlog
	for _, manifestPath := range metadata.GetManifestList() {
		segment, err := getSegmentDescription(manifestPath, metadata.GetFormatVersion())
		if err != nil {
			return nil, merr.Wrapf(err, "read source segment manifest %s", manifestPath)
		}
		if segment == nil {
			return nil, merr.WrapErrServiceInternalMsg("read source segment manifest %s: empty segment", manifestPath)
		}
		if _, exists := sourceSegments[segment.GetSegmentId()]; exists {
			return nil, merr.WrapErrDataIntegrityMsg("duplicate snapshot segment %d", segment.GetSegmentId())
		}
		sourceSegments[segment.GetSegmentId()] = segment
		if segment.GetSegmentLevel() == datapb.SegmentLevel_L0 {
			l0Deltalogs = append(l0Deltalogs, segment.GetDeltalogs()...)
		}
	}

	if expected := metadata.GetSegmentIds(); len(expected) > 0 {
		// L0 overlays also belong to the snapshot, even though they produce no FileInfo.
		segments := make([]*datapb.SegmentDescription, 0, len(expected))
		for _, segment := range sourceSegments {
			segments = append(segments, segment)
		}
		for _, manifest := range manifestList {
			if manifest.GetSegmentMeta() != nil {
				segments = append(segments, &datapb.SegmentDescription{SegmentId: manifest.GetSegmentId()})
			}
		}
		if err := snapshotio.ValidateSnapshotSegmentIDs(expected, segments); err != nil {
			return nil, err
		}
	}

	fileInfos := make([]FileInfo, 0, len(manifestList))
	seen := make(map[int64]struct{}, len(manifestList))
	for _, manifest := range manifestList {
		if _, duplicate := seen[manifest.GetSegmentId()]; duplicate {
			return nil, merr.WrapErrDataIntegrityMsg("duplicate storage manifest for snapshot segment %d", manifest.GetSegmentId())
		}
		seen[manifest.GetSegmentId()] = struct{}{}
		if manifest.GetManifest() == "" {
			return nil, merr.WrapErrServiceInternalMsg("milvus-table snapshot segment %d has empty storagev2 manifest", manifest.GetSegmentId())
		}
		manifestPath, err := resolveManifestPath(manifest.GetManifest())
		if err != nil {
			return nil, merr.Wrapf(err, "resolve source segment manifest %s", manifest.GetManifest())
		}
		sourceSegment, ok := sourceSegments[manifest.GetSegmentId()]
		var rowCount int64
		if inline := manifest.GetSegmentMeta(); inline != nil {
			base, version, parseErr := UnmarshalManifestPath(manifest.GetManifest())
			if parseErr != nil || strings.TrimSpace(base) == "" || version <= ManifestEarliest || ok || inline.GetSegmentLevel() == datapb.SegmentLevel_L0 {
				return nil, merr.WrapErrDataIntegrityMsg("invalid or duplicate inline snapshot segment %d", manifest.GetSegmentId())
			}
			rowCount = inline.GetNumOfRows()
		} else {
			if !ok || sourceSegment.GetSegmentLevel() == datapb.SegmentLevel_L0 {
				return nil, merr.WrapErrServiceInternalMsg("milvus-table snapshot segment %d has storagev2 manifest but no source segment manifest", manifest.GetSegmentId())
			}
			rowCount = sourceSegment.GetNumOfRows()
		}
		if rowCount <= 0 {
			return nil, merr.WrapErrServiceInternalMsg("source segment %d has non-positive row count %d", manifest.GetSegmentId(), rowCount)
		}
		info := FileInfo{
			FilePath:        manifestPath,
			NumRows:         rowCount,
			SourceSegmentID: manifest.GetSegmentId(),
		}
		// Source segment manifest deltas are imported while building the
		// target manifest. Only L0 deltas need Go-side materialization.
		info.Deltalogs = append(info.Deltalogs, l0Deltalogs...)
		fileInfos = append(fileInfos, info)
	}
	sort.Slice(fileInfos, func(i, j int) bool {
		return fileInfos[i].FilePath < fileInfos[j].FilePath
	})
	return fileInfos, nil
}

// resolveMilvusTableSourceManifestPath rewrites a source manifest base path
// through the external-source resolver while preserving the StorageV3 version.
func resolveMilvusTableSourceManifestPath(
	manifestPath string,
	resolveSourcePath func(string) (string, error),
) (string, error) {
	if resolveSourcePath == nil {
		return manifestPath, nil
	}
	manifest, err := ParseManifestPath(manifestPath)
	if err != nil {
		return "", err
	}
	resolvedBasePath, err := resolveSourcePath(manifest.BasePath)
	if err != nil {
		return "", err
	}
	if resolvedBasePath == manifest.BasePath {
		return manifestPath, nil
	}
	// The resolved base addresses the same manifest object, so its size holds.
	manifest.BasePath = resolvedBasePath
	return marshalManifestPath(manifest), nil
}

// resolveMilvusTableSegmentDeltalogPaths rewrites deltalog paths found in a
// source segment manifest to the same resolved external filesystem root.
func resolveMilvusTableSegmentDeltalogPaths(
	segment *datapb.SegmentDescription,
	resolveSourcePath func(string) (string, error),
) error {
	if segment == nil || resolveSourcePath == nil {
		return nil
	}
	for _, fieldBinlog := range segment.GetDeltalogs() {
		for _, binlog := range fieldBinlog.GetBinlogs() {
			if binlog.GetLogPath() == "" {
				continue
			}
			resolvedPath, err := resolveSourcePath(binlog.GetLogPath())
			if err != nil {
				return err
			}
			binlog.LogPath = resolvedPath
		}
	}
	return nil
}

// ReadMilvusTableSnapshotMetadata reads and parses the source snapshot metadata
// using external spec filesystem aliases when the source is remote.
func ReadMilvusTableSnapshotMetadata(
	externalSource string,
	externalSpec string,
	storageConfig *indexpb.StorageConfig,
	extfs ExternalSpecContext,
) (*datapb.SnapshotMetadata, error) {
	metadataPath, err := resolveMilvusTableSnapshotMetadataPath(externalSource, externalSpec)
	if err != nil {
		return nil, err
	}
	metadataBytes, err := readExternalSourceFile(
		storageConfig,
		metadataPath,
		milvusTableReadFileExtfs(externalSource, extfs),
	)
	if err != nil {
		return nil, merr.Wrap(err, "read milvus snapshot metadata")
	}
	metadata, err := snapshotio.ParseSnapshotMetadata(metadataBytes)
	if err != nil {
		return nil, merr.Wrap(err, "parse milvus snapshot metadata")
	}
	return metadata, nil
}

// IsRemoteObjectURL reports whether s is a fully-qualified object-store URL
// (has both scheme and host), e.g. "s3://bucket/key". A bare path or an
// unparseable string is treated as local (false). Callers that need to surface
// a parse error must not use this helper.
func IsRemoteObjectURL(s string) bool {
	u, err := url.Parse(s)
	return err == nil && u.Scheme != "" && u.Host != ""
}

func milvusTableReadFileExtfs(externalSource string, extfs ExternalSpecContext) ExternalSpecContext {
	if !IsRemoteObjectURL(externalSource) {
		extfs.Source = ""
	}
	return extfs
}

// writeMilvusTableExploreManifest persists the source manifest list that
// DataCoord will later split across refresh tasks.
func writeMilvusTableExploreManifest(
	baseDir string,
	fileInfos []FileInfo,
	storageConfig *indexpb.StorageConfig,
) (string, error) {
	manifestPath := path.Join(baseDir, milvusTableExploreManifestFile)
	data, err := json.Marshal(milvusTableExploreManifest{
		Format: externalspec.FormatMilvusTable,
		Files:  fileInfos,
	})
	if err != nil {
		return "", err
	}
	if err := WriteFile(storageConfig, manifestPath, data); err != nil {
		return "", err
	}
	return manifestPath, nil
}

// readMilvusTableExploreManifest reads the persisted milvus-table explore
// result produced by writeMilvusTableExploreManifest.
func readMilvusTableExploreManifest(manifestPath string, storageConfig *indexpb.StorageConfig) ([]FileInfo, error) {
	data, err := ReadFile(storageConfig, manifestPath)
	if err != nil {
		return nil, err
	}
	var manifest milvusTableExploreManifest
	if err := json.Unmarshal(data, &manifest); err != nil {
		return nil, merr.WrapErrServiceInternalErr(err, "parse milvus-table explore manifest")
	}
	if manifest.Format != externalspec.FormatMilvusTable {
		return nil, merr.WrapErrServiceInternalMsg("unexpected milvus-table explore manifest format %q", manifest.Format)
	}
	return manifest.Files, nil
}

// readMilvusSnapshotSegmentManifest reads one source segment manifest and
// includes the manifest path in parse errors for diagnostics.
func readMilvusSnapshotSegmentManifest(
	manifestPath string,
	formatVersion int32,
	readFile func(string) ([]byte, error),
) (*datapb.SegmentDescription, error) {
	data, err := readFile(manifestPath)
	if err != nil {
		return nil, err
	}
	segment, err := snapshotio.ParseSegmentManifest(data, int(formatVersion))
	if err != nil {
		return nil, merr.Wrapf(err, "parse source segment manifest %s", manifestPath)
	}
	return segment, nil
}

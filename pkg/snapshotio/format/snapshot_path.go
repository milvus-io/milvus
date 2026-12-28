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

package format

import (
	"fmt"
	"net/url"
	"path"
	"path/filepath"
	"strings"

	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/storagev2"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func HasURITransportScheme(raw string) bool {
	return strings.Contains(raw, "://")
}

func CanonicalForeignScheme(scheme string) string {
	switch strings.ToLower(strings.TrimSpace(scheme)) {
	case "s3", "s3a", "s3n":
		return "s3"
	case "gs", "gcs":
		return "gs"
	case "minio":
		return "minio"
	case "azure", "az", "abfs", "abfss", "wasb", "wasbs":
		return "azure"
	default:
		return strings.ToLower(strings.TrimSpace(scheme))
	}
}

// NormalizeSnapshotObjectPath strips a transport URI into its bucket-relative
// object key so validation and copy code can compare URI and object-key references.
func NormalizeSnapshotObjectPath(objectPath string) string {
	if HasURITransportScheme(objectPath) {
		if _, key, _, err := ParseObjectURI(objectPath, false); err == nil {
			return key
		}
	}
	return objectPath
}

// ValidateCanonicalURI validates a source or target object URI and rejects
// repeated path separators that would silently normalize to a different key.
func ValidateCanonicalURI(raw string) error {
	if !HasURITransportScheme(raw) {
		return ValidateObjectKey(raw)
	}
	bucket, key, endpoint, err := ParseObjectURI(raw, false)
	if err != nil {
		return err
	}
	u, _ := url.Parse(raw)
	prefix := "/"
	if endpoint != "" {
		prefix += bucket + "/"
	}
	if strings.TrimSuffix(u.Path, "/") != strings.TrimSuffix(prefix+key, "/") {
		return merr.WrapErrParameterInvalidMsg("URI must not contain repeated path separators")
	}
	return nil
}

// SnapshotTargetObjectURI retains the target's transport and authority. Storage
// clients and credentials belong to the caller, not the URI builder.
func SnapshotTargetObjectURI(target, key string) (string, error) {
	bucket, root, endpoint, err := ParseObjectURI(target, true)
	if err != nil {
		return "", err
	}
	if err := ValidateObjectKey(key); err != nil {
		return "", err
	}
	if bucket == "" {
		// Preserve the existing absolute-path contract for local adapters.
		if !filepath.IsAbs(target) {
			return "", merr.WrapErrParameterInvalidMsg("target requires a complete URI or absolute local path")
		}
		return key, nil
	}
	u, _ := url.Parse(target) // Already validated by ParseObjectURI.
	prefix := "/"
	if endpoint != "" {
		prefix += bucket + "/"
	}
	// Reject noncanonical roots rather than silently writing to a different prefix.
	if strings.TrimSuffix(u.Path, "/") != strings.TrimSuffix(prefix+root, "/") {
		return "", merr.WrapErrParameterInvalidMsg("target URI must not contain repeated path separators")
	}
	u.Path = prefix + key
	u.RawPath = ""
	return u.String(), nil
}

func ValidateSnapshotObjectPathShape(fieldName string, objectPath string) (string, error) {
	if objectPath == "" {
		return "", merr.WrapErrParameterMissingMsg("%s is required", fieldName)
	}
	if !HasURITransportScheme(objectPath) {
		if err := ValidateObjectKey(objectPath); err != nil {
			return "", merr.WrapErrParameterInvalidErr(err, "%s is invalid", fieldName)
		}
		return "", nil
	}
	parsed, err := url.Parse(objectPath)
	if err != nil {
		return "", merr.WrapErrParameterInvalidErr(err, "%s is invalid", fieldName)
	}
	if parsed.Scheme == "" {
		return "", nil
	}
	if parsed.User != nil {
		return "", merr.WrapErrParameterInvalidMsg("%s must not embed credentials in the URI", fieldName)
	}
	if parsed.Host == "" {
		return "", merr.WrapErrParameterInvalidMsg("%s URI must include a bucket or endpoint host", fieldName)
	}
	bucket, _, _, err := ParseObjectURI(objectPath, false)
	if err != nil {
		return "", merr.WrapErrParameterInvalidErr(err, "%s is invalid", fieldName)
	}
	return bucket, nil
}

func ValidateSnapshotObjectPathForBucket(fieldName string, objectPath string, expectedBucket string) error {
	actualBucket, err := ValidateSnapshotObjectPathShape(fieldName, objectPath)
	if err != nil {
		return err
	}
	if actualBucket == "" {
		return nil
	}
	bucket := strings.TrimSpace(expectedBucket)
	if bucket != "" && actualBucket != bucket {
		return merr.WrapErrParameterInvalidMsg("%s bucket %q does not match configured bucket %q", fieldName, actualBucket, bucket)
	}
	return nil
}

// RedactSnapshotObjectPath removes embedded URI credentials before logging.
func RedactSnapshotObjectPath(objectPath string) string {
	if !HasURITransportScheme(objectPath) {
		return objectPath
	}
	parsed, err := url.Parse(objectPath)
	if err != nil {
		return "<invalid-uri>"
	}
	if parsed.User != nil {
		parsed.User = url.User("redacted")
	}
	parsed.RawQuery = ""
	parsed.ForceQuery = false
	parsed.Fragment = ""
	return parsed.String()
}

func NormalizeSnapshotPathReference(filePath string) (string, error) {
	if filePath == "" {
		return "", nil
	}
	if !HasURITransportScheme(filePath) {
		if err := ValidateObjectKey(filePath); err != nil {
			return "", merr.WrapErrDataIntegrityMsg(
				"invalid snapshot object path %q",
				RedactSnapshotObjectPath(filePath),
			)
		}
		return filePath, nil
	}
	_, objectKey, _, err := ParseObjectURI(filePath, false)
	if err != nil {
		return "", merr.WrapErrDataIntegrityMsg(
			"invalid snapshot object path %q",
			RedactSnapshotObjectPath(filePath),
		)
	}
	return objectKey, nil
}

func ValidateSnapshotPathReference(filePath string) error {
	_, err := NormalizeSnapshotPathReference(filePath)
	return err
}

// SnapshotURIIdentity identifies the scheme, bucket, and endpoint of a complete
// cloud URI so callers can detect cross-endpoint or cross-bucket references.
type SnapshotURIIdentity struct {
	Scheme   string
	Bucket   string
	Endpoint string
}

func ParseSnapshotURIIdentity(objectPath string) (SnapshotURIIdentity, bool, error) {
	if !HasURITransportScheme(objectPath) {
		return SnapshotURIIdentity{}, false, nil
	}
	bucket, _, endpoint, err := ParseObjectURI(objectPath, false)
	if err != nil {
		return SnapshotURIIdentity{}, false, merr.WrapErrDataIntegrityMsg(
			"invalid snapshot object path %q",
			RedactSnapshotObjectPath(objectPath),
		)
	}
	scheme, _, _ := strings.Cut(objectPath, "://")
	return SnapshotURIIdentity{
		Scheme:   CanonicalForeignScheme(scheme),
		Bucket:   bucket,
		Endpoint: strings.ToLower(endpoint),
	}, true, nil
}

func ValidateSnapshotURIIdentity(source SnapshotURIIdentity, objectPath string) error {
	identity, completeURI, err := ParseSnapshotURIIdentity(objectPath)
	if err != nil || !completeURI {
		return err
	}
	if identity == source {
		return nil
	}
	return merr.WrapErrDataIntegrityMsg(
		"snapshot object URI %q does not match metadata source storage",
		RedactSnapshotObjectPath(objectPath),
	)
}

func ValidateSelfContainedSnapshotMetadata(
	metadataFilePath string,
	metadata *datapb.SnapshotMetadata,
	segments []*datapb.SegmentDescription,
) error {
	root, found := DeriveSnapshotRootPath(metadataFilePath)
	if !found {
		return merr.WrapErrDataIntegrityMsg("cannot derive snapshot root from metadata path %q", metadataFilePath)
	}
	root = NormalizeSnapshotObjectPath(root)
	dataRoot := path.Join(root, ExportedSnapshotFilesPath)

	checkPathUnderRoot := func(filePath, allowedRoot, rootName string) error {
		if filePath == "" {
			return nil
		}
		normalized, err := NormalizeSnapshotPathReference(filePath)
		if err != nil {
			return err
		}
		if IsSnapshotPathUnderRoot(normalized, allowedRoot) {
			return nil
		}
		return merr.WrapErrDataIntegrityMsg(
			"path %q is outside %s %q",
			RedactSnapshotObjectPath(filePath),
			rootName,
			allowedRoot,
		)
	}
	checkSnapshotPath := func(filePath string) error {
		return checkPathUnderRoot(filePath, root, "snapshot root")
	}
	checkDataPath := func(filePath string) error {
		return checkPathUnderRoot(filePath, dataRoot, "snapshot data root")
	}

	if err := CheckSnapshotMetadataPaths(metadata, checkSnapshotPath, checkDataPath); err != nil {
		return err
	}
	for _, segment := range segments {
		if err := CheckSegmentSnapshotPaths(segment, checkDataPath, ValidateSnapshotPathReference); err != nil {
			return err
		}
	}
	return nil
}

func ValidateExternalSnapshotPaths(
	metadataFilePath string,
	layout datapb.SnapshotLayout,
	manifestPaths []string,
	refs []SnapshotFileRef,
) error {
	sourceIdentity, completeSourceURI, err := ParseSnapshotURIIdentity(metadataFilePath)
	if err != nil {
		return err
	}
	root, found := DeriveSnapshotRootPath(metadataFilePath)
	if !found {
		return merr.WrapErrDataIntegrityMsg("cannot derive snapshot root from metadata path")
	}
	root = NormalizeSnapshotObjectPath(root)
	dataRoot := root
	if layout == datapb.SnapshotLayout_SnapshotLayoutSelfContained {
		dataRoot = path.Join(root, ExportedSnapshotFilesPath)
	}
	for _, manifestPath := range manifestPaths {
		if completeSourceURI {
			if err := ValidateSnapshotURIIdentity(sourceIdentity, manifestPath); err != nil {
				return err
			}
		}
		normalized, err := NormalizeSnapshotPathReference(manifestPath)
		if err != nil {
			return err
		}
		if !IsSnapshotPathUnderRoot(normalized, root) {
			return merr.WrapErrDataIntegrityMsg(
				"snapshot manifest path %q is outside source root %q",
				RedactSnapshotObjectPath(manifestPath),
				root,
			)
		}
	}
	for _, ref := range refs {
		if completeSourceURI {
			if err := ValidateSnapshotURIIdentity(sourceIdentity, ref.Path); err != nil {
				return err
			}
		}
		if !IsSnapshotPathUnderRoot(ref.NormalizedPath, dataRoot) {
			return merr.WrapErrDataIntegrityMsg(
				"snapshot data path %q is outside source root %q",
				RedactSnapshotObjectPath(ref.Path),
				dataRoot,
			)
		}
	}
	return nil
}

func DeriveSnapshotRootPath(snapshotS3Location string) (root string, found bool) {
	locationPath := snapshotS3Location
	if HasURITransportScheme(snapshotS3Location) {
		parsed, err := url.Parse(snapshotS3Location)
		if err != nil || parsed.Scheme == "" || parsed.Host == "" {
			return "", false
		}
		if _, objectKey, _, parseErr := ParseObjectURI(snapshotS3Location, false); parseErr == nil {
			locationPath = objectKey
		} else {
			locationPath = strings.TrimPrefix(parsed.Path, "/")
		}
	}

	cleanLocation := path.Clean(locationPath)
	if cleanLocation == "." {
		return "", false
	}

	root, _, _, found = SnapshotBundleAnchor(cleanLocation)
	return root, found
}

func ValidateSnapshotMetadataLocation(metadataFilePath string, snapshotInfo *datapb.SnapshotInfo) error {
	normalizedPath, err := NormalizeSnapshotPathReference(metadataFilePath)
	if err != nil {
		return err
	}
	_, collectionID, snapshotID, found := SnapshotBundleAnchor(normalizedPath)
	if !found {
		return merr.WrapErrDataIntegrityMsg(
			"snapshot metadata path must end with snapshots/{collectionID}/metadata/{snapshotID}.json",
		)
	}
	if collectionID != snapshotInfo.GetCollectionId() {
		return merr.WrapErrDataIntegrityMsg(
			"snapshot metadata path collection ID %d does not match snapshot_info collection ID %d",
			collectionID,
			snapshotInfo.GetCollectionId(),
		)
	}
	if snapshotID != snapshotInfo.GetId() {
		return merr.WrapErrDataIntegrityMsg(
			"snapshot metadata path snapshot ID %d does not match snapshot_info snapshot ID %d",
			snapshotID,
			snapshotInfo.GetId(),
		)
	}
	return nil
}

func IsSnapshotPathUnderRoot(filePath, root string) bool {
	cleanPath := path.Clean(filePath)
	cleanRoot := path.Clean(root)
	if cleanRoot == "." || cleanRoot == "/" {
		return true
	}
	return cleanPath == cleanRoot || strings.HasPrefix(cleanPath, cleanRoot+"/")
}

func CheckSnapshotMetadataPaths(
	metadata *datapb.SnapshotMetadata,
	checkSnapshotPath func(string) error,
	checkDataPath func(string) error,
) error {
	for _, manifestPath := range metadata.GetManifestList() {
		if err := checkSnapshotPath(manifestPath); err != nil {
			return err
		}
	}
	for _, manifest := range metadata.GetStoragev2ManifestList() {
		if err := checkManifestPath(manifest.GetManifest(), checkDataPath); err != nil {
			return err
		}
	}
	return nil
}

func checkManifestPath(manifestPath string, checkPath func(string) error) error {
	if manifestPath == "" {
		return nil
	}
	if !strings.HasPrefix(strings.TrimSpace(manifestPath), "{") {
		return checkPath(manifestPath)
	}
	basePath, _, err := storagev2.UnmarshalManifestPath(manifestPath)
	if err != nil {
		return merr.WrapErrDataIntegrity(err, "failed to parse manifest path")
	}
	return checkPath(basePath)
}

func CheckSegmentSnapshotPaths(
	segment *datapb.SegmentDescription,
	checkPath func(string) error,
	checkManifestOwnedPath func(string) error,
) error {
	for _, fieldBinlog := range segment.GetBinlogs() {
		if err := checkFieldBinlogs(fieldBinlog, checkPath); err != nil {
			return err
		}
	}
	for _, fieldBinlog := range segment.GetStatslogs() {
		if err := checkFieldBinlogs(fieldBinlog, checkPath); err != nil {
			return err
		}
	}
	for _, fieldBinlog := range segment.GetDeltalogs() {
		if err := checkFieldBinlogs(fieldBinlog, checkPath); err != nil {
			return err
		}
	}
	for _, fieldBinlog := range segment.GetBm25Statslogs() {
		if err := checkFieldBinlogs(fieldBinlog, checkPath); err != nil {
			return err
		}
	}
	for _, indexFile := range segment.GetIndexFiles() {
		for _, filePath := range indexFile.GetIndexFilePaths() {
			if err := checkPath(filePath); err != nil {
				return err
			}
		}
	}
	manifestOwnedPathCheck := checkPath
	if segment.GetStorageVersion() >= storageV3 {
		manifestOwnedPathCheck = checkManifestOwnedPath
	}
	for _, textIndex := range segment.GetTextIndexFiles() {
		for _, filePath := range textIndex.GetFiles() {
			if err := manifestOwnedPathCheck(filePath); err != nil {
				return err
			}
		}
	}
	for _, jsonKeyIndex := range segment.GetJsonKeyIndexFiles() {
		for _, filePath := range jsonKeyIndex.GetFiles() {
			if err := manifestOwnedPathCheck(filePath); err != nil {
				return err
			}
		}
	}
	return checkManifestPath(segment.GetManifestPath(), checkPath)
}

func checkFieldBinlogs(fieldBinlog *datapb.FieldBinlog, checkPath func(string) error) error {
	for _, binlog := range fieldBinlog.GetBinlogs() {
		if err := checkPath(binlog.GetLogPath()); err != nil {
			return err
		}
	}
	return nil
}

// ExportedSnapshotPath computes the destination object key under targetRoot/files.
func ExportedSnapshotPath(sourceRoot, src, targetRoot string) string {
	return ExportedSnapshotObjectPath(NormalizeSnapshotObjectPath(sourceRoot), src, targetRoot)
}

// SegmentPathRewriteFunc rewrites one segment file path reference.
type SegmentPathRewriteFunc func(src string, context string) (string, error)

func RewriteSegmentFilePaths(
	segment *datapb.SegmentDescription,
	includeInsert bool,
	includeManifestOwnedIndexes bool,
	rewrite SegmentPathRewriteFunc,
) error {
	if includeInsert {
		if err := rewriteFieldBinlogPaths(segment.GetBinlogs(), "insert binlog", segment.GetSegmentId(), rewrite); err != nil {
			return err
		}
	}
	if err := rewriteFieldBinlogPaths(segment.GetStatslogs(), "stats binlog", segment.GetSegmentId(), rewrite); err != nil {
		return err
	}
	if err := rewriteFieldBinlogPaths(segment.GetDeltalogs(), "delta binlog", segment.GetSegmentId(), rewrite); err != nil {
		return err
	}
	if err := rewriteFieldBinlogPaths(segment.GetBm25Statslogs(), "bm25 stats binlog", segment.GetSegmentId(), rewrite); err != nil {
		return err
	}
	if err := rewriteIndexFilePaths(segment.GetIndexFiles(), segment.GetSegmentId(), rewrite); err != nil {
		return err
	}
	if includeManifestOwnedIndexes {
		if err := rewriteTextIndexPaths(segment.GetTextIndexFiles(), segment.GetSegmentId(), rewrite); err != nil {
			return err
		}
		return rewriteJSONKeyIndexPaths(segment.GetJsonKeyIndexFiles(), segment.GetSegmentId(), rewrite)
	}
	return nil
}

// RewriteTextIndexPaths rewrites text index file references on a segment.
func RewriteTextIndexPaths(segment *datapb.SegmentDescription, rewrite SegmentPathRewriteFunc) error {
	if segment == nil {
		return nil
	}
	return rewriteTextIndexPaths(segment.GetTextIndexFiles(), segment.GetSegmentId(), rewrite)
}

func rewriteFieldBinlogPaths(fieldBinlogs []*datapb.FieldBinlog, fileType string, segmentID int64, rewrite SegmentPathRewriteFunc) error {
	for fieldIdx, fieldBinlog := range fieldBinlogs {
		if fieldBinlog == nil {
			return merr.WrapErrDataIntegrityMsg("%s segment %d field binlog at index %d cannot be nil", fileType, segmentID, fieldIdx)
		}
		for binlogIdx, binlog := range fieldBinlog.GetBinlogs() {
			if binlog == nil {
				return merr.WrapErrDataIntegrityMsg("%s segment %d field %d binlog at index %d cannot be nil", fileType, segmentID, fieldBinlog.GetFieldID(), binlogIdx)
			}
			rewritten, err := rewrite(binlog.GetLogPath(), fmt.Sprintf("%s segment %d field %d", fileType, segmentID, fieldBinlog.GetFieldID()))
			if err != nil {
				return err
			}
			binlog.LogPath = rewritten
		}
	}
	return nil
}

func rewriteIndexFilePaths(indexFiles []*indexpb.IndexFilePathInfo, segmentID int64, rewrite SegmentPathRewriteFunc) error {
	for i, indexFile := range indexFiles {
		if indexFile == nil {
			return merr.WrapErrDataIntegrityMsg("index file segment %d entry at index %d cannot be nil", segmentID, i)
		}
		for idx, filePath := range indexFile.GetIndexFilePaths() {
			rewritten, err := rewrite(filePath, fmt.Sprintf("index file segment %d field %d build %d", segmentID, indexFile.GetFieldID(), indexFile.GetBuildID()))
			if err != nil {
				return err
			}
			indexFile.IndexFilePaths[idx] = rewritten
		}
	}
	return nil
}

func rewriteTextIndexPaths(indexes map[int64]*datapb.TextIndexStats, segmentID int64, rewrite SegmentPathRewriteFunc) error {
	for fieldID, index := range indexes {
		if index == nil {
			return merr.WrapErrDataIntegrityMsg("text index segment %d field %d cannot be nil", segmentID, fieldID)
		}
		if index.GetFieldID() != 0 {
			fieldID = index.GetFieldID()
		}
		for i, filePath := range index.GetFiles() {
			rewritten, err := rewrite(filePath, fmt.Sprintf("text index segment %d field %d build %d", segmentID, fieldID, index.GetBuildID()))
			if err != nil {
				return err
			}
			index.Files[i] = rewritten
		}
	}
	return nil
}

func rewriteJSONKeyIndexPaths(indexes map[int64]*datapb.JsonKeyStats, segmentID int64, rewrite SegmentPathRewriteFunc) error {
	for fieldID, index := range indexes {
		if index == nil {
			return merr.WrapErrDataIntegrityMsg("json key index segment %d field %d cannot be nil", segmentID, fieldID)
		}
		if index.GetFieldID() != 0 {
			fieldID = index.GetFieldID()
		}
		for i, filePath := range index.GetFiles() {
			rewritten, err := rewrite(filePath, fmt.Sprintf("json key index segment %d field %d build %d", segmentID, fieldID, index.GetBuildID()))
			if err != nil {
				return err
			}
			index.Files[i] = rewritten
		}
	}
	return nil
}

// ShouldRebaseSelfContained determines whether a self-contained snapshot moved
// to a new root prefix or a different URI authority and needs path rebasing.
func ShouldRebaseSelfContained(metadataFilePath, originalLocation string) (oldRoot, newRoot string, shouldRebase bool, err error) {
	newRoot, newRootFound := DeriveSnapshotRootPath(metadataFilePath)
	if !newRootFound {
		return "", "", false, merr.WrapErrDataIntegrityMsg("invalid self-contained snapshot: cannot derive snapshot root from metadata path %q", metadataFilePath)
	}
	oldRoot, oldRootFound := DeriveSnapshotRootPath(originalLocation)
	shouldRebase = oldRootFound && oldRoot != newRoot
	if oldRootFound && oldRoot == newRoot {
		oldIdentity, oldURI, oldErr := ParseSnapshotURIIdentity(originalLocation)
		newIdentity, newURI, newErr := ParseSnapshotURIIdentity(metadataFilePath)
		shouldRebase = oldErr == nil && newErr == nil && oldURI && newURI && oldIdentity != newIdentity
	}
	return oldRoot, newRoot, shouldRebase, nil
}

type snapshotRootRebaser struct {
	oldRoot          string
	newRoot          string
	originalIdentity *SnapshotURIIdentity
}

func newSnapshotRootRebaser(oldRoot, newRoot, originalLocation string) snapshotRootRebaser {
	rebaser := snapshotRootRebaser{
		oldRoot: strings.TrimRight(NormalizeSnapshotObjectPath(oldRoot), "/"),
		newRoot: strings.TrimRight(NormalizeSnapshotObjectPath(newRoot), "/"),
	}
	if identity, completeURI, err := ParseSnapshotURIIdentity(originalLocation); err == nil && completeURI {
		rebaser.originalIdentity = &identity
	}
	return rebaser
}

func (r snapshotRootRebaser) rebasePath(src string) string {
	if src == "" {
		return src
	}
	normalized := NormalizeSnapshotObjectPath(src)
	if r.oldRoot == r.newRoot {
		if r.originalIdentity != nil {
			// Same-prefix moves previously preserved URI spelling in restore
			// fingerprints. Keep non-origin references unchanged for those jobs.
			identity, completeURI, err := ParseSnapshotURIIdentity(src)
			if err != nil || !completeURI || identity != *r.originalIdentity {
				return src
			}
		}
		// A bucket-only move still needs to discard the original URI identity.
		return normalized
	}
	rebased := RebaseObjectPath(normalized, r.oldRoot, r.newRoot)
	if rebased != normalized {
		return rebased
	}
	return src
}

func (r snapshotRootRebaser) rebaseManifestPath(src string) (string, error) {
	if src == "" {
		return "", nil
	}
	if !strings.HasPrefix(strings.TrimSpace(src), "{") {
		return r.rebasePath(src), nil
	}
	// StorageV3 manifest_path is a packed value whose base_path must be rebased
	// and then marshaled back without changing the packed version.
	basePath, version, err := storagev2.UnmarshalManifestPath(src)
	if err != nil {
		return "", merr.WrapErrDataIntegrity(err, "failed to parse manifest path")
	}
	rebasedBasePath := r.rebasePath(basePath)
	if rebasedBasePath == basePath {
		return src, nil
	}
	return storagev2.MarshalManifestPath(rebasedBasePath, version), nil
}

// RebaseSelfContainedSnapshotMetadata rewrites top-level manifest references in
// a relocated self-contained snapshot metadata message.
func RebaseSelfContainedSnapshotMetadata(metadata *datapb.SnapshotMetadata, oldRoot, newRoot string) error {
	if metadata == nil {
		return nil
	}
	rebaser := newSnapshotRootRebaser(oldRoot, newRoot, metadata.GetSnapshotInfo().GetS3Location())
	for i, manifestPath := range metadata.GetManifestList() {
		metadata.ManifestList[i] = rebaser.rebasePath(manifestPath)
	}
	for _, storageManifest := range metadata.GetStoragev2ManifestList() {
		if storageManifest == nil {
			continue
		}
		rebasedManifest, err := rebaser.rebaseManifestPath(storageManifest.GetManifest())
		if err != nil {
			return err
		}
		storageManifest.Manifest = rebasedManifest
	}
	return nil
}

// RebaseSelfContainedSnapshotSegments rewrites segment file references in a
// relocated self-contained snapshot.
func RebaseSelfContainedSnapshotSegments(
	segments []*datapb.SegmentDescription,
	oldRoot, newRoot, originalLocation string,
) error {
	rebaser := newSnapshotRootRebaser(oldRoot, newRoot, originalLocation)
	for _, segment := range segments {
		if segment == nil {
			continue
		}
		includeManifestOwned := segment.GetStorageVersion() < storageV3
		if err := RewriteSegmentFilePaths(segment, includeManifestOwned, includeManifestOwned, func(src, _ string) (string, error) {
			return rebaser.rebasePath(src), nil
		}); err != nil {
			return err
		}
		if !includeManifestOwned {
			// StorageV3 text index stats typically store full object paths
			// (<base>/_stats/text_index.<fieldID>/...); rebase oldRoot-prefixed
			// paths while keeping manifest-relative filenames unchanged.
			if err := RewriteTextIndexPaths(segment, func(src, _ string) (string, error) {
				return rebaser.rebasePath(src), nil
			}); err != nil {
				return err
			}
		}
		rebasedManifest, err := rebaser.rebaseManifestPath(segment.GetManifestPath())
		if err != nil {
			return err
		}
		segment.ManifestPath = rebasedManifest
	}
	return nil
}

// RebaseSegmentManifestPaths rewrites manifest paths for a relocated snapshot.
func RebaseSegmentManifestPaths(
	manifestPaths []string,
	metadataFilePath string,
	originalLocation string,
) ([]string, error) {
	if len(manifestPaths) == 0 {
		return nil, nil
	}
	newRoot, newFound := DeriveSnapshotRootPath(metadataFilePath)
	if !newFound {
		return append([]string(nil), manifestPaths...), nil
	}
	oldRoot, oldFound := DeriveSnapshotRootPath(originalLocation)
	if !oldFound {
		return append([]string(nil), manifestPaths...), nil
	}
	if oldRoot == newRoot {
		if _, completeOriginURI, err := ParseSnapshotURIIdentity(originalLocation); err != nil || !completeOriginURI {
			return append([]string(nil), manifestPaths...), nil
		}
	}
	rebaser := newSnapshotRootRebaser(oldRoot, newRoot, originalLocation)
	rebased := make([]string, len(manifestPaths))
	for i, manifestPath := range manifestPaths {
		rebased[i] = rebaser.rebasePath(manifestPath)
	}
	return rebased, nil
}

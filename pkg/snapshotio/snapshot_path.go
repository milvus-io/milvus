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

package snapshotio

import (
	"net/url"
	"path"
	"path/filepath"
	"strings"

	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/snapshotio/format"
	"github.com/milvus-io/milvus/pkg/v3/storagev2"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func hasURITransportScheme(raw string) bool {
	return strings.Contains(raw, "://")
}

func canonicalForeignScheme(scheme string) string {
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

func normalizeSnapshotObjectPath(objectPath string) string {
	if hasURITransportScheme(objectPath) {
		if _, key, _, err := format.ParseObjectURI(objectPath, false); err == nil {
			return key
		}
	}
	return objectPath
}

// snapshotTargetObjectURI retains the target's transport and authority. Storage
// clients and credentials belong to the caller, not the URI builder.
func snapshotTargetObjectURI(target, key string) (string, error) {
	bucket, root, endpoint, err := format.ParseObjectURI(target, true)
	if err != nil {
		return "", err
	}
	if err := format.ValidateObjectKey(key); err != nil {
		return "", err
	}
	if bucket == "" {
		// Preserve the existing absolute-path contract for local adapters.
		if !filepath.IsAbs(target) {
			return "", merr.WrapErrParameterInvalidMsg("target requires a complete URI or absolute local path")
		}
		return key, nil
	}
	u, _ := url.Parse(target) // Already validated by format.ParseObjectURI.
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

func validateSnapshotObjectPathShape(fieldName string, objectPath string) (string, error) {
	if objectPath == "" {
		return "", merr.WrapErrParameterMissingMsg("%s is required", fieldName)
	}
	if !hasURITransportScheme(objectPath) {
		if err := format.ValidateObjectKey(objectPath); err != nil {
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
	bucket, _, _, err := format.ParseObjectURI(objectPath, false)
	if err != nil {
		return "", merr.WrapErrParameterInvalidErr(err, "%s is invalid", fieldName)
	}
	return bucket, nil
}

func validateSnapshotObjectPathForBucket(fieldName string, objectPath string, expectedBucket string) error {
	actualBucket, err := validateSnapshotObjectPathShape(fieldName, objectPath)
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

// redactSnapshotObjectPath removes embedded URI credentials before logging.
func redactSnapshotObjectPath(objectPath string) string {
	if !hasURITransportScheme(objectPath) {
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

func normalizeSnapshotPathReference(filePath string) (string, error) {
	if filePath == "" {
		return "", nil
	}
	if !hasURITransportScheme(filePath) {
		if err := format.ValidateObjectKey(filePath); err != nil {
			return "", merr.WrapErrDataIntegrityMsg(
				"invalid snapshot object path %q",
				redactSnapshotObjectPath(filePath),
			)
		}
		return filePath, nil
	}
	_, objectKey, _, err := format.ParseObjectURI(filePath, false)
	if err != nil {
		return "", merr.WrapErrDataIntegrityMsg(
			"invalid snapshot object path %q",
			redactSnapshotObjectPath(filePath),
		)
	}
	return objectKey, nil
}

func validateSnapshotPathReference(filePath string) error {
	_, err := normalizeSnapshotPathReference(filePath)
	return err
}

type snapshotURIIdentity struct{ scheme, bucket, endpoint string }

func parseSnapshotURIIdentity(objectPath string) (snapshotURIIdentity, bool, error) {
	if !hasURITransportScheme(objectPath) {
		return snapshotURIIdentity{}, false, nil
	}
	bucket, _, endpoint, err := format.ParseObjectURI(objectPath, false)
	if err != nil {
		return snapshotURIIdentity{}, false, merr.WrapErrDataIntegrityMsg(
			"invalid snapshot object path %q",
			redactSnapshotObjectPath(objectPath),
		)
	}
	scheme, _, _ := strings.Cut(objectPath, "://")
	return snapshotURIIdentity{
		scheme:   canonicalForeignScheme(scheme),
		bucket:   bucket,
		endpoint: strings.ToLower(endpoint),
	}, true, nil
}

func validateSnapshotURIIdentity(source snapshotURIIdentity, objectPath string) error {
	identity, completeURI, err := parseSnapshotURIIdentity(objectPath)
	if err != nil || !completeURI {
		return err
	}
	if identity == source {
		return nil
	}
	return merr.WrapErrDataIntegrityMsg(
		"snapshot object URI %q does not match metadata source storage",
		redactSnapshotObjectPath(objectPath),
	)
}

func validateSelfContainedSnapshotMetadata(
	metadataFilePath string,
	metadata *datapb.SnapshotMetadata,
	segments []*datapb.SegmentDescription,
) error {
	root, found := deriveSnapshotRootPath(metadataFilePath)
	if !found {
		return merr.WrapErrDataIntegrityMsg("cannot derive snapshot root from metadata path %q", metadataFilePath)
	}
	root = normalizeSnapshotObjectPath(root)
	dataRoot := path.Join(root, exportedSnapshotFilesPath)

	checkPathUnderRoot := func(filePath, allowedRoot, rootName string) error {
		if filePath == "" {
			return nil
		}
		normalized, err := normalizeSnapshotPathReference(filePath)
		if err != nil {
			return err
		}
		if isSnapshotPathUnderRoot(normalized, allowedRoot) {
			return nil
		}
		return merr.WrapErrDataIntegrityMsg(
			"path %q is outside %s %q",
			redactSnapshotObjectPath(filePath),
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

	if err := checkSnapshotMetadataPaths(metadata, checkSnapshotPath, checkDataPath); err != nil {
		return err
	}
	for _, segment := range segments {
		if err := checkSegmentSnapshotPaths(segment, checkDataPath, validateSnapshotPathReference); err != nil {
			return err
		}
	}
	return nil
}

func validateExternalSnapshotPaths(
	metadataFilePath string,
	snapshot *snapshotData,
	refs []SnapshotFileRef,
) error {
	if snapshot == nil {
		return merr.WrapErrDataIntegrityMsg("snapshot cannot be nil")
	}
	sourceIdentity, completeSourceURI, err := parseSnapshotURIIdentity(metadataFilePath)
	if err != nil {
		return err
	}
	root, found := deriveSnapshotRootPath(metadataFilePath)
	if !found {
		return merr.WrapErrDataIntegrityMsg("cannot derive snapshot root from metadata path")
	}
	root = normalizeSnapshotObjectPath(root)
	dataRoot := root
	if snapshot.Layout == datapb.SnapshotLayout_SnapshotLayoutSelfContained {
		dataRoot = path.Join(root, exportedSnapshotFilesPath)
	}
	for _, manifestPath := range snapshot.ManifestPaths {
		if completeSourceURI {
			if err := validateSnapshotURIIdentity(sourceIdentity, manifestPath); err != nil {
				return err
			}
		}
		normalized, err := normalizeSnapshotPathReference(manifestPath)
		if err != nil {
			return err
		}
		if !isSnapshotPathUnderRoot(normalized, root) {
			return merr.WrapErrDataIntegrityMsg(
				"snapshot manifest path %q is outside source root %q",
				redactSnapshotObjectPath(manifestPath),
				root,
			)
		}
	}
	for _, ref := range refs {
		if completeSourceURI {
			if err := validateSnapshotURIIdentity(sourceIdentity, ref.Path); err != nil {
				return err
			}
		}
		if !isSnapshotPathUnderRoot(ref.NormalizedPath, dataRoot) {
			return merr.WrapErrDataIntegrityMsg(
				"snapshot data path %q is outside source root %q",
				redactSnapshotObjectPath(ref.Path),
				dataRoot,
			)
		}
	}
	return nil
}

func deriveSnapshotRootPath(snapshotS3Location string) (root string, found bool) {
	locationPath := snapshotS3Location
	if hasURITransportScheme(snapshotS3Location) {
		parsed, err := url.Parse(snapshotS3Location)
		if err != nil || parsed.Scheme == "" || parsed.Host == "" {
			return "", false
		}
		if _, objectKey, _, parseErr := format.ParseObjectURI(snapshotS3Location, false); parseErr == nil {
			locationPath = objectKey
		} else {
			locationPath = strings.TrimPrefix(parsed.Path, "/")
		}
	}

	cleanLocation := path.Clean(locationPath)
	if cleanLocation == "." {
		return "", false
	}

	root, _, _, found = format.SnapshotBundleAnchor(cleanLocation)
	return root, found
}

func validateSnapshotMetadataLocation(metadataFilePath string, snapshotInfo *datapb.SnapshotInfo) error {
	normalizedPath, err := normalizeSnapshotPathReference(metadataFilePath)
	if err != nil {
		return err
	}
	_, collectionID, snapshotID, found := format.SnapshotBundleAnchor(normalizedPath)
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

func isSnapshotPathUnderRoot(filePath, root string) bool {
	cleanPath := path.Clean(filePath)
	cleanRoot := path.Clean(root)
	if cleanRoot == "." || cleanRoot == "/" {
		return true
	}
	return cleanPath == cleanRoot || strings.HasPrefix(cleanPath, cleanRoot+"/")
}

func checkSnapshotMetadataPaths(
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
	basePath, _, err := unmarshalManifestPath(manifestPath)
	if err != nil {
		return merr.WrapErrDataIntegrity(err, "failed to parse manifest path")
	}
	return checkPath(basePath)
}

func checkSegmentSnapshotPaths(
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

type snapshotRootRebaser struct {
	oldRoot      string
	newRoot      string
	sourceURI    snapshotURIIdentity
	hasSourceURI bool
}

func newSnapshotRootRebaser(oldRoot, newRoot, originalLocation string) snapshotRootRebaser {
	rebaser := snapshotRootRebaser{oldRoot: oldRoot, newRoot: newRoot}
	if identity, ok, err := parseSnapshotURIIdentity(originalLocation); err == nil && ok {
		rebaser.sourceURI = identity
		rebaser.hasSourceURI = true
	}
	return rebaser
}

func (r snapshotRootRebaser) rebasePath(src string) string {
	if src == "" {
		return ""
	}
	if hasURITransportScheme(src) {
		identity, ok, err := parseSnapshotURIIdentity(src)
		if err != nil || !ok || !r.hasSourceURI || identity != r.sourceURI {
			return src
		}
		src = normalizeSnapshotObjectPath(src)
	}
	return format.RebaseObjectPath(src, r.oldRoot, r.newRoot)
}

func (r snapshotRootRebaser) rebaseManifestPath(src string) (string, error) {
	if src == "" {
		return "", nil
	}
	if !strings.HasPrefix(strings.TrimSpace(src), "{") {
		return r.rebasePath(src), nil
	}
	basePath, version, err := unmarshalManifestPath(src)
	if err != nil {
		return "", err
	}
	rebasedBasePath := r.rebasePath(basePath)
	if rebasedBasePath == basePath {
		return src, nil
	}
	return storagev2.MarshalManifestPath(rebasedBasePath, version), nil
}

func (r snapshotRootRebaser) rebaseSegment(segment *datapb.SegmentDescription) error {
	includeManifestOwned := segment.GetStorageVersion() < storageV3
	if err := rewriteSegmentFilePaths(segment, true, includeManifestOwned, func(src, _ string) (string, error) {
		return r.rebasePath(src), nil
	}); err != nil {
		return err
	}
	if segment.GetManifestPath() != "" {
		rewritten, err := r.rebaseManifestPath(segment.GetManifestPath())
		if err != nil {
			return merr.Wrapf(err, "failed to rebase manifest path for segment %d", segment.GetSegmentId())
		}
		segment.ManifestPath = rewritten
	}
	return nil
}

func rebaseSelfContainedSnapshotMetadata(metadata *datapb.SnapshotMetadata, oldRoot, newRoot string) error {
	if metadata == nil {
		return merr.WrapErrDataIntegrityMsg("snapshot metadata cannot be nil")
	}
	rebaser := newSnapshotRootRebaser(oldRoot, newRoot, metadata.GetSnapshotInfo().GetS3Location())
	for i, manifestPath := range metadata.GetManifestList() {
		metadata.ManifestList[i] = rebaser.rebasePath(manifestPath)
	}
	for i, manifest := range metadata.GetStoragev2ManifestList() {
		if manifest == nil {
			return merr.WrapErrDataIntegrityMsg("storage v2 manifest at index %d cannot be nil", i)
		}
		rewritten, err := rebaser.rebaseManifestPath(manifest.GetManifest())
		if err != nil {
			return merr.Wrapf(err, "failed to rebase storage v2 manifest for segment %d", manifest.GetSegmentId())
		}
		manifest.Manifest = rewritten
	}
	return nil
}

func rebaseSelfContainedSnapshotData(snapshot *snapshotData, oldRoot, newRoot string) error {
	if snapshot == nil {
		return merr.WrapErrDataIntegrityMsg("snapshot cannot be nil")
	}
	originalLocation := snapshot.originalLocation
	if originalLocation == "" {
		originalLocation = snapshot.SnapshotInfo.GetS3Location()
	}
	rebaser := newSnapshotRootRebaser(oldRoot, newRoot, originalLocation)
	for i, segment := range snapshot.Segments {
		if segment == nil {
			return merr.WrapErrDataIntegrityMsg("snapshot segment at index %d cannot be nil", i)
		}
		if err := rebaser.rebaseSegment(segment); err != nil {
			return err
		}
	}
	return nil
}

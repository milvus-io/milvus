// Copyright 2026 Zilliz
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

package storagev2

import (
	"encoding/json"
	"fmt"
	"path"
	"slices"
	"strconv"
	"strings"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
)

const (
	ManifestDir            = "_metadata"
	ManifestFileNamePrefix = "manifest-"
	ManifestFileNameSuffix = ".avro"
	// ManifestEarliest points to the earliest version (empty), used when writing a new segment.
	ManifestEarliest int64 = 0
	// TextIndexStatPrefix is the manifest _stats subdirectory prefix for text index files.
	TextIndexStatPrefix = "text_index."
	// JSONKeyStatPrefix is the manifest _stats subdirectory prefix for JSON key stats files.
	JSONKeyStatPrefix = "json_stats."
)

type ManifestJSON struct {
	ManifestVersion int64  `json:"ver"`
	BasePath        string `json:"base_path"`
	// Size is the byte size of the manifest object of this revision, recorded
	// when the revision was committed, or 0 when unknown. It lets a read skip
	// asking storage for the size and is not part of the revision identity.
	Size int64 `json:"size,omitempty"`
}

func MarshalManifestPath(base string, version int64) string {
	data, _ := json.Marshal(ManifestJSON{ManifestVersion: version, BasePath: base})
	return string(data)
}

// ParseManifestPath unmarshals a manifest descriptor JSON into a ManifestJSON.
func ParseManifestPath(manifestPath string) (ManifestJSON, error) {
	var manifest ManifestJSON
	err := json.Unmarshal([]byte(manifestPath), &manifest)
	return manifest, err
}

// CommittedManifestPath returns the manifest path of a committed revision,
// recording size, the byte size of its manifest object, so later reads can skip
// asking storage for it. Local storage records no size: a local read learns it
// at no cost.
func CommittedManifestPath(basePath string, version, size int64, storageType string) string {
	manifest := ManifestJSON{ManifestVersion: version, BasePath: basePath}
	if size > 0 && storageType != "local" {
		manifest.Size = size
	}
	data, _ := json.Marshal(manifest)
	return string(data)
}

// UnmarshalManifestPath leaves error classification to the consuming boundary.
func UnmarshalManifestPath(descriptor string) (string, int64, error) {
	var value ManifestJSON
	if err := json.Unmarshal([]byte(descriptor), &value); err != nil {
		return "", 0, err
	}
	return value.BasePath, value.ManifestVersion, nil
}

// CommittedManifestBasePath parses descriptor and returns its non-blank base
// path when it references a committed revision (ver > ManifestEarliest).
// ManifestEarliest (0), negative selectors, blank base paths, and malformed
// descriptors return ("", false).
func CommittedManifestBasePath(descriptor string) (string, bool) {
	if descriptor == "" {
		return "", false
	}
	base, version, err := UnmarshalManifestPath(descriptor)
	if err != nil || strings.TrimSpace(base) == "" || version <= ManifestEarliest {
		return "", false
	}
	return base, true
}

// HasCommittedManifestPath reports whether descriptor is a valid manifest
// descriptor referencing a committed revision (non-blank base_path and
// ver > ManifestEarliest). ManifestEarliest (0), negative selectors, blank
// base paths, and malformed descriptors return false.
func HasCommittedManifestPath(descriptor string) bool {
	_, ok := CommittedManifestBasePath(descriptor)
	return ok
}

// IsManifestOwnedStatsFiles reports whether every path in files belongs to the
// committed V3 segment's manifest-owned stats directory
// (`<basePath>/_stats/<statPrefix><fieldID>/...`).
//
// For JSON key stats (`JSONKeyStatPrefix`), clean V3-relative paths (such as
// `meta.json` or `shared_key_index/0`, which BuildJSONKeyStatsBasePath always
// resolves under `<basePath>/_stats/json_stats.<fieldID>/` for manifest-backed
// segments) are also manifest-owned.
//
// For text index stats (`TextIndexStatPrefix`), clean single-segment bare
// filenames (such as `index.v3` persisted by older v3.0.x coordinators via
// ExtractTextLogFilenames after writing under `<basePath>/_stats/text_index.<fieldID>/`)
// are also manifest-owned. Explicit external paths containing `/` (such as
// `files/text_log/...`) or multi-segment relative paths are rejected.
func IsManifestOwnedStatsFiles(basePath, statPrefix string, fieldID int64, files []string) bool {
	if len(files) == 0 || strings.TrimSpace(basePath) == "" {
		return false
	}
	trimmedBase := strings.TrimRight(basePath, "/")
	dir := trimmedBase + "/_stats/" + statPrefix + strconv.FormatInt(fieldID, 10) + "/"
	allowRelative := statPrefix == JSONKeyStatPrefix
	allowBareFilename := statPrefix == TextIndexStatPrefix
	baseFirstSeg := firstPathSegment(trimmedBase)

	for _, file := range files {
		if file == "" {
			return false
		}
		if strings.HasPrefix(file, dir) {
			rel := file[len(dir):]
			if rel == "" || hasParentTraversal(rel) {
				return false
			}
			continue
		}
		if allowBareFilename && isCleanBareFilename(file) {
			continue
		}
		if !allowRelative || !isV3RelativeStatsFile(file, baseFirstSeg) {
			return false
		}
	}
	return true
}

func isCleanBareFilename(file string) bool {
	if file == "" || file == "." || file == ".." {
		return false
	}
	if strings.TrimSpace(file) != file {
		return false
	}
	if strings.ContainsAny(file, "/\\") || strings.Contains(file, "://") {
		return false
	}
	return true
}

func firstPathSegment(p string) string {
	if p == "" || strings.HasPrefix(p, "/") {
		return ""
	}
	seg, _, _ := strings.Cut(p, "/")
	return seg
}

func hasParentTraversal(rel string) bool {
	for rest := rel; ; {
		seg, after, found := strings.Cut(rest, "/")
		if seg == "" || seg == "." || seg == ".." {
			return true
		}
		if !found {
			return false
		}
		rest = after
	}
}

func isV3RelativeStatsFile(file, baseFirstSeg string) bool {
	if strings.HasPrefix(file, "/") || strings.Contains(file, "://") {
		return false
	}
	if !strings.ContainsRune(file, '/') {
		return file != "." && file != ".."
	}
	first := ""
	for rest := file; ; {
		seg, after, found := strings.Cut(rest, "/")
		if first == "" {
			first = seg
		}
		if seg == "" || seg == "." || seg == ".." {
			return false
		}
		if seg == "_stats" || seg == "json_key_index" || slices.Contains(common.InternalStorageRootSegments, seg) {
			return false
		}
		if !found {
			break
		}
		rest = after
	}
	if baseFirstSeg != "" && first == baseFirstSeg {
		return false
	}
	return true
}

// ManifestObjectPath preserves the literal base key, including repeated separators.
func ManifestObjectPath(base string, version int64) string {
	return fmt.Sprintf("%s/%s/%s%d%s", base, ManifestDir, ManifestFileNamePrefix, version, ManifestFileNameSuffix)
}

type ManifestIndexInfo struct {
	ColumnName                string
	IndexName                 string
	IndexType                 string
	Path                      string
	FieldID                   int64
	IndexID                   int64
	BuildID                   int64
	IndexVersion              int64
	NumRows                   int64
	SerializedSize            int64
	MemSize                   int64
	CurrentIndexVersion       int32
	CurrentScalarIndexVersion int32
	IndexStorePathVersion     indexpb.IndexStorePathVersion
	IndexFileKeys             []string
	Properties                map[string]string
}

// MatchesSegmentPath verifies the resolved artifact root of a pinned index.
func (i ManifestIndexInfo) MatchesSegmentPath(rootPath string, collectionID, partitionID, segmentID int64, manifestPath string) bool {
	builder := metautil.NewIndexPathBuilder(rootPath, i.IndexStorePathVersion,
		collectionID, partitionID, segmentID, i.BuildID, i.IndexVersion).WithManifestPath(manifestPath)
	if metautil.IsSegmentRooted(i.IndexStorePathVersion) {
		return i.Path == builder.BuildPrefix()
	}
	return path.Clean(i.Path) == builder.BuildPrefix()
}

// FilePaths resolves plain file keys without letting one escape its artifact root.
func (i ManifestIndexInfo) FilePaths() ([]string, bool) {
	if i.Path == "" || len(i.IndexFileKeys) == 0 {
		return nil, false
	}
	filePaths := make([]string, 0, len(i.IndexFileKeys))
	for _, fileKey := range i.IndexFileKeys {
		// Index file keys are plain file names under Path. Reject anything that
		// could escape the artifact directory of a manifest we did not write.
		if fileKey == "" || path.IsAbs(fileKey) || path.Base(fileKey) != fileKey || fileKey == "." || fileKey == ".." {
			return nil, false
		}
		if metautil.IsSegmentRooted(i.IndexStorePathVersion) {
			filePaths = append(filePaths, strings.TrimRight(i.Path, "/")+"/"+fileKey)
		} else {
			filePaths = append(filePaths, path.Join(i.Path, fileKey))
		}
	}
	return filePaths, true
}

// ManifestIndexFilePathInfo projects one manifest index entry into the load
// metadata QueryNode consumes. It returns false for an entry that cannot
// produce a safe file list, which the caller treats as "no manifest artifact".
func ManifestIndexFilePathInfo(segmentID int64, manifestIndex ManifestIndexInfo) (*indexpb.IndexFilePathInfo, bool) {
	if manifestIndex.IndexName == "" || manifestIndex.IndexType == "" ||
		manifestIndex.IndexStorePathVersion < indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_BUILD_ROOTED ||
		manifestIndex.NumRows < 0 || manifestIndex.SerializedSize < 0 || manifestIndex.MemSize < 0 {
		return nil, false
	}

	filePaths, ok := manifestIndex.FilePaths()
	if !ok {
		return nil, false
	}

	return &indexpb.IndexFilePathInfo{
		SegmentID:                 segmentID,
		FieldID:                   manifestIndex.FieldID,
		IndexID:                   manifestIndex.IndexID,
		BuildID:                   manifestIndex.BuildID,
		IndexName:                 manifestIndex.IndexName,
		IndexType:                 manifestIndex.IndexType,
		IndexParams:               []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: manifestIndex.IndexType}},
		IndexFilePaths:            filePaths,
		SerializedSize:            uint64(manifestIndex.SerializedSize),
		MemSize:                   uint64(manifestIndex.MemSize),
		IndexVersion:              manifestIndex.IndexVersion,
		NumRows:                   manifestIndex.NumRows,
		CurrentIndexVersion:       manifestIndex.CurrentIndexVersion,
		CurrentScalarIndexVersion: manifestIndex.CurrentScalarIndexVersion,
		EncryptionState:           manifestIndex.EncryptionState(),
		IndexStorePathVersion:     manifestIndex.IndexStorePathVersion,
	}, true
}

// IndexEncryptionProperties records facts about this artifact, not collection configuration.
func IndexEncryptionProperties(state indexpb.IndexEncryptionState) map[string]string {
	switch state {
	case indexpb.IndexEncryptionState_INDEX_ENCRYPTION_PLAIN:
		return map[string]string{"milvus.index.encryption_state": "plain"}
	case indexpb.IndexEncryptionState_INDEX_ENCRYPTION_ENCRYPTED:
		return map[string]string{"milvus.index.encryption_state": "encrypted"}
	default:
		return nil
	}
}

// EncryptionState treats absent or unrecognized historical properties as unknown.
func (i ManifestIndexInfo) EncryptionState() indexpb.IndexEncryptionState {
	switch i.Properties["milvus.index.encryption_state"] {
	case "plain":
		return indexpb.IndexEncryptionState_INDEX_ENCRYPTION_PLAIN
	case "encrypted":
		return indexpb.IndexEncryptionState_INDEX_ENCRYPTION_ENCRYPTED
	default:
		return indexpb.IndexEncryptionState_INDEX_ENCRYPTION_UNKNOWN
	}
}

// ManifestIndexFilePathInfoForSegment validates resolved reader paths against the
// owning segment and storage root. Writers use ManifestIndexFilePathInfo for
// staged relative paths, before milvus-storage resolves them.
func ManifestIndexFilePathInfoForSegment(rootPath string, manifestPath string, collectionID, partitionID, segmentID int64,
	entry ManifestIndexInfo,
) (*indexpb.IndexFilePathInfo, bool) {
	if !entry.MatchesSegmentPath(rootPath, collectionID, partitionID, segmentID, manifestPath) {
		return nil, false
	}
	return ManifestIndexFilePathInfo(segmentID, entry)
}

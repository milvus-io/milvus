package metautil

import (
	"encoding/json"
	"path"
	"strconv"
	"strings"
	"unique"

	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const pathSep = "/"

func BuildInsertLogPath(rootPath string, collectionID, partitionID, segmentID, fieldID, logID typeutil.UniqueID) string {
	k := JoinIDPath(collectionID, partitionID, segmentID, fieldID, logID)
	return path.Join(rootPath, common.SegmentInsertLogPath, k)
}

func ParseInsertLogPath(path string) (collectionID, partitionID, segmentID, fieldID, logID typeutil.UniqueID, ok bool) {
	infos := strings.Split(path, pathSep)
	l := len(infos)
	if l < 6 {
		ok = false
		return
	}
	var err error
	if collectionID, err = strconv.ParseInt(infos[l-5], 10, 64); err != nil {
		return 0, 0, 0, 0, 0, false
	}
	if partitionID, err = strconv.ParseInt(infos[l-4], 10, 64); err != nil {
		return 0, 0, 0, 0, 0, false
	}
	if segmentID, err = strconv.ParseInt(infos[l-3], 10, 64); err != nil {
		return 0, 0, 0, 0, 0, false
	}
	if fieldID, err = strconv.ParseInt(infos[l-2], 10, 64); err != nil {
		return 0, 0, 0, 0, 0, false
	}
	if logID, err = strconv.ParseInt(infos[l-1], 10, 64); err != nil {
		return 0, 0, 0, 0, 0, false
	}
	ok = true
	return
}

func GetSegmentIDFromInsertLogPath(logPath string) typeutil.UniqueID {
	return getSegmentIDFromPath(logPath, 3)
}

func BuildStatsLogPath(rootPath string, collectionID, partitionID, segmentID, fieldID, logID typeutil.UniqueID) string {
	k := JoinIDPath(collectionID, partitionID, segmentID, fieldID, logID)
	return path.Join(rootPath, common.SegmentStatslogPath, k)
}

func BuildBm25LogPath(rootPath string, collectionID, partitionID, segmentID, fieldID, logID typeutil.UniqueID) string {
	k := JoinIDPath(collectionID, partitionID, segmentID, fieldID, logID)
	return path.Join(rootPath, common.SegmentBm25LogPath, k)
}

func GetSegmentIDFromStatsLogPath(logPath string) typeutil.UniqueID {
	return getSegmentIDFromPath(logPath, 3)
}

func BuildDeltaLogPath(rootPath string, collectionID, partitionID, segmentID, logID typeutil.UniqueID) string {
	k := JoinIDPath(collectionID, partitionID, segmentID, logID)
	return path.Join(rootPath, common.SegmentDeltaLogPath, k)
}

// BuildDeltaLogPathV3 builds a deltalog path under the segment's basePath/_delta/ directory.
// This places the deltalog alongside the insert data instead of under a separate delta_log/ prefix.
// The resulting path is: {basePath}/_delta/{logID}
func BuildDeltaLogPathV3(basePath string, logID typeutil.UniqueID) string {
	return path.Join(basePath, "_delta", strconv.FormatInt(logID, 10))
}

func GetSegmentIDFromDeltaLogPath(logPath string) typeutil.UniqueID {
	return getSegmentIDFromPath(logPath, 2)
}

func getSegmentIDFromPath(logPath string, segmentIndex int) typeutil.UniqueID {
	infos := strings.Split(logPath, pathSep)
	l := len(infos)
	if l < segmentIndex {
		return 0
	}

	v, err := strconv.ParseInt(infos[l-segmentIndex], 10, 64)
	if err != nil {
		return 0
	}
	return v
}

// JoinIDPath joins ids to path format.
func JoinIDPath(ids ...typeutil.UniqueID) string {
	idStr := make([]string, 0, len(ids))
	for _, id := range ids {
		idStr = append(idStr, strconv.FormatInt(id, 10))
	}
	return path.Join(idStr...)
}

// ExtractTextLogFilenames extracts only filenames from full paths to save space.
// It modifies the TextStatsLogs map in place, compressing full paths to filenames.
func ExtractTextLogFilenames(textStatsLogs map[int64]*datapb.TextIndexStats) {
	for _, textStats := range textStatsLogs {
		if textStats == nil {
			continue
		}
		filenames := make([]string, 0, len(textStats.GetFiles()))
		for _, fullPath := range textStats.GetFiles() {
			idx := strings.LastIndex(fullPath, pathSep)
			if idx < 0 {
				filenames = append(filenames, fullPath)
			} else {
				filenames = append(filenames, fullPath[idx+1:])
			}
		}
		textStats.Files = filenames
	}
}

// BuildTextIndexPrefix returns the remote base path for text index files.
// Format: {rootPath}/text_log/{buildID}/{version}/{collID}/{partID}/{segID}/{fieldID}
func BuildTextIndexPrefix(rootPath string, buildID, version, collectionID, partitionID, segmentID, fieldID int64) string {
	return path.Join(rootPath, common.TextIndexPath,
		strconv.FormatInt(buildID, 10), strconv.FormatInt(version, 10),
		strconv.FormatInt(collectionID, 10), strconv.FormatInt(partitionID, 10),
		strconv.FormatInt(segmentID, 10), strconv.FormatInt(fieldID, 10))
}

// BuildStatsFilePaths normalizes stats files to full object keys.
// TextMatch stats upload returns relative filenames; this helper also tolerates
// already-full paths for compatibility with older/intermediate producers.
func BuildStatsFilePaths(basePath string, files []string) []string {
	result := make([]string, 0, len(files))
	if basePath == "" {
		return append(result, files...)
	}

	basePath = strings.TrimSuffix(basePath, pathSep)
	prefix := basePath + pathSep
	for _, file := range files {
		if strings.HasPrefix(file, prefix) {
			result = append(result, file)
			continue
		}
		result = append(result, path.Join(basePath, strings.TrimPrefix(file, pathSep)))
	}
	return result
}

// BuildJSONKeyStatsPrefix returns the remote base path for JSON key stats files.
// Format: {rootPath}/json_stats/{dataFormat}/{buildID}/{version}/{collID}/{partID}/{segID}/{fieldID}
func BuildJSONKeyStatsPrefix(rootPath string, dataFormat, buildID, version, collectionID, partitionID, segmentID, fieldID int64) string {
	return path.Join(rootPath, common.JSONStatsPath,
		strconv.FormatInt(dataFormat, 10),
		strconv.FormatInt(buildID, 10), strconv.FormatInt(version, 10),
		strconv.FormatInt(collectionID, 10), strconv.FormatInt(partitionID, 10),
		strconv.FormatInt(segmentID, 10), strconv.FormatInt(fieldID, 10))
}

// ExtractJSONKeyStatsRelativePaths strips V2/V3 JSON stats base paths before etcd storage.
// JSON stats files may have nested relative paths (for example shared_key_index/file),
// so this keeps everything under the stats field directory instead of taking basename.
// It updates each stats.Files slice in place and interns the resulting relative paths.
func ExtractJSONKeyStatsRelativePaths(jsonKeyStats map[int64]*datapb.JsonKeyStats) {
	for _, stats := range jsonKeyStats {
		if stats == nil || len(stats.Files) == 0 {
			continue
		}
		for i, file := range stats.Files {
			stats.Files[i] = unique.Make(ExtractJSONKeyStatsRelativePath(file)).Value()
		}
	}
}

// ExtractJSONKeyStatsRelativePath converts a JSON stats file path to the relative
// path stored in SegmentInfo.JsonKeyStats.Files.
func ExtractJSONKeyStatsRelativePath(file string) string {
	if !strings.Contains(file, common.JSONStatsPath) && !strings.Contains(file, "_stats") {
		return file
	}
	for pos := 0; pos <= len(file); {
		relEnd := strings.IndexByte(file[pos:], '/')
		var segEnd int
		if relEnd < 0 {
			segEnd = len(file)
		} else {
			segEnd = pos + relEnd
		}
		seg := file[pos:segEnd]
		if segEnd < len(file) {
			switch seg {
			case common.JSONStatsPath:
				if tail, ok := skipPathSegments(file[segEnd+1:], 7); ok {
					return cleanRelativeTail(tail)
				}
			case "_stats":
				rest := file[segEnd+1:]
				if nextSlash := strings.IndexByte(rest, '/'); nextSlash >= 0 && strings.HasPrefix(rest[:nextSlash], "json_stats.") {
					return cleanRelativeTail(rest[nextSlash+1:])
				}
			}
		}
		if relEnd < 0 {
			break
		}
		pos = segEnd + 1
	}
	return file
}

// skipPathSegments advances past count '/'-delimited segments in s and returns
// the remainder after the count-th '/'.
func skipPathSegments(s string, count int) (string, bool) {
	for range count {
		idx := strings.IndexByte(s, '/')
		if idx < 0 {
			return "", false
		}
		s = s[idx+1:]
	}
	return s, true
}

// cleanRelativeTail matches path.Join(parts[k:]...) on the raw suffix after the
// k-th separator without allocating when the tail is already clean.
func cleanRelativeTail(tail string) string {
	trimmed := strings.TrimLeft(tail, pathSep)
	if trimmed == "" {
		return ""
	}
	return path.Clean(trimmed)
}

// BuildJSONKeyStatsV3Prefix returns the V3 remote base path for JSON key stats.
// Format: {segmentBasePath}/_stats/json_stats.{fieldID}
func BuildJSONKeyStatsV3Prefix(segmentBasePath string, fieldID int64) string {
	suffix := "_stats/json_stats." + strconv.FormatInt(fieldID, 10)
	if segmentBasePath == "" {
		return suffix
	}
	// The manifest base is a complete key; preserve literal remote components.
	return strings.TrimRight(segmentBasePath, "/") + "/" + suffix
}

// JSONStatsSegmentInfo is the segment metadata needed to derive a JSON stats base path.
type JSONStatsSegmentInfo interface {
	GetCollectionID() int64
	GetPartitionID() int64
	GetID() int64
	GetManifestPath() string
}

type manifestJSON struct {
	BasePath string `json:"base_path"`
}

func getManifestBasePath(manifestPath string) (string, bool) {
	if manifestPath == "" {
		return "", false
	}
	var manifest manifestJSON
	if err := json.Unmarshal([]byte(manifestPath), &manifest); err != nil || manifest.BasePath == "" {
		return "", false
	}
	return manifest.BasePath, true
}

// BuildJSONKeyStatsBasePath returns the base path for JSON key stats files.
// V2 segments use rootPath/json_stats/..., while V3 segments use
// segmentBasePath/_stats/json_stats.{fieldID}.
func BuildJSONKeyStatsBasePath(rootPath string, segInfo JSONStatsSegmentInfo, stats *datapb.JsonKeyStats) string {
	if basePath, ok := getManifestBasePath(segInfo.GetManifestPath()); ok {
		return BuildJSONKeyStatsV3Prefix(basePath, stats.GetFieldID())
	}
	return BuildJSONKeyStatsPrefix(rootPath,
		stats.GetJsonKeyStatsDataFormat(),
		stats.GetBuildID(), stats.GetVersion(),
		segInfo.GetCollectionID(), segInfo.GetPartitionID(), segInfo.GetID(), stats.GetFieldID())
}

// BuildJSONKeyStatsPaths reconstructs full JSON key stats paths for runtime users.
// It accepts relative paths and is idempotent for already-expanded V2/V3 paths.
func BuildJSONKeyStatsPaths(rootPath string, segInfo JSONStatsSegmentInfo, jsonKeyStats map[int64]*datapb.JsonKeyStats) {
	for _, stats := range jsonKeyStats {
		if stats == nil {
			continue
		}
		basePath := BuildJSONKeyStatsBasePath(rootPath, segInfo, stats)
		files := make([]string, 0, len(stats.GetFiles()))
		for _, file := range stats.GetFiles() {
			if IsJSONKeyStatsFullPath(file) {
				files = append(files, file)
			} else {
				files = append(files, path.Join(basePath, file))
			}
		}
		stats.Files = files
	}
}

// IsJSONKeyStatsFullPath reports whether file already includes a V2 or V3 JSON stats base path.
func IsJSONKeyStatsFullPath(file string) bool {
	parts := strings.Split(file, pathSep)
	for i, part := range parts {
		if part == common.JSONStatsPath {
			return true
		}
		if part == "_stats" && i+1 < len(parts) && strings.HasPrefix(parts[i+1], "json_stats.") {
			return true
		}
	}
	return false
}

// BuildTextLogPaths reconstructs full paths from filenames for text index logs.
// This function is compatible with both old version (full paths) and new version (filenames only).
func BuildTextLogPaths(rootPath string, collectionID, partitionID, segmentID typeutil.UniqueID, textStatsLogs map[int64]*datapb.TextIndexStats) {
	for _, textStats := range textStatsLogs {
		if textStats == nil {
			continue
		}
		prefix := BuildTextIndexPrefix(rootPath,
			textStats.GetBuildID(), textStats.GetVersion(),
			collectionID, partitionID, segmentID, textStats.GetFieldID())

		filenames := textStats.GetFiles()
		fullPaths := make([]string, 0, len(filenames))
		for _, filename := range filenames {
			// Check if filename is already a full path (compatible with old version)
			// If it contains the text_log path segment, treat it as a full path
			if strings.Contains(filename, common.TextIndexPath+pathSep) {
				fullPaths = append(fullPaths, filename)
			} else {
				// New version: filename only, need to join with prefix
				fullPaths = append(fullPaths, path.Join(prefix, filename))
			}
		}
		textStats.Files = fullPaths
	}
}

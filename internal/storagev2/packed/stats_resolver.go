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
	"context"
	"fmt"
	"path"
	"strconv"
	"strings"

	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/stage"
)

// compoundStatsLogIdx is the log index that identifies compound stats format.
// This mirrors storage.CompoundStatsType.LogIdx() == "1" but avoids
// importing internal/storage (which already imports this package).
const compoundStatsLogIdx = "1"

// StatsResolver resolves stat file paths from either a LOON manifest (V3)
// or legacy FieldBinlog arrays (V2). It caches the manifest FFI call
// so multiple stat lookups share a single read.
type StatsResolver struct {
	// Manifest-based (V3)
	manifestPath  string
	storageConfig *indexpb.StorageConfig
	talonStage    uint32

	// Legacy (V2)
	statslogs     []*datapb.FieldBinlog
	bm25Logs      []*datapb.FieldBinlog
	clusterLogs   []*datapb.FieldBinlog
	textStatsLogs map[int64]*datapb.TextIndexStats
	jsonKeyStats  map[int64]*datapb.JsonKeyStats

	// Lazy-loaded manifest cache
	manifestStats  map[string]ManifestStat
	manifestLoaded bool
	manifestErr    error
	manifestOrigin ManifestReadOrigin
}

// NewStatsResolver creates a StatsResolver. Pass a non-empty manifestPath
// for V3 (manifest-based) segments, or an empty string for V2 (legacy).
func NewStatsResolver(manifestPath string, storageConfig *indexpb.StorageConfig) *StatsResolver {
	return &StatsResolver{
		manifestPath:  manifestPath,
		storageConfig: storageConfig,
	}
}

// NewStatsResolverFromLoadInfo creates a fully-populated StatsResolver from a
// SegmentLoadInfo. This is the preferred constructor for QueryNode call sites.
// The Talon stage applies only to the manifest lookup, not the returned stats files.
func NewStatsResolverFromLoadInfo(loadInfo *querypb.SegmentLoadInfo) *StatsResolver {
	return &StatsResolver{
		manifestPath:  loadInfo.GetManifestPath(),
		storageConfig: CreateStorageConfig(),
		talonStage:    common.TalonStageManifest,
		statslogs:     loadInfo.GetStatslogs(),
		bm25Logs:      loadInfo.GetBm25Logs(),
		textStatsLogs: loadInfo.GetTextStatsLogs(),
		jsonKeyStats:  loadInfo.GetJsonKeyStatsLogs(),
	}
}

// WithLoadManifest reuses the stats decoded for this load operation.
func (r *StatsResolver) WithLoadManifest(ctx context.Context) *StatsResolver {
	return r.WithManifest(LoadManifestFromContext(ctx, r.manifestPath))
}

// WithManifest uses the provided revision if it matches the load info.
func (r *StatsResolver) WithManifest(manifest *LoadManifest) *StatsResolver {
	if manifest.Matches(r.manifestPath) {
		r.manifestStats = manifest.stats
		r.manifestErr = nil
		r.manifestLoaded = true
	}
	return r
}

// NewStatsResolverFromSegmentInfo creates a fully-populated StatsResolver from a
// datapb.SegmentInfo. This is the preferred constructor for DataNode call sites.
func NewStatsResolverFromSegmentInfo(info *datapb.SegmentInfo) *StatsResolver {
	return &StatsResolver{
		manifestPath:  info.GetManifestPath(),
		storageConfig: CreateStorageConfig(),
		statslogs:     info.GetStatslogs(),
		bm25Logs:      info.GetBm25Statslogs(),
		clusterLogs:   info.GetVectorClusterLogs(),
		textStatsLogs: info.GetTextStatsLogs(),
		jsonKeyStats:  info.GetJsonKeyStats(),
	}
}

func (r *StatsResolver) WithVectorClusterLogs(c []*datapb.FieldBinlog) *StatsResolver {
	r.clusterLogs = c
	return r
}

func (r *StatsResolver) WithStatslogs(s []*datapb.FieldBinlog) *StatsResolver {
	r.statslogs = s
	return r
}

func (r *StatsResolver) WithManifestReadOrigin(origin ManifestReadOrigin) *StatsResolver {
	r.manifestOrigin = origin
	return r
}

func (r *StatsResolver) WithBM25Logs(b []*datapb.FieldBinlog) *StatsResolver {
	r.bm25Logs = b
	return r
}

func (r *StatsResolver) WithTextStatsLogs(t map[int64]*datapb.TextIndexStats) *StatsResolver {
	r.textStatsLogs = t
	return r
}

func (r *StatsResolver) WithJSONKeyStats(j map[int64]*datapb.JsonKeyStats) *StatsResolver {
	r.jsonKeyStats = j
	return r
}

// isManifest returns true when stats come from a LOON manifest.
func (r *StatsResolver) isManifest() bool {
	return r.manifestPath != ""
}

// BloomFilterMetadata returns the PK stats paths and estimated memory size.
// The paths remain valid after Close.
func (m *LoadManifest) BloomFilterMetadata(pkFieldID int64) ([]string, int64) {
	stat := m.stats[fmt.Sprintf("bloom_filter.%d", pkFieldID)]
	return stat.bloomFilterPaths(), stat.bloomFilterMemorySize()
}

// BloomFilterPaths returns bloom filter file paths for a segment.
// Compound stats format is handled transparently — if a compound stats file
// is found, only that single path is returned.
func (r *StatsResolver) BloomFilterPaths(ctx context.Context, pkFieldID int64) ([]string, error) {
	if !r.isManifest() {
		return filterPKStatsBinlogs(r.statslogs, pkFieldID), nil
	}

	if err := r.loadManifest(ctx); err != nil {
		return nil, err
	}

	key := fmt.Sprintf("bloom_filter.%d", pkFieldID)
	return r.manifestStats[key].bloomFilterPaths(), nil
}

func (stat ManifestStat) bloomFilterPaths() []string {
	if len(stat.Paths) == 0 {
		return nil
	}
	for _, p := range stat.Paths {
		_, logidx := path.Split(p)
		if logidx == compoundStatsLogIdx {
			return []string{p}
		}
	}
	return stat.Paths
}

// BloomFilterMemorySize returns the estimated memory size for bloom filters.
// For manifest: reads memory_size metadata. For legacy: sums MemorySize from
// the FieldBinlog matching pkFieldID. Returns 0 if unavailable.
func (r *StatsResolver) BloomFilterMemorySize(ctx context.Context, pkFieldID int64) (int64, error) {
	if !r.isManifest() {
		var total int64
		for _, fb := range r.statslogs {
			if fb.FieldID == pkFieldID {
				for _, b := range fb.GetBinlogs() {
					total += b.GetMemorySize()
				}
			}
		}
		return total, nil
	}

	if err := r.loadManifest(ctx); err != nil {
		return 0, err
	}

	key := fmt.Sprintf("bloom_filter.%d", pkFieldID)
	return r.manifestStats[key].bloomFilterMemorySize(), nil
}

func (stat ManifestStat) bloomFilterMemorySize() int64 {
	memStr := stat.Metadata["memory_size"]
	if memStr == "" {
		return 0
	}
	memSize, err := strconv.ParseInt(memStr, 10, 64)
	if err != nil {
		return 0
	}
	return memSize
}

// BM25StatsPaths returns BM25 stat file paths grouped by field ID.
func (r *StatsResolver) BM25StatsPaths() (map[int64][]string, error) {
	if !r.isManifest() {
		return filterBM25Stats(r.bm25Logs), nil
	}

	if err := r.loadManifest(context.Background()); err != nil {
		return nil, err
	}

	result := make(map[int64][]string)
	for key, stat := range r.manifestStats {
		prefix, fieldID, ok := ParseStatKey(key)
		if !ok || prefix != "bm25" || len(stat.Paths) == 0 {
			continue
		}

		resolved := r.resolveStatPaths(stat.Paths)

		found := false
		for i, p := range stat.Paths {
			_, logidx := path.Split(p)
			if logidx == compoundStatsLogIdx {
				result[fieldID] = []string{resolved[i]}
				found = true
				break
			}
		}
		if !found {
			result[fieldID] = resolved
		}
	}
	return result, nil
}

// StatsResult holds stats info together with the base paths for each field.
type StatsResult struct {
	TextIndexStats map[int64]*datapb.TextIndexStats
	JSONKeyStats   map[int64]*datapb.JsonKeyStats
	TextBasePaths  map[int64]string // fieldID -> basePath for text index
	JSONBasePaths  map[int64]string // fieldID -> basePath for json key stats
}

// TextAndJSONIndexStats returns text index and JSON key stats.
// For manifest: parsed from manifest metadata (highest version wins per field).
// For legacy: returns the WithTextStatsLogs/WithJSONKeyStats maps directly.
func (r *StatsResolver) TextAndJSONIndexStats() (
	map[int64]*datapb.TextIndexStats, map[int64]*datapb.JsonKeyStats, error,
) {
	result := r.TextAndJSONIndexStatsWithBasePaths()
	return result.TextIndexStats, result.JSONKeyStats, result.err
}

// TextAndJSONIndexStatsWithBasePaths returns stats with base path information.
// For V3 (manifest): basePaths are extracted from the manifest stat paths.
// For V2 (legacy): basePaths are empty (backward compat).
func (r *StatsResolver) TextAndJSONIndexStatsWithBasePaths() *StatsResultWithErr {
	return r.textAndJSONIndexStatsWithBasePaths(false)
}

func (r *StatsResolver) textAndJSONIndexStatsWithBasePaths(includeAllJSON bool) *StatsResultWithErr {
	if !r.isManifest() {
		return &StatsResultWithErr{
			StatsResult: StatsResult{
				TextIndexStats: r.textStatsLogs,
				JSONKeyStats:   r.jsonKeyStats,
			},
		}
	}

	if err := r.loadManifest(context.Background()); err != nil {
		return &StatsResultWithErr{err: err}
	}

	textIndexedInfo := make(map[int64]*datapb.TextIndexStats)
	jsonKeyIndexInfo := make(map[int64]*datapb.JsonKeyStats)
	textBasePaths := make(map[int64]string)
	jsonBasePaths := make(map[int64]string)

	basePath, _, _ := UnmarshalManifestPath(r.manifestPath)

	for key, stat := range r.manifestStats {
		prefix, fieldID, ok := ParseStatKey(key)
		if !ok {
			continue
		}

		switch prefix {
		case "text_index":
			// For V3: extract basePath and convert to relative paths.
			statBasePath := basePath + "/_stats/" + key
			resolvedPaths := r.resolveStatPaths(stat.Paths)
			relativeFiles := stripBasePathPrefix(resolvedPaths, statBasePath)
			// Unified text indexes are opened through FileManager, which resolves
			// the remote object from StatsBasePath plus the file basename. A manifest
			// may place the object under attempt directories such as taskID/version,
			// so use the actual object directory as StatsBasePath. This also accepts
			// older writers that keep the file directly under the field directory.
			if len(resolvedPaths) == 1 && strings.HasSuffix(resolvedPaths[0], ".v3") {
				statBasePath = path.Dir(resolvedPaths[0])
				relativeFiles = []string{path.Base(resolvedPaths[0])}
			}

			version, _ := strconv.ParseInt(stat.Metadata["version"], 10, 64)
			buildID, _ := strconv.ParseInt(stat.Metadata["build_id"], 10, 64)
			logSize, _ := strconv.ParseInt(stat.Metadata["log_size"], 10, 64)
			memorySize, _ := strconv.ParseInt(stat.Metadata["memory_size"], 10, 64)
			scalarVer, _ := strconv.ParseInt(stat.Metadata["current_scalar_index_version"], 10, 32)

			textStats := &datapb.TextIndexStats{
				FieldID:                   fieldID,
				Version:                   version,
				BuildID:                   buildID,
				Files:                     relativeFiles,
				LogSize:                   logSize,
				MemorySize:                memorySize,
				CurrentScalarIndexVersion: int32(scalarVer),
			}

			existing, ok := textIndexedInfo[fieldID]
			if !ok || version > existing.GetVersion() {
				textIndexedInfo[fieldID] = textStats
				textBasePaths[fieldID] = statBasePath
			}

		case "json_stats":
			if _, ok := r.jsonKeyStats[fieldID]; !includeAllJSON && !ok {
				continue
			}
			// For V3: extract basePath and convert to relative paths
			statBasePath := basePath + "/_stats/" + key
			resolvedPaths := r.resolveStatPaths(stat.Paths)
			relativeFiles := stripBasePathPrefix(resolvedPaths, statBasePath)

			version, _ := strconv.ParseInt(stat.Metadata["version"], 10, 64)
			buildID, _ := strconv.ParseInt(stat.Metadata["build_id"], 10, 64)
			logSize, _ := strconv.ParseInt(stat.Metadata["log_size"], 10, 64)
			memorySize, _ := strconv.ParseInt(stat.Metadata["memory_size"], 10, 64)
			dataFormat, _ := strconv.ParseInt(stat.Metadata["json_key_stats_data_format"], 10, 64)

			jsonStats := &datapb.JsonKeyStats{
				FieldID:                fieldID,
				Version:                version,
				BuildID:                buildID,
				Files:                  relativeFiles,
				LogSize:                logSize,
				MemorySize:             memorySize,
				JsonKeyStatsDataFormat: dataFormat,
			}

			existing, ok := jsonKeyIndexInfo[fieldID]
			if !ok || version > existing.GetVersion() {
				jsonKeyIndexInfo[fieldID] = jsonStats
				jsonBasePaths[fieldID] = statBasePath
			}
		}
	}

	return &StatsResultWithErr{
		StatsResult: StatsResult{
			TextIndexStats: textIndexedInfo,
			JSONKeyStats:   jsonKeyIndexInfo,
			TextBasePaths:  textBasePaths,
			JSONBasePaths:  jsonBasePaths,
		},
	}
}

// ReadManifestStatsPlaceholders reconstructs the TEXT and JSON metadata for an
// immutable revision, independent of placeholders in the latest SegmentInfo.
func ReadManifestStatsPlaceholders(ctx context.Context, path string, cfg *indexpb.StorageConfig) (map[int64]*datapb.TextIndexStats, map[int64]*datapb.JsonKeyStats, error) {
	stats, err := getManifestStats(ctx, path, cfg, ManifestReadOther)
	if err != nil {
		return nil, nil, err
	}
	text, json := resolveManifestStatsPlaceholders(path, stats)
	return text, json, nil
}

// resolveManifestStatsPlaceholders converts the already-resolved stats of a
// final manifest into the protobuf metadata retained by DataCoord. Unlike the
// query path, it includes every JSON stat because it is constructing the
// placeholder map itself rather than using that map as an enablement gate.
func resolveManifestStatsPlaceholders(
	manifestPath string,
	manifestStats map[string]ManifestStat,
) (map[int64]*datapb.TextIndexStats, map[int64]*datapb.JsonKeyStats) {
	resolver := NewStatsResolver(manifestPath, nil)
	resolver.manifestStats = manifestStats
	resolver.manifestLoaded = true
	result := resolver.textAndJSONIndexStatsWithBasePaths(true)
	return result.TextIndexStats, result.JSONKeyStats
}

// StatsResultWithErr wraps StatsResult with an error.
type StatsResultWithErr struct {
	StatsResult
	err error
}

// Err returns the error from loading stats.
func (r *StatsResultWithErr) Err() error {
	return r.err
}

// stripBasePathPrefix strips the basePath prefix from absolute paths to get relative paths.
// Paths that don't match the expected prefix are left unchanged.
// at a parent directory level that don't belong to this stat entry).
func stripBasePathPrefix(paths []string, basePath string) []string {
	prefix := basePath + "/"
	result := make([]string, 0, len(paths))
	for _, p := range paths {
		if strings.HasPrefix(p, prefix) {
			result = append(result, p[len(prefix):])
		} else {
			result = append(result, p)
		}
	}
	return result
}

// loadManifest lazily loads and caches the manifest stats via FFI.
func (r *StatsResolver) loadManifest(ctx context.Context) error {
	if r.manifestLoaded {
		return r.manifestErr
	}
	r.manifestLoaded = true

	statsTimer := manifestStats.Begin()
	stats, err := getManifestStats(ctx, r.manifestPath, r.storageConfig, r.manifestOrigin, r.talonStage)
	statsTimer.End(err)
	if err != nil {
		r.manifestErr = merr.Wrap(err, "failed to get manifest stats")
		return r.manifestErr
	}
	r.manifestStats = stats
	return nil
}

// resolveStatPaths returns stat file paths from the manifest.
// C++ ToAbsolutePaths() already converts stored relative paths to absolute
// by prepending basePath/_stats/, so the paths are ready to use as-is.
func (r *StatsResolver) resolveStatPaths(paths []string) []string {
	return paths
}

// ParseStatKey parses a "type.fieldID" stat key into its type prefix and field ID.
func ParseStatKey(key string) (string, int64, bool) {
	idx := strings.LastIndex(key, ".")
	if idx < 0 {
		return "", 0, false
	}
	prefix := key[:idx]
	fieldID, err := strconv.ParseInt(key[idx+1:], 10, 64)
	if err != nil {
		return "", 0, false
	}
	return prefix, fieldID, true
}

// filterPKStatsBinlogs filters legacy FieldBinlog arrays for the given pkFieldID.
// If a compound stats file is found, only that single path is returned.
func filterPKStatsBinlogs(fieldBinlogs []*datapb.FieldBinlog, pkFieldID int64) []string {
	result := make([]string, 0)
	for _, fieldBinlog := range fieldBinlogs {
		if fieldBinlog.FieldID == pkFieldID {
			for _, binlog := range fieldBinlog.GetBinlogs() {
				_, logidx := path.Split(binlog.GetLogPath())
				if logidx == compoundStatsLogIdx {
					return []string{binlog.GetLogPath()}
				}
				result = append(result, binlog.GetLogPath())
			}
		}
	}
	return result
}

// filterBM25Stats filters legacy FieldBinlog arrays into BM25 paths grouped by field ID.
func filterBM25Stats(fieldBinlogs []*datapb.FieldBinlog) map[int64][]string {
	result := make(map[int64][]string, 0)
	for _, fieldBinlog := range fieldBinlogs {
		logpaths := []string{}
		for _, binlog := range fieldBinlog.GetBinlogs() {
			_, logidx := path.Split(binlog.GetLogPath())
			if logidx == compoundStatsLogIdx {
				logpaths = []string{binlog.GetLogPath()}
				break
			}
			logpaths = append(logpaths, binlog.GetLogPath())
		}
		result[fieldBinlog.FieldID] = logpaths
	}
	return result
}

// VectorClusterLogs resolves the segment's single-file Parquet MCLV (<log_id>.parquet) path and row count
// from either a StorageV3 LOON manifest (_stats/cluster.<fieldID>) or V1/V2 FieldBinlogs.
func (r *StatsResolver) VectorClusterLogs(fieldID int64, rootPath string, collectionID, partitionID, segmentID int64) ([]string, []int64, error) {
	paths, rows, _, err := r.VectorClusterLogsWithSizes(fieldID, rootPath, collectionID, partitionID, segmentID)
	return paths, rows, err
}

// VectorClusterLogsWithSizes resolves MCLV file path(s), physical row count(s), and byte size(s) (0 HEAD RPCs).
func (r *StatsResolver) VectorClusterLogsWithSizes(fieldID int64, rootPath string, collectionID, partitionID, segmentID int64) ([]string, []int64, []int64, error) {
	return r.VectorClusterLogsWithSizesCtx(context.Background(), fieldID, rootPath, collectionID, partitionID, segmentID)
}

// VectorClusterLogsWithSizesCtx resolves MCLV file path(s), physical row count(s), and byte size(s)
// while propagating ctx to cold StorageV3 manifest loads.
func (r *StatsResolver) VectorClusterLogsWithSizesCtx(ctx context.Context, fieldID int64, rootPath string, collectionID, partitionID, segmentID int64) ([]string, []int64, []int64, error) {
	if fieldID <= 0 {
		return nil, nil, nil, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if !r.isManifest() {
		for _, fb := range r.clusterLogs {
			if fb.GetFieldID() != fieldID {
				continue
			}
			paths := make([]string, 0, len(fb.GetBinlogs()))
			rows := make([]int64, 0, len(fb.GetBinlogs()))
			sizes := make([]int64, 0, len(fb.GetBinlogs()))
			for _, b := range fb.GetBinlogs() {
				p := b.GetLogPath()
				if p == "" && b.GetLogID() > 0 {
					p = metautil.BuildVectorClusterLogPath(rootPath, collectionID, partitionID, segmentID, fieldID, b.GetLogID())
				}
				paths = append(paths, p)
				rows = append(rows, b.GetEntriesNum())
				sizes = append(sizes, b.GetLogSize())
			}
			return paths, rows, sizes, nil
		}
		return nil, nil, nil, nil
	}

	if err := ctx.Err(); err != nil {
		return nil, nil, nil, err
	}
	if err := r.loadManifest(ctx); err != nil {
		return nil, nil, nil, err
	}
	stat, ok := r.manifestStats[fmt.Sprintf("cluster.%d", fieldID)]
	if !ok || len(stat.Paths) == 0 {
		return nil, nil, nil, nil
	}
	resolved := r.resolveStatPaths(stat.Paths)
	if len(resolved) != 1 {
		return nil, nil, nil, merr.WrapErrDataIntegrityMsg("manifest cluster.%d must contain exactly 1 MCLV file, got %d", fieldID, len(resolved))
	}
	n, err := strconv.ParseInt(strings.TrimSpace(stat.Metadata["rows"]), 10, 64)
	if err != nil || n <= 0 {
		return nil, nil, nil, merr.WrapErrDataIntegrityMsg("invalid manifest cluster.%d row count %q", fieldID, stat.Metadata["rows"])
	}
	var sz int64
	if rawSizes := strings.TrimSpace(stat.Metadata["file_size"]); rawSizes != "" {
		var sErr error
		sz, sErr = strconv.ParseInt(rawSizes, 10, 64)
		if sErr != nil || sz < 0 {
			return nil, nil, nil, merr.WrapErrDataIntegrityMsg("invalid manifest cluster.%d file_size %q", fieldID, rawSizes)
		}
	}
	return resolved, []int64{n}, []int64{sz}, nil
}

var manifestStats = stage.New("storage", "manifest", "extract_stats_total")

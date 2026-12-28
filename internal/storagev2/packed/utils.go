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
	"cmp"
	"context"
	"maps"
	"slices"
	"strconv"
	"time"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/schemautil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/externalspec"
	"github.com/milvus-io/milvus/pkg/v3/util/externalspec/specutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const (
	// DefaultFragmentRowLimit is the default row limit for splitting large files into fragments
	DefaultFragmentRowLimit = 1000000 // 1 million rows

	// PaimonDataSplitReadPath is the descriptor read_path marking a fragment
	// that must be consumed as one atomic Paimon DataSplit.
	PaimonDataSplitReadPath = "data-split"
)

// SegmentFragments maps segment ID to its fragments
type SegmentFragments map[int64][]Fragment

// FragmentIDGenerator generates sequential fragment IDs. Not safe for concurrent use.
type FragmentIDGenerator func() int64

// NewFragmentIDGenerator creates a generator that returns sequential IDs starting from start.
func NewFragmentIDGenerator(start int64) FragmentIDGenerator {
	nextFragmentID := start
	return func() int64 {
		id := nextFragmentID
		nextFragmentID++
		return id
	}
}

// SplitFileToFragments splits a large file into multiple fragments based on row count.
// If totalRows <= rowLimit, returns a single fragment covering the entire file.
// Otherwise, splits the file into multiple fragments with rowLimit rows each.
// Only a fragment covering the whole file retains its per-column byte totals.
func SplitFileToFragments(
	filePath string,
	totalRows int64,
	rowLimit int64,
	properties map[string]string,
	fragmentIDGenerator FragmentIDGenerator,
) []Fragment {
	if totalRows <= rowLimit {
		return []Fragment{{
			FragmentID: fragmentIDGenerator(),
			FilePath:   filePath,
			StartRow:   0,
			EndRow:     totalRows,
			RowCount:   totalRows,
			Properties: properties,
		}}
	}

	if _, ok := properties[columnUncompressedSizesProperty]; ok {
		properties = maps.Clone(properties)
		delete(properties, columnUncompressedSizesProperty)
	}
	var fragments []Fragment
	for start := int64(0); start < totalRows; start += rowLimit {
		end := start + rowLimit
		if end > totalRows {
			end = totalRows
		}
		fragments = append(fragments, Fragment{
			FragmentID: fragmentIDGenerator(),
			FilePath:   filePath,
			StartRow:   start,
			EndRow:     end,
			RowCount:   end - start,
			Properties: properties,
		})
	}
	return fragments
}

// ExternalFetchOptions groups per-collection external table parameters
// to keep function signatures clean.
type ExternalFetchOptions struct {
	CollectionID  int64
	ExternalSpec  string // raw external_spec JSON (C++ derives extfs + format props)
	NoRawDataMode bool
	// FrozenParquetBaseline contains every owned range of each surviving file.
	FrozenParquetBaseline SegmentFragments
	// RowLimit caps rows per fragment when splitting large files. Zero (or
	// negative) falls back to DefaultFragmentRowLimit.
	RowLimit int64
}

// rowLimitOrDefault resolves the effective fragment row limit.
func (o ExternalFetchOptions) rowLimitOrDefault() int64 {
	if o.RowLimit > 0 {
		return o.RowLimit
	}
	return int64(DefaultFragmentRowLimit)
}

// getFileInfoPoolSize is the per-call concurrency for row-count fetches.
// 16 matches the prior hand-rolled worker count; raising it means more
// parallel S3 HEAD / parquet footer reads per DN task.
const getFileInfoPoolSize = 16

// fetchRowCountsConcurrently returns a rowCounts slice aligned with fileInfos.
// Entries with NumRows > 0 are taken as-is; zero/negative entries are filled
// by concurrent GetFileInfo calls via a conc.Pool. Returns the first error
// any worker produced, or ctx.Err() if canceled before launching workers.
func fetchRowCountsConcurrently(
	ctx context.Context,
	format string,
	fileInfos []FileInfo,
	storageConfig *indexpb.StorageConfig,
	extfs ExternalSpecContext,
) ([]int64, error) {
	rowCounts := make([]int64, len(fileInfos))
	needInfo := make([]int, 0, len(fileInfos))
	for i, fi := range fileInfos {
		rowCounts[i] = fi.NumRows
		if fi.NumRows <= 0 {
			needInfo = append(needInfo, i)
		}
	}
	if len(needInfo) == 0 {
		return rowCounts, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	workers := getFileInfoPoolSize
	if workers > len(needInfo) {
		workers = len(needInfo)
	}
	pool := conc.NewPool[struct{}](workers)
	defer pool.Release()

	futures := make([]*conc.Future[struct{}], len(needInfo))
	for k, idx := range needInfo {
		idx := idx
		futures[k] = pool.Submit(func() (struct{}, error) {
			fetchedInfo, err := GetFileInfo(format, fileInfos[idx].FilePath, storageConfig, extfs)
			if err != nil {
				return struct{}{}, merr.Wrapf(err, "failed to get file info for %s", fileInfos[idx].FilePath)
			}
			// Distinct indexes across workers -> no race on rowCounts.
			rowCounts[idx] = fetchedInfo.NumRows
			return struct{}{}, nil
		})
	}
	if err := conc.BlockOnAll(futures...); err != nil {
		return nil, err
	}
	// Post-wait ctx check: BlockOnAll settles every future, so a ctx canceled
	// mid-run whose workers happened to return nil would slip past the err
	// branch above. Mirrors the pre-conc.Pool behavior.
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return rowCounts, nil
}

// FetchFragmentsFromExternalSourceWithRange reads the explore manifest,
// restricts to the [fileIndexBegin, fileIndexEnd) slice, fills missing row
// counts via GetFileInfo (concurrent pool), and splits each file into
// fragments of at most opts.RowLimit rows (DefaultFragmentRowLimit if zero).
// Enables parallel refresh by splitting files across multiple DN tasks.
func FetchFragmentsFromExternalSourceWithRange(
	ctx context.Context,
	format string,
	columns []string,
	externalSource string,
	storageConfig *indexpb.StorageConfig,
	fileIndexBegin, fileIndexEnd int64,
	exploreManifestPath string,
	opts ExternalFetchOptions,
) ([]Fragment, error) {
	if exploreManifestPath == "" {
		return nil, merr.WrapErrServiceInternalMsg("explore manifest path is required")
	}

	extfs := ExternalSpecContext{
		CollectionID: opts.CollectionID,
		Source:       externalSource,
		Spec:         opts.ExternalSpec,
	}

	exploreStart := time.Now()
	var fileInfos []FileInfo
	var err error
	if isMilvusTableFormat(format) {
		fileInfos, err = readMilvusTableExploreManifest(exploreManifestPath, storageConfig)
	} else {
		fileInfos, err = ReadFileInfosFromManifestPath(exploreManifestPath, storageConfig, opts.NoRawDataMode && format == specutil.FormatParquet)
	}
	if err != nil {
		return nil, merr.Wrap(err, "failed to read explore manifest")
	}
	rawCount := len(fileInfos)
	// Reproduce the indexed file list used by DataCoord before slicing.
	fileInfos, skipped, err := normalizeExploreFileInfos(fileInfos, format, opts.NoRawDataMode)
	if err != nil {
		return nil, err
	}
	mlog.Info(ctx, "Read file list from explore manifest",
		mlog.String("manifestPath", exploreManifestPath),
		mlog.Int("rawFileCount", rawCount),
		mlog.Int("normalizedFileCount", len(fileInfos)),
		mlog.Int("skippedNonFormat", skipped),
		mlog.Duration("readDuration", time.Since(exploreStart)))

	// Slice to assigned range.
	if format == externalspec.FormatPaimonTable && len(fileInfos) == 0 && fileIndexBegin == 0 && fileIndexEnd == 0 {
		return nil, nil
	}
	if fileIndexEnd > int64(len(fileInfos)) {
		fileIndexEnd = int64(len(fileInfos))
	}
	if fileIndexBegin >= int64(len(fileInfos)) {
		return nil, merr.WrapErrServiceInternalMsg("fileIndexBegin %d >= total files %d", fileIndexBegin, len(fileInfos))
	}
	fileInfos = fileInfos[fileIndexBegin:fileIndexEnd]
	if len(fileInfos) == 0 {
		return nil, merr.WrapErrServiceInternalMsg("no files in range [%d, %d)", fileIndexBegin, fileIndexEnd)
	}

	getFileInfoStart := time.Now()
	// The planner assigns all segments referencing a surviving Parquet file
	// to one task. Its published ranges therefore describe the whole immutable
	// object, even if the current fragment-size setting has since changed.
	var known map[string][]Fragment
	if format == specutil.FormatParquet && len(opts.FrozenParquetBaseline) > 0 {
		known = make(map[string][]Fragment)
		for _, fragments := range opts.FrozenParquetBaseline {
			for _, f := range fragments {
				known[f.FilePath] = append(known[f.FilePath], f)
			}
		}
		for i, fi := range fileInfos {
			ranges := known[fi.FilePath]
			if len(ranges) == 0 {
				continue
			}
			slices.SortFunc(ranges, func(a, b Fragment) int { return cmp.Compare(a.StartRow, b.StartRow) })
			var end int64
			for _, f := range ranges {
				if f.StartRow != end || f.EndRow <= end {
					return nil, merr.WrapErrDataIntegrityMsg("invalid published Parquet ranges for %s", fi.FilePath)
				}
				end = f.EndRow
			}
			if fi.NumRows > 0 && fi.NumRows != end {
				return nil, merr.WrapErrDataIntegrityMsg("published Parquet row count changed for %s", fi.FilePath)
			}
			fileInfos[i].NumRows = end
		}
	}
	var rowCounts []int64
	if isMilvusTableFormat(format) {
		rowCounts = make([]int64, len(fileInfos))
		for i, fi := range fileInfos {
			rowCounts[i] = fi.NumRows
			if rowCounts[i] <= 0 {
				return nil, merr.WrapErrServiceInternalMsg("milvus-table source manifest %s has non-positive row count %d", fi.FilePath, rowCounts[i])
			}
		}
	} else {
		rowCounts, err = fetchRowCountsConcurrently(ctx, format, fileInfos, storageConfig, extfs)
		if err != nil {
			return nil, err
		}
	}
	mlog.Info(ctx, "GetFileInfo phase completed",
		mlog.Int("totalFiles", len(fileInfos)),
		mlog.Duration("getFileInfoDuration", time.Since(getFileInfoStart)))

	skipZeroRowParquet := opts.NoRawDataMode && format == specutil.FormatParquet
	skippedZeroRowFiles := 0
	rowLimit := opts.rowLimitOrDefault()
	fragmentIDGenerator := NewFragmentIDGenerator(0)
	var fragments []Fragment
	for i, fi := range fileInfos {
		if ranges := known[fi.FilePath]; len(ranges) > 0 {
			for _, r := range ranges {
				r.FragmentID = fragmentIDGenerator()
				fragments = append(fragments, r)
			}
			continue
		}
		if skipZeroRowParquet && rowCounts[i] == 0 {
			skippedZeroRowFiles++
			continue
		}
		if skipZeroRowParquet && rowCounts[i] > 0 {
			const rowSuffixLen = len("#row=")
			maxRowDigits := len(strconv.FormatInt(rowCounts[i]-1, 10))
			if len(fi.FilePath) > common.SourceLocationMaxLength-rowSuffixLen-maxRowDigits {
				return nil, merr.WrapErrParameterInvalidMsg(
					"source location (path length %d bytes) exceeds the %d-byte field limit",
					len(fi.FilePath),
					common.SourceLocationMaxLength,
				)
			}
		}
		if isMilvusTableFormat(format) {
			fragments = append(fragments, Fragment{
				FragmentID: fragmentIDGenerator(),
				FilePath:   fi.FilePath,
				StartRow:   0,
				EndRow:     rowCounts[i],
				RowCount:   rowCounts[i],
				Deltalogs:  fi.Deltalogs,
			})
			continue
		}
		// Delta readers require the whole pinned file descriptor. Row ranges
		// within it are handled by the reader after deletion-vector filtering.
		if format == externalspec.FormatDeltaLakeTable {
			fragments = append(fragments, Fragment{
				FragmentID: fragmentIDGenerator(),
				FilePath:   fi.FilePath,
				StartRow:   0,
				EndRow:     rowCounts[i],
				RowCount:   rowCounts[i],
				Properties: fi.Properties,
			})
			continue
		}
		// A Paimon data-split FileInfo is one immutable DataSplit descriptor. Its
		// logical range cannot be reopened independently, so preserve it as one
		// atomic fragment even when it exceeds the generic row limit. Bounded
		// batches inside PaimonFormatReader bound memory use without
		// changing the snapshot split boundary.
		if format == externalspec.FormatPaimonTable {
			readPath, _, err := PaimonRoutingMeta(fi.Properties)
			if err != nil {
				return nil, err
			}
			if readPath == PaimonDataSplitReadPath {
				fragments = append(fragments, Fragment{
					FragmentID: fragmentIDGenerator(),
					FilePath:   fi.FilePath,
					StartRow:   0,
					EndRow:     rowCounts[i],
					RowCount:   rowCounts[i],
					Properties: fi.Properties,
				})
				continue
			}
		}
		fragments = append(fragments, SplitFileToFragments(fi.FilePath, rowCounts[i], rowLimit, fi.Properties, fragmentIDGenerator)...)
	}
	if len(fragments) == 0 && (!skipZeroRowParquet || skippedZeroRowFiles == 0) {
		return nil, merr.WrapErrServiceInternalMsg("no data files in range [%d, %d)", fileIndexBegin, fileIndexEnd)
	}

	mlog.Info(ctx, "Created fragments from file range",
		mlog.Int("totalFragments", len(fragments)),
		mlog.Int("fileCount", len(fileInfos)),
		mlog.Int("skippedZeroRowFiles", skippedZeroRowFiles),
		mlog.Int64("fileIndexBegin", fileIndexBegin),
		mlog.Int64("fileIndexEnd", fileIndexEnd))

	return fragments, nil
}

func readOrVirtualSegmentFragments(
	ctx context.Context,
	seg *datapb.SegmentInfo,
	storageConfig *indexpb.StorageConfig,
	readManifest func(manifestPath string) ([]Fragment, error),
) ([]Fragment, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}

	if seg.GetManifestPath() != "" && storageConfig != nil {
		fragments, err := readManifest(seg.GetManifestPath())
		if err != nil {
			return nil, false, merr.Wrapf(err, "failed to read manifest for segment %d at %s", seg.GetID(), seg.GetManifestPath())
		}
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		if len(fragments) > 0 {
			return fragments, true, nil
		}
		mlog.Warn(ctx, "manifest returned 0 fragments, using virtual fragment",
			mlog.FieldSegmentID(seg.GetID()),
			mlog.String("manifestPath", seg.GetManifestPath()))
	}

	return []Fragment{
		{
			FragmentID: seg.GetID(),
			FilePath:   "",
			StartRow:   0,
			EndRow:     seg.GetNumOfRows(),
			RowCount:   seg.GetNumOfRows(),
		},
	}, false, nil
}

func buildCurrentSegmentFragmentsForSegment(
	ctx context.Context,
	seg *datapb.SegmentInfo,
	storageConfig *indexpb.StorageConfig,
	columns []string,
	expectedBindings map[string]string,
) ([]Fragment, []string, error) {
	var missing []string
	fragments, _, err := readOrVirtualSegmentFragments(ctx, seg, storageConfig, func(manifestPath string) ([]Fragment, error) {
		if expectedBindings == nil {
			return ReadFragmentsFromManifest(manifestPath, storageConfig, columns)
		}
		var err error
		var frags []Fragment
		frags, missing, err = readMilvusTableRefreshFragments(manifestPath, storageConfig, columns, expectedBindings)
		return frags, err
	})
	if err != nil {
		return nil, nil, err
	}
	return fragments, missing, nil
}

func buildCurrentSegmentFragments(
	ctx context.Context,
	segments []*datapb.SegmentInfo,
	storageConfig *indexpb.StorageConfig,
	columns []string,
	expectedBindings map[string]string,
) (SegmentFragments, map[int64][]string, error) {
	result := make(SegmentFragments)
	var missingBySegment map[int64][]string
	for _, seg := range segments {
		fragments, missing, err := buildCurrentSegmentFragmentsForSegment(ctx, seg, storageConfig, columns, expectedBindings)
		if err != nil {
			return nil, nil, err
		}
		result[seg.GetID()] = fragments
		if len(missing) > 0 {
			if missingBySegment == nil {
				missingBySegment = make(map[int64][]string)
			}
			missingBySegment[seg.GetID()] = missing
		}
	}
	return result, missingBySegment, nil
}

// BuildCurrentSegmentFragments builds segment to fragments mapping from current segments.
// It reads fragment info from manifest if available, otherwise creates virtual fragments.
// When columns is non-empty, only manifest column groups containing at least
// one requested column are considered.
// Returns error if a segment has a manifest path but the manifest cannot be read.
func BuildCurrentSegmentFragments(
	segments []*datapb.SegmentInfo,
	storageConfig *indexpb.StorageConfig,
	columns []string,
) (SegmentFragments, error) {
	fragments, _, err := buildCurrentSegmentFragments(context.TODO(), segments, storageConfig, columns, nil)
	return fragments, err
}

// BuildCurrentMilvusTableSegmentFragments reads each target manifest once to
// identify its fragments, validate source IDs, and find missing target bindings.
func BuildCurrentMilvusTableSegmentFragments(
	ctx context.Context,
	segments []*datapb.SegmentInfo,
	storageConfig *indexpb.StorageConfig,
	columns []string,
	expectedBindings map[string]string,
) (SegmentFragments, map[int64][]string, error) {
	return buildCurrentSegmentFragments(ctx, segments, storageConfig, columns, expectedBindings)
}

// OrdinaryStructRefreshPrecheck captures missing physical columns and Struct
// binding status extracted from the single manifest read per segment.
type OrdinaryStructRefreshPrecheck struct {
	MissingColumns  []string
	MissingBindings bool
}

// BuildCurrentOrdinaryStructSegmentFragments reads each target manifest once to
// identify its fragments, missing physical columns, and whether
// external.struct_bindings needs patching.
func BuildCurrentOrdinaryStructSegmentFragments(
	ctx context.Context,
	segments []*datapb.SegmentInfo,
	storageConfig *indexpb.StorageConfig,
	columns []string,
	expectedBindings map[string]string,
	hasAddedStructChild bool,
) (SegmentFragments, map[int64]OrdinaryStructRefreshPrecheck, error) {
	result := make(SegmentFragments, len(segments))
	precheckBySegment := make(map[int64]OrdinaryStructRefreshPrecheck, len(segments))
	for _, seg := range segments {
		var precheck OrdinaryStructRefreshPrecheck
		fragments, fromManifest, err := readOrVirtualSegmentFragments(ctx, seg, storageConfig, func(manifestPath string) ([]Fragment, error) {
			frags, missingCols, missingBindings, err := readOrdinaryExternalRefreshFragments(
				ctx, manifestPath, storageConfig, columns, expectedBindings, hasAddedStructChild,
			)
			if err != nil {
				return nil, err
			}
			precheck = OrdinaryStructRefreshPrecheck{
				MissingColumns:  missingCols,
				MissingBindings: missingBindings,
			}
			return frags, nil
		})
		if err != nil {
			return nil, nil, err
		}
		result[seg.GetID()] = fragments
		if fromManifest {
			precheckBySegment[seg.GetID()] = precheck
		}
	}
	return result, precheckBySegment, nil
}

// BuildCurrentSegmentFragmentsConcurrently reads current segment manifests with
// bounded concurrency. Context cancellation prevents queued reads from starting;
// an object-store read already executing inside the manifest FFI must still return
// before its worker can observe cancellation.
func BuildCurrentSegmentFragmentsConcurrently(
	ctx context.Context,
	segments []*datapb.SegmentInfo,
	storageConfig *indexpb.StorageConfig,
	columns []string,
	concurrency int,
) (SegmentFragments, error) {
	if len(segments) == 0 || concurrency <= 1 {
		fragments, _, err := buildCurrentSegmentFragments(ctx, segments, storageConfig, columns, nil)
		return fragments, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	workers := min(concurrency, len(segments))
	pool := conc.NewPool[struct{}](workers)
	defer pool.Release()

	fragmentsBySegment := make([][]Fragment, len(segments))
	futures := make([]*conc.Future[struct{}], len(segments))
	for i, seg := range segments {
		i, seg := i, seg
		futures[i] = pool.Submit(func() (struct{}, error) {
			fragments, _, err := buildCurrentSegmentFragmentsForSegment(ctx, seg, storageConfig, columns, nil)
			if err != nil {
				return struct{}{}, err
			}
			fragmentsBySegment[i] = fragments
			return struct{}{}, nil
		})
	}
	if err := conc.BlockOnAll(futures...); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	result := make(SegmentFragments, len(segments))
	for i, seg := range segments {
		result[seg.GetID()] = fragmentsBySegment[i]
	}
	return result, nil
}

// CreateSegmentManifestWithBasePath creates a manifest file at the given base path.
func CreateSegmentManifestWithBasePath(
	ctx context.Context,
	basePath string,
	format string,
	columns []string,
	fragments []Fragment,
	storageConfig *indexpb.StorageConfig,
) (string, error) {
	return CreateSegmentManifestWithBasePathAndExtfs(ctx, basePath, format, columns, fragments, storageConfig, ExternalSpecContext{})
}

// CreateSegmentManifestWithBasePathAndExtfs creates a segment manifest and
// injects external filesystem context when the format is milvus-table.
func CreateSegmentManifestWithBasePathAndExtfs(
	ctx context.Context,
	basePath string,
	format string,
	columns []string,
	fragments []Fragment,
	storageConfig *indexpb.StorageConfig,
	extfs ExternalSpecContext,
) (string, error) {
	select {
	case <-ctx.Done():
		return "", ctx.Err()
	default:
	}

	if isMilvusTableFormat(format) {
		return CreateMilvusTableManifestFromSegmentManifests(basePath, columns, fragments, storageConfig, extfs)
	}

	return createManifestForSegment(ctx, basePath, columns, format, fragments, storageConfig, extfs.StructBindings)
}

// BuildExternalStructBindings returns the logical children published with an
// ordinary external segment. Milvus-table uses its own physical ID mapping.
func BuildExternalStructBindings(schema *schemapb.CollectionSchema) map[string]string {
	if !typeutil.IsExternalCollection(schema) || typeutil.NewStorageColumnResolver(schema).IsMilvusTable() {
		return nil
	}
	var bindings map[string]string
	for _, parent := range schema.GetStructArrayFields() {
		for _, child := range parent.GetFields() {
			if bindings == nil {
				bindings = make(map[string]string)
			}
			bindings[strconv.FormatInt(child.GetFieldID(), 10)] = child.GetExternalField()
		}
	}
	return bindings
}

// HasAddedExternalStructSubField reports whether an ordinary external schema
// contains any Struct sub-field added via AlterCollectionSchema.
func HasAddedExternalStructSubField(schema *schemapb.CollectionSchema) bool {
	if !typeutil.IsExternalCollection(schema) || typeutil.NewStorageColumnResolver(schema).IsMilvusTable() {
		return false
	}
	for _, parent := range schema.GetStructArrayFields() {
		for _, child := range parent.GetFields() {
			if schemautil.IsAddedStructSubField(child) {
				return true
			}
		}
	}
	return false
}

// GetColumnNamesFromSchema extracts physical source column names from schema.
func GetColumnNamesFromSchema(schema *schemapb.CollectionSchema) []string {
	return typeutil.NewStorageColumnResolver(schema).SourceDataColumnNames()
}

// HasExternalPrimaryKey reports whether a schema uses a user-provided primary
// key instead of the milvus-table virtual primary key.
func HasExternalPrimaryKey(schema *schemapb.CollectionSchema) bool {
	if schema == nil {
		return false
	}
	for _, field := range schema.GetFields() {
		if field.GetIsPrimaryKey() {
			return field.GetName() != common.VirtualPKFieldName
		}
	}
	return false
}

// MilvusTablePrimaryKeyModeFromSchema returns the deltalog handling mode for a
// milvus-table schema.
func MilvusTablePrimaryKeyModeFromSchema(schema *schemapb.CollectionSchema) MilvusTablePrimaryKeyMode {
	if HasExternalPrimaryKey(schema) {
		return MilvusTablePrimaryKeyModeExternal
	}
	return MilvusTablePrimaryKeyModeVirtual
}

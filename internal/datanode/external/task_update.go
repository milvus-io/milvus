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

package external

// RefreshExternalCollectionTask handles updating external collection segments by fetching fragments from external sources
// and organizing them into segments with balanced row counts.
//
// SEGMENT ID ALLOCATION WORKFLOW:
// - DataCoord pre-allocates a batch of segment IDs (default 1000) via allocator.AllocN()
// - Pre-allocated ID range is passed to DataNode via RefreshExternalCollectionTaskRequest.PreAllocatedSegmentIds
// - DataNode extracts the IDRange and uses pre-allocated IDs sequentially for each new segment
// - Manifest files are written directly to final StorageV3 insert_log paths
//
// NO TEMPORARY PATHS OR CLEANUP:
// - All segments use real, pre-allocated IDs (no temporary negative IDs)
// - All manifest files are written to final paths immediately
// - No cleanup logic is needed because:
//   * IDs are pre-allocated, ensuring uniqueness
//   * Paths are final, so failed manifests remain in final locations but are not registered in meta
//   * DataCoord validates and registers only successful manifests
//
// KEY IMPROVEMENTS OVER PREVIOUS DESIGN:
// - Eliminates temporary paths and associated cleanup complexity
// - Reduces risk of ID collision or exhaustion
// - Simplifies the segment organization workflow
// - Directly writes to final storage locations

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagecommon"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/externalspec"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const (
	// segmentManifestRetryAttempts bounds total attempts (initial + retries)
	// when rebuilding a segment after a transient storage failure (e.g.
	// AwsErrorNoSuchUpload after an ambiguous S3 CompleteMultipartUpload).
	segmentManifestRetryAttempts uint = 3

	// defaultSegmentManifestRetrySleep is the initial backoff between segment
	// rebuild retries unless overridden on a task instance in tests.
	defaultSegmentManifestRetrySleep = 500 * time.Millisecond
)

type manifestBuildResult struct {
	segmentID    int64
	manifestPath string
}

func isRetryableSegmentManifestErr(ctx context.Context, err error) bool {
	if err == nil {
		return false
	}
	if ctx != nil && ctx.Err() != nil {
		return false
	}
	if errors.IsAny(err, context.Canceled, context.DeadlineExceeded) {
		return false
	}
	if errors.Is(err, packed.ErrLoonPermanent) {
		return false
	}
	if merr.GetErrorType(err) == merr.InputError {
		return false
	}
	// Only rebuild whole segments when storage explicitly confirms the prior
	// multipart upload ID is already gone (AwsErrorNoSuchUpload / code 101).
	// Generic transient errors (e.g. 503 on Parquet or BM25 stats uploads)
	// are not retried because milvus-storage's SDK/GCS CustomOutputStream does
	// not abort unfinished multipart uploads on error/destroy, so retrying
	// could multiply un-aborted uploads invisible to object GC.
	return packed.IsNoSuchUpload(err)
}

func ensureContext(ctx context.Context) error {
	if ctx == nil {
		return nil
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
		return nil
	}
}

// RefreshExternalCollectionTask handles updating external collection segments
type RefreshExternalCollectionTask struct {
	ctx context.Context
	req *datapb.RefreshExternalCollectionTaskRequest
	tr  *timerecord.TimeRecorder

	state      indexpb.JobState
	failReason string

	// Cached parsed spec (populated in PreExecute, reused in Execute)
	parsedSpec *externalspec.ExternalSpec
	columns    []string

	milvusTableSourcePKFieldMu sync.Mutex
	milvusTableSourcePKField   *schemapb.FieldSchema
	milvusTableSourceSchemaMu  sync.Mutex
	milvusTableSourceSchema    *schemapb.CollectionSchema
	milvusTableFieldIDMapping  map[string]string
	milvusTableMissingBindings map[int64][]string
	ordinaryStructPrecheck     map[int64]packed.OrdinaryStructRefreshPrecheck
	validatedStructFiles       map[string]struct{}

	milvusTableSourceDeltalogsMu sync.Mutex
	milvusTableSourceDeltalogs   map[string][]*datapb.FieldBinlog

	// Result after execution — tracked separately for correct response building
	keptSegmentIDs  []int64               // IDs of current segments that were kept unchanged
	updatedSegments []*datapb.SegmentInfo // upsert payload: patched current segments plus newly created segments

	// Pre-allocated segment IDs
	preallocatedIDRange *datapb.IDRange // pre-allocated segment ID range (begin, end)
	nextAllocID         int64           // next available segment ID from pre-allocated range

	// Optional per-task retry backoff override (defaults to defaultSegmentManifestRetrySleep).
	segmentManifestRetrySleep time.Duration
}

// NewRefreshExternalCollectionTask creates a new refresh-external-collection task.
// ctx owns the task lifetime; cancellation is driven by the caller's context
// (typically the manager's worker-pool closure).
func NewRefreshExternalCollectionTask(
	ctx context.Context,
	req *datapb.RefreshExternalCollectionTaskRequest,
) *RefreshExternalCollectionTask {
	return &RefreshExternalCollectionTask{
		ctx:   ctx,
		req:   req,
		tr:    timerecord.NewTimeRecorder(fmt.Sprintf("RefreshExternalCollectionTask: %d", req.GetTaskID())),
		state: indexpb.JobState_JobStateInit,
	}
}

func (t *RefreshExternalCollectionTask) Ctx() context.Context {
	return t.ctx
}

func (t *RefreshExternalCollectionTask) Name() string {
	return fmt.Sprintf("RefreshExternalCollectionTask-%d", t.req.GetTaskID())
}

func (t *RefreshExternalCollectionTask) OnEnqueue(ctx context.Context) error {
	t.tr.RecordSpan()
	mlog.Info(ctx, "RefreshExternalCollectionTask enqueued",
		mlog.Int64("taskID", t.req.GetTaskID()),
		mlog.Int64("collectionID", t.req.GetCollectionID()))
	return nil
}

func (t *RefreshExternalCollectionTask) SetState(state indexpb.JobState, failReason string) {
	t.state = state
	t.failReason = failReason
}

func (t *RefreshExternalCollectionTask) GetState() indexpb.JobState {
	return t.state
}

func (t *RefreshExternalCollectionTask) GetSlot() int64 {
	return 1
}

func (t *RefreshExternalCollectionTask) Reset() {
	t.ctx = nil
	t.req = nil
	t.tr = nil
	t.keptSegmentIDs = nil
	t.updatedSegments = nil
	t.milvusTableMissingBindings = nil
	t.ordinaryStructPrecheck = nil
	t.validatedStructFiles = nil
}

func (t *RefreshExternalCollectionTask) PreExecute(ctx context.Context) error {
	if err := ensureContext(ctx); err != nil {
		return err
	}
	mlog.Info(ctx, "RefreshExternalCollectionTask PreExecute",
		mlog.Int64("taskID", t.req.GetTaskID()),
		mlog.Int64("collectionID", t.req.GetCollectionID()))

	if t.req == nil {
		return merr.WrapErrParameterInvalidMsg("request is nil")
	}
	if t.req.GetSchema() == nil {
		return merr.WrapErrParameterInvalidMsg("schema is nil in request")
	}
	if t.req.GetStorageConfig() == nil {
		return merr.WrapErrParameterInvalidMsg("storage config is nil in request")
	}
	if t.req.GetExternalSource() == "" {
		return merr.WrapErrParameterInvalidMsg("external source is empty in request")
	}

	// Parse and cache external spec for reuse during Execute
	spec, err := externalspec.ParseExternalSpec(t.req.GetExternalSpec())
	if err != nil {
		return merr.Wrap(err, "failed to parse external spec")
	}
	if t.req.GetTargetRowsPerSegment() == 0 {
		t.req.TargetRowsPerSegment = paramtable.Get().DataNodeCfg.ExternalCollectionTargetRowsPerSegment.GetAsInt64()
	}
	if t.req.GetTargetRowsPerSegment() <= 0 {
		return merr.WrapErrParameterInvalidMsg("target rows per segment must be positive")
	}
	t.parsedSpec = spec
	schema := proto.Clone(t.req.GetSchema()).(*schemapb.CollectionSchema)
	if t.req.GetExternalSource() != "" {
		schema.ExternalSource = t.req.GetExternalSource()
	}
	if t.req.GetExternalSpec() != "" {
		schema.ExternalSpec = t.req.GetExternalSpec()
	}
	t.req.Schema = schema
	t.columns = packed.GetColumnNamesFromSchema(schema)
	if spec.Format == externalspec.FormatMilvusTable {
		return t.initializeMilvusTableFieldMapping()
	}

	return nil
}

func (t *RefreshExternalCollectionTask) Execute(ctx context.Context) error {
	if err := ensureContext(ctx); err != nil {
		return err
	}
	mlog.Info(ctx, "RefreshExternalCollectionTask Execute",
		mlog.FieldTaskID(t.req.GetTaskID()),
		mlog.FieldCollectionID(t.req.GetCollectionID()))

	// Initialize pre-allocated segment IDs from request
	if t.req.GetPreAllocatedSegmentIds() == nil {
		return merr.WrapErrParameterInvalidMsg("pre-allocated segment IDs not provided in request")
	}

	t.preallocatedIDRange = t.req.GetPreAllocatedSegmentIds()
	t.nextAllocID = t.preallocatedIDRange.Begin

	mlog.Info(ctx, "Initialized pre-allocated segment ID range",
		mlog.FieldTaskID(t.req.GetTaskID()),
		mlog.FieldCollectionID(t.req.GetCollectionID()),
		mlog.Int64("idBegin", t.preallocatedIDRange.Begin),
		mlog.Int64("idEnd", t.preallocatedIDRange.End),
		mlog.Int64("count", t.preallocatedIDRange.End-t.preallocatedIDRange.Begin))

	// Recover the immutable file ranges before opening any Parquet file.
	currentSegmentFragments, err := t.buildCurrentSegmentFragments(ctx)
	if err != nil {
		return merr.Wrap(err, "failed to build current segment fragments")
	}
	newFragments, err := t.fetchFragmentsFromExternalSource(ctx, currentSegmentFragments)
	if err != nil {
		return merr.Wrap(err, "failed to fetch fragments")
	}

	// Compare and organize segments
	_, err = t.organizeSegments(ctx, currentSegmentFragments, newFragments)
	if err != nil {
		return err
	}

	return nil
}

// fetchFragmentsFromExternalSource reads file info from the explore manifest
// written by DataCoord and returns fragments for the assigned file range.
func (t *RefreshExternalCollectionTask) fetchFragmentsFromExternalSource(ctx context.Context, baseline packed.SegmentFragments) ([]packed.Fragment, error) {
	manifestPath := t.req.GetExploreManifestPath()
	if manifestPath == "" {
		return nil, merr.WrapErrParameterMissingMsg("explore manifest path is required but not provided")
	}

	mlog.Info(ctx, "reading file list from explore manifest",
		mlog.String("manifestPath", manifestPath),
		mlog.Int64("fileIndexBegin", t.req.GetFileIndexBegin()),
		mlog.Int64("fileIndexEnd", t.req.GetFileIndexEnd()))

	var frozenBaseline packed.SegmentFragments
	if typeutil.IsExternalCollectionNoRawDataFrozen(t.req.GetSchema()) {
		frozenBaseline = baseline
	}
	fragments, err := packed.FetchFragmentsFromExternalSourceWithRange(
		ctx,
		t.parsedSpec.Format,
		t.columns,
		t.req.GetExternalSource(),
		t.req.GetStorageConfig(),
		t.req.GetFileIndexBegin(),
		t.req.GetFileIndexEnd(),
		manifestPath,
		packed.ExternalFetchOptions{
			CollectionID:          t.req.GetCollectionID(),
			ExternalSpec:          t.req.GetExternalSpec(),
			NoRawDataMode:         typeutil.IsExternalCollectionNoRawDataMode(t.req.GetSchema()),
			RowLimit:              t.req.GetTargetRowsPerSegment(),
			FrozenParquetBaseline: frozenBaseline,
		},
	)
	if err != nil {
		return nil, err
	}
	return t.bindMilvusTableFragments(fragments)
}

func (t *RefreshExternalCollectionTask) PostExecute(ctx context.Context) error {
	if err := ensureContext(ctx); err != nil {
		return err
	}
	mlog.Info(ctx, "RefreshExternalCollectionTask PostExecute",
		mlog.Int64("taskID", t.req.GetTaskID()),
		mlog.Int64("collectionID", t.req.GetCollectionID()),
		mlog.Int("updatedSegments", len(t.updatedSegments)))
	return nil
}

// GetUpdatedSegments returns segments that DataCoord should upsert after execution.
// This includes patched same-ID current segments and newly created segments, but
// excludes unchanged kept segments.
func (t *RefreshExternalCollectionTask) GetUpdatedSegments() []*datapb.SegmentInfo {
	return t.updatedSegments
}

// GetKeptSegmentIDs returns IDs of current segments that were kept unchanged
func (t *RefreshExternalCollectionTask) GetKeptSegmentIDs() []int64 {
	return t.keptSegmentIDs
}

// fragmentKey identifies the L1 data fragment. Delete overlays are handled as
// manifest-only updates so L0 changes do not force a new target segment ID.
// Existing file ranges are immutable by the external-table contract; overwrite
// is unsupported. Paimon additionally keys on its snapshot/delete descriptor.
func fragmentKey(f packed.Fragment) string {
	return packed.FragmentIdentity(f)
}

// buildCurrentSegmentFragments builds segment to fragments mapping from current segments
func (t *RefreshExternalCollectionTask) buildCurrentSegmentFragments(ctx context.Context) (packed.SegmentFragments, error) {
	if t.milvusTableFieldIDMapping != nil {
		// Validate prior bindings before classifying any segment, even when new
		// source fragments will replace it.
		fragments, missing, err := packed.BuildCurrentMilvusTableSegmentFragments(
			ctx, t.req.GetCurrentSegments(), t.req.GetStorageConfig(), t.columns, t.milvusTableFieldIDMapping)
		t.milvusTableMissingBindings = missing
		return fragments, err
	}
	if bindings := packed.BuildExternalStructBindings(t.req.GetSchema()); len(bindings) > 0 && packed.HasAddedExternalStructSubField(t.req.GetSchema()) {
		// Read each segment manifest once to extract fragments, missing physical
		// columns, and Struct binding status, avoiding a second manifest open per
		// retained segment even after DataCoord restart strips fake binlogs.
		fragments, precheck, err := packed.BuildCurrentOrdinaryStructSegmentFragments(
			ctx, t.req.GetCurrentSegments(), t.req.GetStorageConfig(), t.columns, bindings, true)
		t.ordinaryStructPrecheck = precheck
		return fragments, err
	}
	return packed.BuildCurrentSegmentFragments(t.req.GetCurrentSegments(), t.req.GetStorageConfig(), t.columns)
}

// organizeSegments compares fragments and organizes them into segments
func (t *RefreshExternalCollectionTask) organizeSegments(
	ctx context.Context,
	currentSegmentFragments packed.SegmentFragments,
	newFragments []packed.Fragment,
) ([]*datapb.SegmentInfo, error) {
	if err := ensureContext(ctx); err != nil {
		return nil, err
	}
	taskLog := mlog.With(
		mlog.FieldTaskID(t.req.GetTaskID()),
		mlog.FieldCollectionID(t.req.GetCollectionID()),
	)
	t.keptSegmentIDs = nil
	t.updatedSegments = nil
	t.validatedStructFiles = nil

	if typeutil.IsExternalCollectionNoRawDataMode(t.req.GetSchema()) {
		isEmpty := func(f packed.Fragment) bool { return f.RowCount == 0 }
		if firstEmpty := slices.IndexFunc(newFragments, isEmpty); firstEmpty >= 0 {
			filtered := make([]packed.Fragment, firstEmpty, len(newFragments)-1)
			copy(filtered, newFragments[:firstEmpty])
			for _, f := range newFragments[firstEmpty+1:] {
				if !isEmpty(f) {
					filtered = append(filtered, f)
				}
			}
			taskLog.Info(ctx, "Skipped zero-row fragments for no-raw-data collection",
				mlog.Int("skippedZeroRowFragments", len(newFragments)-len(filtered)))
			newFragments = filtered
		}
	}

	// Build new fragment map using composite key (FilePath + StartRow + EndRow)
	// This is necessary because a single file can be split into multiple fragments
	// with different row ranges, and they must be tracked independently
	newFragmentMap := make(map[string]packed.Fragment)
	inputFilePaths := make(map[string]struct{})
	var inputRows int64
	for _, f := range newFragments {
		key := fragmentKey(f)
		newFragmentMap[key] = f
		inputRows += f.RowCount
		if f.FilePath != "" {
			inputFilePaths[f.FilePath] = struct{}{}
		}
	}

	// Track which fragments are used by kept segments (use composite key)
	usedFragments := make(map[string]bool)
	var keptSegments []*datapb.SegmentInfo
	var patchedSegments []*datapb.SegmentInfo
	// Reason counters count baseline segments. A segment can increment multiple
	// counters when deltalogs and physical columns change together.
	removedFragmentSegments := 0
	missingFunctionOutputSegments := 0
	deltalogRefreshedSegments := 0
	missingColumnPatchedSegments := 0

	var outputColumns []string
	if t.hasFunctions() && (t.parsedSpec == nil || t.parsedSpec.Format != externalspec.FormatMilvusTable) {
		var err error
		outputColumns, err = functionOutputColumnNames(t.req.GetSchema())
		if err != nil {
			return nil, merr.Wrap(err, "resolve function output columns")
		}
	}

	type pendingSegmentPatch struct {
		seg                       *datapb.SegmentInfo
		fragments                 []packed.Fragment
		matchedNewFragments       []packed.Fragment
		plan                      externalColumnPatchPlan
		shouldRefreshDeltalogs    bool
		restoreMilvusTableColumns bool
		needsOrdinaryColumnPatch  bool
	}
	var pendingPatches []pendingSegmentPatch
	anyMilvusTablePatch := false

	// Check each current segment
	for _, seg := range t.req.GetCurrentSegments() {
		if err := ensureContext(ctx); err != nil {
			return nil, err
		}
		fragments := currentSegmentFragments[seg.GetID()]
		allFragmentsExist := true
		matchedNewFragments := make([]packed.Fragment, 0, len(fragments))

		// Check if all fragments of this segment still exist
		for _, f := range fragments {
			key := fragmentKey(f)
			newFragment, exists := newFragmentMap[key]
			if !exists {
				allFragmentsExist = false
				removedFragmentSegments++
				taskLog.Info(ctx, "Fragment removed from segment",
					mlog.FieldSegmentID(seg.GetID()),
					mlog.String("updateReason", "removed_fragment"),
					mlog.String("filePath", f.FilePath),
					mlog.Int64("startRow", f.StartRow),
					mlog.Int64("endRow", f.EndRow))
				break
			}
			matchedNewFragments = append(matchedNewFragments, newFragment)
		}

		if !allFragmentsExist {
			// Segment invalidated - its remaining fragments become orphans
			taskLog.Info(ctx, "Segment invalidated due to removed fragments",
				mlog.FieldSegmentID(seg.GetID()),
				mlog.String("updateReason", "removed_fragment"))
			continue
		}

		reusableSegment := true
		if len(outputColumns) > 0 {
			hasOutputs, err := t.segmentHasFunctionOutputColumns(seg, outputColumns)
			if err != nil {
				return nil, err
			}
			if !hasOutputs {
				reusableSegment = false
				missingFunctionOutputSegments++
				taskLog.Info(ctx, "Segment invalidated due to missing function output columns",
					mlog.FieldSegmentID(seg.GetID()),
					mlog.String("updateReason", "missing_function_output_columns"),
					mlog.String("manifestPath", seg.GetManifestPath()))
			}
		}

		if !reusableSegment {
			continue
		}

		plan, err := t.missingExternalColumns(ctx, seg)
		if err != nil {
			return nil, err
		}
		shouldRefreshDeltalogs, err := t.shouldRefreshMilvusTableDeltalogs(seg, fragments, matchedNewFragments)
		if err != nil {
			return nil, err
		}
		restoreMilvusTableColumns := len(plan.missingPhysicalColumns) > 0 && t.parsedSpec != nil &&
			t.parsedSpec.Format == externalspec.FormatMilvusTable
		needsMilvusTableRefresh := shouldRefreshDeltalogs || restoreMilvusTableColumns
		needsOrdinaryColumnPatch := (len(plan.missingPhysicalColumns) > 0 || len(plan.structBindings) > 0) && !restoreMilvusTableColumns
		// Leave the surviving fragments unclaimed so they receive a new segment
		// ID. A failed build must never mutate the published frozen manifest.
		if typeutil.IsExternalCollectionNoRawDataFrozen(t.req.GetSchema()) && (needsMilvusTableRefresh || needsOrdinaryColumnPatch) {
			continue
		}

		for _, f := range fragments {
			if err := ensureContext(ctx); err != nil {
				return nil, err
			}
			usedFragments[fragmentKey(f)] = true
		}

		if !needsMilvusTableRefresh && !needsOrdinaryColumnPatch {
			keptSegments = append(keptSegments, seg)
			taskLog.Debug(ctx, "Segment kept unchanged",
				mlog.FieldSegmentID(seg.GetID()),
				mlog.String("updateReason", "unchanged"))
			continue
		}

		if needsMilvusTableRefresh {
			anyMilvusTablePatch = true
		}
		pendingPatches = append(pendingPatches, pendingSegmentPatch{
			seg:                       seg,
			fragments:                 fragments,
			matchedNewFragments:       matchedNewFragments,
			plan:                      plan,
			shouldRefreshDeltalogs:    shouldRefreshDeltalogs,
			restoreMilvusTableColumns: restoreMilvusTableColumns,
			needsOrdinaryColumnPatch:  needsOrdinaryColumnPatch,
		})
	}

	// Collect orphan fragments (new + from invalidated segments)
	var orphanFragments []packed.Fragment
	for _, f := range newFragments {
		if err := ensureContext(ctx); err != nil {
			return nil, err
		}
		key := fragmentKey(f)
		if !usedFragments[key] {
			orphanFragments = append(orphanFragments, f)
		}
	}

	if packed.HasAddedExternalStructSubField(t.req.GetSchema()) {
		var structValidateFragments []packed.Fragment
		for _, p := range pendingPatches {
			if p.needsOrdinaryColumnPatch {
				structValidateFragments = append(structValidateFragments, p.fragments...)
			}
		}
		structValidateFragments = append(structValidateFragments, orphanFragments...)
		if err := t.validateAddedStructFilesOnce(ctx, structValidateFragments); err != nil {
			return nil, err
		}
	}

	if anyMilvusTablePatch {
		for _, p := range pendingPatches {
			if err := ensureContext(ctx); err != nil {
				return nil, err
			}
			var patchedSegment *datapb.SegmentInfo
			if p.shouldRefreshDeltalogs || p.restoreMilvusTableColumns {
				updatedSegment, err := t.refreshMilvusTableSegmentManifest(ctx, p.seg, p.matchedNewFragments, p.shouldRefreshDeltalogs)
				if err != nil {
					return nil, err
				}
				patchedSegment = updatedSegment
				if p.shouldRefreshDeltalogs {
					deltalogRefreshedSegments++
				}
				if p.restoreMilvusTableColumns {
					missingColumnPatchedSegments++
				}
				taskLog.Info(ctx, "Segment kept with refreshed milvus-table manifest",
					mlog.FieldSegmentID(p.seg.GetID()),
					mlog.String("updateReason", "refreshed_milvus_table_deltalogs"),
					mlog.Bool("deltalogsChanged", p.shouldRefreshDeltalogs),
					mlog.Strings("restoredColumns", p.plan.missingPhysicalColumns),
					mlog.String("oldManifestPath", p.seg.GetManifestPath()),
					mlog.String("newManifestPath", updatedSegment.GetManifestPath()))
			}
			if p.needsOrdinaryColumnPatch {
				segmentToPatch := p.seg
				patchFragments := p.fragments
				if patchedSegment != nil {
					segmentToPatch = patchedSegment
					patchFragments = p.matchedNewFragments
				}
				patchedWithColumns, err := t.patchSegmentForMissingColumns(ctx, segmentToPatch, patchFragments, p.plan)
				if err != nil {
					return nil, err
				}
				patchedSegment = patchedWithColumns
				missingColumnPatchedSegments++
				taskLog.Info(ctx, "Segment patched with missing external columns",
					mlog.FieldSegmentID(p.seg.GetID()),
					mlog.String("updateReason", "missing_external_columns"),
					mlog.Strings("missingColumns", p.plan.missingPhysicalColumns),
					mlog.Bool("updateStructBindings", len(p.plan.structBindings) > 0))
			}
			if patchedSegment != nil && (len(patchedSegment.GetBinlogs()) == 0 || p.restoreMilvusTableColumns) {
				var err error
				patchedSegment, err = t.rebuildSegmentFakeBinlogs(ctx, patchedSegment, patchedSegment.GetManifestPath())
				if err != nil {
					return nil, err
				}
			}
			patchedSegments = append(patchedSegments, patchedSegment)
		}
	} else if len(pendingPatches) > 0 {
		patchedSegments = make([]*datapb.SegmentInfo, len(pendingPatches))
		samplePerSegment := paramtable.Get().QueryNodeCfg.ExternalCollectionSamplePerSegment.GetAsBool()
		var reuseBindingOnlyAvg *int64
		seedIdx := -1
		if !samplePerSegment {
			for i, p := range pendingPatches {
				if len(p.plan.missingPhysicalColumns) == 0 && len(p.plan.structBindings) > 0 {
					seedIdx = i
					break
				}
			}
		}
		if seedIdx >= 0 {
			seed := pendingPatches[seedIdx]
			patchedSeed, avg, err := t.patchSegmentWithAvg(ctx, seed.seg, seed.fragments, seed.plan, nil)
			if err != nil {
				return nil, err
			}
			patchedSegments[seedIdx] = patchedSeed
			reuseBindingOnlyAvg = &avg
			missingColumnPatchedSegments++
			taskLog.Info(ctx, "Segment patched with missing external columns",
				mlog.FieldSegmentID(seed.seg.GetID()),
				mlog.String("updateReason", "missing_external_columns"),
				mlog.Strings("missingColumns", seed.plan.missingPhysicalColumns),
				mlog.Bool("updateStructBindings", len(seed.plan.structBindings) > 0))
		}

		remaining := len(pendingPatches)
		if seedIdx >= 0 {
			remaining--
		}
		if remaining > 0 {
			if err := ensureContext(ctx); err != nil {
				return nil, err
			}
			const patchManifestWorkers = 16
			patchCtx, cancelPatch := context.WithCancel(ctx)
			defer cancelPatch()

			workers := min(patchManifestWorkers, remaining)
			patchPool := conc.NewPool[*datapb.SegmentInfo](workers)
			defer patchPool.Release()

			type patchFuture struct {
				idx int
				fut *conc.Future[*datapb.SegmentInfo]
			}
			futures := make([]patchFuture, 0, remaining)
			for i, p := range pendingPatches {
				if i == seedIdx {
					continue
				}
				idx := i
				pi := p
				var avgForPatch *int64
				if len(pi.plan.missingPhysicalColumns) == 0 && len(pi.plan.structBindings) > 0 {
					avgForPatch = reuseBindingOnlyAvg
				}
				futures = append(futures, patchFuture{
					idx: idx,
					fut: patchPool.Submit(func() (*datapb.SegmentInfo, error) {
						if err := ensureContext(patchCtx); err != nil {
							return nil, err
						}
						patched, _, err := t.patchSegmentWithAvg(patchCtx, pi.seg, pi.fragments, pi.plan, avgForPatch)
						if err != nil {
							cancelPatch()
							return nil, err
						}
						return patched, nil
					}),
				})
			}

			var patchErr error
			for _, pf := range futures {
				patched, err := pf.fut.Await()
				if err != nil {
					if patchErr == nil || errors.Is(patchErr, context.Canceled) {
						patchErr = err
					}
					continue
				}
				patchedSegments[pf.idx] = patched
				pi := pendingPatches[pf.idx]
				missingColumnPatchedSegments++
				taskLog.Info(ctx, "Segment patched with missing external columns",
					mlog.FieldSegmentID(pi.seg.GetID()),
					mlog.String("updateReason", "missing_external_columns"),
					mlog.Strings("missingColumns", pi.plan.missingPhysicalColumns),
					mlog.Bool("updateStructBindings", len(pi.plan.structBindings) > 0))
			}
			if err := ensureContext(ctx); err != nil {
				return nil, err
			}
			if patchErr != nil {
				return nil, patchErr
			}
		}
	}

	// Organize orphan fragments into new segments with balanced row counts
	createdSegments, err := t.balanceFragmentsToSegments(ctx, orphanFragments)
	if err != nil {
		return nil, err
	}

	// Track kept vs new separately for correct response building
	keptSegmentIDs := make([]int64, 0, len(keptSegments))
	for _, seg := range keptSegments {
		keptSegmentIDs = append(keptSegmentIDs, seg.GetID())
	}
	updatedSegments := append(patchedSegments, createdSegments...)
	t.keptSegmentIDs = keptSegmentIDs
	t.updatedSegments = updatedSegments

	// Visible result contains unchanged kept segments plus upsert segments.
	result := append(keptSegments, updatedSegments...)
	// Compare physical source-fragment rows with physical output-segment rows.
	// The delta is diagnostic only; segment validation remains authoritative.
	var outputRows int64
	for _, segment := range result {
		if segment != nil {
			outputRows += segment.GetNumOfRows()
		}
	}

	taskLog.Info(ctx, "Segment organization complete",
		mlog.Int("inputFiles", len(inputFilePaths)),
		mlog.Int("inputFragments", len(newFragments)),
		mlog.Int64("inputRows", inputRows),
		mlog.Int("ownedSegments", len(t.req.GetCurrentSegments())),
		mlog.Int("keptSegments", len(keptSegments)),
		mlog.Int("patchedSegments", len(patchedSegments)),
		mlog.Int("newSegments", len(createdSegments)),
		mlog.Int("invalidatedSegments", removedFragmentSegments+missingFunctionOutputSegments),
		mlog.Int("orphanFragments", len(orphanFragments)),
		mlog.Int("removedFragmentSegments", removedFragmentSegments),
		mlog.Int("missingFunctionOutputSegments", missingFunctionOutputSegments),
		mlog.Int("deltalogRefreshedSegments", deltalogRefreshedSegments),
		mlog.Int("missingColumnPatchedSegments", missingColumnPatchedSegments),
		mlog.Int("totalSegments", len(result)),
		mlog.Int64("outputRows", outputRows),
		mlog.Int64("rowDelta", outputRows-inputRows))

	return result, nil
}

func (t *RefreshExternalCollectionTask) segmentHasFunctionOutputColumns(seg *datapb.SegmentInfo, outputColumns []string) (bool, error) {
	if len(outputColumns) == 0 {
		return true, nil
	}
	// Trust published ChildFields on the unchanged-segment fast path. Before
	// rebuilding a delete set, organizeSegments checks the actual output columns
	// so historical output loss can fall back to segment creation.
	if segmentChildFieldsContainColumns(seg, outputColumns) {
		return true, nil
	}
	if seg.GetManifestPath() == "" {
		return false, nil
	}
	hasColumns, err := packed.ManifestHasColumns(seg.GetManifestPath(), t.req.GetStorageConfig(), outputColumns)
	if err != nil {
		return false, merr.Wrapf(err, "check function output columns for segment %d", seg.GetID())
	}
	return hasColumns, nil
}

func segmentChildFieldsContainColumns(seg *datapb.SegmentInfo, columns []string) bool {
	required := make(map[int64]struct{}, len(columns))
	for _, column := range columns {
		fieldID, err := strconv.ParseInt(column, 10, 64)
		if err != nil {
			return false
		}
		required[fieldID] = struct{}{}
	}

	seen := make(map[int64]struct{}, len(required))
	for _, binlog := range seg.GetBinlogs() {
		for _, fieldID := range binlog.GetChildFields() {
			if _, ok := required[fieldID]; ok {
				seen[fieldID] = struct{}{}
			}
		}
	}
	return len(seen) == len(required)
}

func functionOutputColumnNames(schema *schemapb.CollectionSchema) ([]string, error) {
	outputFields, err := functionOutputFields(schema)
	if err != nil {
		return nil, err
	}
	columns := make([]string, 0, len(outputFields))
	for _, field := range outputFields {
		columns = append(columns, strconv.FormatInt(field.GetFieldID(), 10))
	}
	return columns, nil
}

func coveredFieldsFromChildFields(seg *datapb.SegmentInfo) map[int64]struct{} {
	result := make(map[int64]struct{})
	for _, fieldBinlog := range seg.GetBinlogs() {
		childFields := fieldBinlog.GetChildFields()
		if len(childFields) == 0 && fieldBinlog.GetFieldID() > 0 {
			result[fieldBinlog.GetFieldID()] = struct{}{}
			continue
		}
		for _, fieldID := range childFields {
			result[fieldID] = struct{}{}
		}
	}
	return result
}

type externalColumnPatchPlan struct {
	missingPhysicalColumns []string
	structBindings         map[string]string
}

func (t *RefreshExternalCollectionTask) missingExternalColumns(ctx context.Context, seg *datapb.SegmentInfo) (externalColumnPatchPlan, error) {
	var plan externalColumnPatchPlan
	schema := t.req.GetSchema()
	if schema == nil {
		return plan, nil
	}
	if t.milvusTableFieldIDMapping != nil && seg.GetManifestPath() != "" {
		missing := t.milvusTableMissingBindings[seg.GetID()]
		if len(missing) == 0 {
			return plan, nil
		}
		names := make(map[string]string)
		for _, field := range typeutil.GetAllFieldSchemas(schema) {
			names[strconv.FormatInt(field.GetFieldID(), 10)] = field.GetExternalField()
		}
		columns := make([]string, 0, len(missing))
		for _, id := range missing {
			if name := names[id]; name != "" {
				columns = append(columns, name)
			} else {
				columns = append(columns, id)
			}
		}
		plan.missingPhysicalColumns = columns
		return plan, nil
	}
	resolver := typeutil.NewStorageColumnResolver(schema,
		typeutil.WithStorageColumnExternalSpec(t.req.GetExternalSpec()))
	coveredFields := coveredFieldsFromChildFields(seg)
	var columns []string
	for _, field := range typeutil.GetAllFieldSchemas(schema) {
		if field.GetExternalField() == "" {
			continue
		}
		if _, ok := coveredFields[field.GetFieldID()]; ok {
			continue
		}
		if column, ok := resolver.ManifestStoredColumnName(field); ok {
			columns = append(columns, column)
		}
	}
	var expectedStructBindings map[string]string
	hasAddedStructChild := packed.HasAddedExternalStructSubField(schema)
	if seg.GetManifestPath() != "" && !resolver.IsMilvusTable() {
		if precheck, preChecked := t.ordinaryStructPrecheck[seg.GetID()]; preChecked {
			if precheck.MissingBindings {
				plan.structBindings = packed.BuildExternalStructBindings(schema)
			}
			if precheckCoversColumns(t.columns, columns) {
				plan.missingPhysicalColumns = filterMissingColumns(columns, precheck.MissingColumns)
				return plan, nil
			}
		} else if hasAddedStructChild {
			// Fallback when organizeSegments is called without buildCurrentSegmentFragments:
			// verify the manifest stat directly even if in-memory ChildFields already
			// lists every child ID.
			expectedStructBindings = packed.BuildExternalStructBindings(schema)
		} else {
			for _, parent := range schema.GetStructArrayFields() {
				for _, child := range parent.GetFields() {
					if _, ok := coveredFields[child.GetFieldID()]; !ok {
						expectedStructBindings = packed.BuildExternalStructBindings(schema)
						break
					}
				}
				if expectedStructBindings != nil {
					break
				}
			}
		}
	}
	if len(expectedStructBindings) > 0 {
		var err error
		var updateBindings bool
		plan.missingPhysicalColumns, updateBindings, err = packed.ManifestMissingColumnsAndStructBindings(
			ctx,
			seg.GetManifestPath(),
			t.req.GetStorageConfig(),
			columns,
			expectedStructBindings,
			hasAddedStructChild,
		)
		if err != nil {
			return plan, merr.Wrapf(err, "check external columns and Struct bindings for segment %d", seg.GetID())
		}
		if updateBindings {
			plan.structBindings = expectedStructBindings
		}
		return plan, nil
	}
	missing := columns
	if len(columns) > 0 && seg.GetManifestPath() != "" {
		// V3 fake binlogs (and ChildFields) are not persisted by the catalog.
		// Their absence after restart cannot prove data is missing. Check only
		// unadvertised physical columns; milvus-table stores numeric field IDs,
		// not external_field names. Keep the metadata-only fast path otherwise.
		var err error
		missing, err = packed.ManifestMissingColumns(seg.GetManifestPath(), t.req.GetStorageConfig(), columns)
		if err != nil {
			return plan, merr.Wrapf(err, "check external columns for segment %d", seg.GetID())
		}
	}
	plan.missingPhysicalColumns = missing
	return plan, nil
}

func precheckCoversColumns(checkedColumns, neededColumns []string) bool {
	if len(neededColumns) == 0 {
		return true
	}
	checked := make(map[string]struct{}, len(checkedColumns))
	for _, col := range checkedColumns {
		checked[col] = struct{}{}
	}
	for _, col := range neededColumns {
		if _, ok := checked[col]; !ok {
			return false
		}
	}
	return true
}

func filterMissingColumns(neededColumns, missingColumns []string) []string {
	if len(neededColumns) == 0 || len(missingColumns) == 0 {
		return nil
	}
	missingSet := make(map[string]struct{}, len(missingColumns))
	for _, col := range missingColumns {
		missingSet[col] = struct{}{}
	}
	var filtered []string
	for _, col := range neededColumns {
		if _, ok := missingSet[col]; ok {
			filtered = append(filtered, col)
			delete(missingSet, col)
		}
	}
	return filtered
}

func (t *RefreshExternalCollectionTask) validateAddedStructFilesOnce(ctx context.Context, fragments []packed.Fragment) error {
	if err := ensureContext(ctx); err != nil {
		return err
	}
	if len(fragments) == 0 || t.parsedSpec == nil || !packed.HasAddedExternalStructSubField(t.req.GetSchema()) {
		return nil
	}
	unvalidated := make([]packed.Fragment, 0, len(fragments))
	pendingKeys := make([]string, 0, len(fragments))
	seenPending := make(map[string]struct{}, len(fragments))
	for _, f := range fragments {
		if packed.IsZeroRowExternalFragment(f) {
			continue
		}
		key := packed.ExternalStructFileValidationKey(t.parsedSpec.Format, f)
		if _, done := t.validatedStructFiles[key]; done {
			continue
		}
		if _, dup := seenPending[key]; dup {
			continue
		}
		seenPending[key] = struct{}{}
		unvalidated = append(unvalidated, f)
		pendingKeys = append(pendingKeys, key)
	}
	if len(unvalidated) == 0 {
		return nil
	}
	if err := packed.ValidateExternalStructFiles(
		ctx,
		t.parsedSpec.Format,
		unvalidated,
		t.req.GetCollectionID(),
		t.req.GetExternalSource(),
		t.req.GetExternalSpec(),
		t.req.GetSchema(),
		t.req.GetStorageConfig(),
	); err != nil {
		return err
	}
	if t.validatedStructFiles == nil {
		t.validatedStructFiles = make(map[string]struct{}, len(pendingKeys))
	}
	for _, key := range pendingKeys {
		t.validatedStructFiles[key] = struct{}{}
	}
	return nil
}

func (t *RefreshExternalCollectionTask) patchSegmentForMissingColumns(
	ctx context.Context,
	seg *datapb.SegmentInfo,
	fragments []packed.Fragment,
	plan externalColumnPatchPlan,
) (*datapb.SegmentInfo, error) {
	patched, _, err := t.patchSegmentWithAvg(ctx, seg, fragments, plan, nil)
	return patched, err
}

func (t *RefreshExternalCollectionTask) patchSegmentWithAvg(
	ctx context.Context,
	seg *datapb.SegmentInfo,
	fragments []packed.Fragment,
	plan externalColumnPatchPlan,
	reuseExternalAvg *int64,
) (*datapb.SegmentInfo, int64, error) {
	var patched *datapb.SegmentInfo
	var externalAvg int64
	if len(plan.missingPhysicalColumns) == 0 && reuseExternalAvg == nil {
		var err error
		patched, externalAvg, err = t.rebuildSegmentFakeBinlogsWithAvg(ctx, seg, seg.GetManifestPath(), nil)
		if err != nil {
			return nil, 0, err
		}
	}
	newManifestPath, err := packed.PatchExternalSegmentManifest(
		ctx,
		seg.GetManifestPath(),
		t.parsedSpec.Format,
		plan.missingPhysicalColumns,
		fragments,
		plan.structBindings,
		t.req.GetStorageConfig(),
	)
	if err != nil {
		return nil, 0, merr.Wrapf(err, "failed to append manifest columns for segment %d", seg.GetID())
	}
	if patched != nil {
		patched.ManifestPath = newManifestPath
		return patched, externalAvg, nil
	}
	return t.rebuildSegmentFakeBinlogsWithAvg(ctx, seg, newManifestPath, reuseExternalAvg)
}

func (t *RefreshExternalCollectionTask) rebuildSegmentFakeBinlogs(
	ctx context.Context,
	seg *datapb.SegmentInfo,
	manifestPath string,
) (*datapb.SegmentInfo, error) {
	patched, _, err := t.rebuildSegmentFakeBinlogsWithAvg(ctx, seg, manifestPath, nil)
	return patched, err
}

func (t *RefreshExternalCollectionTask) rebuildSegmentFakeBinlogsWithAvg(
	ctx context.Context,
	seg *datapb.SegmentInfo,
	manifestPath string,
	reuseExternalAvg *int64,
) (*datapb.SegmentInfo, int64, error) {
	if err := ensureContext(ctx); err != nil {
		return nil, 0, err
	}
	schema := t.req.GetSchema()
	var externalAvgBytes int64
	if reuseExternalAvg != nil {
		externalAvgBytes = *reuseExternalAvg
	} else {
		sampleRows := paramtable.Get().QueryNodeCfg.ExternalCollectionSampleRows.GetAsInt()
		if int64(sampleRows) > seg.GetNumOfRows() {
			sampleRows = int(seg.GetNumOfRows())
		}
		fieldSizes, err := packed.SampleExternalFieldSizes(
			manifestPath,
			sampleRows,
			t.req.GetCollectionID(),
			t.req.GetExternalSource(),
			t.req.GetExternalSpec(),
			schema,
			t.req.GetStorageConfig(),
		)
		if err != nil {
			return nil, 0, merr.Wrapf(err, "failed to sample external field sizes for segment %d", seg.GetID())
		}
		if err := ensureContext(ctx); err != nil {
			return nil, 0, err
		}
		externalAvgBytes = sumFieldSizes(fieldSizes, schema)
	}
	if externalAvgBytes <= 0 {
		return nil, 0, merr.WrapErrParameterInvalidMsg(
			fmt.Sprintf("external field size sample for segment %d produced non-positive average size %d", seg.GetID(), externalAvgBytes))
	}
	functionOutputAvgBytes, err := estimateFunctionOutputBytesPerRow(schema)
	if err != nil {
		return nil, 0, err
	}
	memorySize := (externalAvgBytes + functionOutputAvgBytes) * seg.GetNumOfRows()
	if memorySize <= 0 {
		return nil, 0, merr.WrapErrParameterInvalidMsg(
			fmt.Sprintf("external field size sample for segment %d produced non-positive memory size %d", seg.GetID(), memorySize))
	}

	patched := proto.Clone(seg).(*datapb.SegmentInfo)
	patched.ManifestPath = manifestPath
	patched.SchemaVersion = schema.GetVersion()
	patched.StorageVersion = storage.StorageV3
	patched.Binlogs = buildFakeBinlogs(seg.GetID(), seg.GetNumOfRows(), memorySize, schema, t.parsedSpec.Format)
	return patched, externalAvgBytes, nil
}

// balanceFragmentsToSegments organizes fragments into segments with balanced row counts
func (t *RefreshExternalCollectionTask) balanceFragmentsToSegments(ctx context.Context, fragments []packed.Fragment) ([]*datapb.SegmentInfo, error) {
	if len(fragments) == 0 {
		return nil, nil
	}
	if err := ensureContext(ctx); err != nil {
		return nil, err
	}
	taskLog := mlog.With(
		mlog.FieldTaskID(t.req.GetTaskID()),
		mlog.FieldCollectionID(t.req.GetCollectionID()),
	)

	// Calculate total rows
	var totalRows int64
	for _, f := range fragments {
		if err := ensureContext(ctx); err != nil {
			return nil, err
		}
		totalRows += f.RowCount
	}

	// Guard against zero-row parquet files that would cause divide-by-zero below.
	// Fragment-level RowCount comes from manifest (endRow - startRow) and reflects real row counts,
	// unlike datacoord's pre-split FileInfo.NumRows which carries a -1 sentinel from PlainFormat::explore.
	if totalRows == 0 {
		return nil, merr.WrapErrParameterInvalidMsg(
			fmt.Sprintf("external source has %d fragments but zero total rows", len(fragments)))
	}

	if err := t.validateAddedStructFilesOnce(ctx, fragments); err != nil {
		return nil, err
	}

	// Phase 1: Allocate segment IDs (sequential, lightweight)
	type segmentWork struct {
		segmentID   int64
		binlogLogID int64
		rowCount    int64
		fragments   []packed.Fragment
	}
	var works []segmentWork
	isMilvusTableVirtualPKTask := t.parsedSpec != nil &&
		t.parsedSpec.Format == externalspec.FormatMilvusTable &&
		!packed.HasExternalPrimaryKey(t.req.GetSchema())
	isMilvusTableTask := t.parsedSpec != nil && t.parsedSpec.Format == externalspec.FormatMilvusTable
	appendWork := func(rowCount int64, fragments []packed.Fragment) error {
		// Each segment needs 2 IDs: one for segment, one for fake binlog logID
		if t.nextAllocID+1 >= t.preallocatedIDRange.End {
			return merr.WrapErrParameterInvalidMsg("insufficient pre-allocated IDs: need 2 more but only have %d IDs in range [%d, %d)",
				t.preallocatedIDRange.End-t.nextAllocID,
				t.preallocatedIDRange.Begin,
				t.preallocatedIDRange.End)
		}
		segmentID := t.nextAllocID
		binlogLogID := t.nextAllocID + 1
		t.nextAllocID += 2
		workFragments := fragments
		if t.parsedSpec != nil && t.parsedSpec.Format == externalspec.FormatMilvusTable {
			var err error
			workFragments, err = t.prepareMilvusTableDeltalogFragments(fragments)
			if err != nil {
				return err
			}
		}
		works = append(works, segmentWork{
			segmentID:   segmentID,
			binlogLogID: binlogLogID,
			rowCount:    rowCount,
			fragments:   workFragments,
		})
		return nil
	}
	if isMilvusTableTask {
		// milvus-table maps each source fragment to exactly one target segment
		// (1:1) instead of bin-packing fragments by row count. This keeps the
		// target segment aligned with a single source segment manifest, which is
		// what makes manifest reuse and the virtual-PK offset mapping well defined.
		taskLog.Info(ctx, "Assigning milvus-table fragments to one segment each",
			mlog.Int("numFragments", len(fragments)),
			mlog.Int64("totalRows", totalRows),
			mlog.Int("numSegments", len(fragments)))
		for _, fragment := range fragments {
			if err := appendWork(fragment.RowCount, []packed.Fragment{fragment}); err != nil {
				return nil, err
			}
		}
	} else {
		// DataCoord derives this target from the configured segment sizing policy
		// and passes it with the refresh request.
		targetRowsPerSegment := t.req.GetTargetRowsPerSegment()
		if targetRowsPerSegment <= 0 {
			return nil, merr.WrapErrParameterInvalidMsg("external collection target rows per segment must be positive")
		}
		if totalRows < targetRowsPerSegment {
			targetRowsPerSegment = totalRows
		}

		isPaimonTask := t.parsedSpec != nil && t.parsedSpec.Format == externalspec.FormatPaimonTable
		maxDataSplitsPerSegment := int64(len(fragments))
		if isPaimonTask {
			maxDataSplitsPerSegment = paramtable.Get().DataNodeCfg.ExternalCollectionPaimonMaxDataSplitsPerSegment.GetAsInt64()
			if maxDataSplitsPerSegment <= 0 {
				return nil, merr.WrapErrParameterInvalidMsg("Paimon max DataSplits per segment must be positive")
			}
		}

		// Native Paimon DataSplits are independent merge domains. Preserve their
		// bucket boundary while allowing several immutable DataSplits from one
		// bucket to share a Milvus segment. Direct files keep the same global
		// packing behavior as Iceberg and other file-based formats.
		packingGroups := make(map[string][]packed.Fragment)
		for _, fragment := range fragments {
			group := ""
			if isPaimonTask {
				readPath, bucket, err := packed.PaimonRoutingMeta(fragment.Properties)
				if err != nil {
					return nil, err
				}
				if readPath == packed.PaimonDataSplitReadPath {
					group = "paimon-bucket:" + strconv.FormatInt(int64(bucket), 10)
				}
			}
			packingGroups[group] = append(packingGroups[group], fragment)
		}
		groupNames := make([]string, 0, len(packingGroups))
		for group := range packingGroups {
			groupNames = append(groupNames, group)
		}
		sort.Strings(groupNames)

		type segmentBin struct {
			fragments  []packed.Fragment
			rowCount   int64
			dataSplits int64
		}
		for _, group := range groupNames {
			groupFragments := packingGroups[group]
			var groupRows int64
			for _, fragment := range groupFragments {
				groupRows += fragment.RowCount
			}

			numSegments := (groupRows + targetRowsPerSegment - 1) / targetRowsPerSegment
			isDataSplitGroup := isPaimonTask && group != ""
			if isDataSplitGroup {
				dataSplits := int64(len(groupFragments))
				bySplitLimit := (dataSplits + maxDataSplitsPerSegment - 1) / maxDataSplitsPerSegment
				if bySplitLimit > numSegments {
					numSegments = bySplitLimit
				}
			}
			if numSegments == 0 {
				numSegments = 1
			}

			sortedFragments := append([]packed.Fragment(nil), groupFragments...)
			sort.SliceStable(sortedFragments, func(i, j int) bool {
				return sortedFragments[i].RowCount > sortedFragments[j].RowCount
			})
			bins := make([]segmentBin, numSegments)
			for _, fragment := range sortedFragments {
				if err := ensureContext(ctx); err != nil {
					return nil, err
				}
				minIdx := -1
				for index := range bins {
					if isDataSplitGroup && bins[index].dataSplits >= maxDataSplitsPerSegment {
						continue
					}
					if minIdx < 0 || bins[index].rowCount < bins[minIdx].rowCount {
						minIdx = index
					}
				}
				if minIdx < 0 {
					return nil, merr.WrapErrParameterInvalidMsg("cannot place Paimon DataSplit within per-segment limit %d", maxDataSplitsPerSegment)
				}
				bins[minIdx].fragments = append(bins[minIdx].fragments, fragment)
				bins[minIdx].rowCount += fragment.RowCount
				if isDataSplitGroup {
					bins[minIdx].dataSplits++
				}
			}

			for _, bin := range bins {
				if len(bin.fragments) == 0 {
					continue
				}
				if err := appendWork(bin.rowCount, bin.fragments); err != nil {
					return nil, err
				}
			}
		}

		taskLog.Info(ctx, "Balanced fragments to segments",
			mlog.Int("numFragments", len(fragments)),
			mlog.Int64("totalRows", totalRows),
			mlog.Int("packingGroups", len(packingGroups)),
			mlog.Int("numSegments", len(works)))
	}

	taskLog.Info(ctx, "Allocated segment IDs, starting manifest creation",
		mlog.Int("numSegments", len(works)))

	// Phase 2: Create manifests concurrently with a fixed-size worker pool.
	const createManifestWorkers = 16
	const createManifestVirtualPKWorkers = 4
	manifestStart := time.Now()

	workerLimit := createManifestWorkers
	if isMilvusTableVirtualPKTask {
		workerLimit = createManifestVirtualPKWorkers
	}
	workers := workerLimit
	if workers > len(works) {
		workers = len(works)
	}
	pool := conc.NewPool[manifestBuildResult](workers)
	defer pool.Release()

	var nextAllocID atomic.Int64
	nextAllocID.Store(t.nextAllocID)
	allocEnd := t.preallocatedIDRange.End
	allocFreshSegmentID := func() (int64, bool) {
		for {
			cur := nextAllocID.Load()
			if cur >= allocEnd {
				return 0, false
			}
			if nextAllocID.CompareAndSwap(cur, cur+1) {
				return cur, true
			}
		}
	}

	// phase2Ctx cancels unqueued/unstarted segments and retry backoff once any
	// worker fails terminally, while in-flight attempts keep caller ctx so a
	// sibling failure never interrupts a healthy writer mid-upload (where
	// milvus-storage's Destroy does not Abort SDK/GCS multipart streams).
	phase2Ctx, cancelPhase2 := context.WithCancel(ctx)
	defer cancelPhase2()

	manifestPaths := make([]string, len(works))
	futures := make([]*conc.Future[manifestBuildResult], 0, len(works))
	for i := range works {
		if phase2Ctx.Err() != nil {
			break
		}
		work := works[i]
		futures = append(futures, pool.Submit(func() (manifestBuildResult, error) {
			// Honor cancellation so workers bail out quickly once the
			// caller gives up or a sibling segment fails terminally.
			if err := phase2Ctx.Err(); err != nil {
				return manifestBuildResult{}, err
			}
			segID, manifestPath, err := t.createSegmentManifestWithRetry(ctx, phase2Ctx, work.segmentID, work.fragments, allocFreshSegmentID)
			if err != nil {
				cancelPhase2()
				return manifestBuildResult{}, err
			}
			return manifestBuildResult{segmentID: segID, manifestPath: manifestPath}, nil
		}))
	}

	// Wait for all submitted futures; preserve the first non-cancellation error
	// while still waiting for every goroutine to finish.
	var firstErr error
	for i, f := range futures {
		res, err := f.Await()
		if err != nil {
			if firstErr == nil || (errors.Is(firstErr, context.Canceled) && !errors.Is(err, context.Canceled)) {
				firstErr = err
			}
			continue
		}
		// Retried segments intentionally keep their Phase-1 binlogLogID instead
		// of allocating a fresh pair: buildFakeBinlogs only requires a unique
		// synthetic LogID from preallocatedIDRange and has no path or adjacency
		// invariant coupling binlogLogID to segmentID+1.
		works[i].segmentID = res.segmentID
		manifestPaths[i] = res.manifestPath
	}
	t.nextAllocID = nextAllocID.Load()

	manifestDuration := time.Since(manifestStart)
	taskLog.Info(ctx, "CreateManifest phase completed",
		mlog.Int("numSegments", len(works)),
		mlog.Int("workers", workers),
		mlog.Duration("duration", manifestDuration))

	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if firstErr != nil {
		return nil, firstErr
	}

	// Phase 3: Sample field sizes so that downstream code (QueryNode memory
	// estimation) can use Binlog.MemorySize directly, eliminating the need
	// for a separate Take-sampling step at load time. Two modes:
	//   - samplePerSegment=false (default): sample only the first segment
	//     and reuse that average for all segments in this task. Cheap, but
	//     can be off when row density varies across files.
	//   - samplePerSegment=true: sample each segment independently. More
	//     I/O, but per-segment MemorySize is accurate.
	//
	// If a later segment's sampling fails, we fall back to the first
	// successful avgBytesPerRow so MemorySize is never written as 0 — a
	// zero MemorySize would make QueryNode's memory estimation collapse
	// and risk OOM on load. If ALL samples fail (or return a 0 sum because
	// the schema has no ExternalField-mapped fields, or the sampled rows
	// somehow evaluate to 0 bytes), we fail the task rather than silently
	// producing zero-sized segments that would skew QN's resource estimator
	// and risk OOM on load.
	samplePerSegment := paramtable.Get().QueryNodeCfg.ExternalCollectionSamplePerSegment.GetAsBool()
	sampleRows := paramtable.Get().QueryNodeCfg.ExternalCollectionSampleRows.GetAsInt()
	segmentAvgBytes := make([]int64, len(works))
	var fallbackAvg int64
	functionOutputAvgBytes, err := estimateFunctionOutputBytesPerRow(t.req.GetSchema())
	if err != nil {
		return nil, err
	}

	// firstSampleErr captures the first underlying sampling failure so we
	// can surface the real root cause (e.g. "Column 'xxx' not found in
	// schema" from an external_field typo, issue #48637) to the client
	// instead of a generic "sampling failed for all N segment(s)" message.
	var firstSampleErr error
	var sampleErrMu sync.Mutex
	recordErr := func(err error) {
		sampleErrMu.Lock()
		if firstSampleErr == nil {
			firstSampleErr = err
		}
		sampleErrMu.Unlock()
	}

	sampleOne := func(manifestPath string, rows int) (int64, error) {
		fieldSizes, err := packed.SampleExternalFieldSizes(
			manifestPath, rows,
			t.req.GetCollectionID(),
			t.req.GetExternalSource(),
			t.req.GetExternalSpec(),
			t.req.GetSchema(),
			t.req.GetStorageConfig(),
		)
		if err != nil {
			taskLog.Warn(ctx, "failed to sample external field sizes",
				mlog.String("manifestPath", manifestPath),
				mlog.Err(err))
			recordErr(err)
			return 0, err
		}
		total := sumFieldSizes(fieldSizes, t.req.GetSchema())
		if total <= 0 {
			// A non-positive total is treated as a sample failure so the
			// caller can decide whether to fall back or fail the task. The
			// zero can come from (a) a schema with no ExternalField-mapped
			// fields, or (b) a Parquet file whose sampled rows really are
			// empty — both are degenerate and must not feed QN a zero.
			taskLog.Warn(ctx, "external field size sample produced non-positive total",
				mlog.String("manifestPath", manifestPath),
				mlog.Int64("total", total))
			err = merr.WrapErrParameterInvalidMsg("sampled field sizes sum to %d (schema may have no external_field mappings, or sampled rows are empty)", total)
			recordErr(err)
			return 0, err
		}
		return total, nil
	}

	if len(manifestPaths) > 0 {
		if samplePerSegment {
			for i, mp := range manifestPaths {
				if avg, err := sampleOne(mp, sampleRows); err == nil {
					segmentAvgBytes[i] = avg
					if fallbackAvg == 0 {
						fallbackAvg = avg
					}
				}
			}
			taskLog.Info(ctx, "per-segment sampling complete",
				mlog.Int("numSegments", len(manifestPaths)),
				mlog.Int64("fallbackAvgBytesPerRow", fallbackAvg))
		} else {
			if avg, err := sampleOne(manifestPaths[0], sampleRows); err == nil {
				fallbackAvg = avg
				for i := range segmentAvgBytes {
					segmentAvgBytes[i] = avg
				}
			}
			taskLog.Info(ctx, "single-sample complete",
				mlog.Int64("avgBytesPerRow", fallbackAvg))
		}
		// If every sample failed, fail the task rather than emitting
		// zero-MemorySize fake binlogs that would collapse QueryNode's
		// resource estimator and risk OOM on load. We prefer a loud
		// failure (retry-eligible via the task state machine) over a
		// silent success that corrupts downstream accounting.
		//
		// Embed firstSampleErr (issue #48637) so the client-facing
		// RefreshFailed reason names the root cause (e.g. column not
		// found in parquet) rather than forcing the operator to SSH
		// into datanode logs.
		if fallbackAvg == 0 {
			rootCause := "unknown (no sample attempted)"
			if firstSampleErr != nil {
				rootCause = firstSampleErr.Error()
			}
			hint := ""
			if strings.Contains(rootCause, "not found in schema") {
				hint = "; check external_field mappings in collection schema against actual parquet columns"
			}
			return nil, merr.WrapErrParameterInvalidMsg(
				"external field size sampling failed for all %d segment(s): %s%s",
				len(manifestPaths), rootCause, hint)
		}
		// Fill any zero slots (sampling failed mid-loop) with the first
		// successful average so every segment gets a non-zero MemorySize.
		for i, v := range segmentAvgBytes {
			if v == 0 {
				segmentAvgBytes[i] = fallbackAvg
			}
		}
	}

	// Phase 4: Build result and mappings (sequential, lightweight)
	result := make([]*datapb.SegmentInfo, 0, len(works))
	for i, work := range works {
		memorySize := (segmentAvgBytes[i] + functionOutputAvgBytes) * work.rowCount
		seg := &datapb.SegmentInfo{
			ID:             work.segmentID,
			CollectionID:   t.req.GetCollectionID(),
			PartitionID:    t.req.GetPartitionID(),
			NumOfRows:      work.rowCount,
			ManifestPath:   manifestPaths[i],
			StorageVersion: storage.StorageV3,
			SchemaVersion:  t.req.GetSchema().GetVersion(),
			Level:          datapb.SegmentLevel_L1,
			// Fake binlog so downstream treats external segments like normal
			// StorageV3 segments. MemorySize is pre-computed from Take sampling
			// so QueryNode skips the external-specific sampling path.
			Binlogs: buildFakeBinlogs(work.binlogLogID, work.rowCount, memorySize, t.req.GetSchema(), t.parsedSpec.Format),
		}
		result = append(result, seg)
	}

	return result, nil
}

// createSegmentManifestWithRetry builds a segment manifest with bounded retry
// on transient storage failures. Each retry allocates a fresh segment ID from
// the task's pre-allocated range so abandoned files under the failed segment
// prefix stay unregistered and eligible for V3 orphan GC.
func (t *RefreshExternalCollectionTask) createSegmentManifestWithRetry(
	attemptCtx context.Context,
	retryCtx context.Context,
	initialSegmentID int64,
	fragments []packed.Fragment,
	allocFreshSegmentID func() (int64, bool),
) (int64, string, error) {
	segmentID := initialSegmentID
	var manifestPath string
	var attempt uint
	var lastTransientErr error
	retrySleep := t.segmentManifestRetrySleep
	if retrySleep <= 0 {
		retrySleep = defaultSegmentManifestRetrySleep
	}
	err := retry.Do(retryCtx, func() error {
		attempt++
		if err := ensureContext(retryCtx); err != nil {
			return retry.Unrecoverable(err)
		}
		if attempt > 1 {
			nextID, ok := allocFreshSegmentID()
			if !ok {
				mlog.Warn(attemptCtx, "pre-allocated segment IDs exhausted; cannot rebuild segment after transient manifest failure",
					mlog.FieldTaskID(t.req.GetTaskID()),
					mlog.FieldCollectionID(t.req.GetCollectionID()),
					mlog.FieldSegmentID(segmentID),
					mlog.Uint("attempt", attempt-1),
					mlog.Err(lastTransientErr))
				return retry.Unrecoverable(lastTransientErr)
			}
			mlog.Warn(attemptCtx, "rebuilding external segment with fresh segment ID after transient manifest failure",
				mlog.FieldTaskID(t.req.GetTaskID()),
				mlog.FieldCollectionID(t.req.GetCollectionID()),
				mlog.FieldSegmentID(segmentID),
				mlog.Int64("nextSegmentID", nextID),
				mlog.Uint("attempt", attempt),
				mlog.Err(lastTransientErr))
			segmentID = nextID
		}
		var path string
		var err error
		if t.hasFunctions() {
			path, err = t.createManifestWithFunctions(attemptCtx, segmentID, fragments)
		} else {
			path, err = t.createManifestForSegment(attemptCtx, segmentID, fragments)
		}
		if err == nil {
			manifestPath = path
			return nil
		}
		wrapped := merr.Wrapf(err, "failed to create manifest for segment %d", segmentID)
		lastTransientErr = wrapped
		return wrapped
	},
		retry.Attempts(segmentManifestRetryAttempts),
		retry.Sleep(retrySleep),
		retry.RetryErr(func(err error) bool {
			return isRetryableSegmentManifestErr(retryCtx, err)
		}),
	)
	if err != nil {
		if ctxErr := ensureContext(retryCtx); ctxErr != nil {
			return segmentID, "", ctxErr
		}
		return segmentID, "", err
	}
	return segmentID, manifestPath, nil
}

// createManifestForSegment creates a manifest file for the segment
func (t *RefreshExternalCollectionTask) createManifestForSegment(
	ctx context.Context,
	segmentID int64,
	fragments []packed.Fragment,
) (string, error) {
	// All segments now use final paths with real IDs (no temporary paths needed)
	// Pre-allocated IDs ensure we can write directly to final locations
	basePath := storage.SegmentManifestBasePath(
		t.req.GetStorageConfig().GetRootPath(),
		t.req.GetCollectionID(),
		t.req.GetPartitionID(),
		segmentID,
	)

	manifestPath, err := packed.CreateSegmentManifestWithBasePathAndExtfs(
		ctx,
		basePath,
		t.parsedSpec.Format,
		t.columns,
		fragments,
		t.req.GetStorageConfig(),
		packed.ExternalSpecContext{
			StructBindings:    packed.BuildExternalStructBindings(t.req.GetSchema()),
			CollectionID:      t.req.GetCollectionID(),
			Source:            t.req.GetExternalSource(),
			Spec:              t.req.GetExternalSpec(),
			MilvusTablePKMode: packed.MilvusTablePrimaryKeyModeFromSchema(t.req.GetSchema()),
		},
	)
	if err != nil {
		return "", err
	}
	if t.parsedSpec.Format == externalspec.FormatMilvusTable {
		return t.postProcessMilvusTableDeltalogs(ctx, basePath, manifestPath, segmentID, fragments)
	}
	return manifestPath, nil
}

// hasFunctions returns true if the schema defines any functions.
func (t *RefreshExternalCollectionTask) hasFunctions() bool {
	return len(t.req.GetSchema().GetFunctions()) > 0
}

// createManifestWithFunctions builds an input manifest from the segment's
// fragments, runs schema functions, and appends a function-output column group
// on top. External input files are referenced, never copied.
func (t *RefreshExternalCollectionTask) createManifestWithFunctions(
	ctx context.Context,
	segmentID int64,
	fragments []packed.Fragment,
) (string, error) {
	if t.parsedSpec != nil && t.parsedSpec.Format == externalspec.FormatMilvusTable {
		return "", merr.WrapErrParameterInvalidMsg("milvus-table external collection does not support function output fields")
	}
	basePath := storage.SegmentManifestBasePath(
		t.req.GetStorageConfig().GetRootPath(),
		t.req.GetCollectionID(),
		t.req.GetPartitionID(),
		segmentID,
	)

	manifestPath, err := ExecuteFunctionsForSegment(
		ctx,
		t.req.GetSchema(),
		fragments,
		t.parsedSpec.Format,
		t.req.GetStorageConfig(),
		t.req.GetCollectionID(),
		segmentID,
		basePath,
		t.req.GetClusterID(),
	)
	if err != nil {
		return "", err
	}
	return manifestPath, nil
}

// buildFakeBinlogs creates a synthetic FieldBinlog slice for an external segment.
// It uses DefaultShortColumnGroupID (0) to match StorageV3 convention, so that
// downstream code (row count calculation, index association, memory estimation)
// treats external segments the same as normal packed segments.
// ChildFields lists the fields associated with the synthetic group. The source
// location is derived from the manifest and does not occupy a group column.
func buildFakeBinlogs(logID, numRows, memorySize int64, schema *schemapb.CollectionSchema, format string) []*datapb.FieldBinlog {
	var childFields []int64
	if schema != nil {
		for _, field := range typeutil.GetAllFieldSchemas(schema) {
			if typeutil.IsSourceLocationField(schema, field) {
				continue
			}
			childFields = append(childFields, field.GetFieldID())
		}
	}
	return []*datapb.FieldBinlog{
		{
			FieldID:     int64(storagecommon.DefaultShortColumnGroupID),
			ChildFields: childFields,
			Format:      format,
			Binlogs: []*datapb.Binlog{
				{
					LogID:      logID,
					EntriesNum: numRows,
					MemorySize: memorySize,
					LogSize:    memorySize, // conservative: assume no compression
				},
			},
		},
	}
}

// estimateFunctionOutputBytesPerRow computes the per-row memory estimate for
// fields generated during refresh. These fields are not present in external
// source samples, so add them explicitly to the fake binlog memory size.
func estimateFunctionOutputBytesPerRow(schema *schemapb.CollectionSchema) (int64, error) {
	var total int64
	outputFields, err := functionOutputFields(schema)
	if err != nil {
		return 0, err
	}
	for _, field := range outputFields {
		size, err := typeutil.EstimateSizePerRecord(&schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{field},
		})
		if err != nil {
			return 0, merr.Wrapf(err, "estimate function output field %s", field.GetName())
		}
		total += int64(size)
	}
	return total, nil
}

// sumFieldSizes computes total avgBytesPerRow from per-field sampling results.
func sumFieldSizes(fieldSizes map[string]int64, schema *schemapb.CollectionSchema) int64 {
	if schema == nil {
		var total int64
		for _, v := range fieldSizes {
			total += v
		}
		return total
	}
	columnResolver := typeutil.NewStorageColumnResolver(schema)
	var total int64
	for _, field := range typeutil.GetAllFieldSchemas(schema) {
		columnName, ok := columnResolver.SourceDataColumnName(field)
		if !ok {
			continue
		}
		if !columnResolver.IsMilvusTable() {
			// Sampling reports each logical projection separately: sibling Struct
			// children share a physical parent but have distinct decoded sizes.
			columnName = field.GetExternalField()
		}
		if avgBytes, ok := fieldSizes[columnName]; ok && avgBytes > 0 {
			total += avgBytes
		}
	}
	if columnResolver.IsMilvusTable() && packed.HasExternalPrimaryKey(schema) {
		timestampColumn := strconv.FormatInt(common.TimeStampField, 10)
		if avgBytes, ok := fieldSizes[timestampColumn]; ok && avgBytes > 0 {
			total += avgBytes
		}
	}
	return total
}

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

package segments

import (
	"context"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/samber/lo"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/querynodev2/segments/state"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/pklookupfixture"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/stage"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type physicalLoadPhase uint8

const (
	loadPrepared physicalLoadPhase = iota
	loadConsumed                   // Load has started, failed, or its read has already been taken.
	loadReadReady
	loadClosed
)

// NativeLoad keeps the native plan and its source alive together. Do not copy it.
// Use it serially and close it even on cancellation or failure.
// A new base holds a direct pin. A private read owns its own parent pin.
type NativeLoad struct {
	plan       *segcore.SegmentLoadPlan
	collection *Collection
	info       *querypb.SegmentLoadInfo
	pinned     *LocalSegment
	guard      state.LoadStateLockGuard
	read       *sealedReadState
	phase      physicalLoadPhase
}

// PrepareInitialLoad claims an unloaded sealed segment before planning.
// The caller keeps the prepared info and collection immutable through Close.
func (s *LocalSegment) PrepareInitialLoad(ctx context.Context, info *querypb.SegmentLoadInfo) (*NativeLoad, error) {
	if s == nil || info == nil || s.GetCollection() == nil || s.Type() != SegmentTypeSealed || s.Level() == datapb.SegmentLevel_L0 {
		return nil, merr.WrapErrServiceInternalMsg("initial load requires a sealed local data segment")
	}
	if err := s.PinIfNotReleased(); err != nil {
		return nil, err
	}
	p := &NativeLoad{info: info, collection: s.GetCollection(), pinned: s}
	transferred := false
	defer func() {
		if !transferred {
			p.Close()
		}
	}()
	var err error
	p.guard, err = s.StartLoadData()
	if err != nil {
		return nil, err
	}
	if p.guard == nil {
		return nil, merr.WrapErrServiceInternalMsg("new physical segment is already loaded")
	}
	p.plan, err = segcore.PrepareSegmentLoadPlan(ctx, s.csegment)
	if err != nil {
		return nil, err
	}
	transferred = true
	return p, nil
}

// checkMilvusTableColumnGroups rejects a milvus-table segment whose column
// groups segcore would read through this cluster's own storage. A target
// imported before the import checked source paths may name such files. Run it
// before load info reaches segcore.
func checkMilvusTableColumnGroups(ctx context.Context, schema *schemapb.CollectionSchema, info *querypb.SegmentLoadInfo) error {
	if !typeutil.NewStorageColumnResolver(schema).IsMilvusTable() {
		return nil
	}
	return packed.CheckMilvusTableColumnGroupPaths(ctx, info.GetManifestPath(), packed.CreateStorageConfig(), packed.ExternalSpecContext{
		CollectionID: info.GetCollectionID(),
		Source:       schema.GetExternalSource(),
		Spec:         schema.GetExternalSpec(),
	})
}

// PrepareReadLoad plans on a private fork. The caller keeps collection
// and the manifest alive through Close.
func (s *LocalSegment) PrepareReadLoad(ctx context.Context, reuse ReadState, info *querypb.SegmentLoadInfo, collection *Collection) (*NativeLoad, error) {
	if s == nil || info == nil || collection == nil || s.Type() != SegmentTypeSealed {
		return nil, merr.WrapErrServiceInternalMsg("physical read preparation requires a sealed local segment, collection and load info")
	}
	if err := checkMilvusTableColumnGroups(ctx, collection.Schema(), info); err != nil {
		return nil, err
	}
	read, err := s.pinReadState(reuse)
	if err != nil {
		return nil, err
	}
	p := &NativeLoad{info: info, collection: collection, read: read}
	transferred := false
	defer func() {
		if !transferred {
			p.Close()
		}
	}()
	p.plan, err = segcore.PrepareReadStateLoadPlan(ctx, read.native, &segcore.ReopenRequest{
		LoadInfo: info, Collection: collection.GetCCollection(),
		LoadFields: collection.loadFields.Collect(), FieldHints: collection.fieldHints,
	})
	if err != nil {
		return nil, err
	}
	transferred = true
	return p, nil
}

// Estimate returns only the resource values of the captured plan.
func (p *NativeLoad) Estimate() segcore.SegmentLoadEstimate {
	return p.plan.SegmentLoadEstimate
}

// Prepared reports whether this plan can still be admitted and executed.
func (p *NativeLoad) Prepared() bool {
	return p != nil && p.plan != nil && p.phase == loadPrepared
}

// Execute calls loadDelta after loading a sealed base or before executing a
// private read plan. The caller skips historical deletes when reusing a base.
func (p *NativeLoad) Execute(ctx context.Context, cm storage.ChunkManager, loadDelta func(context.Context, *LocalSegment) error) error {
	if !p.Prepared() {
		return merr.WrapErrServiceInternalMsg("physical load has already executed or closed")
	}
	if loadDelta == nil {
		return merr.WrapErrServiceInternalMsg("physical load requires a delta loader")
	}
	p.phase = loadConsumed
	if err := ctx.Err(); err != nil {
		return err
	}
	var err error
	if p.pinned != nil {
		err = measureLoadPhase(preparedPhysicalSegmentStage, func() error { return p.loadSegment(ctx, cm) })
		if err == nil {
			err = measureLoadPhase(preparedPhysicalDeltaStage, func() error { return loadDelta(ctx, p.pinned) })
		}
	} else {
		err = measureLoadPhase(preparedPhysicalReadStage, func() error {
			if err := loadDelta(ctx, p.read.parent); err != nil {
				return err
			}
			failpoint.Inject("rejectPKLookupLoad", func(value failpoint.Value) {
				for _, index := range p.info.GetIndexInfos() {
					if pklookupfixture.RejectLoad(value, pklookupfixture.LoadIdentity{
						Collection: p.info.GetCollectionID(), Segment: p.info.GetSegmentID(), Index: index.GetIndexID(), Build: index.GetBuildID(), Version: index.GetIndexVersion(),
					}, p.info.GetManifestPath()) {
						failpoint.Return(merr.WrapErrServiceUnavailableMsg("injected lookup load failure for segment %d", p.info.GetSegmentID()))
					}
				}
			})
			// TODO: Bound native scratch by the admitted limits. Growing the
			// executor during delta replay can increase the number of mmap writers.
			if err := p.plan.Execute(ctx); err != nil {
				return err
			}
			return p.read.validateLoad(ctx, p.info, p.collection)
		})
	}
	if err == nil {
		p.phase = loadReadReady
	}
	return err
}

func (p *NativeLoad) loadSegment(ctx context.Context, cm storage.ChunkManager) error {
	err := p.pinned.loadSealed(ctx, p.info, p.plan, cm)
	if err != nil {
		p.pinned.ReleaseSegmentData()
	} else {
		recordLoadedSegmentSize(ctx, p.pinned)
	}
	p.guard.Done(err)
	p.guard = nil
	if err == nil {
		err = p.pinned.ValidateQueryViewFields(p.collection)
	}
	return err
}

// TakeReadState transfers the validated private read or pins the first read
// of a finalized sealed segment. Call once after Execute succeeds and keep
// the returned read alive until Close has released the native plan.
func (p *NativeLoad) TakeReadState(ctx context.Context) (ReadState, error) {
	if p == nil || p.phase != loadReadReady {
		return nil, merr.WrapErrServiceInternalMsg("physical load has no read state available")
	}
	p.phase = loadConsumed
	if p.pinned != nil {
		return p.pinned.PinInitialReadState(ctx, p.info, p.collection)
	}
	read := p.read
	p.read = nil
	return read, nil
}

// Close releases the native plan before the direct pin or untaken read.
// The caller owns the segment and releases the reservation after cleanup.
func (p *NativeLoad) Close() {
	if p == nil || p.phase == loadClosed {
		return
	}
	p.phase = loadClosed
	if p.plan != nil {
		p.plan.Close()
	}
	if p.guard != nil {
		p.guard.Done(context.Canceled)
		p.guard = nil
	}
	if p.pinned != nil {
		p.pinned.Unpin()
	}
	if p.read != nil {
		p.read.ReleaseReadState()
		p.read = nil
	}
}

func (segment *LocalSegment) loadSealed(ctx context.Context, loadInfo *querypb.SegmentLoadInfo, plan *segcore.SegmentLoadPlan, cm storage.ChunkManager) error {
	if plan == nil {
		return merr.WrapErrServiceInternalMsg("missing load plan for sealed segment %d", segment.ID())
	}
	if mlog.LevelEnabled(mlog.DebugLevel) {
		// TODO: Collect only the logged IDs and count without building binlog lists or index paths.
		collection := segment.GetCollection()
		indexedFieldInfos, _, textIndexes, unindexedTextFields, jsonKeyStats, _, _ := separateLoadInfoV2(ctx, loadInfo, collection.Schema())

		mlog.Debug(ctx, "Start loading fields...",
			mlog.Int("indexedFields count", len(indexedFieldInfos)),
			mlog.Int64s("indexed text fields", lo.Keys(textIndexes)),
			mlog.Int64s("unindexed text fields", lo.Keys(unindexedTextFields)),
			mlog.Int64s("indexed json key fields", lo.Keys(jsonKeyStats)),
		)
	}
	if err := segment.load(ctx, loadInfo, plan.Execute); err != nil {
		return merr.Wrap(err, "At Load")
	}

	return measureLoadPhase(sealedPostLoadStage, func() error {
		for _, indexInfo := range loadInfo.IndexInfos {
			segment.fieldIndexes.Insert(indexInfo.GetIndexID(), &IndexedFieldInfo{
				FieldBinlog: &datapb.FieldBinlog{
					FieldID: indexInfo.GetFieldID(),
				},
				IndexInfo: indexInfo,
				IsLoaded:  true,
			})
		}

		// TODO: Revisit the legacy entry-count repair (#23654). The field indexes
		// above retain field IDs without the binlogs that patchEntryNumber checks.
		started := time.Now()
		if err := segment.patchEntryNumber(ctx, loadInfo, cm); err != nil {
			return err
		}
		mlog.Debug(ctx, "Finish loading segment", mlog.Duration("patchEntryNumberSpan", time.Since(started)))
		return nil
	})
}

func recordLoadedSegmentSize(ctx context.Context, local *LocalSegment) {
	loadInfo := local.LoadInfo()
	var manifest *packed.LoadManifest
	if ctx != nil && loadInfo.GetManifestPath() != "" {
		manifest = packed.LoadManifestFromContext(ctx, loadInfo.GetManifestPath())
	}
	relatedDataSize := calculateSegmentLogSizeWithManifest(loadInfo, manifest)
	if local.relatedDataSize != nil {
		local.relatedDataSize.Store(relatedDataSize)
	}
	local.updateLoadedBinlogSize(calculateSegmentMemorySize(loadInfo))
}

func (segment *LocalSegment) patchEntryNumber(ctx context.Context, loadInfo *querypb.SegmentLoadInfo, cm storage.ChunkManager) error {
	var needReset bool

	segment.fieldIndexes.Range(func(indexID int64, info *IndexedFieldInfo) bool {
		for _, info := range info.FieldBinlog.GetBinlogs() {
			if info.GetEntriesNum() == 0 {
				needReset = true
				return false
			}
		}
		return true
	})
	if !needReset {
		return nil
	}

	mlog.Warn(context.TODO(), "legacy segment binlog found, start to patch entry num", mlog.Int64("segmentID", segment.ID()))
	rowIDField := lo.FindOrElse(loadInfo.BinlogPaths, nil, func(binlog *datapb.FieldBinlog) bool {
		return binlog.GetFieldID() == common.RowIDField
	})

	if rowIDField == nil {
		return merr.WrapErrDataIntegrityMsg("rowID field binlog not found")
	}

	counts := make([]int64, 0, len(rowIDField.GetBinlogs()))
	for _, binlog := range rowIDField.GetBinlogs() {
		// binlog.LogPath has already been filled
		bs, err := cm.Read(ctx, binlog.LogPath)
		if err != nil {
			return err
		}

		// get binlog entry num from rowID field
		// since header does not store entry numb, we have to read all data here

		reader, err := storage.NewBinlogReader(bs)
		if err != nil {
			return err
		}
		er, err := reader.NextEventReader()
		if err != nil {
			return err
		}

		rowIDs, _, err := er.GetInt64FromPayload()
		if err != nil {
			return err
		}
		counts = append(counts, int64(len(rowIDs)))
	}

	var err error
	segment.fieldIndexes.Range(func(indexID int64, info *IndexedFieldInfo) bool {
		if len(info.FieldBinlog.GetBinlogs()) != len(counts) {
			err = merr.WrapErrDataIntegrityMsg("rowID & index binlog number not matched")
			return false
		}
		for i, binlog := range info.FieldBinlog.GetBinlogs() {
			binlog.EntriesNum = counts[i]
		}
		return true
	})
	return err
}

// Count a panic as a failed phase and let the task owner recover it.
func measureLoadPhase(recorder *stage.Recorder, run func() error) error {
	started := time.Now()
	result := stage.Error
	defer func() { recorder.Observe(time.Since(started), result) }()
	err := run()
	result = stage.Outcome(err)
	return err
}

var (
	nativeLoadStage              = stage.New("queryNode", "physical_load", "csegment_load")
	syncJSONStatsStage           = stage.New("queryNode", "physical_load", "sync_json_stats")
	sealedPostLoadStage          = stage.New("queryNode", "physical_load", "sealed_post_load")
	preparedPhysicalReadStage    = stage.New("queryNode", "physical_load", "execute_read")
	preparedPhysicalSegmentStage = stage.New("queryNode", "physical_load", "execute_segment")
	preparedPhysicalDeltaStage   = stage.New("queryNode", "physical_load", "delta")
)

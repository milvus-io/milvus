package segcore

/*
#cgo pkg-config: milvus_core

#include "common/type_c.h"
#include "futures/future_c.h"
#include "segcore/collection_c.h"
#include "segcore/segment_c.h"
#include "segcore/plan_c.h"
*/
import "C"

import (
	"context"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/metastore/kv/binlog"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/cgo"
	"github.com/milvus-io/milvus/internal/util/schemautil"
	"github.com/milvus-io/milvus/internal/util/segcore/loadresource"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/segcorepb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/stage"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

const (
	SegmentTypeGrowing SegmentType = commonpb.SegmentState_Growing
	SegmentTypeSealed  SegmentType = commonpb.SegmentState_Sealed
)

type (
	SegmentType       = commonpb.SegmentState
	CSegmentInterface C.CSegmentInterface
)

// CreateCSegmentRequest is a request to create a segment.
type CreateCSegmentRequest struct {
	Collection        *CCollection
	SegmentID         int64
	SegmentType       SegmentType
	IsSorted          bool
	LoadInfo          *querypb.SegmentLoadInfo
	LoadManifest      *packed.LoadManifest
	LoadFields        []int64 // independent sealed load scope; never mutates CCollection
	FieldHints        []int64 // explicit preloads within the bound scope; empty means none
	ExplicitLoadScope bool    // QN scope distinguishes empty from legacy all-fields
}

func (req *CreateCSegmentRequest) getCSegmentType() C.SegmentType {
	var segmentType C.SegmentType
	switch req.SegmentType {
	case SegmentTypeGrowing:
		segmentType = C.Growing
	case SegmentTypeSealed:
		segmentType = C.Sealed
	default:
		panic(fmt.Sprintf("invalid segment type: %d", req.SegmentType))
	}
	return segmentType
}

// CreateCSegment creates a segment from a CreateCSegmentRequest.
func CreateCSegment(req *CreateCSegmentRequest) (CSegment, error) {
	return CreateCSegmentWithContext(context.Background(), req)
}

// CreateCSegmentWithContext reuses the pinned manifest for growing recovery.
func CreateCSegmentWithContext(ctx context.Context, req *CreateCSegmentRequest) (CSegment, error) {
	var ptr C.CSegmentInterface
	var status C.CStatus
	var createTimer stage.Timer
	if req.LoadInfo != nil {
		path := req.LoadInfo.GetManifestPath()
		manifest := req.LoadManifest
		growingManifest := req.SegmentType == SegmentTypeGrowing && req.LoadInfo.GetStorageVersion() == storage.StorageV3 && path != ""
		if growingManifest && !manifest.Matches(path) {
			manifest = packed.LoadManifestFromContext(ctx, path)
			if manifest == nil {
				var err error
				manifest, err = packed.OpenLoadManifest(ctx, path, packed.CreateStorageConfig())
				if err != nil {
					return nil, merr.Wrapf(err, "open manifest for growing segment %d", req.SegmentID)
				}
				defer manifest.Close()
			}
		}
		schema := req.Collection.Schema()
		convertTimer := segmentConvert.Begin()
		segLoadInfo, err := convertToSegcoreSegmentLoadInfo(req.LoadInfo, schema, manifest, packed.ManifestReadCreate)
		convertTimer.End(err)
		if err != nil {
			return nil, merr.Wrap(err, "failed to convert segment load info")
		}
		segLoadInfo.FieldHints = req.FieldHints
		if req.SegmentType == SegmentTypeSealed {
			setEstimateColumnGroups(segLoadInfo, schema, req.LoadInfo)
		}
		var manifestSizesComplete bool
		if growingManifest {
			segLoadInfo.FieldUncompressedSizes, manifestSizesComplete = manifest.FieldUncompressedSizes(schema, req.LoadInfo.GetNumOfRows())
		}
		marshalTimer := segmentMarshal.Begin()
		loadInfoBlob, err := proto.Marshal(segLoadInfo)
		marshalTimer.End(err)
		if err != nil {
			return nil, err
		}

		var fields *C.int64_t
		if len(req.LoadFields) > 0 {
			fields = (*C.int64_t)(unsafe.Pointer(&req.LoadFields[0]))
		}
		createTimer = segmentCgoCreate.Begin()
		if req.ExplicitLoadScope && req.SegmentType == SegmentTypeSealed {
			status = C.NewSealedSegmentWithManifest(req.Collection.rawPointer(), C.int64_t(req.SegmentID), &ptr, C.bool(req.IsSorted), (*C.uint8_t)(unsafe.Pointer(&loadInfoBlob[0])), C.int64_t(len(loadInfoBlob)), fields, C.int64_t(len(req.LoadFields)), req.LoadManifest.Native())
		} else if growingManifest {
			status = C.NewGrowingSegmentWithManifest(req.Collection.rawPointer(), C.int64_t(req.SegmentID), &ptr, (*C.uint8_t)(unsafe.Pointer(&loadInfoBlob[0])), C.int64_t(len(loadInfoBlob)), manifest.Native(), C.bool(manifestSizesComplete))
		} else {
			// Legacy load fields control preloading; they are not an immutable
			// QueryView field selection. Preserve lazy loading and schema evolution.
			status = C.NewSegmentWithLoadInfo(req.Collection.rawPointer(), req.getCSegmentType(), C.int64_t(req.SegmentID), &ptr, C.bool(req.IsSorted), (*C.uint8_t)(unsafe.Pointer(&loadInfoBlob[0])), C.int64_t(len(loadInfoBlob)))
		}
	} else {
		createTimer = segmentCgoCreate.Begin()
		status = C.NewSegment(req.Collection.rawPointer(), req.getCSegmentType(), C.int64_t(req.SegmentID), &ptr, C.bool(req.IsSorted))
	}
	createErr := ConsumeCStatusIntoError(&status)
	createTimer.End(createErr)
	if err := createErr; err != nil {
		return nil, err
	}
	seg := &cSegmentImpl{id: req.SegmentID, ptr: ptr}
	if req.LoadInfo != nil {
		if commitTs := req.LoadInfo.GetCommitTimestamp(); commitTs != 0 {
			commitTimer := segmentCommit.Begin()
			commitErr := seg.SetCommitTimestamp(commitTs)
			commitTimer.End(commitErr)
			if err := commitErr; err != nil {
				C.DeleteSegment(ptr)
				return nil, merr.Wrap(err, "failed to set commit timestamp on segment")
			}
		}
	}
	return seg, nil
}

// cSegmentImpl is a wrapper for cSegmentImplInterface.
type cSegmentImpl struct {
	// Release takes both guards. GC rebuilds may overlap Apply.
	// Other operations still require the caller to pin the segment.
	applyMu          sync.Mutex
	gcMu             sync.Mutex
	nextUpdateReport atomic.Int64
	id               int64
	ptr              C.CSegmentInterface
}

// PinSealedReadState retains the source's current columns and indexes.
// If source is a previous read state, it only needs to stay alive through
// this call. Keep the original base segment alive until the returned segment
// is released because the shared delete record calls back into the base.
func PinSealedReadState(source CSegment) (CSegment, error) {
	var ptr C.CSegmentInterface
	status := C.PinSealedSegmentReadState(C.CSegmentInterface(source.RawPointer()), &ptr)
	if err := ConsumeCStatusIntoError(&status); err != nil {
		return nil, err
	}
	return &cSegmentImpl{id: source.ID(), ptr: ptr}, nil
}

// ID returns the ID of the segment.
func (s *cSegmentImpl) ID() int64 {
	return s.id
}

// RawPointer returns the raw pointer of the segment.
func (s *cSegmentImpl) RawPointer() CSegmentInterface {
	return CSegmentInterface(s.ptr)
}

// PhysicalRowCount includes deleted rows because deletes do not renumber offsets.
// The caller must hold the segment's read handle for the duration of the call.
func PhysicalRowCount(segment CSegment) int64 {
	count := C.GetRowCount(C.CSegmentInterface(segment.RawPointer()))
	runtime.KeepAlive(segment)
	return int64(count)
}

// RowNum returns the number of rows in the segment.
func (s *cSegmentImpl) RowNum() int64 {
	rowCount := C.GetRealCount(s.ptr)
	return int64(rowCount)
}

// MemSize returns the memory size of the segment.
func (s *cSegmentImpl) MemSize() int64 {
	cMemSize := C.GetMemoryUsageInBytes(s.ptr)
	return int64(cMemSize)
}

// GrowingFieldLogicalSizes reads a single snapshot for all requested fields.
func GrowingFieldLogicalSizes(segment CSegment, readCollection *CCollection, fields []int64) (payloadBytes, validityBits map[int64]uint64, err error) {
	s, ok := segment.(*cSegmentImpl)
	if !ok || s == nil || len(fields) == 0 {
		return nil, nil, nil
	}
	var collection C.CCollection
	if readCollection != nil {
		collection = readCollection.rawPointer()
	}
	sizes := make([]C.CFieldLogicalSize, len(fields))
	var read C.int64_t
	status := C.GetGrowingFieldLogicalSizes(
		s.ptr, collection, (*C.int64_t)(unsafe.Pointer(&fields[0])), C.int64_t(len(fields)), &sizes[0], &read,
	)
	if err := ConsumeCStatusIntoError(&status); err != nil {
		return nil, nil, err
	}
	payloadBytes = make(map[int64]uint64, int(read))
	for i, size := range sizes[:read] {
		fieldID := fields[i]
		payloadBytes[fieldID] = uint64(size.payload_bytes)
		if size.validity_bits != 0 {
			if validityBits == nil {
				validityBits = make(map[int64]uint64)
			}
			validityBits[fieldID] = uint64(size.validity_bits)
		}
	}
	return payloadBytes, validityBits, nil
}

// HasRawData checks if the segment has raw data.
func (s *cSegmentImpl) HasRawData(fieldID int64) bool {
	ret := C.HasRawData(s.ptr, C.int64_t(fieldID))
	return bool(ret)
}

// HasFieldData checks if the segment has field data.
func (s *cSegmentImpl) HasFieldData(fieldID int64) bool {
	ret := C.HasFieldData(s.ptr, C.int64_t(fieldID))
	return bool(ret)
}

// Search requests a search on the segment.
// If searchReq.FilterOnly() is true, only executes the filter and returns valid_count (Stage 1 of two-stage search).
func (s *cSegmentImpl) Search(ctx context.Context, searchReq *SearchRequest) (*SearchResult, error) {
	defer s.reportUpdateStats(ctx, 0)
	traceCtx := ParseCTraceContext(ctx)
	defer runtime.KeepAlive(traceCtx)
	defer runtime.KeepAlive(searchReq)

	// Use physical time for entity-level TTL (issue #47413)
	physicalTimeUs := int64(searchReq.entityTTLPhysicalTime)
	if physicalTimeUs == 0 {
		physicalTimeMs, _ := tsoutil.ParseHybridTs(searchReq.mvccTimestamp)
		physicalTimeUs = physicalTimeMs * 1000
	}

	future := cgo.Async(ctx,
		func() cgo.CFuturePtr {
			return (cgo.CFuturePtr)(C.AsyncSearch(
				traceCtx.ctx,
				s.ptr,
				searchReq.plan.cSearchPlan,
				searchReq.cPlaceholderGroup,
				C.uint64_t(searchReq.mvccTimestamp),
				C.int32_t(searchReq.consistencyLevel),
				C.uint64_t(searchReq.collectionTTL),
				C.uint64_t(physicalTimeUs),
				C.bool(searchReq.filterOnly),
				C.bool(searchReq.enableExprCache),
			))
		},
		cgo.WithName("search"),
	)
	defer future.Release()

	result, err := future.BlockAndLeakyGet()
	if err != nil {
		return nil, err
	}
	return &SearchResult{cSearchResult: (C.CSearchResult)(result)}, nil
}

// Retrieve retrieves entities from the segment.
func (s *cSegmentImpl) Retrieve(ctx context.Context, plan *RetrievePlan) (*RetrieveResult, error) {
	defer s.reportUpdateStats(ctx, 0)
	traceCtx := ParseCTraceContext(ctx)
	defer runtime.KeepAlive(traceCtx)
	defer runtime.KeepAlive(plan)

	// Use physical time for entity-level TTL (issue #47413)
	physicalTimeUs := int64(plan.entityTTLPhysicalTime)
	if physicalTimeUs == 0 {
		physicalTimeMs, _ := tsoutil.ParseHybridTs(plan.Timestamp)
		physicalTimeUs = physicalTimeMs * 1000
	}

	future := cgo.Async(
		ctx,
		func() cgo.CFuturePtr {
			return (cgo.CFuturePtr)(C.AsyncRetrieve(
				traceCtx.ctx,
				s.ptr,
				plan.cRetrievePlan,
				C.uint64_t(plan.Timestamp),
				C.int64_t(plan.maxLimitSize),
				C.bool(plan.ignoreNonPk),
				C.int32_t(plan.consistencyLevel),
				C.uint64_t(plan.collectionTTL),
				C.uint64_t(physicalTimeUs),
			))
		},
		cgo.WithName("retrieve"),
	)
	defer future.Release()
	result, err := future.BlockAndLeakyGet()
	if err != nil {
		return nil, err
	}
	return &RetrieveResult{cRetrieveResult: (*C.CRetrieveResult)(result)}, nil
}

// RetrieveByOffsets retrieves entities from the segment by offsets.
func (s *cSegmentImpl) RetrieveByOffsets(ctx context.Context, plan *RetrievePlanWithOffsets) (*RetrieveResult, error) {
	defer s.reportUpdateStats(ctx, 0)
	if len(plan.Offsets) == 0 {
		return nil, merr.WrapErrParameterInvalid("segment offsets", "empty offsets")
	}

	traceCtx := ParseCTraceContext(ctx)
	defer runtime.KeepAlive(traceCtx)
	defer runtime.KeepAlive(plan)
	defer runtime.KeepAlive(plan.Offsets)

	future := cgo.Async(
		ctx,
		func() cgo.CFuturePtr {
			return (cgo.CFuturePtr)(C.AsyncRetrieveByOffsets(
				traceCtx.ctx,
				s.ptr,
				plan.cRetrievePlan,
				(*C.int64_t)(unsafe.Pointer(&plan.Offsets[0])),
				C.int64_t(len(plan.Offsets)),
				C.uint64_t(plan.Timestamp),
			))
		},
		cgo.WithName("retrieve-by-offsets"),
	)
	defer future.Release()
	result, err := future.BlockAndLeakyGet()
	if err != nil {
		return nil, err
	}
	return &RetrieveResult{cRetrieveResult: (*C.CRetrieveResult)(result)}, nil
}

// Insert inserts entities into the segment.
func (s *cSegmentImpl) Insert(ctx context.Context, request *InsertRequest) (*InsertResult, error) {
	offset, err := s.preInsert(len(request.RowIDs))
	if err != nil {
		return nil, err
	}

	insertRecordBlob, err := proto.Marshal(request.Record)
	if err != nil {
		return nil, merr.Wrap(err, "failed to marshal insert record")
	}

	numOfRow := len(request.RowIDs)
	cOffset := C.int64_t(offset)
	cNumOfRows := C.int64_t(numOfRow)
	cEntityIDsPtr := (*C.int64_t)(&(request.RowIDs)[0])
	cTimestampsPtr := (*C.uint64_t)(&(request.Timestamps)[0])

	status := C.Insert(s.ptr,
		cOffset,
		cNumOfRows,
		cEntityIDsPtr,
		cTimestampsPtr,
		(*C.uint8_t)(unsafe.Pointer(&insertRecordBlob[0])),
		(C.uint64_t)(len(insertRecordBlob)),
	)
	return &InsertResult{InsertedRows: int64(numOfRow)}, ConsumeCStatusIntoError(&status)
}

func (s *cSegmentImpl) preInsert(numOfRecords int) (int64, error) {
	var offset int64
	cOffset := (*C.int64_t)(&offset)
	status := C.PreInsert(s.ptr, C.int64_t(int64(numOfRecords)), cOffset)
	if err := ConsumeCStatusIntoError(&status); err != nil {
		return 0, err
	}
	return offset, nil
}

// Delete deletes entities from the segment.
func (s *cSegmentImpl) Delete(ctx context.Context, request *DeleteRequest) (*DeleteResult, error) {
	cSize := C.int64_t(request.PrimaryKeys.Len())
	cTimestampsPtr := (*C.uint64_t)(&(request.Timestamps)[0])

	ids, err := storage.ParsePrimaryKeysBatch2IDs(request.PrimaryKeys)
	if err != nil {
		return nil, err
	}

	dataBlob, err := proto.Marshal(ids)
	if err != nil {
		return nil, merr.Wrap(err, "failed to marshal ids")
	}
	status := C.Delete(s.ptr,
		cSize,
		(*C.uint8_t)(unsafe.Pointer(&dataBlob[0])),
		(C.uint64_t)(len(dataBlob)),
		cTimestampsPtr,
	)
	return &DeleteResult{}, ConsumeCStatusIntoError(&status)
}

// LoadFieldData loads field data into the segment.
func (s *cSegmentImpl) LoadFieldData(ctx context.Context, request *LoadFieldDataRequest) (*LoadFieldDataResult, error) {
	creq, err := request.getCLoadFieldDataRequest()
	if err != nil {
		return nil, err
	}
	defer creq.Release()

	status := C.LoadFieldData(s.ptr, creq.cLoadFieldDataInfo)
	if err := ConsumeCStatusIntoError(&status); err != nil {
		return nil, merr.Wrap(err, "failed to load field data")
	}
	return &LoadFieldDataResult{}, nil
}

func (s *cSegmentImpl) Load(ctx context.Context) error {
	traceCtx := ParseCTraceContext(ctx)
	defer runtime.KeepAlive(traceCtx)

	future := cgo.Async(ctx,
		func() cgo.CFuturePtr {
			return (cgo.CFuturePtr)(C.AsyncSegmentLoad(
				traceCtx.ctx,
				s.ptr,
			))
		},
		cgo.WithName("segment-load"),
	)
	defer future.Release()
	_, err := future.BlockAndLeakyGet()
	return err
}

func (s *cSegmentImpl) Reopen(ctx context.Context, req *ReopenRequest) error {
	if req == nil {
		return merr.WrapErrParameterInvalidMsg("reopen request is nil")
	}
	if req.LoadInfo == nil {
		return merr.WrapErrParameterInvalidMsg("reopen load info is nil")
	}
	if req.Schema == nil && req.Collection == nil {
		return merr.WrapErrServiceInternalMsg("reopen schema owner is nil")
	}

	traceCtx := ParseCTraceContext(ctx)
	defer runtime.KeepAlive(traceCtx)
	defer runtime.KeepAlive(req)

	schema := req.Schema
	if req.Collection != nil {
		schema = req.Collection.Schema()
	}
	manifest := packed.LoadManifestFromContext(ctx, req.LoadInfo.GetManifestPath())
	segLoadInfo, err := convertToSegcoreSegmentLoadInfo(req.LoadInfo, schema, manifest, packed.ManifestReadReopen)
	if err != nil {
		return merr.Wrap(err, "failed to convert reopen load info")
	}
	segLoadInfo.FieldHints = req.FieldHints
	loadInfoBlob, err := proto.Marshal(segLoadInfo)
	if err != nil {
		return err
	}
	if len(loadInfoBlob) == 0 {
		return merr.WrapErrServiceInternalMsg("reopen load info blob is empty")
	}

	var loadFields *C.int64_t
	if len(req.LoadFields) != 0 {
		loadFields = (*C.int64_t)(unsafe.Pointer(&req.LoadFields[0]))
	}
	var future cgo.Future
	if req.Collection != nil {
		future = cgo.Async(ctx, func() cgo.CFuturePtr {
			return (cgo.CFuturePtr)(C.AsyncReopenSealedSegmentWithManifest(
				traceCtx.ctx, s.ptr, req.Collection.rawPointer(),
				(*C.uint8_t)(unsafe.Pointer(&loadInfoBlob[0])), C.int64_t(len(loadInfoBlob)),
				loadFields, C.int64_t(len(req.LoadFields)), manifest.Native(),
			))
		}, cgo.WithName("segment-reopen"))
	} else {
		schemaBlob, marshalErr := schemautil.MarshalCollectionSchemaForNative(req.Schema)
		if marshalErr != nil {
			return marshalErr
		}
		if len(schemaBlob) == 0 {
			return merr.WrapErrServiceInternalMsg("reopen schema blob is empty")
		}
		defer runtime.KeepAlive(schemaBlob)
		future = cgo.Async(ctx, func() cgo.CFuturePtr {
			return (cgo.CFuturePtr)(C.AsyncReopenSegment(
				traceCtx.ctx, s.ptr,
				(*C.uint8_t)(unsafe.Pointer(&loadInfoBlob[0])), C.int64_t(len(loadInfoBlob)),
				unsafe.Pointer(&schemaBlob[0]), C.int64_t(len(schemaBlob)), C.uint64_t(req.SchemaVersion),
			))
		}, cgo.WithName("segment-reopen"))
	}
	defer future.Release()
	_, err = future.BlockAndLeakyGet()
	return err
}

func (s *cSegmentImpl) ApplyUpdates(ctx context.Context, timestamp uint64, update *messagespb.UpdateMessageBody) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	assignments := update.GetAssignments()
	if len(assignments) == 0 {
		return merr.WrapErrDataIntegrityMsg("update body has no assignments")
	}
	// C reads nested Go buffers synchronously. Pin their backing arrays for the
	// whole call, including while constructing the array of CProto descriptors.
	var pinned runtime.Pinner
	defer pinned.Unpin()
	marshal := func(msg proto.Message) (C.CProto, error) {
		data, err := proto.Marshal(msg)
		if err != nil {
			return C.CProto{}, merr.Wrap(err, "marshal segment update")
		}
		if len(data) == 0 {
			return C.CProto{}, merr.WrapErrDataIntegrityMsg("empty segment update protobuf")
		}
		pinned.Pin(&data[0])
		return C.CProto{proto_blob: unsafe.Pointer(&data[0]), proto_size: C.int64_t(len(data))}, nil
	}
	ids, err := marshal(update.GetPrimaryKeys())
	if err != nil {
		return err
	}
	fields := make([]C.int64_t, len(assignments))
	literals := make([]C.CProto, len(assignments))
	for i, a := range assignments {
		fields[i] = C.int64_t(a.GetFieldId())
		literals[i], err = marshal(a.GetLiteral())
		if err != nil {
			return err
		}
	}
	s.applyMu.Lock()
	defer s.applyMu.Unlock()
	if s.ptr == nil {
		return merr.WrapErrSegmentNotLoaded(s.id)
	}
	guard := NewCancellationGuard(ctx)
	defer guard.Close()
	status := C.ApplySegmentUpdates(s.ptr, C.uint64_t(timestamp), ids, &fields[0], &literals[0], C.int64_t(len(fields)), C.CLoadCancellationSource(guard.Source()))
	if err := ConsumeCStatusIntoError(&status); err != nil {
		return err
	}
	s.reportUpdateStats(ctx, timestamp)
	return nil
}

func (s *cSegmentImpl) reportUpdateStats(ctx context.Context, applied uint64) {
	if !mlog.LevelEnabled(mlog.DebugLevel) {
		return
	}
	now := time.Now().Unix()
	next := s.nextUpdateReport.Load()
	if now < next || !s.nextUpdateReport.CompareAndSwap(next, now+60) {
		return
	}
	var stats C.CUpdateStoreStats
	status := C.GetUpdateStoreStats(s.ptr, &stats)
	if err := ConsumeCStatusIntoError(&status); err != nil {
		mlog.Warn(ctx, "read segment update statistics", mlog.FieldSegmentID(s.id), mlog.Err(err))
		return
	}
	if stats.fields == 0 {
		return
	}
	mlog.Debug(ctx, "segment update store statistics", mlog.FieldSegmentID(s.id), mlog.Uint64("sampledApplyTimeTick", applied),
		mlog.Uint64("updatedFields", uint64(stats.fields)), mlog.Uint64("versions", uint64(stats.versions)), mlog.Uint64("distinctFieldOffsets", uint64(stats.distinct_field_offsets)), mlog.Uint64("entryAndMembershipBytes", uint64(stats.entry_and_membership_bytes)), mlog.Uint64("reverseScans", uint64(stats.reverse_scans)), mlog.Uint64("reverseSelected", uint64(stats.reverse_selected)), mlog.Uint64("overlayBatches", uint64(stats.overlay_batches)), mlog.Uint64("dictionaryProbes", uint64(stats.dictionary_probes)))
}

// GCUpdates completes synchronously once it enters native code.
func (s *cSegmentImpl) GCUpdates(ctx context.Context, safeTS uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.gcMu.Lock()
	defer s.gcMu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.ptr == nil {
		return merr.WrapErrSegmentNotLoaded(s.id)
	}
	status := C.GCUpdates(s.ptr, C.uint64_t(safeTS))
	return ConsumeCStatusIntoError(&status)
}

// Release releases the segment.
func (s *cSegmentImpl) Release() {
	s.applyMu.Lock()
	defer s.applyMu.Unlock()
	s.gcMu.Lock()
	defer s.gcMu.Unlock()
	if s.ptr != nil {
		C.DeleteSegment(s.ptr)
		s.ptr = nil
	}
}

// SetCommitTimestamp sets the commit timestamp for the segment.
// Import segments use this to ensure rows with old historical timestamps are
// not visible to queries dispatched before T_commit.
func (s *cSegmentImpl) SetCommitTimestamp(ts uint64) error {
	status := C.SegmentSetCommitTimestamp(s.ptr, C.uint64_t(ts))
	return ConsumeCStatusIntoError(&status)
}

// ConvertToSegcoreSegmentLoadInfo converts querypb.SegmentLoadInfo to segcorepb.SegmentLoadInfo.
// This function is needed because segcorepb.SegmentLoadInfo is a simplified version that doesn't
// depend on data_coord.proto and excludes fields like start_position, delta_position, and level.
func ConvertToSegcoreSegmentLoadInfo(src *querypb.SegmentLoadInfo) (*segcorepb.SegmentLoadInfo, error) {
	return convertToSegcoreSegmentLoadInfo(src, nil, nil, packed.ManifestReadOther)
}

func convertToSegcoreSegmentLoadInfo(src *querypb.SegmentLoadInfo, schema *schemapb.CollectionSchema, manifest *packed.LoadManifest, origin packed.ManifestReadOrigin) (*segcorepb.SegmentLoadInfo, error) {
	if src == nil {
		return nil, nil
	}

	// Resolve text/json stats with basePaths.
	// V2: stats come from src proto fields, basePaths computed from metadata + rootPath.
	// V3: stats resolved from manifest (src proto fields are empty), basePaths from manifest paths.
	textStats, jsonStats, textBasePaths, jsonBasePaths, err := resolveStatsWithBasePaths(src, manifest, origin)
	if err != nil {
		return nil, err
	}

	return &segcorepb.SegmentLoadInfo{
		SegmentID:            src.GetSegmentID(),
		PartitionID:          src.GetPartitionID(),
		CollectionID:         src.GetCollectionID(),
		DbID:                 src.GetDbID(),
		FlushTime:            src.GetFlushTime(),
		BinlogPaths:          convertFieldBinlogs(src.GetBinlogPaths()),
		NumOfRows:            src.GetNumOfRows(),
		Statslogs:            convertFieldBinlogs(src.GetStatslogs()),
		Deltalogs:            convertFieldBinlogs(src.GetDeltalogs()),
		CompactionFrom:       src.GetCompactionFrom(),
		IndexInfos:           convertFieldIndexInfos(src.GetIndexInfos()),
		SegmentSize:          src.GetSegmentSize(),
		InsertChannel:        src.GetInsertChannel(),
		ReadableVersion:      src.GetReadableVersion(),
		StorageVersion:       src.GetStorageVersion(),
		IsSorted:             src.GetIsSorted(),
		TextStatsLogs:        convertTextIndexStats(textStats, textBasePaths),
		Bm25Logs:             convertFieldBinlogs(src.GetBm25Logs()),
		JsonKeyStatsLogs:     convertJSONKeyStats(jsonStats, jsonBasePaths),
		Priority:             src.GetPriority(),
		ManifestPath:         src.GetManifestPath(),
		UseTakeForOutput:     src.GetUseTakeForOutput(),
		EstimatedBytesPerRow: loadresource.EstimateBytesPerRow(schema, src),
		CommitTimestamp:      src.GetCommitTimestamp(),
	}, nil
}

// resolveStatsWithBasePaths resolves text/json stats and computes basePaths.
// V2: stats from src proto fields, basePaths computed from rootPath + metadata.
// V3: stats resolved from manifest via StatsResolver, basePaths extracted from manifest paths.
// A V3 manifest error does not fall back to V2 path construction because the
// legacy prefixes are incompatible with manifest-backed stat files.
func resolveStatsWithBasePaths(src *querypb.SegmentLoadInfo, manifest *packed.LoadManifest, origin packed.ManifestReadOrigin) (
	map[int64]*datapb.TextIndexStats,
	map[int64]*datapb.JsonKeyStats,
	map[int64]string, // textBasePaths
	map[int64]string, // jsonBasePaths
	error,
) {
	textStats := src.GetTextStatsLogs()
	jsonStats := src.GetJsonKeyStatsLogs()

	// For V3 (manifest-based): resolve stats from manifest if proto fields are empty.
	if src.GetStorageVersion() == storage.StorageV3 {
		result := packed.NewStatsResolverFromLoadInfo(src).
			WithManifest(manifest).
			WithManifestReadOrigin(origin).TextAndJSONIndexStatsWithBasePaths()
		if result.Err() != nil {
			mlog.Warn(context.TODO(), "failed to resolve stats from manifest for segcore load info",
				mlog.Int64("segmentID", src.GetSegmentID()),
				mlog.String("manifestPath", src.GetManifestPath()),
				mlog.Err(result.Err()))
			return nil, nil, nil, nil, merr.Wrap(result.Err(), "failed to resolve V3 stats from manifest")
		} else {
			return result.TextIndexStats, result.JSONKeyStats, result.TextBasePaths, result.JSONBasePaths, nil
		}
	}

	// Legacy non-manifest stats use the primary storage root: an absolute
	// localStorage.path for local storage, minio.rootPath for object storage.
	rootPath := binlog.GetRootPath()

	textBasePaths := make(map[int64]string, len(textStats))
	for fieldID, stats := range textStats {
		textBasePaths[fieldID] = metautil.BuildTextIndexPrefix(rootPath,
			stats.GetBuildID(), stats.GetVersion(),
			src.GetCollectionID(), src.GetPartitionID(), src.GetSegmentID(), fieldID)
	}

	jsonBasePaths := make(map[int64]string, len(jsonStats))
	for fieldID, stats := range jsonStats {
		jsonBasePaths[fieldID] = metautil.BuildJSONKeyStatsPrefix(rootPath, stats.GetJsonKeyStatsDataFormat(),
			stats.GetBuildID(), stats.GetVersion(),
			src.GetCollectionID(), src.GetPartitionID(), src.GetSegmentID(), fieldID)
	}

	return textStats, jsonStats, textBasePaths, jsonBasePaths, nil
}

// Keep manifest statistics separate from the file descriptors used by LoadDiff.
func setEstimateColumnGroups(dst *segcorepb.SegmentLoadInfo, schema *schemapb.CollectionSchema, info *querypb.SegmentLoadInfo) {
	if len(info.GetBinlogPaths()) != 0 || info.GetStats().GetLoadResource() == nil {
		return
	}
	groups := loadresource.ResolveSegmentEstimateFields(schema, info)
	dst.EstimateColumnGroups = convertFieldBinlogs(groups)
}

// convertFieldBinlogs converts datapb.FieldBinlog to segcorepb.FieldBinlog.
func convertFieldBinlogs(src []*datapb.FieldBinlog) []*segcorepb.FieldBinlog {
	if src == nil {
		return nil
	}

	result := make([]*segcorepb.FieldBinlog, 0, len(src))
	for _, fb := range src {
		if fb == nil {
			continue
		}

		result = append(result, &segcorepb.FieldBinlog{
			FieldID:     fb.GetFieldID(),
			Binlogs:     convertBinlogs(fb.GetBinlogs()),
			ChildFields: fb.GetChildFields(),
		})
	}
	return result
}

// convertBinlogs converts datapb.Binlog to segcorepb.Binlog.
func convertBinlogs(src []*datapb.Binlog) []*segcorepb.Binlog {
	if src == nil {
		return nil
	}

	result := make([]*segcorepb.Binlog, 0, len(src))
	for _, b := range src {
		if b == nil {
			continue
		}

		result = append(result, &segcorepb.Binlog{
			EntriesNum:    b.GetEntriesNum(),
			TimestampFrom: b.GetTimestampFrom(),
			TimestampTo:   b.GetTimestampTo(),
			LogPath:       b.GetLogPath(),
			LogSize:       b.GetLogSize(),
			LogID:         b.GetLogID(),
			MemorySize:    b.GetMemorySize(),
		})
	}
	return result
}

// convertFieldIndexInfos converts querypb.FieldIndexInfo to segcorepb.FieldIndexInfo.
func convertFieldIndexInfos(src []*querypb.FieldIndexInfo) []*segcorepb.FieldIndexInfo {
	if src == nil {
		return nil
	}

	result := make([]*segcorepb.FieldIndexInfo, 0, len(src))
	for _, fii := range src {
		if fii == nil {
			continue
		}

		result = append(result, &segcorepb.FieldIndexInfo{
			FieldID:                   fii.GetFieldID(),
			EnableIndex:               fii.GetEnableIndex(),
			IndexName:                 fii.GetIndexName(),
			IndexID:                   fii.GetIndexID(),
			BuildID:                   fii.GetBuildID(),
			IndexParams:               fii.GetIndexParams(),
			IndexFilePaths:            fii.GetIndexFilePaths(),
			IndexSize:                 fii.GetIndexSize(),
			IndexVersion:              fii.GetIndexVersion(),
			NumRows:                   fii.GetNumRows(),
			CurrentIndexVersion:       fii.GetCurrentIndexVersion(),
			CurrentScalarIndexVersion: fii.GetCurrentScalarIndexVersion(),
			IndexStorePathVersion:     fii.GetIndexStorePathVersion(),
			EncryptionState:           fii.GetEncryptionState(),
		})
	}
	return result
}

// convertTextIndexStats converts datapb.TextIndexStats to segcorepb.TextIndexStats.
func convertTextIndexStats(src map[int64]*datapb.TextIndexStats, basePaths map[int64]string) map[int64]*segcorepb.TextIndexStats {
	if src == nil {
		return nil
	}

	result := make(map[int64]*segcorepb.TextIndexStats, len(src))
	for k, v := range src {
		if v == nil {
			continue
		}

		files := v.GetFiles()
		basePath := basePaths[k]
		// V2 legacy segments may carry full paths in Files (reconstructed by
		// metautil.BuildTextLogPaths on etcd load). The C++ loader expects
		// relative filenames and prepends BasePath itself, so strip any
		// basePath prefix here to honor the contract.
		if basePath != "" {
			prefix := basePath + "/"
			stripped := make([]string, len(files))
			for i, f := range files {
				stripped[i] = strings.TrimPrefix(f, prefix)
			}
			files = stripped
		}
		if mlog.LevelEnabled(mlog.DebugLevel) {
			mlog.Debug(context.TODO(), "convertTextIndexStats",
				mlog.Int64("fieldID", v.GetFieldID()),
				mlog.Int64("buildID", v.GetBuildID()),
				mlog.Int64("version", v.GetVersion()),
				mlog.String("basePath", basePath),
				mlog.Int("fileCount", len(files)),
				mlog.Strings("files", files),
			)
		}

		result[k] = &segcorepb.TextIndexStats{
			FieldID:                   v.GetFieldID(),
			Version:                   v.GetVersion(),
			Files:                     files,
			LogSize:                   v.GetLogSize(),
			MemorySize:                v.GetMemorySize(),
			BuildID:                   v.GetBuildID(),
			CurrentScalarIndexVersion: v.GetCurrentScalarIndexVersion(),
			BasePath:                  basePath,
		}
	}
	return result
}

// convertJSONKeyStats converts datapb.JsonKeyStats to segcorepb.JsonKeyStats.
func convertJSONKeyStats(src map[int64]*datapb.JsonKeyStats, basePaths map[int64]string) map[int64]*segcorepb.JsonKeyStats {
	if src == nil {
		return nil
	}

	result := make(map[int64]*segcorepb.JsonKeyStats, len(src))
	for k, v := range src {
		if v == nil {
			continue
		}

		files := v.GetFiles()
		basePath := basePaths[k]
		// V2 legacy segments may carry full paths in Files; strip basePath
		// prefix so the C++ loader (which prepends BasePath) sees relative
		// filenames. See convertTextIndexStats for details.
		if basePath != "" {
			prefix := basePath + "/"
			stripped := make([]string, len(files))
			for i, f := range files {
				stripped[i] = strings.TrimPrefix(f, prefix)
			}
			files = stripped
		}
		mlog.Info(context.TODO(), "convertJSONKeyStats",
			mlog.Int64("fieldID", v.GetFieldID()),
			mlog.Int64("buildID", v.GetBuildID()),
			mlog.Int64("version", v.GetVersion()),
			mlog.String("basePath", basePath),
			mlog.Int("fileCount", len(files)),
			mlog.Strings("files", files),
		)

		result[k] = &segcorepb.JsonKeyStats{
			FieldID:                v.GetFieldID(),
			Version:                v.GetVersion(),
			Files:                  files,
			LogSize:                v.GetLogSize(),
			MemorySize:             v.GetMemorySize(),
			BuildID:                v.GetBuildID(),
			JsonKeyStatsDataFormat: v.GetJsonKeyStatsDataFormat(),
			BasePath:               basePath,
		}
	}
	return result
}

// AdoptSealedReadState moves the base's resource references to a live read scope.
// The caller verifies that read shares this base's row domain and delete record.
func AdoptSealedReadState(base, read CSegment) error {
	status := C.AdoptSealedSegmentReadState(C.CSegmentInterface(base.RawPointer()), C.CSegmentInterface(read.RawPointer()))
	return ConsumeCStatusIntoError(&status)
}

var (
	segmentConvert   = stage.New("queryNode", "segment_create", "convert_load_info")
	segmentMarshal   = stage.New("queryNode", "segment_create", "marshal")
	segmentCgoCreate = stage.New("queryNode", "segment_create", "cgo_create")
	segmentCommit    = stage.New("queryNode", "segment_create", "commit_timestamp")
)

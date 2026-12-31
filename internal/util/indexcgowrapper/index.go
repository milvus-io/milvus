package indexcgowrapper

/*
#cgo pkg-config: milvus_core

#include <stdlib.h>
#include "indexbuilder/index_c.h"
#include "common/type_c.h"
#include "common/arrow_c_data_c.h"

static inline void releaseTextIndexStream(struct ArrowArrayStream* stream) {
    if (stream->release != NULL) {
        stream->release(stream);
    }
}
*/
import "C"

import (
	"context"
	"runtime"
	"sync"
	"unsafe"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/cdata"

	_ "github.com/milvus-io/milvus/internal/util/cgo"
	"github.com/milvus-io/milvus/internal/util/schemautil"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/cgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type CodecIndex interface {
	Delete() error
	UpLoad() (*cgopb.IndexStats, error)
}

// PreparedIndex retains the input loaded by LoadData until Build consumes it.
// Delete also releases input when a task is canceled before building.
type PreparedIndex interface {
	CodecIndex
	LoadData(ctx context.Context) error
	TryReserveBuild() (bool, error)
	Build(ctx context.Context) error
}

var (
	_ CodecIndex    = (*CgoIndex)(nil)
	_ PreparedIndex = (*CgoIndex)(nil)
)

type cgoIndexState struct {
	mu        sync.Mutex
	cond      *sync.Cond
	indexPtr  C.CIndex
	inFlight  int
	closing   bool
	deleting  bool
	closed    bool
	deleteErr error
}

// Keep synchronization state in a separate heap allocation with no back-pointer
// to CgoIndex so sync.NewCond(&state.mu) does not form a cycle on an object
// carrying runtime.SetFinalizer.
type CgoIndex struct {
	state *cgoIndexState
}

func CreateIndex(ctx context.Context, info *indexcgopb.BuildIndexInfo) (CodecIndex, error) {
	return buildIndex(ctx, info, nil)
}

// CreateTextIndexFromArrow takes ownership of reader until loading completes.
func CreateTextIndexFromArrow(ctx context.Context, info *indexcgopb.BuildIndexInfo, reader array.RecordReader) (CodecIndex, error) {
	return buildIndex(ctx, info, reader)
}

// The source only changes the load step. Prepared input and published artifacts
// have the same owner whether the source was a storage reader or a sorted column.
func buildIndex(ctx context.Context, info *indexcgopb.BuildIndexInfo, reader array.RecordReader) (CodecIndex, error) {
	index, err := newIndexBuilder(ctx, info)
	if err != nil {
		if reader != nil {
			reader.Release()
		}
		return nil, err
	}
	if reader != nil {
		err = index.loadTextData(ctx, reader)
		reader.Release()
	} else {
		err = index.LoadData(ctx)
	}
	if err == nil {
		err = ctx.Err()
	}
	if err == nil {
		var admitted bool
		admitted, err = index.TryReserveBuild()
		if err == nil && !admitted {
			err = merr.WrapErrServiceInternalMsg("index build admission denied")
		}
	}
	if err == nil {
		err = index.Build(ctx)
	}
	if err != nil {
		_ = index.Delete()
		return nil, err
	}
	return index, nil
}

type textIndexReader struct {
	array.RecordReader
	ctx     context.Context
	err     error
	buffers runtime.Pinner
}

func (r *textIndexReader) Next() bool {
	if err := r.ctx.Err(); err != nil {
		r.err = err
		return false
	}
	if !r.RecordReader.Next() {
		r.err = r.RecordReader.Err()
		return false
	}
	// Arrow retains the array, but the C stream also needs stable pointers
	// to its validity bitmap, offsets and values after get_next returns.
	for _, buf := range r.Record().Column(0).Data().Buffers() {
		if buf != nil && buf.Len() > 0 {
			r.buffers.Pin(&buf.Bytes()[0])
		}
	}
	return true
}

// Arrow treats a false Next with a nil Err as a complete stream.
func (r *textIndexReader) Err() error {
	return r.err
}

func (index *CgoIndex) loadTextData(ctx context.Context, reader array.RecordReader) error {
	if schema := reader.Schema(); schema == nil || schema.NumFields() != 1 || schema.Field(0).Type.ID() != arrow.STRING {
		return merr.WrapErrDataIntegrityMsg("sorted text index input requires one string column")
	}
	ptr, err := index.beginOp()
	if err != nil {
		return err
	}
	defer index.endOp()
	source := &textIndexReader{RecordReader: reader, ctx: ctx}
	defer source.buffers.Unpin()
	var stream cdata.CArrowArrayStream
	cdata.ExportRecordReader(source, &stream)
	input := (*C.struct_ArrowArrayStream)(unsafe.Pointer(&stream))
	// ImportRecordBatchReader moves the stream on success.
	defer C.releaseTextIndexStream(input)
	status := C.LoadTextIndexData(ptr, input)
	// Preserve the Go error that stopped the stream. A later cancellation
	// must not mask a native failure such as a genuine row count mismatch.
	if err := source.Err(); err != nil {
		if status.error_code != 0 {
			C.free(unsafe.Pointer(status.error_msg))
		}
		return err
	}
	return HandleCStatus(&status, "failed to load sorted text index data")
}

func CreateIndexBuilder(ctx context.Context, buildIndexInfo *indexcgopb.BuildIndexInfo) (PreparedIndex, error) {
	index, err := newIndexBuilder(ctx, buildIndexInfo)
	if err != nil {
		return nil, err
	}
	return index, nil
}

func newIndexBuilder(ctx context.Context, buildIndexInfo *indexcgopb.BuildIndexInfo) (*CgoIndex, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	buildIndexInfoBlob, err := schemautil.MarshalBuildIndexInfoForNative(buildIndexInfo)
	if err != nil {
		mlog.Warn(ctx, "marshal buildIndexInfo failed",
			mlog.String("clusterID", buildIndexInfo.GetClusterID()),
			mlog.FieldBuildID(buildIndexInfo.GetBuildID()),
			mlog.Err(err))
		return nil, err
	}
	var indexPtr C.CIndex
	data := (*C.uint8_t)(unsafe.Pointer(unsafe.SliceData(buildIndexInfoBlob)))
	size := C.uint64_t(len(buildIndexInfoBlob))
	status := C.CreateIndexBuilder(&indexPtr, data, size)
	if err := HandleCStatus(&status, "failed to create index"); err != nil {
		return nil, err
	}

	index := newCgoIndex(indexPtr, func() {
		mlog.Error(context.Background(), "there is leakage in index object, please check.")
	})

	return index, nil
}

func newCgoIndex(indexPtr C.CIndex, onLeak func()) *CgoIndex {
	state := &cgoIndexState{
		indexPtr: indexPtr,
	}
	state.cond = sync.NewCond(&state.mu)

	index := &CgoIndex{
		state: state,
	}
	runtime.SetFinalizer(index, func(idx *CgoIndex) {
		if idx == nil || idx.state == nil {
			return
		}
		idx.state.mu.Lock()
		closed := idx.state.closed
		idx.state.mu.Unlock()
		if !closed && onLeak != nil {
			onLeak()
		}
	})
	return index
}

func (index *CgoIndex) cancel() {
	s := index.state
	if s == nil {
		return
	}
	s.mu.Lock()
	if s.closed || s.closing || s.deleting || s.indexPtr == nil {
		s.mu.Unlock()
		return
	}
	ptr := s.indexPtr
	s.inFlight++
	s.mu.Unlock()

	defer index.endOp()
	status := C.CancelIndexBuild(ptr)
	_ = HandleCStatus(&status, "failed to cancel index build")
}

func (index *CgoIndex) beginOp() (C.CIndex, error) {
	s := index.state
	if s == nil {
		return nil, merr.WrapErrServiceInternalMsg("index builder is closed")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.closing || s.deleting || s.indexPtr == nil {
		return nil, merr.WrapErrServiceInternalMsg("index builder is closed")
	}
	s.inFlight++
	return s.indexPtr, nil
}

func (index *CgoIndex) endOp() {
	s := index.state
	if s == nil {
		return
	}
	s.mu.Lock()
	s.inFlight--
	if s.inFlight == 0 {
		s.cond.Broadcast()
	}
	s.mu.Unlock()
}

func (index *CgoIndex) LoadData(ctx context.Context) error {
	ptr, err := index.beginOp()
	if err != nil {
		return err
	}
	defer index.endOp()
	if ctx != nil {
		stop := context.AfterFunc(ctx, index.cancel)
		defer stop()
	}
	status := C.LoadIndexData(ptr)
	return HandleCStatus(&status, "failed to load index data")
}

func (index *CgoIndex) TryReserveBuild() (bool, error) {
	ptr, err := index.beginOp()
	if err != nil {
		return false, err
	}
	defer index.endOp()
	var admitted C.bool
	status := C.TryReserveIndexBuild(ptr, &admitted)
	return bool(admitted), HandleCStatus(&status, "failed to reserve index build")
}

func (index *CgoIndex) Build(ctx context.Context) error {
	ptr, err := index.beginOp()
	if err != nil {
		return err
	}
	defer index.endOp()
	if ctx != nil {
		stop := context.AfterFunc(ctx, index.cancel)
		defer stop()
	}
	status := C.BuildIndex(ptr)
	return HandleCStatus(&status, "failed to build index")
}

type JSONKeyStatsResult struct {
	// MemSize is the actual memory size when loaded
	MemSize int64
	// Files maps file name to file size on disk
	Files map[string]int64
}

func CreateJSONKeyStats(ctx context.Context, buildIndexInfo *indexcgopb.BuildIndexInfo) (*JSONKeyStatsResult, error) {
	buildIndexInfoBlob, err := schemautil.MarshalBuildIndexInfoForNative(buildIndexInfo)
	if err != nil {
		mlog.Warn(ctx, "marshal buildIndexInfo failed",
			mlog.String("clusterID", buildIndexInfo.GetClusterID()),
			mlog.FieldBuildID(buildIndexInfo.GetBuildID()),
			mlog.Err(err))
		return nil, err
	}
	result := C.CreateProtoLayout()
	defer C.ReleaseProtoLayout(result)
	status := C.BuildJsonKeyIndex(result, (*C.uint8_t)(unsafe.Pointer(&buildIndexInfoBlob[0])), (C.uint64_t)(len(buildIndexInfoBlob)))
	if err := HandleCStatus(&status, "failed to build json key index"); err != nil {
		return nil, err
	}

	var indexStats cgopb.IndexStats
	if err := segcore.UnmarshalProtoLayout(result, &indexStats); err != nil {
		return nil, err
	}

	files := make(map[string]int64)
	var logSize int64
	for _, indexInfo := range indexStats.GetSerializedIndexInfos() {
		files[indexInfo.FileName] = indexInfo.FileSize
		logSize += indexInfo.FileSize
	}

	return &JSONKeyStatsResult{
		MemSize: indexStats.GetMemSize(),
		Files:   files,
	}, nil
}

func (index *CgoIndex) Delete() error {
	s := index.state
	if s == nil {
		return nil
	}
	s.mu.Lock()
	if s.closed {
		err := s.deleteErr
		s.mu.Unlock()
		runtime.SetFinalizer(index, nil)
		return err
	}
	needCancel := false
	var cancelPtr C.CIndex
	if !s.closing {
		s.closing = true
		if s.indexPtr != nil && s.inFlight > 0 {
			needCancel = true
			cancelPtr = s.indexPtr
			s.inFlight++
		}
	}
	if needCancel {
		s.mu.Unlock()
		status := C.CancelIndexBuild(cancelPtr)
		_ = HandleCStatus(&status, "failed to cancel index build")
		s.mu.Lock()
		s.inFlight--
		if s.inFlight == 0 {
			s.cond.Broadcast()
		}
	}
	for (s.inFlight > 0 || s.deleting) && !s.closed {
		s.cond.Wait()
	}
	if s.closed {
		err := s.deleteErr
		s.mu.Unlock()
		runtime.SetFinalizer(index, nil)
		return err
	}
	ptr := s.indexPtr
	s.indexPtr = nil
	s.deleting = true
	s.mu.Unlock()

	var err error
	if ptr != nil {
		status := C.DeleteIndex(ptr)
		err = HandleCStatus(&status, "failed to delete index")
	}

	s.mu.Lock()
	s.deleting = false
	s.closed = true
	s.deleteErr = err
	s.cond.Broadcast()
	s.mu.Unlock()

	runtime.SetFinalizer(index, nil)
	return err
}

func (index *CgoIndex) UpLoad() (*cgopb.IndexStats, error) {
	ptr, err := index.beginOp()
	if err != nil {
		return nil, err
	}
	defer index.endOp()
	result := C.CreateProtoLayout()
	defer C.ReleaseProtoLayout(result)
	status := C.SerializeIndexAndUpLoad(ptr, result)
	if err := HandleCStatus(&status, "failed to serialize index and upload index"); err != nil {
		return nil, err
	}

	var indexStats cgopb.IndexStats
	if err := segcore.UnmarshalProtoLayout(result, &indexStats); err != nil {
		return nil, err
	}
	return &indexStats, nil
}

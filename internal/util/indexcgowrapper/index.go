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
	"path/filepath"
	"runtime"
	"sync"
	"unsafe"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/cdata"
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	_ "github.com/milvus-io/milvus/internal/util/cgo"
	"github.com/milvus-io/milvus/internal/util/schemautil"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/cgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type Blob = storage.Blob

type IndexFileInfo struct {
	FileName string
	FileSize int64
}

type CodecIndex interface {
	Build(*Dataset) error
	Serialize() ([]*Blob, error)
	GetIndexFileInfo() ([]*IndexFileInfo, error)
	Load([]*Blob) error
	Delete() error
	CleanLocalData() error
	UpLoad() (*cgopb.IndexStats, error)
}

// PreparedIndex retains downloaded input until build or cancellation.
type PreparedIndex interface {
	CodecIndex
	LoadData(ctx context.Context) error
	TryReserveBuild() (bool, error)
	BuildPrepared(ctx context.Context) error
}

var _ CodecIndex = (*CgoIndex)(nil)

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

var (
	emptyFloatVectorPayload = []float32{0}
	emptyByteVectorPayload  = []byte{0}
	emptyInt8VectorPayload  = []int8{0}
)

// used only in test
// TODO: use proto.Marshal instead of proto.MarshalTextString for better compatibility.
func NewCgoIndex(dtype schemapb.DataType, typeParams, indexParams map[string]string) (CodecIndex, error) {
	protoTypeParams := &indexcgopb.TypeParams{
		Params: make([]*commonpb.KeyValuePair, 0),
	}
	for key, value := range typeParams {
		protoTypeParams.Params = append(protoTypeParams.Params, &commonpb.KeyValuePair{Key: key, Value: value})
	}
	// typeParamsStr := proto.MarshalTextString(protoTypeParams)
	typeParamsStr, _ := prototext.Marshal(protoTypeParams)

	protoIndexParams := &indexcgopb.IndexParams{
		Params: make([]*commonpb.KeyValuePair, 0),
	}
	for key, value := range indexParams {
		protoIndexParams.Params = append(protoIndexParams.Params, &commonpb.KeyValuePair{Key: key, Value: value})
	}
	// indexParamsStr := proto.MarshalTextString(protoIndexParams)
	indexParamsStr, _ := prototext.Marshal(protoIndexParams)

	typeParamsPointer := C.CString(string(typeParamsStr))
	indexParamsPointer := C.CString(string(indexParamsStr))
	defer C.free(unsafe.Pointer(typeParamsPointer))
	defer C.free(unsafe.Pointer(indexParamsPointer))

	var indexPtr C.CIndex
	cintDType := uint32(dtype)
	status := C.CreateIndexForUT(cintDType, typeParamsPointer, indexParamsPointer, &indexPtr)
	if err := HandleCStatus(&status, "failed to create index"); err != nil {
		return nil, err
	}

	index := newCgoIndex(indexPtr, func() {
		mlog.Error(context.Background(), "there is leakage in index object, please check.")
	})

	return index, nil
}

func CreateIndex(ctx context.Context, buildIndexInfo *indexcgopb.BuildIndexInfo) (CodecIndex, error) {
	index, err := createIndex(ctx, buildIndexInfo, true)
	if err != nil {
		return nil, err
	}
	return index, nil
}

// CreateTextIndexFromArrow takes ownership of reader until the synchronous build completes.
func CreateTextIndexFromArrow(ctx context.Context, info *indexcgopb.BuildIndexInfo, reader array.RecordReader) (CodecIndex, error) {
	index, err := createIndex(ctx, info, false)
	if err != nil {
		reader.Release()
		return nil, err
	}
	err = index.buildTextFromArrow(ctx, reader)
	reader.Release()
	if err == nil {
		err = ctx.Err()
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

func (index *CgoIndex) buildTextFromArrow(ctx context.Context, reader array.RecordReader) error {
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
	status := C.BuildTextIndexFromArrow(ptr, input)
	// Preserve the Go error that stopped the stream. A later cancellation
	// must not mask a native failure such as a genuine row count mismatch.
	if err := source.Err(); err != nil {
		if status.error_code != 0 {
			C.free(unsafe.Pointer(status.error_msg))
		}
		return err
	}
	return HandleCStatus(&status, "failed to build sorted text index")
}

func CreateIndexBuilder(ctx context.Context, buildIndexInfo *indexcgopb.BuildIndexInfo) (PreparedIndex, error) {
	index, err := createIndex(ctx, buildIndexInfo, false)
	if err != nil {
		return nil, err
	}
	return index, nil
}

func createIndex(ctx context.Context, buildIndexInfo *indexcgopb.BuildIndexInfo, build bool) (*CgoIndex, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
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

	if build {
		if err := index.LoadData(ctx); err != nil {
			_ = index.Delete()
			return nil, err
		}
		admitted, err := index.TryReserveBuild()
		if err == nil && !admitted {
			err = merr.WrapErrServiceInternalMsg("index build admission denied")
		}
		if err != nil {
			_ = index.Delete()
			return nil, err
		}
		if err := index.BuildPrepared(ctx); err != nil {
			_ = index.Delete()
			return nil, err
		}
	}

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

func (index *CgoIndex) BuildPrepared(ctx context.Context) error {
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
	buildIndexInfoBlob, err := proto.Marshal(buildIndexInfo)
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

// TODO: this seems to be used only for test. We should mark the method
// name with ForTest, or maybe move to test file.
func (index *CgoIndex) Build(dataset *Dataset) error {
	ptr, err := index.beginOp()
	if err != nil {
		return err
	}
	defer index.endOp()
	switch dataset.DType {
	case schemapb.DataType_None:
		return merr.WrapErrParameterInvalidMsg("build index on supported data type: %s", dataset.DType.String())
	case schemapb.DataType_FloatVector:
		return buildFloatVecIndex(ptr, dataset)
	case schemapb.DataType_Float16Vector:
		return buildFloat16VecIndex(ptr, dataset)
	case schemapb.DataType_BFloat16Vector:
		return buildBFloat16VecIndex(ptr, dataset)
	case schemapb.DataType_BinaryVector:
		return buildBinaryVecIndex(ptr, dataset)
	case schemapb.DataType_Int8Vector:
		return buildInt8VecIndex(ptr, dataset)
	case schemapb.DataType_SparseFloatVector:
		return buildSparseFloatVecIndex(ptr, dataset)
	case schemapb.DataType_Bool:
		return buildBoolIndex(ptr, dataset)
	case schemapb.DataType_Int8:
		return buildInt8Index(ptr, dataset)
	case schemapb.DataType_Int16:
		return buildInt16Index(ptr, dataset)
	case schemapb.DataType_Int32:
		return buildInt32Index(ptr, dataset)
	case schemapb.DataType_Int64:
		return buildInt64Index(ptr, dataset)
	case schemapb.DataType_Float:
		return buildFloatIndex(ptr, dataset)
	case schemapb.DataType_Double:
		return buildDoubleIndex(ptr, dataset)
	case schemapb.DataType_String:
		return buildStringIndex(ptr, dataset)
	case schemapb.DataType_VarChar:
		return buildStringIndex(ptr, dataset)
	default:
		return merr.WrapErrParameterInvalidMsg("build index on unsupported data type: %s", dataset.DType.String())
	}
}

func cFloatPtr(data []float32) *C.float {
	if len(data) == 0 {
		return (*C.float)(&emptyFloatVectorPayload[0])
	}
	return (*C.float)(&data[0])
}

func cUint8Ptr(data []byte) *C.uint8_t {
	if len(data) == 0 {
		return (*C.uint8_t)(&emptyByteVectorPayload[0])
	}
	return (*C.uint8_t)(&data[0])
}

func cInt8Ptr(data []int8) *C.int8_t {
	if len(data) == 0 {
		return (*C.int8_t)(&emptyInt8VectorPayload[0])
	}
	return (*C.int8_t)(&data[0])
}

func cBoolPtr(data []bool) *C.bool {
	if len(data) == 0 {
		return nil
	}
	return (*C.bool)(&data[0])
}

func validCount(validData []bool) int64 {
	count := int64(0)
	for _, valid := range validData {
		if valid {
			count++
		}
	}
	return count
}

func buildFloatVecIndex(ptr C.CIndex, dataset *Dataset) error {
	vectors := dataset.Data[keyRawArr].([]float32)
	if validData, ok := dataset.Data[keyValidArr].([]bool); ok && len(validData) > 0 {
		status := C.BuildFloatVecIndexWithValidData(
			ptr,
			(C.int64_t)(len(vectors)),
			cFloatPtr(vectors),
			cBoolPtr(validData),
			(C.int64_t)(len(validData)))
		return HandleCStatus(&status, "failed to build float vector index with valid data")
	}
	status := C.BuildFloatVecIndex(ptr, (C.int64_t)(len(vectors)), cFloatPtr(vectors))
	return HandleCStatus(&status, "failed to build float vector index")
}

func buildFloat16VecIndex(ptr C.CIndex, dataset *Dataset) error {
	vectors := dataset.Data[keyRawArr].([]byte)
	if validData, ok := dataset.Data[keyValidArr].([]bool); ok && len(validData) > 0 {
		status := C.BuildFloat16VecIndexWithValidData(
			ptr,
			(C.int64_t)(len(vectors)),
			cUint8Ptr(vectors),
			cBoolPtr(validData),
			(C.int64_t)(len(validData)))
		return HandleCStatus(&status, "failed to build float16 vector index with valid data")
	}
	status := C.BuildFloat16VecIndex(ptr, (C.int64_t)(len(vectors)), cUint8Ptr(vectors))
	return HandleCStatus(&status, "failed to build float16 vector index")
}

func buildBFloat16VecIndex(ptr C.CIndex, dataset *Dataset) error {
	vectors := dataset.Data[keyRawArr].([]byte)
	if validData, ok := dataset.Data[keyValidArr].([]bool); ok && len(validData) > 0 {
		status := C.BuildBFloat16VecIndexWithValidData(
			ptr,
			(C.int64_t)(len(vectors)),
			cUint8Ptr(vectors),
			cBoolPtr(validData),
			(C.int64_t)(len(validData)))
		return HandleCStatus(&status, "failed to build bfloat16 vector index with valid data")
	}
	status := C.BuildBFloat16VecIndex(ptr, (C.int64_t)(len(vectors)), cUint8Ptr(vectors))
	return HandleCStatus(&status, "failed to build bfloat16 vector index")
}

func buildSparseFloatVecIndex(ptr C.CIndex, dataset *Dataset) error {
	vectors, _ := dataset.Data[keyRawArr].([]byte)
	if validData, ok := dataset.Data[keyValidArr].([]bool); ok && len(validData) > 0 {
		validRows := validCount(validData)
		if validRows > 0 && len(vectors) == 0 {
			return merr.WrapErrParameterInvalidMsg("sparse float vector cgo build requires encoded sparse rows")
		}
		status := C.BuildSparseFloatVecIndexWithValidData(
			ptr,
			(C.int64_t)(validRows),
			(C.int64_t)(0),
			cUint8Ptr(vectors),
			cBoolPtr(validData),
			(C.int64_t)(len(validData)))
		return HandleCStatus(&status, "failed to build sparse float vector index with valid data")
	}
	if len(vectors) == 0 {
		return merr.WrapErrParameterInvalidMsg("sparse float vector cgo build requires encoded sparse rows")
	}
	status := C.BuildSparseFloatVecIndex(ptr, (C.int64_t)(len(vectors)), (C.int64_t)(0), cUint8Ptr(vectors))
	return HandleCStatus(&status, "failed to build sparse float vector index")
}

func buildBinaryVecIndex(ptr C.CIndex, dataset *Dataset) error {
	vectors := dataset.Data[keyRawArr].([]byte)
	if validData, ok := dataset.Data[keyValidArr].([]bool); ok && len(validData) > 0 {
		status := C.BuildBinaryVecIndexWithValidData(
			ptr,
			(C.int64_t)(len(vectors)),
			cUint8Ptr(vectors),
			cBoolPtr(validData),
			(C.int64_t)(len(validData)))
		return HandleCStatus(&status, "failed to build binary vector index with valid data")
	}
	status := C.BuildBinaryVecIndex(ptr, (C.int64_t)(len(vectors)), cUint8Ptr(vectors))
	return HandleCStatus(&status, "failed to build binary vector index")
}

func buildInt8VecIndex(ptr C.CIndex, dataset *Dataset) error {
	vectors := dataset.Data[keyRawArr].([]int8)
	if validData, ok := dataset.Data[keyValidArr].([]bool); ok && len(validData) > 0 {
		status := C.BuildInt8VecIndexWithValidData(
			ptr,
			(C.int64_t)(len(vectors)),
			cInt8Ptr(vectors),
			cBoolPtr(validData),
			(C.int64_t)(len(validData)))
		return HandleCStatus(&status, "failed to build int8 vector index with valid data")
	}
	status := C.BuildInt8VecIndex(ptr, (C.int64_t)(len(vectors)), cInt8Ptr(vectors))
	return HandleCStatus(&status, "failed to build int8 vector index")
}

// TODO: investigate if we can pass an bool array to cgo.
func buildBoolIndex(ptr C.CIndex, dataset *Dataset) error {
	arr := dataset.Data[keyRawArr].([]bool)
	f := &schemapb.BoolArray{
		Data: arr,
	}
	data, err := proto.Marshal(f)
	if err != nil {
		return err
	}
	status := C.BuildScalarIndex(ptr, (C.int64_t)(len(data)), unsafe.Pointer(&data[0]))
	return HandleCStatus(&status, "failed to build scalar index")
}

// TODO: refactor these duplicated code after generic programming is supported.

func buildInt8Index(ptr C.CIndex, dataset *Dataset) error {
	data := dataset.Data[keyRawArr].([]int8)
	status := C.BuildScalarIndex(ptr, (C.int64_t)(len(data)), unsafe.Pointer(&data[0]))
	return HandleCStatus(&status, "failed to build scalar index")
}

func buildInt16Index(ptr C.CIndex, dataset *Dataset) error {
	data := dataset.Data[keyRawArr].([]int16)
	status := C.BuildScalarIndex(ptr, (C.int64_t)(len(data)), unsafe.Pointer(&data[0]))
	return HandleCStatus(&status, "failed to build scalar index")
}

func buildInt32Index(ptr C.CIndex, dataset *Dataset) error {
	data := dataset.Data[keyRawArr].([]int32)
	status := C.BuildScalarIndex(ptr, (C.int64_t)(len(data)), unsafe.Pointer(&data[0]))
	return HandleCStatus(&status, "failed to build scalar index")
}

func buildInt64Index(ptr C.CIndex, dataset *Dataset) error {
	data := dataset.Data[keyRawArr].([]int64)
	status := C.BuildScalarIndex(ptr, (C.int64_t)(len(data)), unsafe.Pointer(&data[0]))
	return HandleCStatus(&status, "failed to build scalar index")
}

func buildFloatIndex(ptr C.CIndex, dataset *Dataset) error {
	data := dataset.Data[keyRawArr].([]float32)
	status := C.BuildScalarIndex(ptr, (C.int64_t)(len(data)), unsafe.Pointer(&data[0]))
	return HandleCStatus(&status, "failed to build scalar index")
}

func buildDoubleIndex(ptr C.CIndex, dataset *Dataset) error {
	data := dataset.Data[keyRawArr].([]float64)
	status := C.BuildScalarIndex(ptr, (C.int64_t)(len(data)), unsafe.Pointer(&data[0]))
	return HandleCStatus(&status, "failed to build scalar index")
}

func buildStringIndex(ptr C.CIndex, dataset *Dataset) error {
	arr := dataset.Data[keyRawArr].([]string)
	f := &schemapb.StringArray{
		Data: arr,
	}
	data, err := proto.Marshal(f)
	if err != nil {
		return err
	}
	status := C.BuildScalarIndex(ptr, (C.int64_t)(len(data)), unsafe.Pointer(&data[0]))
	return HandleCStatus(&status, "failed to build scalar index")
}

// test only
func (index *CgoIndex) Serialize() ([]*Blob, error) {
	ptr, err := index.beginOp()
	if err != nil {
		return nil, err
	}
	defer index.endOp()
	var cBinarySet C.CBinarySet

	status := C.SerializeIndexToBinarySet(ptr, &cBinarySet)
	defer func() {
		if cBinarySet != nil {
			C.DeleteBinarySet(cBinarySet)
		}
	}()
	if err := HandleCStatus(&status, "failed to serialize index to binary set"); err != nil {
		return nil, err
	}

	keys, err := GetBinarySetKeys(cBinarySet)
	if err != nil {
		return nil, err
	}
	ret := make([]*Blob, 0)
	for _, key := range keys {
		value, err := GetBinarySetValue(cBinarySet, key)
		if err != nil {
			return nil, err
		}
		size, err := GetBinarySetSize(cBinarySet, key)
		if err != nil {
			return nil, err
		}
		blob := &Blob{
			Key:        key,
			Value:      value,
			MemorySize: size,
		}
		ret = append(ret, blob)
	}

	return ret, nil
}

// Not inuse
func (index *CgoIndex) GetIndexFileInfo() ([]*IndexFileInfo, error) {
	ptr, err := index.beginOp()
	if err != nil {
		return nil, err
	}
	defer index.endOp()
	var cBinarySet C.CBinarySet

	status := C.SerializeIndexToBinarySet(ptr, &cBinarySet)
	defer func() {
		if cBinarySet != nil {
			C.DeleteBinarySet(cBinarySet)
		}
	}()
	if err := HandleCStatus(&status, "failed to serialize index to binary set"); err != nil {
		return nil, err
	}

	keys, err := GetBinarySetKeys(cBinarySet)
	if err != nil {
		return nil, err
	}
	ret := make([]*IndexFileInfo, 0)
	for _, key := range keys {
		size, err := GetBinarySetSize(cBinarySet, key)
		if err != nil {
			return nil, err
		}
		info := &IndexFileInfo{
			FileName: key,
			FileSize: size,
		}
		ret = append(ret, info)
	}

	return ret, nil
}

func (index *CgoIndex) Load(blobs []*Blob) error {
	ptr, err := index.beginOp()
	if err != nil {
		return err
	}
	defer index.endOp()
	var cBinarySet C.CBinarySet
	status := C.NewBinarySet(&cBinarySet)
	defer C.DeleteBinarySet(cBinarySet)

	if err := HandleCStatus(&status, "failed to load index"); err != nil {
		return err
	}
	for _, blob := range blobs {
		key := blob.Key
		byteIndex := blob.Value
		indexPtr := unsafe.Pointer(&byteIndex[0])
		indexLen := C.int64_t(len(byteIndex))
		binarySetKey := filepath.Base(key)
		indexKey := C.CString(binarySetKey)
		status = C.AppendIndexBinary(cBinarySet, indexPtr, indexLen, indexKey)
		C.free(unsafe.Pointer(indexKey))
		if err := HandleCStatus(&status, "failed to load index"); err != nil {
			return err
		}
	}
	status = C.LoadIndexFromBinarySet(ptr, cBinarySet)
	return HandleCStatus(&status, "failed to load index")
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

func (index *CgoIndex) CleanLocalData() error {
	ptr, err := index.beginOp()
	if err != nil {
		return err
	}
	defer index.endOp()
	status := C.CleanLocalData(ptr)
	return HandleCStatus(&status, "failed to clean cached data on disk")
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

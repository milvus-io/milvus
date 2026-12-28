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
	LoadData() error
	TryReserveBuild() (bool, error)
	BuildPrepared() error
}

var _ CodecIndex = (*CgoIndex)(nil)

type CgoIndex struct {
	indexPtr C.CIndex
	close    bool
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

	index := &CgoIndex{
		indexPtr: indexPtr,
		close:    false,
	}

	runtime.SetFinalizer(index, func(index *CgoIndex) {
		if index != nil && !index.close {
			mlog.Error(context.TODO(), "there is leakage in index object, please check.")
		}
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
	source := &textIndexReader{RecordReader: reader, ctx: ctx}
	defer source.buffers.Unpin()
	var stream cdata.CArrowArrayStream
	cdata.ExportRecordReader(source, &stream)
	input := (*C.struct_ArrowArrayStream)(unsafe.Pointer(&stream))
	// ImportRecordBatchReader moves the stream on success.
	defer C.releaseTextIndexStream(input)
	status := C.BuildTextIndexFromArrow(index.indexPtr, input)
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
	var status C.CStatus
	if build {
		status = C.CreateIndex(&indexPtr, data, size)
	} else {
		status = C.CreateIndexBuilder(&indexPtr, data, size)
	}
	if err := HandleCStatus(&status, "failed to create index"); err != nil {
		return nil, err
	}

	index := &CgoIndex{
		indexPtr: indexPtr,
		close:    false,
	}

	runtime.SetFinalizer(index, func(index *CgoIndex) {
		if index != nil && !index.close {
			mlog.Error(ctx, "there is leakage in index object, please check.")
		}
	})

	return index, nil
}

func (index *CgoIndex) LoadData() error {
	if index.close || index.indexPtr == nil {
		return merr.WrapErrServiceInternalMsg("index builder is closed")
	}
	status := C.LoadIndexData(index.indexPtr)
	return HandleCStatus(&status, "failed to load index data")
}

func (index *CgoIndex) TryReserveBuild() (bool, error) {
	if index.close || index.indexPtr == nil {
		return false, merr.WrapErrServiceInternalMsg("index builder is closed")
	}
	var admitted C.bool
	status := C.TryReserveIndexBuild(index.indexPtr, &admitted)
	return bool(admitted), HandleCStatus(&status, "failed to reserve index build")
}

func (index *CgoIndex) BuildPrepared() error {
	if index.close || index.indexPtr == nil {
		return merr.WrapErrServiceInternalMsg("index builder is closed")
	}
	status := C.BuildIndex(index.indexPtr)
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
	switch dataset.DType {
	case schemapb.DataType_None:
		return merr.WrapErrParameterInvalidMsg("build index on supported data type: %s", dataset.DType.String())
	case schemapb.DataType_FloatVector:
		return index.buildFloatVecIndex(dataset)
	case schemapb.DataType_Float16Vector:
		return index.buildFloat16VecIndex(dataset)
	case schemapb.DataType_BFloat16Vector:
		return index.buildBFloat16VecIndex(dataset)
	case schemapb.DataType_BinaryVector:
		return index.buildBinaryVecIndex(dataset)
	case schemapb.DataType_Int8Vector:
		return index.buildInt8VecIndex(dataset)
	case schemapb.DataType_SparseFloatVector:
		return index.buildSparseFloatVecIndex(dataset)
	case schemapb.DataType_Bool:
		return index.buildBoolIndex(dataset)
	case schemapb.DataType_Int8:
		return index.buildInt8Index(dataset)
	case schemapb.DataType_Int16:
		return index.buildInt16Index(dataset)
	case schemapb.DataType_Int32:
		return index.buildInt32Index(dataset)
	case schemapb.DataType_Int64:
		return index.buildInt64Index(dataset)
	case schemapb.DataType_Float:
		return index.buildFloatIndex(dataset)
	case schemapb.DataType_Double:
		return index.buildDoubleIndex(dataset)
	case schemapb.DataType_String:
		return index.buildStringIndex(dataset)
	case schemapb.DataType_VarChar:
		return index.buildStringIndex(dataset)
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

func (index *CgoIndex) buildFloatVecIndex(dataset *Dataset) error {
	vectors := dataset.Data[keyRawArr].([]float32)
	if validData, ok := dataset.Data[keyValidArr].([]bool); ok && len(validData) > 0 {
		status := C.BuildFloatVecIndexWithValidData(
			index.indexPtr,
			(C.int64_t)(len(vectors)),
			cFloatPtr(vectors),
			cBoolPtr(validData),
			(C.int64_t)(len(validData)))
		return HandleCStatus(&status, "failed to build float vector index with valid data")
	}
	status := C.BuildFloatVecIndex(index.indexPtr, (C.int64_t)(len(vectors)), cFloatPtr(vectors))
	return HandleCStatus(&status, "failed to build float vector index")
}

func (index *CgoIndex) buildFloat16VecIndex(dataset *Dataset) error {
	vectors := dataset.Data[keyRawArr].([]byte)
	if validData, ok := dataset.Data[keyValidArr].([]bool); ok && len(validData) > 0 {
		status := C.BuildFloat16VecIndexWithValidData(
			index.indexPtr,
			(C.int64_t)(len(vectors)),
			cUint8Ptr(vectors),
			cBoolPtr(validData),
			(C.int64_t)(len(validData)))
		return HandleCStatus(&status, "failed to build float16 vector index with valid data")
	}
	status := C.BuildFloat16VecIndex(index.indexPtr, (C.int64_t)(len(vectors)), cUint8Ptr(vectors))
	return HandleCStatus(&status, "failed to build float16 vector index")
}

func (index *CgoIndex) buildBFloat16VecIndex(dataset *Dataset) error {
	vectors := dataset.Data[keyRawArr].([]byte)
	if validData, ok := dataset.Data[keyValidArr].([]bool); ok && len(validData) > 0 {
		status := C.BuildBFloat16VecIndexWithValidData(
			index.indexPtr,
			(C.int64_t)(len(vectors)),
			cUint8Ptr(vectors),
			cBoolPtr(validData),
			(C.int64_t)(len(validData)))
		return HandleCStatus(&status, "failed to build bfloat16 vector index with valid data")
	}
	status := C.BuildBFloat16VecIndex(index.indexPtr, (C.int64_t)(len(vectors)), cUint8Ptr(vectors))
	return HandleCStatus(&status, "failed to build bfloat16 vector index")
}

func (index *CgoIndex) buildSparseFloatVecIndex(dataset *Dataset) error {
	vectors, _ := dataset.Data[keyRawArr].([]byte)
	if validData, ok := dataset.Data[keyValidArr].([]bool); ok && len(validData) > 0 {
		validRows := validCount(validData)
		if validRows > 0 && len(vectors) == 0 {
			return merr.WrapErrParameterInvalidMsg("sparse float vector cgo build requires encoded sparse rows")
		}
		status := C.BuildSparseFloatVecIndexWithValidData(
			index.indexPtr,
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
	status := C.BuildSparseFloatVecIndex(index.indexPtr, (C.int64_t)(len(vectors)), (C.int64_t)(0), cUint8Ptr(vectors))
	return HandleCStatus(&status, "failed to build sparse float vector index")
}

func (index *CgoIndex) buildBinaryVecIndex(dataset *Dataset) error {
	vectors := dataset.Data[keyRawArr].([]byte)
	if validData, ok := dataset.Data[keyValidArr].([]bool); ok && len(validData) > 0 {
		status := C.BuildBinaryVecIndexWithValidData(
			index.indexPtr,
			(C.int64_t)(len(vectors)),
			cUint8Ptr(vectors),
			cBoolPtr(validData),
			(C.int64_t)(len(validData)))
		return HandleCStatus(&status, "failed to build binary vector index with valid data")
	}
	status := C.BuildBinaryVecIndex(index.indexPtr, (C.int64_t)(len(vectors)), cUint8Ptr(vectors))
	return HandleCStatus(&status, "failed to build binary vector index")
}

func (index *CgoIndex) buildInt8VecIndex(dataset *Dataset) error {
	vectors := dataset.Data[keyRawArr].([]int8)
	if validData, ok := dataset.Data[keyValidArr].([]bool); ok && len(validData) > 0 {
		status := C.BuildInt8VecIndexWithValidData(
			index.indexPtr,
			(C.int64_t)(len(vectors)),
			cInt8Ptr(vectors),
			cBoolPtr(validData),
			(C.int64_t)(len(validData)))
		return HandleCStatus(&status, "failed to build int8 vector index with valid data")
	}
	status := C.BuildInt8VecIndex(index.indexPtr, (C.int64_t)(len(vectors)), cInt8Ptr(vectors))
	return HandleCStatus(&status, "failed to build int8 vector index")
}

// TODO: investigate if we can pass an bool array to cgo.
func (index *CgoIndex) buildBoolIndex(dataset *Dataset) error {
	arr := dataset.Data[keyRawArr].([]bool)
	f := &schemapb.BoolArray{
		Data: arr,
	}
	data, err := proto.Marshal(f)
	if err != nil {
		return err
	}
	status := C.BuildScalarIndex(index.indexPtr, (C.int64_t)(len(data)), unsafe.Pointer(&data[0]))
	return HandleCStatus(&status, "failed to build scalar index")
}

// TODO: refactor these duplicated code after generic programming is supported.

func (index *CgoIndex) buildInt8Index(dataset *Dataset) error {
	data := dataset.Data[keyRawArr].([]int8)
	status := C.BuildScalarIndex(index.indexPtr, (C.int64_t)(len(data)), unsafe.Pointer(&data[0]))
	return HandleCStatus(&status, "failed to build scalar index")
}

func (index *CgoIndex) buildInt16Index(dataset *Dataset) error {
	data := dataset.Data[keyRawArr].([]int16)
	status := C.BuildScalarIndex(index.indexPtr, (C.int64_t)(len(data)), unsafe.Pointer(&data[0]))
	return HandleCStatus(&status, "failed to build scalar index")
}

func (index *CgoIndex) buildInt32Index(dataset *Dataset) error {
	data := dataset.Data[keyRawArr].([]int32)
	status := C.BuildScalarIndex(index.indexPtr, (C.int64_t)(len(data)), unsafe.Pointer(&data[0]))
	return HandleCStatus(&status, "failed to build scalar index")
}

func (index *CgoIndex) buildInt64Index(dataset *Dataset) error {
	data := dataset.Data[keyRawArr].([]int64)
	status := C.BuildScalarIndex(index.indexPtr, (C.int64_t)(len(data)), unsafe.Pointer(&data[0]))
	return HandleCStatus(&status, "failed to build scalar index")
}

func (index *CgoIndex) buildFloatIndex(dataset *Dataset) error {
	data := dataset.Data[keyRawArr].([]float32)
	status := C.BuildScalarIndex(index.indexPtr, (C.int64_t)(len(data)), unsafe.Pointer(&data[0]))
	return HandleCStatus(&status, "failed to build scalar index")
}

func (index *CgoIndex) buildDoubleIndex(dataset *Dataset) error {
	data := dataset.Data[keyRawArr].([]float64)
	status := C.BuildScalarIndex(index.indexPtr, (C.int64_t)(len(data)), unsafe.Pointer(&data[0]))
	return HandleCStatus(&status, "failed to build scalar index")
}

func (index *CgoIndex) buildStringIndex(dataset *Dataset) error {
	arr := dataset.Data[keyRawArr].([]string)
	f := &schemapb.StringArray{
		Data: arr,
	}
	data, err := proto.Marshal(f)
	if err != nil {
		return err
	}
	status := C.BuildScalarIndex(index.indexPtr, (C.int64_t)(len(data)), unsafe.Pointer(&data[0]))
	return HandleCStatus(&status, "failed to build scalar index")
}

// test only
func (index *CgoIndex) Serialize() ([]*Blob, error) {
	var cBinarySet C.CBinarySet

	status := C.SerializeIndexToBinarySet(index.indexPtr, &cBinarySet)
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
	var cBinarySet C.CBinarySet

	status := C.SerializeIndexToBinarySet(index.indexPtr, &cBinarySet)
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
	status = C.LoadIndexFromBinarySet(index.indexPtr, cBinarySet)
	return HandleCStatus(&status, "failed to load index")
}

func (index *CgoIndex) Delete() error {
	if index.close {
		return nil
	}
	status := C.DeleteIndex(index.indexPtr)
	index.close = true
	return HandleCStatus(&status, "failed to delete index")
}

func (index *CgoIndex) CleanLocalData() error {
	status := C.CleanLocalData(index.indexPtr)
	return HandleCStatus(&status, "failed to clean cached data on disk")
}

func (index *CgoIndex) UpLoad() (*cgopb.IndexStats, error) {
	result := C.CreateProtoLayout()
	defer C.ReleaseProtoLayout(result)
	status := C.SerializeIndexAndUpLoad(index.indexPtr, result)
	if err := HandleCStatus(&status, "failed to serialize index and upload index"); err != nil {
		return nil, err
	}

	var indexStats cgopb.IndexStats
	if err := segcore.UnmarshalProtoLayout(result, &indexStats); err != nil {
		return nil, err
	}
	return &indexStats, nil
}

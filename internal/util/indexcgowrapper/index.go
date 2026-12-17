package indexcgowrapper

/*
#cgo pkg-config: milvus_core

#include "indexbuilder/index_c.h"
#include "common/type_c.h"
*/
import "C"

import (
	"context"
	"runtime"
	"sync"
	"unsafe"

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

type CgoIndex struct {
	mu       sync.Mutex
	cond     *sync.Cond
	indexPtr C.CIndex
	inFlight int
	closing  bool
	close    bool
}

func CreateIndex(ctx context.Context, buildIndexInfo *indexcgopb.BuildIndexInfo) (CodecIndex, error) {
	index, err := createIndex(ctx, buildIndexInfo, true)
	if err != nil {
		return nil, err
	}
	return index, nil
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
	status := C.CreateIndexBuilder(&indexPtr, data, size)
	if err := HandleCStatus(&status, "failed to create index"); err != nil {
		return nil, err
	}

	index := &CgoIndex{
		indexPtr: indexPtr,
	}
	index.cond = sync.NewCond(&index.mu)

	if build {
		if err := index.LoadData(ctx); err != nil {
			_ = index.Delete()
			return nil, err
		}
		if err := index.Build(ctx); err != nil {
			_ = index.Delete()
			return nil, err
		}
	}

	runtime.SetFinalizer(index, func(index *CgoIndex) {
		index.mu.Lock()
		closed := index.close
		index.mu.Unlock()
		if !closed {
			mlog.Error(ctx, "there is leakage in index object, please check.")
		}
	})

	return index, nil
}

func (index *CgoIndex) cancel() {
	index.mu.Lock()
	defer index.mu.Unlock()
	if index.close || index.closing || index.indexPtr == nil {
		return
	}
	status := C.CancelIndexBuild(index.indexPtr)
	_ = HandleCStatus(&status, "failed to cancel index build")
}

func (index *CgoIndex) beginOp() (C.CIndex, error) {
	index.mu.Lock()
	defer index.mu.Unlock()
	if index.close || index.closing || index.indexPtr == nil {
		return nil, merr.WrapErrServiceInternalMsg("index builder is closed")
	}
	index.inFlight++
	return index.indexPtr, nil
}

func (index *CgoIndex) endOp() {
	index.mu.Lock()
	index.inFlight--
	if index.inFlight == 0 && index.cond != nil {
		index.cond.Broadcast()
	}
	index.mu.Unlock()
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
	index.mu.Lock()
	if index.close {
		index.mu.Unlock()
		return nil
	}
	if !index.closing {
		index.closing = true
		if index.indexPtr != nil {
			status := C.CancelIndexBuild(index.indexPtr)
			_ = HandleCStatus(&status, "failed to cancel index build")
		}
	}
	for index.inFlight > 0 {
		if index.cond == nil {
			index.cond = sync.NewCond(&index.mu)
		}
		index.cond.Wait()
	}
	if index.close {
		index.mu.Unlock()
		return nil
	}
	ptr := index.indexPtr
	index.indexPtr = nil
	index.close = true
	index.mu.Unlock()
	if ptr == nil {
		return nil
	}
	status := C.DeleteIndex(ptr)
	return HandleCStatus(&status, "failed to delete index")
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

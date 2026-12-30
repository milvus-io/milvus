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

package analyzecgowrapper

/*
#cgo pkg-config: milvus_core

#include <stdlib.h>	// free
#include "clustering/analyze_c.h"
*/
import "C"

import (
	"context"
	"runtime"
	"unsafe"

	"google.golang.org/protobuf/proto"

	_ "github.com/milvus-io/milvus/internal/util/cgo"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type CodecAnalyze interface {
	Delete() error
	GetResult(size int) (string, int64, []string, []int64, error)
	// GetClusterInitResult returns (centroidsFP32 [numCentroids*dim], groupOffsets [numCentroids], dim, error)
	// produced by a single-CGO ClusterStatsInit run (AnalyzeInfo.max_normal_groups > 0).
	// When no valid non-null/non-zero vectors exist in the input sample, returns (nil, nil, dim, nil).
	GetClusterInitResult() ([]float32, []int32, int64, error)
}

func Analyze(ctx context.Context, analyzeInfo *clusteringpb.AnalyzeInfo, pluginContext *indexcgopb.StoragePluginContext) (CodecAnalyze, error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	analyzeInfoBlob, err := proto.Marshal(analyzeInfo)
	if err != nil {
		mlog.Warn(ctx, "marshal analyzeInfo failed",
			mlog.FieldBuildID(analyzeInfo.GetBuildID()),
			mlog.Err(err))
		return nil, err
	}

	var pluginContextPtr *C.CPluginContext
	if pluginContext != nil {
		key := C.CString(pluginContext.GetEncryptionKey())
		defer C.free(unsafe.Pointer(key))
		cPluginContext := C.CPluginContext{
			ez_id:         C.int64_t(pluginContext.GetEncryptionZoneId()),
			collection_id: C.int64_t(pluginContext.GetCollectionId()),
			key:           key,
		}
		pluginContextPtr = &cPluginContext
	}

	var analyzePtr C.CAnalyze
	data := (*C.uint8_t)(unsafe.Pointer(unsafe.SliceData(analyzeInfoBlob)))
	size := C.uint64_t(len(analyzeInfoBlob))
	guard := segcore.NewCancellationGuard(ctx)
	defer guard.Close()
	status := C.AnalyzeWithCancellation(&analyzePtr, data, size, pluginContextPtr, guard.Source())
	err = HandleCStatus(&status, "failed to analyze task")
	if ctx.Err() != nil {
		if analyzePtr != nil {
			handle := &CgoAnalyze{analyzePtr: analyzePtr}
			if closeErr := handle.Delete(); closeErr != nil {
				mlog.Warn(ctx, "failed to release canceled Analyze result", mlog.Err(closeErr))
			}
		}
		return nil, ctx.Err()
	}
	if err != nil {
		return nil, err
	}

	analyze := &CgoAnalyze{
		analyzePtr: analyzePtr,
		close:      false,
	}

	runtime.SetFinalizer(analyze, func(ca *CgoAnalyze) {
		if ca != nil && !ca.close {
			mlog.Error(ctx, "there is leakage in analyze object, please check.")
		}
	})

	return analyze, nil
}

type CgoAnalyze struct {
	analyzePtr C.CAnalyze
	close      bool
}

func (ca *CgoAnalyze) Delete() error {
	if ca.close {
		return nil
	}
	var status C.CStatus
	if ca.analyzePtr != nil {
		status = C.DeleteAnalyze(ca.analyzePtr)
	}
	ca.close = true
	runtime.SetFinalizer(ca, nil)
	return HandleCStatus(&status, "failed to delete analyze")
}

func (ca *CgoAnalyze) GetResult(size int) (string, int64, []string, []int64, error) {
	cOffsetMappingFilesPath := make([]unsafe.Pointer, size)
	cOffsetMappingFilesSize := make([]C.int64_t, size)
	var cCentroidsFilePath *C.char
	cCentroidsFileSize := C.int64_t(0)

	var pathsPtr unsafe.Pointer
	var sizesPtr *C.int64_t
	if size > 0 {
		pathsPtr = unsafe.Pointer(&cOffsetMappingFilesPath[0])
		sizesPtr = &cOffsetMappingFilesSize[0]
	}

	status := C.GetAnalyzeResultMeta(ca.analyzePtr,
		&cCentroidsFilePath,
		&cCentroidsFileSize,
		pathsPtr,
		sizesPtr,
	)
	if err := HandleCStatus(&status, "failed to get analyze result meta"); err != nil {
		return "", 0, nil, nil, err
	}
	offsetMappingFilesPath := make([]string, size)
	offsetMappingFilesSize := make([]int64, size)
	centroidsFilePath := C.GoString(cCentroidsFilePath)
	centroidsFileSize := int64(cCentroidsFileSize)

	for i := 0; i < size; i++ {
		offsetMappingFilesPath[i] = C.GoString((*C.char)(cOffsetMappingFilesPath[i]))
		offsetMappingFilesSize[i] = int64(cOffsetMappingFilesSize[i])
	}

	return centroidsFilePath, centroidsFileSize, offsetMappingFilesPath, offsetMappingFilesSize, nil
}

func (ca *CgoAnalyze) GetClusterInitResult() ([]float32, []int32, int64, error) {
	if ca == nil || ca.close || ca.analyzePtr == nil {
		return nil, nil, 0, merr.WrapErrServiceInternalMsg("Analyze handle is closed")
	}
	var cNumCentroids C.int64_t
	var cDim C.int64_t
	var cCentroids *C.float
	var cGroupOffsets *C.int32_t
	status := C.GetAnalyzeClusterInitResult(ca.analyzePtr, &cNumCentroids, &cDim, &cCentroids, &cGroupOffsets)
	if err := HandleCStatus(&status, "read Analyze cluster init result"); err != nil {
		return nil, nil, 0, err
	}
	numK := int64(cNumCentroids)
	dim := int64(cDim)
	if numK <= 0 {
		return nil, nil, dim, nil
	}
	if dim <= 0 || cCentroids == nil || cGroupOffsets == nil {
		return nil, nil, 0, merr.WrapErrDataIntegrityMsg("invalid native Analyze cluster init buffers")
	}
	totalFloats := int(numK * dim)
	centroids := make([]float32, totalFloats)
	copy(centroids, unsafe.Slice((*float32)(unsafe.Pointer(cCentroids)), totalFloats))
	groupOffsets := make([]int32, int(numK))
	copy(groupOffsets, unsafe.Slice((*int32)(unsafe.Pointer(cGroupOffsets)), int(numK)))
	return centroids, groupOffsets, dim, nil
}

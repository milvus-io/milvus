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

package loadresource

/*
#cgo pkg-config: milvus_core

#include <stdlib.h>
#include "segcore/load_index_c.h"
*/
import "C"

import (
	"context"
	"strconv"
	"unsafe"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/indexparamcheck"
	"github.com/milvus-io/milvus/internal/util/vecindexmgr"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/cgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/indexparams"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type IndexResourceUsage struct {
	MaxMemoryBytes   uint64
	MaxDiskBytes     uint64
	FinalMemoryBytes uint64
	FinalDiskBytes   uint64
	HasRawData       bool
}

type Runner func(func() error) error

func EstimateIndexLoadResource(ctx context.Context, field *schemapb.FieldSchema, index *querypb.FieldIndexInfo) (IndexResourceUsage, error) {
	return EstimateIndexLoadResourceWithRunner(ctx, field, index, nil)
}

func EstimateIndexLoadResourceWithRunner(_ context.Context, field *schemapb.FieldSchema, index *querypb.FieldIndexInfo, runner Runner) (IndexResourceUsage, error) {
	info, err := buildCLoadIndexInfo(field, index)
	if err != nil {
		return IndexResourceUsage{}, err
	}
	return estimateIndexLoadResource(info, runner)
}

// EstimatePreparedIndexLoadResource uses the node-local index parameters already captured by the plan.
func EstimatePreparedIndexLoadResource(field *schemapb.FieldSchema, index *querypb.FieldIndexInfo) (IndexResourceUsage, error) {
	info, err := indexLoadInfo(field, index, true)
	if err != nil {
		return IndexResourceUsage{}, err
	}
	return estimateIndexLoadResource(info, nil)
}

func estimateIndexLoadResource(info *cgopb.LoadIndexInfo, runner Runner) (IndexResourceUsage, error) {
	marshaled, err := proto.Marshal(info)
	if err != nil {
		return IndexResourceUsage{}, err
	}
	if len(marshaled) == 0 {
		return IndexResourceUsage{}, merr.WrapErrServiceInternalMsg("serialized load index info is empty")
	}

	var estimate C.LoadResourceRequest
	var status C.CStatus
	if err := run(runner, func() error {
		status = C.EstimateLoadIndexResourceFromSerializedInfo(
			(*C.uint8_t)(unsafe.Pointer(&marshaled[0])),
			(C.uint64_t)(len(marshaled)),
			&estimate,
		)
		return nil
	}); err != nil {
		return IndexResourceUsage{}, err
	}
	if err := consumeCStatus(&status); err != nil {
		return IndexResourceUsage{}, errors.Wrap(err, "EstimateLoadIndexResourceFromSerializedInfo failed")
	}
	return indexResourceUsageFromC(&estimate), nil
}

func run(runner Runner, fn func() error) error {
	if runner == nil {
		return fn()
	}
	return runner(fn)
}

func consumeCStatus(status *C.CStatus) error {
	if status == nil || status.error_code == 0 {
		return nil
	}
	errorCode := status.error_code
	errorMsg := C.GoString(status.error_msg)
	C.free(unsafe.Pointer(status.error_msg))
	return merr.SegcoreError(int32(errorCode), errorMsg)
}

func buildCLoadIndexInfo(field *schemapb.FieldSchema, index *querypb.FieldIndexInfo) (*cgopb.LoadIndexInfo, error) {
	return indexLoadInfo(field, index, false)
}

func indexLoadInfo(field *schemapb.FieldSchema, index *querypb.FieldIndexInfo, prepared bool) (*cgopb.LoadIndexInfo, error) {
	if field == nil {
		return nil, merr.WrapErrServiceInternalMsg("field schema is nil")
	}
	if index == nil {
		return nil, merr.WrapErrServiceInternalMsg("field index info is nil")
	}
	indexParams := funcutil.KeyValuePair2Map(index.GetIndexParams())
	delete(indexParams, common.MmapEnabledKey)
	delete(indexParams, common.EvictableKey)

	indexType := indexParams[common.IndexTypeKey]
	if indexType == "" {
		return nil, merr.WrapErrServiceInternalMsg("index type is empty")
	}
	if !prepared {
		// TODO: Share node-local parameter injection with segments.prepareIndexLoadParams.
		if vecindexmgr.GetVecIndexMgrInstance().IsDiskANN(indexType) {
			if err := indexparams.SetDiskIndexLoadParams(paramtable.Get(), indexParams, index.GetNumRows()); err != nil {
				return nil, err
			}
		}
		if indexType == indexparamcheck.IndexBitmap {
			indexparams.SetBitmapIndexLoadParams(paramtable.Get(), indexParams)
		}
		if err := indexparams.AppendPrepareLoadParams(paramtable.Get(), indexParams); err != nil {
			return nil, err
		}
	}
	if _, ok := indexParams[common.WarmupKey]; !ok {
		if warmupPolicy := getIndexWarmupPolicy(field, index); warmupPolicy != "" {
			indexParams[common.WarmupKey] = warmupPolicy
		}
	}

	return &cgopb.LoadIndexInfo{
		Field:                     field,
		EnableMmap:                isIndexMmapEnable(field, index),
		IndexParams:               indexParams,
		IndexEngineVersion:        index.GetCurrentIndexVersion(),
		IndexFileSize:             index.GetIndexSize(),
		NumRows:                   index.GetNumRows(),
		CurrentScalarIndexVersion: index.GetCurrentScalarIndexVersion(),
		EncryptionState:           index.GetEncryptionState(),
	}, nil
}

func isIndexMmapEnable(field *schemapb.FieldSchema, index *querypb.FieldIndexInfo) bool {
	enableMmap, exist := common.IsMmapIndexEnabled(index.GetIndexParams()...)
	if exist && !enableMmap {
		return false
	}

	indexType := common.GetIndexType(index.GetIndexParams())
	if typeutil.IsVectorType(field.GetDataType()) {
		return vecindexmgr.GetVecIndexMgrInstance().IsMMapSupported(indexType) &&
			(paramtable.Get().QueryNodeCfg.MmapVectorIndex.GetAsBool() || enableMmap)
	}
	return indexparamcheck.IsScalarMmapIndex(indexType) &&
		(paramtable.Get().QueryNodeCfg.MmapScalarIndex.GetAsBool() || enableMmap)
}

func getIndexWarmupPolicy(field *schemapb.FieldSchema, index *querypb.FieldIndexInfo) string {
	if policy, exist := common.GetWarmupPolicy(index.GetIndexParams()...); exist {
		return policy
	}
	if typeutil.IsVectorType(field.GetDataType()) {
		return paramtable.Get().QueryNodeCfg.TieredWarmupVectorIndex.GetValue()
	}
	return paramtable.Get().QueryNodeCfg.TieredWarmupScalarIndex.GetValue()
}

func indexResourceUsageFromC(estimate *C.LoadResourceRequest) IndexResourceUsage {
	return IndexResourceUsage{
		MaxMemoryBytes:   uint64(estimate.max_memory_cost),
		MaxDiskBytes:     uint64(estimate.max_disk_cost),
		FinalMemoryBytes: uint64(estimate.final_memory_cost),
		FinalDiskBytes:   uint64(estimate.final_disk_cost),
		HasRawData:       bool(estimate.has_raw_data),
	}
}

// IndexRequiresGPU accounts for load-time CPU overrides on CAGRA indexes.
func IndexRequiresGPU(indexParams []*commonpb.KeyValuePair) bool {
	return indexRequiresGPU(indexParams, false)
}

// PreparedIndexRequiresGPU uses the plan's CAGRA override even if the live configuration has changed.
func PreparedIndexRequiresGPU(indexParams []*commonpb.KeyValuePair) bool {
	return indexRequiresGPU(indexParams, true)
}

func indexRequiresGPU(indexParams []*commonpb.KeyValuePair, prepared bool) bool {
	indexParamMap := funcutil.KeyValuePair2Map(indexParams)
	indexType := indexParamMap[common.IndexTypeKey]

	switch indexType {
	case "GPU_CAGRA", "GPU_CUVS_CAGRA":
	case "GPU_BRUTE_FORCE", "GPU_CUVS_BRUTE_FORCE",
		"GPU_IVF_FLAT", "GPU_CUVS_IVF_FLAT",
		"GPU_IVF_PQ", "GPU_CUVS_IVF_PQ":
		return true
	default:
		return false
	}

	if !prepared {
		if err := indexparams.AppendPrepareLoadParams(paramtable.Get(), indexParamMap); err != nil {
			mlog.Warn(context.TODO(), "failed to append prepare load params for gpu index resource check",
				mlog.String("indexType", indexType),
				mlog.Err(err))
		}
	}

	adaptForCPU, ok := indexParamMap["adapt_for_cpu"]
	if ok {
		enabled, err := strconv.ParseBool(adaptForCPU)
		if err == nil && enabled {
			return false
		}
	}
	return true
}

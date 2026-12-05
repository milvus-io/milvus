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
#include <stdlib.h>
#include "clustering/analyze_c.h"
extern int goVisitClusterSample(uintptr_t, int64_t, uint8_t*, int64_t);
static int sampleVisitor(uintptr_t h, int64_t start, const uint8_t* data, int64_t rows) {
    return goVisitClusterSample(h, start, (uint8_t*)data, rows);
}
static CStatus visitSample(const uint8_t* data, uint64_t size, CPluginContext* plugin, void* source, int64_t count, uint64_t seed, uintptr_t handle) {
    return VisitClusterSample(data,size,plugin,source,count,seed,handle,sampleVisitor);
}
*/
import "C"

import (
	"context"
	"math"
	"runtime/cgo"
	"unsafe"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type sampleVisitor struct {
	width int
	visit func(int64, []byte) error
	err   error
}

//export goVisitClusterSample
func goVisitClusterSample(h C.uintptr_t, start C.int64_t, data *C.uint8_t, rows C.int64_t) C.int {
	s := cgo.Handle(h).Value().(*sampleVisitor)
	if rows <= 0 || int64(rows) > int64(math.MaxInt/s.width) || data == nil {
		s.err = merr.WrapErrDataIntegrityMsg("invalid sampled vector span")
		return 0
	}
	s.err = s.visit(int64(start), unsafe.Slice((*byte)(unsafe.Pointer(data)), int(rows)*s.width))
	if s.err != nil {
		return 0
	}
	return 1
}

// VisitClusterSample streams contiguous sampled vectors and their original
// segment row positions. The data slice is valid only during visit.
func VisitClusterSample(ctx context.Context, info *clusteringpb.AnalyzeInfo, plugin *indexcgopb.StoragePluginContext, count int64, seed uint64, visit func(int64, []byte) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	size := 0
	switch info.GetFieldSchema().GetDataType() {
	case schemapb.DataType_FloatVector:
		size = 4
	case schemapb.DataType_Float16Vector, schemapb.DataType_BFloat16Vector:
		size = 2
	default:
		return merr.WrapErrParameterInvalidMsg("unsupported cluster sample datatype")
	}
	if info.GetDim() <= 0 || info.GetDim() > int64(math.MaxInt/size) || count <= 0 || visit == nil {
		return merr.WrapErrParameterInvalidMsg("invalid cluster sample request")
	}
	raw, err := proto.Marshal(info)
	if err != nil {
		return err
	}
	var pc *C.CPluginContext
	if plugin != nil {
		k := C.CString(plugin.GetEncryptionKey())
		defer C.free(unsafe.Pointer(k))
		pc = &C.CPluginContext{ez_id: C.int64_t(plugin.GetEncryptionZoneId()), collection_id: C.int64_t(plugin.GetCollectionId()), key: k}
	}
	guard := segcore.NewCancellationGuard(ctx)
	defer guard.Close()
	state := &sampleVisitor{width: int(info.GetDim()) * size, visit: visit}
	h := cgo.NewHandle(state)
	defer h.Delete()
	status := C.visitSample((*C.uint8_t)(unsafe.Pointer(unsafe.SliceData(raw))), C.uint64_t(len(raw)), pc, guard.Source(), C.int64_t(count), C.uint64_t(seed), C.uintptr_t(h))
	err = HandleCStatus(&status, "sample vectors for group score")
	if state.err != nil {
		return state.err
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return err
}

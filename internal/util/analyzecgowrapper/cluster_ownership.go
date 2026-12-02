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
*/
import "C"

import (
	"errors"
	"strings"
	"sync"
	"unsafe"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// TestClusterBackend returns the non-default clustering backend compiled into
// this build for backend tests, or the configured Knowhere cluster type.
func TestClusterBackend() string {
	if name := C.GoString(C.TestClusterBackendName()); name != "" {
		return name
	}
	return paramtable.Get().KnowhereConfig.ClusterType.GetValue()
}

// ClusterOwnership holds one frozen centroid set across the batches of a Stats task.
// Call Close when the task finishes or is canceled.
type ClusterOwnership struct {
	mu     sync.Mutex
	handle C.CClusterOwnership
}

// OpenClusterOwnership loads a serialized ClusteringCentroidsStats. The caller
// can release the serialized bytes once Open returns.
func OpenClusterOwnership(centroids []byte, fieldType schemapb.DataType, metric, clusterType string) (*ClusterOwnership, error) {
	if strings.IndexByte(metric, 0) >= 0 || strings.IndexByte(clusterType, 0) >= 0 {
		return nil, merr.WrapErrParameterInvalidMsg("embedded NUL in clustering metric or backend name")
	}
	cMetric, cType := C.CString(metric), C.CString(clusterType)
	defer C.free(unsafe.Pointer(cMetric))
	defer C.free(unsafe.Pointer(cType))
	var handle C.CClusterOwnership
	status := C.OpenClusterOwnership(
		&handle, (*C.uint8_t)(unsafe.SliceData(centroids)), C.int64_t(len(centroids)),
		C.int32_t(fieldType), cMetric, cType,
	)
	if err := HandleCStatus(&status, "open frozen cluster ownership"); err != nil {
		return nil, err
	}
	return &ClusterOwnership{handle: handle}, nil
}

// Measure returns one hit byte per row. Vectors and centroid offsets describe
// the same sampled physical rows in the same order.
func (m *ClusterOwnership) Measure(vectors []byte, offsets []uint32) ([]byte, error) {
	if m == nil {
		return nil, errors.New("cluster ownership handle is nil")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.handle == nil {
		return nil, errors.New("cluster ownership handle is closed")
	}
	hits := make([]byte, len(offsets))
	status := C.MeasureClusterOwnership(
		m.handle, (*C.uint8_t)(unsafe.SliceData(vectors)), C.int64_t(len(vectors)),
		(*C.uint32_t)(unsafe.SliceData(offsets)), C.int64_t(len(offsets)), (*C.uint8_t)(unsafe.SliceData(hits)),
	)
	if err := HandleCStatus(&status, "measure frozen cluster ownership"); err != nil {
		return nil, err
	}
	return hits, nil
}

func (m *ClusterOwnership) Close() error {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.handle == nil {
		return nil
	}
	status := C.DeleteClusterOwnership(m.handle)
	m.handle = nil
	return HandleCStatus(&status, "close frozen cluster ownership")
}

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
#include "clustering/cluster_drift_c.h"
*/
import "C"

import (
	"context"
	"encoding/json"
	"math"
	"strings"
	"unsafe"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// BuildCompactionPlan returns task-local key -> group offsets. Empty keys are
// -1, so callers can omit them before allocating persistent identities. Native
// inputs remain owned until the synchronous provider call has finished.
func BuildCompactionPlan(ctx context.Context, centroids *clusteringpb.ClusteringCentroidsStats,
	fieldType schemapb.DataType, counts []int64, clusterType string, params map[string]string,
	targetRows int64,
) ([]int32, error) {
	if err := ctx.Err(); err != nil {
		return nil, merr.Wrap(err, "cluster grouping canceled")
	}
	if len(counts) == 0 || len(counts) > math.MaxInt32 || len(counts) != len(centroids.GetCentroids()) ||
		strings.TrimSpace(clusterType) == "" || strings.ContainsRune(clusterType, 0) || targetRows <= 0 || targetRows > math.MaxInt32 {
		return nil, merr.WrapErrServiceInternalMsg("invalid cluster grouping shape or provider")
	}
	var total int64
	for _, count := range counts {
		if count < 0 || count > math.MaxInt64-total {
			return nil, merr.WrapErrServiceInternalMsg("invalid cluster grouping row counts")
		}
		total += count
	}
	options := params
	if options == nil {
		options = map[string]string{}
	}
	config, err := json.Marshal(options)
	if err != nil {
		return nil, merr.WrapErrSerializationFailed(err, "cluster grouping parameters")
	}
	keys, err := proto.Marshal(centroids)
	if err != nil {
		return nil, merr.WrapErrSerializationFailed(err, "cluster grouping centroids")
	}
	typeName, configJSON := C.CString(clusterType), C.CString(string(config))
	defer C.free(unsafe.Pointer(typeName))
	defer C.free(unsafe.Pointer(configJSON))
	groups := make([]int32, len(counts))
	status := C.BuildClusterGroups((*C.uint8_t)(unsafe.Pointer(unsafe.SliceData(keys))), C.int64_t(len(keys)),
		C.int32_t(fieldType), (*C.int64_t)(unsafe.Pointer(unsafe.SliceData(counts))), C.int64_t(len(counts)),
		typeName, configJSON, C.int64_t(targetRows), (*C.int32_t)(unsafe.Pointer(unsafe.SliceData(groups))))
	if err := HandleCStatus(&status, "build cluster grouping"); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, merr.Wrap(err, "cluster grouping canceled")
	}
	return groups, nil
}

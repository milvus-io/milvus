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

package initcore

import (
	"math"

	"github.com/milvus-io/milvus/pkg/v3/util/hardware"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const loonReaderAuto = -1

// The native pools are process-wide. A colocated QueryNode would inherit
// any DataNode defaults applied in a standalone process.
func isDedicatedDataNode() bool {
	return paramtable.GetRole() == typeutil.DataNodeRole
}

// ResolveLoonReaderThreadPoolSize returns the milvus-storage reader thread
// pool size to apply for common.storage.readerThreadPoolSize: an explicit
// value in [0, 1024] as is, and the automatic value (-1) as a per-CPU pool
// on a dedicated DataNode, 0 elsewhere.
func ResolveLoonReaderThreadPoolSize(params *paramtable.ComponentParam) (int64, error) {
	poolSize := params.CommonCfg.StorageReaderThreadPoolSize.GetAsInt64()
	if poolSize == loonReaderAuto {
		if !isDedicatedDataNode() {
			return 0, nil
		}
		coef, err := threadPoolCoefficient(&params.CommonCfg.DataNodeReaderThreadPoolCoefficient, nil)
		if err != nil {
			return 0, err
		}
		if coef == 0 {
			return 0, nil
		}
		threads := math.Max(1, coef*float64(hardware.GetCPUNum()))
		return int64(math.Min(threads, float64(maxStorageReaderThreadPoolSize))), nil
	}
	if poolSize < 0 || poolSize > maxStorageReaderThreadPoolSize {
		return 0, merr.WrapErrParameterInvalidMsg(
			"%s must be -1 (auto) or in [0, %d], got %d",
			params.CommonCfg.StorageReaderThreadPoolSize.Key, maxStorageReaderThreadPoolSize, poolSize)
	}
	return poolSize, nil
}

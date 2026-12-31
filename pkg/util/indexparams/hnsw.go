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

package indexparams

import (
	"strconv"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const PartitionKeyIsolationMinRowsKey = "partition_key_isolation_min_rows"

// ValidatePartitionKeyIsolationIndexParams checks the optional HNSW grouping threshold against stored collection properties.
func ValidatePartitionKeyIsolationIndexParams(params map[string]string, dataType schemapb.DataType, properties []*commonpb.KeyValuePair) error {
	value, supplied := params[PartitionKeyIsolationMinRowsKey]
	if !supplied {
		return nil
	}
	if params[common.IndexTypeKey] != "HNSW" {
		return merr.WrapErrParameterInvalidMsg("%s is only supported by HNSW", PartitionKeyIsolationMinRowsKey)
	}
	if !typeutil.IsDenseFloatVectorType(dataType) && !typeutil.IsBinaryVectorType(dataType) {
		return merr.WrapErrParameterInvalidMsg("%s does not support field type %s", PartitionKeyIsolationMinRowsKey, dataType)
	}
	rows, err := strconv.ParseInt(value, 10, 32)
	if err != nil || rows < 1 {
		return merr.WrapErrParameterInvalidMsg("%s must be an integer between 1 and 2147483647", PartitionKeyIsolationMinRowsKey)
	}
	isolation, err := common.IsPartitionKeyIsolationKvEnabled(properties...)
	if err != nil {
		return merr.WrapErrAsSysError(merr.Wrap(err, "invalid stored partition-key isolation property"))
	}
	if !isolation {
		return merr.WrapErrParameterInvalidMsg("%s requires partitionkey.isolation to be enabled", PartitionKeyIsolationMinRowsKey)
	}
	if !paramtable.Get().CommonCfg.EnableMaterializedView.GetAsBool() {
		return merr.Wrapf(merr.ErrServiceUnimplemented, "partition-key isolation indexing is disabled")
	}
	return nil
}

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

package clusterutil

import (
	"math"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// VectorScoreSampleCount returns the deterministic sample count for a segment of rows
// at the configured sample ratio in (0, 1].
func VectorScoreSampleCount(rows int64, ratio float64) (int64, error) {
	if rows < 0 || !(ratio > 0 && ratio <= 1) {
		return 0, merr.WrapErrParameterInvalidMsg("invalid score sample ratio %g or row count %d", ratio, rows)
	}
	if rows == 0 || ratio == 1 {
		return rows, nil
	}
	n := math.Ceil(float64(rows) * ratio)
	if n >= float64(rows) {
		return rows, nil
	}
	return int64(n), nil
}

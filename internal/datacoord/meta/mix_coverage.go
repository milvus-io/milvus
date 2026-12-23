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

package meta

import (
	"bytes"

	"github.com/milvus-io/milvus/internal/compaction/coverage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Read the reserved cursors even when additive deltas advanced the parents
// after dispatch. A legacy plan still owns its parents exclusively.
func mixOutputCursor(t *datapb.CompactionTask, result *datapb.CompactionPlanResult, parents []*SegmentInfo) (uint64, error) {
	c := t.GetCoverage()
	if c == nil {
		return MinSegmentTransformStart(parents), nil
	}
	if len(c.GetToken()) == 0 || !bytes.Equal(c.GetToken(), result.GetCoverageToken()) || t.GetPlanID() != result.GetPlanID() || len(parents) != len(c.GetStarts()) {
		return 0, merr.WrapErrDataIntegrityMsg("rewrite result does not match plan %d", t.GetPlanID())
	}
	starts := make([]uint64, 0, len(parents))
	for _, p := range parents {
		start := c.GetStarts()[p.GetID()]
		if start == 0 || start > p.GetTransformStartAfterTimetick() || p.GetInsertChannel() != t.GetChannel() || p.GetPartitionID() != t.GetPartitionID() {
			return 0, merr.WrapErrDataIntegrityMsg("changed rewrite input %d", p.GetID())
		}
		starts = append(starts, start)
	}
	return coverage.Output(starts, c.GetThrough()), nil
}

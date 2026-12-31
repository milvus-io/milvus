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

package compaction

import (
	"context"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/compaction/coverage"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// ComposeMixDeletes keeps all local deltas, including those beyond the pull
// boundary. Clip extra records before selecting the latest delete per key.
func ComposeMixDeletes(ctx context.Context, pkType schemapb.DataType, plan *datapb.CompactionPlan, input *datapb.CompactionSegmentBinlogs, opts ...storage.RwOption) (map[any]uint64, error) {
	local, err := ComposeDeleteFromDeltalogs(ctx, pkType, input, opts...)
	c := plan.GetCoverage()
	if err != nil || c == nil {
		return local, err
	}
	w := coverage.Window{After: c.GetStarts()[input.GetSegmentID()], Through: c.GetThrough()}
	if w.After == 0 || len(c.GetToken()) == 0 || len(c.GetL0Ids()) != len(plan.GetDeltaFactRefs()) {
		return nil, merr.WrapErrDataIntegrityMsg("incomplete delete coverage for input %d", input.GetSegmentID())
	}
	if w.Through <= w.After {
		return local, nil
	}
	for i, f := range plan.GetDeltaFactRefs() {
		if f.GetSegmentID() != c.GetL0Ids()[i] || f.GetLevel() != datapb.SegmentLevel_L0 || f.GetCollectionID() != input.GetCollectionID() || f.GetInsertChannel() != plan.GetChannel() || (f.GetPartitionID() != common.AllPartitionsID && f.GetPartitionID() != input.GetPartitionID()) {
			return nil, merr.WrapErrDataIntegrityMsg("unexpected delete source %d in plan %d", f.GetSegmentID(), plan.GetPlanID())
		}
		err := VisitDeleteBatches(ctx, pkType, []*datapb.CompactionSegmentBinlogs{f}, func(b *storage.DeleteBatch) error {
			mergeWindow(local, w, b)
			return nil
		}, opts...)
		if err != nil {
			return nil, err
		}
	}
	return local, nil
}

func mergeWindow(dst map[any]uint64, w coverage.Window, b *storage.DeleteBatch) {
	for i, ts := range b.Tss {
		if w.Contains(ts) {
			k := b.Pks[i].GetValue()
			dst[k] = max(dst[k], ts)
		}
	}
}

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

package task

import (
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Coverage tasks own immutable references. A later group publication can
// remove a target, but must never redirect that result to another segment.
func matchesL0Target(job *datapb.CompactionTask, s *meta.SegmentInfo) bool {
	if s == nil || !meta.IsSegmentHealthy(s) || !meta.IsFlushed(s) || s.GetIsImporting() || s.GetIsInvisible() || s.GetLevel() == datapb.SegmentLevel_L0 {
		return false
	}
	start := job.GetCoverage().GetStarts()[s.GetID()]
	return start > 0 && start < job.GetCoverage().GetThrough() && start == s.GetTransformStartAfterTimetick() && s.GetCollectionID() == job.GetCollectionID() && s.GetPartitionID() == job.GetPartitionID() && s.GetInsertChannel() == job.GetChannel()
}

// Each target commits independently. Replaying a partially saved task skips
// completed targets because the original start no longer matches.
func (t *L0CompactionTask) saveCoveredTargets(outputs []*datapb.CompactionSegment) error {
	job := t.GetTaskProto()
	c := job.GetCoverage()
	ctx := t.context()
	seen := make(map[int64]bool, len(outputs))
	for _, out := range outputs {
		id := out.GetSegmentID()
		if seen[id] || c.GetStarts()[id] == 0 {
			return merr.WrapErrDataIntegrityMsg("unexpected L0 coverage result for target %d", id)
		}
		seen[id] = true
	}
	defer t.meta.RecomputeCompactionDataView(ctx, job.GetCollectionID())
	for _, out := range outputs {
		id := out.GetSegmentID()
		s := t.meta.GetSegment(ctx, id)
		if !matchesL0Target(job, s) {
			continue
		}
		// Peek consults the live base under the writer lock, even when a
		// prepared manifest has already been installed on the private copy.
		guard := func(pack *meta.UpdateSegmentPack) bool {
			current := pack.Peek(id)
			if !matchesL0Target(job, current) || s.GetManifestPath() != current.GetManifestPath() || s.GetStorageVersion() != current.GetStorageVersion() {
				return pack.Fail(merr.WrapErrServiceUnavailableMsg("L0 target %d changed during commit", id))
			}
			return true
		}
		advance := meta.AdvanceL0TransformCursor(id, c.GetThrough())
		logs := out.GetDeltalogs()
		if len(logs) > 0 && s.GetStorageVersion() == storage.StorageV3 {
			commit, err := t.buildL0V3ManifestCommit(ctx, id, logs)
			if err != nil {
				return err
			}
			if commit == nil {
				continue
			}
			// Bind the cursor to the manifest mutation itself. A skipped or
			// dropped target cannot execute the cursor operator independently.
			ops := append([]meta.UpdateOperator{guard}, commit.CatalogMutation.Operators...)
			commit.CatalogMutation.Operators = append(ops, advance)
			if err := t.meta.CommitSegmentManifests(ctx, []meta.SegmentManifestCommit{*commit}); err != nil {
				return err
			}
			continue
		}
		ops := []meta.UpdateOperator{guard}
		if len(logs) > 0 {
			ops = append(ops, meta.AddL0DeltalogsOperator(id, logs))
		}
		if err := t.meta.UpdateSegmentsInfo(ctx, append(ops, advance)...); err != nil {
			return err
		}
	}
	return nil
}

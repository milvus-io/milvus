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
	"bytes"
	"context"
	"slices"

	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// The task record is the reservation. Index it on both reload and save, before
// exposing the task to the scheduler. Keep failed attempts through cleanup:
// Mix cleanup aborts unpublished output before recording cleaned.
func (m *CompactionTaskMeta) indexReservation(t *datapb.CompactionTask) {
	if t.GetCoverage() == nil || t.GetState() == datapb.CompactionTaskState_cleaned {
		delete(m.reservations, t.GetPlanID())
		return
	}
	if m.reservations == nil {
		m.reservations = make(map[int64]*datapb.CompactionTask)
	}
	m.reservations[t.GetPlanID()] = t
}

// RewriteBounds is called under the DataView collection lock. Never acquire
// a view reference while holding the task cache lock.
func (m *CompactionTaskMeta) RewriteBounds(_ context.Context, view *viewpb.DataViewOfCollection) (map[string]uint64, error) {
	bounds := make(map[string]uint64)
	m.RLock()
	defer m.RUnlock()
	for _, task := range m.reservations {
		if task.GetCollectionID() != view.GetCollectionId() || task.GetType() != datapb.CompactionType_MixCompaction {
			continue
		}
		starts := task.GetCoverage().GetStarts()
		if len(task.GetInputSegments()) == 0 || len(starts) != len(task.GetInputSegments()) {
			return nil, merr.WrapErrDataIntegrityMsg("missing reserved inputs for plan %d", task.GetPlanID())
		}
		ch := task.GetChannel()
		for _, id := range task.GetInputSegments() {
			start := starts[id]
			if start == 0 {
				return nil, merr.WrapErrDataIntegrityMsg("missing coverage for plan %d input %d", task.GetPlanID(), id)
			}
			if bounds[ch] == 0 || bounds[ch] > start {
				bounds[ch] = start
			}
		}
	}
	return bounds, nil
}

// PinsL0 reports shared file ownership separately from exclusive compaction
// claims. Callers must serialize the final retirement decision with admission.
func (m *CompactionTaskMeta) PinsL0(id int64) bool {
	m.RLock()
	defer m.RUnlock()
	for _, t := range m.reservations {
		if slices.Contains(t.GetCoverage().GetL0Ids(), id) {
			return true
		}
	}
	return false
}

// An older worker ignores the extra plan fields. Reject its success response
// before any cursor or output metadata can be updated.
func checkCoverageResult(t *datapb.CompactionTask, r *datapb.CompactionPlanResult) error {
	if c := t.GetCoverage(); c != nil && (t.GetPlanID() != r.GetPlanID() || len(c.GetToken()) == 0 || !bytes.Equal(c.GetToken(), r.GetCoverageToken())) {
		return merr.WrapErrDataIntegrityMsg("missing or stale delete coverage for plan %d", t.GetPlanID())
	}
	return nil
}

// HasReservations also guards the transition back to legacy admission.
func (m *CompactionTaskMeta) HasReservations(channel string) bool {
	if m == nil {
		return false
	}
	m.RLock()
	defer m.RUnlock()
	for _, t := range m.reservations {
		if t.GetChannel() == channel {
			return true
		}
	}
	return false
}

func (m *CompactionTaskMeta) HasLegacyWriter(channel string) bool {
	m.RLock()
	defer m.RUnlock()
	for _, tasks := range m.CompactionTasks {
		for _, t := range tasks {
			if t.GetChannel() == channel && t.GetState() != datapb.CompactionTaskState_cleaned && t.GetCoverage() == nil && (IsL0Compaction(t.GetType()) || t.GetType() == datapb.CompactionType_MixCompaction) {
				return true
			}
		}
	}
	return false
}

// OverlapPlans returns a snapshot so the scheduler never holds a task lock
// while consulting group state. A missed reservation only delays admission.
func (m *CompactionTaskMeta) OverlapPlans() map[int64]*datapb.CompactionTask {
	if m == nil {
		return nil
	}
	m.RLock()
	defer m.RUnlock()
	plans := make(map[int64]*datapb.CompactionTask)
	for id, t := range m.reservations {
		c := t.GetCoverage()
		if !c.GetAllowOverlap() || c.GetThrough() == 0 || len(c.GetToken()) == 0 || len(c.GetStarts()) == 0 {
			continue
		}
		switch t.GetType() {
		case datapb.CompactionType_MixCompaction, datapb.CompactionType_Level0DeleteCompaction:
			plans[id] = t
		}
	}
	return plans
}

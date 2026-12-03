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

package clusterplan

import (
	"cmp"
	"math"
	"slices"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// ProportionalRows rounds up a scope fraction. A nonempty fraction always
// yields at least one row, including when the scope is still empty.
func ProportionalRows(rows int64, ratio float64) (int64, error) {
	if rows < 0 || !(ratio > 0 && ratio <= 1) {
		return 0, merr.WrapErrParameterInvalidMsg("invalid cluster ratio %g or row count %d", ratio, rows)
	}
	if ratio == 1 {
		return max(1, rows), nil
	}
	return max(1, int64(math.Ceil(float64(rows)*ratio))), nil
}

type Segment struct {
	ID, Rows, Bytes int64
	Busy            bool
}
type Group struct {
	ID       int64
	Score    float64
	Segments []Segment
}
type Shuffle struct {
	Segments, Groups                      []int64
	Rows, RequiredBudget, RequiredOutputs int64
}

// OutputLimit bounds the logical fan-out before assignments are known. Every
// nonempty target group needs one writer; additional writers split on bytes
// or rows. The estimate can never exceed one physical segment per input row.
type OutputLimit struct{ Groups, BytesPerSegment, RowsPerSegment, MaxSegments int64 }

func (l OutputLimit) Estimate(rows, bytes int64) int64 {
	if rows <= 0 {
		return 0
	}
	n := min(rows, l.Groups)
	if l.RowsPerSegment > 0 {
		n += (rows - n) / l.RowsPerSegment
	}
	if bytes > 0 {
		n += min(rows-n, (bytes-1)/l.BytesPerSegment)
	}
	return n
}

// SelectShuffle admits complete L1 segments by age (allocator ID), then
// complete groups by increasing Score. Skipping a group never splits it.
func SelectShuffle(l1 []Segment, groups []Group, budget int64, threshold float64, maxInputs int) (Shuffle, error) {
	return selectShuffle(l1, groups, budget, threshold, maxInputs, nil)
}

func SelectShuffleWithOutputLimit(l1 []Segment, groups []Group, budget int64, threshold float64, maxInputs int, limit OutputLimit) (Shuffle, error) {
	if limit.Groups <= 0 || limit.BytesPerSegment <= 0 || limit.RowsPerSegment < 0 || limit.MaxSegments <= 0 {
		return Shuffle{}, merr.WrapErrParameterInvalidMsg("invalid Shuffle output capacity")
	}
	return selectShuffle(l1, groups, budget, threshold, maxInputs, &limit)
}

func selectShuffle(l1 []Segment, groups []Group, budget int64, threshold float64, maxInputs int, limit *OutputLimit) (Shuffle, error) {
	var plan Shuffle
	var bytes int64
	if budget <= 0 || maxInputs <= 0 || !(threshold >= 0 && threshold <= 1) {
		return plan, merr.WrapErrParameterInvalidMsg("invalid shuffle budget or score threshold")
	}
	l1 = slices.Clone(l1)
	slices.SortFunc(l1, func(a, b Segment) int { return cmp.Compare(a.ID, b.ID) })
	groups = slices.Clone(groups)
	slices.SortFunc(groups, func(a, b Group) int {
		if c := cmp.Compare(a.Score, b.Score); c != 0 {
			return c
		}
		return cmp.Compare(a.ID, b.ID)
	})
	seen := map[int64]bool{}
	admit := func(members []Segment) (bool, error) {
		var total, batchBytes int64
		var busy bool
		for _, s := range members {
			if s.ID <= 0 || s.Rows < 0 || s.Rows > math.MaxInt64-total || s.Bytes < 0 || s.Bytes > math.MaxInt64-batchBytes || seen[s.ID] {
				return false, merr.WrapErrDataIntegrityMsg("invalid shuffle segment %d", s.ID)
			}
			seen[s.ID] = true
			total += s.Rows
			batchBytes += s.Bytes
			busy = busy || s.Busy
		}
		if busy || len(members) == 0 {
			return false, nil
		}
		if total > budget && (plan.RequiredBudget == 0 || total < plan.RequiredBudget) {
			plan.RequiredBudget = total
		}
		if total > budget-plan.Rows || len(members) > maxInputs-len(plan.Segments) {
			return false, nil
		}
		if batchBytes > math.MaxInt64-bytes {
			return false, merr.WrapErrDataIntegrityMsg("Shuffle byte count overflow")
		}
		if limit != nil && limit.Estimate(plan.Rows+total, bytes+batchBytes) > limit.MaxSegments {
			single := limit.Estimate(total, batchBytes)
			if single > limit.MaxSegments && (plan.RequiredOutputs == 0 || single < plan.RequiredOutputs) {
				plan.RequiredOutputs = single
			}
			return false, nil
		}
		bytes += batchBytes
		plan.Rows += total
		for _, s := range members {
			plan.Segments = append(plan.Segments, s.ID)
		}
		return true, nil
	}
	for i := range l1 {
		if _, err := admit(l1[i : i+1]); err != nil {
			return Shuffle{}, err
		}
	}
	for _, g := range groups {
		if !(g.Score >= 0 && g.Score <= 1) {
			return Shuffle{}, merr.WrapErrDataIntegrityMsg("invalid score for group %d", g.ID)
		}
		if g.Score >= threshold {
			continue
		}
		ok, err := admit(g.Segments)
		if err != nil {
			return Shuffle{}, err
		}
		if ok {
			plan.Groups = append(plan.Groups, g.ID)
		}
	}
	return plan, nil
}

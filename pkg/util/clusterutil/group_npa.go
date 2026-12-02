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
	"cmp"
	"math"
	"slices"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type SegmentNPASample struct {
	SegmentID    int64
	PhysicalRows int64
	SampleRows   int64
	Hits         int64
}

func NPASampleCount(rows int64, ratio float64) (int64, error) {
	if rows < 0 || !(ratio > 0 && ratio <= 1) {
		return 0, merr.WrapErrParameterInvalidMsg("invalid NPA sample ratio %g or row count %d", ratio, rows)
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

// GroupNPAScore computes the population-weighted NPA across all nonempty members of a group.
func GroupNPAScore(members map[int64]int64, ratio float64, samples []SegmentNPASample) (float64, error) {
	samples = slices.Clone(samples)
	slices.SortFunc(samples, func(a, b SegmentNPASample) int { return cmp.Compare(a.SegmentID, b.SegmentID) })
	var totalRows int64
	for _, rows := range members {
		if rows < 0 || rows > math.MaxInt64-totalRows {
			return 0, merr.WrapErrDataIntegrityMsg("invalid NPA group physical rows")
		}
		totalRows += rows
	}
	if totalRows == 0 {
		return 0, merr.WrapErrDataIntegrityMsg("empty group has no NPA score")
	}
	var measured int64
	var weightedHits float64
	for i, c := range samples {
		rows, ok := members[c.SegmentID]
		if !ok || rows <= 0 || c.PhysicalRows != rows || (i > 0 && samples[i-1].SegmentID == c.SegmentID) {
			return 0, merr.WrapErrDataIntegrityMsg("unexpected NPA input segment %d", c.SegmentID)
		}
		if c.SampleRows <= 0 || c.Hits < 0 || c.Hits > c.SampleRows {
			return 0, merr.WrapErrDataIntegrityMsg("incomplete or invalid NPA sample in segment %d", c.SegmentID)
		}
		wantSample, err := NPASampleCount(rows, ratio)
		if err != nil {
			return 0, err
		}
		if c.SampleRows != wantSample && c.SampleRows != rows {
			return 0, merr.WrapErrDataIntegrityMsg("unexpected NPA sample count %d (expected %d) in segment %d", c.SampleRows, wantSample, c.SegmentID)
		}
		measured += rows
		weightedHits += float64(rows) * (float64(c.Hits) / float64(c.SampleRows))
	}
	if measured != totalRows {
		return 0, merr.WrapErrDataIntegrityMsg("missing NPA group members")
	}
	return weightedHits / float64(totalRows), nil
}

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
	"context"

	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
)

// HasPendingL0Updates includes reserved inputs. Turning off admission cannot
// make an already committed update safe for a DELETE-only worker.
func HasPendingL0Updates(ctx context.Context, m CompactionMeta, collection int64, channel string) bool {
	match := SegmentFilterFunc(func(s *SegmentInfo) bool {
		if s.GetCollectionID() != collection || s.GetLevel() != datapb.SegmentLevel_L0 || !IsSegmentHealthy(s) {
			return false
		}
		for _, field := range s.GetDeltalogs() {
			for _, file := range field.GetBinlogs() {
				if file.GetUpdateKeys() != 0 {
					return true
				}
			}
		}
		return false
	})
	if live, ok := m.(*Meta); ok {
		found := false
		live.Segments.RangeReused(func(*SegmentInfo) bool {
			found = true
			return false
		}, WithChannel(channel), match)
		return found
	}
	return len(m.SelectSegments(ctx, WithChannel(channel), match)) != 0
}

// AdvanceL0TransformCursor runs on the same private mutation pack as deltalogs
// and Manifest publication. Concurrent completions and callback replays cannot
// regress coverage. Unknown old coverage requires migration, not inference here.
func AdvanceL0TransformCursor(segmentID int64, through uint64) UpdateOperator {
	return func(pack *UpdateSegmentPack) bool {
		segment := pack.Get(segmentID)
		if segment == nil || !IsSegmentHealthy(segment) || segment.GetTransformStartAfterTimetick() == 0 || through <= segment.GetTransformStartAfterTimetick() {
			return false
		}
		segment.TransformStartAfterTimetick = through
		return true
	}
}

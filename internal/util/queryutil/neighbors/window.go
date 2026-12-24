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

// Package neighbors maps ordered query candidates to per-anchor context windows.
package neighbors

import "github.com/milvus-io/milvus/pkg/v3/util/merr"

// Position identifies a row in the caller's grouped candidate buffers.
type Position struct {
	Group int
	Row   int
}

// Window contains half-open row ranges [Start, Anchor.Row) and
// [Anchor.Row+1, End) within Anchor.Group. Ignore the offsets when Found is false.
type Window struct {
	Found  bool
	Anchor Position
	Start  int
	End    int
}

// Locate returns one window per requested primary key in input order.
// Each group must contain a complete neighborhood in final sort order,
// including the primary-key tie breaker. The caller must apply scope, snapshot
// visibility and version resolution before calling Locate. A hit-only filter
// must not remove eligible neighbors.
//
// Only anchor positions are indexed. Overlapping windows share the original
// rows without copying them. Time is O(rows + anchors), space O(anchors).
func Locate[ID ~int64 | ~string](groups [][]ID, anchors []ID, before, after int) ([]Window, error) {
	if before < 0 || after < 0 {
		return nil, merr.WrapErrParameterInvalidMsg("neighbor counts must be non-negative")
	}
	out := make([]Window, len(anchors))
	if len(anchors) == 0 {
		return out, nil
	}
	windows := make(map[ID]Window, len(anchors))
	for _, id := range anchors {
		windows[id] = Window{}
	}
	for g, group := range groups {
		for i, id := range group {
			prev, requested := windows[id]
			if !requested {
				continue
			}
			if prev.Found {
				return nil, merr.WrapErrParameterInvalidMsg("ambiguous visible anchor primary key")
			}
			windows[id] = Window{
				Found:  true,
				Anchor: Position{Group: g, Row: i},
				Start:  max(0, i-before),
				// Clamp before adding to avoid overflowing a large radius.
				End: i + 1 + min(after, len(group)-i-1),
			}
		}
	}
	for i, id := range anchors {
		out[i] = windows[id]
	}
	return out, nil
}

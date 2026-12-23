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

// Package coverage computes the continuous delete prefix for a compaction.
package coverage

// File describes one immutable L0 segment. Both timestamps are inclusive.
type File struct {
	ID, Partition int64
	First, Last   uint64
}

// Window lists the L0 inputs for (After, Through]. Files are only a coarse
// filter. Consumers must still apply Contains before deduplicating by key.
type Window struct {
	After, Through uint64
	IDs            []int64
}

func (w Window) Contains(ts uint64) bool { return w.After < ts && ts <= w.Through }

// Select requires the caller to capture the materialization certificate
// before enumerating all live files, including those in use by other jobs.
// Reject a whole plan on unknown coverage rather than skipping a gap.
func Select(after, through, materialized uint64, partition, all int64, files []File) (Window, bool) {
	if after == 0 || through == 0 || through > materialized {
		return Window{}, false
	}
	w := Window{After: after, Through: through}
	if after >= through {
		return w, true
	}
	for _, f := range files {
		if f.Partition != partition && f.Partition != all {
			continue
		}
		if f.ID <= 0 || f.First == 0 || f.Last < f.First {
			return Window{}, false
		}
		if f.Last > after && f.First <= through {
			w.IDs = append(w.IDs, f.ID)
		}
	}
	return w, true
}

// Output returns a safe cursor for every output of a many-to-many rewrite.
// through is zero for a rewrite with no extra pull. Call only after all
// selected intervals have been read successfully.
func Output(starts []uint64, through uint64) uint64 {
	if len(starts) == 0 {
		return 0
	}
	b := starts[0]
	for _, start := range starts {
		b = min(b, start)
	}
	if b == 0 {
		return 0
	}
	return max(b, through)
}

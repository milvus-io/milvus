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
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

func TestEntityFilterBoundaryAndCounters(t *testing.T) {
	now := time.Unix(1700000000, 0)
	ts := tsoutil.ComposeTSByTime(now)
	old := tsoutil.ComposeTSByTime(now.Add(-time.Hour))
	for _, c := range []struct {
		pk               int
		ts, commit       uint64
		expire           int64
		deleted, expired int
	}{
		{1, old, 0, 0, 1, 0}, {1, old, ts, -1, 0, 0}, {1, ts, 0, -1, 0, 0}, {2, old, 0, -1, 0, 1}, {2, ts, 0, now.UnixMicro(), 0, 1}, {2, ts, 0, now.UnixMicro() + 1, 0, 0},
	} {
		f := NewEntityFilter(map[any]uint64{1: ts}, int64(time.Minute), now, c.commit)
		for range 5 {
			require.Equal(t, c.deleted+c.expired > 0, f.WouldFilter(c.pk, c.ts, c.expire))
		}
		require.Zero(t, f.GetExpiredCount())
		require.Zero(t, f.GetDeletedCount())
		require.Equal(t, c.deleted+c.expired > 0, f.Filtered(c.pk, c.ts, c.expire))
		require.Equal(t, c.deleted, f.GetDeletedCount())
		require.Equal(t, c.expired, f.GetExpiredCount())
	}
}

func TestEntityFilterConcurrentVisibility(t *testing.T) {
	now := time.Unix(1700000000, 0)
	ts := tsoutil.ComposeTSByTime(now)
	filter := NewEntityFilter(map[any]uint64{1: ts}, 0, now, 0)
	const n = 10000
	done := make(chan bool)
	go func() {
		ok := true
		for range n {
			ok = ok && filter.WouldFilter(1, ts-1, -1) && filter.WouldFilter(2, ts, now.UnixMicro()) && !filter.WouldFilter(1, ts, -1)
		}
		done <- ok
	}()
	correct := true
	for range n {
		correct = correct && filter.Filtered(1, ts-1, -1) && filter.Filtered(2, ts, now.UnixMicro()) && !filter.Filtered(1, ts, -1)
	}
	require.True(t, <-done)
	require.True(t, correct)
	require.Equal(t, n, filter.GetDeletedCount())
	require.Equal(t, n, filter.GetExpiredCount())
}

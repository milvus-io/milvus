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
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSegmentChangeNotificationsCoalesceWithoutDroppingIDs(t *testing.T) {
	m := &Meta{}
	var wg sync.WaitGroup
	for worker := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for id := range 2048 {
				m.groupNotifications.add(int64(worker*2048 + id))
				m.groupNotifications.add(int64(worker*2048 + id))
				m.NotifySegmentChangeGroups(int64(worker + 1))
			}
		}()
	}
	wg.Wait()
	select {
	case <-m.SegmentChangeNotifications():
	default:
		t.Fatal("missing wakeup")
	}
	notice := m.TakeSegmentChangeNotifications()
	require.Len(t, notice.GroupIDs, 8*2048)
	require.Len(t, notice.CollectionIDs, 8)
	require.Empty(t, m.TakeSegmentChangeNotifications().GroupIDs)
	m.groupNotifications.add(42)
	select {
	case <-m.SegmentChangeNotifications():
	default:
		t.Fatal("missing subsequent wakeup")
	}
	require.Equal(t, []int64{42}, m.TakeSegmentChangeNotifications().GroupIDs)
}

func TestSegmentChangeNotificationsJoinCollectionReadiness(t *testing.T) {
	m := &Meta{}
	// Index/stats/manifest finish calls this even when no DataView manager exists.
	m.RecomputeDataView(t.Context(), 10)
	require.Equal(t, []int64{10}, m.TakeSegmentChangeNotifications().CollectionIDs)
	other := &Meta{}
	notice := other.TakeSegmentChangeNotifications()
	require.Empty(t, notice.GroupIDs, "notifications cannot leak across coordinator instances")
	require.Empty(t, notice.CollectionIDs)
}

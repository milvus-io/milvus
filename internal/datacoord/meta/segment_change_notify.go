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

import "sync"

// Notifications are hints about committed state, scoped to this Meta instance.
// A buffered wakeup coalesces bursts; IDs stay in the set until drained, so a
// full wakeup channel never loses a group's notification. No caller waits for
// the inspector or calls it while holding metadata locks.
type groupNotificationQueue struct {
	once        sync.Once
	mu          sync.Mutex
	pending     map[int64]struct{}
	collections map[int64]struct{}
	wake        chan struct{}
}

func (q *groupNotificationQueue) init() {
	q.once.Do(func() {
		q.pending = make(map[int64]struct{})
		q.collections = make(map[int64]struct{})
		q.wake = make(chan struct{}, 1)
	})
}

func (q *groupNotificationQueue) add(id int64) {
	q.init()
	q.mu.Lock()
	q.pending[id] = struct{}{}
	q.mu.Unlock()
	select {
	case q.wake <- struct{}{}:
	default:
	}
}

// NotifySegmentChangeGroup asks the inspector to reread a durable group.
func (m *Meta) NotifySegmentChangeGroup(groupID int64) {
	m.groupNotifications.add(groupID)
}

func (m *Meta) SegmentChangeNotifications() <-chan struct{} {
	m.groupNotifications.init()
	return m.groupNotifications.wake
}

type SegmentChangeNotification struct {
	GroupIDs      []int64
	CollectionIDs []int64
}

func (m *Meta) TakeSegmentChangeNotifications() SegmentChangeNotification {
	q := &m.groupNotifications
	q.init()
	q.mu.Lock()
	defer q.mu.Unlock()
	ids := make([]int64, 0, len(q.pending))
	for id := range q.pending {
		ids = append(ids, id)
	}
	collections := make([]int64, 0, len(q.collections))
	for id := range q.collections {
		collections = append(collections, id)
	}
	q.pending = make(map[int64]struct{})
	q.collections = make(map[int64]struct{})
	return SegmentChangeNotification{GroupIDs: ids, CollectionIDs: collections}
}

// NotifySegmentChangeGroups joins index, stats, schema and manifest completion
// notifications to the groups that own this collection's unpublished outputs.
// The consumer re-reads state; this never certifies readiness by itself.
func (m *Meta) NotifySegmentChangeGroups(collectionID int64) {
	if collectionID <= 0 {
		return
	}
	q := &m.groupNotifications
	q.init()
	q.mu.Lock()
	q.collections[collectionID] = struct{}{}
	q.mu.Unlock()
	select {
	case q.wake <- struct{}{}:
	default:
	}
}

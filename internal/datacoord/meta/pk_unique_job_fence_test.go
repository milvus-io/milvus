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
	"testing"

	"github.com/stretchr/testify/assert"
)

type stubCompactionProtection struct {
	blocked map[int64]bool
}

func (s stubCompactionProtection) IsSegmentCompactionProtected(int64) bool { return false }
func (s stubCompactionProtection) IsCollectionCompactionBlocked(collectionID int64) bool {
	return s.blocked[collectionID]
}

type stubPKUniqueJobFence struct {
	blocked   map[int64]bool
	ttlPaused map[int64]bool
}

func (s stubPKUniqueJobFence) IsCollectionCompactionBlocked(collectionID int64) bool {
	return s.blocked[collectionID]
}

func (s stubPKUniqueJobFence) IsCollectionTTLCompactionPaused(collectionID int64) bool {
	return s.ttlPaused[collectionID]
}

func TestMeta_PKUniqueJobFenceSplit(t *testing.T) {
	const (
		snapshotColl  int64 = 100
		uniqueJobColl int64 = 200
		bothColl      int64 = 300
		freeColl      int64 = 400
	)

	m := &Meta{}
	// Zero state: neither protection nor fence installed.
	assert.False(t, m.IsSnapshotCompactionBlocked(snapshotColl))
	assert.False(t, m.IsPKUniqueJobCompactionBlocked(uniqueJobColl))
	assert.False(t, m.IsCollectionCompactionBlocked(bothColl))
	assert.False(t, m.IsCollectionTTLCompactionPaused(uniqueJobColl))

	// Snapshot protection only.
	m.CompactionProtection = stubCompactionProtection{
		blocked: map[int64]bool{snapshotColl: true, bothColl: true},
	}
	assert.True(t, m.IsSnapshotCompactionBlocked(snapshotColl))
	assert.False(t, m.IsPKUniqueJobCompactionBlocked(snapshotColl))
	assert.True(t, m.IsCollectionCompactionBlocked(snapshotColl))
	assert.False(t, m.IsCollectionTTLCompactionPaused(snapshotColl))

	// Add PKUniqueJobFence.
	m.SetPKUniqueJobFence(stubPKUniqueJobFence{
		blocked:   map[int64]bool{uniqueJobColl: true, bothColl: true},
		ttlPaused: map[int64]bool{uniqueJobColl: true, bothColl: true},
	})
	assert.True(t, m.IsSnapshotCompactionBlocked(snapshotColl))
	assert.False(t, m.IsPKUniqueJobCompactionBlocked(snapshotColl))
	assert.True(t, m.IsCollectionCompactionBlocked(snapshotColl))
	assert.False(t, m.IsCollectionTTLCompactionPaused(snapshotColl))

	assert.False(t, m.IsSnapshotCompactionBlocked(uniqueJobColl))
	assert.True(t, m.IsPKUniqueJobCompactionBlocked(uniqueJobColl))
	assert.True(t, m.IsCollectionCompactionBlocked(uniqueJobColl))
	assert.True(t, m.IsCollectionTTLCompactionPaused(uniqueJobColl))

	assert.True(t, m.IsSnapshotCompactionBlocked(bothColl))
	assert.True(t, m.IsPKUniqueJobCompactionBlocked(bothColl))
	assert.True(t, m.IsCollectionCompactionBlocked(bothColl))
	assert.True(t, m.IsCollectionTTLCompactionPaused(bothColl))

	assert.False(t, m.IsSnapshotCompactionBlocked(freeColl))
	assert.False(t, m.IsPKUniqueJobCompactionBlocked(freeColl))
	assert.False(t, m.IsCollectionCompactionBlocked(freeColl))
	assert.False(t, m.IsCollectionTTLCompactionPaused(freeColl))

	// Clearing fence with nil must not panic and leaves snapshot protection intact.
	m.SetPKUniqueJobFence(nil)
	assert.True(t, m.IsSnapshotCompactionBlocked(bothColl))
	assert.False(t, m.IsPKUniqueJobCompactionBlocked(bothColl))
	assert.True(t, m.IsCollectionCompactionBlocked(bothColl))
	assert.False(t, m.IsCollectionTTLCompactionPaused(bothColl))
	assert.False(t, m.IsCollectionCompactionBlocked(uniqueJobColl))
}

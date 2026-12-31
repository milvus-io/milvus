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

package uniquejob

import (
	"context"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/proto/pkindexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type memMetaKV struct {
	mu          sync.RWMutex
	root        string
	data        map[string]string
	maxTxnOps   int
	saveErr     error
	multiErr    error
	loadErr     error
	multiSaves  int
	multiRemove int
}

func newMemMetaKV() *memMetaKV {
	return &memMetaKV{
		root:      "by-dev/meta/",
		data:      make(map[string]string),
		maxTxnOps: 128,
	}
}

func (m *memMetaKV) Save(_ context.Context, key, value string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.saveErr != nil {
		return m.saveErr
	}
	m.data[key] = value
	return nil
}

func (m *memMetaKV) MultiSave(_ context.Context, kvs map[string]string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.multiErr != nil {
		return m.multiErr
	}
	m.multiSaves++
	for k, v := range kvs {
		m.data[k] = v
	}
	return nil
}

func (m *memMetaKV) MultiRemove(_ context.Context, keys []string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.multiRemove++
	for _, k := range keys {
		delete(m.data, k)
	}
	return nil
}

func (m *memMetaKV) LoadWithPrefix(_ context.Context, prefix string) ([]string, []string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.loadErr != nil {
		return nil, nil, m.loadErr
	}
	var keys []string
	for k := range m.data {
		if strings.HasPrefix(k, prefix) {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	fullKeys := make([]string, len(keys))
	vals := make([]string, len(keys))
	for i, k := range keys {
		fullKeys[i] = m.root + k
		vals[i] = m.data[k]
	}
	return fullKeys, vals, nil
}

func (m *memMetaKV) GetPath(key string) string { return m.root + key }

func (m *memMetaKV) MaxTxnOps() int { return m.maxTxnOps }

func TestMetaStore_CRUDReloadAndFence(t *testing.T) {
	ctx := context.Background()
	kv := newMemMetaKV()
	kv.maxTxnOps = 2 // exercise chunked MultiSave / MultiRemove

	now := time.Unix(1_700_000_000, 0)
	ms := NewMeta(kv, func() time.Duration { return time.Hour }).(*metaStore)
	ms.now = func() time.Time { return now }

	job := &pkindexpb.PKUniqueJobMeta{
		JobId:        100,
		Mode:         pkindexpb.PKJobMode_PK_JOB_MODE_BACKFILL,
		State:        pkindexpb.PKJobState_PK_JOB_STATE_PENDING,
		CollectionId: 10,
		IndexId:      100,
		IndexName:    "pk_idx",
		FieldId:      101,
	}
	require.NoError(t, ms.CreateJob(ctx, job))
	// Idempotent second create does not overwrite state.
	job.State = pkindexpb.PKJobState_PK_JOB_STATE_SCANNING
	require.NoError(t, ms.CreateJob(ctx, job))
	got := ms.GetJob(100)
	require.NotNil(t, got)
	assert.Equal(t, pkindexpb.PKJobState_PK_JOB_STATE_PENDING, got.GetState())
	// Deep-clone isolation: mutating returned copy does not mutate catalog.
	got.State = pkindexpb.PKJobState_PK_JOB_STATE_FAILED
	assert.Equal(t, pkindexpb.PKJobState_PK_JOB_STATE_PENDING, ms.GetJob(100).GetState())

	// Active fence checks.
	activeID, ok := ms.HasActiveJob(10)
	assert.True(t, ok)
	assert.Equal(t, int64(100), activeID)
	assert.True(t, ms.IsCompactionBlocked(10))
	assert.True(t, ms.IsCollectionCompactionBlocked(10))
	assert.True(t, ms.IsCollectionTTLCompactionPaused(10))
	alive, err := ms.JobAlive(ctx, 100)
	require.NoError(t, err)
	assert.True(t, alive)

	// Chunked SaveTasks across 3 tasks with maxTxnOps=2.
	tasks := []*pkindexpb.PKTaskMeta{
		{LogicalId: ScanLogicalID("vc0", 0), JobId: 100, Vchannel: "vc0", Kind: pkindexpb.PKTaskKind_PK_TASK_KIND_SCAN_SORT, AttemptTaskId: 1, RunId: 1, State: pkindexpb.PKTaskState_PK_TASK_STATE_INIT},
		{LogicalId: ScanLogicalID("vc0", 1), JobId: 100, Vchannel: "vc0", Kind: pkindexpb.PKTaskKind_PK_TASK_KIND_SCAN_SORT, AttemptTaskId: 2, RunId: 1, State: pkindexpb.PKTaskState_PK_TASK_STATE_INIT},
		{LogicalId: ScanLogicalID("vc1", 0), JobId: 100, Vchannel: "vc1", Kind: pkindexpb.PKTaskKind_PK_TASK_KIND_SCAN_SORT, AttemptTaskId: 3, RunId: 1, State: pkindexpb.PKTaskState_PK_TASK_STATE_INIT},
	}
	require.NoError(t, ms.SaveTasks(ctx, tasks...))
	assert.Equal(t, 2, kv.multiSaves)
	assert.Len(t, ms.ListTasks(100, ""), 3)
	assert.Len(t, ms.ListTasks(100, "vc0"), 2)
	assert.Len(t, ms.ListTasks(100, "vc1"), 1)

	// Reload into a fresh metaStore and confirm full state + fence preservation.
	reloaded := NewMeta(kv, func() time.Duration { return time.Hour }).(*metaStore)
	reloaded.now = func() time.Time { return now }
	require.NoError(t, reloaded.Reload(ctx))
	assert.True(t, reloaded.IsCompactionBlocked(10))
	assert.Len(t, reloaded.ListJobs(), 1)
	assert.Len(t, reloaded.ListTasks(100, ""), 3)

	// Transition to FAILED -> fence releases, LatestFailedBackfill returns it.
	failedJob := reloaded.GetJob(100)
	failedJob.State = pkindexpb.PKJobState_PK_JOB_STATE_FAILED
	failedJob.FailCode = merr.Code(merr.ErrDuplicatePrimaryKey)
	failedJob.FailReason = "duplicate pk"
	require.NoError(t, reloaded.SaveJob(ctx, failedJob))

	assert.False(t, reloaded.IsCompactionBlocked(10))
	assert.False(t, reloaded.IsCollectionTTLCompactionPaused(10))
	alive, err = reloaded.JobAlive(ctx, 100)
	require.NoError(t, err)
	assert.False(t, alive)

	latest := reloaded.LatestFailedBackfill(10, "pk_idx")
	require.NotNil(t, latest)
	assert.Equal(t, merr.Code(merr.ErrDuplicatePrimaryKey), latest.GetFailCode())
	assert.Equal(t, "duplicate pk", latest.GetFailReason())

	// Past FailedJobRetainTTL -> no longer exposed.
	now = now.Add(2 * time.Hour)
	assert.Nil(t, reloaded.LatestFailedBackfill(10, "pk_idx"))

	// Back inside TTL, a newer job for the same indexName suppresses the old failure.
	now = time.Unix(1_700_000_000, 0).Add(10 * time.Minute)
	require.NotNil(t, reloaded.LatestFailedBackfill(10, "pk_idx"))
	require.NoError(t, reloaded.CreateJob(ctx, &pkindexpb.PKUniqueJobMeta{
		JobId:        101,
		Mode:         pkindexpb.PKJobMode_PK_JOB_MODE_BACKFILL,
		State:        pkindexpb.PKJobState_PK_JOB_STATE_PENDING,
		CollectionId: 10,
		IndexId:      101,
		IndexName:    "pk_idx",
	}))
	assert.Nil(t, reloaded.LatestFailedBackfill(10, "pk_idx"))

	// DeleteJobAndTasks removes job and all tasks in chunked batches.
	require.NoError(t, reloaded.DeleteJobAndTasks(ctx, 100))
	assert.Nil(t, reloaded.GetJob(100))
	assert.Empty(t, reloaded.ListTasks(100, ""))

	// Cancellation via DropIndex (ErrIndexNotFound) or DropCollection
	// (ErrCollectionNotFound) is never exposed by LatestFailedBackfill.
	require.NoError(t, reloaded.CreateJob(ctx, &pkindexpb.PKUniqueJobMeta{
		JobId:        102,
		Mode:         pkindexpb.PKJobMode_PK_JOB_MODE_BACKFILL,
		State:        pkindexpb.PKJobState_PK_JOB_STATE_FAILED,
		CollectionId: 10,
		IndexId:      102,
		IndexName:    "pk_canceled",
		FailCode:     merr.Code(merr.ErrIndexNotFound),
		FailReason:   "index dropped",
	}))
	assert.Nil(t, reloaded.LatestFailedBackfill(10, "pk_canceled"))
}

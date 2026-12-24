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

package stats

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
)

// pagedStatsTaskCatalog is a paged GenericCatalog over stats task IDs.
type pagedStatsTaskCatalog struct {
	metastore.GenericCatalog

	mu             sync.Mutex
	tasks          map[string]*indexpb.StatsTask
	listLimits     []int
	updateBatches  [][]metastore.UpdateAction
	updateStarted  chan struct{}
	releaseUpdates chan struct{}
	startedOnce    sync.Once
}

func newPagedStatsTaskCatalog(tasks ...*indexpb.StatsTask) *pagedStatsTaskCatalog {
	c := &pagedStatsTaskCatalog{tasks: make(map[string]*indexpb.StatsTask, len(tasks))}
	for _, task := range tasks {
		c.tasks[statsTaskKey(task.GetTaskID())] = task
	}
	return c
}

func statsTaskKey(taskID int64) string {
	return strconv.FormatInt(taskID, 10)
}

func (c *pagedStatsTaskCatalog) List(ctx context.Context, t *metastore.ModelType, coordinate []string, opts metastore.ListOptions) (metastore.ListResult, error) {
	if t != metastore.StatsTaskType {
		return metastore.ListResult{}, fmt.Errorf("unexpected list type %v", t)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.listLimits = append(c.listLimits, opts.Limit)
	keys := make([]string, 0, len(c.tasks))
	for key := range c.tasks {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	var res metastore.ListResult
	last := ""
	for _, key := range keys {
		if key <= opts.After {
			continue
		}
		if opts.Limit > 0 && len(res.Values) >= opts.Limit {
			res.Next = last
			break
		}
		res.Values = append(res.Values, c.tasks[key])
		last = key
	}
	return res, nil
}

func (c *pagedStatsTaskCatalog) Update(ctx context.Context, actions ...metastore.UpdateAction) error {
	batch := append([]metastore.UpdateAction(nil), actions...)
	c.mu.Lock()
	c.updateBatches = append(c.updateBatches, batch)
	started, release := c.updateStarted, c.releaseUpdates
	c.mu.Unlock()
	if started != nil {
		c.startedOnce.Do(func() { close(started) })
		<-release
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, action := range batch {
		task, ok := action.Entry.(*indexpb.StatsTask)
		if !ok || action.Type != metastore.ActionDelete {
			return fmt.Errorf("unexpected update action %v", action)
		}
		delete(c.tasks, statsTaskKey(task.GetTaskID()))
	}
	return nil
}

func (c *pagedStatsTaskCatalog) snapshot() (listLimits []int, batches [][]metastore.UpdateAction, remaining []*indexpb.StatsTask) {
	c.mu.Lock()
	defer c.mu.Unlock()
	listLimits = append([]int(nil), c.listLimits...)
	batches = make([][]metastore.UpdateAction, len(c.updateBatches))
	for i, batch := range c.updateBatches {
		batches[i] = append([]metastore.UpdateAction(nil), batch...)
	}
	for _, task := range c.tasks {
		remaining = append(remaining, task)
	}
	return listLimits, batches, remaining
}

const (
	testStatsTaskPageSize        = 1000
	testStatsTaskDeleteBatchSize = 64
)

func TestStatsTaskMetaLegacySortCleanupIsPagedAndBatched(t *testing.T) {
	legacyCount := 3*testStatsTaskPageSize + 7
	tasks := make([]*indexpb.StatsTask, 0, legacyCount+2)
	for id := 1; id <= legacyCount; id++ {
		tasks = append(tasks, &indexpb.StatsTask{
			TaskID:     int64(id),
			SegmentID:  int64(id),
			SubJobType: indexpb.StatsSubJob_Sort,
		})
	}
	firstActive := int64(legacyCount + 1)
	secondActive := int64(legacyCount + 2)
	tasks = append(tasks,
		&indexpb.StatsTask{TaskID: firstActive, SegmentID: 9001, SubJobType: indexpb.StatsSubJob_TextIndexJob},
		&indexpb.StatsTask{TaskID: secondActive, SegmentID: 9002, SubJobType: indexpb.StatsSubJob_BM25Job},
	)
	catalog := newPagedStatsTaskCatalog(tasks...)

	meta, err := NewStatsTaskMeta(context.Background(), catalog)
	require.NoError(t, err)
	require.Len(t, meta.GetAllTasks(), 2)
	require.Nil(t, meta.GetStatsTask(1))
	require.NotNil(t, meta.GetStatsTask(firstActive))
	require.NotNil(t, meta.GetStatsTask(secondActive))

	listLimits, batches, remaining := catalog.snapshot()
	require.NotEmpty(t, listLimits)
	for _, limit := range listLimits {
		require.Greater(t, limit, 0, "startup must page legacy stats tasks instead of listing all in memory")
		require.LessOrEqual(t, limit, testStatsTaskPageSize)
	}
	require.Empty(t, batches, "startup must not delete legacy sort tasks synchronously")
	require.Len(t, remaining, legacyCount+2)

	started := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	defer unblock()
	catalog.mu.Lock()
	catalog.updateStarted = started
	catalog.releaseUpdates = release
	catalog.mu.Unlock()

	var wg sync.WaitGroup
	startReturned := make(chan struct{})
	go func() {
		meta.StartCleanupDeprecatedSortTasks(context.Background(), &wg)
		close(startReturned)
	}()
	select {
	case <-startReturned:
	case <-time.After(5 * time.Second):
		t.Fatal("StartCleanupDeprecatedSortTasks blocked on legacy sort task deletion")
	}
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("deprecated sort task cleanup did not start")
	}
	unblock()
	wg.Wait()

	_, batches, remaining = catalog.snapshot()
	require.Len(t, remaining, 2, "cleanup must remove only legacy sort tasks")
	remainingIDs := map[int64]bool{}
	for _, task := range remaining {
		remainingIDs[task.GetTaskID()] = true
	}
	require.True(t, remainingIDs[firstActive])
	require.True(t, remainingIDs[secondActive])

	totalDeleted := 0
	maxBatch := 0
	for _, batch := range batches {
		require.NotEmpty(t, batch)
		require.LessOrEqual(t, len(batch), testStatsTaskDeleteBatchSize)
		if len(batch) > maxBatch {
			maxBatch = len(batch)
		}
		for _, action := range batch {
			task, ok := action.Entry.(*indexpb.StatsTask)
			require.True(t, ok)
			require.Equal(t, metastore.ActionDelete, action.Type)
			require.LessOrEqual(t, task.GetTaskID(), int64(legacyCount))
			totalDeleted++
		}
	}
	require.Equal(t, legacyCount, totalDeleted)
	require.Greater(t, maxBatch, 1, "cleanup must delete legacy sort tasks in batches")
}

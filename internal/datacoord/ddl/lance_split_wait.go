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

package ddl

import (
	"context"
	"sync"
	"time"
)

// The broadcaster serializes callbacks per collection, but different jobs
// can wait concurrently. Keep timing local to this DataCoord's lifetime.
type lanceSplitWaits struct {
	mu    sync.Mutex
	byJob map[int64]*lanceSplitWait
}

type lanceSplitWait struct {
	started  time.Time
	nextWarn time.Time
	stop     func() bool
}

// observe measures one wait across retries. Rate-limit per job so a slow
// dataset cannot suppress the warning for another collection.
func (w *lanceSplitWaits) observe(ctx context.Context, jobID int64, waiting bool) (time.Duration, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	wait := w.byJob[jobID]
	if !waiting {
		if wait != nil {
			delete(w.byJob, jobID)
			wait.stop()
		}
		return 0, false
	}
	now := time.Now()
	if wait == nil {
		if w.byJob == nil {
			w.byJob = make(map[int64]*lanceSplitWait)
		}
		wait = &lanceSplitWait{started: now, nextWarn: now.Add(time.Minute)}
		w.byJob[jobID] = wait
		// Shutdown may cancel the retry loop without a final callback.
		wait.stop = context.AfterFunc(ctx, func() {
			w.mu.Lock()
			defer w.mu.Unlock()
			if w.byJob[jobID] == wait {
				delete(w.byJob, jobID)
			}
		})
	}
	if now.Before(wait.nextWarn) {
		return 0, false
	}
	wait.nextWarn = now.Add(time.Minute)
	return now.Sub(wait.started), true
}

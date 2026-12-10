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

package bulkimport

import (
	"context"
	"sync"

	"github.com/milvus-io/milvus/internal/util/importutilv2"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

// maxPreparations is a fixed small bound, so a backlog does not create one
// goroutine and source client per Pending job.
const maxPreparations = 4

// needsPreparation reports whether DataCoord must read the source of the job to
// learn its import files before it creates tasks.
func needsPreparation(job ImportJob) bool {
	return job != nil && job.GetState() == internalpb.ImportJobState_Pending &&
		(importutilv2.IsSnapshotPreparation(job.GetFiles()) || importutilv2.IsLanceUnsplit(job.GetFiles(), job.GetOptions()))
}

// preparer reads the sources of Pending jobs in the background, so that a slow or
// unreachable source holds up neither the state machine nor the jobs of other
// formats. A preparation owns no worker tasks until its complete plan is durable.
type preparer struct {
	mu      sync.Mutex
	running map[int64]context.CancelFunc
	wg      sync.WaitGroup
	closed  bool
}

// start runs prepare for the job, unless it already runs or there is no room; the
// next checker tick then tries again. The context prepare gets ends with ctx, at
// the job's timeout, and when the job no longer needs the preparation.
//
// The caller's copy of the job can be older than the plan its last preparation
// published, so prepare must check needsPreparation when it publishes one.
func (p *preparer) start(ctx context.Context, job ImportJob, prepare func(context.Context, ImportJob)) {
	p.mu.Lock()
	defer p.mu.Unlock()
	jobID := job.GetJobID()
	if p.closed || p.running[jobID] != nil || len(p.running) >= maxPreparations {
		return
	}
	var cancel context.CancelFunc
	if job.GetTimeoutTs() != 0 {
		deadline, _ := tsoutil.ParseTS(job.GetTimeoutTs())
		ctx, cancel = context.WithDeadline(ctx, deadline)
	} else {
		ctx, cancel = context.WithCancel(ctx)
	}
	if p.running == nil {
		p.running = make(map[int64]context.CancelFunc)
	}
	p.running[jobID] = cancel
	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		defer func() {
			cancel()
			p.mu.Lock()
			delete(p.running, jobID)
			p.mu.Unlock()
		}()
		prepare(ctx, job)
	}()
}

// cancelInactive is called each checker tick, including for jobs whose channels
// are not ready. A terminal job must not keep doing I/O.
func (p *preparer) cancelInactive(ctx context.Context, importMeta ImportMeta) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for id, cancel := range p.running {
		if !needsPreparation(importMeta.GetJob(ctx, id)) {
			cancel()
		}
	}
}

// close stops all preparations and waits for them, so that none publishes a plan
// after leadership loss or shutdown.
func (p *preparer) close() {
	p.mu.Lock()
	p.closed = true
	for _, cancel := range p.running {
		cancel()
	}
	p.mu.Unlock()
	p.wg.Wait()
}

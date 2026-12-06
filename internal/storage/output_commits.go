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

package storage

import (
	"sync"

	"github.com/milvus-io/milvus/pkg/v3/util/conc"
)

// OutputCommits tracks finalization of independent, already submitted outputs.
// Producers seal outputs (bounded by an optional per-instance concurrency
// semaphore configured via SetLimit), then Wait joins every close, even on
// error, and returns results in submission order only when all manifests
// succeeded.
type OutputCommits[T any] struct {
	mu      sync.Mutex
	sem     chan struct{}
	commits []*conc.Future[T]
}

// SetLimit bounds concurrent Seal close callbacks to limit when limit > 0,
// or disables the internal semaphore when limit <= 0.
func (o *OutputCommits[T]) SetLimit(limit int) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if limit > 0 {
		o.sem = make(chan struct{}, limit)
	} else {
		o.sem = nil
	}
}

func (o *OutputCommits[T]) Seal(closeOutput func() (T, error)) {
	o.mu.Lock()
	sem := o.sem
	o.mu.Unlock()

	if sem != nil {
		sem <- struct{}{}
	}
	fut := conc.Go(func() (T, error) {
		if sem != nil {
			defer func() { <-sem }()
		}
		return closeOutput()
	})
	o.mu.Lock()
	o.commits = append(o.commits, fut)
	o.mu.Unlock()
}

func (o *OutputCommits[T]) Wait() ([]T, error) {
	o.mu.Lock()
	commits := o.commits
	o.commits = nil
	o.mu.Unlock()
	if err := conc.BlockOnAll(commits...); err != nil {
		return nil, err
	}
	results := make([]T, len(commits))
	for i, commit := range commits {
		results[i], _ = commit.Await()
	}
	return results, nil
}

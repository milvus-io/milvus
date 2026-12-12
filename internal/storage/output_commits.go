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

// OutputCommits finalizes sealed outputs asynchronously. Wait drains all
// submissions and returns their results in order only if all succeeded.
type OutputCommits[T any] struct {
	mu      sync.Mutex
	commits []*conc.Future[T]
}

func (o *OutputCommits[T]) Seal(closeOutput func() (T, error)) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.commits = append(o.commits, conc.Go(closeOutput))
}

func (o *OutputCommits[T]) Wait() ([]T, error) {
	o.mu.Lock()
	commits := o.commits
	o.commits = nil
	o.mu.Unlock()
	var firstErr error
	results := make([]T, len(commits))
	for i, commit := range commits {
		result, err := commit.Await()
		if firstErr == nil && err != nil {
			firstErr = err
		}
		results[i] = result
	}
	if firstErr != nil {
		return nil, firstErr
	}
	return results, nil
}

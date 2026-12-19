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
	"context"
	"runtime/debug"

	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// OutputCommits belongs to one destination and has a single producer.
// The producer fills the next buffer while the previous one is being
// written. Seal waits at the handoff, before a third buffer can be filled.
type OutputCommits[T any] struct {
	pending *conc.Future[T]
	results []T
}

// Seal transfers ownership only on success. If the previous write failed,
// the caller still owns the current buffer.
func (o *OutputCommits[T]) Seal(write func() (T, error)) error {
	if err := o.collect(); err != nil {
		return err
	}
	o.pending = conc.Go(func() (result T, err error) {
		defer func() {
			if p := recover(); p != nil {
				mlog.Error(context.Background(), "output write panicked",
					mlog.Any("panic", p), mlog.ByteString("stack", debug.Stack()))
				err = merr.WrapErrServiceInternalMsg("output write panicked: %v", p)
			}
		}()
		return write()
	})
	return nil
}

func (o *OutputCommits[T]) collect() error {
	if o.pending == nil {
		return nil
	}
	result, err := o.pending.Await()
	if err != nil {
		return err
	}
	o.pending = nil
	o.results = append(o.results, result)
	return nil
}

// Wait drains the last write. Only a complete stream can publish results.
func (o *OutputCommits[T]) Wait() ([]T, error) {
	err := o.collect()
	results := o.results
	*o = OutputCommits[T]{}
	if err != nil {
		return nil, err
	}
	return results, nil
}

// RecordOutput hands one retained record to a writer while its producer
// prepares the next record. Only the output goroutine accesses the writer
// until Wait returns. Callers must join it before closing or aborting the writer.
type RecordOutput struct {
	commits OutputCommits[struct{}]
}

func (o *RecordOutput) Write(record Record, write func(Record) error) error {
	record.Retain()
	err := o.commits.Seal(func() (struct{}, error) {
		defer record.Release()
		return struct{}{}, write(record)
	})
	if err != nil {
		record.Release()
	}
	return err
}

func (o *RecordOutput) Wait() error {
	_, err := o.commits.Wait()
	return err
}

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
	"io"
	"sync"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// chunkResult is everything one chunk yields. A chunk is read to its end
// before it is handed over, so it is either complete or failed, never partial.
type chunkResult struct {
	// records are retained by the worker; whoever takes the result owns them.
	records []Record
	err     error
	// canceled marks a chunk given up because the reader was closed or another
	// chunk had already failed. It carries no error of its own.
	canceled bool
}

var _ RecordReader = (*parallelChunkRecordReader)(nil)

// parallelChunkRecordReader reads a chain of chunks with several of them in
// flight, and still delivers their records in chunk order.
//
// Sort retains its input. The reader only prepares one more chunk per
// worker, sharing the read budget across workers. An ordered handoff keeps
// a slow first chunk from letting later workers decode the whole input.
//
// Next and Close must not run concurrently: Close hands the reader to a closed
// state and the consumer stops calling Next once it has read its input. A
// stray Next racing a Close is unsupported; the code is defensive about it
// (it never returns a nil record with a nil error) but cannot make the race
// well-defined.
type parallelChunkRecordReader struct {
	ctx         context.Context
	numChunks   int
	concurrency int
	// open opens chunk i. It is called from several goroutines at once, each
	// with a different i.
	open func(chunk int) (RecordReader, error)

	// A worker cannot claim another chunk until Next takes this one.
	// Close receives the remaining handoffs, including canceled chunks.
	results []chan chunkResult
	stop    chan struct{}
	halt    sync.Once

	failMu  sync.Mutex
	failure error

	// Consumer state, touched only by Next and Close.
	started bool
	closed  bool
	err     error
	chunk   int
	pending []Record
	lent    Record
}

func newParallelChunkRecordReader(
	ctx context.Context,
	numChunks int,
	concurrency int,
	open func(chunk int) (RecordReader, error),
) *parallelChunkRecordReader {
	return &parallelChunkRecordReader{
		ctx:         ctx,
		numChunks:   numChunks,
		concurrency: min(concurrency, numChunks),
		open:        open,
		stop:        make(chan struct{}),
	}
}

func (r *parallelChunkRecordReader) start() {
	if r.started {
		return
	}
	r.started = true
	r.results = make([]chan chunkResult, r.concurrency)
	for i := range r.results {
		r.results[i] = make(chan chunkResult)
		go r.work(i)
	}
}

// Give each worker the same position in successive rounds. Next receives
// in that order, so no worker can skip ahead when an earlier chunk is slow.
func (r *parallelChunkRecordReader) work(worker int) {
	out := r.results[worker]
	defer close(out)
	for chunk := worker; chunk < r.numChunks; chunk += r.concurrency {
		res := r.readChunk(chunk)
		out <- res
		if res.err != nil || res.canceled {
			return
		}
	}
}

func (r *parallelChunkRecordReader) stopped() bool {
	select {
	case <-r.stop:
		return true
	default:
		return false
	}
}

// fail records the first failure and stops the remaining reads: once one chunk
// has failed the consumer cannot finish, so further downloads are wasted.
func (r *parallelChunkRecordReader) fail(err error) {
	r.failMu.Lock()
	if r.failure == nil {
		r.failure = err
	}
	r.failMu.Unlock()
	r.halt.Do(func() { close(r.stop) })
}

func (r *parallelChunkRecordReader) firstFailure() error {
	r.failMu.Lock()
	defer r.failMu.Unlock()
	return r.failure
}

func (r *parallelChunkRecordReader) readChunk(chunk int) (res chunkResult) {
	defer func() {
		if x := recover(); x != nil {
			res.err = merr.WrapErrServiceInternalMsg("internal error recovered: %v", x)
		}
		if res.err != nil || res.canceled {
			releaseRecords(res.records)
			res.records = nil
		}
		if res.err != nil {
			r.fail(res.err)
		}
	}()

	if r.stopped() {
		return chunkResult{canceled: true}
	}
	if err := r.ctx.Err(); err != nil {
		return chunkResult{err: err}
	}
	reader, err := r.open(chunk)
	if err != nil {
		// Do not touch reader: open may hand back a typed-nil alongside err.
		return chunkResult{err: err}
	}
	defer func() {
		if reader == nil {
			return
		}
		// A close error is worth keeping even for a canceled chunk: when the
		// stop came from Close rather than from another chunk's failure, it may
		// be the only signal the chunk produced. A real failure elsewhere still
		// wins in Next, which checks canceled before res.err.
		if closeErr := reader.Close(); closeErr != nil && res.err == nil {
			res.err = closeErr
		}
	}()

	for {
		if r.stopped() {
			res.canceled = true
			return res
		}
		if err := r.ctx.Err(); err != nil {
			res.err = err
			return res
		}
		rec, err := reader.Next()
		if errors.Is(err, io.EOF) {
			return res
		}
		if err != nil {
			res.err = err
			return res
		}
		// rec is only borrowed until the next Next on the chunk reader.
		rec.Retain()
		res.records = append(res.records, rec)
	}
}

// Next implements RecordReader.
func (r *parallelChunkRecordReader) Next() (Record, error) {
	r.releaseLent()
	if r.closed {
		return nil, io.EOF
	}
	if r.err != nil {
		return nil, r.err
	}
	r.start()
	for len(r.pending) == 0 {
		if r.chunk >= r.numChunks {
			return nil, io.EOF
		}
		res := <-r.results[r.chunk%r.concurrency]
		r.chunk++
		if res.canceled {
			// A chunk is canceled only after the reader was stopped, either by
			// another chunk's failure or by Close. Checked first so that the
			// recorded failure wins over the chunk's own close error, which a
			// canceled chunk may now carry. When there is no failure the close
			// error (if any) is surfaced, and EOF otherwise, so Next never
			// returns a nil error alongside a nil record.
			r.err = r.firstFailure()
			if r.err == nil {
				r.err = res.err
			}
			if r.err == nil {
				r.err = io.EOF
			}
			return nil, r.err
		}
		if res.err != nil {
			r.err = res.err
			return nil, r.err
		}
		r.pending = res.records
	}
	rec := r.pending[0]
	r.pending[0] = nil
	r.pending = r.pending[1:]
	r.lent = rec
	return rec, nil
}

// releaseLent drops the reader's reference to the record handed out by the
// previous Next, which per the RecordReader contract is only borrowed.
func (r *parallelChunkRecordReader) releaseLent() {
	if r.lent != nil {
		r.lent.Release()
		r.lent = nil
	}
}

// Close implements RecordReader. It stops the workers, waits for them, and
// releases every record that was read but never handed out.
//
// Close can take as long as one in-flight read to finish: a worker blocked
// inside open or Next on a slow object-storage read only notices the stop once
// that call returns. It does not add its own deadline.
func (r *parallelChunkRecordReader) Close() error {
	if r.closed {
		return nil
	}
	r.closed = true
	r.releaseLent()
	releaseRecords(r.pending)
	r.pending = nil
	if !r.started {
		return nil
	}
	r.halt.Do(func() { close(r.stop) })
	// Draining each worker's handoff also joins it.
	for _, results := range r.results {
		for res := range results {
			releaseRecords(res.records)
		}
	}
	return nil
}

func releaseRecords(records []Record) {
	for _, rec := range records {
		rec.Release()
	}
}

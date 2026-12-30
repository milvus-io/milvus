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

package metacache

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type collectionSegmentRecords struct {
	index    int
	id       int64
	segments []*datapb.SegmentInfo
}

// RecoveryRead streams catalog segment records with bounded speculative
// retention and reads channel checkpoints concurrently.
type RecoveryRead struct {
	readCtx        context.Context
	cancel         context.CancelFunc
	numCollections int
	permits        chan struct{}
	records        chan collectionSegmentRecords
	segments       *conc.Future[struct{}]
	checkpoints    *conc.Future[map[string]*msgpb.MsgPosition]
}

// StartRecoveryRead starts the independent segment and checkpoint reads.
// Segment reads are bounded to MetaStoreCfg.ReadConcurrency in-flight and
// buffered unnormalized collections; backpressure pauses further reads until
// LoadFromRecovery consumes and normalizes earlier collections.
// Text index log paths are rebuilt under chunkManagerRootPath, matching
// LoadFromCatalog.
func StartRecoveryRead(ctx context.Context, catalog metastore.GenericCatalog, chunkManagerRootPath string, collectionIDs []int64) *RecoveryRead {
	readCtx, cancel := context.WithCancel(ctx)
	concurrency := max(1, paramtable.Get().MetaStoreCfg.ReadConcurrency.GetAsInt())
	ids := slices.Clone(collectionIDs)
	permits := make(chan struct{}, concurrency)
	records := make(chan collectionSegmentRecords, concurrency)

	r := &RecoveryRead{
		readCtx:        readCtx,
		cancel:         cancel,
		numCollections: len(ids),
		permits:        permits,
		records:        records,
	}
	r.segments = conc.Go(func() (struct{}, error) {
		defer close(records)
		if len(ids) == 0 || readCtx.Err() != nil {
			return struct{}{}, readCtx.Err()
		}

		var (
			nextIdx  atomic.Int64
			errOnce  sync.Once
			firstErr error
			wg       sync.WaitGroup
		)
		setErr := func(err error) {
			if err == nil {
				return
			}
			errOnce.Do(func() {
				firstErr = err
				cancel()
			})
		}

		workers := min(concurrency, len(ids))
		wg.Add(workers)
		for range workers {
			go func() {
				defer wg.Done()
				for {
					select {
					case permits <- struct{}{}:
					case <-readCtx.Done():
						return
					}

					idx := int(nextIdx.Add(1) - 1)
					if idx >= len(ids) {
						<-permits
						return
					}
					if readCtx.Err() != nil {
						<-permits
						return
					}

					id := ids[idx]
					segments, err := metastore.ListSegments(readCtx, catalog, id, chunkManagerRootPath)
					if err != nil {
						<-permits
						setErr(err)
						return
					}
					if readCtx.Err() != nil {
						<-permits
						return
					}

					select {
					case records <- collectionSegmentRecords{index: idx, id: id, segments: segments}:
					case <-readCtx.Done():
						<-permits
						return
					}
				}
			}()
		}
		wg.Wait()
		if firstErr != nil {
			return struct{}{}, firstErr
		}
		return struct{}{}, readCtx.Err()
	})
	r.checkpoints = conc.Go(func() (map[string]*msgpb.MsgPosition, error) {
		return metastore.ListChannelCheckpoints(readCtx, catalog)
	})
	return r
}

func (r *RecoveryRead) abort() {
	if r != nil {
		r.cancel()
	}
}

func (r *RecoveryRead) done() <-chan struct{} {
	return r.readCtx.Done()
}

func (r *RecoveryRead) err() error {
	return r.readCtx.Err()
}

func (r *RecoveryRead) releasePermit() {
	<-r.permits
}

func (r *RecoveryRead) awaitSegmentsErr(ctx context.Context) error {
	select {
	case <-r.segments.Inner():
		return r.segments.Err()
	case <-ctx.Done():
		r.abort()
		return ctx.Err()
	}
}

func (r *RecoveryRead) awaitCheckpoints(ctx context.Context) (map[string]*msgpb.MsgPosition, error) {
	select {
	case <-r.checkpoints.Inner():
		return r.checkpoints.Await()
	case <-ctx.Done():
		r.abort()
		return nil, ctx.Err()
	}
}

// Wait joins both reads. Their owner can cancel the context before waiting.
func (r *RecoveryRead) Wait() {
	if r == nil {
		return
	}
	defer r.cancel()
	_, _ = r.segments.Await()
	_, _ = r.checkpoints.Await()
}

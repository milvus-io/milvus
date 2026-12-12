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

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type collectionSegmentRecords struct {
	id       int64
	segments []*datapb.SegmentInfo
}

// RecoveryRead contains catalog records that have yet to be normalized and installed.
type RecoveryRead struct {
	segments    *conc.Future[[]collectionSegmentRecords]
	checkpoints *conc.Future[map[string]*msgpb.MsgPosition]
}

// StartRecoveryRead starts the independent segment and checkpoint reads.
func StartRecoveryRead(ctx context.Context, catalog metastore.DataCoordCatalog, collectionIDs []int64) *RecoveryRead {
	return &RecoveryRead{
		segments: conc.Go(func() ([]collectionSegmentRecords, error) {
			result := make([]collectionSegmentRecords, len(collectionIDs))
			pool := conc.NewPool[any](paramtable.Get().MetaStoreCfg.ReadConcurrency.GetAsInt())
			defer pool.Release()
			futures := make([]*conc.Future[any], 0, len(collectionIDs))
			for i, id := range collectionIDs {
				if ctx.Err() != nil {
					break
				}
				futures = append(futures, pool.Submit(func() (any, error) {
					if err := ctx.Err(); err != nil {
						return nil, err
					}
					segments, err := catalog.ListSegments(ctx, id)
					result[i] = collectionSegmentRecords{id: id, segments: segments}
					return nil, err
				}))
			}
			if err := conc.BlockOnAll(futures...); err != nil {
				return nil, err
			}
			return result, ctx.Err()
		}),
		checkpoints: conc.Go(func() (map[string]*msgpb.MsgPosition, error) {
			return catalog.ListChannelCheckpoint(ctx)
		}),
	}
}

// Wait joins both reads. Their owner can cancel the context before waiting.
func (r *RecoveryRead) Wait() {
	_, _ = r.segments.Await()
	_, _ = r.checkpoints.Await()
}

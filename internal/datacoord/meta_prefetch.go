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

package datacoord

import (
	"context"
	"slices"

	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
)

type metaPrefetch struct {
	cancel        context.CancelFunc
	collectionIDs []int64
	segments      *metacache.RecoveryRead
	index         *conc.Future[*index.IndexMeta]
}

func startMetaPrefetch(ctx context.Context, catalog metastore.GenericCatalog, metaStore metacache.MetaStore, collectionIDs []int64) *metaPrefetch {
	ids := slices.Clone(collectionIDs)
	slices.Sort(ids)
	ids = slices.Compact(ids)
	recoveryCtx, cancel := context.WithCancel(ctx)
	return &metaPrefetch{
		cancel:        cancel,
		collectionIDs: ids,
		segments:      metaStore.StartRecoveryRead(recoveryCtx, ids),
		index: conc.Go(func() (*index.IndexMeta, error) {
			return index.NewIndexMetaWithRecoveryContext(ctx, recoveryCtx, catalog, ids)
		}),
	}
}

func (p *metaPrefetch) matches(collectionIDs []int64) bool {
	ids := slices.Clone(collectionIDs)
	slices.Sort(ids)
	return slices.Equal(p.collectionIDs, ids)
}

func (p *metaPrefetch) close() {
	if p != nil {
		p.cancel()
		p.segments.Wait()
		_, _ = p.index.Await()
	}
}

// StartMetaPrefetch starts the reads once RootCoord has decoded collection IDs.
// A RootCoord retry replaces the reads from its previous attempt.
func (s *Server) StartMetaPrefetch(collectionIDs []int64) {
	if s.catalog != nil && s.metaStore != nil {
		s.CloseMetaPrefetch()
		s.metaPrefetch.Store(startMetaPrefetch(s.ctx, s.catalog, s.metaStore, collectionIDs))
	}
}

// CloseMetaPrefetch cancels and joins reads if startup has not consumed them.
func (s *Server) CloseMetaPrefetch() {
	s.metaPrefetch.Swap(nil).close()
}

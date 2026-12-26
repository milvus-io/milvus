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

	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/kv/txn"
)

// Update applies UpdateActions as a single write: atomically when the op
// count fits the store's txn op limit, else via the caller-ordered chunked
// fallback (txn.Commit). Every entry is a value of a registered model type
// or a Subtree (model.go); any other entry, or a Type the entry does not
// support, is a caller programming error, rejected with a ServiceInternal
// error and no write.
//
// An action's Condition guards its own record (model.go applyCondition).
// An Update with a condition commits in one txn, and an unmet condition
// fails it with an error matching predicates.ErrNotMet.
func (kc *Catalog) Update(ctx context.Context, actions ...metastore.UpdateAction) error {
	return kc.update(ctx, false, actions)
}

// UpdateAtomic is Update without the chunked fallback: it commits actions in
// one txn, or fails without writing when they do not fit.
func (kc *Catalog) UpdateAtomic(ctx context.Context, actions ...metastore.UpdateAction) error {
	return kc.update(ctx, true, actions)
}

func (kc *Catalog) update(ctx context.Context, atomic bool, actions []metastore.UpdateAction) error {
	_, revisioned := kc.MetaKv.(revisionLoader)
	b := txn.New()
	var retiredViews []string
	var stagedChunks []stagedViewChunk
	for _, action := range actions {
		if err := kc.applyAction(ctx, b, action, revisioned, &retiredViews, &stagedChunks); err != nil {
			for _, c := range stagedChunks {
				kc.cleanupOrphanViewChunks(ctx, "", "", c.prefix)
			}
			return err
		}
	}
	var err error
	if atomic {
		err = txn.CommitWithoutFallback(ctx, kc.MetaKv, b)
	} else {
		err = txn.Commit(ctx, kc.MetaKv, b)
	}
	if err != nil {
		for _, c := range stagedChunks {
			kc.cleanupOrphanViewChunks(ctx, c.key, c.val, c.prefix)
		}
		return err
	}
	for _, key := range retiredViews {
		if err := kc.forgetRetiredDataView(ctx, key); err != nil {
			return err
		}
	}
	return nil
}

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

package etcdkv

import (
	"context"
	"strings"
	"sync"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

var (
	_ kv.RangeWalker = (*etcdKV)(nil)
	_ kv.RangeWalker = (*EmbedEtcdKV)(nil)
)

func (kv *EmbedEtcdKV) MultiSaveAndRemoveKeysAndPrefixes(ctx context.Context, saves map[string]string, removals []string,
	prefixRemovals []string, preds ...predicates.Predicate,
) error {
	writer := NewEtcdKV(kv.client, kv.rootPath, WithRequestTimeout(kv.requestTimeout))
	return writer.MultiSaveAndRemoveKeysAndPrefixes(ctx, saves, removals, prefixRemovals, preds...)
}

func (kv *EmbedEtcdKV) WalkWithPrefixInRanges(ctx context.Context, prefix string, bounds []string, paginationSize int, fn func(int, []byte, []byte) error) error {
	reader := NewEtcdKV(kv.client, kv.rootPath, WithRequestTimeout(kv.requestTimeout))
	return reader.WalkWithPrefixInRanges(ctx, prefix, bounds, paginationSize, fn)
}

func (kv *etcdKV) WalkWithPrefixInRanges(ctx context.Context, prefix string, bounds []string, paginationSize int, fn func(int, []byte, []byte) error) error {
	fullPrefix := kv.GetPath(prefix)
	points := []string{fullPrefix}
	for _, bound := range bounds {
		key := kv.GetPath(bound)
		if !strings.HasPrefix(key, fullPrefix) || key <= points[len(points)-1] {
			return merr.WrapErrServiceInternalMsg("invalid range bound %q for prefix %q", bound, prefix)
		}
		points = append(points, key)
	}
	points = append(points, clientv3.GetPrefixRangeEnd(fullPrefix))

	// A linearizable point read fixes the revision even when there is no key at the prefix itself.
	requestCtx, cancel := getContextWithTimeout(ctx, kv.requestTimeout)
	response, err := kv.getEtcdMeta(requestCtx, fullPrefix, clientv3.WithCountOnly())
	cancel()
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return err
	}
	revision := response.Header.Revision
	count := len(points) - 1
	if paginationSize > 0 {
		paginationSize = 1 + (paginationSize-1)/count
	}

	contexts := make([]context.Context, count)
	cancels := make([]context.CancelFunc, count)
	for i := range contexts {
		rangeCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		contexts[i], cancels[i] = rangeCtx, cancel
	}
	errs := make([]error, count)
	var wg sync.WaitGroup
	for i, rangeCtx := range contexts {
		wg.Go(func() {
			errs[i] = kv.walkRangeAt(rangeCtx, points[i], points[i+1], paginationSize, revision, func(k, v []byte) error {
				return fn(i, k, v)
			})
			if errs[i] != nil {
				// Earlier ranges must finish to preserve serial error order.
				for _, stop := range cancels[i+1:] {
					stop()
				}
			}
		})
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

func (kv *etcdKV) walkRangeAt(ctx context.Context, from, end string, limit int, revision int64, fn func([]byte, []byte) error) error {
	for {
		resp, err := kv.getRangePage(ctx, from, end, limit, revision)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return err
		}
		for _, item := range resp.Kvs {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := fn(item.Key, item.Value); err != nil {
				return err
			}
		}
		if !resp.More {
			return nil
		}
		if len(resp.Kvs) == 0 {
			return merr.WrapErrServiceInternalMsg("empty etcd page with more keys after %q", from)
		}
		from = string(resp.Kvs[len(resp.Kvs)-1].Key) + "\x00"
	}
}

func (kv *etcdKV) getRangePage(ctx context.Context, from, end string, limit int, revision int64) (*clientv3.GetResponse, error) {
	opts := []clientv3.OpOption{
		clientv3.WithSort(clientv3.SortByKey, clientv3.SortAscend),
		clientv3.WithLimit(int64(limit)),
		clientv3.WithRange(end),
	}
	if revision > 0 {
		opts = append(opts, clientv3.WithRev(revision))
	}
	requestCtx, cancel := getContextWithTimeout(ctx, kv.requestTimeout)
	defer cancel()
	return kv.getEtcdMeta(requestCtx, from, opts...)
}

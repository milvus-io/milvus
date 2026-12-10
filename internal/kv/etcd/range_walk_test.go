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
	"net/url"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/server/v3/embed"

	"github.com/milvus-io/milvus/pkg/v3/kv"
)

// Hold the second range's first request until the first range has changed the store.
type delayedRangeKV struct {
	clientv3.KV
	key     string
	updated <-chan struct{}
}

func (kv delayedRangeKV) Get(ctx context.Context, key string, opts ...clientv3.OpOption) (*clientv3.GetResponse, error) {
	if key == kv.key {
		select {
		case <-kv.updated:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return kv.KV.Get(ctx, key, opts...)
}

func TestWalkRangesAtOneRevision(t *testing.T) {
	cfg := embed.NewConfig()
	cfg.Dir = t.TempDir()
	cfg.LogLevel = "error"
	cfg.ListenClientUrls = []url.URL{{Scheme: "http", Host: "127.0.0.1:0"}}
	cfg.ListenPeerUrls = cfg.ListenClientUrls
	cfg.AdvertiseClientUrls = cfg.ListenClientUrls
	cfg.AdvertisePeerUrls = cfg.ListenPeerUrls
	cfg.InitialCluster = cfg.InitialClusterFromName(cfg.Name)
	store, err := NewEmbededEtcdKV(cfg, "/meta")
	require.NoError(t, err)
	t.Cleanup(store.Close)

	for name, walker := range map[string]kv.RangeWalker{
		"embedded": store,
		"etcd":     NewEtcdKV(store.client, store.rootPath),
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			prefix := name + "/"
			root := store.GetPath(prefix)
			require.NoError(t, store.MultiSave(ctx, map[string]string{
				prefix + "a": "a", prefix + "b": "b", prefix + "m": "m", prefix + "z": "z",
				name + "-other": "outside",
			}))
			updated := make(chan struct{})
			client := store.client.KV
			store.client.KV = delayedRangeKV{KV: client, key: root + "m", updated: updated}
			defer func() { store.client.KV = client }()

			var got [2][]string
			err := walker.WalkWithPrefixInRanges(ctx, prefix, []string{prefix + "m"}, 2, func(i int, k, v []byte) error {
				if string(k) == root+"a" {
					defer close(updated)
					if err := store.MultiSaveAndRemove(ctx,
						map[string]string{prefix + "b": "changed", prefix + "m": "changed", prefix + "y": "new"},
						[]string{prefix + "z"}); err != nil {
						return err
					}
				}
				got[i] = append(got[i], string(k)+"="+string(v))
				return nil
			})
			require.NoError(t, err)
			require.Equal(t, [2][]string{{root + "a=a", root + "b=b"}, {root + "m=m", root + "z=z"}}, got)

			first, last := errors.New("earlier key"), errors.New("later key")
			secondRange := make(chan struct{})
			err = walker.WalkWithPrefixInRanges(ctx, prefix, []string{prefix + "m"}, 2, func(i int, _, _ []byte) error {
				if i == 1 {
					close(secondRange)
					return last
				}
				select {
				case <-secondRange:
					return first
				case <-ctx.Done():
					return ctx.Err()
				}
			})
			require.ErrorIs(t, err, first)

			// Compact the pinned revision between two pages. Returning the underlying
			// error prevents recovery from continuing on a newer snapshot.
			err = walker.WalkWithPrefixInRanges(ctx, prefix, nil, 1, func(_ int, k, _ []byte) error {
				if string(k) == root+"a" {
					resp, err := store.client.Put(ctx, root+"z", "new revision")
					if err != nil {
						return err
					}
					_, err = store.client.Compact(ctx, resp.Header.Revision)
					return err
				}
				return nil
			})
			require.True(t, errors.Is(err, kv.ErrCompacted), "%v", err)

			err = walker.WalkWithPrefixInRanges(ctx, prefix, nil, 1, func(_ int, _, _ []byte) error {
				cancel()
				return nil
			})
			require.ErrorIs(t, err, context.Canceled)

			require.ErrorIs(t, walker.WalkWithPrefixInRanges(ctx, prefix, nil, 2, nil), context.Canceled)
		})
	}
}

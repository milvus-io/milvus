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
	"encoding/binary"
	"fmt"
	"strings"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/samber/lo"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const (
	// defaultRequestTimeout is default timeout for etcd request.
	defaultRequestTimeout = 10 * time.Second
)

// implementation assertion
var _ kv.WatchKV = (*etcdKV)(nil)

// etcdKV implements TxnKV interface, it supports to process multiple kvs in a transaction.
type etcdKV struct {
	client   *clientv3.Client
	rootPath string

	requestTimeout time.Duration
}

// MaxTxnOps returns etcd's configured per-transaction operation limit
// (metastore.maxEtcdTxnNum). It is read live so a refresh of the config takes
// effect without reconstructing the store.
func (kv *etcdKV) MaxTxnOps() int {
	return paramtable.Get().MetaStoreCfg.MaxEtcdTxnNum.GetAsInt()
}

// NewEtcdKV creates a new etcd kv.
func NewEtcdKV(client *clientv3.Client, rootPath string, options ...Option) *etcdKV {
	opt := defaultOption()
	for _, option := range options {
		option(opt)
	}
	kv := &etcdKV{
		client:   client,
		rootPath: rootPath,

		requestTimeout: opt.requestTimeout,
	}
	return kv
}

// Close closes the connection to etcd.
func (kv *etcdKV) Close() {
	mlog.Debug(context.TODO(), "etcd kv closed", mlog.String("path", kv.rootPath))
}

// GetPath returns the path of the key.
func (kv *etcdKV) GetPath(key string) string {
	return util.GetPath(kv.rootPath, key)
}

func (kv *etcdKV) WalkWithPrefix(ctx context.Context, prefix string, paginationSize int, fn func([]byte, []byte) error) error {
	start := time.Now()
	prefix = kv.GetPath(prefix)

	batch := int64(paginationSize)
	opts := []clientv3.OpOption{
		clientv3.WithSort(clientv3.SortByKey, clientv3.SortAscend),
		clientv3.WithLimit(batch),
		clientv3.WithRange(clientv3.GetPrefixRangeEnd(prefix)),
	}

	key := prefix
	for {
		ctx1, cancel := getContextWithTimeout(ctx, kv.requestTimeout)
		resp, err := kv.getEtcdMeta(ctx1, key, opts...)
		if err != nil {
			cancel()
			return err
		}

		for _, kv := range resp.Kvs {
			if err = fn(kv.Key, kv.Value); err != nil {
				cancel()
				return err
			}
		}

		if !resp.More {
			cancel()
			break
		}
		// move to next key
		key = string(append(resp.Kvs[len(resp.Kvs)-1].Key, 0))
		cancel()
	}

	CheckElapseAndWarn(ctx, start, "Slow etcd operation(WalkWithPagination)", mlog.String("prefix", prefix))
	return nil
}

// LoadWithPrefix returns all the keys and values with the given key prefix.
func (kv *etcdKV) LoadWithPrefix(ctx context.Context, key string) ([]string, []string, error) {
	start := time.Now()
	key = kv.GetPath(key)
	ctx1, cancel := getContextWithTimeout(ctx, kv.requestTimeout)
	defer cancel()
	resp, err := kv.getEtcdMeta(ctx1, key, clientv3.WithPrefix(),
		clientv3.WithSort(clientv3.SortByKey, clientv3.SortAscend))
	if err != nil {
		return nil, nil, err
	}
	keys := make([]string, 0, resp.Count)
	values := make([]string, 0, resp.Count)
	for _, kv := range resp.Kvs {
		keys = append(keys, string(kv.Key))
		values = append(values, string(kv.Value))
	}
	CheckElapseAndWarn(ctx, start, "Slow etcd operation load with prefix", mlog.Strings("keys", keys))
	return keys, values, nil
}

func (kv *etcdKV) Has(ctx context.Context, key string) (bool, error) {
	start := time.Now()
	key = kv.GetPath(key)
	ctx1, cancel := getContextWithTimeout(ctx, kv.requestTimeout)
	defer cancel()

	resp, err := kv.getEtcdMeta(ctx1, key, clientv3.WithCountOnly())
	if err != nil {
		return false, err
	}

	CheckElapseAndWarn(ctx, start, "Slow etcd operation has", mlog.String("key", key))
	return resp.Count != 0, nil
}

func (kv *etcdKV) HasPrefix(ctx context.Context, prefix string) (bool, error) {
	start := time.Now()
	prefix = kv.GetPath(prefix)
	ctx1, cancel := getContextWithTimeout(ctx, kv.requestTimeout)
	defer cancel()

	resp, err := kv.getEtcdMeta(ctx1, prefix, clientv3.WithPrefix(), clientv3.WithLimit(1), clientv3.WithCountOnly())
	if err != nil {
		return false, err
	}

	CheckElapseAndWarn(ctx, start, "Slow etcd operation has", mlog.String("prefix", prefix))
	return resp.Count != 0, nil
}

// LoadBytesWithPrefix returns all the keys and values with the given key prefix.
func (kv *etcdKV) LoadBytesWithPrefix(ctx context.Context, key string) ([]string, [][]byte, error) {
	start := time.Now()
	key = kv.GetPath(key)
	ctx1, cancel := getContextWithTimeout(ctx, kv.requestTimeout)
	defer cancel()
	resp, err := kv.getEtcdMeta(ctx1, key, clientv3.WithPrefix(),
		clientv3.WithSort(clientv3.SortByKey, clientv3.SortAscend))
	if err != nil {
		return nil, nil, err
	}
	keys := make([]string, 0, resp.Count)
	values := make([][]byte, 0, resp.Count)
	for _, kv := range resp.Kvs {
		keys = append(keys, string(kv.Key))
		values = append(values, kv.Value)
	}
	CheckElapseAndWarn(ctx, start, "Slow etcd operation load with prefix", mlog.Strings("keys", keys))
	return keys, values, nil
}

// LoadBytesWithPrefix2 returns all the keys,values and key versions with the given key prefix.
func (kv *etcdKV) LoadBytesWithPrefix2(ctx context.Context, key string) ([]string, [][]byte, []int64, error) {
	start := time.Now()
	key = kv.GetPath(key)
	ctx1, cancel := getContextWithTimeout(ctx, kv.requestTimeout)
	defer cancel()
	resp, err := kv.getEtcdMeta(ctx1, key, clientv3.WithPrefix(),
		clientv3.WithSort(clientv3.SortByKey, clientv3.SortAscend))
	if err != nil {
		return nil, nil, nil, err
	}
	keys := make([]string, 0, resp.Count)
	values := make([][]byte, 0, resp.Count)
	versions := make([]int64, 0, resp.Count)
	for _, kv := range resp.Kvs {
		keys = append(keys, string(kv.Key))
		values = append(values, kv.Value)
		versions = append(versions, kv.Version)
	}
	CheckElapseAndWarn(ctx, start, "Slow etcd operation load with prefix2", mlog.Strings("keys", keys))
	return keys, values, versions, nil
}

// Load returns value of the key.
func (kv *etcdKV) Load(ctx context.Context, key string) (string, error) {
	start := time.Now()
	key = kv.GetPath(key)
	ctx1, cancel := getContextWithTimeout(ctx, kv.requestTimeout)
	defer cancel()
	resp, err := kv.getEtcdMeta(ctx1, key)
	if err != nil {
		return "", err
	}
	if resp.Count <= 0 {
		return "", merr.WrapErrIoKeyNotFound(key)
	}
	CheckElapseAndWarn(ctx, start, "Slow etcd operation load", mlog.String("key", key))
	return string(resp.Kvs[0].Value), nil
}

// LoadWithRevision returns the value of key and the revision it was read
// at, the revision of the whole store rather than of the key. A missing key
// fails with an error matching merr.ErrIoKeyNotFound.
func (kv *etcdKV) LoadWithRevision(ctx context.Context, key string) (string, int64, error) {
	start := time.Now()
	key = kv.GetPath(key)
	ctx1, cancel := getContextWithTimeout(ctx, kv.requestTimeout)
	defer cancel()
	resp, err := kv.getEtcdMeta(ctx1, key)
	if err != nil {
		return "", 0, err
	}
	if resp.Count <= 0 {
		return "", 0, merr.WrapErrIoKeyNotFound(key)
	}
	CheckElapseAndWarn(ctx, start, "Slow etcd operation load", mlog.String("key", key))
	return string(resp.Kvs[0].Value), resp.Header.GetRevision(), nil
}

// LoadBytes returns value of the key.
func (kv *etcdKV) LoadBytes(ctx context.Context, key string) ([]byte, error) {
	start := time.Now()
	key = kv.GetPath(key)
	ctx1, cancel := getContextWithTimeout(ctx, kv.requestTimeout)
	defer cancel()
	resp, err := kv.getEtcdMeta(ctx1, key)
	if err != nil {
		return nil, err
	}
	if resp.Count <= 0 {
		return nil, merr.WrapErrIoKeyNotFound(key)
	}
	CheckElapseAndWarn(ctx, start, "Slow etcd operation load", mlog.String("key", key))
	return resp.Kvs[0].Value, nil
}

// MultiLoad gets the values of the keys in a transaction.
func (kv *etcdKV) MultiLoad(ctx context.Context, keys []string) ([]string, error) {
	start := time.Now()
	ops := make([]clientv3.Op, 0, len(keys))
	for _, keyLoad := range keys {
		ops = append(ops, clientv3.OpGet(kv.GetPath(keyLoad)))
	}

	ctx1, cancel := getContextWithTimeout(ctx, kv.requestTimeout)
	defer cancel()
	resp, err := kv.executeTxn(kv.getTxnWithCmp(ctx1), ops...)
	if err != nil {
		return []string{}, err
	}

	result := make([]string, 0, len(keys))
	invalid := make([]string, 0, len(keys))
	for index, rp := range resp.Responses {
		if rp.GetResponseRange().Kvs == nil || len(rp.GetResponseRange().Kvs) == 0 {
			invalid = append(invalid, keys[index])
			result = append(result, "")
		}
		for _, ev := range rp.GetResponseRange().Kvs {
			result = append(result, string(ev.Value))
		}
	}
	if len(invalid) != 0 {
		mlog.Warn(ctx, "MultiLoad: there are invalid keys", mlog.Strings("keys", invalid))
		err = merr.WrapErrIoKeyNotFound(fmt.Sprintf("%v", invalid))
		return result, err
	}
	CheckElapseAndWarn(ctx, start, "Slow etcd operation multi load", mlog.Any("keys", keys))
	return result, nil
}

// MultiLoadBytes gets the values of the keys in a transaction.
func (kv *etcdKV) MultiLoadBytes(ctx context.Context, keys []string) ([][]byte, error) {
	start := time.Now()
	ops := make([]clientv3.Op, 0, len(keys))
	for _, keyLoad := range keys {
		ops = append(ops, clientv3.OpGet(kv.GetPath(keyLoad)))
	}

	ctx1, cancel := getContextWithTimeout(ctx, kv.requestTimeout)
	defer cancel()
	resp, err := kv.executeTxn(kv.getTxnWithCmp(ctx1), ops...)
	if err != nil {
		return [][]byte{}, err
	}

	result := make([][]byte, 0, len(keys))
	invalid := make([]string, 0, len(keys))
	for index, rp := range resp.Responses {
		if rp.GetResponseRange().Kvs == nil || len(rp.GetResponseRange().Kvs) == 0 {
			invalid = append(invalid, keys[index])
			result = append(result, []byte{})
		}
		for _, ev := range rp.GetResponseRange().Kvs {
			result = append(result, ev.Value)
		}
	}
	if len(invalid) != 0 {
		mlog.Warn(ctx, "MultiLoad: there are invalid keys", mlog.Strings("keys", invalid))
		err = merr.WrapErrIoKeyNotFound(fmt.Sprintf("%v", invalid))
		return result, err
	}
	CheckElapseAndWarn(ctx, start, "Slow etcd operation multi load", mlog.Strings("keys", keys))
	return result, nil
}

// LoadBytesWithRevision returns keys, values and revision with given key prefix.
func (kv *etcdKV) LoadBytesWithRevision(ctx context.Context, key string) ([]string, [][]byte, int64, error) {
	start := time.Now()
	key = kv.GetPath(key)
	ctx1, cancel := getContextWithTimeout(ctx, kv.requestTimeout)
	defer cancel()
	resp, err := kv.getEtcdMeta(ctx1, key, clientv3.WithPrefix(),
		clientv3.WithSort(clientv3.SortByKey, clientv3.SortAscend))
	if err != nil {
		return nil, nil, 0, err
	}
	keys := make([]string, 0, resp.Count)
	values := make([][]byte, 0, resp.Count)
	for _, kv := range resp.Kvs {
		keys = append(keys, string(kv.Key))
		values = append(values, kv.Value)
	}
	CheckElapseAndWarn(ctx, start, "Slow etcd operation load with revision", mlog.Strings("keys", keys))
	return keys, values, resp.Header.Revision, nil
}

// Save saves the key-value pair.
func (kv *etcdKV) Save(ctx context.Context, key, value string) error {
	start := time.Now()
	key = kv.GetPath(key)
	ctx1, cancel := getContextWithTimeout(ctx, kv.requestTimeout)
	defer cancel()
	CheckValueSizeAndWarn(ctx, key, value)
	_, err := kv.putEtcdMeta(ctx1, key, value)
	CheckElapseAndWarn(ctx, start, "Slow etcd operation save", mlog.String("key", key))
	return err
}

// SaveBytes saves the key-value pair.
func (kv *etcdKV) SaveBytes(ctx context.Context, key string, value []byte) error {
	start := time.Now()
	key = kv.GetPath(key)
	ctx1, cancel := getContextWithTimeout(ctx, kv.requestTimeout)
	defer cancel()
	CheckValueSizeAndWarn(ctx, key, value)
	_, err := kv.putEtcdMeta(ctx1, key, string(value))
	CheckElapseAndWarn(ctx, start, "Slow etcd operation save", mlog.String("key", key))
	return err
}

// SaveBytesWithLease is a function to put value in etcd with etcd lease options.
func (kv *etcdKV) SaveBytesWithLease(ctx context.Context, key string, value []byte, id clientv3.LeaseID) error {
	start := time.Now()
	key = kv.GetPath(key)
	ctx1, cancel := getContextWithTimeout(ctx, kv.requestTimeout)
	defer cancel()
	CheckValueSizeAndWarn(ctx, key, value)
	_, err := kv.putEtcdMeta(ctx1, key, string(value), clientv3.WithLease(id))
	CheckElapseAndWarn(ctx, start, "Slow etcd operation save with lease", mlog.String("key", key))
	return err
}

// MultiSave saves the key-value pairs in a transaction.
func (kv *etcdKV) MultiSave(ctx context.Context, kvs map[string]string) error {
	start := time.Now()
	ops := make([]clientv3.Op, 0, len(kvs))
	var keys []string
	for key, value := range kvs {
		keys = append(keys, key)
		ops = append(ops, clientv3.OpPut(kv.GetPath(key), value))
	}

	ctx1, cancel := getContextWithTimeout(ctx, kv.requestTimeout)
	defer cancel()

	CheckTnxStringValueSizeAndWarn(ctx, kvs)
	_, err := kv.executeTxn(kv.getTxnWithCmp(ctx1), ops...)
	if err != nil {
		mlog.Warn(ctx, "Etcd MultiSave error", mlog.Strings("keys", lo.Keys(kvs)), mlog.Int("len", len(kvs)), mlog.Err(err))
	}
	CheckElapseAndWarn(ctx, start, "Slow etcd operation multi save", mlog.Strings("keys", keys))
	return err
}

// MultiSaveBytes saves the key-value pairs in a transaction.
func (kv *etcdKV) MultiSaveBytes(ctx context.Context, kvs map[string][]byte) error {
	start := time.Now()
	ops := make([]clientv3.Op, 0, len(kvs))
	var keys []string
	for key, value := range kvs {
		keys = append(keys, key)
		ops = append(ops, clientv3.OpPut(kv.GetPath(key), string(value)))
	}

	ctx1, cancel := getContextWithTimeout(ctx, kv.requestTimeout)
	defer cancel()

	CheckTnxBytesValueSizeAndWarn(ctx, kvs)
	_, err := kv.executeTxn(kv.getTxnWithCmp(ctx1), ops...)
	if err != nil {
		mlog.Warn(ctx, "Etcd MultiSaveBytes err", mlog.Strings("keys", lo.Keys(kvs)), mlog.Int("len", len(kvs)), mlog.Err(err))
	}
	CheckElapseAndWarn(ctx, start, "Slow etcd operation multi save", mlog.Strings("keys", keys))
	return err
}

// RemoveWithPrefix removes the keys with given prefix.
func (kv *etcdKV) RemoveWithPrefix(ctx context.Context, prefix string) error {
	start := time.Now()
	key := kv.GetPath(prefix)
	ctx1, cancel := getContextWithTimeout(ctx, kv.requestTimeout)
	defer cancel()

	_, err := kv.removeEtcdMeta(ctx1, key, clientv3.WithPrefix())
	CheckElapseAndWarn(ctx, start, "Slow etcd operation remove with prefix", mlog.String("prefix", prefix))
	return err
}

// Remove removes the key.
func (kv *etcdKV) Remove(ctx context.Context, key string) error {
	start := time.Now()
	key = kv.GetPath(key)
	ctx1, cancel := getContextWithTimeout(ctx, kv.requestTimeout)
	defer cancel()

	_, err := kv.removeEtcdMeta(ctx1, key)
	CheckElapseAndWarn(ctx, start, "Slow etcd operation remove", mlog.String("key", key))
	return err
}

// MultiRemove removes the keys in a transaction.
func (kv *etcdKV) MultiRemove(ctx context.Context, keys []string) error {
	start := time.Now()
	ops := make([]clientv3.Op, 0, len(keys))
	for _, key := range keys {
		ops = append(ops, clientv3.OpDelete(kv.GetPath(key)))
	}

	ctx1, cancel := getContextWithTimeout(ctx, kv.requestTimeout)
	defer cancel()

	_, err := kv.executeTxn(kv.getTxnWithCmp(ctx1), ops...)
	if err != nil {
		mlog.Warn(ctx, "Etcd MultiRemove error", mlog.Strings("keys", keys), mlog.Int("len", len(keys)), mlog.Err(err))
	}
	CheckElapseAndWarn(ctx, start, "Slow etcd operation multi remove", mlog.Strings("keys", keys))
	return err
}

// MultiSaveAndRemove saves the key-value pairs and removes the keys in a transaction.
func (kv *etcdKV) MultiSaveAndRemove(ctx context.Context, saves map[string]string, removals []string, preds ...predicates.Predicate) error {
	cmps, err := parsePredicates(kv.rootPath, preds...)
	if err != nil {
		return err
	}

	start := time.Now()
	ops := make([]clientv3.Op, 0, len(saves)+len(removals))
	// use complement to remove keys that are not in saves
	saveKeys := typeutil.NewSet(lo.Keys(saves)...)
	removeKeys := typeutil.NewSet(removals...)
	removals = removeKeys.Complement(saveKeys).Collect()
	for _, keyDelete := range removals {
		ops = append(ops, clientv3.OpDelete(kv.GetPath(keyDelete)))
	}

	var keys []string
	for key, value := range saves {
		keys = append(keys, key)
		ops = append(ops, clientv3.OpPut(kv.GetPath(key), value))
	}

	ctx1, cancel := getContextWithTimeout(ctx, kv.requestTimeout)
	defer cancel()

	resp, err := kv.executeTxn(kv.getTxnWithCmp(ctx1, cmps...), ops...)
	if err != nil {
		mlog.Warn(ctx, "Etcd MultiSaveAndRemove error",
			mlog.Strings("saveKeys", lo.Keys(saves)),
			mlog.Strings("removes", removals),
			mlog.Int("saveLength", len(saves)),
			mlog.Int("removeLength", len(removals)),
			mlog.Err(err))
		return err
	}
	CheckElapseAndWarn(ctx, start, "Slow etcd operation multi save and remove", mlog.Strings("keys", keys))
	if !resp.Succeeded {
		mlog.Warn(context.TODO(), "failed to executeTxn", mlog.Any("resp", resp))
		return errors.Mark(merr.WrapErrIoFailedReason("failed to execute transaction"), predicates.ErrNotMet)
	}
	return nil
}

// MultiSaveBytesAndRemove saves the key-value pairs and removes the keys in a transaction.
func (kv *etcdKV) MultiSaveBytesAndRemove(ctx context.Context, saves map[string][]byte, removals []string) error {
	start := time.Now()
	ops := make([]clientv3.Op, 0, len(saves)+len(removals))
	var keys []string
	for _, keyDelete := range removals {
		ops = append(ops, clientv3.OpDelete(kv.GetPath(keyDelete)))
	}

	for key, value := range saves {
		keys = append(keys, key)
		ops = append(ops, clientv3.OpPut(kv.GetPath(key), string(value)))
	}

	ctx1, cancel := getContextWithTimeout(ctx, kv.requestTimeout)
	defer cancel()

	_, err := kv.executeTxn(kv.getTxnWithCmp(ctx1), ops...)
	if err != nil {
		mlog.Warn(ctx, "Etcd MultiSaveBytesAndRemove error",
			mlog.Strings("saveKeys", lo.Keys(saves)),
			mlog.Strings("removes", removals),
			mlog.Int("saveLength", len(saves)),
			mlog.Int("removeLength", len(removals)),
			mlog.Err(err))
	}
	CheckElapseAndWarn(ctx, start, "Slow etcd operation multi save and remove", mlog.Strings("keys", keys))
	return err
}

// Watch starts watching a key, returns a watch channel.
func (kv *etcdKV) Watch(ctx context.Context, key string) clientv3.WatchChan {
	start := time.Now()
	key = kv.GetPath(key)
	rch := kv.client.Watch(context.Background(), key, clientv3.WithCreatedNotify())
	CheckElapseAndWarn(ctx, start, "Slow etcd operation watch", mlog.String("key", key))
	return rch
}

// WatchWithPrefix starts watching a key with prefix, returns a watch channel.
func (kv *etcdKV) WatchWithPrefix(ctx context.Context, key string) clientv3.WatchChan {
	start := time.Now()
	key = kv.GetPath(key)
	rch := kv.client.Watch(context.Background(), key, clientv3.WithPrefix(), clientv3.WithCreatedNotify())
	CheckElapseAndWarn(ctx, start, "Slow etcd operation watch with prefix", mlog.String("key", key))
	return rch
}

// WatchWithRevision starts watching a key with revision, returns a watch channel.
func (kv *etcdKV) WatchWithRevision(ctx context.Context, key string, revision int64) clientv3.WatchChan {
	start := time.Now()
	key = kv.GetPath(key)
	rch := kv.client.Watch(context.Background(), key, clientv3.WithPrefix(), clientv3.WithPrevKV(), clientv3.WithRev(revision))
	CheckElapseAndWarn(ctx, start, "Slow etcd operation watch with revision", mlog.String("key", key))
	return rch
}

// WalkPrefixPage reads one page of the keys under prefix: up to limit keys
// (0: no limit, as for WalkWithPrefix's paginationSize) after the key after
// (relative to the root path; "" starts at the prefix), in ascending key order, at revision (0 reads the latest). It passes
// relative keys to fn and returns the revision it read and whether more keys
// follow. A walk over several pages passes the first page's revision to the
// later ones, so every page reads one snapshot. If etcd has compacted
// revision, the read fails with an merr IO failure that errors.Is also
// matches to kv.ErrCompacted.
func (kv *etcdKV) WalkPrefixPage(ctx context.Context, prefix, after string, limit int, revision int64,
	fn func(key, value []byte) error,
) (int64, bool, error) {
	start := time.Now()
	fullPrefix := kv.GetPath(prefix)
	from := fullPrefix
	if after != "" {
		from = kv.GetPath(after) + "\x00"
	}
	opts := []clientv3.OpOption{
		clientv3.WithSort(clientv3.SortByKey, clientv3.SortAscend),
		clientv3.WithLimit(int64(limit)),
		clientv3.WithRange(clientv3.GetPrefixRangeEnd(fullPrefix)),
	}
	if revision > 0 {
		opts = append(opts, clientv3.WithRev(revision))
	}
	ctx1, cancel := getContextWithTimeout(ctx, kv.requestTimeout)
	resp, err := kv.getEtcdMeta(ctx1, from, opts...)
	cancel()
	if err != nil {
		return 0, false, err
	}
	for _, item := range resp.Kvs {
		if err := fn(kv.trimRootPath(item.Key), item.Value); err != nil {
			return 0, false, err
		}
	}
	CheckElapseAndWarn(ctx, start, "Slow etcd operation(WalkPrefixPage)", mlog.String("prefix", fullPrefix))
	// With WithRev the header carries the store's current revision, not the
	// one read.
	if revision == 0 {
		revision = resp.Header.Revision
	}
	return revision, resp.More, nil
}

// WatchWithPrefixFromRevision watches keys under prefix starting at revision
// (0 starts at the current revision). Unlike WatchWithRevision, the watch
// ends when ctx is done. Event keys are absolute.
func (kv *etcdKV) WatchWithPrefixFromRevision(ctx context.Context, prefix string, revision int64) clientv3.WatchChan {
	opts := []clientv3.OpOption{clientv3.WithPrefix()}
	if revision > 0 {
		opts = append(opts, clientv3.WithRev(revision))
	}
	return kv.client.Watch(ctx, kv.GetPath(prefix), opts...)
}

// trimRootPath returns the part of an absolute etcd key below the root path,
// without copying it.
func (kv *etcdKV) trimRootPath(key []byte) []byte {
	// GetPath accepts a root path with or without a trailing "/".
	root := strings.TrimSuffix(kv.rootPath, "/")
	if len(key) > len(root) && string(key[:len(root)]) == root && key[len(root)] == '/' {
		return key[len(root)+1:]
	}
	return key
}

// MultiSaveAndRemoveWithPrefix saves kv in @saves and removes the keys with given prefix in @removals.
func (kv *etcdKV) MultiSaveAndRemoveWithPrefix(ctx context.Context, saves map[string]string, removals []string, preds ...predicates.Predicate) error {
	cmps, err := parsePredicates(kv.rootPath, preds...)
	if err != nil {
		return err
	}

	start := time.Now()
	ops := make([]clientv3.Op, 0, len(saves))
	for _, keyDelete := range removals {
		ops = append(ops, clientv3.OpDelete(kv.GetPath(keyDelete), clientv3.WithPrefix()))
	}

	var keys []string
	for key, value := range saves {
		keys = append(keys, key)
		ops = append(ops, clientv3.OpPut(kv.GetPath(key), value))
	}

	ctx1, cancel := getContextWithTimeout(ctx, kv.requestTimeout)
	defer cancel()

	resp, err := kv.executeTxn(kv.getTxnWithCmp(ctx1, cmps...), ops...)
	if err != nil {
		mlog.Warn(ctx, "Etcd MultiSaveAndRemoveWithPrefix error",
			mlog.Strings("saveKeys", lo.Keys(saves)),
			mlog.Strings("removes", removals),
			mlog.Int("saveLength", len(saves)),
			mlog.Int("removeLength", len(removals)),
			mlog.Err(err))
		return err
	}
	CheckElapseAndWarn(ctx, start, "Slow etcd operation multi save and move with prefix", mlog.Strings("keys", keys))
	if !resp.Succeeded {
		return errors.Mark(merr.WrapErrIoFailedReason("failed to execute transaction"), predicates.ErrNotMet)
	}
	return nil
}

// MultiSaveAndRemoveKeysAndPrefixes saves @saves, removes the exact keys in
// @removals and every key under each prefix in @prefixRemovals, in one txn
// guarded by @preds.
func (kv *etcdKV) MultiSaveAndRemoveKeysAndPrefixes(ctx context.Context, saves map[string]string, removals []string,
	prefixRemovals []string, preds ...predicates.Predicate,
) error {
	cmps, err := parsePredicates(kv.rootPath, preds...)
	if err != nil {
		return err
	}

	start := time.Now()
	ops := make([]clientv3.Op, 0, len(saves)+len(removals)+len(prefixRemovals))
	// use complement to remove keys that are not in saves
	removals = typeutil.NewSet(removals...).Complement(typeutil.NewSet(lo.Keys(saves)...)).Collect()
	for _, key := range removals {
		ops = append(ops, clientv3.OpDelete(kv.GetPath(key)))
	}
	for _, prefix := range prefixRemovals {
		ops = append(ops, clientv3.OpDelete(kv.GetPath(prefix), clientv3.WithPrefix()))
	}
	for key, value := range saves {
		ops = append(ops, clientv3.OpPut(kv.GetPath(key), value))
	}

	ctx1, cancel := getContextWithTimeout(ctx, kv.requestTimeout)
	defer cancel()

	resp, err := kv.executeTxn(kv.getTxnWithCmp(ctx1, cmps...), ops...)
	if err != nil {
		mlog.Warn(ctx, "Etcd MultiSaveAndRemoveKeysAndPrefixes error",
			mlog.Strings("saveKeys", lo.Keys(saves)),
			mlog.Strings("removes", removals),
			mlog.Strings("prefixRemoves", prefixRemovals),
			mlog.Err(err))
		return err
	}
	CheckElapseAndWarn(ctx, start, "Slow etcd operation multi save and remove keys and prefixes",
		mlog.Strings("keys", lo.Keys(saves)))
	if !resp.Succeeded {
		return errors.Mark(merr.WrapErrIoFailedReason("failed to execute transaction"), predicates.ErrNotMet)
	}
	return nil
}

// MultiSaveBytesAndRemoveWithPrefix saves kv in @saves and removes the keys with given prefix in @removals.
func (kv *etcdKV) MultiSaveBytesAndRemoveWithPrefix(ctx context.Context, saves map[string][]byte, removals []string) error {
	start := time.Now()
	ops := make([]clientv3.Op, 0, len(saves))
	var keys []string
	for key, value := range saves {
		keys = append(keys, key)
		ops = append(ops, clientv3.OpPut(kv.GetPath(key), string(value)))
	}

	for _, keyDelete := range removals {
		ops = append(ops, clientv3.OpDelete(kv.GetPath(keyDelete), clientv3.WithPrefix()))
	}

	ctx1, cancel := getContextWithTimeout(ctx, kv.requestTimeout)
	defer cancel()

	_, err := kv.executeTxn(kv.getTxnWithCmp(ctx1), ops...)
	if err != nil {
		mlog.Warn(ctx, "Etcd MultiSaveBytesAndRemoveWithPrefix error",
			mlog.Strings("saveKeys", lo.Keys(saves)),
			mlog.Strings("removes", removals),
			mlog.Int("saveLength", len(saves)),
			mlog.Int("removeLength", len(removals)),
			mlog.Err(err))
	}
	CheckElapseAndWarn(ctx, start, "Slow etcd operation multi save and move with prefix", mlog.Strings("keys", keys))
	return err
}

// CompareVersionAndSwap compares the existing key-value's version with version, and if
// they are equal, the target is stored in etcd.
func (kv *etcdKV) CompareVersionAndSwap(ctx context.Context, key string, source int64, target string) (bool, error) {
	start := time.Now()
	ctx1, cancel := getContextWithTimeout(ctx, kv.requestTimeout)
	defer cancel()
	resp, err := kv.executeTxn(kv.getTxnWithCmp(ctx1,
		clientv3.Compare(clientv3.Version(kv.GetPath(key)), "=", source)),
		clientv3.OpPut(kv.GetPath(key), target))
	if err != nil {
		return false, err
	}
	CheckElapseAndWarn(ctx, start, "Slow etcd operation compare version and swap", mlog.String("key", key))
	return resp.Succeeded, nil
}

// CompareVersionAndSwapBytes compares the existing key-value's version with version, and if
// they are equal, the target is stored in etcd.
func (kv *etcdKV) CompareVersionAndSwapBytes(ctx context.Context, key string, source int64, target []byte, opts ...clientv3.OpOption) (bool, error) {
	start := time.Now()
	ctx1, cancel := getContextWithTimeout(ctx, kv.requestTimeout)
	defer cancel()
	resp, err := kv.executeTxn(kv.getTxnWithCmp(ctx1,
		clientv3.Compare(clientv3.Version(kv.GetPath(key)), "=", source)),
		clientv3.OpPut(kv.GetPath(key), string(target), opts...))
	if err != nil {
		return false, err
	}
	CheckElapseAndWarn(ctx, start, "Slow etcd operation compare version and swap", mlog.String("key", key))
	return resp.Succeeded, nil
}

// CheckElapseAndWarn checks the elapsed time and warns if it is too long.
func CheckElapseAndWarn(ctx context.Context, start time.Time, message string, fields ...mlog.Field) bool {
	elapsed := time.Since(start)
	if elapsed.Milliseconds() > 2000 {
		mlog.Warn(ctx, message, append([]mlog.Field{mlog.String("time spent", elapsed.String())}, fields...)...)
		return true
	}
	return false
}

func CheckValueSizeAndWarn(ctx context.Context, key string, value interface{}) bool {
	size := binary.Size(value)
	if size > 102400 {
		mlog.Warn(ctx, "value size large than 100kb", mlog.String("key", key), mlog.Int("value_size(kb)", size/1024))
		return true
	}
	return false
}

func CheckTnxBytesValueSizeAndWarn(ctx context.Context, kvs map[string][]byte) bool {
	var hasWarn bool
	for key, value := range kvs {
		if CheckValueSizeAndWarn(ctx, key, value) {
			hasWarn = true
		}
	}
	return hasWarn
}

func CheckTnxStringValueSizeAndWarn(ctx context.Context, kvs map[string]string) bool {
	newKvs := make(map[string][]byte, len(kvs))
	for key, value := range kvs {
		newKvs[key] = []byte(value)
	}

	return CheckTnxBytesValueSizeAndWarn(ctx, newKvs)
}

func (kv *etcdKV) getEtcdMeta(ctx context.Context, key string, opts ...clientv3.OpOption) (*clientv3.GetResponse, error) {
	ctx1, cancel := context.WithTimeout(ctx, kv.requestTimeout)
	defer cancel()

	start := timerecord.NewTimeRecorder("getEtcdMeta")
	resp, err := kv.client.Get(ctx1, key, opts...)
	elapsed := start.ElapseSpan()
	metrics.MetaOpCounter.WithLabelValues(metrics.MetaGetLabel, metrics.TotalLabel).Inc()

	// cal meta kv size
	if err == nil && resp != nil {
		totalSize := 0
		for _, v := range resp.Kvs {
			totalSize += binary.Size(v)
		}
		metrics.MetaKvSize.WithLabelValues(metrics.MetaGetLabel).Observe(float64(totalSize))
		metrics.MetaRequestLatency.WithLabelValues(metrics.MetaGetLabel).Observe(float64(elapsed.Milliseconds()))
		metrics.MetaOpCounter.WithLabelValues(metrics.MetaGetLabel, metrics.SuccessLabel).Inc()
	} else {
		metrics.MetaOpCounter.WithLabelValues(metrics.MetaGetLabel, metrics.FailLabel).Inc()
	}
	// translate the raw etcd/grpc transport error into a typed merr at this
	// boundary so callers never receive an untyped error (key-not-found is
	// classified by the callers via resp.Count).
	if err == nil {
		return resp, nil
	}
	wrapped := merr.WrapErrIoFailed(key, err)
	return resp, markCompacted(err, wrapped)
}

func (kv *etcdKV) putEtcdMeta(ctx context.Context, key, val string, opts ...clientv3.OpOption) (*clientv3.PutResponse, error) {
	ctx1, cancel := context.WithTimeout(ctx, kv.requestTimeout)
	defer cancel()

	start := timerecord.NewTimeRecorder("putEtcdMeta")
	resp, err := kv.client.Put(ctx1, key, val, opts...)
	elapsed := start.ElapseSpan()
	metrics.MetaOpCounter.WithLabelValues(metrics.MetaPutLabel, metrics.TotalLabel).Inc()
	if err == nil {
		metrics.MetaKvSize.WithLabelValues(metrics.MetaPutLabel).Observe(float64(len(val)))
		metrics.MetaRequestLatency.WithLabelValues(metrics.MetaPutLabel).Observe(float64(elapsed.Milliseconds()))
		metrics.MetaOpCounter.WithLabelValues(metrics.MetaPutLabel, metrics.SuccessLabel).Inc()
	} else {
		metrics.MetaOpCounter.WithLabelValues(metrics.MetaPutLabel, metrics.FailLabel).Inc()
	}

	return resp, merr.WrapErrIoFailed(key, err)
}

func (kv *etcdKV) removeEtcdMeta(ctx context.Context, key string, opts ...clientv3.OpOption) (*clientv3.DeleteResponse, error) {
	ctx1, cancel := context.WithTimeout(ctx, kv.requestTimeout)
	defer cancel()

	start := timerecord.NewTimeRecorder("removeEtcdMeta")
	resp, err := kv.client.Delete(ctx1, key, opts...)
	elapsed := start.ElapseSpan()
	metrics.MetaOpCounter.WithLabelValues(metrics.MetaRemoveLabel, metrics.TotalLabel).Inc()

	if err == nil {
		metrics.MetaRequestLatency.WithLabelValues(metrics.MetaRemoveLabel).Observe(float64(elapsed.Milliseconds()))
		metrics.MetaOpCounter.WithLabelValues(metrics.MetaRemoveLabel, metrics.SuccessLabel).Inc()
	} else {
		metrics.MetaOpCounter.WithLabelValues(metrics.MetaRemoveLabel, metrics.FailLabel).Inc()
	}

	return resp, merr.WrapErrIoFailed(key, err)
}

func (kv *etcdKV) getTxnWithCmp(ctx context.Context, cmp ...clientv3.Cmp) clientv3.Txn {
	return kv.client.Txn(ctx).If(cmp...)
}

func (kv *etcdKV) executeTxn(txn clientv3.Txn, ops ...clientv3.Op) (*clientv3.TxnResponse, error) {
	start := timerecord.NewTimeRecorder("executeTxn")

	resp, err := txn.Then(ops...).Commit()
	elapsed := start.ElapseSpan()
	metrics.MetaOpCounter.WithLabelValues(metrics.MetaTxnLabel, metrics.TotalLabel).Inc()

	if err == nil && resp.Succeeded {
		// cal put meta kv size
		totalPutSize := 0
		for _, op := range ops {
			if op.IsPut() {
				totalPutSize += binary.Size(op.ValueBytes())
			}
		}
		metrics.MetaKvSize.WithLabelValues(metrics.MetaPutLabel).Observe(float64(totalPutSize))

		// cal get meta kv size
		totalGetSize := 0
		for _, rp := range resp.Responses {
			if rp.GetResponseRange() != nil {
				for _, v := range rp.GetResponseRange().Kvs {
					totalGetSize += binary.Size(v)
				}
			}
		}
		metrics.MetaKvSize.WithLabelValues(metrics.MetaGetLabel).Observe(float64(totalGetSize))
		metrics.MetaRequestLatency.WithLabelValues(metrics.MetaTxnLabel).Observe(float64(elapsed.Milliseconds()))
		metrics.MetaOpCounter.WithLabelValues(metrics.MetaTxnLabel, metrics.SuccessLabel).Inc()
	} else {
		metrics.MetaOpCounter.WithLabelValues(metrics.MetaTxnLabel, metrics.FailLabel).Inc()
	}

	if err != nil {
		// Keep the existing IO classification at this boundary, but retain the
		// driver cause so callers can distinguish transient etcd errors.
		err = merr.WrapErrIoFailedErr(err, "execute etcd txn failed")
	}
	return resp, err
}

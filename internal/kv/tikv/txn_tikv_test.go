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

package tikv

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	tikverr "github.com/tikv/client-go/v2/error"
	tikv "github.com/tikv/client-go/v2/kv"
	"github.com/tikv/client-go/v2/txnkv"
	"github.com/tikv/client-go/v2/txnkv/transaction"
	"golang.org/x/exp/maps"

	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
)

func TestTiKVLoad(te *testing.T) {
	te.Run("kv SaveAndLoad", func(t *testing.T) {
		rootPath := "/tikv/test/root/saveandload"
		kv := NewTiKV(txnClient, rootPath)
		err := kv.RemoveWithPrefix(context.TODO(), "")
		require.NoError(t, err)

		defer kv.Close()
		defer kv.RemoveWithPrefix(context.TODO(), "")

		saveAndLoadTests := []struct {
			key   string
			value string
		}{
			{"test1", "value1"},
			{"test2", "value2"},
			{"test1/a", "value_a"},
			{"test1/b", "value_b"},
		}

		for i, test := range saveAndLoadTests {
			if i < 4 {
				err = kv.Save(context.TODO(), test.key, test.value)
				assert.NoError(t, err)
			}

			val, err := kv.Load(context.TODO(), test.key)
			assert.NoError(t, err)
			assert.Equal(t, test.value, val)
		}

		invalidLoadTests := []struct {
			invalidKey string
		}{
			{"t"},
			{"a"},
			{"test1a"},
		}

		for _, test := range invalidLoadTests {
			val, err := kv.Load(context.TODO(), test.invalidKey)
			assert.Error(t, err)
			assert.Zero(t, val)
		}

		loadPrefixTests := []struct {
			prefix string

			expectedKeys   []string
			expectedValues []string
			expectedError  error
		}{
			{"test", []string{
				kv.GetPath("test1"),
				kv.GetPath("test2"),
				kv.GetPath("test1/a"),
				kv.GetPath("test1/b"),
			}, []string{"value1", "value2", "value_a", "value_b"}, nil},
			{"test1", []string{
				kv.GetPath("test1"),
				kv.GetPath("test1/a"),
				kv.GetPath("test1/b"),
			}, []string{"value1", "value_a", "value_b"}, nil},
			{"test2", []string{kv.GetPath("test2")}, []string{"value2"}, nil},
			{"", []string{
				kv.GetPath("test1"),
				kv.GetPath("test2"),
				kv.GetPath("test1/a"),
				kv.GetPath("test1/b"),
			}, []string{"value1", "value2", "value_a", "value_b"}, nil},
			{"test1/a", []string{kv.GetPath("test1/a")}, []string{"value_a"}, nil},
			{"a", []string{}, []string{}, nil},
			{"root", []string{}, []string{}, nil},
			{"/tikv/test/root", []string{}, []string{}, nil},
		}

		for _, test := range loadPrefixTests {
			actualKeys, actualValues, err := kv.LoadWithPrefix(context.TODO(), test.prefix)
			assert.ElementsMatch(t, test.expectedKeys, actualKeys)
			assert.ElementsMatch(t, test.expectedValues, actualValues)
			assert.Equal(t, test.expectedError, err)
		}

		removeTests := []struct {
			validKey   string
			invalidKey string
		}{
			{"test1", "abc"},
			{"test1/a", "test1/lskfjal"},
			{"test1/b", "test1/b"},
			{"test2", "-"},
		}

		for _, test := range removeTests {
			err = kv.Remove(context.TODO(), test.validKey)
			assert.NoError(t, err)

			_, err = kv.Load(context.TODO(), test.validKey)
			assert.Error(t, err)

			err = kv.Remove(context.TODO(), test.validKey)
			assert.NoError(t, err)
			err = kv.Remove(context.TODO(), test.invalidKey)
			assert.NoError(t, err)
		}
	})

	te.Run("kv MultiSaveAndMultiLoad", func(t *testing.T) {
		rootPath := "/tikv/test/root/multi_save_and_multi_load"
		kv := NewTiKV(txnClient, rootPath)

		defer kv.Close()
		defer kv.RemoveWithPrefix(context.TODO(), "")

		multiSaveTests := map[string]string{
			"key_1":      "value_1",
			"key_2":      "value_2",
			"key_3/a":    "value_3a",
			"multikey_1": "multivalue_1",
			"multikey_2": "multivalue_2",
			"_":          "other",
		}

		err := kv.MultiSave(context.TODO(), multiSaveTests)
		assert.NoError(t, err)
		for k, v := range multiSaveTests {
			actualV, err := kv.Load(context.TODO(), k)
			assert.NoError(t, err)
			assert.Equal(t, v, actualV)
		}

		multiLoadTests := []struct {
			inputKeys      []string
			expectedValues []string
		}{
			{[]string{"key_1"}, []string{"value_1"}},
			{[]string{"key_1", "key_2", "key_3/a"}, []string{"value_1", "value_2", "value_3a"}},
			{[]string{"multikey_1", "multikey_2"}, []string{"multivalue_1", "multivalue_2"}},
			{[]string{"_"}, []string{"other"}},
		}

		for _, test := range multiLoadTests {
			vs, err := kv.MultiLoad(context.TODO(), test.inputKeys)
			assert.NoError(t, err)
			assert.Equal(t, test.expectedValues, vs)
		}

		invalidMultiLoad := []struct {
			invalidKeys    []string
			expectedValues []string
		}{
			{[]string{"a", "key_1"}, []string{"", "value_1"}},
			{[]string{".....", "key_1"}, []string{"", "value_1"}},
			{[]string{"*********"}, []string{""}},
			{[]string{"key_1", "1"}, []string{"value_1", ""}},
		}

		for _, test := range invalidMultiLoad {
			vs, err := kv.MultiLoad(context.TODO(), test.invalidKeys)
			assert.Error(t, err)
			assert.Equal(t, test.expectedValues, vs)
		}

		removeWithPrefixTests := []string{
			"key_1",
			"multi",
		}

		for _, k := range removeWithPrefixTests {
			err = kv.RemoveWithPrefix(context.TODO(), k)
			assert.NoError(t, err)

			ks, vs, err := kv.LoadWithPrefix(context.TODO(), k)
			assert.Empty(t, ks)
			assert.Empty(t, vs)
			assert.NoError(t, err)
		}

		multiRemoveTests := []string{
			"key_2",
			"key_3/a",
			"multikey_2",
			"_",
		}

		err = kv.MultiRemove(context.TODO(), multiRemoveTests)
		assert.NoError(t, err)

		ks, vs, err := kv.LoadWithPrefix(context.TODO(), "")
		assert.NoError(t, err)
		assert.Empty(t, ks)
		assert.Empty(t, vs)

		multiSaveAndRemoveTests := []struct {
			multiSaves   map[string]string
			multiRemoves []string
		}{
			{map[string]string{"key_1": "value_1"}, []string{}},
			{map[string]string{"key_2": "value_2"}, []string{"key_1"}},
			{map[string]string{"key_3/a": "value_3a"}, []string{"key_2"}},
			{map[string]string{"multikey_1": "multivalue_1"}, []string{}},
			{map[string]string{"multikey_2": "multivalue_2"}, []string{"multikey_1", "key_3/a"}},
			{make(map[string]string), []string{"multikey_2"}},
		}
		for _, test := range multiSaveAndRemoveTests {
			err = kv.MultiSaveAndRemove(context.TODO(), test.multiSaves, test.multiRemoves)
			assert.NoError(t, err)
		}

		ks, vs, err = kv.LoadWithPrefix(context.TODO(), "")
		assert.NoError(t, err)
		assert.Empty(t, ks)
		assert.Empty(t, vs)
	})

	te.Run("kv MultiSaveAndRemoveWithPrefix", func(t *testing.T) {
		rootPath := "/tikv/test/root/multi_remove_with_prefix"
		kv := NewTiKV(txnClient, rootPath)
		defer kv.Close()
		defer kv.RemoveWithPrefix(context.TODO(), "")

		prepareTests := map[string]string{
			"x/abc/1": "1",
			"x/abc/2": "2",
			"x/def/1": "10",
			"x/def/2": "20",
			"x/den/1": "100",
			"x/den/2": "200",
		}

		// MultiSaveAndRemoveWithPrefix
		err := kv.MultiSave(context.TODO(), prepareTests)
		require.NoError(t, err)
		multiSaveAndRemoveWithPrefixTests := []struct {
			multiSave map[string]string
			prefix    []string

			loadPrefix         string
			lengthBeforeRemove int
			lengthAfterRemove  int
		}{
			{map[string]string{}, []string{"x/abc", "x/def", "x/den"}, "x", 6, 0},
			{map[string]string{"y/a": "vvv", "y/b": "vvv"}, []string{}, "y", 0, 2},
			{map[string]string{"y/c": "vvv"}, []string{}, "y", 2, 3},
			{map[string]string{"p/a": "vvv"}, []string{"y/a", "y"}, "y", 3, 0},
			{map[string]string{}, []string{"p"}, "p", 1, 0},
		}

		for _, test := range multiSaveAndRemoveWithPrefixTests {
			k, _, err := kv.LoadWithPrefix(context.TODO(), test.loadPrefix)
			assert.NoError(t, err)
			assert.Equal(t, test.lengthBeforeRemove, len(k))

			err = kv.MultiSaveAndRemoveWithPrefix(context.TODO(), test.multiSave, test.prefix)
			assert.NoError(t, err)

			k, _, err = kv.LoadWithPrefix(context.TODO(), test.loadPrefix)
			assert.NoError(t, err)
			assert.Equal(t, test.lengthAfterRemove, len(k))
		}
	})

	te.Run("kv failed to start txn", func(t *testing.T) {
		origSleep := writeTxnRetrySleep
		writeTxnRetrySleep = time.Millisecond
		defer func() {
			writeTxnRetrySleep = origSleep
		}()
		rootPath := "/tikv/test/root/start_exn"
		kv := NewTiKV(txnClient, rootPath)
		defer kv.Close()

		beginTxn = func(txn *txnkv.Client) (*transaction.KVTxn, error) {
			return nil, errors.New("bad txn!")
		}
		defer func() {
			beginTxn = tiTxnBegin
		}()
		err := kv.Save(context.TODO(), "key1", "v1")
		assert.Error(t, err)
		err = kv.MultiSave(context.TODO(), map[string]string{"A/100": "v1"})
		assert.Error(t, err)
		err = kv.Remove(context.TODO(), "key1")
		assert.Error(t, err)
		err = kv.MultiRemove(context.TODO(), []string{"key_1", "key_2"})
		assert.Error(t, err)
		err = kv.MultiSaveAndRemove(context.TODO(), map[string]string{"key_1": "value_1"}, []string{})
		assert.Error(t, err)
		err = kv.MultiSaveAndRemoveWithPrefix(context.TODO(), map[string]string{"y/c": "vvv"}, []string{"/"})
		assert.Error(t, err)
	})

	te.Run("kv failed to commit txn", func(t *testing.T) {
		origSleep := writeTxnRetrySleep
		writeTxnRetrySleep = time.Millisecond
		defer func() {
			writeTxnRetrySleep = origSleep
		}()
		rootPath := "/tikv/test/root/commit_txn"
		kv := NewTiKV(txnClient, rootPath)
		defer kv.Close()

		commitTxn = func(ctx context.Context, txn *transaction.KVTxn) error {
			return errors.New("bad txn commit!")
		}
		defer func() {
			commitTxn = tiTxnCommit
		}()
		var err error
		err = kv.Save(context.TODO(), "key1", "v1")
		assert.Error(t, err)
		err = kv.MultiSave(context.TODO(), map[string]string{"A/100": "v1"})
		assert.Error(t, err)
		err = kv.Remove(context.TODO(), "key1")
		assert.Error(t, err)
		err = kv.MultiRemove(context.TODO(), []string{"key_1", "key_2"})
		assert.Error(t, err)
		err = kv.MultiSaveAndRemove(context.TODO(), map[string]string{"key_1": "value_1"}, []string{})
		assert.Error(t, err)
		err = kv.MultiSaveAndRemoveWithPrefix(context.TODO(), map[string]string{"y/c": "vvv"}, []string{"/"})
		assert.Error(t, err)
	})
}

func TestWalkWithPagination(t *testing.T) {
	rootPath := "/tikv/test/root/pagination"
	kv := NewTiKV(txnClient, rootPath)

	defer kv.Close()
	defer kv.RemoveWithPrefix(context.TODO(), "")

	kvs := map[string]string{
		"A/100":    "v1",
		"AA/100":   "v2",
		"AB/100":   "v3",
		"AB/2/100": "v4",
		"B/100":    "v5",
	}

	err := kv.MultiSave(context.TODO(), kvs)
	assert.NoError(t, err)
	for k, v := range kvs {
		actualV, err := kv.Load(context.TODO(), k)
		assert.NoError(t, err)
		assert.Equal(t, v, actualV)
	}

	t.Run("apply function error ", func(t *testing.T) {
		callbackErr := errors.New("callback stopped")
		err = kv.WalkWithPrefix(context.TODO(), "A", 5, func(key []byte, value []byte) error {
			return callbackErr
		})
		require.EqualError(t, err, callbackErr.Error())
	})

	t.Run("get with non-exist prefix ", func(t *testing.T) {
		err = kv.WalkWithPrefix(context.TODO(), "non-exist-prefix", 5, func(key []byte, value []byte) error {
			return nil
		})
		assert.NoError(t, err)
	})

	t.Run("with different pagination", func(t *testing.T) {
		testFn := func(pagination int) {
			expected := map[string]string{
				"A/100":    "v1",
				"AA/100":   "v2",
				"AB/100":   "v3",
				"AB/2/100": "v4",
			}

			expectedKeys := maps.Keys(expected)
			sort.Strings(expectedKeys)

			ret := make(map[string]string)
			actualKeys := make([]string, 0)

			err = kv.WalkWithPrefix(context.TODO(), "A", pagination, func(key []byte, value []byte) error {
				k := string(key)
				k = k[len(rootPath)+1:]
				ret[k] = string(value)
				actualKeys = append(actualKeys, k)
				return nil
			})

			assert.NoError(t, err)
			assert.Equal(t, expected, ret, fmt.Errorf("pagination: %d", pagination))
			// Ignore the order.
			assert.ElementsMatch(t, expectedKeys, actualKeys, fmt.Errorf("pagination: %d", pagination))
		}

		for p := -1; p < 6; p++ {
			testFn(p)
		}
		testFn(-100)
		testFn(100)
	})
}

func TestElapse(t *testing.T) {
	start := time.Now()
	isElapse := CheckElapseAndWarn(start, "err message")
	assert.Equal(t, isElapse, false)

	time.Sleep(2001 * time.Millisecond)
	isElapse = CheckElapseAndWarn(start, "err message")
	assert.Equal(t, isElapse, true)
}

func TestHas(t *testing.T) {
	rootPath := "/tikv/test/root/pagination"
	kv := NewTiKV(txnClient, rootPath)
	err := kv.RemoveWithPrefix(context.TODO(), "")
	require.NoError(t, err)

	defer kv.Close()
	defer kv.RemoveWithPrefix(context.TODO(), "")

	has, err := kv.Has(context.TODO(), "key1")
	assert.NoError(t, err)
	assert.False(t, has)

	err = kv.Save(context.TODO(), "key1", "value1")
	assert.NoError(t, err)

	err = kv.Save(context.TODO(), "key1", EmptyValueString)
	assert.Error(t, err)

	has, err = kv.Has(context.TODO(), "key1")
	assert.NoError(t, err)
	assert.True(t, has)

	err = kv.Remove(context.TODO(), "key1")
	assert.NoError(t, err)

	has, err = kv.Has(context.TODO(), "key1")
	assert.NoError(t, err)
	assert.False(t, has)
}

func TestHasPrefix(t *testing.T) {
	rootPath := "/etcd/test/root/hasprefix"
	kv := NewTiKV(txnClient, rootPath)
	err := kv.RemoveWithPrefix(context.TODO(), "")
	require.NoError(t, err)

	defer kv.Close()
	defer kv.RemoveWithPrefix(context.TODO(), "")

	has, err := kv.HasPrefix(context.TODO(), "key")
	assert.NoError(t, err)
	assert.False(t, has)

	err = kv.Save(context.TODO(), "key1", "value1")
	assert.NoError(t, err)

	has, err = kv.HasPrefix(context.TODO(), "key")
	assert.NoError(t, err)
	assert.True(t, has)

	err = kv.Remove(context.TODO(), "key1")
	assert.NoError(t, err)

	has, err = kv.HasPrefix(context.TODO(), "key")
	assert.NoError(t, err)
	assert.False(t, has)
}

func TestEmptyKey(t *testing.T) {
	rootPath := "/etcd/test/root/loadempty"
	kv := NewTiKV(txnClient, rootPath)
	err := kv.RemoveWithPrefix(context.TODO(), "")
	require.NoError(t, err)

	defer kv.Close()
	defer kv.RemoveWithPrefix(context.TODO(), "")

	has, err := kv.HasPrefix(context.TODO(), "key")
	assert.NoError(t, err)
	assert.False(t, has)

	err = kv.Save(context.TODO(), "key", "")
	assert.NoError(t, err)

	has, err = kv.HasPrefix(context.TODO(), "key")
	assert.NoError(t, err)
	assert.True(t, has)

	val, err := kv.Load(context.TODO(), "key")
	assert.NoError(t, err)
	assert.Equal(t, val, "")

	_, vals, err := kv.LoadWithPrefix(context.TODO(), "key")
	assert.NoError(t, err)
	assert.Equal(t, vals[0], "")

	vals, err = kv.MultiLoad(context.TODO(), []string{"key"})
	assert.NoError(t, err)
	assert.Equal(t, vals[0], "")

	var res string
	nothing := func(key, val []byte) error {
		res = string(val)
		return nil
	}

	err = kv.WalkWithPrefix(context.TODO(), "", 1, nothing)
	assert.NoError(t, err)
	assert.Equal(t, res, "")

	multiSaveTests := map[string]string{
		"key1": "",
	}
	err = kv.MultiSave(context.TODO(), multiSaveTests)
	assert.NoError(t, err)
	val, err = kv.Load(context.TODO(), "key1")
	assert.NoError(t, err)
	assert.Equal(t, val, "")

	multiSaveTests = map[string]string{
		"key2": "",
	}
	err = kv.MultiSaveAndRemove(context.TODO(), multiSaveTests, nil)
	assert.NoError(t, err)
	val, err = kv.Load(context.TODO(), "key2")
	assert.NoError(t, err)
	assert.Equal(t, val, "")

	multiSaveTests = map[string]string{
		"key3": "",
	}
	err = kv.MultiSaveAndRemoveWithPrefix(context.TODO(), multiSaveTests, nil)
	assert.NoError(t, err)
	val, err = kv.Load(context.TODO(), "key3")
	assert.NoError(t, err)
	assert.Equal(t, val, "")
}

func TestScanSize(t *testing.T) {
	kv := NewTiKV(txnClient, "/")
	scanSize := kv.snapshotScanSize
	err := kv.RemoveWithPrefix(context.TODO(), "")
	require.NoError(t, err)

	defer kv.Close()
	defer kv.RemoveWithPrefix(context.TODO(), "")

	// Test total > scansize
	keyMap := map[string]string{}
	for i := 1; i <= scanSize+100; i++ {
		a := fmt.Sprintf("%v", i)
		keyMap[a] = a
	}

	err = kv.MultiSave(context.TODO(), keyMap)
	assert.NoError(t, err)

	keys, _, err := kv.LoadWithPrefix(context.TODO(), "")
	assert.NoError(t, err)
	assert.Equal(t, len(keys), scanSize+100)

	err = kv.RemoveWithPrefix(context.TODO(), "")
	require.NoError(t, err)
}

func TestTiKVUnimplemented(t *testing.T) {
	kv := NewTiKV(txnClient, "/")
	err := kv.RemoveWithPrefix(context.TODO(), "")
	require.NoError(t, err)

	defer kv.Close()
	defer kv.RemoveWithPrefix(context.TODO(), "")

	_, err = kv.CompareVersionAndSwap(context.TODO(), "k", 1, "target")
	assert.ErrorIs(t, err, merr.ErrServiceUnimplemented)
}

// Version 0 creates a key that does not exist and leaves an existing key alone.
func TestCompareVersionAndSwapCreate(t *testing.T) {
	kv := NewTiKV(txnClient, "/tikv/test/root/cas_create")
	ctx := context.TODO()
	require.NoError(t, kv.RemoveWithPrefix(ctx, ""))
	defer kv.Close()
	defer kv.RemoveWithPrefix(ctx, "")

	ok, err := kv.CompareVersionAndSwap(ctx, "checkpoint", 0, "v1")
	require.NoError(t, err)
	assert.True(t, ok)
	value, err := kv.Load(ctx, "checkpoint")
	require.NoError(t, err)
	assert.Equal(t, "v1", value)

	ok, err = kv.CompareVersionAndSwap(ctx, "checkpoint", 0, "v2")
	require.NoError(t, err)
	assert.False(t, ok)
	value, err = kv.Load(ctx, "checkpoint")
	require.NoError(t, err)
	assert.Equal(t, "v1", value)

	// an empty value is stored as the placeholder and still counts as existing
	ok, err = kv.CompareVersionAndSwap(ctx, "empty", 0, "")
	require.NoError(t, err)
	assert.True(t, ok)
	value, err = kv.Load(ctx, "empty")
	require.NoError(t, err)
	assert.Equal(t, "", value)
	ok, err = kv.CompareVersionAndSwap(ctx, "empty", 0, "v")
	require.NoError(t, err)
	assert.False(t, ok)

	_, err = kv.CompareVersionAndSwap(ctx, "reserved", 0, EmptyValueString)
	assert.ErrorIs(t, err, merr.ErrParameterInvalid)
}

func TestLegacyEmptyValueCodec(t *testing.T) {
	kv := NewTiKV(txnClient, "/tikv/test/root/legacy_codec")
	ctx := t.Context()
	defer kv.Close()
	t.Cleanup(func() { require.NoError(t, kv.RemoveWithPrefix(context.Background(), "")) })

	// Write the historical representation directly, as an older Milvus would.
	const legacyEmpty = "__milvus_reserved_empty_tikv_value_DO_NOT_USE"
	txn, err := txnClient.Begin()
	require.NoError(t, err)
	require.NoError(t, txn.Set([]byte(kv.GetPath("empty")), []byte(legacyEmpty)))
	require.NoError(t, txn.Commit(ctx))
	const binary = "\x00\xffordinary\x00value"
	require.NoError(t, kv.Save(ctx, "binary", binary))
	value, err := kv.Load(ctx, "empty")
	require.NoError(t, err)
	require.Empty(t, value)
	require.NoError(t, kv.MultiSaveAndRemove(ctx, map[string]string{"checked": "yes"}, nil, predicates.ValueEqual("empty", "")))
	created, err := kv.CompareVersionAndSwap(ctx, "empty", 0, "replacement")
	require.NoError(t, err)
	require.False(t, created, "an empty logical value is still an existing key")

	values := make(map[string]string)
	require.NoError(t, kv.WalkWithPrefix(ctx, "", 1, func(key, value []byte) error {
		values[string(key)] = string(value)
		return nil
	}))
	require.Equal(t, map[string]string{
		kv.GetPath("empty"): "", kv.GetPath("binary"): binary, kv.GetPath("checked"): "yes",
	}, values)
	require.ErrorIs(t, kv.Save(ctx, "reserved", legacyEmpty), merr.ErrParameterInvalid)
}

// Of concurrent creations of one key exactly one succeeds, and the key keeps
// its value.
func TestCompareVersionAndSwapConcurrentCreate(t *testing.T) {
	kv := NewTiKV(txnClient, "/tikv/test/root/cas_concurrent")
	ctx := context.TODO()
	require.NoError(t, kv.RemoveWithPrefix(ctx, ""))
	defer kv.Close()
	defer kv.RemoveWithPrefix(ctx, "")

	const writers = 16
	oks := make([]bool, writers)
	errs := make([]error, writers)
	var wg sync.WaitGroup
	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			oks[i], errs[i] = kv.CompareVersionAndSwap(ctx, "checkpoint", 0, fmt.Sprintf("v%d", i))
		}(i)
	}
	wg.Wait()
	winner := -1
	for i := range oks {
		require.NoError(t, errs[i], "writer %d", i)
		if oks[i] {
			require.Equal(t, -1, winner, "writers %d and %d both created the key", winner, i)
			winner = i
		}
	}
	require.NotEqual(t, -1, winner)
	value, err := kv.Load(ctx, "checkpoint")
	require.NoError(t, err)
	assert.Equal(t, fmt.Sprintf("v%d", winner), value)
}

func TestTxnWithPredicates(t *testing.T) {
	kv := NewTiKV(txnClient, "/")
	err := kv.RemoveWithPrefix(context.TODO(), "")
	require.NoError(t, err)

	prepareKV := map[string]string{
		"lease1": "1",
		"lease2": "2",
		"empty":  "",
	}

	err = kv.MultiSave(context.TODO(), prepareKV)
	require.NoError(t, err)

	multiSaveAndRemovePredTests := []struct {
		tag           string
		multiSave     map[string]string
		preds         []predicates.Predicate
		expectSuccess bool
	}{
		{"predicate_ok", map[string]string{"a": "b"}, []predicates.Predicate{predicates.ValueEqual("lease1", "1")}, true},
		{"locked_empty", map[string]string{"a": "b"}, []predicates.Predicate{predicates.ValueEqual("empty", "")}, true},
		{"written_empty", map[string]string{"empty": ""}, []predicates.Predicate{predicates.ValueEqual("empty", "")}, true},
		{"predicate_fail", map[string]string{"a": "b"}, []predicates.Predicate{predicates.ValueEqual("lease1", "2")}, false},
		{"key_not_exist_ok", map[string]string{"a": "b"}, []predicates.Predicate{predicates.KeyNotExist("lease_absent")}, true},
		{"key_not_exist_fail", map[string]string{"a": "b"}, []predicates.Predicate{predicates.KeyNotExist("lease1")}, false},
	}

	for _, test := range multiSaveAndRemovePredTests {
		t.Run(test.tag, func(t *testing.T) {
			err := kv.MultiSaveAndRemove(context.TODO(), test.multiSave, nil, test.preds...)
			t.Log(err)
			if test.expectSuccess {
				assert.NoError(t, err)
			} else {
				assert.Error(t, err)
			}
			err = kv.MultiSaveAndRemoveWithPrefix(context.TODO(), test.multiSave, nil, test.preds...)
			if test.expectSuccess {
				assert.NoError(t, err)
			} else {
				assert.Error(t, err)
			}
		})
	}
}

func TestTxnWithKeyNotExistPredicate(t *testing.T) {
	kv := NewTiKV(txnClient, "/tikv/test/root/key_not_exist")
	ctx := context.TODO()
	err := kv.RemoveWithPrefix(ctx, "")
	require.NoError(t, err)
	defer kv.Close()
	defer kv.RemoveWithPrefix(ctx, "")

	err = kv.Save(ctx, "existing", "1")
	require.NoError(t, err)
	valueEqualErr := kv.MultiSaveAndRemove(ctx, map[string]string{"other": "v"}, nil, predicates.ValueEqual("existing", "2"))
	require.Error(t, valueEqualErr)

	for _, tc := range []struct {
		tag   string
		write func(saves map[string]string, preds ...predicates.Predicate) error
	}{
		{"MultiSaveAndRemove", func(saves map[string]string, preds ...predicates.Predicate) error {
			return kv.MultiSaveAndRemove(ctx, saves, nil, preds...)
		}},
		{"MultiSaveAndRemoveWithPrefix", func(saves map[string]string, preds ...predicates.Predicate) error {
			return kv.MultiSaveAndRemoveWithPrefix(ctx, saves, nil, preds...)
		}},
	} {
		t.Run(tc.tag, func(t *testing.T) {
			key := "create_once_" + tc.tag

			err := tc.write(map[string]string{key: "first"}, predicates.KeyNotExist(key))
			assert.NoError(t, err)
			value, err := kv.Load(ctx, key)
			assert.NoError(t, err)
			assert.Equal(t, "first", value)

			err = tc.write(map[string]string{key: "second"}, predicates.KeyNotExist(key))
			assert.Error(t, err)
			assert.ErrorIs(t, err, merr.ErrIoFailed)
			assert.True(t, errors.Is(err, predicates.ErrNotMet))
			assert.Equal(t, merr.Code(valueEqualErr), merr.Code(err))
			value, err = kv.Load(ctx, key)
			assert.NoError(t, err)
			assert.Equal(t, "first", value)
		})
	}

	t.Run("deleted key does not exist", func(t *testing.T) {
		key := "deleted_key"
		require.NoError(t, kv.Save(ctx, key, "old"))
		require.NoError(t, kv.Remove(ctx, key))

		err := kv.MultiSaveAndRemove(ctx, map[string]string{key: "new"}, nil, predicates.KeyNotExist(key))
		assert.NoError(t, err)
		value, err := kv.Load(ctx, key)
		assert.NoError(t, err)
		assert.Equal(t, "new", value)
	})

	t.Run("concurrent creator wins between read and commit", func(t *testing.T) {
		key := "race_key"
		// The first commit attempt of the guarded write lets a second writer
		// create key after the predicate read and before the commit.
		raced := false
		commitTxn = func(ctx context.Context, txn *transaction.KVTxn) error {
			if !raced {
				raced = true
				require.NoError(t, kv.Save(ctx, key, "other"))
			}
			return tiTxnCommit(ctx, txn)
		}
		defer func() {
			commitTxn = tiTxnCommit
		}()
		origSleep := writeTxnRetrySleep
		writeTxnRetrySleep = time.Millisecond
		defer func() {
			writeTxnRetrySleep = origSleep
		}()

		begins := 0
		beginTxn = func(txn *txnkv.Client) (*transaction.KVTxn, error) {
			begins++
			return tiTxnBegin(txn)
		}
		defer func() {
			beginTxn = tiTxnBegin
		}()

		// Three transactions begin: attempt 1, whose commit fails with a write
		// conflict on key; the concurrent Save; attempt 2, which reads key and
		// fails the predicate.
		err := kv.MultiSaveAndRemove(ctx, map[string]string{key: "mine"}, nil, predicates.KeyNotExist(key))
		assert.True(t, raced)
		assert.Equal(t, 3, begins)
		assert.ErrorIs(t, err, merr.ErrIoFailed)
		assert.True(t, errors.Is(err, predicates.ErrNotMet))
		value, err := kv.Load(ctx, key)
		assert.NoError(t, err)
		assert.Equal(t, "other", value)
	})

	t.Run("read error is retried and is not predicate not met", func(t *testing.T) {
		origSleep := writeTxnRetrySleep
		writeTxnRetrySleep = time.Millisecond
		defer func() {
			writeTxnRetrySleep = origSleep
		}()
		begins := 0
		beginTxn = func(txn *txnkv.Client) (*transaction.KVTxn, error) {
			begins++
			return tiTxnBegin(txn)
		}
		defer func() {
			beginTxn = tiTxnBegin
		}()
		for _, tc := range []struct {
			name string
			// mock fails the read of the predicate key
			mock func() *mockey.Mocker
			pred predicates.Predicate
		}{
			{
				// a guard on the written key stays optimistic and reads it
				"written key read by Get",
				func() *mockey.Mocker {
					return mockey.Mock((*transaction.KVTxn).Get).Return(nil, errors.New("epoch_not_match")).Build()
				},
				predicates.KeyNotExist("read_error_save"),
			},
			{
				// a guard on an unwritten key reads it by the pessimistic lock
				"unwritten key read by LockKeys",
				func() *mockey.Mocker {
					return mockey.Mock((*transaction.KVTxn).LockKeys).Return(errors.New("epoch_not_match")).Build()
				},
				predicates.KeyNotExist("read_error_key"),
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				begins = 0
				m := tc.mock()
				defer m.UnPatch()

				err := kv.MultiSaveAndRemove(ctx, map[string]string{"read_error_save": "v"}, nil, tc.pred)
				assert.Error(t, err)
				assert.ErrorIs(t, err, merr.ErrIoFailed)
				assert.False(t, errors.Is(err, predicates.ErrNotMet))
				assert.Equal(t, int(writeTxnRetryAttempts), begins)
			})
		}
	})
}

func TestTxnWithInvalidPredicate(t *testing.T) {
	kv := NewTiKV(txnClient, "/tikv/test/root/invalid_predicate")
	ctx := context.TODO()
	err := kv.RemoveWithPrefix(ctx, "")
	require.NoError(t, err)
	defer kv.Close()
	defer kv.RemoveWithPrefix(ctx, "")

	badTarget := predicates.NewMockPredicate(t)
	badTarget.EXPECT().Key().Return("bad_target_key").Maybe()
	badTarget.EXPECT().Target().Return(0).Maybe()

	for _, tc := range []struct {
		tag  string
		pred predicates.Predicate
		want error
	}{
		{"unknown_target", badTarget, merr.ErrParameterInvalid},
		{"unchanged_since_unsupported", predicates.UnchangedSince("bad_type_key", 7), merr.ErrServiceUnimplemented},
	} {
		t.Run(tc.tag, func(t *testing.T) {
			begins := 0
			beginTxn = func(txn *txnkv.Client) (*transaction.KVTxn, error) {
				begins++
				return tiTxnBegin(txn)
			}
			defer func() {
				beginTxn = tiTxnBegin
			}()

			// An invalid predicate is rejected before any read.
			getMock := mockey.Mock((*transaction.KVTxn).Get).Return(nil, errors.New("unexpected predicate read")).Build()
			defer getMock.UnPatch()

			err := kv.MultiSaveAndRemove(ctx, map[string]string{"invalid_save": "v"}, nil, tc.pred)
			assert.ErrorIs(t, err, tc.want)
			err = kv.MultiSaveAndRemoveWithPrefix(ctx, map[string]string{"invalid_save": "v"}, nil, tc.pred)
			assert.ErrorIs(t, err, tc.want)
			assert.Equal(t, 2, begins)
			assert.Equal(t, 0, getMock.Times())
			_, err = kv.Load(ctx, "invalid_save")
			assert.Error(t, err)
		})
	}
}

func TestWriteTxnRetry(t *testing.T) {
	rootPath := "/tikv/test/root/write_txn_retry"
	kv := NewTiKV(txnClient, rootPath)
	err := kv.RemoveWithPrefix(context.TODO(), "")
	require.NoError(t, err)

	defer kv.Close()
	defer kv.RemoveWithPrefix(context.TODO(), "")

	ctx := context.TODO()

	t.Run("transient commit failure recovers for MultiSave", func(t *testing.T) {
		fails := 2
		commitTxn = func(ctx context.Context, txn *transaction.KVTxn) error {
			if fails > 0 {
				fails--
				// Simulate a region error escaping client-go after its internal
				// backoff budget is exhausted (e.g. a region split under load).
				return errors.New("epoch_not_match:<>")
			}
			return tiTxnCommit(ctx, txn)
		}
		defer func() {
			commitTxn = tiTxnCommit
		}()

		err := kv.MultiSave(ctx, map[string]string{"retry_key_1": "v1"})
		assert.NoError(t, err)
		assert.Zero(t, fails)

		val, err := kv.Load(ctx, "retry_key_1")
		assert.NoError(t, err)
		assert.Equal(t, "v1", val)
	})

	t.Run("transient commit failure recovers for Save", func(t *testing.T) {
		fails := 1
		commitTxn = func(ctx context.Context, txn *transaction.KVTxn) error {
			if fails > 0 {
				fails--
				return errors.New("epoch_not_match:<>")
			}
			return tiTxnCommit(ctx, txn)
		}
		defer func() {
			commitTxn = tiTxnCommit
		}()

		err := kv.Save(ctx, "retry_key_2", "v2")
		assert.NoError(t, err)
		assert.Zero(t, fails)

		val, err := kv.Load(ctx, "retry_key_2")
		assert.NoError(t, err)
		assert.Equal(t, "v2", val)
	})

	t.Run("transient begin failure recovers", func(t *testing.T) {
		fails := 1
		beginTxn = func(txn *txnkv.Client) (*transaction.KVTxn, error) {
			if fails > 0 {
				fails--
				return nil, errors.New("pd timeout")
			}
			return tiTxnBegin(txn)
		}
		defer func() {
			beginTxn = tiTxnBegin
		}()

		err := kv.MultiSave(ctx, map[string]string{"retry_key_3": "v3"})
		assert.NoError(t, err)
		assert.Zero(t, fails)
	})

	t.Run("persistent commit failure still surfaces", func(t *testing.T) {
		origSleep := writeTxnRetrySleep
		writeTxnRetrySleep = time.Millisecond
		defer func() {
			writeTxnRetrySleep = origSleep
		}()
		commits := 0
		commitTxn = func(ctx context.Context, txn *transaction.KVTxn) error {
			commits++
			return errors.New("epoch_not_match:<>")
		}
		defer func() {
			commitTxn = tiTxnCommit
		}()

		err := kv.MultiSave(ctx, map[string]string{"retry_key_4": "v4"})
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrIoFailed)
		assert.True(t, retry.IsRecoverable(err))
		assert.Equal(t, int(writeTxnRetryAttempts), commits)
	})

	t.Run("undetermined commit aborts on first attempt", func(t *testing.T) {
		commits := 0
		commitTxn = func(ctx context.Context, txn *transaction.KVTxn) error {
			commits++
			return fmt.Errorf("commit failed: %w", tikverr.ErrResultUndetermined)
		}
		defer func() {
			commitTxn = tiTxnCommit
		}()

		err := kv.MultiSave(ctx, map[string]string{"undetermined_commit_key": "v"})
		assert.Error(t, err)
		assert.ErrorIs(t, err, tikverr.ErrResultUndetermined)
		assert.True(t, retry.IsRecoverable(err))
		assert.Equal(t, 1, commits)
	})

	t.Run("undetermined commit wins over transient shape", func(t *testing.T) {
		commits := 0
		commitTxn = func(ctx context.Context, txn *transaction.KVTxn) error {
			commits++
			return fmt.Errorf("%w after %w", tikverr.ErrResultUndetermined, tikverr.ErrRegionUnavailable)
		}
		defer func() {
			commitTxn = tiTxnCommit
		}()

		err := kv.MultiSave(ctx, map[string]string{"undetermined_region_key": "v"})
		assert.Error(t, err)
		assert.ErrorIs(t, err, tikverr.ErrResultUndetermined)
		assert.True(t, retry.IsRecoverable(err))
		assert.Equal(t, 1, commits)
	})

	t.Run("undetermined commit wins over caller cancellation", func(t *testing.T) {
		callerCtx, cancel := context.WithCancel(ctx)
		defer cancel()

		commits := 0
		commitTxn = func(ctx context.Context, txn *transaction.KVTxn) error {
			commits++
			cancel()
			return fmt.Errorf("commit failed: %w", tikverr.ErrResultUndetermined)
		}
		defer func() {
			commitTxn = tiTxnCommit
		}()

		err := kv.MultiSave(callerCtx, map[string]string{"undetermined_cancel_key": "v"})
		assert.Error(t, err)
		assert.ErrorIs(t, err, tikverr.ErrResultUndetermined)
		assert.True(t, retry.IsRecoverable(err))
		assert.Equal(t, 1, commits)
	})

	t.Run("canceled commit aborts and surfaces", func(t *testing.T) {
		commits := 0
		commitTxn = func(ctx context.Context, txn *transaction.KVTxn) error {
			commits++
			return context.Canceled
		}
		defer func() {
			commitTxn = tiTxnCommit
		}()

		err := kv.MultiSave(ctx, map[string]string{"canceled_commit_key": "v"})
		assert.Error(t, err)
		assert.ErrorIs(t, err, context.Canceled)
		assert.True(t, retry.IsRecoverable(err))
		assert.Equal(t, 1, commits)
	})

	t.Run("mid commit caller cancel aborts with context error", func(t *testing.T) {
		callerCtx, cancel := context.WithCancel(ctx)
		defer cancel()

		commits := 0
		commitTxn = func(ctx context.Context, txn *transaction.KVTxn) error {
			commits++
			cancel()
			return tikverr.ErrRegionUnavailable
		}
		defer func() {
			commitTxn = tiTxnCommit
		}()

		err := kv.MultiSave(callerCtx, map[string]string{"mid_cancel_key": "v"})
		assert.Error(t, err)
		assert.ErrorIs(t, err, context.Canceled)
		assert.True(t, retry.IsRecoverable(err))
		assert.Equal(t, 1, commits)
	})

	t.Run("deadline stops commit retries", func(t *testing.T) {
		origSleep := writeTxnRetrySleep
		writeTxnRetrySleep = 200 * time.Millisecond
		defer func() {
			writeTxnRetrySleep = origSleep
		}()

		deadlineCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
		defer cancel()

		commits := 0
		commitTxn = func(ctx context.Context, txn *transaction.KVTxn) error {
			commits++
			return tikverr.ErrRegionUnavailable
		}
		defer func() {
			commitTxn = tiTxnCommit
		}()

		err := kv.MultiSave(deadlineCtx, map[string]string{"deadline_commit_key": "v"})
		assert.Error(t, err)
		assert.Less(t, commits, int(writeTxnRetryAttempts))
		assert.GreaterOrEqual(t, commits, 1)
	})

	t.Run("transient build failure recovers", func(t *testing.T) {
		builds := 0
		begins := 0
		commits := 0
		beginTxn = func(txn *txnkv.Client) (*transaction.KVTxn, error) {
			begins++
			return tiTxnBegin(txn)
		}
		defer func() {
			beginTxn = tiTxnBegin
		}()

		err := kv.runWriteTxnWithRetry(ctx, "test transient build", func(txn *transaction.KVTxn) error {
			builds++
			if builds == 1 {
				return merr.WrapErrIoFailedReason("transient build read", "epoch_not_match")
			}
			return nil
		}, func(ctx context.Context, txn *transaction.KVTxn) error {
			commits++
			return tiTxnCommit(ctx, txn)
		})

		assert.NoError(t, err)
		assert.Equal(t, 2, builds)
		assert.Equal(t, 2, begins)
		assert.Equal(t, 1, commits)
	})

	t.Run("persistent build failure still surfaces", func(t *testing.T) {
		origSleep := writeTxnRetrySleep
		writeTxnRetrySleep = time.Millisecond
		defer func() {
			writeTxnRetrySleep = origSleep
		}()

		builds := 0
		commits := 0
		err := kv.runWriteTxnWithRetry(ctx, "test persistent build", func(txn *transaction.KVTxn) error {
			builds++
			return merr.WrapErrIoFailedReason("transient build read", "epoch_not_match")
		}, func(ctx context.Context, txn *transaction.KVTxn) error {
			commits++
			return tiTxnCommit(ctx, txn)
		})

		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrIoFailed)
		assert.True(t, retry.IsRecoverable(err))
		assert.Equal(t, int(writeTxnRetryAttempts), builds)
		assert.Zero(t, commits)
	})

	t.Run("local mutation validation build failure is not retried", func(t *testing.T) {
		origSleep := writeTxnRetrySleep
		writeTxnRetrySleep = time.Millisecond
		defer func() {
			writeTxnRetrySleep = origSleep
		}()

		begins := 0
		commits := 0
		beginTxn = func(txn *txnkv.Client) (*transaction.KVTxn, error) {
			begins++
			return tiTxnBegin(txn)
		}
		defer func() {
			beginTxn = tiTxnBegin
		}()
		commitTxn = func(ctx context.Context, txn *transaction.KVTxn) error {
			commits++
			return tiTxnCommit(ctx, txn)
		}
		defer func() {
			commitTxn = tiTxnCommit
		}()

		err := kv.MultiSave(ctx, map[string]string{strings.Repeat("k", 1<<16): "v"})
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrIoFailed)
		assert.Contains(t, err.Error(), "key size too large")
		assert.True(t, retry.IsRecoverable(err))
		assert.Equal(t, 1, begins)
		assert.Zero(t, commits)
	})

	t.Run("later begin failure is not hidden by previous build failure", func(t *testing.T) {
		origSleep := writeTxnRetrySleep
		writeTxnRetrySleep = time.Millisecond
		defer func() {
			writeTxnRetrySleep = origSleep
		}()

		begins := 0
		builds := 0
		commits := 0
		beginTxn = func(txn *txnkv.Client) (*transaction.KVTxn, error) {
			begins++
			if begins > 1 {
				return nil, errors.New("pd timeout")
			}
			return tiTxnBegin(txn)
		}
		defer func() {
			beginTxn = tiTxnBegin
		}()

		err := kv.runWriteTxnWithRetry(ctx, "test build then begin", func(txn *transaction.KVTxn) error {
			builds++
			return merr.WrapErrIoFailedReason("transient build read", "epoch_not_match")
		}, func(ctx context.Context, txn *transaction.KVTxn) error {
			commits++
			return tiTxnCommit(ctx, txn)
		})

		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrIoFailed)
		assert.Contains(t, err.Error(), "Failed to create txn for test build then begin")
		assert.Equal(t, int(writeTxnRetryAttempts), begins)
		assert.Equal(t, 1, builds)
		assert.Zero(t, commits)
	})

	t.Run("predicate failure is not retried and not wrapped", func(t *testing.T) {
		err := kv.MultiSave(ctx, map[string]string{"predicate_key": "1"})
		require.NoError(t, err)

		for _, test := range []struct {
			name string
			run  func() error
		}{
			{
				name: "MultiSaveAndRemoveWrongValue",
				run: func() error {
					return kv.MultiSaveAndRemove(ctx, map[string]string{"predicate_save": "v"}, nil, predicates.ValueEqual("predicate_key", "2"))
				},
			},
			{
				name: "MultiSaveAndRemoveWithPrefixWrongValue",
				run: func() error {
					return kv.MultiSaveAndRemoveWithPrefix(ctx, map[string]string{"predicate_prefix_save": "v"}, nil, predicates.ValueEqual("predicate_key", "2"))
				},
			},
			{
				name: "MultiSaveAndRemoveMissingKey",
				run: func() error {
					return kv.MultiSaveAndRemove(ctx, map[string]string{"predicate_missing_save": "v"}, nil, predicates.ValueEqual("predicate_missing_key", "1"))
				},
			},
			{
				name: "MultiSaveAndRemoveWithPrefixMissingKey",
				run: func() error {
					return kv.MultiSaveAndRemoveWithPrefix(ctx, map[string]string{"predicate_missing_prefix_save": "v"}, nil, predicates.ValueEqual("predicate_missing_key", "1"))
				},
			},
			{
				name: "MultiSaveAndRemoveKeyExists",
				run: func() error {
					return kv.MultiSaveAndRemove(ctx, map[string]string{"predicate_exists_save": "v"}, nil, predicates.KeyNotExist("predicate_key"))
				},
			},
			{
				name: "MultiSaveAndRemoveWithPrefixKeyExists",
				run: func() error {
					return kv.MultiSaveAndRemoveWithPrefix(ctx, map[string]string{"predicate_exists_prefix_save": "v"}, nil, predicates.KeyNotExist("predicate_key"))
				},
			},
		} {
			t.Run(test.name, func(t *testing.T) {
				origSleep := writeTxnRetrySleep
				writeTxnRetrySleep = time.Millisecond
				defer func() {
					writeTxnRetrySleep = origSleep
				}()

				begins := 0
				beginTxn = func(txn *txnkv.Client) (*transaction.KVTxn, error) {
					begins++
					return tiTxnBegin(txn)
				}
				defer func() {
					beginTxn = tiTxnBegin
				}()

				err := test.run()
				assert.Error(t, err)
				assert.ErrorIs(t, err, merr.ErrIoFailed)
				assert.True(t, retry.IsRecoverable(err))
				assert.Equal(t, 1, begins)
			})
		}
	})

	t.Run("reserved value build failure is not retried and not wrapped", func(t *testing.T) {
		begins := 0
		beginTxn = func(txn *txnkv.Client) (*transaction.KVTxn, error) {
			begins++
			return tiTxnBegin(txn)
		}
		defer func() {
			beginTxn = tiTxnBegin
		}()

		commits := 0
		commitTxn = func(ctx context.Context, txn *transaction.KVTxn) error {
			commits++
			return tiTxnCommit(ctx, txn)
		}
		defer func() {
			commitTxn = tiTxnCommit
		}()

		// Reserved empty-value placeholder is rejected while building mutations.
		err := kv.MultiSave(ctx, map[string]string{"bad_key": EmptyValueString})
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Equal(t, 1, begins)
		assert.Zero(t, commits)
		// The retry.Unrecoverable marker must not leak to callers.
		assert.True(t, retry.IsRecoverable(err))
	})
}

// Writes of many records guarded by one shared key, which none of them
// writes, run at the same time without a failed transaction: with one write
// attempt each, every write succeeds and the guard key does not change.
func TestTxnGuardKeyConcurrentWrites(t *testing.T) {
	skipOnMockTiKV(t)
	kv := NewTiKV(txnClient, "/tikv/test/root/guard_concurrent")
	ctx := context.TODO()
	require.NoError(t, kv.RemoveWithPrefix(ctx, ""))
	defer kv.Close()
	defer kv.RemoveWithPrefix(ctx, "")

	attempts := writeTxnRetryAttempts
	writeTxnRetryAttempts = 1
	defer func() { writeTxnRetryAttempts = attempts }()

	const guard = "claim/p"
	require.NoError(t, kv.Save(ctx, guard, "t1"))
	const writers = 16
	errs := make([]error, writers)
	var wg sync.WaitGroup
	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			key := fmt.Sprintf("pointer/p_1v%d", i)
			errs[i] = kv.MultiSaveAndRemove(ctx, map[string]string{key: "v"}, nil,
				predicates.KeyNotExist(key), predicates.ValueEqual(guard, "t1"))
		}(i)
	}
	wg.Wait()
	for i, err := range errs {
		assert.NoError(t, err, "writer %d", i)
	}
	keys, _, err := kv.LoadWithPrefix(ctx, "pointer/")
	require.NoError(t, err)
	assert.Len(t, keys, writers)
	value, err := kv.Load(ctx, guard)
	require.NoError(t, err)
	assert.Equal(t, "t1", value)
}

// A change of the guard key after a guarded write began, and before it locked
// the guard key, fails the guarded write; a guarded write after the change
// with the old value fails too.
func TestTxnGuardKeyChangedDuringWrite(t *testing.T) {
	skipOnMockTiKV(t)
	kv := NewTiKV(txnClient, "/tikv/test/root/guard_changed")
	ctx := context.TODO()
	require.NoError(t, kv.RemoveWithPrefix(ctx, ""))
	defer kv.Close()
	defer kv.RemoveWithPrefix(ctx, "")

	const guard = "claim/p"
	require.NoError(t, kv.Save(ctx, guard, "t1"))

	raised := false
	beginTxn = func(c *txnkv.Client) (*transaction.KVTxn, error) {
		txn, err := tiTxnBegin(c)
		if err == nil && !raised {
			raised = true
			// a claim raise commits after the start timestamp of the guarded write
			require.NoError(t, kv.Save(ctx, guard, "t2"))
		}
		return txn, err
	}
	defer func() { beginTxn = tiTxnBegin }()

	err := kv.MultiSaveAndRemove(ctx, map[string]string{"pointer/a": "v"}, nil, predicates.ValueEqual(guard, "t1"))
	require.True(t, raised)
	assert.True(t, errors.Is(err, predicates.ErrNotMet), "%v", err)
	_, err = kv.Load(ctx, "pointer/a")
	assert.ErrorIs(t, err, merr.ErrIoKeyNotFound)

	// without the pessimistic lock, the snapshot read at the start timestamp
	// would see "t1" and the write would succeed
	err = kv.MultiSaveAndRemove(ctx, map[string]string{"pointer/b": "v"}, nil, predicates.ValueEqual(guard, "t1"))
	assert.True(t, errors.Is(err, predicates.ErrNotMet), "%v", err)
	require.NoError(t, kv.MultiSaveAndRemove(ctx, map[string]string{"pointer/b": "v"}, nil, predicates.ValueEqual(guard, "t2")))
}

// While a guarded write holds the lock of the guard key, a write of the guard
// key waits for it and then commits.
func TestTxnGuardKeyWriteWaitsForGuardedWrite(t *testing.T) {
	kv := NewTiKV(txnClient, "/tikv/test/root/guard_wait")
	ctx := context.TODO()
	require.NoError(t, kv.RemoveWithPrefix(ctx, ""))
	defer kv.Close()
	defer kv.RemoveWithPrefix(ctx, "")

	const guard = "claim/p"
	require.NoError(t, kv.Save(ctx, guard, "t1"))

	raiseErr := make(chan error, 1)
	sawLock := false
	commitTxn = func(c context.Context, txn *transaction.KVTxn) error {
		if txn.IsPessimistic() {
			sawLock = true
			// the guard key is locked: a raise now must not overtake this write
			go func() {
				raiseErr <- kv.MultiSaveAndRemove(ctx, map[string]string{guard: "t2"}, nil, predicates.ValueEqual(guard, "t1"))
			}()
			time.Sleep(200 * time.Millisecond)
		}
		return tiTxnCommit(c, txn)
	}
	defer func() { commitTxn = tiTxnCommit }()

	require.NoError(t, kv.MultiSaveAndRemove(ctx, map[string]string{"pointer/a": "v"}, nil, predicates.ValueEqual(guard, "t1")))
	require.True(t, sawLock, "a guard on a key that the call does not write uses a pessimistic transaction")
	require.NoError(t, <-raiseErr)
	value, err := kv.Load(ctx, guard)
	require.NoError(t, err)
	assert.Equal(t, "t2", value)
}

// mockGuardLock makes the first LockKeys of a guarded write return first, and
// the later ones lock for real. It returns the number of LockKeys calls.
func mockGuardLock(t *testing.T, first func(lockCtx *tikv.LockCtx, keys [][]byte) error) *int {
	var original func(*transaction.KVTxn, context.Context, *tikv.LockCtx, ...[]byte) error
	calls := 0
	patch := mockey.Mock((*transaction.KVTxn).LockKeys).Origin(&original).To(
		func(txn *transaction.KVTxn, ctx context.Context, lockCtx *tikv.LockCtx, keys ...[]byte) error {
			calls++
			if calls == 1 {
				return first(lockCtx, keys)
			}
			return original(txn, ctx, lockCtx, keys...)
		}).Build()
	t.Cleanup(func() { patch.UnPatch() })
	return &calls
}

// A write conflict on the lock of the guard key, as when the key changed
// after the lock timestamp, makes the lock retry at a newer timestamp, and
// the guarded write commits.
func TestTxnGuardKeyLockRetriesOnWriteConflict(t *testing.T) {
	kv := NewTiKV(txnClient, "/tikv/test/root/guard_relock")
	ctx := context.TODO()
	require.NoError(t, kv.RemoveWithPrefix(ctx, ""))
	defer kv.Close()
	defer kv.RemoveWithPrefix(ctx, "")

	const guard = "claim/p"
	require.NoError(t, kv.Save(ctx, guard, "t1"))
	calls := mockGuardLock(t, func(lockCtx *tikv.LockCtx, keys [][]byte) error {
		ts := lockCtx.ForUpdateTS
		return tikverr.NewErrWriteConflictWithArgs(ts, ts+1, ts+1, keys[0], kvrpcpb.WriteConflict_PessimisticRetry)
	})

	require.NoError(t, kv.MultiSaveAndRemove(ctx, map[string]string{"pointer/a": "v"}, nil, predicates.ValueEqual(guard, "t1")))
	assert.Equal(t, 2, *calls)
	value, err := kv.Load(ctx, "pointer/a")
	require.NoError(t, err)
	assert.Equal(t, "v", value)
}

// Another lock failure ends the lock loop at once. The write retry of the
// call runs a new transaction a bounded number of times, then the call fails
// and writes nothing.
func TestTxnGuardKeyLockFailureFailsTheWrite(t *testing.T) {
	kv := NewTiKV(txnClient, "/tikv/test/root/guard_lock_fail")
	ctx := context.TODO()
	require.NoError(t, kv.RemoveWithPrefix(ctx, ""))
	defer kv.Close()
	defer kv.RemoveWithPrefix(ctx, "")

	const guard = "claim/p"
	require.NoError(t, kv.Save(ctx, guard, "t1"))
	calls := 0
	patch := mockey.Mock((*transaction.KVTxn).LockKeys).To(
		func(*transaction.KVTxn, context.Context, *tikv.LockCtx, ...[]byte) error {
			calls++
			return errors.New("region unavailable")
		}).Build()

	err := kv.MultiSaveAndRemove(ctx, map[string]string{"pointer/a": "v"}, nil, predicates.ValueEqual(guard, "t1"))
	assert.True(t, errors.Is(err, merr.ErrIoFailed), "%v", err)
	assert.GreaterOrEqual(t, calls, 1, "one lock for each transaction of the write retry")
	patch.UnPatch()
	has, err := kv.Has(ctx, "pointer/a")
	require.NoError(t, err)
	assert.False(t, has)
}

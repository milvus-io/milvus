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

package generic

import (
	"context"
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/milvus-io/milvus/internal/kv/mocks"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestMain(m *testing.M) {
	paramtable.Init()
	os.Exit(m.Run())
}

// testValue is the content of a test record: its coordinate and its stored
// bytes.
type testValue struct {
	Coord []string
	Data  string
}

func (v *testValue) value() *testValue { return v }

type valuer interface{ value() *testValue }

// One Go type per test layout.
type (
	testSingleton  struct{ testValue }
	testVChannel   struct{ testValue }
	testSegment    struct{ testValue }
	testCheckpoint struct{ testValue }
)

// Test layouts, shaped like the StreamingNode records under one pchannel:
//
//	generic-test/single                  a singleton
//	generic-test/wal/{}/vchannel/{}      a vchannel
//	generic-test/wal/{}/segment/{}       a segment, next to the vchannels
//	generic-test/wal/{}/checkpoint       one per pchannel
var (
	testSingletonType  = registerTestType[testSingleton]("generic-test/single", 0)
	testVChannelType   = registerTestType[testVChannel]("generic-test/wal/{}/vchannel/{}", 2)
	testSegmentType    = registerTestType[testSegment]("generic-test/wal/{}/segment/{}", 2)
	testCheckpointType = registerTestType[testCheckpoint]("generic-test/wal/{}/checkpoint", 1)
)

func registerTestType[T any, P interface {
	*T
	valuer
}](layout string, depth int,
) *metastore.ModelType {
	return metastore.RegisterModelType(metastore.ModelType{
		Layout: layout,
		GoType: reflect.TypeOf(P(nil)),
		Coordinate: func(v any) []string {
			if c := v.(P).value().Coord; c != nil {
				return c
			}
			return make([]string, depth)
		},
		Marshal: func(v any) ([]byte, error) { return []byte(v.(P).value().Data), nil },
		Unmarshal: func(coordinate []string, value []byte) (any, error) {
			p := P(new(T))
			*p.value() = testValue{Coord: coordinate, Data: string(value)}
			return p, nil
		},
	})
}

func save(v valuer) metastore.UpdateAction {
	return metastore.UpdateAction{Type: metastore.ActionUpdate, Entry: v}
}

func datas(values []any) []string {
	out := make([]string, 0, len(values))
	for _, v := range values {
		out = append(out, v.(valuer).value().Data)
	}
	return out
}

func TestCatalog_Layouts(t *testing.T) {
	ctx := context.Background()
	newCatalog := func(t *testing.T) (*Catalog, *recordingMetaKv) {
		catalog, r := newRecordingCatalog(t, 128)
		require.NoError(t, catalog.Update(ctx,
			save(&testVChannel{testValue{[]string{"p1", "v1"}, "v1"}}),
			save(&testSegment{testValue{[]string{"p1", "1"}, "s1"}}),
			save(&testSegment{testValue{[]string{"p1", "2"}, "s2"}}),
			save(&testVChannel{testValue{[]string{"p1", "v2"}, "v2"}}),
			save(&testCheckpoint{testValue{[]string{"p1"}, "cp1"}}),
			save(&testCheckpoint{testValue{[]string{"p2"}, "cp2"}}),
		))
		return catalog, r
	}

	t.Run("keys", func(t *testing.T) {
		_, r := newCatalog(t)
		for _, key := range []string{
			"generic-test/wal/p1/vchannel/v1",
			"generic-test/wal/p1/segment/1",
			"generic-test/wal/p1/checkpoint",
		} {
			require.Contains(t, r.values, key)
		}
	})

	t.Run("a singleton", func(t *testing.T) {
		catalog, r := newCatalog(t)
		require.NoError(t, catalog.Update(ctx, save(&testSingleton{testValue{Data: "one"}})))
		require.Equal(t, "one", r.values["generic-test/single"])
		v, _, err := catalog.Get(ctx, testSingletonType, nil)
		require.NoError(t, err)
		require.Equal(t, "one", v.(*testSingleton).Data)
		_, err = catalog.List(ctx, testSingletonType, nil, metastore.ListOptions{})
		require.ErrorIs(t, err, merr.ErrServiceInternal, "a singleton has no prefix to list")
	})

	t.Run("a list under a shared directory", func(t *testing.T) {
		catalog, _ := newCatalog(t)
		res, err := catalog.List(ctx, testVChannelType, []string{"p1"}, metastore.ListOptions{})
		require.NoError(t, err)
		require.Equal(t, []string{"v1", "v2"}, datas(res.Values))
		res, err = catalog.List(ctx, testSegmentType, nil, metastore.ListOptions{})
		require.NoError(t, err)
		require.Equal(t, []string{"s1", "s2"}, datas(res.Values), "the other kinds are skipped")
	})

	t.Run("a whole-type list over a shared directory", func(t *testing.T) {
		catalog, r := newCatalog(t)
		r.set("generic-test/wal/p1/newer-kind", "x")
		r.set("generic-test/wal/p1/newer-dir/1", "x")
		res, err := catalog.List(ctx, testCheckpointType, nil, metastore.ListOptions{})
		require.NoError(t, err)
		require.Equal(t, []string{"cp1", "cp2"}, datas(res.Values), "other kinds, known or not, are skipped")
	})

	t.Run("a malformed key fails closed", func(t *testing.T) {
		catalog, r := newCatalog(t)
		r.set("generic-test/wal/p1/vchannel/v1/extra", "x")
		_, err := catalog.List(ctx, testVChannelType, []string{"p1"}, metastore.ListOptions{})
		require.ErrorIs(t, err, merr.ErrDataIntegrity)
		require.ErrorContains(t, err, "generic-test/wal/p1/vchannel/v1/extra")
	})

	t.Run("a subtree delete keeps the other kinds", func(t *testing.T) {
		catalog, r := newCatalog(t)
		require.NoError(t, catalog.Update(ctx, metastore.UpdateAction{
			Type: metastore.ActionDelete, Entry: metastore.Subtree{Type: testSegmentType, Coordinate: []string{"p1"}},
		}))
		require.NotContains(t, r.values, "generic-test/wal/p1/segment/1")
		require.Contains(t, r.values, "generic-test/wal/p1/vchannel/v1")
	})

	t.Run("a watch skips other kinds", func(t *testing.T) {
		records := watchedRecords{root: "root", prefix: "root/", t: testCheckpointType}
		event := func(key string, rev int64) *clientv3.Event {
			return &clientv3.Event{Type: mvccpb.PUT, Kv: &mvccpb.KeyValue{
				Key: []byte("root/" + key), ModRevision: rev, Value: []byte(key),
			}}
		}
		batches, err := groupByRevision([]*clientv3.Event{
			event("generic-test/wal/p1/vchannel/v1", 5),
			event("generic-test/wal/p1/checkpoint", 6),
			event("generic-test/wal/p1/newer-kind", 7),
		}, records)
		require.NoError(t, err)
		require.Len(t, batches, 1, "a revision with no checkpoint event has no batch")
		require.Equal(t, metastore.Revision(6), batches[0].Revision)
		require.Equal(t, []string{"p1"}, batches[0].Events[0].Coordinate)

		_, err = groupByRevision([]*clientv3.Event{event("generic-test/wal/p1/checkpoint/x", 8)}, records)
		require.ErrorIs(t, err, merr.ErrDataIntegrity)
	})
}

// TestCatalog_RootMismatchFailsClosed: keys that do not carry the catalog's
// root path fail the read instead of being skipped as other kinds.
func TestCatalog_RootMismatchFailsClosed(t *testing.T) {
	ctx := context.Background()
	// a backend that returns absolute keys under by-dev/meta
	metakv := mocks.NewMetaKv(t)
	metakv.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		RunAndReturn(func(_ context.Context, prefix string, _ int, fn func([]byte, []byte) error) error {
			return fn([]byte("by-dev/meta/"+prefix+"p1/checkpoint"), []byte("cp1"))
		})

	_, err := NewCatalog(metakv, "").List(ctx, testCheckpointType, nil, metastore.ListOptions{})
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	res, err := NewCatalog(metakv, "by-dev/meta").List(ctx, testCheckpointType, nil, metastore.ListOptions{})
	require.NoError(t, err)
	require.Equal(t, []string{"cp1"}, datas(res.Values))

	records := watchedRecords{root: "by-dev/meta", prefix: "by-dev/meta/", t: testCheckpointType}
	_, err = groupByRevision([]*clientv3.Event{{Type: mvccpb.PUT, Kv: &mvccpb.KeyValue{
		Key: []byte("other/generic-test/wal/p1/checkpoint"), ModRevision: 1,
	}}}, records)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
}

// flakyTxnKV fails its first failures writes, then succeeds; it counts
// every write attempt.
type flakyTxnKV struct {
	kv.MetaKv
	maxTxnOps int // 0: 128
	failures  int
	attempts  int
	preds     []int
}

func (f *flakyTxnKV) MaxTxnOps() int {
	if f.maxTxnOps == 0 {
		return 128
	}
	return f.maxTxnOps
}

func (f *flakyTxnKV) MultiSave(ctx context.Context, kvs map[string]string) error {
	return f.MultiSaveAndRemove(ctx, kvs, nil)
}

func (f *flakyTxnKV) MultiSaveAndRemove(_ context.Context, _ map[string]string, _ []string, preds ...predicates.Predicate) error {
	f.attempts++
	f.preds = append(f.preds, len(preds))
	if f.attempts <= f.failures {
		return errors.New("transient")
	}
	return nil
}

func (f *flakyTxnKV) MultiSaveAndRemoveWithPrefix(ctx context.Context, saves map[string]string, removals []string, preds ...predicates.Predicate) error {
	return f.MultiSaveAndRemove(ctx, saves, removals, preds...)
}

func TestCatalog_WithRetry(t *testing.T) {
	ctx := context.Background()
	checkpoint := func(data string) *testCheckpoint {
		return &testCheckpoint{testValue{[]string{"p1"}, data}}
	}
	tests := []struct {
		name     string
		retry    bool
		action   metastore.UpdateAction
		failures int
		attempts int
		wantErr  bool
	}{
		{"unconditional, retried", true, save(checkpoint("a")), 3, 4, false},
		{"unconditional, no retry without the option", false, save(checkpoint("a")), 1, 1, true},
		{
			"conditional, not retried", true,
			metastore.UpdateAction{Type: metastore.ActionAdd, Entry: checkpoint("a")}.If(metastore.NotExist()),
			1, 1, true,
		},
		{
			"subtree delete, retried", true,
			metastore.UpdateAction{Type: metastore.ActionDelete, Entry: metastore.Subtree{
				Type: testSegmentType, Coordinate: []string{"p1"},
			}},
			2, 3, false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := &flakyTxnKV{failures: tt.failures}
			var opts []Option
			if tt.retry {
				opts = append(opts, WithRetry())
			}
			err := NewCatalog(store, "", opts...).Update(ctx, tt.action)
			require.Equal(t, tt.wantErr, err != nil, "%v", err)
			require.Equal(t, tt.attempts, store.attempts)
		})
	}

	t.Run("each chunk of the fallback retried", func(t *testing.T) {
		// two saves over a limit of one: two MultiSave chunks, the first
		// failing once
		store := &flakyTxnKV{maxTxnOps: 1, failures: 1}
		err := NewCatalog(store, "", WithRetry()).Update(ctx,
			save(checkpoint("a")), save(&testCheckpoint{testValue{[]string{"p2"}, "b"}}))
		require.NoError(t, err)
		require.Equal(t, 3, store.attempts)
	})

	t.Run("ends with ctx", func(t *testing.T) {
		store := &flakyTxnKV{failures: 1 << 30}
		ctx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
		defer cancel()
		err := NewCatalog(store, "", WithRetry()).Update(ctx, save(checkpoint("a")))
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Greater(t, store.attempts, 1)
	})

	t.Run("keeps the mixed delete capability", func(t *testing.T) {
		c := NewCatalog(mixedTxnKV{&flakyTxnKV{}}, "", WithRetry())
		_, ok := c.txnKV().(interface {
			MultiSaveAndRemoveKeysAndPrefixes(context.Context, map[string]string, []string, []string, ...predicates.Predicate) error
		})
		require.True(t, ok)
		c = NewCatalog(&flakyTxnKV{}, "", WithRetry())
		_, ok = c.txnKV().(interface {
			MultiSaveAndRemoveKeysAndPrefixes(context.Context, map[string]string, []string, []string, ...predicates.Predicate) error
		})
		require.False(t, ok, "not claimed without the backend's")
	})
}

// mixedTxnKV is a flakyTxnKV that mixes exact and prefix deletes.
type mixedTxnKV struct{ *flakyTxnKV }

func (m mixedTxnKV) MultiSaveAndRemoveKeysAndPrefixes(ctx context.Context, saves map[string]string, removals []string,
	prefixes []string, preds ...predicates.Predicate,
) error {
	return m.MultiSaveAndRemove(ctx, saves, append(removals, prefixes...), preds...)
}

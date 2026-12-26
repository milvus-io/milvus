package segcore

import (
	"context"
	"encoding/base64"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/segcorepb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func cipherCollectionRequest(id int64, shared bool) *CreateCCollectionRequest {
	return &CreateCCollectionRequest{CollectionID: id, ShareSchema: shared, IndexMeta: &segcorepb.CollectionIndexMeta{MaxIndexRowCount: 1024}, Schema: &schemapb.CollectionSchema{
		Name: "cipher-lifetime", Version: 1,
		Properties: []*commonpb.KeyValuePair{{Key: common.EncryptionEzIDKey, Value: "19"}},
		Fields:     []*schemapb.FieldSchema{{FieldID: 100, Name: "pk", IsPrimaryKey: true, DataType: schemapb.DataType_Int64}},
	}}
}

func TestCollectionCipherContextFollowsNativeConsumers(t *testing.T) {
	mockey.PatchConvey("old read bindings cannot revoke another binding or growing collection's key", t, func() {
		const collectionID = int64(991901)
		key := base64.StdEncoding.EncodeToString(make([]byte, 32))
		mockey.Mock(hookutil.GetCollectionPluginContext).Return(&indexcgopb.StoragePluginContext{EncryptionKey: key}, nil).Build()
		registered, released := 0, 0
		mockey.Mock(PutOrRefPluginContext).To(func(ez *hookutil.EZ, actual string) error {
			require.Equal(t, hookutil.EZ{EzID: 19, CollectionID: collectionID}, *ez)
			require.Equal(t, key, actual)
			registered++
			return nil
		}).Build()
		mockey.Mock(UnRefPluginContext).To(func(ez *hookutil.EZ) error {
			require.Equal(t, collectionID, ez.CollectionID)
			released++
			return nil
		}).Build()
		growing, err := CreateCCollection(cipherCollectionRequest(collectionID, false))
		require.NoError(t, err)
		oldView, err := CreateCCollection(cipherCollectionRequest(collectionID, true))
		require.NoError(t, err)
		nextView, err := CreateCCollection(cipherCollectionRequest(collectionID, true))
		require.NoError(t, err)
		require.Equal(t, 3, registered, "each native consumer refreshes the keyset")
		oldView.Release()
		require.Zero(t, released)
		growing.Release()
		require.Zero(t, released, "the last QueryView still uses the cipher context")
		nextView.Release()
		require.Equal(t, 1, released)
		fresh, err := CreateCCollection(cipherCollectionRequest(collectionID, false))
		require.NoError(t, err)
		require.Equal(t, 4, registered, "a cold reload must reacquire its key")
		fresh.Release()
		require.Equal(t, 2, released)
	})
}

func TestCollectionCipherContextRotationWithOverlappingViews(t *testing.T) {
	mockey.PatchConvey("rotating keys does not change ownership of the native context", t, func() {
		const id = int64(991907)
		req := cipherCollectionRequest(id, true)
		properties := req.Schema.GetProperties()
		keys := &indexcgopb.StoragePluginContext{EncryptionKey: "K1"}
		lookup := mockey.Mock(hookutil.GetCollectionPluginContext).Return(keys, nil).Build()
		var updates []string
		var updateErr error
		register := mockey.Mock(PutOrRefPluginContext).To(func(ez *hookutil.EZ, keyset string) error {
			require.Equal(t, hookutil.EZ{EzID: 19, CollectionID: id}, *ez)
			if updateErr != nil {
				return updateErr
			}
			updates = append(updates, keyset)
			return nil
		}).Build()
		unref := mockey.Mock(UnRefPluginContext).Return(nil).Build()

		first, err := CreateCCollection(req)
		require.NoError(t, err)
		require.Equal(t, []string{"K1"}, updates)
		keys.EncryptionKey = "K1,K2"
		second, err := CreateCCollection(req)
		require.NoError(t, err)
		require.Equal(t, []string{"K1", "K1,K2"}, updates)

		keys.EncryptionKey = "K1,K2,K3"
		require.NoError(t, RefreshCollectionCipherContext(properties, id))
		require.Equal(t, 3, lookup.Times())
		require.Equal(t, []string{"K1", "K1,K2", "K1,K2,K3"}, updates)

		updateErr = merr.ErrServiceUnavailable
		require.ErrorIs(t, RefreshCollectionCipherContext(properties, id), updateErr)
		warn := mockey.Mock(mlog.Warn).To(func(_ context.Context, msg string, fields ...mlog.Field) {
			require.Equal(t, "failed to refresh collection cipher context; keeping existing context", msg)
			require.Contains(t, fields, mlog.FieldCollectionID(id))
			require.Contains(t, fields, mlog.Err(merr.ErrServiceUnavailable))
		}).Build()
		onUpdateFailure, err := CreateCCollection(req)
		require.NoError(t, err)
		require.Equal(t, 1, warn.Times())
		require.Equal(t, 5, register.Times())

		updateErr = nil
		lookup.Return(nil, merr.ErrServiceUnavailable)
		onLookupFailure, err := CreateCCollection(req)
		require.NoError(t, err)
		require.Equal(t, 2, warn.Times())
		require.Equal(t, 5, register.Times(), "a failed lookup must not overwrite the native context")
		require.Equal(t, []string{"K1", "K1,K2", "K1,K2,K3"}, updates)
		require.Zero(t, unref.Times())
		first.Release()
		second.Release()
		require.Zero(t, unref.Times(), "both new Views still own the context")
		onUpdateFailure.Release()
		require.Zero(t, unref.Times(), "the last View still owns the context")
		onLookupFailure.Release()
		require.Equal(t, 1, unref.Times())
		requireNoCipherEntry(t, id)

		lookups := lookup.Times()
		require.NoError(t, RefreshCollectionCipherContext(properties, id))
		require.NoError(t, RefreshCollectionCipherContext(nil, id))
		require.Equal(t, lookups, lookup.Times())
		require.Equal(t, 1, unref.Times())
		requireNoCipherEntry(t, id)
	})
}

func TestCollectionCipherContextCreationFailure(t *testing.T) {
	for _, shared := range []bool{false, true} {
		t.Run(map[bool]string{false: "growing", true: "shared"}[shared], func(t *testing.T) {
			mockey.PatchConvey("a missing key or failed registration must not publish an unprotected collection", t, func() {
				const collectionID = int64(991902)
				unavailable := merr.WrapErrServiceUnavailableMsg("key unavailable")
				lookup := mockey.Mock(hookutil.GetCollectionPluginContext).Return(nil, unavailable).Build()
				register := mockey.Mock(PutOrRefPluginContext).Return(unavailable).Build()
				release := mockey.Mock(UnRefPluginContext).Return(nil).Build()
				request := cipherCollectionRequest(collectionID, shared)
				collection, err := CreateCCollection(request)
				require.Nil(t, collection)
				require.ErrorIs(t, err, merr.ErrServiceUnavailable)
				require.Zero(t, register.Times())
				requireNoCipherEntry(t, collectionID)
				lookup.Return(&indexcgopb.StoragePluginContext{EncryptionKey: "binary-key-in-base64"}, nil)
				collection, err = CreateCCollection(request)
				require.Nil(t, collection)
				require.ErrorIs(t, err, merr.ErrServiceUnavailable)
				require.Zero(t, release.Times())
				requireNoCipherEntry(t, collectionID)
				register.Return(nil)
				collection, err = CreateCCollection(request)
				require.NoError(t, err)
				collection.Release()
				require.Equal(t, 1, release.Times(), "failed creation must not leave a context reference")
				requireNoCipherEntry(t, collectionID)
			})
		})
	}
}

func TestCollectionCipherContextWaitsForNativeInitialization(t *testing.T) {
	for _, shared := range []bool{false, true} {
		t.Run(map[bool]string{false: "growing", true: "shared"}[shared], func(t *testing.T) {
			mockey.PatchConvey("native initialization must finish before acquiring cipher ownership", t, func() {
				lookup := mockey.Mock(hookutil.GetCollectionPluginContext).Return(nil, nil).Build()
				request := cipherCollectionRequest(991903, shared)
				request.Schema.Name = string([]byte{0xff})
				collection, err := CreateCCollection(request)
				require.Error(t, err, "invalid schema cannot create a native collection")
				require.Nil(t, collection)
				require.Zero(t, lookup.Times())
				request.Schema.Name = "cipher-initialization-failure"
				request.IndexMeta.IndexMetas = []*segcorepb.FieldIndexMeta{{IndexName: string([]byte{0xff})}}
				collection, err = CreateCCollection(request)
				require.Error(t, err, "invalid index metadata cannot acquire cipher ownership")
				require.Nil(t, collection)
				require.Zero(t, lookup.Times())
				request.IndexMeta.IndexMetas = nil
				unavailable := merr.WrapErrServiceUnavailableMsg("native schema initialization failed")
				mockey.Mock((*CCollection).UpdateSchema).Return(unavailable).Build()
				collection, err = CreateCCollection(request)
				require.ErrorIs(t, err, merr.ErrServiceUnavailable)
				require.Nil(t, collection)
				require.Zero(t, lookup.Times(), "native rollback must not acquire a plugin-context reference")
				readCollectionSchemas.Lock()
				defer readCollectionSchemas.Unlock()
				require.NotContains(t, readCollectionSchemas.entries, sharedSchemaKey{request.CollectionID, request.Schema.Version})
			})
		})
	}
}

const cipherTestTimeout = 5 * time.Second

// A gate blocks only the first matching plugin call. Later calls stay observable.
type cipherTestGate struct {
	entered chan struct{}
	resume  chan struct{}
	first   atomic.Bool
	open    func()
	workers sync.WaitGroup
}

func newCipherTestGate() *cipherTestGate {
	g := &cipherTestGate{entered: make(chan struct{}), resume: make(chan struct{})}
	g.open = sync.OnceFunc(func() { close(g.resume) })
	return g
}

func (g *cipherTestGate) blockFirst() bool {
	if !g.first.CompareAndSwap(false, true) {
		return false
	}
	close(g.entered)
	<-g.resume
	return true
}

// Drain outstanding calls before PatchConvey removes its mocks, even on failure.
func (g *cipherTestGate) finish() {
	g.open()
	g.workers.Wait()
}

func awaitCipherTest[T any](t *testing.T, result <-chan T) T {
	t.Helper()
	select {
	case value := <-result:
		return value
	case <-time.After(cipherTestTimeout):
		t.Fatal("timed out waiting for cipher operation")
		var zero T
		return zero
	}
}

type cipherCreateResult struct {
	collection *CCollection
	err        error
}

func (g *cipherTestGate) create(req *CreateCCollectionRequest) <-chan cipherCreateResult {
	result := make(chan cipherCreateResult, 1)
	g.workers.Go(func() {
		collection, err := CreateCCollection(req)
		result <- cipherCreateResult{collection, err}
	})
	return result
}

func requireNoCipherEntry(t *testing.T, id int64) {
	t.Helper()
	collectionCipherContexts.Lock()
	defer collectionCipherContexts.Unlock()
	require.NotContains(t, collectionCipherContexts.entries, hookutil.EZ{EzID: 19, CollectionID: id})
}

func requireCipherWaiter(t *testing.T, id int64, result <-chan cipherCreateResult) {
	t.Helper()
	require.Eventually(t, func() bool {
		if !collectionCipherContexts.TryLock() {
			return false
		}
		defer collectionCipherContexts.Unlock()
		entry := collectionCipherContexts.entries[hookutil.EZ{EzID: 19, CollectionID: id}]
		return entry != nil && entry.waiters == 2
	}, cipherTestTimeout, time.Millisecond, "both operations must pin the same entry")
	select {
	case <-result:
		t.Fatal("same-EZ consumer returned while the native operation was blocked")
	default:
	}
}

func TestCollectionCipherBlockedLookupAllowsOtherCollections(t *testing.T) {
	mockey.PatchConvey("a cold shared binding can wait for a key independently", t, func() {
		const id = int64(991904)
		gate := newCipherTestGate()
		mockey.Mock(hookutil.GetCollectionPluginContext).To(func(_ []*commonpb.KeyValuePair, collectionID int64) (*indexcgopb.StoragePluginContext, error) {
			if collectionID == id {
				gate.blockFirst()
			}
			return &indexcgopb.StoragePluginContext{EncryptionKey: "key"}, nil
		}).Build()
		mockey.Mock(PutOrRefPluginContext).Return(nil).Build()
		mockey.Mock(UnRefPluginContext).Return(nil).Build()

		cached := cipherCollectionRequest(id+1, true)
		cached.Schema.Properties[0].Value = "20"
		existing, err := CreateCCollection(cached)
		require.NoError(t, err)
		defer existing.Release()
		defer gate.finish()

		blocked := gate.create(cipherCollectionRequest(id, true))
		awaitCipherTest(t, gate.entered)
		plaintext := cipherCollectionRequest(id+2, true)
		plaintext.Schema.Properties = nil
		other := cipherCollectionRequest(id+3, false)
		sharedOther := cipherCollectionRequest(id+3, true)
		other.Schema.Properties[0].Value = "21"
		sharedOther.Schema.Properties[0].Value = "21"
		for _, req := range []*CreateCCollectionRequest{plaintext, other, sharedOther, cached} {
			done := make(chan error, 1)
			gate.workers.Go(func() {
				collection, err := CreateCCollection(req)
				if err == nil {
					collection.Release()
				}
				done <- err
			})
			require.NoError(t, awaitCipherTest(t, done))
		}
		gate.open()
		first := awaitCipherTest(t, blocked)
		require.NoError(t, first.err)
		// The schema-only owner must not hold a second cipher reference.
		defer first.collection.Release()
		readCollectionSchemas.Lock()
		defer readCollectionSchemas.Unlock()
		owner := readCollectionSchemas.entries[sharedSchemaKey{id, 1}].collection
		require.Nil(t, owner.releaseCipherContext)
	})
}

func TestCollectionCipherConcurrentFirstAcquire(t *testing.T) {
	for _, scenario := range []string{"success", "lookup failure", "registration failure"} {
		t.Run(scenario, func(t *testing.T) {
			mockey.PatchConvey("a waiter refreshes after the first registration attempt finishes", t, func() {
				const id = int64(991905)
				gate := newCipherTestGate()
				defer gate.finish()
				lookup := mockey.Mock(hookutil.GetCollectionPluginContext).To(func(_ []*commonpb.KeyValuePair, _ int64) (*indexcgopb.StoragePluginContext, error) {
					if scenario == "lookup failure" && gate.blockFirst() {
						return nil, merr.ErrServiceUnavailable
					}
					return &indexcgopb.StoragePluginContext{EncryptionKey: "key"}, nil
				}).Build()
				register := mockey.Mock(PutOrRefPluginContext).To(func(_ *hookutil.EZ, _ string) error {
					if gate.blockFirst() && scenario == "registration failure" {
						return merr.ErrServiceUnavailable
					}
					return nil
				}).Build()
				unref := mockey.Mock(UnRefPluginContext).Return(nil).Build()
				firstCall := gate.create(cipherCollectionRequest(id, true))
				awaitCipherTest(t, gate.entered)
				secondCall := gate.create(cipherCollectionRequest(id, false))
				requireCipherWaiter(t, id, secondCall)
				gate.open()
				first, second := awaitCipherTest(t, firstCall), awaitCipherTest(t, secondCall)
				require.NoError(t, second.err)
				if scenario == "success" {
					require.NoError(t, first.err)
					first.collection.Release()
				} else {
					require.ErrorIs(t, first.err, merr.ErrServiceUnavailable)
					require.Nil(t, first.collection)
				}
				require.Equal(t, 2, lookup.Times())
				if scenario == "lookup failure" {
					require.Equal(t, 1, register.Times())
				} else {
					require.Equal(t, 2, register.Times())
				}
				require.Zero(t, unref.Times())
				second.collection.Release()
				require.Equal(t, 1, unref.Times())
				requireNoCipherEntry(t, id)
			})
		})
	}
}

func TestCollectionCipherAcquireDuringLastRelease(t *testing.T) {
	mockey.PatchConvey("a new consumer waits for unref before registering again", t, func() {
		const id = int64(991906)
		gate := newCipherTestGate()
		defer gate.finish()
		lookup := mockey.Mock(hookutil.GetCollectionPluginContext).Return(&indexcgopb.StoragePluginContext{EncryptionKey: "key"}, nil).Build()
		register := mockey.Mock(PutOrRefPluginContext).Return(nil).Build()
		unref := mockey.Mock(UnRefPluginContext).To(func(_ *hookutil.EZ) error {
			gate.blockFirst()
			return nil
		}).Build()
		first, err := CreateCCollection(cipherCollectionRequest(id, true))
		require.NoError(t, err)
		gate.workers.Go(first.Release)
		awaitCipherTest(t, gate.entered)
		freshCall := gate.create(cipherCollectionRequest(id, true))
		requireCipherWaiter(t, id, freshCall)
		require.Equal(t, 1, lookup.Times())
		require.Equal(t, 1, register.Times())
		gate.open()
		fresh := awaitCipherTest(t, freshCall)
		require.NoError(t, fresh.err)
		require.Equal(t, 2, lookup.Times())
		require.Equal(t, 2, register.Times())
		require.Equal(t, 1, unref.Times())
		fresh.collection.Release()
		require.Equal(t, 2, unref.Times())
		requireNoCipherEntry(t, id)
	})
}

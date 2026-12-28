package queryresource

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/hook"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/snview"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walview"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message/messageutil"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
)

type eventApplyingModule struct {
	recordingModule
	apply  func(context.Context, walview.VChannelResourceEvent) error
	closed atomic.Bool
}

func (m *eventApplyingModule) ApplyLiveEvent(ctx context.Context, event walview.VChannelResourceEvent) error {
	return m.apply(ctx, event)
}

func (m *eventApplyingModule) Close() {
	m.closed.Store(true)
}

func TestQueryRuntimeEventFailureByPublicationState(t *testing.T) {
	for name, cause := range map[string]error{
		"application": merr.ErrServiceInternal,
		"canceled":    context.Canceled,
		"deadline":    context.DeadlineExceeded,
	} {
		for _, ready := range []bool{false, true} {
			t.Run(name+map[bool]string{false: "/initializing", true: "/ready"}[ready], func(t *testing.T) {
				before, after := &recordingModule{}, &recordingModule{}
				applied := 0
				failed := &eventApplyingModule{apply: func(context.Context, walview.VChannelResourceEvent) error {
					applied++
					return cause
				}}
				r := NewQueryRuntime(before, failed, after)
				defer r.Close()
				barrierReached := false
				batch := []walview.VChannelResourceEvent{
					{SegmentSealed: &walview.SegmentSealedEvent{SegmentID: 1}},
					{Barrier: func() { barrierReached = true }},
					{SegmentSealed: &walview.SegmentSealedEvent{SegmentID: 2}},
				}
				if ready {
					require.NoError(t, r.Initialize(t.Context(), walview.VChannelWALView{}))
					// Feed one batch directly so the real drain's panic is observed
					// on the test goroutine, rather than crashing a dispatcher worker.
					r.pending = batch
					var panicValue any
					func() {
						defer func() { panicValue = recover() }()
						r.drainReady()
					}()
					panicErr, ok := panicValue.(error)
					require.True(t, ok, "live drain must panic with an error: %v", panicValue)
					require.ErrorIs(t, panicErr, cause)
				} else {
					r.Advance(qviews.DataVersion{StreamingVersion: 10})
					for _, event := range batch {
						require.True(t, r.ObserveEvent(t.Context(), event))
					}
					require.ErrorIs(t, r.Initialize(t.Context(), walview.VChannelWALView{}), cause)
					require.Equal(t, queryRuntimePreparing, r.state)
					require.Empty(t, before.advancedVersions())
					require.Empty(t, failed.advancedVersions())
					require.Empty(t, after.advancedVersions())
				}
				require.Equal(t, 1, applied)
				require.Equal(t, []int64{1}, before.segmentIDs(), "earlier modules may have partially applied the failed event")
				require.Empty(t, after.segmentIDs())
				require.False(t, barrierReached)
			})
		}
	}
}

func TestQueryRuntimeLiveDrainIgnoresPreparationCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var applicationContext context.Context
	module := &eventApplyingModule{apply: func(ctx context.Context, _ walview.VChannelResourceEvent) error {
		applicationContext = ctx
		return ctx.Err()
	}}
	r := NewQueryRuntime(module)
	defer r.Close()
	require.NoError(t, r.Initialize(ctx, walview.VChannelWALView{}))
	cancel()
	require.True(t, r.ObserveEvent(t.Context(), walview.VChannelResourceEvent{
		SegmentSealed: &walview.SegmentSealedEvent{SegmentID: 1},
	}))
	require.NotNil(t, applicationContext)
	select {
	case <-applicationContext.Done():
		require.Fail(t, "live drain context must ignore preparation cancellation")
	default:
	}
	require.NoError(t, applicationContext.Err())
	r.Close()
	require.ErrorIs(t, applicationContext.Err(), context.Canceled)
}

type queryRuntimeTestCipherDelegate struct {
	current atomic.Pointer[hook.Cipher]
}

func (d *queryRuntimeTestCipherDelegate) Init(params map[string]string) error {
	if c := d.current.Load(); c != nil && *c != nil {
		return (*c).Init(params)
	}
	return nil
}

func (d *queryRuntimeTestCipherDelegate) GetEncryptor(ezID, collectionID int64) (hook.Encryptor, []byte, error) {
	if c := d.current.Load(); c != nil && *c != nil {
		return (*c).GetEncryptor(ezID, collectionID)
	}
	return nil, nil, errors.New("test cipher not configured")
}

func (d *queryRuntimeTestCipherDelegate) GetDecryptor(ezID, collectionID int64, safeKey []byte) (hook.Decryptor, error) {
	if c := d.current.Load(); c != nil && *c != nil {
		return (*c).GetDecryptor(ezID, collectionID, safeKey)
	}
	return nil, errors.New("test cipher not configured")
}

func (d *queryRuntimeTestCipherDelegate) GetUnsafeKey(ezID, collectionID int64) []byte {
	if c := d.current.Load(); c != nil && *c != nil {
		return (*c).GetUnsafeKey(ezID, collectionID)
	}
	return nil
}

var queryRuntimeCipherDelegate = &queryRuntimeTestCipherDelegate{}

type failingDecryptCipher struct {
	decryptAttempts atomic.Int64
	reachedRetry    chan struct{}
}

func (*failingDecryptCipher) Init(map[string]string) error { return nil }
func (*failingDecryptCipher) GetEncryptor(int64, int64) (hook.Encryptor, []byte, error) {
	return noopEncryptor{}, []byte("safe-key"), nil
}

func (c *failingDecryptCipher) GetDecryptor(int64, int64, []byte) (hook.Decryptor, error) {
	if c.decryptAttempts.Add(1) == 2 {
		close(c.reachedRetry)
	}
	return nil, errors.New("ezk not found for ezID=7")
}

func (*failingDecryptCipher) GetUnsafeKey(int64, int64) []byte { return nil }

type noopEncryptor struct{}

func (noopEncryptor) Encrypt(plainText []byte) ([]byte, error) {
	return append([]byte(nil), plainText...), nil
}

func buildTestEncryptedDeleteImmutableMessage(t *testing.T, vchannel string) message.ImmutableMessage {
	t.Helper()
	mutable := message.NewDeleteMessageBuilderV1().
		WithVChannel(vchannel).
		WithHeader(&message.DeleteMessageHeader{CollectionId: 100, Rows: 1}).
		WithBody(&msgpb.DeleteRequest{
			CollectionID: 100,
			PartitionID:  10,
			NumRows:      1,
			PrimaryKeys:  &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{42}}}},
		}).
		MustBuildMutable()
	pre, err := message.EncryptBodyForWAL(mutable, 7, 100)
	require.NoError(t, err)
	encrypted, err := message.AssembleEncryptedWALMessage(mutable, pre)
	require.NoError(t, err)
	return encrypted.
		WithTimeTick(100).
		WithLastConfirmed(walimplstest.NewTestMessageID(1)).
		IntoImmutableMessage(walimplstest.NewTestMessageID(2))
}

type eventApplyingModuleBuilder struct {
	module *eventApplyingModule
}

func (b eventApplyingModuleBuilder) NewRuntime() (QueryRuntimeModule, error) {
	return b.module, nil
}

func TestQueryRuntimeCloseCancelsLiveDecryptRetry(t *testing.T) {
	cipher := &failingDecryptCipher{reachedRetry: make(chan struct{})}
	var h hook.Cipher = cipher
	queryRuntimeCipherDelegate.current.Store(&h)
	message.RegisterCipher(queryRuntimeCipherDelegate)
	t.Cleanup(func() { queryRuntimeCipherDelegate.current.Store(nil) })

	// Build an encrypted Delete ImmutableMessage with a cold body/payload cache
	// (simulating a read replica or evicted cache entry).
	imm := buildTestEncryptedDeleteImmutableMessage(t, "ch-1")

	var applyErr atomic.Pointer[error]
	module := &eventApplyingModule{
		apply: func(ctx context.Context, event walview.VChannelResourceEvent) error {
			err := messageutil.RangeDeleteEffects(ctx, event.Message, func(int64, *schemapb.IDs) {})
			if err != nil {
				applyErr.Store(&err)
			}
			return err
		},
	}

	r := NewQueryRuntime(module)
	require.NoError(t, r.Initialize(t.Context(), walview.VChannelWALView{}))

	// Feed the encrypted message directly and run drainReady on a goroutine so
	// we can observe any panic cleanly while Close() cancels the retry loop.
	r.mu.Lock()
	r.pending = []walview.VChannelResourceEvent{{Message: imm}}
	r.mu.Unlock()

	var drainPanic any
	drainDone := make(chan struct{})
	go func() {
		defer func() {
			drainPanic = recover()
			close(drainDone)
		}()
		r.drainReady()
	}()

	select {
	case <-cipher.reachedRetry:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for GetDecryptor retry loop to start")
	}

	closeDone := make(chan struct{})
	go func() {
		r.Close()
		close(closeDone)
	}()

	select {
	case <-closeDone:
	case <-time.After(5 * time.Second):
		t.Fatal("QueryRuntime.Close() deadlocked while GetDecryptor was retrying")
	}
	select {
	case <-drainDone:
	case <-time.After(5 * time.Second):
		t.Fatal("drainReady did not exit after QueryRuntime.Close()")
	}

	require.Nil(t, drainPanic, "expected clean exit on Close(), not panic: %v", drainPanic)
	require.GreaterOrEqual(t, cipher.decryptAttempts.Load(), int64(2))
	errPtr := applyErr.Load()
	require.NotNil(t, errPtr)
	require.ErrorIs(t, *errPtr, context.Canceled)
	require.True(t, module.closed.Load())
}

func TestManagerDualViewReleaseAndCloseNoDeadlockDuringLiveDecryptRetry(t *testing.T) {
	for _, tc := range []struct {
		name          string
		releaseSecond bool
	}{
		{name: "release_both_views", releaseSecond: true},
		{name: "release_first_then_close", releaseSecond: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cipher := &failingDecryptCipher{reachedRetry: make(chan struct{})}
			var h hook.Cipher = cipher
			queryRuntimeCipherDelegate.current.Store(&h)
			message.RegisterCipher(queryRuntimeCipherDelegate)
			t.Cleanup(func() { queryRuntimeCipherDelegate.current.Store(nil) })

			imm := buildTestEncryptedDeleteImmutableMessage(t, "ch-1")

			scheduler := nodescheduler.New(2)
			defer scheduler.Close()
			dispatcher := NewDispatcher(1)
			defer dispatcher.Close()

			var applyErr atomic.Pointer[error]
			module := &eventApplyingModule{
				apply: func(ctx context.Context, event walview.VChannelResourceEvent) error {
					if event.Message == nil {
						return nil
					}
					err := messageutil.RangeDeleteEffects(ctx, event.Message, func(int64, *schemapb.IDs) {})
					if err != nil {
						applyErr.Store(&err)
					}
					return err
				},
			}

			manager := NewManager(Config{
				Scheduler:  scheduler,
				Dispatcher: dispatcher,
				Builders:   []QueryRuntimeModuleBuilder{eventApplyingModuleBuilder{module: module}},
			})
			defer manager.Close()

			ready1, ready2 := make(chan struct{}), make(chan struct{})
			meta1, key1 := testManagerQueryViewMetaAndKey(1)
			meta2, key2 := testManagerQueryViewMetaAndKey(2)
			manager.AcquireLocked(snview.AcquireResource{
				Key:     key1,
				Meta:    meta1,
				OnReady: func() { close(ready1) },
			}, testManagerViewBuilder)
			manager.AcquireLocked(snview.AcquireResource{
				Key:     key2,
				Meta:    meta2,
				OnReady: func() { close(ready2) },
			}, testManagerViewBuilder)

			for name, ch := range map[string]chan struct{}{"view1": ready1, "view2": ready2} {
				select {
				case <-ch:
				case <-time.After(5 * time.Second):
					t.Fatalf("%s did not become ready", name)
				}
			}

			// Trigger live decrypt retry on the shared QueryRuntime while both views are retained.
			manager.ObserveEvent(t.Context(), walview.VChannelResourceEvent{Message: imm})
			select {
			case <-cipher.reachedRetry:
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for GetDecryptor retry loop to start")
			}

			// Releasing View #1 while View #2 remains must NOT deadlock Manager.mu or Advance().
			dropped1 := make(chan struct{})
			release1Done := make(chan struct{})
			go func() {
				manager.Release(snview.ReleaseResource{
					Key:       key1,
					OnDropped: func() { close(dropped1) },
				})
				close(release1Done)
			}()
			select {
			case <-release1Done:
			case <-time.After(5 * time.Second):
				t.Fatal("Manager.Release(view1) deadlocked while live drain held applyMu")
			}

			// ObserveEvent must remain unblocked on Manager.mu after releasing View #1.
			observeDone := make(chan struct{})
			go func() {
				manager.ObserveEvent(t.Context(), walview.VChannelResourceEvent{
					QueryBarrier: &walview.QueryBarrierEvent{TimeTick: 101},
				})
				close(observeDone)
			}()
			select {
			case <-observeDone:
			case <-time.After(5 * time.Second):
				t.Fatal("Manager.ObserveEvent deadlocked after Manager.Release(view1)")
			}

			if tc.releaseSecond {
				dropped2 := make(chan struct{})
				release2Done := make(chan struct{})
				go func() {
					manager.Release(snview.ReleaseResource{
						Key:       key2,
						OnDropped: func() { close(dropped2) },
					})
					close(release2Done)
				}()
				select {
				case <-release2Done:
				case <-time.After(5 * time.Second):
					t.Fatal("Manager.Release(view2) deadlocked")
				}
				for name, ch := range map[string]chan struct{}{"dropped1": dropped1, "dropped2": dropped2} {
					select {
					case <-ch:
					case <-time.After(5 * time.Second):
						t.Fatalf("timed out waiting for %s", name)
					}
				}
			} else {
				closeDone := make(chan struct{})
				go func() {
					manager.Close()
					close(closeDone)
				}()
				select {
				case <-closeDone:
				case <-time.After(5 * time.Second):
					t.Fatal("Manager.Close() deadlocked after releasing view1")
				}
				select {
				case <-dropped1:
				case <-time.After(5 * time.Second):
					t.Fatal("timed out waiting for view1 OnDropped after Manager.Close()")
				}
			}

			require.True(t, module.closed.Load())
			require.GreaterOrEqual(t, cipher.decryptAttempts.Load(), int64(2))
			errPtr := applyErr.Load()
			require.NotNil(t, errPtr)
			require.ErrorIs(t, *errPtr, context.Canceled)
		})
	}
}

func TestManagerDispatcherReleaseAdvancesMonotonically(t *testing.T) {
	scheduler := nodescheduler.New(2)
	defer scheduler.Close()
	dispatcher := NewDispatcher(1)
	defer dispatcher.Close()

	module := &eventApplyingModule{
		apply: func(context.Context, walview.VChannelResourceEvent) error { return nil },
	}
	manager := NewManager(Config{
		Scheduler:  scheduler,
		Dispatcher: dispatcher,
		Builders:   []QueryRuntimeModuleBuilder{eventApplyingModuleBuilder{module: module}},
	})
	defer manager.Close()

	keys := make([]qviews.QueryViewKey, 3)
	for i := range keys {
		meta, key := testManagerQueryViewMetaAndKey(int64(i + 1))
		keys[i] = key
		ready := make(chan struct{})
		manager.AcquireLocked(snview.AcquireResource{
			Key:     key,
			Meta:    meta,
			OnReady: func() { close(ready) },
		}, testManagerViewBuilder)
		select {
		case <-ready:
		case <-time.After(5 * time.Second):
			t.Fatalf("view %d did not become ready", i+1)
		}
	}

	manager.Release(snview.ReleaseResource{Key: keys[0]})
	require.Eventually(t, func() bool {
		versions := module.advancedVersions()
		return len(versions) >= 1 && versions[len(versions)-1].StreamingVersion == 2
	}, 5*time.Second, time.Millisecond)

	manager.Release(snview.ReleaseResource{Key: keys[1]})
	require.Eventually(t, func() bool {
		versions := module.advancedVersions()
		return len(versions) >= 1 && versions[len(versions)-1].StreamingVersion == 3
	}, 5*time.Second, time.Millisecond)

	versions := module.advancedVersions()
	for i := 1; i < len(versions); i++ {
		require.False(t, versions[i-1].GT(versions[i]), "non-monotonic advances: %v", versions)
	}
}

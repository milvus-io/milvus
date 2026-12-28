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
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walview"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message/messageutil"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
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

func TestQueryRuntimeCloseCancelsLiveDecryptRetry(t *testing.T) {
	cipher := &failingDecryptCipher{reachedRetry: make(chan struct{})}
	var h hook.Cipher = cipher
	queryRuntimeCipherDelegate.current.Store(&h)
	message.RegisterCipher(queryRuntimeCipherDelegate)
	t.Cleanup(func() { queryRuntimeCipherDelegate.current.Store(nil) })

	// Build an encrypted Delete ImmutableMessage with a cold body/payload cache
	// (simulating a read replica or evicted cache entry).
	mutable := message.NewDeleteMessageBuilderV1().
		WithVChannel("ch-1").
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
	imm := encrypted.
		WithTimeTick(100).
		WithLastConfirmed(walimplstest.NewTestMessageID(1)).
		IntoImmutableMessage(walimplstest.NewTestMessageID(2))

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

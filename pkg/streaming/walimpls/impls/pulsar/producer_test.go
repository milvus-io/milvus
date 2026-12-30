package pulsar

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/apache/pulsar-client-go/pulsar"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

const testProducerTopic = "public/default/test-channel"

// fakeProducerClient records producer options and returns createErr if set.
// events records the Close calls of the client and its producers in order.
type fakeProducerClient struct {
	pulsar.Client
	mu        sync.Mutex
	createErr error
	onCreate  func()
	options   []pulsar.ProducerOptions
	events    []string
}

func (c *fakeProducerClient) CreateProducer(options pulsar.ProducerOptions) (pulsar.Producer, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.options = append(c.options, options)
	if c.onCreate != nil {
		c.onCreate()
	}
	if c.createErr != nil {
		return nil, c.createErr
	}
	return &closeRecordingProducer{client: c}, nil
}

func (c *fakeProducerClient) Close() {
	c.record("client closed")
}

func (c *fakeProducerClient) record(event string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.events = append(c.events, event)
}

// factory returns a clientFactory that always returns c.
func (c *fakeProducerClient) factory() clientFactory {
	return func() (pulsar.Client, error) {
		return c, nil
	}
}

// closeRecordingProducer records its Close call into the events of its client.
type closeRecordingProducer struct {
	pulsar.Producer
	client *fakeProducerClient
}

func (p *closeRecordingProducer) Close() {
	p.client.record("producer closed")
}

func TestNewWALProducerCreatesExclusiveProducer(t *testing.T) {
	c := &fakeProducerClient{}

	p, err := newWALProducer(context.Background(), c.factory(), testProducerTopic, mlog.With())

	require.NoError(t, err)
	require.NotNil(t, p)
	assert.Equal(t, pulsar.Client(c), p.client)
	t.Cleanup(p.Close)
	require.Len(t, c.options, 1)
	assert.Equal(t, testProducerTopic, c.options[0].Topic)
	assert.Equal(t, pulsar.ProducerAccessModeExclusive, c.options[0].ProducerAccessMode)
	assert.Empty(t, c.events)
}

func TestNewWALProducerCompression(t *testing.T) {
	for _, tc := range []struct {
		codec     string
		level     string
		wantType  pulsar.CompressionType
		wantLevel pulsar.CompressionLevel
	}{
		{"none", "better", pulsar.NoCompression, pulsar.Default},
		{"lz4", "faster", pulsar.LZ4, pulsar.Default},
		{"zstd", "faster", pulsar.ZSTD, pulsar.Faster},
		{"zstd", "default", pulsar.ZSTD, pulsar.Default},
		{"zstd", "better", pulsar.ZSTD, pulsar.Better},
		{"invalid", "better", pulsar.ZSTD, pulsar.Better},
		{"zstd", "invalid", pulsar.ZSTD, pulsar.Default},
	} {
		t.Run(tc.codec+"/"+tc.level, func(t *testing.T) {
			cfg := &paramtable.Get().PulsarCfg
			defer cfg.ProducerCompressionType.SwapTempValue(cfg.ProducerCompressionType.SwapTempValue(tc.codec))
			defer cfg.ProducerCompressionLevel.SwapTempValue(cfg.ProducerCompressionLevel.SwapTempValue(tc.level))
			c := &fakeProducerClient{}
			p, err := newWALProducer(t.Context(), c.factory(), testProducerTopic, mlog.With())
			require.NoError(t, err)
			t.Cleanup(p.Close)
			require.Len(t, c.options, 1)
			assert.Equal(t, tc.wantType, c.options[0].CompressionType)
			assert.Equal(t, tc.wantLevel, c.options[0].CompressionLevel)
		})
	}
}

func TestPulsarChunkBudget(t *testing.T) {
	cfg := &paramtable.Get().PulsarCfg
	defer cfg.MaxMessageSize.SwapTempValue(cfg.MaxMessageSize.SwapTempValue(""))
	defer cfg.MessageReserveSize.SwapTempValue(cfg.MessageReserveSize.SwapTempValue(""))
	for _, tc := range []struct {
		codec                       string
		limit, reserve, wantReserve int
	}{
		{"none", 2 << 20, 8 << 10, 8 << 10},
		{"zstd", 2 << 20, 8 << 10, 16 << 10},
		{"invalid", 2 << 20, 8 << 10, 16 << 10}, // producer falls back to ZSTD
		{"lz4", 2 << 20, 8 << 10, 8192 + 8240},
		{"lz4", 5 << 20, 8 << 10, 8192 + 20576},
		// A configured reserve already covers some or all of the compression bound.
		{"zstd", 2 << 20, 12 << 10, 16 << 10},
		{"zstd", 2 << 20, 16 << 10, 16 << 10},
		{"zstd", 2 << 20, 64 << 10, 64 << 10},
		{"lz4", 2 << 20, 64 << 10, 64 << 10},
		{"lz4", 20 << 20, 64 << 10, 8192 + 82257},
		{"lz4", 20 << 20, 128 << 10, 128 << 10},
	} {
		t.Run(tc.codec+"/"+strconv.Itoa(tc.limit)+"/"+strconv.Itoa(tc.reserve), func(t *testing.T) {
			defer cfg.ProducerCompressionType.SwapTempValue(cfg.ProducerCompressionType.SwapTempValue(tc.codec))
			p, err := newWALProducer(t.Context(), (&fakeProducerClient{}).factory(), testProducerTopic, mlog.With())
			require.NoError(t, err)
			t.Cleanup(p.Close)
			w := &walImpl{producer: p}
			cfg.MaxMessageSize.SwapTempValue(strconv.Itoa(tc.limit))
			cfg.MessageReserveSize.SwapTempValue(strconv.Itoa(tc.reserve))
			require.Equal(t, tc.limit-tc.wantReserve, walimpls.ChunkPayloadSize(w))

			// Refreshing the reserve must never squeeze a chunk below the supported minimum.
			cfg.MessageReserveSize.SwapTempValue(strconv.Itoa(tc.limit - paramtable.MinWALRecordBudget))
			require.Equal(t, paramtable.MinWALRecordBudget, walimpls.ChunkPayloadSize(w))
		})
	}
}

func TestNewWALProducerUsesConfiguredAccessMode(t *testing.T) {
	for _, test := range []struct {
		mode     string
		expected pulsar.ProducerAccessMode
	}{
		{mode: producerAccessModeShared, expected: pulsar.ProducerAccessModeShared},
		{mode: producerAccessModeExclusiveWithFencing, expected: pulsar.ProducerAccessModeExclusiveWithFencing},
	} {
		t.Run(test.mode, func(t *testing.T) {
			accessMode := &paramtable.Get().PulsarCfg.ProducerAccessMode
			defer accessMode.SwapTempValue(accessMode.SwapTempValue(test.mode))
			c := &fakeProducerClient{}

			p, err := newWALProducer(context.Background(), c.factory(), testProducerTopic, mlog.With())

			require.NoError(t, err)
			t.Cleanup(p.Close)
			require.Len(t, c.options, 1)
			assert.Equal(t, test.expected, c.options[0].ProducerAccessMode)
		})
	}
}

func TestNewWALProducerReturnsCreateErrorWithoutRetry(t *testing.T) {
	busy := errors.New("server error: ProducerBusy")
	c := &fakeProducerClient{createErr: busy}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	p, err := newWALProducer(ctx, c.factory(), testProducerTopic, mlog.With())

	assert.ErrorIs(t, err, busy)
	assert.Nil(t, p)
	require.Len(t, c.options, 1)
	assert.Equal(t, []string{"client closed"}, c.events)
}

func TestNewWALProducerSkipsCreationIfClientArrivesAfterCancellation(t *testing.T) {
	c := &fakeProducerClient{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	p, err := newWALProducer(ctx, func() (pulsar.Client, error) {
		cancel()
		return c, nil
	}, testProducerTopic, mlog.With())

	assert.ErrorIs(t, err, context.Canceled)
	assert.Nil(t, p)
	assert.Empty(t, c.options)
	assert.Equal(t, []string{"client closed"}, c.events)
}

func TestNewWALProducerClosesProducerArrivingAfterCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c := &fakeProducerClient{onCreate: cancel}

	p, err := newWALProducer(ctx, c.factory(), testProducerTopic, mlog.With())

	assert.ErrorIs(t, err, context.Canceled)
	assert.Nil(t, p)
	require.Len(t, c.options, 1)
	assert.Equal(t, []string{"producer closed", "client closed"}, c.events)
}

func TestNewWALProducerFailsWhenClientCreationFails(t *testing.T) {
	clientErr := errors.New("create client failed")

	p, err := newWALProducer(context.Background(), func() (pulsar.Client, error) {
		return nil, clientErr
	}, testProducerTopic, mlog.With())

	assert.ErrorIs(t, err, clientErr)
	assert.Nil(t, p)
}

func TestWALProducerCloseClosesProducerThenClient(t *testing.T) {
	c := &fakeProducerClient{}
	p, err := newWALProducer(context.Background(), c.factory(), testProducerTopic, mlog.With())
	require.NoError(t, err)

	p.Close()

	assert.Equal(t, []string{"producer closed", "client closed"}, c.events)
}

type failingPulsarProducer struct {
	pulsar.Producer
	err error
}

func (p *failingPulsarProducer) Send(context.Context, *pulsar.ProducerMessage) (pulsar.MessageID, error) {
	return nil, p.err
}

// joinedError is an error with the Unwrap() []error method, as the standard library errors.Join returns.
type joinedError struct {
	errs []error
}

func (e *joinedError) Error() string {
	return "joined error"
}

func (e *joinedError) Unwrap() []error {
	return e.errs
}

func TestWALProducerSendMessageTooLarge(t *testing.T) {
	// The pinned SDK wraps its private size sentinel when flushing a batch.
	batchErr := fmt.Errorf("%w, size: %d, MaxMessageSize: %d",
		errors.New("encryptedPayload exceeds MaxMessageSize"), 2097254, 2097152)
	for _, tc := range []struct {
		name     string
		err      error
		tooLarge bool
	}{
		{"payload", pulsar.ErrMessageTooLarge, true},
		{"metadata", pulsar.ErrMetaTooLarge, true},
		{"compressed batch", batchErr, true},
		{"timeout", pulsar.ErrSendTimeout, false},
		{"unrelated size diagnostic", errors.New("connection failed while reading MaxMessageSize"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := &walProducer{producer: &failingPulsarProducer{err: tc.err}}
			_, err := p.Send(t.Context(), &pulsar.ProducerMessage{})
			require.ErrorIs(t, err, tc.err)
			require.Equal(t, tc.tooLarge, errors.Is(err, walimpls.ErrMessageTooLarge))
			require.False(t, errors.Is(err, walimpls.ErrFenced))
		})
	}
}

func TestWALProducerSendMarksUnusableProducerAsErrFenced(t *testing.T) {
	tests := []struct {
		name   string
		err    error
		fenced bool
	}{
		{
			name:   "fenced",
			err:    &joinedError{errs: []error{pulsar.ErrProducerFenced, errors.New("server error: ProducerFenced")}},
			fenced: true,
		},
		{
			name:   "topic terminated",
			err:    &joinedError{errs: []error{pulsar.ErrTopicTerminated, errors.New("server error: TopicTerminatedError")}},
			fenced: true,
		},
		{
			name:   "topic not found",
			err:    &joinedError{errs: []error{pulsar.ErrTopicNotfound, errors.New("server error: TopicNotFound")}},
			fenced: true,
		},
		{
			name:   "wrapped fenced",
			err:    errors.Wrap(&joinedError{errs: []error{errors.New("server error: ProducerFenced"), pulsar.ErrProducerFenced}}, "send message"),
			fenced: true,
		},
		{
			name:   "closed",
			err:    pulsar.ErrProducerClosed,
			fenced: true,
		},
		{
			name:   "not fenced",
			err:    errors.New("connection closed"),
			fenced: false,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			p := &walProducer{producer: &failingPulsarProducer{err: test.err}}

			_, err := p.Send(context.Background(), &pulsar.ProducerMessage{Payload: []byte("payload")})

			assert.ErrorIs(t, err, test.err)
			assert.Equal(t, test.fenced, errors.Is(err, walimpls.ErrFenced))
		})
	}
}

package pulsar

import (
	"context"

	"github.com/apache/pulsar-client-go/pulsar"
	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// clientFactory creates a pulsar client with its own connections and auth provider.
type clientFactory func() (pulsar.Client, error)

// walProducer is the pulsar producer of a read-write wal, with a pulsar client that serves only this producer.
// Close closes the client after the producer, so the broker drops the producer even if a reconnection
// registered it again on a new connection.
type walProducer struct {
	client          pulsar.Client
	producer        pulsar.Producer
	compressionType pulsar.CompressionType
}

// newWALProducer makes one producer creation attempt on a dedicated client.
// StreamingCoord owns retries after a failed WAL open.
func newWALProducer(ctx context.Context, newClient clientFactory, topic string, logger *mlog.Logger) (*walProducer, error) {
	config := &paramtable.Get().PulsarCfg
	if timeout := config.ProducerCreateTimeout.GetAsDurationByParse(); timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	if err := ctx.Err(); err != nil {
		return nil, merr.Wrap(err, "create pulsar producer")
	}
	accessModeValue := config.ProducerAccessMode.GetValue()
	accessMode, ok := producerAccessModeFromConfig(accessModeValue)
	if !ok {
		logger.Warn(ctx, "unknown pulsar producer access mode, use exclusive", mlog.String("producerAccessMode", accessModeValue))
		accessModeValue = paramtable.PulsarProducerAccessModeExclusive
	}

	compressionType, compressionLevel, compression := producerCompressionFromConfig(ctx, config, logger)

	client, err := newClient()
	if err != nil {
		return nil, merr.Wrap(err, "create pulsar client for producer")
	}
	if err := ctx.Err(); err != nil {
		client.Close()
		return nil, merr.Wrap(err, "create pulsar producer")
	}
	producer, err := client.CreateProducer(pulsar.ProducerOptions{
		Topic: topic,
		// Exclusive rejects the creation while another producer is connected.
		// ExclusiveWithFencing lets the SDK preempt that producer on a supported direct broker.
		ProducerAccessMode: accessMode,
		CompressionType:    compressionType,
		CompressionLevel:   compressionLevel,
	})
	if err != nil {
		client.Close()
		return nil, merr.Wrap(err, "create pulsar producer")
	}
	// The SDK does not accept a context for CreateProducer. Discard a producer
	// returned after this open was canceled or its creation deadline expired.
	if err := ctx.Err(); err != nil {
		producer.Close()
		client.Close()
		return nil, merr.Wrap(err, "create pulsar producer")
	}
	logger.Info(ctx, "pulsar create producer done",
		mlog.String("producerAccessMode", accessModeValue),
		mlog.String("producerCompression", compression))
	return &walProducer{client: client, producer: producer, compressionType: compressionType}, nil
}

// producerCompressionFromConfig returns the SDK options and the effective setting for logging.
// Only ZSTD uses a level. The CGO client maps pulsar.Default to ZSTD level 5.
func producerCompressionFromConfig(ctx context.Context, config *paramtable.PulsarConfig, logger *mlog.Logger) (pulsar.CompressionType, pulsar.CompressionLevel, string) {
	switch codec := config.ProducerCompressionType.GetValue(); codec {
	case "none":
		return pulsar.NoCompression, pulsar.Default, codec
	case "lz4":
		return pulsar.LZ4, pulsar.Default, codec
	case "zstd":
	default:
		logger.Warn(ctx, "unknown pulsar producer compression type, using zstd", mlog.String("producerCompressionType", codec))
	}

	switch level := config.ProducerCompressionLevel.GetValue(); level {
	case "faster":
		return pulsar.ZSTD, pulsar.Faster, "zstd/faster"
	case "better":
		return pulsar.ZSTD, pulsar.Better, "zstd/better"
	case "default":
	default:
		logger.Warn(ctx, "unknown pulsar producer compression level, using default", mlog.String("producerCompressionLevel", level))
	}
	return pulsar.ZSTD, pulsar.Default, "zstd/default"
}

// Send distinguishes a rejected record from a producer that can never write again.
func (p *walProducer) Send(ctx context.Context, msg *pulsar.ProducerMessage) (pulsar.MessageID, error) {
	id, err := p.producer.Send(ctx, msg)
	if err == nil {
		return id, nil
	}
	if isProducerUnusable(err) {
		return nil, errors.Mark(err, walimpls.ErrFenced)
	}
	// Batch flush wraps internal.ErrExceedMaxMessageSize after compression.
	// The pinned client only logs ErrMessageTooLarge on that path, so match
	// the exact private sentinel at the root, never the surrounding text.
	if errors.IsAny(err, pulsar.ErrMessageTooLarge, pulsar.ErrMetaTooLarge) ||
		errors.UnwrapAll(err).Error() == "encryptedPayload exceeds MaxMessageSize" {
		return nil, errors.Mark(err, walimpls.ErrMessageTooLarge)
	}
	return id, err
}

// Close closes the producer, and then the client with all its broker connections.
func (p *walProducer) Close() {
	p.producer.Close()
	p.client.Close()
}

// isProducerUnusable returns true if err shows that the producer is closed or fenced, or its topic is terminated or not found.
// Such a producer can never write again.
func isProducerUnusable(err error) bool {
	for e := err; e != nil; e = errors.UnwrapOnce(e) {
		if errors.IsAny(e, pulsar.ErrProducerFenced, pulsar.ErrProducerClosed, pulsar.ErrTopicTerminated, pulsar.ErrTopicNotfound) {
			return true
		}
		// The pulsar client joins errors with the standard library errors.Join,
		// which errors.Is of github.com/cockroachdb/errors v1.9.1 cannot unwrap.
		if joined, ok := e.(interface{ Unwrap() []error }); ok {
			for _, inner := range joined.Unwrap() {
				if isProducerUnusable(inner) {
					return true
				}
			}
		}
	}
	return false
}

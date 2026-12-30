package pulsar

import (
	"context"

	"github.com/apache/pulsar-client-go/pulsar"
	"github.com/pierrec/lz4/v4"
	"golang.org/x/time/rate"

	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/helper"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

var _ walimpls.WALImpls = (*walImpl)(nil)

type walImpl struct {
	*helper.WALHelper
	c                  pulsar.Client // shared by readers, truncate and the backlog clear helper.
	producer           *walProducer  // nil for a read-only wal.
	backlogClearHelper *backlogClearHelper
	tenant             tenant
}

func (w *walImpl) WALName() message.WALName {
	return message.WALNamePulsar
}

// CompressionOverhead uses the codec selected at producer creation. Bound the
// full record because Pulsar compresses per-message metadata with the payload.
func (w *walImpl) CompressionOverhead(maxMessageSize int) int {
	if w.producer == nil {
		return 0
	}
	switch w.producer.compressionType {
	case pulsar.LZ4:
		return lz4.CompressBlockBound(maxMessageSize) - maxMessageSize
	case pulsar.ZSTD:
		// ZSTD_compressBound(n) - n for n >= 128 KiB. Milvus enforces at least 256 KiB.
		return maxMessageSize / 256
	default:
		return 0
	}
}

func (w *walImpl) Append(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
	if w.Channel().AccessMode != types.AccessModeRW {
		panic("write on a wal that is not in read-write mode")
	}
	pb := msg.IntoMessageProto()
	recordSize := estimatePulsarRecordSize(pb.Payload, pb.Properties)
	id, err := w.producer.Send(ctx, &pulsar.ProducerMessage{
		Payload:    pb.Payload,
		Properties: pb.Properties,
	})
	// Observe the append traffic even if the message is not sent successfully.
	// Because if the write is failed, the message may be already written to the pulsar topic.
	w.backlogClearHelper.ObserveAppend(recordSize)
	if err != nil {
		w.Log().RatedWarn(ctx, rate.Limit(1), "send message to pulsar failed", mlog.Err(err))
		return nil, err
	}
	return pulsarID{id}, nil
}

// estimatePulsarRecordSize counts the bytes handed to Pulsar for one physical
// record. MutableMessage.EstimateSize intentionally reports plaintext logical
// size for encrypted messages; using it here would therefore count the full
// logical payload once for every encrypted WAL chunk.
func estimatePulsarRecordSize(payload []byte, properties map[string]string) int {
	size := len(payload)
	for key, value := range properties {
		size += len(key) + len(value)
	}
	return size
}

func (w *walImpl) Read(ctx context.Context, opt walimpls.ReadOption) (s walimpls.ScannerImpls, err error) {
	if _, latest := opt.DeliverPolicy.GetPolicy().(*streamingpb.DeliverPolicy_Latest); latest {
		return nil, merr.WrapErrParameterInvalidMsg("latest delivery policy is deprecated; use All, StartFrom or StartAfter")
	}
	topic := w.tenant.MustGetFullTopicName(w.Channel().Name)
	ch := make(chan pulsar.ReaderMessage, 1)
	readerOpt := pulsar.ReaderOptions{
		Topic:             topic,
		Name:              opt.Name,
		MessageChannel:    ch,
		ReceiverQueueSize: opt.ReadAheadBufferSize,
	}

	switch t := opt.DeliverPolicy.GetPolicy().(type) {
	case *streamingpb.DeliverPolicy_All:
		readerOpt.StartMessageID = pulsar.EarliestMessageID()
	case *streamingpb.DeliverPolicy_StartFrom:
		id, err := unmarshalMessageID(t.StartFrom.GetId())
		if err != nil {
			return nil, err
		}
		readerOpt.StartMessageID = id
		readerOpt.StartMessageIDInclusive = true
	case *streamingpb.DeliverPolicy_StartAfter:
		id, err := unmarshalMessageID(t.StartAfter.GetId())
		if err != nil {
			return nil, err
		}
		readerOpt.StartMessageID = id
		readerOpt.StartMessageIDInclusive = false
	}
	reader, err := w.c.CreateReader(readerOpt)
	if err != nil {
		return nil, err
	}
	return newScanner(opt.Name, reader), nil
}

func (w *walImpl) Truncate(ctx context.Context, id message.MessageID) error {
	if w.Channel().AccessMode != types.AccessModeRW {
		panic("truncate on a wal that is not in read-write mode")
	}
	if w.backlogClearHelper != nil {
		// The backlogClearHelper is always non-nil currently, so we can determine the truncate position
		return nil
	}
	topic := w.tenant.MustGetFullTopicName(w.Channel().Name)
	cursor, err := w.c.Subscribe(pulsar.ConsumerOptions{
		Topic:                    topic,
		SubscriptionName:         truncateCursorSubscriptionName,
		Type:                     pulsar.Exclusive,
		MaxPendingChunkedMessage: 1, // We cannot set it to 0, because the 0 means 100.
		ReceiverQueueSize:        1, // We cannot set it to 0, because the 0 means 1000.
		StartMessageIDInclusive:  true,
	})
	if err != nil {
		return err
	}
	defer cursor.Close()
	return cursor.Seek(id.(pulsarID).PulsarID())
}

func (w *walImpl) Close() {
	if w.producer != nil {
		w.producer.Close()
	}
	if w.backlogClearHelper != nil {
		w.backlogClearHelper.Close()
	}
}

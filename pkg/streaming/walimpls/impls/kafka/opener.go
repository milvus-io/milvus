package kafka

import (
	"context"
	"fmt"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/confluentinc/confluent-kafka-go/kafka"

	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/helper"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
)

var _ walimpls.OpenerImpls = (*openerImpl)(nil)

// newOpenerImpl creates a new openerImpl instance.
func newOpenerImpl(p *kafka.Producer, consumerConfig kafka.ConfigMap) *openerImpl {
	o := &openerImpl{
		n:              syncutil.NewAsyncTaskNotifier[struct{}](),
		p:              p,
		consumerConfig: consumerConfig,
	}
	go o.execute()
	return o
}

// openerImpl is the opener implementation for kafka wal.
type openerImpl struct {
	n              *syncutil.AsyncTaskNotifier[struct{}]
	p              *kafka.Producer
	consumerConfig kafka.ConfigMap
}

func (o *openerImpl) Open(ctx context.Context, opt *walimpls.OpenOption) (walimpls.WALImpls, error) {
	if err := opt.Validate(); err != nil {
		return nil, err
	}
	return &walImpl{
		WALHelper:      helper.NewWALHelper(opt),
		p:              o.p,
		consumerConfig: o.consumerConfig,
	}, nil
}

func (o *openerImpl) execute() {
	defer o.n.Finish(struct{}{})

	for {
		select {
		case <-o.n.Context().Done():
			return
		case ev, ok := <-o.p.Events():
			if !ok {
				panic("kafka producer events channel should never be closed before the execute observer exit")
			}
			switch ev := ev.(type) {
			case kafka.Error:
				mlog.Error(context.TODO(), "kafka producer error", mlog.Err(ev))
				if ev.IsFatal() {
					panic(fmt.Sprintf("kafka producer error is fatal, %s", ev.Error()))
				}
			default:
				// ignore other events
				mlog.Debug(context.TODO(), "kafka producer incoming non-message, non-error event", mlog.String("event", ev.String()))
			}
		}
	}
}

func (o *openerImpl) Close() {
	o.n.Cancel()
	o.n.BlockUntilFinish()
	o.p.Close()
}

const kafkaTransactionInitializationTimeout = 30 * time.Second

var _ walimpls.OpenerImpls = (*transactionalOpener)(nil)

// transactionalOpener creates a dedicated producer for each writable WAL.
// Read-only opens only carry the consumer configuration.
type transactionalOpener struct {
	producerConfig kafka.ConfigMap
	consumerConfig kafka.ConfigMap
}

func (o *transactionalOpener) Open(ctx context.Context, opt *walimpls.OpenOption) (walimpls.WALImpls, error) {
	if err := opt.Validate(); err != nil {
		return nil, err
	}
	w := &walImpl{
		WALHelper:      helper.NewWALHelper(opt),
		consumerConfig: o.consumerConfig,
	}
	if opt.Channel.AccessMode != types.AccessModeRW {
		return w, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, merr.Wrap(err, "open Kafka transactional WAL")
	}
	pchannel := opt.Channel.Name
	config := cloneKafkaConfig(o.producerConfig)
	// Every owner of this topic must initialize the same ID to fence its predecessor.
	config.SetKey("transactional.id", "milvus-wal-"+pchannel)
	// Append uses delivery reports, rather than the SDK's buffered ProduceChannel.
	config.SetKey("go.produce.channel.size", 1)
	if _, ok := config["go.events.channel.size"]; !ok {
		config.SetKey("go.events.channel.size", 64)
	}
	p, err := kafka.NewProducer(&config)
	if err != nil {
		return nil, errors.Mark(merr.Wrap(err, "create Kafka transactional WAL producer"), walimpls.ErrFenced)
	}
	go func() {
		for event := range p.Events() {
			if err, ok := event.(kafka.Error); ok {
				mlog.Warn(ctx, "Kafka transactional WAL producer event",
					mlog.String("pchannel", pchannel), mlog.Err(err))
			}
		}
	}()
	initCtx, cancel := context.WithTimeout(ctx, kafkaTransactionInitializationTimeout)
	defer cancel()
	if err := initCtx.Err(); err != nil {
		p.Close()
		return nil, merr.Wrap(err, "initialize Kafka WAL transactions")
	}
	if err := p.InitTransactions(initCtx); err != nil {
		p.Close()
		// Initialization may have advanced the producer epoch. A failed open
		// must go through Coord before another producer can acquire it.
		return nil, errors.Mark(merr.Wrap(err, "initialize Kafka WAL transactions"), walimpls.ErrFenced)
	}
	if err := initCtx.Err(); err != nil {
		p.Close()
		return nil, errors.Mark(merr.Wrap(err, "initialize Kafka WAL transactions"), walimpls.ErrFenced)
	}
	w.transactionalWriter = newKafkaTransactionalWriter(p)
	return w, nil
}

// Close has no shared producer to release.
func (o *transactionalOpener) Close() {}

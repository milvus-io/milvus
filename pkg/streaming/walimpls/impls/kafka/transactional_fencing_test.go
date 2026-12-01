package kafka

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/confluentinc/confluent-kafka-go/kafka"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/options"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestKafkaTransactionalOpenRejectsInvalidProducerConfig(t *testing.T) {
	opener := &transactionalOpener{producerConfig: kafka.ConfigMap{"acks": "0"}}
	opt := &walimpls.OpenOption{Channel: types.PChannelInfo{
		Name: "test-transactional-open", Term: 1, AccessMode: types.AccessModeRO,
	}}
	reader, err := opener.Open(t.Context(), opt)
	require.NoError(t, err)
	reader.Close()

	opt.Channel.AccessMode = types.AccessModeRW
	writer, err := opener.Open(t.Context(), opt)
	require.Nil(t, writer)
	require.True(t, errors.Is(err, walimpls.ErrFenced), "%v", err)
	require.ErrorContains(t, err, "create Kafka transactional WAL producer")
}

func TestKafkaTransactionalWALFencesPreviousWriter(t *testing.T) {
	if os.Getenv("MILVUS_TEST_KAFKA_TRANSACTIONS") != "true" {
		t.Skip("set MILVUS_TEST_KAFKA_TRANSACTIONS=true to test against a transaction-capable Kafka broker")
	}
	_, libraryVersion := kafka.LibraryVersion()
	t.Logf("librdkafka version: %s", libraryVersion)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()

	config := &paramtable.Get().KafkaCfg
	previous := config.EnableTransactionalWAL.SwapTempValue("false")
	t.Cleanup(func() { config.EnableTransactionalWAL.SwapTempValue(previous) })
	isolationKey := paramtable.KafkaConsumerConfigPrefix + "isolation.level"
	previousIsolation, existed := config.ConsumerExtraConfig.GetValue()["isolation.level"]
	t.Cleanup(func() {
		if existed {
			require.NoError(t, paramtable.Get().SaveGroup(map[string]string{isolationKey: previousIsolation}))
		} else {
			require.NoError(t, paramtable.Get().Reset(isolationKey))
		}
	})
	channel := types.PChannelInfo{
		Name:       fmt.Sprintf("test-transactional-wal-%d", time.Now().UnixNano()),
		Term:       1,
		AccessMode: types.AccessModeRW,
	}
	appendRecord := func(w walimpls.WALImpls, value string) message.MessageID {
		id, err := w.Append(ctx, message.NewMutableMessageBeforeAppend([]byte(value), map[string]string{"test-record": value}))
		require.NoError(t, err)
		require.NotNil(t, id)
		return id
	}
	readRecords := func(w walimpls.WALImpls, values []string, ids []message.MessageID) {
		scanner, err := w.Read(ctx, walimpls.ReadOption{
			Name:          fmt.Sprintf("test-transactional-reader-%d", time.Now().UnixNano()),
			DeliverPolicy: options.DeliverPolicyAll(),
		})
		require.NoError(t, err)
		defer func() { require.NoError(t, scanner.Close()) }()
		for i, value := range values {
			select {
			case msg, ok := <-scanner.Chan():
				require.True(t, ok, "scanner stopped before record %q", value)
				require.Equal(t, value, string(msg.Payload()))
				require.True(t, ids[i].EQ(msg.MessageID()), "message ID changed for %q", value)
				property, exists := msg.Properties().Get("test-record")
				require.True(t, exists)
				require.Equal(t, value, property)
			case <-ctx.Done():
				t.Fatalf("reading record %q: %v", value, ctx.Err())
			}
		}
	}

	// First activation requires the old nontransactional writer to be drained
	// and stopped. Transactions cannot fence a producer that never used its ID.
	legacyID := func() message.MessageID {
		opener, err := (&builderImpl{}).Build()
		require.NoError(t, err)
		defer opener.Close()
		w, err := opener.Open(ctx, &walimpls.OpenOption{Channel: channel})
		require.NoError(t, err)
		defer w.Close()
		return appendRecord(w, "legacy")
	}()
	config.EnableTransactionalWAL.SwapTempValue("true")
	// An existing consumer override must not expose aborted records after enablement.
	require.NoError(t, paramtable.Get().SaveGroup(map[string]string{isolationKey: "read_uncommitted"}))
	require.Equal(t, "read_uncommitted", config.ConsumerExtraConfig.GetValue()["isolation.level"])
	firstOpener, err := (&builderImpl{}).Build()
	require.NoError(t, err)
	defer firstOpener.Close()
	secondOpener, err := (&builderImpl{}).Build()
	require.NoError(t, err)
	defer secondOpener.Close()

	channel.Term = 2
	first, err := firstOpener.Open(ctx, &walimpls.OpenOption{Channel: channel})
	require.NoError(t, err)
	defer first.Close()
	readRecords(first, []string{"legacy"}, []message.MessageID{legacyID})
	firstID := appendRecord(first, "first-owner")

	channel.Term = 3
	channel.AccessMode = types.AccessModeRO
	reader, err := secondOpener.Open(ctx, &walimpls.OpenOption{Channel: channel})
	require.NoError(t, err)
	defer reader.Close()
	readRecords(reader, []string{"legacy", "first-owner"}, []message.MessageID{legacyID, firstID})
	afterReadID := appendRecord(first, "first-owner-after-ro-open")

	channel.Term = 4
	channel.AccessMode = types.AccessModeRW
	second, err := secondOpener.Open(ctx, &walimpls.OpenOption{Channel: channel})
	require.NoError(t, err)
	defer second.Close()
	id, err := first.Append(ctx, message.NewMutableMessageBeforeAppend([]byte("fenced-owner"), nil))
	require.True(t, errors.Is(err, walimpls.ErrFenced), "old writer append error: %v", err)
	var kafkaErr kafka.Error
	require.True(t, errors.As(err, &kafkaErr), "%v", err)
	require.Contains(t, []kafka.ErrorCode{kafka.ErrFenced, kafka.ErrProducerFenced, kafka.ErrInvalidProducerEpoch}, kafkaErr.Code())
	require.Nil(t, id)
	secondID := appendRecord(second, "second-owner")

	// Persist and then abort a separate transaction. The end marker below makes
	// a read_uncommitted scanner observably fail instead of merely timing out.
	producerConfig := getBasicConfig(config)
	require.NoError(t, producerConfig.SetKey("transactional.id", "aborted-"+channel.Name))
	aborted, err := kafka.NewProducer(&producerConfig)
	require.NoError(t, err)
	defer aborted.Close()
	require.NoError(t, aborted.InitTransactions(ctx))
	require.NoError(t, aborted.BeginTransaction())
	delivery := make(chan kafka.Event, 1)
	require.NoError(t, aborted.Produce(&kafka.Message{
		TopicPartition: kafka.TopicPartition{Topic: &channel.Name, Partition: 0},
		Value:          []byte("aborted-record"),
	}, delivery))
	select {
	case event := <-delivery:
		require.NoError(t, event.(*kafka.Message).TopicPartition.Error)
	case <-ctx.Done():
		t.Fatalf("persisting the aborted record: %v", ctx.Err())
	}
	require.NoError(t, aborted.AbortTransaction(ctx))
	afterAbortID := appendRecord(second, "after-abort")
	values := []string{"legacy", "first-owner", "first-owner-after-ro-open", "second-owner", "after-abort"}
	ids := []message.MessageID{legacyID, firstID, afterReadID, secondID, afterAbortID}
	readRecords(reader, values, ids)

	// Disabling transactional writes must not make retained committed history
	// unreadable. A rollback reader must still explicitly use read_committed.
	config.EnableTransactionalWAL.SwapTempValue("false")
	require.NoError(t, paramtable.Get().SaveGroup(map[string]string{isolationKey: "read_committed"}))
	rollbackOpener, err := (&builderImpl{}).Build()
	require.NoError(t, err)
	defer rollbackOpener.Close()
	channel.AccessMode = types.AccessModeRO
	rollbackReader, err := rollbackOpener.Open(ctx, &walimpls.OpenOption{Channel: channel})
	require.NoError(t, err)
	defer rollbackReader.Close()
	readRecords(rollbackReader, values, ids)
}

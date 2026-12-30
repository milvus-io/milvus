package pulsar

import (
	"bytes"
	"context"
	"fmt"
	"math/rand"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/pierrec/lz4/v4"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/options"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/autowalimpls"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/registry"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestMain(m *testing.M) {
	paramtable.Init()
	m.Run()
}

func TestTenant(t *testing.T) {
	tenant := tenant{
		tenant:    "milvus",
		namespace: "aaa",
	}
	assert.Equal(t, "milvus/aaa/test", tenant.MustGetFullTopicName("test"))
}

func TestRegistry(t *testing.T) {
	registeredB := registry.MustGetBuilder(message.WALNamePulsar)
	assert.NotNil(t, registeredB)
	assert.Equal(t, message.WALNamePulsar, registeredB.Name())

	id, err := message.UnmarshalMessageID(&commonpb.MessageID{
		WALName: commonpb.WALName(message.WALNamePulsar),
		Id:      newMessageIDOfPulsar(1, 2, 3).Marshal(),
	})
	assert.NoError(t, err)
	assert.True(t, id.EQ(newMessageIDOfPulsar(1, 2, 3)))
}

func TestPulsar(t *testing.T) {
	walimpls.NewWALImplsTestFramework(t, 100, &builderImpl{}).Run()
}

func TestPulsarMixedProducerCompression(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	opener, err := (&builderImpl{}).Build()
	require.NoError(t, err)
	defer opener.Close()

	channel := types.PChannelInfo{
		Name:       fmt.Sprintf("mixed-compression-%d", time.Now().UnixNano()),
		AccessMode: types.AccessModeRW,
	}
	cfg := &paramtable.Get().PulsarCfg
	defer cfg.ProducerCompressionType.SwapTempValue(cfg.ProducerCompressionType.SwapTempValue(""))
	defer cfg.ProducerCompressionLevel.SwapTempValue(cfg.ProducerCompressionLevel.SwapTempValue(""))
	// Simulate an upgrade, changes of codec and level, and a rollback.
	settings := []struct{ codec, level string }{
		{"none", "default"},
		{"zstd", "default"},
		{"lz4", "default"},
		{"zstd", "faster"},
		{"zstd", "better"},
		{"none", "default"},
	}
	var ids []message.MessageID
	for i, setting := range settings {
		cfg.ProducerCompressionType.SwapTempValue(setting.codec)
		cfg.ProducerCompressionLevel.SwapTempValue(setting.level)
		channel.Term = int64(i + 1)
		w, err := opener.Open(ctx, &walimpls.OpenOption{Channel: channel})
		require.NoError(t, err)
		preset := setting.codec + "/" + setting.level
		payload := bytes.Repeat([]byte(preset), 16384)
		id, err := w.Append(ctx, message.NewMutableMessageBeforeAppend(payload, map[string]string{"preset": preset}))
		w.Close()
		require.NoError(t, err)
		ids = append(ids, id)
	}

	channel.AccessMode = types.AccessModeRO
	w, err := opener.Open(ctx, &walimpls.OpenOption{Channel: channel})
	require.NoError(t, err)
	defer w.Close()
	scanner, err := w.Read(ctx, walimpls.ReadOption{
		Name:          "mixed-compression",
		DeliverPolicy: options.DeliverPolicyAll(),
	})
	require.NoError(t, err)
	defer scanner.Close()
	for i, setting := range settings {
		preset := setting.codec + "/" + setting.level
		select {
		case msg, ok := <-scanner.Chan():
			require.True(t, ok)
			require.True(t, ids[i].EQ(msg.MessageID()))
			require.Equal(t, bytes.Repeat([]byte(preset), 16384), msg.Payload())
			require.Equal(t, map[string]string{"preset": preset}, msg.Properties().ToRawMap())
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
}

func TestPulsarIncompressibleChunk(t *testing.T) {
	for _, codec := range []string{"lz4", "zstd"} {
		t.Run(codec, func(t *testing.T) {
			testPulsarIncompressibleChunk(t, codec)
		})
	}
}

func testPulsarIncompressibleChunk(t *testing.T, codec string) {
	const limit = 2 << 20
	const reserve = 8 << 10
	cfg := &paramtable.Get().PulsarCfg
	defer cfg.MaxMessageSize.SwapTempValue(cfg.MaxMessageSize.SwapTempValue(strconv.Itoa(limit)))
	defer cfg.MessageReserveSize.SwapTempValue(cfg.MessageReserveSize.SwapTempValue(strconv.Itoa(reserve)))
	defer cfg.ProducerCompressionType.SwapTempValue(cfg.ProducerCompressionType.SwapTempValue(codec))

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	opener, err := (&builderImpl{}).Build()
	require.NoError(t, err)
	defer opener.Close()
	w, err := opener.Open(ctx, &walimpls.OpenOption{Channel: types.PChannelInfo{
		Name:       fmt.Sprintf("incompressible-%d", time.Now().UnixNano()),
		Term:       1,
		AccessMode: types.AccessModeRW,
	}})
	require.NoError(t, err)
	auto := autowalimpls.New(w, nil)
	defer auto.Close()

	// A config change must not change the codec of an already open producer.
	cfg.ProducerCompressionType.SwapTempValue("none")
	budget := walimpls.ChunkPayloadSize(auto)
	payload := make([]byte, limit)
	rand.New(rand.NewSource(42)).Read(payload)
	msg := message.NewMutableMessageBeforeAppend(payload, map[string]string{}).WithTimeTick(1)
	chunks := message.SplitIntoChunks(msg, budget)
	require.Len(t, chunks, 2)
	// Append directly to the physical WAL so a size error cannot retry forever.
	for _, chunk := range chunks {
		_, err := w.Append(ctx, chunk)
		require.NoError(t, err)
	}
	n := len(chunks[0].Payload())
	if codec == "lz4" {
		require.LessOrEqual(t, lz4.CompressBlockBound(n), limit-reserve)
	} else {
		require.LessOrEqual(t, n+n/256, limit-reserve)
	}

	scanner, err := w.Read(ctx, walimpls.ReadOption{
		Name:          "incompressible",
		DeliverPolicy: options.DeliverPolicyAll(),
	})
	require.NoError(t, err)
	defer scanner.Close()
	var assembler message.ChunkAssembler
	var assembled message.ImmutableMessage
	for range chunks {
		select {
		case chunk, ok := <-scanner.Chan():
			require.True(t, ok)
			var handled bool
			assembled, handled, err = assembler.Push(chunk)
			require.NoError(t, err)
			require.True(t, handled)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	require.NotNil(t, assembled)
	require.True(t, bytes.Equal(payload, assembled.Payload()))
}

func TestPulsarExclusiveProducer(t *testing.T) {
	accessMode := &paramtable.Get().PulsarCfg.ProducerAccessMode
	defer accessMode.SwapTempValue(accessMode.SwapTempValue(producerAccessModeExclusive))

	opener, err := (&builderImpl{}).Build()
	require.NoError(t, err)
	defer opener.Close()

	pchannel := types.PChannelInfo{
		Name:       fmt.Sprintf("test-exclusive-producer-%d", time.Now().UnixNano()),
		Term:       1,
		AccessMode: types.AccessModeRW,
	}
	first, err := opener.Open(context.Background(), &walimpls.OpenOption{Channel: pchannel})
	require.NoError(t, err)
	firstClosed := false
	defer func() {
		if !firstClosed {
			first.Close()
		}
	}()

	pchannel.Term = 2
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	second, err := opener.Open(ctx, &walimpls.OpenOption{Channel: pchannel})
	cancel()
	require.Error(t, err, "the second open should fail while the first producer is connected")
	require.False(t, errors.Is(err, context.DeadlineExceeded), "producer creation should fail without waiting for the open deadline")
	require.ErrorContains(t, err, "create pulsar producer")
	require.Nil(t, second)

	ctx, cancel = context.WithTimeout(context.Background(), 30*time.Second)
	_, err = first.Append(ctx, message.CreateTestEmptyInsertMesage(1, map[string]string{}))
	cancel()
	require.NoError(t, err, "the first producer should keep write access")

	first.Close()
	firstClosed = true

	ctx, cancel = context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	second, err = opener.Open(ctx, &walimpls.OpenOption{Channel: pchannel})
	require.NoError(t, err)
	defer second.Close()
	_, err = second.Append(ctx, message.CreateTestEmptyInsertMesage(2, map[string]string{}))
	require.NoError(t, err)
}

func TestPulsarExclusiveWithFencingProducer(t *testing.T) {
	if os.Getenv("PULSAR_TEST_SUPPORTS_EXCLUSIVE_WITH_FENCING") != "true" {
		t.Skip("requires an explicitly configured direct broker supporting exclusiveWithFencing")
	}
	accessMode := &paramtable.Get().PulsarCfg.ProducerAccessMode
	defer accessMode.SwapTempValue(accessMode.SwapTempValue(producerAccessModeExclusiveWithFencing))
	opener, err := (&builderImpl{}).Build()
	require.NoError(t, err)
	defer opener.Close()
	pchannel := types.PChannelInfo{
		Name:       fmt.Sprintf("test-fencing-producer-%d", time.Now().UnixNano()),
		Term:       1,
		AccessMode: types.AccessModeRW,
	}
	first, err := opener.Open(t.Context(), &walimpls.OpenOption{Channel: pchannel})
	require.NoError(t, err)
	defer first.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	_, err = first.Append(ctx, message.CreateTestEmptyInsertMesage(1, map[string]string{}))
	cancel()
	require.NoError(t, err)

	pchannel.Term = 2
	ctx, cancel = context.WithTimeout(t.Context(), 30*time.Second)
	second, err := opener.Open(ctx, &walimpls.OpenOption{Channel: pchannel})
	cancel()
	require.NoError(t, err)
	defer second.Close()
	require.Eventually(t, func() bool {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		_, err := first.Append(ctx, message.CreateTestEmptyInsertMesage(2, map[string]string{}))
		return errors.Is(err, walimpls.ErrFenced)
	}, 30*time.Second, 100*time.Millisecond, "the previous producer should lose write access")

	ctx, cancel = context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	_, err = second.Append(ctx, message.CreateTestEmptyInsertMesage(3, map[string]string{}))
	require.NoError(t, err, "the new producer should retain write access after the old producer reconnects")
}

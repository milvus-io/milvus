package adaptor_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/registry"
	"github.com/milvus-io/milvus/pkg/v2/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v2/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v2/streaming/walimpls/impls/walimplstest"
)

func TestWALCloseCancelsAvailableImmediately(t *testing.T) {
	walimplstest.Reset()
	initResourceForTest(t)
	message.RegisterDefaultWALName(message.WALNameTest)

	b := registry.MustGetBuilder(message.WALNameTest)
	o, err := b.Build()
	require.NoError(t, err)
	defer o.Close()

	for _, mode := range []types.AccessMode{types.AccessModeRW, types.AccessModeRO} {
		name := "rw"
		if mode == types.AccessModeRO {
			name = "ro"
		}
		t.Run(name, func(t *testing.T) {
			w, err := o.Open(context.Background(), &wal.OpenOption{
				Channel: types.PChannelInfo{
					Name:       "pchannel-close-" + name,
					Term:       1,
					AccessMode: mode,
				},
			})
			require.NoError(t, err)
			require.True(t, w.IsAvailable())

			start := time.Now()
			w.Close()
			require.False(t, w.IsAvailable())
			select {
			case <-w.Available():
			case <-time.After(time.Second):
				t.Fatal("WAL Available channel was not closed immediately after Close")
			}
			require.Less(t, time.Since(start), time.Second, "Close should not wait for the 3s grace timer")
		})
	}
}

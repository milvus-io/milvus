package timetick

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	mock_wal "github.com/milvus-io/milvus/internal/mocks/streamingnode/server/mock_wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/timetick/mvcc"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/wab"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
)

func TestPersistedBarriersDrainInBoundedBatches(t *testing.T) {
	resource.InitForTest(t)
	params := paramtable.Get()
	require.NoError(t, params.Save(params.PulsarCfg.MaxMessageSize.Key, "262144"))
	require.NoError(t, params.Save(params.PulsarCfg.MessageReserveSize.Key, "258048"))
	defer params.Reset(params.PulsarCfg.MaxMessageSize.Key)
	defer params.Reset(params.PulsarCfg.MessageReserveSize.Key)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	ts, err := resource.Resource().TSOAllocator().Allocate(ctx)
	require.NoError(t, err)
	id := walimplstest.NewTestMessageID(1)
	initial := NewTimeTickMsg(ts, id, 0, true).IntoImmutableMessage(id)
	buffer := wab.NewWriteAheadBuffer("bounded", resource.Resource().Logger(), 4096, time.Minute, initial)
	defer buffer.Close()
	future := syncutil.NewFuture[wal.WAL]()
	backend := &mock_wal.MockWAL{}
	backend.EXPECT().WALName().Return(message.WALNamePulsar)
	future.Set(backend)
	op := newTimeTickSyncOperator(&interceptors.InterceptorBuildParam{MVCCManager: mvcc.NewMVCCManager(ts), ChannelInfo: types.PChannelInfo{Name: "bounded", Term: 1}, WAL: future, LastTimeTickMessage: initial, LastConfirmedMessageID: id, WriteAheadBuffer: buffer})
	defer op.Close()
	pending := make(map[string]uint64)
	for i := range 100 {
		pending[fmt.Sprintf("v%03d%s", i, strings.Repeat("x", 100))] = ts
	}
	var scopes []string
	calls := 0
	fail := true
	patch := mockey.Mock((*mock_wal.MockWAL).Append).To(func(_ *mock_wal.MockWAL, _ context.Context, msg message.MutableMessage) (*types.AppendResult, error) {
		calls++
		if msg.MessageType() == message.MessageTypeMVCCBarrier {
			scopes = message.MustAsMutableMVCCBarrierMessageV2(msg).Header().GetVchannels()
			require.NotEmpty(t, scopes)
			require.Less(t, len(scopes), 100)
			budget, err := interceptors.RecordPayloadBudget(msg, paramtable.MinWALRecordBudget)
			require.NoError(t, err)
			require.Greater(t, budget, paramtable.WALRecordPropertyGrowthReserve)
		}
		if fail {
			return nil, context.DeadlineExceeded
		}
		return &types.AppendResult{MessageID: id, TimeTick: msg.TimeTick()}, nil
	}).Build()
	defer patch.UnPatch()
	published, err := op.SyncWithQueryBarriers(ctx, true, pending)
	require.Error(t, err)
	require.Empty(t, published)
	require.Len(t, pending, 100)
	fail = false
	for len(pending) > 0 {
		published, err = op.SyncWithQueryBarriers(ctx, true, pending)
		require.NoError(t, err)
		require.Len(t, published, len(scopes))
		for _, channel := range scopes {
			require.GreaterOrEqual(t, published[channel], pending[channel])
			delete(pending, channel)
		}
	}
	require.Greater(t, calls, 2)
	_, err = op.SyncWithQueryBarriers(ctx, true, nil)
	require.NoError(t, err)
}

package streamingnode

import (
	"context"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/tikv"
	"github.com/tikv/client-go/v2/txnkv"
	"google.golang.org/grpc"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	mix "github.com/milvus-io/milvus/internal/distributed/mixcoord/client"
	streamingnodeserver "github.com/milvus-io/milvus/internal/streamingnode/server"
	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/pkg/v3/util/netutil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestStopServesUntilWALMigrationEnds(t *testing.T) {
	for _, tc := range []struct {
		name   string
		result error
	}{
		{"evacuated", nil},
		{"grace expired", context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, err := NewServer(context.Background(), nil)
			require.NoError(t, err)
			s.listener, err = netutil.NewListener()
			require.NoError(t, err)
			s.grpcServer = grpc.NewServer()
			close(s.grpcServerChan)
			s.componentState.OnInitialized(1)
			s.mixCoord.Set(&mix.Client{})
			s.tikvCli = &txnkv.Client{KVStore: &tikv.KVStore{}}
			var steps []string
			var stopDeadline time.Time
			defer mockey.Mock((*sessionutil.Session).GoingStopWithContext).To(func(ctx context.Context) error {
				deadline, bounded := ctx.Deadline()
				require.True(t, bounded)
				require.NoError(t, ctx.Err())
				require.LessOrEqual(t, time.Until(deadline), paramtable.Get().CommonCfg.GracefulStopTimeout.GetAsDuration(time.Second))
				stopDeadline = deadline
				steps = append(steps, "advertise stopping")
				return nil
			}).Build().UnPatch()
			defer mockey.Mock((*streamingnodeserver.Server).WaitForWALMigration).To(func(ctx context.Context) error {
				require.Equal(t, commonpb.StateCode_Healthy, s.Health(ctx))
				deadline, _ := ctx.Deadline()
				require.Equal(t, stopDeadline, deadline)
				steps = append(steps, "evacuate")
				return tc.result
			}).Build().UnPatch()
			defer mockey.Mock((*streamingnodeserver.Server).Stop).To(func() {
				require.Equal(t, commonpb.StateCode_Stopping, s.Health(context.Background()))
				steps = append(steps, "stop WAL")
			}).Build().UnPatch()
			defer mockey.Mock((*sessionutil.Session).Stop).To(func() {
				steps = append(steps, "revoke session")
			}).Build().UnPatch()
			defer mockey.Mock((*mix.Client).Close).To(func() error {
				steps = append(steps, "close MixCoord")
				return tc.result
			}).Build().UnPatch()
			defer mockey.Mock((*tikv.KVStore).Close).To(func() error {
				steps = append(steps, "close TiKV")
				return nil
			}).Build().UnPatch()
			require.NoError(t, s.Stop())
			require.Equal(t, []string{"advertise stopping", "evacuate", "stop WAL", "revoke session", "close MixCoord", "close TiKV"}, steps)
		})
	}
}

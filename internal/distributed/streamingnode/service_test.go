package streamingnode

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	streamingnodeserver "github.com/milvus-io/milvus/internal/streamingnode/server"
	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/pkg/v3/util/netutil"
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
			var steps []string
			defer mockey.Mock((*sessionutil.Session).GoingStop).To(func() error {
				steps = append(steps, "advertise stopping")
				return nil
			}).Build().UnPatch()
			defer mockey.Mock((*streamingnodeserver.Server).WaitForWALMigration).To(func(ctx context.Context) error {
				require.Equal(t, commonpb.StateCode_Healthy, s.Health(ctx))
				_, bounded := ctx.Deadline()
				require.True(t, bounded)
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
			require.NoError(t, s.Stop())
			require.Equal(t, []string{"advertise stopping", "evacuate", "stop WAL", "revoke session"}, steps)
		})
	}
}

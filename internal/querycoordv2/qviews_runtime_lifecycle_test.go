package querycoordv2

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer/channel"
	kvfactory "github.com/milvus-io/milvus/internal/util/dependency/kv"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/internal/views/coord/balancer/api"
	"github.com/milvus-io/milvus/internal/views/coord/loadmgr/loadmgrtest"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Count actual Close calls without replacing their implementations. In
// particular the QN manager must cancel its listener and join its resolver.
func TestQViewsDiscoveryOwnership(t *testing.T) {
	defer mockey.Mock(channel.GetClusterChannels).Return(message.ClusterChannels{}).Build().UnPatch()
	for _, phase := range []string{
		"no catalog", "no groups", "no data", "no source", "no manager", "no SN",
		"load", "subscription", "registry", "success", "borrowed", "borrowed failure",
	} {
		t.Run(phase, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			client, _ := kvfactory.GetEtcdAndPath()
			deps := newDefaultQViewsRuntimeDependencies(nil, &readinessCatalog{}, client, &fakeRuntimeResourceGroupManager{}, nil)
			deps.loadConfigDependencies = loadmgrtest.Dependencies(t)
			deps.dataViewProvider = &fakeRuntimeDataViewProvider{}
			qn, sn, sc := deps.queryNodeManager, deps.streamingNodeHandler, deps.streamingCoordClient
			var clients []*mockey.Mocker
			for _, owner := range []interface{ Close() }{qn, sc, sn} {
				spy := mockey.Mock(mockey.GetMethod(owner, "Close")).Build()
				clients = append(clients, spy)
				defer func() {
					count := spy.Times()
					spy.UnPatch()
					if phase == "borrowed" || phase == "borrowed failure" {
						assert.Zero(t, count)
					} else {
						assert.EqualValues(t, 1, count)
					}
					if count == 0 {
						owner.Close()
					}
				}()
			}
			groups, data := 0, 0
			defer mockey.Mock((*fakeRuntimeResourceGroupManager).RegisterResourceGroupListener).To(func(*fakeRuntimeResourceGroupManager, func(map[string][]int64, map[int64]bool)) func() {
				groups++
				if phase == "subscription" {
					cancel()
				}
				return func() { groups-- }
			}).Build().UnPatch()
			defer mockey.Mock((*fakeRuntimeDataViewProvider).RegisterDataViewListener).To(func(*fakeRuntimeDataViewProvider, api.DataViewListener) func() {
				data++
				return func() { data-- }
			}).Build().UnPatch()
			switch phase {
			case "no catalog":
				deps.queryViewCatalog = nil
			case "no groups":
				deps.resourceGroupManager = nil
			case "no data":
				deps.dataViewProvider = nil
			case "no source":
				deps.queryNodeManager, deps.queryNodeClient = nil, nil
			case "no manager":
				deps.queryNodeManager = nil
			case "no SN":
				deps.streamingNodeHandler, deps.streamingNodeViewSyncClient = nil, nil
			case "load":
				defer mockey.Mock(mockey.GetMethod(deps.loadConfigDependencies.Catalog, "List")).Return(nil, merr.ErrServiceUnavailable).Build().UnPatch()
			case "borrowed", "borrowed failure":
				deps = qviewsRuntimeDependencies{
					queryViewCatalog: deps.queryViewCatalog, loadConfigDependencies: deps.loadConfigDependencies,
					resourceGroupManager: deps.resourceGroupManager, dataViewProvider: deps.dataViewProvider,
					queryNodeManager: qn, streamingNodeHandler: sn, streamingCoordClient: sc,
				}
			}
			if phase == "registry" || phase == "borrowed failure" {
				defer mockey.Mock((*readinessCatalog).ListQueryViews).Return(nil, merr.ErrServiceUnavailable).Build().UnPatch()
			}

			r, err := newQViewsRuntime(ctx, deps)
			if phase == "success" || phase == "borrowed" {
				require.NoError(t, err)
				require.Equal(t, 1, groups)
				require.Equal(t, 2, data)
				for _, spy := range clients {
					require.Zero(t, spy.Times())
				}
				_, err = qn.GetAllQueryNodes(t.Context())
				require.NoError(t, err)
				r.stop()
				r.stop()
			} else {
				require.Error(t, err)
				require.Nil(t, r)
				if phase == "subscription" {
					require.ErrorIs(t, err, context.Canceled)
				}
			}
			require.Zero(t, data)
			require.Zero(t, groups)
			_, err = qn.GetAllQueryNodes(t.Context())
			if phase == "borrowed" || phase == "borrowed failure" {
				assert.NoError(t, err)
			} else {
				require.Error(t, err, "owned manager remains usable after failure")
				assert.True(t, status.AsStreamingError(err).IsOnShutdown())
			}
		})
	}
}

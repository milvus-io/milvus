package balancer

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/config"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestBalanceConfigChangesWakeBalancer(t *testing.T) {
	cfg := &paramtable.Get().StreamingCfg
	dispatcher := paramtable.GetBaseTable().Manager().Dispatcher
	b := &balancerImpl{balanceConfigChangedCh: make(chan struct{}, 1)}
	b.watchBalanceConfigChanges()
	t.Cleanup(b.unwatchBalanceConfig)

	key := config.EtcdConfigKey(cfg.WALBalancerPolicyAllowRebalance.Key)
	dispatcher.Dispatch(&config.Event{Key: key, EventType: config.UpdateType, Value: "true"})
	require.Len(t, b.balanceConfigChangedCh, 1)
	<-b.balanceConfigChangedCh

	// Resetting an override can resume balancing even though DELETE carries the old value.
	dispatcher.Dispatch(&config.Event{Key: key, EventType: config.DeleteType, Value: "false"})
	require.Len(t, b.balanceConfigChangedCh, 1)
	<-b.balanceConfigChangedCh

	// Both settings share one pending wakeup, even if the loop is busy.
	dispatcher.Dispatch(&config.Event{Key: cfg.PrimaryResourceGroup.Key, EventType: config.UpdateType})
	require.Len(t, b.balanceConfigChangedCh, 1)
	dispatcher.Dispatch(&config.Event{Key: key, EventType: config.UpdateType, Value: "true"})
	require.Len(t, b.balanceConfigChangedCh, 1)
}

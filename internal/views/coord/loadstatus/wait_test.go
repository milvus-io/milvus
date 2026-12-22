package loadstatus

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/views/coord/coordview"
	"github.com/milvus-io/milvus/internal/views/coord/loadmgr"
	"github.com/milvus-io/milvus/internal/views/coord/loadmgr/loadmgrtest"
	"github.com/milvus-io/milvus/internal/views/coord/readiness"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestWaitWithSubscriptionFailsPromptlyAfterReleaseAndReload(t *testing.T) {
	store, err := loadmgr.RecoverLoadConfigStore(t.Context(), loadmgrtest.Dependencies(t))
	require.NoError(t, err)
	changes := readiness.NewNotifications()
	defer changes.Close()
	store.RegisterObserver(func(collectionID int64, released bool) {
		if released {
			changes.Release(collectionID)
		} else {
			changes.Notify(collectionID)
		}
	})
	registry := &coordview.ShardViewRegistry{}

	cfg := &loadmgr.LoadConfig{
		DbID:         1,
		CollectionID: 1,
		PartitionIDs: []int64{10},
		Replicas:     []*loadmgr.ReplicaAssignment{{ReplicaID: 10}},
	}
	require.NoError(t, store.Put(t.Context(), cfg))

	// Capture subscription before full release + immediate reload (unready).
	sub := changes.Subscribe(1)
	defer sub.Close()
	store.StopPlanning(1)
	require.NoError(t, store.Put(t.Context(), cfg))

	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	err = WaitWithSubscription(ctx, store, registry, changes, sub, 1, []string{"v0"}, 1, qviews.DataVersion{})
	require.ErrorIs(t, err, merr.ErrCollectionNotLoaded)

	// Wait and WaitAtSchema create their own subscription and return ErrCollectionNotLoaded when stopped.
	store.StopPlanning(1)
	require.ErrorIs(t, Wait(ctx, store, registry, changes, 1, []string{"v0"}, 0, qviews.DataVersion{}), merr.ErrCollectionNotLoaded)
	require.ErrorIs(t, WaitAtSchema(ctx, store, registry, changes, 1, []string{"v0"}, 0), merr.ErrCollectionNotLoaded)
}

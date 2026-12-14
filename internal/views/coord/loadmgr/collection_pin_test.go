package loadmgr

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestCollectionPinPersistenceAndPolicy(t *testing.T) {
	ctx := t.Context()
	hooks := new(versionedTestHooks)
	deps := versionedTestDependencies(t, hooks)
	store, err := RecoverLoadConfigStore(ctx, deps)
	require.NoError(t, err)
	m := NewCollectionLoadManager(store, nil, nil)
	header := &messagespb.AlterLoadConfigMessageHeader{DbId: 1, CollectionId: 100, AutoLoad: true, PartitionIds: []int64{1}}
	require.NoError(t, m.ApplyLoadConfig(ctx, header))
	original := store.GetConfig(100)
	pin := &viewpb.CollectionPin{DurationMs: 60000, RequestedAtUnixMs: 1000}
	require.NoError(t, m.applyLoadConfig(ctx, header, pin))
	warming := store.GetConfig(100)
	require.Greater(t, warming.Version, original.Version)
	require.Zero(t, warming.PinDeadline())
	require.True(t, store.RequiresPin(100, warming.Version))
	require.False(t, store.RequiresPin(100, original.Version))
	store.RecordPinProbe(warming, merr.ErrServiceUnavailable)
	require.Equal(t, merr.Code(merr.ErrServiceUnavailable), store.PinProbeError(warming))
	store.RecordPinProbe(warming, nil)
	require.Zero(t, store.PinProbeError(warming))

	pin.ReadyAtUnixMs = 90000
	require.Zero(t, warming.Pin.ReadyAtUnixMs)
	require.NoError(t, m.applyLoadConfig(ctx, header, pin))
	require.Equal(t, warming.Version, store.GetConfig(100).Version)
	store.RecordPinProbe(warming, merr.ErrServiceUnavailable)
	require.Zero(t, store.PinProbeError(store.GetConfig(100)), "a late error must not cross a same-version renewal")
	require.NoError(t, m.AddPartition(ctx, 100, 2))
	recovered, err := RecoverLoadConfigStore(ctx, deps)
	require.NoError(t, err)
	active := recovered.GetConfig(100)
	require.ElementsMatch(t, []int64{1, 2}, active.PartitionIDs)
	require.True(t, active.AutoLoad)
	require.EqualValues(t, 150000, active.PinDeadline())
	require.Equal(t, []*LoadConfig{active}, recovered.Pins())

	// A manual load can take ownership, without refreshing the clock.
	m = NewCollectionLoadManager(recovered, nil, nil)
	header.PartitionIds = active.PartitionIDs
	header.AutoLoad = false
	require.NoError(t, m.ApplyLoadConfig(ctx, header))
	manual := recovered.GetConfig(100)
	require.False(t, manual.AutoLoad)
	require.Equal(t, active.PinDeadline(), manual.PinDeadline())
	hooks.beforeSave = func(*viewpb.CollectionLoadConfig) error { return merr.ErrServiceUnavailable }
	require.ErrorIs(t, m.applyLoadConfig(ctx, header, &viewpb.CollectionPin{}), merr.ErrServiceUnavailable)
	require.Same(t, manual, recovered.GetConfig(100))
	hooks.beforeSave = nil
	pin.Expired = true
	require.NoError(t, m.applyLoadConfig(ctx, header, pin))
	require.Empty(t, recovered.Pins())
	require.Greater(t, recovered.GetConfig(100).Version, manual.Version)
	require.False(t, recovered.GetConfig(100).AutoLoad)
	require.False(t, recovered.RequiresPin(100, manual.Version))
	recovered.StopPlanning(100)
	require.NoError(t, recovered.Remove(ctx, 100))
	require.False(t, recovered.RequiresPin(100, manual.Version))
	final, err := RecoverLoadConfigStore(ctx, deps)
	require.NoError(t, err)
	require.Nil(t, final.GetConfig(100))
}

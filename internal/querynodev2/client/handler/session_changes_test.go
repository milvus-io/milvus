package handler

import (
	"context"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	grpcresolver "google.golang.org/grpc/resolver"

	"github.com/milvus-io/milvus/internal/util/streamingutil/service/attributes"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/balancer/picker"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/resolver"
	"github.com/milvus-io/milvus/internal/views/viewerror"
)

type sessionTestResolver struct{ resolver.Resolver }

func (*sessionTestResolver) Watch(context.Context, func(resolver.VersionedState) error) error {
	panic("mockey")
}

func TestSessionGoneRequiresObservedRemoval(t *testing.T) {
	s := &sessionChanges{members: make(map[int64]struct{}), gone: make(map[int64]sessionRemoval)}
	empty := resolver.VersionedState{}
	s.update(empty)
	require.Nil(t, s.removal(11), "initial absence is not confirmed deletion")
	present := resolver.VersionedState{State: grpcresolver.State{Addresses: []grpcresolver.Address{{Attributes: attributes.WithServerID(new(attributes.Attributes), 11)}}}}
	s.update(present)
	require.Nil(t, s.removal(11))
	s.update(empty)
	client := &queryViewClient{owner: &clientImpl{sessionChanges: s}}
	var missing *viewerror.NodeSessionUnavailable
	revision := make(chan struct{})
	require.ErrorAs(t, client.wrapNodeSessionUnavailable(picker.ErrSubConnNotExist, 11, revision), &missing)
	require.True(t, missing.Gone)
	require.Equal(t, (<-chan struct{})(revision), missing.Changed)
	first := missing.Removal
	require.NotNil(t, first)
	require.Same(t, s.removal(11), first)
	require.NoError(t, first.Err())
	s.update(present)
	require.Nil(t, s.removal(11), "a contradictory fresh membership must not keep an old tombstone")
	require.ErrorIs(t, first.Err(), context.Canceled)
	s.update(empty)
	require.NoError(t, s.removal(11).Err())
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	s.gone[12] = sessionRemoval{time.Now().Add(-time.Second), ctx, cancel}
	require.Nil(t, s.removal(12))
	s.update(present)
	require.Empty(t, s.gone)
}

func TestSessionChangesCloseJoinsWatcher(t *testing.T) {
	started := make(chan struct{})
	patch := mockey.Mock((*sessionTestResolver).Watch).To(func(_ *sessionTestResolver, ctx context.Context, _ func(resolver.VersionedState) error) error {
		close(started)
		<-ctx.Done()
		return ctx.Err()
	}).Build()
	defer patch.UnPatch()
	changes := newSessionChanges(&sessionTestResolver{})
	<-started
	changes.Close()
	changes.Close()
	select {
	case <-changes.done:
	default:
		t.Fatal("close must join observer")
	}
}

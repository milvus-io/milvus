package meta

import (
	"context"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/metastore"
	metastoremocks "github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/querycoordv2/session"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestResourceGroupPublicationFollowsCommittedMembership(t *testing.T) {
	paramtable.Init()
	var saveErr error
	catalog := metastoremocks.NewGenericCatalog(t)
	catalog.EXPECT().UpdateAtomic(mock.Anything, mock.Anything).
		RunAndReturn(func(context.Context, ...metastore.UpdateAction) error { return saveErr })
	nodes := session.NewNodeManager()
	nodes.Add(session.NewNodeInfo(session.ImmutableNodeInfo{NodeID: 10}))
	manager := NewResourceManager(catalog, nodes)
	var seen [][]int64
	stop := manager.RegisterResourceGroupListener(func(name string, ids []int64) {
		if name == DefaultResourceGroupName {
			seen = append(seen, append([]int64(nil), ids...))
		}
	})
	require.Len(t, seen, 1)
	require.Empty(t, seen[0])
	manager.HandleNodeUp(t.Context(), 10)
	require.Len(t, seen, 2)
	require.Equal(t, []int64{10}, seen[1])
	saveErr = merr.WrapErrServiceUnavailableMsg("persistence failed")
	require.Panics(t, func() { manager.HandleNodeDown(t.Context(), 10) })
	require.Len(t, seen, 2, "failed persistence must not change published membership")
	saveErr = nil
	manager.HandleNodeDown(t.Context(), 10)
	require.Len(t, seen, 3)
	require.Empty(t, seen[2])
	require.Equal(t, []int64{10}, seen[1])
	stop()
	manager.HandleNodeUp(t.Context(), 10)
	require.Len(t, seen, 3)
}

//go:build test

package job

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/querycoordv2/meta"
	ext "github.com/milvus-io/milvus/pkg/v3/extension"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestGenerateAlterLoadConfigMessageUsesControlChannelWithoutAckSyncUp(t *testing.T) {
	msg, err := GenerateAlterLoadConfigMessage(context.Background(), &AlterLoadConfigRequest{
		CollectionInfo: &metacache.CollectionInfo{
			DatabaseID: 10,
			ID:         100,
			Schema:     &schemapb.CollectionSchema{},
		},
		Expected: ExpectedLoadConfig{
			ExpectedPartitionIDs:  []int64{20},
			ExpectedReplicaNumber: map[string]int{},
		},
	})

	require.NoError(t, err)
	require.NotNil(t, msg)
	assert.Empty(t, msg.BroadcastHeader().VChannels)
	assert.Equal(t, message.BroadcastAckModeNone, msg.BroadcastHeader().GetAckMode())
}

// These two tests pin the reconciliation the load-placement seam upstream of
// them depends on. The seam's whole job is to hand this function the second
// shape rather than the first, so if the reconciliation ever stopped
// distinguishing them the seam would go quietly ineffective.

func replicaIn(id int64, collectionID int64, rgName string) *meta.Replica {
	return meta.NewReplica(&querypb.Replica{
		ID:            id,
		CollectionID:  collectionID,
		ResourceGroup: rgName,
	})
}

func TestGenerateAlterLoadConfigMessagePropagatesAllocationFailure(t *testing.T) {
	req := &AlterLoadConfigRequest{
		IDAllocator: func() (int64, error) { return 0, merr.ErrServiceNotReady },
		Expected:    ExpectedLoadConfig{ExpectedReplicaNumber: map[string]int{"rg": 1}},
	}
	msg, err := GenerateAlterLoadConfigMessage(t.Context(), req)
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
	require.Nil(t, msg)
}

func TestGenerateReplicasAllocatesNewIDWhenChangingGroup(t *testing.T) {
	req := &AlterLoadConfigRequest{
		IDAllocator: func() (int64, error) { return 99, nil },
		Current: CurrentLoadConfig{
			Replicas: map[int64]*meta.Replica{1: replicaIn(1, 7, "rg_0")},
		},
		Expected: ExpectedLoadConfig{
			ExpectedReplicaNumber: map[string]int{"rg_1": 1},
		},
	}

	got, err := req.generateReplicas()
	require.NoError(t, err)

	require.Len(t, got, 1)
	assert.Equal(t, int64(99), got[0].GetReplicaId())
	assert.Equal(t, "rg_1", got[0].GetResourceGroupName())
}

// The cumulative shape the seam produces: rg_0 keeps the replica it holds and
// rg_1 gets a newly allocated one, so the record describes a placement that
// grew rather than one that moved.
func TestGenerateReplicasAddsWhenEveryResourceGroupIsNamed(t *testing.T) {
	req := &AlterLoadConfigRequest{
		IDAllocator: func() (int64, error) { return 99, nil },
		Current: CurrentLoadConfig{
			Replicas: map[int64]*meta.Replica{1: replicaIn(1, 7, "rg_0")},
		},
		Expected: ExpectedLoadConfig{
			ExpectedReplicaNumber: map[string]int{"rg_0": 1, "rg_1": 1},
		},
	}

	got, err := req.generateReplicas()
	require.NoError(t, err)

	require.Len(t, got, 2)
	placement := make(map[int64]string, len(got))
	for _, replica := range got {
		placement[replica.GetReplicaId()] = replica.GetResourceGroupName()
	}
	assert.Equal(t, "rg_0", placement[1],
		"the replica that is already serving stays where it is")
	assert.Equal(t, "rg_1", placement[99],
		"and the newly named resource group gets a freshly allocated replica")
}

// loadedCollectionIn is a CurrentLoadConfig for a collection registered as
// loaded with one replica in each of the given resource groups, so that
// CheckIfLoadPartitionsExecutable has a loaded collection to judge.
func loadedCollectionIn(rgs ...string) CurrentLoadConfig {
	replicas := make(map[int64]*meta.Replica, len(rgs))
	for i, rg := range rgs {
		replicas[int64(i+1)] = replicaIn(int64(i+1), 7, rg)
	}
	return CurrentLoadConfig{
		Collection: &meta.Collection{CollectionLoadInfo: &querypb.CollectionLoadInfo{CollectionID: 7, ReplicaNumber: int32(len(rgs))}},
		Replicas:   replicas,
	}
}

// setForm makes this test's binary one with a form installed, or a stock one,
// and restores a stock binary when the test ends.
func setForm(t *testing.T, installed bool) {
	t.Helper()
	ext.ResetForTest()
	t.Cleanup(ext.ResetForTest)
	if installed {
		ext.SetForm()
	}
}

// With a form installed, a scoped LoadPartitions that adds a resource group to
// a loaded collection is not a replica-number change: the groups it did not
// name are carried through unchanged by the completed placement, and the group
// it names holds nothing yet. Comparing the total, as the stock rule does,
// would refuse every such expansion for "changing the replica number".
func TestAScopedLoadPartitionsAddingAResourceGroupIsExecutableForAForm(t *testing.T) {
	setForm(t, true)
	req := &AlterLoadConfigRequest{
		Current:              loadedCollectionIn("rg_a"),
		Expected:             ExpectedLoadConfig{ExpectedReplicaNumber: map[string]int{"rg_a": 1, "rg_b": 1}},
		ScopedResourceGroups: []string{"rg_b"},
	}
	assert.NoError(t, req.CheckIfLoadPartitionsExecutable())
}

// A scoped request that would change the count of a group that already holds
// replicas is still a replica-number change, and is refused as before.
func TestAScopedLoadPartitionsChangingALoadedGroupIsRefusedForAForm(t *testing.T) {
	setForm(t, true)
	req := &AlterLoadConfigRequest{
		Current:              loadedCollectionIn("rg_a"),
		Expected:             ExpectedLoadConfig{ExpectedReplicaNumber: map[string]int{"rg_a": 2}},
		ScopedResourceGroups: []string{"rg_a"},
	}
	assert.ErrorIs(t, req.CheckIfLoadPartitionsExecutable(), merr.ErrParameterInvalid)
}

// A stock binary keeps master's rule - the total replica count of loaded
// partitions cannot change - whatever the request named.
func TestAStockBinaryComparesTheTotalReplicaCount(t *testing.T) {
	setForm(t, false)
	req := &AlterLoadConfigRequest{
		Current:              loadedCollectionIn("rg_a"),
		Expected:             ExpectedLoadConfig{ExpectedReplicaNumber: map[string]int{"rg_a": 1, "rg_b": 1}},
		ScopedResourceGroups: []string{"rg_b"},
	}
	assert.ErrorIs(t, req.CheckIfLoadPartitionsExecutable(), merr.ErrParameterInvalid)

	same := &AlterLoadConfigRequest{
		Current:  loadedCollectionIn("rg_a"),
		Expected: ExpectedLoadConfig{ExpectedReplicaNumber: map[string]int{"rg_b": 1}},
	}
	assert.NoError(t, same.CheckIfLoadPartitionsExecutable(), "one replica for one replica is not a change")
}

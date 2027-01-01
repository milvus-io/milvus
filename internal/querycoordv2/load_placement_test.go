// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package querycoordv2

import (
	"context"
	"maps"
	"slices"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/querycoordv2/job"
	"github.com/milvus-io/milvus/internal/querycoordv2/meta"
	"github.com/milvus-io/milvus/internal/querycoordv2/utils"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/views/coord/loadmgr"
	ext "github.com/milvus-io/milvus/pkg/v3/extension"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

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

func loadedIn(collectionID int64, resourceGroups ...string) job.CurrentLoadConfig {
	replicas := make(map[int64]*meta.Replica, len(resourceGroups))
	for i, rgName := range resourceGroups {
		id := int64(i + 1)
		replicas[id] = meta.NewReplica(&querypb.Replica{
			ID:            id,
			CollectionID:  collectionID,
			ResourceGroup: rgName,
		})
	}
	return job.CurrentLoadConfig{Replicas: replicas}
}

func TestCompletePlacementKeepsOutOfScopeResourceGroups(t *testing.T) {
	paramtable.Init()
	setForm(t, true)
	expected := map[string]int{"rg_1": 1}
	got := completePlacementForOutOfScopeResourceGroups(
		context.Background(), 7, []string{"rg_1"}, expected, loadedIn(7, "rg_0"))
	assert.Equal(t, map[string]int{"rg_0": 1, "rg_1": 1}, got,
		"the resource group the request did not name keeps the replica it holds")
	assert.Equal(t, map[string]int{"rg_1": 1}, expected,
		"the map AssignReplica returned must not be mutated")
}

func TestCompletePlacementDoesNotOverrideNamedResourceGroups(t *testing.T) {
	paramtable.Init()
	setForm(t, true)
	current := loadedIn(7, "rg_0", "rg_1")
	got := completePlacementForOutOfScopeResourceGroups(
		context.Background(), 7, []string{"rg_1"}, map[string]int{"rg_1": 2}, current)
	assert.Equal(t, map[string]int{"rg_0": 1, "rg_1": 2}, got)
}

func TestCompletePlacementOnFirstLoadIsUnchanged(t *testing.T) {
	paramtable.Init()
	setForm(t, true)
	expected := map[string]int{"rg_0": 1}
	got := completePlacementForOutOfScopeResourceGroups(
		context.Background(), 7, []string{"rg_0"}, expected, job.CurrentLoadConfig{})
	assert.Equal(t, map[string]int{"rg_0": 1}, got)
}

func TestCompletePlacementWhenRequestNamesEveryLoadedResourceGroup(t *testing.T) {
	paramtable.Init()
	setForm(t, true)
	got := completePlacementForOutOfScopeResourceGroups(
		context.Background(), 7, []string{"rg_0"}, map[string]int{"rg_0": 1}, loadedIn(7, "rg_0"))
	assert.Equal(t, map[string]int{"rg_0": 1}, got)
}

func TestCompletePlacementKeepsEverySibling(t *testing.T) {
	paramtable.Init()
	setForm(t, true)
	got := completePlacementForOutOfScopeResourceGroups(
		context.Background(), 7, []string{"rg_2"}, map[string]int{"rg_2": 1},
		loadedIn(7, "rg_0", "rg_1"))
	assert.Equal(t, map[string]int{"rg_0": 1, "rg_1": 1, "rg_2": 1}, got)
}

func TestCompletePlacementKeepsSiblingReplicaCount(t *testing.T) {
	paramtable.Init()
	setForm(t, true)
	got := completePlacementForOutOfScopeResourceGroups(
		context.Background(), 7, []string{"rg_1"}, map[string]int{"rg_1": 1},
		loadedIn(7, "rg_0", "rg_0"))
	assert.Equal(t, map[string]int{"rg_0": 2, "rg_1": 1}, got)
}

type stubBroadcaster struct{}

func (stubBroadcaster) Broadcast(context.Context, message.BroadcastMutableMessage) (*types.BroadcastAppendResult, error) {
	return nil, nil
}

func (stubBroadcaster) Close() {}

// capturedPlacement holds the parts of an AlterLoadConfigRequest these tests
// assert on. The request itself is a local of the callback under test, and the
// compiler is free to keep it on that callback's frame: escape analysis ran
// against the real GenerateAlterLoadConfigMessage, which does not let the
// argument outlive the call. A mock that stored the pointer would therefore be
// reading a dead frame once the callback returned, so the mock copies out what
// the test needs while the request is still alive.
type capturedPlacement struct {
	ExpectedReplicaNumber map[string]int
	ScopedResourceGroups  []string
}

func capturePlacement(req *job.AlterLoadConfigRequest) *capturedPlacement {
	return &capturedPlacement{
		ExpectedReplicaNumber: maps.Clone(req.Expected.ExpectedReplicaNumber),
		ScopedResourceGroups:  slices.Clone(req.ScopedResourceGroups),
	}
}

func TestLoadCollectionBroadcastAppliesTheCompletedPlacement(t *testing.T) {
	paramtable.Init()
	setForm(t, true)
	const collectionID = int64(7)
	s := &Server{
		broker:        meta.NewMockBroker(t),
		meta:          newViewMeta(&metacache.CollectionInfo{ID: collectionID, Partitions: []int64{1}, Schema: &schemapb.CollectionSchema{}}),
		qviewsRuntime: &qviewsRuntime{loadConfigStore: &loadmgr.LoadConfigStore{}},
	}
	var captured *capturedPlacement
	mockey.PatchConvey("a load naming one resource group carries the other's placement", t, func() {
		mockey.Mock((*Server).startBroadcastWithCollectionIDLockAndGetCollection).To(
			func(s *Server, _ context.Context, collectionID int64) (broadcaster.BroadcastAPI, *metacache.CollectionInfo, error) {
				coll, err := s.meta.GetCollectionInfo(collectionID)
				return stubBroadcaster{}, coll, err
			},
		).Build()
		mockey.Mock(utils.AssignReplica).Return(map[string]int{"rg_1": 1}, nil).Build()
		mockey.Mock((*Server).getCurrentLoadConfig).Return(loadedIn(collectionID, "rg_0")).Build()
		mockey.Mock((*Server).generateAlterLoadConfigMessageForLoadCollection).To(
			func(_ *Server, _ context.Context, _ *metacache.CollectionInfo, _ *loadmgr.LoadConfig, expected qviewsExpectedLoadConfig) (message.BroadcastMutableMessage, error) {
				captured = &capturedPlacement{ExpectedReplicaNumber: maps.Clone(expected.ReplicaNumber)}
				return nil, nil
			}).Build()
		err := s.broadcastAlterLoadConfigCollectionV2ForLoadCollection(context.Background(), false,
			&querypb.LoadCollectionRequest{
				CollectionID:   collectionID,
				ReplicaNumber:  1,
				ResourceGroups: []string{"rg_1"},
			})
		assert.NoError(t, err)
	})
	require.NotNil(t, captured, "the broadcast request must have been built")
	assert.Equal(t, map[string]int{"rg_0": 1, "rg_1": 1},
		captured.ExpectedReplicaNumber,
		"the load path must broadcast the completed placement, not the one it asked for")
}

func TestCompletePlacementForARequestNamingNoResourceGroup(t *testing.T) {
	paramtable.Init()
	setForm(t, true)
	expected := map[string]int{meta.DefaultResourceGroupName: 1}
	got := completePlacementForOutOfScopeResourceGroups(
		context.Background(), 7, nil, expected, loadedIn(7, "rg_0"))
	assert.Equal(t, map[string]int{meta.DefaultResourceGroupName: 1}, got,
		"a request naming no resource group states the whole placement, so nothing is carried over")
}

func TestCompletePlacementWhenTheDefaultResourceGroupIsNamedExplicitly(t *testing.T) {
	paramtable.Init()
	setForm(t, true)
	got := completePlacementForOutOfScopeResourceGroups(
		context.Background(), 7, []string{meta.DefaultResourceGroupName},
		map[string]int{meta.DefaultResourceGroupName: 1}, loadedIn(7, "rg_0"))
	assert.Equal(t, map[string]int{meta.DefaultResourceGroupName: 1, "rg_0": 1}, got,
		"naming the default resource group explicitly is a scoped request like any other")
}

// The scoping list and the list AssignReplica works from come out of one call,
// and they differ exactly where the defaulting rewrote the request.
func TestLoadReplicaConfigSeparatesTheRequestedGroupsFromTheDefaultedOnes(t *testing.T) {
	paramtable.Init()
	s := &Server{}

	replicaNumber, resourceGroups, scoped, userSpecified, err := s.getLoadReplicaConfigForRequest(
		context.Background(), 1, nil, 7)
	require.NoError(t, err)
	assert.EqualValues(t, 1, replicaNumber)
	assert.Equal(t, []string{meta.DefaultResourceGroupName}, resourceGroups,
		"the defaulted list is what AssignReplica is given")
	assert.Empty(t, scoped, "a request naming no group states the whole placement")
	assert.True(t, userSpecified)

	_, resourceGroups, scoped, _, err = s.getLoadReplicaConfigForRequest(
		context.Background(), 1, []string{"rg_0"}, 7)
	require.NoError(t, err)
	assert.Equal(t, []string{"rg_0"}, resourceGroups)
	assert.Equal(t, []string{"rg_0"}, scoped, "a request naming a group is scoped to it")
}

// A cluster-level force override states the whole placement, whatever the
// request named, and the flag behind it is read once so the two answers cannot
// disagree.
func TestLoadReplicaConfigUnderClusterLevelForceOverride(t *testing.T) {
	paramtable.Init()
	p := paramtable.Get()
	require.NoError(t, p.Save(p.QueryCoordCfg.ClusterLevelLoadForceOverrideUserReplicaMode.Key, "true"))
	require.NoError(t, p.Save(p.QueryCoordCfg.ClusterLevelLoadReplicaNumber.Key, "2"))
	require.NoError(t, p.Save(p.QueryCoordCfg.ClusterLevelLoadResourceGroups.Key, "rg_0"))
	t.Cleanup(func() {
		p.Reset(p.QueryCoordCfg.ClusterLevelLoadForceOverrideUserReplicaMode.Key)
		p.Reset(p.QueryCoordCfg.ClusterLevelLoadReplicaNumber.Key)
		p.Reset(p.QueryCoordCfg.ClusterLevelLoadResourceGroups.Key)
	})
	s := &Server{}

	replicaNumber, resourceGroups, scoped, userSpecified, err := s.getLoadReplicaConfigForRequest(
		context.Background(), 1, []string{"rg_1"}, 7)
	require.NoError(t, err)
	assert.EqualValues(t, 2, replicaNumber)
	assert.Equal(t, []string{"rg_0"}, resourceGroups)
	assert.Empty(t, scoped)
	assert.False(t, userSpecified)
}

// TestLoadCollectionBroadcastOfABareRequestKeepsThePlacementItAsksFor is the
// LoadCollection half of the reviewer's scenario: a load naming no resource
// group must not be read as a load scoped to the default resource group, or
// the replicas the collection already has elsewhere are carried through and
// the collection ends up with one more replica than anybody asked for.
func TestLoadCollectionBroadcastOfABareRequestKeepsThePlacementItAsksFor(t *testing.T) {
	paramtable.Init()
	setForm(t, true)
	const collectionID = int64(8)
	s := &Server{
		broker:        meta.NewMockBroker(t),
		meta:          newViewMeta(&metacache.CollectionInfo{ID: collectionID, Partitions: []int64{1}, Schema: &schemapb.CollectionSchema{}}),
		qviewsRuntime: &qviewsRuntime{loadConfigStore: &loadmgr.LoadConfigStore{}},
	}
	var captured *capturedPlacement
	mockey.PatchConvey("a load naming no resource group states the whole placement", t, func() {
		mockey.Mock((*Server).startBroadcastWithCollectionIDLockAndGetCollection).To(
			func(s *Server, _ context.Context, collectionID int64) (broadcaster.BroadcastAPI, *metacache.CollectionInfo, error) {
				coll, err := s.meta.GetCollectionInfo(collectionID)
				return stubBroadcaster{}, coll, err
			},
		).Build()
		mockey.Mock(utils.AssignReplica).
			Return(map[string]int{meta.DefaultResourceGroupName: 1}, nil).Build()
		mockey.Mock((*Server).getCurrentLoadConfig).Return(loadedIn(collectionID, "rg_a")).Build()
		mockey.Mock((*Server).generateAlterLoadConfigMessageForLoadCollection).To(
			func(_ *Server, _ context.Context, _ *metacache.CollectionInfo, _ *loadmgr.LoadConfig, expected qviewsExpectedLoadConfig) (message.BroadcastMutableMessage, error) {
				captured = &capturedPlacement{ExpectedReplicaNumber: maps.Clone(expected.ReplicaNumber)}
				return nil, nil
			}).Build()
		err := s.broadcastAlterLoadConfigCollectionV2ForLoadCollection(context.Background(), false,
			&querypb.LoadCollectionRequest{
				CollectionID:  collectionID,
				ReplicaNumber: 1,
			})
		assert.NoError(t, err)
	})
	require.NotNil(t, captured, "the broadcast request must have been built")
	assert.Equal(t, map[string]int{meta.DefaultResourceGroupName: 1},
		captured.ExpectedReplicaNumber,
		"a bare load must not carry the replicas of a resource group it never named")
}

// TestLoadPartitionsBroadcastOfABareRequestIsNotRefused is the LoadPartitions
// half: reading a bare request as scoped to the default resource group makes
// the expected placement one replica larger than the collection has, and
// CheckIfLoadPartitionsExecutable refuses the load for "changing the replica
// number" of a resource group the caller never mentioned.
func TestLoadPartitionsBroadcastOfABareRequestIsNotRefused(t *testing.T) {
	paramtable.Init()
	setForm(t, true)
	const collectionID = int64(9)
	s := &Server{
		broker: meta.NewMockBroker(t),
		meta:   newViewMeta(&metacache.CollectionInfo{ID: collectionID, Partitions: []int64{1}, Schema: &schemapb.CollectionSchema{}}),
	}
	current := loadedIn(collectionID, "rg_a")
	current.Collection = &meta.Collection{
		CollectionLoadInfo: &querypb.CollectionLoadInfo{CollectionID: collectionID, ReplicaNumber: 1},
	}
	var captured *capturedPlacement
	mockey.PatchConvey("a bare load_partitions on a collection loaded elsewhere", t, func() {
		mockey.Mock((*Server).startBroadcastWithCollectionIDLockAndGetCollection).To(
			func(s *Server, _ context.Context, collectionID int64) (broadcaster.BroadcastAPI, *metacache.CollectionInfo, error) {
				coll, err := s.meta.GetCollectionInfo(collectionID)
				return stubBroadcaster{}, coll, err
			},
		).Build()
		mockey.Mock(utils.AssignReplica).
			Return(map[string]int{meta.DefaultResourceGroupName: 1}, nil).Build()
		mockey.Mock((*Server).getCurrentLoadConfig).Return(current).Build()
		mockey.Mock(job.GenerateAlterLoadConfigMessage).To(
			func(_ context.Context, req *job.AlterLoadConfigRequest) (message.BroadcastMutableMessage, error) {
				captured = capturePlacement(req)
				return nil, nil
			}).Build()
		err := s.broadcastAlterLoadConfigCollectionV2ForLoadPartitions(context.Background(),
			&querypb.LoadPartitionsRequest{
				CollectionID:  collectionID,
				PartitionIDs:  []int64{1},
				ReplicaNumber: 1,
			})
		assert.NoError(t, err, "a bare load_partitions must not be refused for a replica number it never asked to change")
	})
	require.NotNil(t, captured, "the broadcast request must have been built")
	assert.Equal(t, map[string]int{meta.DefaultResourceGroupName: 1},
		captured.ExpectedReplicaNumber)
}

// TestLoadPartitionsBroadcastOfAScopedRequestCarriesTheSiblings pins the other
// direction on the same callback: a request that does name a resource group is
// scoped, and the groups it did not name keep their replicas.
func TestLoadPartitionsBroadcastOfAScopedRequestCarriesTheSiblings(t *testing.T) {
	paramtable.Init()
	setForm(t, true)
	const collectionID = int64(10)
	s := &Server{
		broker: meta.NewMockBroker(t),
		meta:   newViewMeta(&metacache.CollectionInfo{ID: collectionID, Partitions: []int64{1}, Schema: &schemapb.CollectionSchema{}}),
	}
	// The collection is registered as loaded, so CheckIfLoadPartitionsExecutable
	// runs for real: the scoped expansion must pass it.
	current := loadedIn(collectionID, "rg_a")
	current.Collection = &meta.Collection{
		CollectionLoadInfo: &querypb.CollectionLoadInfo{CollectionID: collectionID, ReplicaNumber: 1},
	}
	var captured *capturedPlacement
	mockey.PatchConvey("a load_partitions naming one resource group carries the other's placement", t, func() {
		mockey.Mock((*Server).startBroadcastWithCollectionIDLockAndGetCollection).To(
			func(s *Server, _ context.Context, collectionID int64) (broadcaster.BroadcastAPI, *metacache.CollectionInfo, error) {
				coll, err := s.meta.GetCollectionInfo(collectionID)
				return stubBroadcaster{}, coll, err
			},
		).Build()
		mockey.Mock(utils.AssignReplica).Return(map[string]int{"rg_b": 1}, nil).Build()
		mockey.Mock((*Server).getCurrentLoadConfig).Return(current).Build()
		mockey.Mock(job.GenerateAlterLoadConfigMessage).To(
			func(_ context.Context, req *job.AlterLoadConfigRequest) (message.BroadcastMutableMessage, error) {
				captured = capturePlacement(req)
				return nil, nil
			}).Build()
		err := s.broadcastAlterLoadConfigCollectionV2ForLoadPartitions(context.Background(),
			&querypb.LoadPartitionsRequest{
				CollectionID:   collectionID,
				PartitionIDs:   []int64{1},
				ReplicaNumber:  1,
				ResourceGroups: []string{"rg_b"},
			})
		assert.NoError(t, err, "adding a group to a loaded collection is not a replica-number change for a form")
	})
	require.NotNil(t, captured)
	assert.Equal(t, map[string]int{"rg_a": 1, "rg_b": 1}, captured.ExpectedReplicaNumber)
	assert.Equal(t, []string{"rg_b"}, captured.ScopedResourceGroups, "the scoping list travels with the request")
}

// A stock binary never completes a placement: the request states it whole,
// whatever groups it names, and the function hands back exactly what
// AssignReplica produced.
func TestAStockBinaryStatesTheWholePlacementOnEveryRequest(t *testing.T) {
	paramtable.Init()
	setForm(t, false)
	expected := map[string]int{"rg_1": 1}
	got := completePlacementForOutOfScopeResourceGroups(
		context.Background(), 7, []string{"rg_1"}, expected, loadedIn(7, "rg_0"))
	assert.Equal(t, map[string]int{"rg_1": 1}, got,
		"on a stock binary a load naming rg_1 moves the replica there, as it always has")
}

// The LoadCollection callback on a stock binary: a second load naming rg_1 on
// a collection loaded in rg_0 broadcasts a placement of rg_1 alone, so the
// reconciliation moves the replica - master's contract, in which the request's
// replica_number is the total.
func TestAStockLoadCollectionBroadcastStatesTheWholePlacement(t *testing.T) {
	paramtable.Init()
	setForm(t, false)
	const collectionID = int64(11)
	s := &Server{
		broker:        meta.NewMockBroker(t),
		meta:          newViewMeta(&metacache.CollectionInfo{ID: collectionID, Partitions: []int64{1}, Schema: &schemapb.CollectionSchema{}}),
		qviewsRuntime: &qviewsRuntime{loadConfigStore: &loadmgr.LoadConfigStore{}},
	}
	var captured *capturedPlacement
	mockey.PatchConvey("a stock load naming one resource group states the whole placement", t, func() {
		mockey.Mock((*Server).startBroadcastWithCollectionIDLockAndGetCollection).To(
			func(s *Server, _ context.Context, collectionID int64) (broadcaster.BroadcastAPI, *metacache.CollectionInfo, error) {
				coll, err := s.meta.GetCollectionInfo(collectionID)
				return stubBroadcaster{}, coll, err
			},
		).Build()
		mockey.Mock(utils.AssignReplica).Return(map[string]int{"rg_1": 1}, nil).Build()
		mockey.Mock((*Server).getCurrentLoadConfig).Return(loadedIn(collectionID, "rg_0")).Build()
		mockey.Mock((*Server).generateAlterLoadConfigMessageForLoadCollection).To(
			func(_ *Server, _ context.Context, _ *metacache.CollectionInfo, _ *loadmgr.LoadConfig, expected qviewsExpectedLoadConfig) (message.BroadcastMutableMessage, error) {
				captured = &capturedPlacement{ExpectedReplicaNumber: maps.Clone(expected.ReplicaNumber)}
				return nil, nil
			}).Build()
		err := s.broadcastAlterLoadConfigCollectionV2ForLoadCollection(context.Background(), false,
			&querypb.LoadCollectionRequest{
				CollectionID:   collectionID,
				ReplicaNumber:  1,
				ResourceGroups: []string{"rg_1"},
			})
		assert.NoError(t, err)
	})
	require.NotNil(t, captured, "the broadcast request must have been built")
	assert.Equal(t, map[string]int{"rg_1": 1}, captured.ExpectedReplicaNumber,
		"a stock binary must not carry the replicas of a resource group the request left out")
}

// The LoadPartitions callback on a stock binary, same shape: the placement
// broadcast is the one the request asked for, and the load is not refused,
// since one replica is replaced by one replica.
func TestAStockLoadPartitionsBroadcastStatesTheWholePlacement(t *testing.T) {
	paramtable.Init()
	setForm(t, false)
	const collectionID = int64(12)
	s := &Server{
		broker: meta.NewMockBroker(t),
		meta:   newViewMeta(&metacache.CollectionInfo{ID: collectionID, Partitions: []int64{1}, Schema: &schemapb.CollectionSchema{}}),
	}
	current := loadedIn(collectionID, "rg_a")
	current.Collection = &meta.Collection{
		CollectionLoadInfo: &querypb.CollectionLoadInfo{CollectionID: collectionID, ReplicaNumber: 1},
	}
	var captured *capturedPlacement
	mockey.PatchConvey("a stock load_partitions naming one resource group states the whole placement", t, func() {
		mockey.Mock((*Server).startBroadcastWithCollectionIDLockAndGetCollection).To(
			func(s *Server, _ context.Context, collectionID int64) (broadcaster.BroadcastAPI, *metacache.CollectionInfo, error) {
				coll, err := s.meta.GetCollectionInfo(collectionID)
				return stubBroadcaster{}, coll, err
			},
		).Build()
		mockey.Mock(utils.AssignReplica).Return(map[string]int{"rg_b": 1}, nil).Build()
		mockey.Mock((*Server).getCurrentLoadConfig).Return(current).Build()
		mockey.Mock(job.GenerateAlterLoadConfigMessage).To(
			func(_ context.Context, req *job.AlterLoadConfigRequest) (message.BroadcastMutableMessage, error) {
				captured = capturePlacement(req)
				return nil, nil
			}).Build()
		err := s.broadcastAlterLoadConfigCollectionV2ForLoadPartitions(context.Background(),
			&querypb.LoadPartitionsRequest{
				CollectionID:   collectionID,
				PartitionIDs:   []int64{1},
				ReplicaNumber:  1,
				ResourceGroups: []string{"rg_b"},
			})
		assert.NoError(t, err, "one replica for one replica is not a replica-number change")
	})
	require.NotNil(t, captured)
	assert.Equal(t, map[string]int{"rg_b": 1}, captured.ExpectedReplicaNumber)
}

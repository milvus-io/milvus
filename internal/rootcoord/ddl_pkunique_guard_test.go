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

package rootcoord

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/mocks/streamingcoord/server/mock_broadcaster"
	mockrootcoord "github.com/milvus-io/milvus/internal/rootcoord/mocks"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type mixCoordWithPKUniqueGuard struct {
	*mocks.MixCoord
	active map[int64]int64
}

func (m *mixCoordWithPKUniqueGuard) HasActivePKUniqueJob(collectionID int64) (int64, bool) {
	jobID, ok := m.active[collectionID]
	return jobID, ok
}

func TestRootCoordDDLGuardsRejectActivePKUniqueJob(t *testing.T) {
	ctx := context.Background()
	const collID int64 = 77

	newTestCore := func(t *testing.T, active bool) *Core {
		bapi := mock_broadcaster.NewMockBroadcastAPI(t)
		bapi.EXPECT().Close().Return().Maybe()

		metaTable := mockrootcoord.NewIMetaTable(t)
		metaTable.EXPECT().GetCollectionByName(mock.Anything, "default", "coll", mock.Anything, false).Return(&model.Collection{
			CollectionID:        collID,
			DBID:                1,
			Name:                "coll",
			ShardsNum:           1,
			VirtualChannelNames: []string{"ch0_77v0"},
			Partitions: []*model.Partition{
				{PartitionID: 10, PartitionName: "_default"},
				{PartitionID: 11, PartitionName: "p1"},
			},
		}, nil).Maybe()

		activeMap := map[int64]int64{}
		if active {
			activeMap[collID] = 9001
		}
		core := &Core{
			meta: metaTable,
			mixCoord: &mixCoordWithPKUniqueGuard{
				MixCoord: mocks.NewMixCoord(t),
				active:   activeMap,
			},
		}

		p1 := mockey.Mock((*Core).startBroadcastWithAliasOrCollectionLock).To(
			func(_ *Core, _ context.Context, _, _ string) (broadcaster.BroadcastAPI, error) {
				return bapi, nil
			}).Build()
		t.Cleanup(func() { p1.UnPatch() })
		p2 := mockey.Mock((*Core).startBroadcastWithCollectionLock).To(
			func(_ *Core, _ context.Context, _, _ string) (broadcaster.BroadcastAPI, error) {
				return bapi, nil
			}).Build()
		t.Cleanup(func() { p2.UnPatch() })
		return core
	}

	t.Run("DropPartition rejected when PKUniqueJob is active", func(t *testing.T) {
		core := newTestCore(t, true)
		err := core.broadcastDropPartition(ctx, &milvuspb.DropPartitionRequest{
			DbName:         "default",
			CollectionName: "coll",
			PartitionName:  "p1",
		})
		assert.ErrorIs(t, err, merr.ErrServiceNotReady)
	})

	t.Run("TruncateCollection rejected when PKUniqueJob is active", func(t *testing.T) {
		core := newTestCore(t, true)
		err := core.broadcastTruncateCollection(ctx, &milvuspb.TruncateCollectionRequest{
			DbName:         "default",
			CollectionName: "coll",
		})
		assert.ErrorIs(t, err, merr.ErrServiceNotReady)
	})

	t.Run("AlterCollectionProperties rejected when PKUniqueJob is active", func(t *testing.T) {
		core := newTestCore(t, true)
		err := core.broadcastAlterCollectionForAlterCollection(ctx, &milvuspb.AlterCollectionRequest{
			DbName:         "default",
			CollectionName: "coll",
			Properties:     []*commonpb.KeyValuePair{{Key: "collection.ttl.seconds", Value: "60"}},
		})
		assert.ErrorIs(t, err, merr.ErrServiceNotReady)
	})
}

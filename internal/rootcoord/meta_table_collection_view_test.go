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
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer/channel"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/registry"
	"github.com/milvus-io/milvus/internal/util/routing"
	"github.com/milvus-io/milvus/internal/util/schemautil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	pb "github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const (
	viewTestDBID   = int64(7)
	viewTestDBName = "db_view"
	viewTestCollID = int64(100)
)

func newViewTestMetaTable(t *testing.T, catalog *mocks.RootCoordCatalog) *MetaTable {
	channel.ResetStaticPChannelStatsManager()
	channel.RecoverPChannelStatsManager(nil)
	t.Cleanup(channel.ResetStaticPChannelStatsManager)
	return &MetaTable{
		ctx:     context.Background(),
		catalog: catalog,
		dbName2Meta: map[string]*model.Database{
			viewTestDBName: {ID: viewTestDBID, Name: viewTestDBName},
		},
		collID2Meta:                  map[typeutil.UniqueID]*model.Collection{},
		partitionName2ID:             map[int64]map[string]int64{},
		availableCollectionCountByDB: map[int64]int{},
		fileResourceRefCnt:           map[int64]int{},
		names:                        newNameDb(),
		aliases:                      newNameDb(),
	}
}

func newViewTestCollection() *model.Collection {
	return &model.Collection{
		CollectionID: viewTestCollID,
		DBID:         viewTestDBID,
		// Stale on purpose: the view takes the name resolved from DBID.
		DBName:              "stale",
		Name:                "coll",
		State:               pb.CollectionState_CollectionCreated,
		CreateTime:          1000,
		ShardsNum:           1,
		ConsistencyLevel:    commonpb.ConsistencyLevel_Bounded,
		VirtualChannelNames: []string{"by-dev-rootcoord-dml_0_100v0"},
		Fields: []*model.Field{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		},
		Partitions: []*model.Partition{
			{PartitionID: 1, PartitionName: "_default", CollectionID: viewTestCollID, State: pb.PartitionState_PartitionCreated},
		},
		Properties: []*commonpb.KeyValuePair{{Key: "k", Value: "v"}},
	}
}

// assertViewMatchesModel checks the published view against one built from
// the current model, and its schema against what describe returns.
func assertViewMatchesModel(t *testing.T, mt *MetaTable, collectionID int64) *metacache.CollectionInfo {
	t.Helper()
	view, ok := mt.CollectionSource().GetCollection(collectionID)
	require.True(t, ok)
	coll := mt.collID2Meta[collectionID]
	require.NotNil(t, coll)
	want := mt.buildCollectionViewLocked(coll)
	assert.True(t, proto.Equal(want.Schema, view.Schema))
	// Compare the rest on copies: the published view must stay untouched.
	// Properties holds protos too; it is checked against describe below.
	wantRest, gotRest := *want, *view
	wantRest.Schema, gotRest.Schema = nil, nil
	wantRest.Properties, gotRest.Properties = nil, nil
	assert.Equal(t, wantRest, gotRest)
	desc := convertModelToDesc(coll, nil, viewTestDBName)
	assert.True(t, proto.Equal(desc.GetSchema(), view.Schema))
	assert.Equal(t, desc.GetShardsNum(), view.ShardsNum)
	assert.Equal(t, desc.GetConsistencyLevel(), view.ConsistencyLevel)
	assert.Equal(t, desc.GetUpdateTimestamp(), view.UpdateTimestamp)
	assert.True(t, slices.EqualFunc(desc.GetProperties(), view.Properties, func(a, b *commonpb.KeyValuePair) bool {
		return proto.Equal(a, b)
	}))
	return view
}

func TestCollectionView_FollowsDDL(t *testing.T) {
	catalog := mocks.NewRootCoordCatalog(t)
	catalog.EXPECT().CreateCollection(mock.Anything, mock.Anything, mock.Anything).Return(nil)
	catalog.EXPECT().CreatePartition(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil)
	catalog.EXPECT().AlterPartition(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil)
	catalog.EXPECT().DropPartition(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil)
	catalog.EXPECT().AlterCollection(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil)
	catalog.EXPECT().DeleteGrantByCollectionName(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil)
	catalog.EXPECT().DropCollection(mock.Anything, mock.Anything, mock.Anything).Return(nil)
	mt := newViewTestMetaTable(t, catalog)

	var added, removed, droppingIDs []int64
	mt.CollectionSource().OnCollectionAdded(func(id int64) { added = append(added, id) })
	mt.CollectionSource().OnCollectionRemoved(func(id int64) { removed = append(removed, id) })
	mt.CollectionSource().OnCollectionDropping(func(id int64) { droppingIDs = append(droppingIDs, id) })

	ctx := context.Background()
	steps := []struct {
		name     string
		apply    func() error
		absent   bool
		state    pb.CollectionState
		parts    []int64
		dropping []int64
		names    map[string]int64
		added    []int64
		removed  []int64
	}{
		{
			name:  "create collection",
			apply: func() error { return mt.AddCollection(ctx, newViewTestCollection()) },
			state: pb.CollectionState_CollectionCreated, parts: []int64{1}, names: map[string]int64{"_default": 1}, added: []int64{viewTestCollID},
		},
		{
			name:  "create collection again",
			apply: func() error { return mt.AddCollection(ctx, newViewTestCollection()) },
			state: pb.CollectionState_CollectionCreated, parts: []int64{1}, names: map[string]int64{"_default": 1}, added: []int64{viewTestCollID},
		},
		{
			name: "create partition",
			apply: func() error {
				return mt.AddPartition(ctx, &model.Partition{
					PartitionID: 2, PartitionName: "p2", CollectionID: viewTestCollID,
					State: pb.PartitionState_PartitionCreated,
				})
			},
			state: pb.CollectionState_CollectionCreated, parts: []int64{1, 2}, names: map[string]int64{"_default": 1, "p2": 2}, added: []int64{viewTestCollID},
		},
		{
			name:  "drop partition",
			apply: func() error { return mt.DropPartition(ctx, viewTestCollID, 2, 2000) },
			state: pb.CollectionState_CollectionCreated, parts: []int64{1}, dropping: []int64{2}, names: map[string]int64{"_default": 1, "p2": 2}, added: []int64{viewTestCollID},
		},
		{
			name:  "remove partition",
			apply: func() error { return mt.RemovePartition(ctx, viewTestCollID, 2, 2001) },
			state: pb.CollectionState_CollectionCreated, parts: []int64{1}, names: map[string]int64{"_default": 1}, added: []int64{viewTestCollID},
		},
		{
			name:  "drop collection",
			apply: func() error { return mt.DropCollection(ctx, viewTestCollID, 3000) },
			state: pb.CollectionState_CollectionDropping, parts: []int64{1}, names: map[string]int64{"_default": 1}, added: []int64{viewTestCollID},
		},
		{
			name:   "remove collection",
			apply:  func() error { return mt.RemoveCollection(ctx, viewTestCollID, 3001) },
			absent: true, added: []int64{viewTestCollID}, removed: []int64{viewTestCollID},
		},
	}
	for _, step := range steps {
		require.NoError(t, step.apply(), step.name)
		assert.Equal(t, step.added, added, step.name)
		assert.Equal(t, step.removed, removed, step.name)
		if step.absent {
			_, ok := mt.CollectionSource().GetCollection(viewTestCollID)
			assert.False(t, ok, step.name)
			assert.Empty(t, mt.CollectionSource().GetCollectionIDs(), step.name)
			continue
		}
		view := assertViewMatchesModel(t, mt, viewTestCollID)
		assert.Equal(t, step.state, view.State, step.name)
		assert.Equal(t, step.parts, view.Partitions, step.name)
		assert.Equal(t, step.dropping, view.DroppingPartitions, step.name)
		assert.Equal(t, step.names, view.PartitionIDsByName, step.name)
		assert.Equal(t, viewTestDBName, view.DatabaseName, step.name)
		assert.Equal(t, viewTestDBName, view.Schema.GetDbName(), step.name)
		got, ok := common.GetStringValue(view.Properties, "k")
		assert.True(t, ok, step.name)
		assert.Equal(t, "v", got, step.name)
		assert.Equal(t, []int64{viewTestCollID}, mt.CollectionSource().GetCollectionIDs(), step.name)
	}
	assert.Equal(t, []int64{viewTestCollID}, droppingIDs, "dropping fires once, on drop collection")
}

// An alter fires the altered hook with the views before and after it; an
// alter of a missing collection fires nothing.
func TestCollectionView_AlteredHook(t *testing.T) {
	catalog := mocks.NewRootCoordCatalog(t)
	catalog.EXPECT().CreateCollection(mock.Anything, mock.Anything, mock.Anything).Return(nil)
	catalog.EXPECT().AlterCollection(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil)
	mt := newViewTestMetaTable(t, catalog)

	type altered struct{ old, updated *metacache.CollectionInfo }
	var events []altered
	mt.CollectionSource().OnCollectionAltered(func(old, updated *metacache.CollectionInfo) {
		events = append(events, altered{old, updated})
	})

	ctx := context.Background()
	require.NoError(t, mt.AddCollection(ctx, newViewTestCollection()))
	assert.Empty(t, events, "create is not an alter")

	schema := newViewTestCollection().ToCollectionSchemaPB()
	schema.Version = 7
	require.NoError(t, mt.AlterCollection(ctx, buildAlterCollectionSchemaResult(viewTestCollID, schema, 2500)))
	require.Len(t, events, 1)
	assert.Equal(t, int32(0), events[0].old.Schema.GetVersion())
	assert.Equal(t, int32(7), events[0].updated.Schema.GetVersion())
	current, _ := mt.CollectionSource().GetCollection(viewTestCollID)
	assert.Same(t, current, events[0].updated)

	assert.ErrorIs(t, mt.AlterCollection(ctx, buildAlterCollectionSchemaResult(viewTestCollID+1, schema, 2600)), errAlterCollectionNotFound)
	assert.Len(t, events, 1)
}

func TestCollectionView_DBNameFallback(t *testing.T) {
	mt := newViewTestMetaTable(t, mocks.NewRootCoordCatalog(t))
	coll := newViewTestCollection()

	tests := []struct {
		name   string
		dbID   int64
		dbName string
		want   string
	}{
		{"resolved from DBID", viewTestDBID, "stale", viewTestDBName},
		{"database gone", 99, "dropped_db", "dropped_db"},
		{"database gone, no name", 99, "", util.DefaultDBName},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := coll.Clone()
			c.DBID, c.DBName = tc.dbID, tc.dbName
			view := mt.buildCollectionViewLocked(c)
			assert.Equal(t, tc.want, view.DatabaseName)
			assert.Equal(t, tc.want, view.Schema.GetDbName())
		})
	}
}

func TestCollectionView_PartitionIDsByName(t *testing.T) {
	mt := newViewTestMetaTable(t, mocks.NewRootCoordCatalog(t))
	part := func(id int64, name string, state pb.PartitionState) *model.Partition {
		return &model.Partition{PartitionID: id, PartitionName: name, CollectionID: viewTestCollID, State: state}
	}
	for _, tc := range []struct {
		name  string
		parts []*model.Partition
		want  map[string]int64
	}{
		{"live and dropping", []*model.Partition{
			part(1, "a", pb.PartitionState_PartitionCreated), part(2, "b", pb.PartitionState_PartitionDropping),
		}, map[string]int64{"a": 1, "b": 2}},
		{"live wins a reused name", []*model.Partition{
			part(2, "a", pb.PartitionState_PartitionDropping), part(3, "a", pb.PartitionState_PartitionCreated),
		}, map[string]int64{"a": 3}},
		{"live wins whatever the order", []*model.Partition{
			part(3, "a", pb.PartitionState_PartitionCreated), part(2, "a", pb.PartitionState_PartitionDropping),
		}, map[string]int64{"a": 3}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			coll := newViewTestCollection()
			coll.Partitions = tc.parts
			assert.Equal(t, tc.want, mt.buildCollectionViewLocked(coll).PartitionIDsByName)
		})
	}
}

func TestCollectionView_ShardsNumFallback(t *testing.T) {
	mt := newViewTestMetaTable(t, mocks.NewRootCoordCatalog(t))
	for _, tc := range []struct {
		name      string
		shardsNum int32
		want      int32
	}{
		{"set", 4, 4},
		{"legacy, one per vchannel", 0, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			coll := newViewTestCollection()
			coll.ShardsNum = tc.shardsNum
			coll.VirtualChannelNames = []string{"v0", "v1"}
			assert.Equal(t, tc.want, mt.buildCollectionViewLocked(coll).ShardsNum)
			assert.Equal(t, tc.want, convertModelToDesc(coll, nil, viewTestDBName).GetShardsNum())
		})
	}
}

func TestCollectionView_ReloadPublishesDropping(t *testing.T) {
	created := newViewTestCollection()
	created.DBID = util.DefaultDBID
	dropping := newViewTestCollection()
	dropping.CollectionID, dropping.Name, dropping.DBID = 101, "dropping", util.DefaultDBID
	dropping.State = pb.CollectionState_CollectionDropping
	dropping.Partitions = []*model.Partition{
		{PartitionID: 3, CollectionID: 101, State: pb.PartitionState_PartitionDropping},
	}

	catalog := mocks.NewRootCoordCatalog(t)
	catalog.EXPECT().ListDatabases(mock.Anything, mock.Anything).Return([]*model.Database{model.NewDefaultDatabase(nil)}, nil)
	catalog.EXPECT().ListCollectionsForRecovery(mock.Anything, mock.Anything, mock.Anything).Return(
		map[int64][]*model.Collection{util.DefaultDBID: {created, dropping}}, nil)
	catalog.EXPECT().ListAliases(mock.Anything, mock.Anything, mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListFileResource(mock.Anything).Return(nil, uint64(0), nil)

	channel.ResetStaticPChannelStatsManager()
	t.Cleanup(channel.ResetStaticPChannelStatsManager)
	mt := &MetaTable{ctx: context.Background(), catalog: catalog}
	require.NoError(t, mt.reload())

	assert.ElementsMatch(t, []int64{viewTestCollID, 101}, mt.CollectionSource().GetCollectionIDs())
	db, ok := mt.CollectionSource().GetDatabase(util.DefaultDBName)
	require.True(t, ok)
	assert.Equal(t, util.DefaultDBName, db.Name)
	view, ok := mt.CollectionSource().GetCollection(101)
	require.True(t, ok)
	assert.Equal(t, pb.CollectionState_CollectionDropping, view.State)
	assert.Empty(t, view.Partitions)
	assert.Equal(t, []int64{3}, view.DroppingPartitions)
	assert.Equal(t, util.DefaultDBName, view.DatabaseName)
	view, ok = mt.CollectionSource().GetCollection(viewTestCollID)
	require.True(t, ok)
	assert.Equal(t, pb.CollectionState_CollectionCreated, view.State)
}

// TestCollectionView_ReadsDoNotWaitOnDDLock blocks a writer's catalog call
// while it holds ddLock and checks that collection reads still return, with
// the pre-DDL view, and see the new view once the writer finishes.
func TestCollectionView_ReadsDoNotWaitOnDDLock(t *testing.T) {
	tests := []struct {
		name    string
		p2State pb.PartitionState // state of partition 2 before the DDL
		block   func(catalog *mocks.RootCoordCatalog, entered, release chan struct{})
		apply   func(mt *MetaTable) error
		before  []int64 // Partitions while the DDL is blocked
		after   []int64 // Partitions after the DDL
	}{
		{
			name:    "create partition",
			p2State: pb.PartitionState_PartitionCreated,
			block: func(catalog *mocks.RootCoordCatalog, entered, release chan struct{}) {
				catalog.EXPECT().CreatePartition(mock.Anything, mock.Anything, mock.Anything, mock.Anything).
					RunAndReturn(func(context.Context, int64, *model.Partition, uint64) error {
						close(entered)
						<-release
						return nil
					})
			},
			apply: func(mt *MetaTable) error {
				return mt.AddPartition(context.Background(), &model.Partition{
					PartitionID: 3, PartitionName: "p3", CollectionID: viewTestCollID,
					State: pb.PartitionState_PartitionCreated,
				})
			},
			before: []int64{1, 2},
			after:  []int64{1, 2, 3},
		},
		{
			name:    "remove partition from the tombstone sweeper",
			p2State: pb.PartitionState_PartitionDropping,
			block: func(catalog *mocks.RootCoordCatalog, entered, release chan struct{}) {
				catalog.EXPECT().DropPartition(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
					RunAndReturn(func(context.Context, int64, int64, int64, uint64) error {
						close(entered)
						<-release
						return nil
					})
			},
			apply:  func(mt *MetaTable) error { return mt.RemovePartition(context.Background(), viewTestCollID, 2, 2000) },
			before: []int64{1},
			after:  []int64{1},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			catalog := mocks.NewRootCoordCatalog(t)
			mt := newViewTestMetaTable(t, catalog)
			coll := newViewTestCollection()
			coll.Partitions = append(coll.Partitions, &model.Partition{
				PartitionID: 2, PartitionName: "p2", CollectionID: viewTestCollID, State: tc.p2State,
			})
			mt.ddLock.Lock()
			mt.setCollectionLocked(coll)
			mt.ddLock.Unlock()
			viewBefore, _ := mt.CollectionSource().GetCollection(viewTestCollID)

			entered, release := make(chan struct{}), make(chan struct{})
			tc.block(catalog, entered, release)
			done := make(chan error, 1)
			go func() { done <- tc.apply(mt) }()
			<-entered // the writer now holds ddLock

			read := make(chan *metacache.CollectionInfo, 1)
			go func() {
				view, _ := mt.CollectionSource().GetCollection(viewTestCollID)
				mt.CollectionSource().GetCollections()
				mt.CollectionSource().GetCollectionIDs()
				read <- view
			}()
			select {
			case view := <-read:
				assert.Same(t, viewBefore, view)
				assert.Equal(t, tc.before, view.Partitions)
			case <-time.After(5 * time.Second):
				t.Fatal("collection read waited on ddLock")
			}

			close(release)
			require.NoError(t, <-done)
			view, _ := mt.CollectionSource().GetCollection(viewTestCollID)
			assert.Equal(t, tc.after, view.Partitions)
			assert.Empty(t, view.DroppingPartitions)
		})
	}
}

func TestCollectionView_GetCollectionByName(t *testing.T) {
	mt := newViewTestMetaTable(t, mocks.NewRootCoordCatalog(t))
	mt.setDatabaseLocked(&model.Database{ID: viewTestDBID, Name: viewTestDBName})
	mt.setDatabaseLocked(&model.Database{ID: util.DefaultDBID, Name: util.DefaultDBName})
	coll := newViewTestCollection()
	mt.setCollectionLocked(coll)
	mt.names.insert(viewTestDBName, "coll", viewTestCollID)
	mt.aliases.insert(viewTestDBName, "alias", viewTestCollID)
	mt.names.insert(viewTestDBName, "no_view", 999)
	dropping := newViewTestCollection()
	dropping.CollectionID, dropping.State = 101, pb.CollectionState_CollectionDropping
	mt.setCollectionLocked(dropping)
	mt.names.insert(viewTestDBName, "dropping", 101)
	// Mid-rename: the name map already points at the collection, whose view
	// still carries its old name.
	mt.names.insert(viewTestDBName, "renamed", viewTestCollID)

	tests := []struct {
		name   string
		dbName string
		coll   string
		found  bool
	}{
		{"by name", viewTestDBName, "coll", true},
		{"by alias", viewTestDBName, "alias", true},
		{"other database", util.DefaultDBName, "coll", false},
		{"unknown name", viewTestDBName, "missing", false},
		{"name without a view", viewTestDBName, "no_view", false},
		{"dropping collection", viewTestDBName, "dropping", false},
		{"rename not yet published", viewTestDBName, "renamed", false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			view, ok := mt.CollectionSource().GetCollectionByName(tc.dbName, tc.coll)
			assert.Equal(t, tc.found, ok)
			if tc.found {
				assert.Equal(t, viewTestCollID, view.ID)
			}
		})
	}
}

func TestDatabaseView_FollowsDDL(t *testing.T) {
	catalog := mocks.NewRootCoordCatalog(t)
	catalog.EXPECT().CreateDatabase(mock.Anything, mock.Anything, mock.Anything).Return(nil)
	catalog.EXPECT().AlterDatabase(mock.Anything, mock.Anything, mock.Anything).Return(nil)
	catalog.EXPECT().DropDatabase(mock.Anything, mock.Anything, mock.Anything).Return(nil)
	mt := newViewTestMetaTable(t, catalog)
	ctx := context.Background()
	props := func(v string) []*commonpb.KeyValuePair {
		return []*commonpb.KeyValuePair{{Key: common.DatabaseReplicaNumber, Value: v}}
	}

	require.NoError(t, mt.CreateDatabase(ctx, model.NewDatabase(9, "db9", pb.DatabaseState_DatabaseCreated, props("1")), 1))
	db, ok := mt.CollectionSource().GetDatabase("db9")
	require.True(t, ok)
	assert.Equal(t, int64(9), db.ID)
	assert.Equal(t, props("1"), db.Properties)
	assert.Equal(t, "db9", mt.dbID2Name[9])

	require.NoError(t, mt.AlterDatabase(ctx, model.NewDatabase(9, "db9", pb.DatabaseState_DatabaseCreated, props("2")), 2))
	db, ok = mt.CollectionSource().GetDatabase("db9")
	require.True(t, ok)
	assert.Equal(t, "2", db.Properties[0].GetValue())

	require.NoError(t, mt.DropDatabase(ctx, "db9", 3))
	_, ok = mt.CollectionSource().GetDatabase("db9")
	assert.False(t, ok)
	assert.NotContains(t, mt.dbID2Name, int64(9))
}

// newSharedSchemaTestCollection extends newViewTestCollection with the
// fields the schema DDLs below act on: a VarChar in a non-default State, a
// sparse vector a function can output to, and a struct field.
func newSharedSchemaTestCollection() *model.Collection {
	coll := newViewTestCollection()
	coll.Fields = append(coll.Fields,
		&model.Field{
			FieldID: 101, Name: "text", DataType: schemapb.DataType_VarChar,
			TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: "256"}},
			State:      schemapb.FieldState_FieldCreating,
		},
		&model.Field{FieldID: 102, Name: "sparse", DataType: schemapb.DataType_SparseFloatVector},
	)
	coll.StructArrayFields = []*model.StructArrayField{{
		FieldID: 103,
		Name:    "s",
		Fields: []*model.Field{{
			FieldID: 104, Name: typeutil.ConcatStructFieldName("s", "a"),
			DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64,
			TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "4"}},
		}},
	}}
	// Schema evolution checks require the max_field_id property, as on a
	// collection created through RootCoord.
	ensureCollectionMaxFieldIDProperty(coll)
	return coll
}

// A published view shares its field schemas with RootCoord's model. Each
// schema DDL builds its new schema from a copy (ToCollectionSchemaPB) and
// writes into that copy, so a view taken before the DDL stays unchanged.
func TestCollectionView_SnapshotStableAcrossDDL(t *testing.T) {
	tests := []struct {
		name  string
		build func(t *testing.T, coll *model.Collection) *schemapb.CollectionSchema
	}{
		{
			name: "add field",
			build: func(t *testing.T, coll *model.Collection) *schemapb.CollectionSchema {
				schema, _, err := buildAlterSchemaAddSchema(coll, &schemautil.AlterSchemaAddPlan{
					Kind:  schemautil.AlterSchemaAddField,
					Field: &schemapb.FieldSchema{Name: "added", DataType: schemapb.DataType_Int64, Nullable: true},
				})
				require.NoError(t, err)
				return schema
			},
		},
		{
			name: "alter field description and type params",
			build: func(t *testing.T, coll *model.Collection) *schemapb.CollectionSchema {
				schema, err := buildAlterCollectionFieldSchema(coll, &milvuspb.AlterCollectionFieldRequest{
					FieldName:  "text",
					Properties: []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: "512"}, {Key: common.FieldDescriptionKey, Value: "altered"}},
				})
				require.NoError(t, err)
				// A struct sub-field goes through applyStructFieldAlter on
				// the same schema copy.
				require.NoError(t, applyStructFieldAlter(schema,
					&milvuspb.AlterCollectionFieldRequest{FieldName: typeutil.ConcatStructFieldName("s", "a")},
					[]*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "8"}},
					&commonpb.KeyValuePair{Key: common.FieldDescriptionKey, Value: "altered sub-field"}))
				return schema
			},
		},
		{
			name: "alter schema add struct sub-field",
			build: func(t *testing.T, coll *model.Collection) *schemapb.CollectionSchema {
				schema, _, err := buildAlterSchemaAddSchema(coll, &schemautil.AlterSchemaAddPlan{
					Kind:       schemautil.AlterSchemaAddStructSubField,
					StructPath: "s",
					Field: &schemapb.FieldSchema{
						Name:     typeutil.ConcatStructFieldName("s", "b"),
						DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64,
						ElementNullable: true, Nullable: true,
						TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "4"}},
					},
				})
				require.NoError(t, err)
				return schema
			},
		},
		{
			name: "add function",
			build: func(t *testing.T, coll *model.Collection) *schemapb.CollectionSchema {
				// Marks the output field as a function output in the copy.
				schema, _, err := buildAlterSchemaAddSchema(coll, &schemautil.AlterSchemaAddPlan{
					Kind: schemautil.AlterSchemaAddFunction,
					Function: &schemapb.FunctionSchema{
						Name: "bm25", Type: schemapb.FunctionType_BM25,
						InputFieldNames: []string{"text"}, OutputFieldNames: []string{"sparse"},
					},
				})
				require.NoError(t, err)
				return schema
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			catalog := mocks.NewRootCoordCatalog(t)
			catalog.EXPECT().CreateCollection(mock.Anything, mock.Anything, mock.Anything).Return(nil)
			catalog.EXPECT().AlterCollection(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil)
			mt := newViewTestMetaTable(t, catalog)
			ctx := context.Background()
			require.NoError(t, mt.AddCollection(ctx, newSharedSchemaTestCollection()))

			before, ok := mt.CollectionSource().GetCollection(viewTestCollID)
			require.True(t, ok)
			snapshot := proto.Clone(before.Schema).(*schemapb.CollectionSchema)
			oldModel := mt.collID2Meta[viewTestCollID]
			require.Same(t, oldModel.Fields[0], before.Schema.Fields[0], "the view shares the model's fields")

			// The collection a DDL callback reads, as GetCollectionByName
			// returns it: it shares fields with the model and the view.
			coll, err := mt.GetCollectionByID(ctx, viewTestDBName, viewTestCollID, typeutil.MaxTimestamp, false)
			require.NoError(t, err)
			schema := tc.build(t, coll)
			require.NoError(t, mt.AlterCollection(ctx, buildAlterCollectionSchemaResult(viewTestCollID, schema, 2500)))

			assert.True(t, proto.Equal(snapshot, before.Schema), "the old view changed")
			assert.True(t, proto.Equal(snapshot, collectionSchemaPB(oldModel, viewTestDBName)), "the old model changed")
			after := assertViewMatchesModel(t, mt, viewTestCollID)
			assert.NotSame(t, before, after)
			assert.False(t, proto.Equal(snapshot, after.Schema), "the DDL is published")
		})
	}
}

// Readers marshal published schemas, whose fields are RootCoord's own
// objects, while DDLs replace them. Run with -race.
func TestCollectionView_ConcurrentDDLAndMarshal(t *testing.T) {
	catalog := mocks.NewRootCoordCatalog(t)
	catalog.EXPECT().CreateCollection(mock.Anything, mock.Anything, mock.Anything).Return(nil)
	catalog.EXPECT().AlterCollection(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil)
	catalog.EXPECT().CreatePartition(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil)
	catalog.EXPECT().AlterPartition(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil)
	catalog.EXPECT().DropPartition(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil)
	mt := newViewTestMetaTable(t, catalog)
	mt.setDatabaseLocked(&model.Database{ID: viewTestDBID, Name: viewTestDBName})
	ctx := context.Background()
	require.NoError(t, mt.AddCollection(ctx, newSharedSchemaTestCollection()))
	// The model's DBName is stale; map the name under the resolved one.
	mt.names.insert(viewTestDBName, "coll", viewTestCollID)
	first, _ := mt.CollectionSource().GetCollection(viewTestCollID)
	firstSnapshot := proto.Clone(first.Schema)

	stop := make(chan struct{})
	var readers sync.WaitGroup
	marshal := func(schema *schemapb.CollectionSchema) {
		_, err := proto.Marshal(schema)
		assert.NoError(t, err)
	}
	for i := 0; i < 4; i++ {
		readers.Add(1)
		go func() {
			defer readers.Done()
			src := mt.CollectionSource()
			for {
				select {
				case <-stop:
					return
				default:
				}
				if view, ok := src.GetCollection(viewTestCollID); ok {
					marshal(view.Schema)
				}
				for _, view := range src.GetCollections() {
					marshal(view.Schema)
				}
				if view, ok := src.GetCollectionByName(viewTestDBName, "coll"); ok {
					marshal(view.Schema)
				}
				marshal(first.Schema)
				// Describe shares the fields too.
				if coll, err := mt.GetCollectionByID(ctx, viewTestDBName, viewTestCollID, typeutil.MaxTimestamp, false); err == nil {
					_, err := proto.Marshal(convertModelToDesc(coll, nil, viewTestDBName))
					assert.NoError(t, err)
				}
			}
		}()
	}

	for i := 0; i < 50; i++ {
		coll, err := mt.GetCollectionByID(ctx, viewTestDBName, viewTestCollID, typeutil.MaxTimestamp, false)
		require.NoError(t, err)
		schema := coll.ToCollectionSchemaPB()
		schema.Version = coll.SchemaVersion + 1
		for _, field := range schema.GetFields() {
			if field.GetName() == "text" {
				field.Description = "altered"
				field.TypeParams = append(field.TypeParams, &commonpb.KeyValuePair{Key: "k", Value: "v"})
			}
		}
		require.NoError(t, mt.AlterCollection(ctx, buildAlterCollectionSchemaResult(viewTestCollID, schema, uint64(3000+i))))
		// Partition DDLs republish the view over the same field objects.
		partitionID := int64(1000 + i)
		require.NoError(t, mt.AddPartition(ctx, &model.Partition{
			PartitionID: partitionID, PartitionName: "p", CollectionID: viewTestCollID,
			State: pb.PartitionState_PartitionCreated,
		}))
		require.NoError(t, mt.DropPartition(ctx, viewTestCollID, partitionID, uint64(4000+i)))
		require.NoError(t, mt.RemovePartition(ctx, viewTestCollID, partitionID, uint64(5000+i)))
	}
	close(stop)
	readers.Wait()

	assert.True(t, proto.Equal(firstSnapshot, first.Schema), "the first view changed")
	view := assertViewMatchesModel(t, mt, viewTestCollID)
	assert.Equal(t, int32(50), view.Schema.GetVersion())
}

// Describe and the collection view build their schema from the model as
// a deep copy: ToCollectionSchemaPB with the resolved DbName, field State
// included. This compares them with that copy, and over the wire; it does
// not compare with an earlier version of the schema.
func TestDescribeCollection_SchemaMatchesDeepCopy(t *testing.T) {
	coll := newSharedSchemaTestCollection()
	coll.Description = "desc"
	coll.SchemaVersion = 3
	coll.EnableDynamicField = true
	coll.Functions = []*model.Function{{
		ID: 1, Name: "bm25", Type: schemapb.FunctionType_BM25,
		InputFieldIDs: []int64{101}, InputFieldNames: []string{"text"},
		OutputFieldIDs: []int64{102}, OutputFieldNames: []string{"sparse"},
	}}
	coll.FileResourceIds = []int64{9}

	golden := coll.ToCollectionSchemaPB()
	golden.DbName = viewTestDBName

	desc := convertModelToDesc(coll, nil, viewTestDBName)
	assert.True(t, proto.Equal(golden, desc.GetSchema()))
	mt := newViewTestMetaTable(t, mocks.NewRootCoordCatalog(t))
	assert.True(t, proto.Equal(golden, mt.buildCollectionViewLocked(coll).Schema))

	// Over the wire too, State included.
	wire, err := proto.Marshal(desc)
	require.NoError(t, err)
	got := &milvuspb.DescribeCollectionResponse{}
	require.NoError(t, proto.Unmarshal(wire, got))
	assert.True(t, proto.Equal(golden, got.GetSchema()))
	var text *schemapb.FieldSchema
	for _, field := range got.GetSchema().GetFields() {
		if field.GetName() == "text" {
			text = field
		}
	}
	require.NotNil(t, text)
	assert.Equal(t, schemapb.FieldState_FieldCreating, text.GetState())
}

func TestApplySplitRoutingPersistsAndPreservesCollection(t *testing.T) {
	catalog := mocks.NewRootCoordCatalog(t)
	mt := newViewTestMetaTable(t, catalog)
	src, t1, t2 := "p0_100v0", "p1_100v1", "p2_100v2"
	coll := newViewTestCollection()
	coll.VirtualChannelNames = []string{src}
	coll.PhysicalChannelNames = []string{"p0"}
	coll.ShardsNum = 1
	coll.ShardModulus = 1
	coll.ShardInfos = map[string]*model.ShardInfo{
		src: {PChannelName: "p0", VChannelName: src, State: pb.ShardState_ShardNormal, Residues: []uint32{0}},
	}
	mt.setCollectionLocked(coll)
	stats := channel.StaticPChannelStatsManager.MustGet()
	stats.AddVChannel(src)
	require.ElementsMatch(t, []string{"p0"}, stats.PChannels())

	catalog.EXPECT().AlterCollection(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, false).Return(nil).Times(3)

	// Unknown collection, unknown op, invalid targets, and unknown shard are handled safely.
	nilView, err := mt.ApplySplitRouting(t.Context(), 99999, shardSplitRoutingPrepare, src, []string{t1, t2}, 105)
	require.NoError(t, err)
	require.Nil(t, nilView)
	_, err = mt.ApplySplitRouting(t.Context(), viewTestCollID, datapb.ShardSplitTaskState(99), src, []string{t1, t2}, 106)
	require.ErrorContains(t, err, "unknown split routing operation")
	_, err = mt.ApplySplitRouting(t.Context(), viewTestCollID, shardSplitRoutingPrepare, src, []string{t1}, 107)
	require.ErrorContains(t, err, "requires 2 target channels")
	_, err = mt.ApplySplitRouting(t.Context(), viewTestCollID, shardSplitRoutingSwitch, src, []string{t1}, 108)
	require.ErrorContains(t, err, "requires 2 target channels")
	_, err = mt.ApplySplitRouting(t.Context(), viewTestCollID, shardSplitRoutingRetire, "unknown", nil, 109)
	require.ErrorContains(t, err, "retiring unknown shard")

	// Prepare registers targets in PChannelStatsManager and keeps published read epoch at 0 (reading src).
	_, err = mt.ApplySplitRouting(t.Context(), viewTestCollID, shardSplitRoutingPrepare, src, []string{t1, t2}, 110)
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"p0", "p1", "p2"}, stats.PChannels())
	require.Equal(t, int32(1), mt.collID2Meta[viewTestCollID].ShardsNum)
	// Replaying Prepare is idempotent and does not write catalog again.
	_, err = mt.ApplySplitRouting(t.Context(), viewTestCollID, shardSplitRoutingPrepare, src, []string{t1, t2}, 111)
	require.NoError(t, err)
	// Retiring before Switch is rejected.
	_, err = mt.ApplySplitRouting(t.Context(), viewTestCollID, shardSplitRoutingRetire, src, nil, 112)
	require.ErrorContains(t, err, "retiring shard")

	// Switch fences src and promotes t1/t2 as published read shards while preserving collection properties.
	view, err := mt.ApplySplitRouting(t.Context(), viewTestCollID, shardSplitRoutingSwitch, src, []string{t1, t2}, 120)
	require.NoError(t, err)
	require.Equal(t, viewTestDBName, view.DatabaseName)
	now := mt.collID2Meta[viewTestCollID]
	require.Equal(t, coll.Properties, now.Properties)
	require.Equal(t, int32(2), now.ShardsNum)
	require.Equal(t, []string{t1, t2}, routing.PublishedReadVChannels(now.VirtualChannelNames, now.MarshalShardInfos()))
	require.EqualValues(t, 1, routing.PublishedReadShardEpoch(now.MarshalShardInfos()))
	require.Equal(t, pb.ShardState_ShardFenced, now.ShardInfos[src].State)
	require.ElementsMatch(t, []string{"p0", "p1", "p2"}, stats.PChannels())
	// Replaying Switch is idempotent and does not write catalog again.
	_, err = mt.ApplySplitRouting(t.Context(), viewTestCollID, shardSplitRoutingSwitch, src, []string{t1, t2}, 121)
	require.NoError(t, err)

	// Retire transitions src to ShardRetired and releases p0 from PChannelStatsManager.
	_, err = mt.ApplySplitRouting(t.Context(), viewTestCollID, shardSplitRoutingRetire, src, nil, 125)
	require.NoError(t, err)
	require.Equal(t, pb.ShardState_ShardRetired, mt.collID2Meta[viewTestCollID].ShardInfos[src].State)
	require.ElementsMatch(t, []string{"p1", "p2"}, stats.PChannels(), "retiring source shard must release its VChannel from PChannelStatsManager")

	// Retrying retirement or replaying Switch after retirement is idempotent.
	_, err = mt.ApplySplitRouting(t.Context(), viewTestCollID, shardSplitRoutingRetire, src, nil, 126)
	require.NoError(t, err)
	_, err = mt.ApplySplitRouting(t.Context(), viewTestCollID, shardSplitRoutingSwitch, src, []string{t1, t2}, 120)
	require.NoError(t, err)
	require.Equal(t, pb.ShardState_ShardRetired, mt.collID2Meta[viewTestCollID].ShardInfos[src].State)
}

func TestTruncateCollectionWithRetiredShardAndStatsRecovery(t *testing.T) {
	catalog := mocks.NewRootCoordCatalog(t)
	mt := newViewTestMetaTable(t, catalog)
	src, t1, t2 := "p0_100v0", "p1_100v1", "p2_100v2"
	coll := newViewTestCollection()
	coll.VirtualChannelNames = []string{src, t1, t2}
	coll.PhysicalChannelNames = []string{"p0", "p1", "p2"}
	coll.ShardsNum = 2
	coll.ShardModulus = 2
	coll.Properties = append(coll.Properties, &commonpb.KeyValuePair{Key: common.CollectionOnTruncatingKey, Value: "true"})
	coll.ShardInfos = map[string]*model.ShardInfo{
		src: {PChannelName: "p0", VChannelName: src, State: pb.ShardState_ShardRetired, LastTruncateTimeTick: 40},
		t1:  {PChannelName: "p1", VChannelName: t1, State: pb.ShardState_ShardNormal, Residues: []uint32{0}, LastTruncateTimeTick: 40},
		t2:  {PChannelName: "p2", VChannelName: t2, State: pb.ShardState_ShardNormal, Residues: []uint32{1}, LastTruncateTimeTick: 40},
	}
	mt.setCollectionLocked(coll)

	catalog.EXPECT().AlterCollection(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, false).Return(nil).Once()
	truncateMsg := message.MustAsBroadcastTruncateCollectionMessageV2(
		message.NewTruncateCollectionMessageBuilderV2().
			WithHeader(&message.TruncateCollectionMessageHeader{CollectionId: viewTestCollID}).
			WithBody(&message.TruncateCollectionMessageBody{}).
			WithBroadcast(coll.DDLChannels()).
			MustBuildBroadcast(),
	)
	err := mt.TruncateCollection(t.Context(), message.BroadcastResultTruncateCollectionMessageV2{
		Message: truncateMsg,
		Results: map[string]*message.AppendResult{
			t1: {TimeTick: 910},
			t2: {TimeTick: 920},
		},
	})
	require.NoError(t, err)
	updated := mt.collID2Meta[viewTestCollID]
	require.EqualValues(t, 40, updated.ShardInfos[src].LastTruncateTimeTick)
	require.EqualValues(t, 910, updated.ShardInfos[t1].LastTruncateTimeTick)
	require.EqualValues(t, 920, updated.ShardInfos[t2].LastTruncateTimeTick)

	// Startup reload must also exclude retired shards from StaticPChannelStatsManager.
	catalog.EXPECT().ListDatabases(mock.Anything, mock.Anything).Return([]*model.Database{
		{ID: 1, Name: util.DefaultDBName},
		{ID: viewTestDBID, Name: viewTestDBName},
	}, nil).Once()
	catalog.EXPECT().ListCollectionsForRecovery(mock.Anything, mock.Anything, mock.Anything).Return(map[int64][]*model.Collection{
		viewTestDBID: {updated.Clone()},
	}, nil).Once()
	catalog.EXPECT().ListAliases(mock.Anything, mock.Anything, mock.Anything).Return(nil, nil).Times(3)
	catalog.EXPECT().ListFileResource(mock.Anything).Return([]*internalpb.FileResourceInfo{}, uint64(1), nil).Once()
	channel.ResetStaticPChannelStatsManager()
	require.NoError(t, mt.reload())
	require.ElementsMatch(t, []string{"p1", "p2"}, channel.StaticPChannelStatsManager.MustGet().PChannels())
}

func TestSwitchShardSplitRequiresAllAcknowledgments(t *testing.T) {
	control := funcutil.GetControlChannel("test")
	channels := []string{"s", "a", "b", control}
	msg := message.MustAsBroadcastSwitchShardSplitMessageV2(message.NewSwitchShardSplitMessageBuilderV2().WithHeader(&message.SwitchShardSplitMessageHeader{CollectionId: 1, SwitchTimeTick: 10, SourceVchannel: "s", TargetVchannels: []string{"a", "b"}}).WithBody(&message.SwitchShardSplitMessageBody{}).WithBroadcast(channels).MustBuildBroadcast())
	mt := &MetaTable{
		collID2Meta: map[int64]*model.Collection{
			1: {CollectionID: 1, DBID: 1, Name: "c1", State: pb.CollectionState_CollectionCreated},
		},
	}
	callback := &DDLCallback{Core: &Core{meta: mt, splitCoordinator: &switchAckRecorder{}}}
	for _, missing := range channels {
		acks := map[string]*message.AppendResult{}
		for _, ch := range channels {
			if ch != missing {
				acks[ch] = &message.AppendResult{TimeTick: 20}
			}
		}
		err := callback.switchShardSplitV2AckCallback(t.Context(), message.BroadcastResultSwitchShardSplitMessageV2{Message: msg, Results: acks})
		require.ErrorContains(t, err, "ACK")
	}
	// Target tick <= source switch tick must be rejected.
	err := callback.switchShardSplitV2AckCallback(t.Context(), message.BroadcastResultSwitchShardSplitMessageV2{
		Message: msg,
		Results: map[string]*message.AppendResult{
			"s":     {TimeTick: 20},
			"a":     {TimeTick: 10},
			"b":     {TimeTick: 25},
			control: {TimeTick: 25},
		},
	})
	require.ErrorContains(t, err, "does not follow source switch tick")
}

type splitAdmissionTestCoord struct {
	SplitCoordinator
	check func(context.Context, int64, string) error
}

func (s splitAdmissionTestCoord) CheckShardSplitOperation(ctx context.Context, id int64, operation string) error {
	return s.check(ctx, id, operation)
}

func TestSplitAdmissionBeforeCollectionBroadcast(t *testing.T) {
	channels := []string{"p_101v0"}
	schemaMask := &fieldmaskpb.FieldMask{Paths: []string{message.FieldMaskCollectionSchema}}
	tests := map[string]message.BroadcastMutableMessage{
		"DropPartition":      message.NewDropPartitionMessageBuilderV1().WithHeader(&message.DropPartitionMessageHeader{CollectionId: 101}).WithBody(&message.DropPartitionRequest{}).WithBroadcast(channels).MustBuildBroadcast(),
		"CreatePartition":    message.NewCreatePartitionMessageBuilderV1().WithHeader(&message.CreatePartitionMessageHeader{CollectionId: 101}).WithBody(&message.CreatePartitionRequest{}).WithBroadcast(channels).MustBuildBroadcast(),
		"TruncateCollection": message.NewTruncateCollectionMessageBuilderV2().WithHeader(&message.TruncateCollectionMessageHeader{CollectionId: 101}).WithBody(&message.TruncateCollectionMessageBody{}).WithBroadcast(channels).MustBuildBroadcast(),
		"AlterCollection":    message.NewAlterCollectionMessageBuilderV2().WithHeader(&message.AlterCollectionMessageHeader{CollectionId: 101, UpdateMask: schemaMask}).WithBody(&message.AlterCollectionMessageBody{}).WithBroadcast(channels).MustBuildBroadcast(),
	}
	for op, msg := range tests {
		t.Run(op, func(t *testing.T) {
			coord := splitAdmissionTestCoord{check: func(_ context.Context, id int64, operation string) error {
				require.EqualValues(t, 101, id)
				require.Equal(t, op, operation)
				return context.DeadlineExceeded
			}}
			api := &splitAdmissionBroadcast{coord: coord}
			_, err := api.Broadcast(t.Context(), msg)
			require.ErrorIs(t, err, context.DeadlineExceeded)
		})
	}
}

func TestSplitDDLChannelsIncludePreparedTargetsAndExcludeRetiredSource(t *testing.T) {
	c := &model.Collection{VirtualChannelNames: []string{"s", "u", "t0", "t1"}, ShardsNum: 2, ShardInfos: map[string]*model.ShardInfo{"s": {State: pb.ShardState_ShardSplitSourcePreparing}, "t0": {State: pb.ShardState_ShardSplitTargetPreparing}, "t1": {State: pb.ShardState_ShardSplitTargetPreparing}}}
	require.Equal(t, c.VirtualChannelNames, c.DDLChannels())
	c.ShardInfos["s"].State = pb.ShardState_ShardRetired
	require.Equal(t, []string{"u", "t0", "t1"}, c.DDLChannels())
}

func TestSplitAckRegistrationAtRootStartup(t *testing.T) {
	registry.ResetRegistration()
	t.Cleanup(registry.ResetRegistration)
	require.NotPanics(t, func() { RegisterDDLCallbacks(&Core{}) })
}

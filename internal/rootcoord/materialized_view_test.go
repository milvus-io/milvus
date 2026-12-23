package rootcoord

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	memkv "github.com/milvus-io/milvus/internal/kv/mem"
	"github.com/milvus-io/milvus/internal/metastore/kv/rootcoord"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/materializedview"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/materializedviewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/contextutil"
	"github.com/milvus-io/milvus/pkg/v3/util/crypto"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestMaterializedViewBinding(t *testing.T) {
	source := &model.Collection{Name: "events", CollectionID: 12, DBID: 1, Fields: []*model.Field{
		{Name: "id", FieldID: 100, IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
		{Name: "score", FieldID: 102, Nullable: true, DataType: schemapb.DataType_Int64},
	}}
	query := &milvuspb.MaterializedViewQuery{CollectionName: source.Name, OutputFields: []string{"id"}}
	request := &milvuspb.CreateMaterializedViewRequest{DbName: "default", MaterializedViewName: "positive", Query: query}
	for _, filter := range []string{"", "score > 0 && !(id in [5,6])", "1 < score < 4", "score is null", "id == 7 || id == 8"} {
		query.Filter = filter
		info, state, err := bindMaterializedView(source, request)
		require.NoError(t, err, filter)
		require.Equal(t, []int64{100}, state.ProjectedSourceFieldIds)
		require.Equal(t, filter, info.QueryDefinition.Filter)
		require.Equal(t, "positive", info.Schema.Name)
		if filter != "" {
			require.Equal(t, int64(12), info.Meta.SourceBinding.SourceCollectionId)
		}
	}
	query.Filter = "score > 0"
	info, _, err := bindMaterializedView(source, request)
	require.NoError(t, err)
	require.Equal(t, map[string]int64{"id": 100, "score": 102}, info.Meta.SourceBinding.SourceFieldIds)
	renamed := source.Clone()
	renamed.Fields[1].Name = "amount"
	renamed.Fields = append(renamed.Fields, &model.Field{Name: "score", FieldID: 103, DataType: schemapb.DataType_Int64})
	restored, err := materializedview.Bind(info, renamed.SchemaView())
	require.NoError(t, err)
	require.Equal(t, int64(102), restored.Predicate.GetUnaryRangeExpr().GetColumnInfo().GetFieldId())
	for _, fields := range [][]string{{"id", "id"}, {"score"}, {"missing"}} {
		query.OutputFields = fields
		_, _, err := bindMaterializedView(source, request)
		require.Error(t, err)
	}
	query.OutputFields = []string{"id"}
	for _, filter := range []string{"bogus > 0", "id + score > 10", "score > {limit}"} {
		query.Filter = filter
		_, _, err := bindMaterializedView(source, request)
		require.Error(t, err)
	}
}

func TestMaterializedViewDependenciesAndPartitionReplay(t *testing.T) {
	ctx := t.Context()
	mt := newViewTestMetaTable(t, nil)
	mt.catalog = rootcoord.NewCatalog(memkv.NewMemoryKV())
	c := &Core{meta: mt}
	source := newViewTestCollection()
	source.Fields = append(source.Fields, &model.Field{Name: "score", FieldID: 101, DataType: schemapb.DataType_Int64})
	info, _, err := bindMaterializedView(source, &milvuspb.CreateMaterializedViewRequest{
		MaterializedViewName: "positive", Query: &milvuspb.MaterializedViewQuery{CollectionName: source.Name, Filter: "score > 0", OutputFields: []string{"pk"}},
	})
	require.NoError(t, err)
	info.Meta.MaterializedViewId = 200
	info.Meta.Shards = []*etcdpb.MaterializedViewShard{{PhysicalChannel: "p", Offset: 0}}
	view := model.CollectionFromMaterializedView(info)
	require.Equal(t, milvuspb.CollectionType_Normal, convertModelToDesc(source, nil, "default").CollectionType)
	require.Equal(t, milvuspb.CollectionType_MaterializedView, convertModelToDesc(view, nil, "default").CollectionType)
	view.State = etcdpb.CollectionState_CollectionCreated
	mt.setCollectionLocked(view)
	mt.partitionName2ID[200] = map[string]int64{}
	require.Error(t, c.validateMaterializedDependencies(view, view.SchemaView()))
	for _, mutate := range []func(*schemapb.CollectionSchema){
		func(s *schemapb.CollectionSchema) { s.Fields = s.Fields[:1] },
		func(s *schemapb.CollectionSchema) { s.Fields[1].DataType = schemapb.DataType_Float },
		func(s *schemapb.CollectionSchema) { s.Fields[0].Nullable = true },
	} {
		s := source.ToCollectionSchemaPB()
		mutate(s)
		require.Error(t, c.validateMaterializedDependencies(source, s))
	}
	s := source.ToCollectionSchemaPB()
	s.Fields[1].Name = "renamed"
	require.NoError(t, c.validateMaterializedDependencies(source, s))
	update := func(target, part int64, create bool, tick uint64) error {
		return mt.UpdateInheritedPartition(ctx, target, 7, part, "week", create, tick, map[string]*message.AppendResult{"p_100v0": {TimeTick: tick + 1}})
	}
	require.Error(t, update(999, 9, true, 200))
	require.NoError(t, update(200, 9, true, 200))
	require.NoError(t, update(200, 9, true, 201))
	require.Error(t, update(200, 10, true, 202))
	target := mt.ListMaterializedViewsBySource(source.CollectionID, false)[0]
	require.Equal(t, uint64(200), target.MaterializedView.Meta.UpdateTimetick)
	require.Equal(t, uint64(201), target.MaterializedView.Meta.Shards[0].UpdateTimetick)
	require.Len(t, target.Partitions, 1)
	require.NoError(t, update(200, 9, false, 203))
	require.NoError(t, update(200, 9, false, 204))
	require.Empty(t, mt.ListMaterializedViewsBySource(source.CollectionID, false)[0].Partitions)
	target.State = etcdpb.CollectionState_CollectionDropping
	mt.setCollectionLocked(target)
	require.Empty(t, mt.ListMaterializedViewsBySource(source.CollectionID, false))
	require.Len(t, mt.ListMaterializedViewsBySource(source.CollectionID, true), 1)
	mt.deleteCollectionLocked(target.CollectionID)
	require.Empty(t, mt.ListMaterializedViewsBySource(source.CollectionID, true))
}

func TestMaterializedViewDDLAdmission(t *testing.T) {
	c := newTestCore()
	for _, state := range []commonpb.StateCode{commonpb.StateCode_Abnormal, commonpb.StateCode_Healthy} {
		c.UpdateStateCode(state)
		create, err := c.CreateMaterializedView(t.Context(), &milvuspb.CreateMaterializedViewRequest{})
		require.NoError(t, err)
		require.Error(t, merr.Error(create.Status))
		require.Zero(t, create.MaterializedViewId)
		drop, err := c.DropMaterializedView(t.Context(), &milvuspb.DropMaterializedViewRequest{})
		require.NoError(t, err)
		require.Error(t, merr.Error(drop.Status))
	}
}

func TestMaterializedViewPersistedProjection(t *testing.T) {
	source := newViewTestCollection()
	source.Fields = append(source.Fields, &model.Field{Name: "note", FieldID: 102, DataType: schemapb.DataType_VarChar, Nullable: true, TypeParams: []*commonpb.KeyValuePair{{Key: "max_length", Value: "32"}}})
	info, _, err := bindMaterializedView(source, &milvuspb.CreateMaterializedViewRequest{MaterializedViewName: "target", Query: &milvuspb.MaterializedViewQuery{OutputFields: []string{"pk", "note"}}})
	require.NoError(t, err)
	s := source.ToCollectionSchemaPB()
	s.Fields[1].Nullable = false
	_, err = materializedview.Bind(info, s)
	require.NoError(t, err)
	s.Fields[1].TypeParams[0].Value = "1024"
	_, err = materializedview.Bind(info, s)
	require.Error(t, err)
}

type materializedViewTestBroadcast struct {
	broadcaster.BroadcastAPI
	sent   message.BroadcastMutableMessage
	closed bool
}

func (b *materializedViewTestBroadcast) Broadcast(_ context.Context, msg message.BroadcastMutableMessage) (*types.BroadcastAppendResult, error) {
	b.sent = msg
	return nil, nil
}

func (b *materializedViewTestBroadcast) Close() { b.closed = true }

func TestMaterializedViewDDLFailures(t *testing.T) {
	ctx := t.Context()
	meta := newMockMetaTable()
	c := newTestCore(withHealthyCode(), withMeta(meta), withValidIDAllocator())
	req := &milvuspb.CreateMaterializedViewRequest{MaterializedViewName: "target", Query: &milvuspb.MaterializedViewQuery{CollectionName: "source", OutputFields: []string{"pk"}}}
	drop := &milvuspb.DropMaterializedViewRequest{MaterializedViewName: "target"}
	failure := merr.WrapErrServiceInternalMsg("injected storage failure")
	source := newViewTestCollection()
	source.Name = "source"
	missing := merr.WrapErrCollectionNotFound("target")
	var sourceErr error
	targetErr := missing
	meta.GetCollectionByNameFunc = func(_ context.Context, name string, _ Timestamp, _ bool) (*model.Collection, error) {
		if name == "source" {
			return source, sourceErr
		}
		return nil, targetErr
	}
	lock := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).Return(nil, failure).Build()
	defer lock.UnPatch()
	_, err := c.createMaterializedView(ctx, req)
	require.ErrorIs(t, err, failure)
	require.ErrorIs(t, c.dropMaterializedView(ctx, drop), failure)
	sender := &materializedViewTestBroadcast{}
	lock.Return(sender, nil)
	targetErr = failure
	_, err = c.createMaterializedView(ctx, req)
	require.ErrorIs(t, err, failure)
	require.ErrorIs(t, c.dropMaterializedView(ctx, drop), failure)
	targetErr = missing
	sourceErr = failure
	_, err = c.createMaterializedView(ctx, req)
	require.ErrorIs(t, err, failure)
	sourceErr = nil
	capacity := mockey.Mock((*Core).validateCollectionCapacity).Return(failure).Build()
	defer capacity.UnPatch()
	_, err = c.createMaterializedView(ctx, req)
	require.ErrorIs(t, err, failure)
	capacity.Return(nil)
	alloc := newMockIDAllocator()
	c.idAllocator = alloc
	for _, failAt := range []int{1, 2} {
		calls := 0
		alloc.AllocOneF = func() (UniqueID, error) {
			calls++
			if calls == failAt {
				return 0, failure
			}
			return 300, nil
		}
		_, err = c.createMaterializedView(ctx, req)
		require.ErrorIs(t, err, failure)
	}
	alloc.AllocOneF = func() (UniqueID, error) { return 300, nil }
	id, err := c.createMaterializedView(ctx, req)
	require.NoError(t, err)
	require.EqualValues(t, 300, id)
	require.Equal(t, message.BroadcastAckModeBarrier, sender.sent.BroadcastHeader().AckMode)
	require.Equal(t, source.VirtualChannelNames, sender.sent.BroadcastHeader().VChannels)
	source.VirtualChannelNames = []string{"invalid"}
	_, err = c.createMaterializedView(ctx, req)
	require.Error(t, err)
}

func TestMaterializedViewAuthorizationFailures(t *testing.T) {
	key := Params.CommonCfg.AuthorizationEnabled.Key
	old := Params.CommonCfg.AuthorizationEnabled.GetValue()
	Params.Save(key, "true")
	t.Cleanup(func() { Params.Save(key, old) })
	meta := newMockMetaTable()
	c := newTestCore(withMeta(meta))
	ctx := t.Context()
	require.Error(t, c.authorizeMaterializedView(ctx, "db", "source", true))
	ctx = contextutil.AppendToIncomingContext(ctx, util.HeaderAuthorize, crypto.Base64Encode("creator:password"))
	failure := merr.WrapErrServiceInternalMsg("injected policy store failure")
	meta.SelectUserFunc = func(context.Context, string, *milvuspb.UserEntity, bool) ([]*milvuspb.UserResult, error) {
		return nil, failure
	}
	require.ErrorIs(t, c.authorizeMaterializedView(ctx, "db", "source", true), failure)
	roles := []*milvuspb.RoleEntity{{Name: util.RoleAdmin}}
	meta.SelectUserFunc = func(context.Context, string, *milvuspb.UserEntity, bool) ([]*milvuspb.UserResult, error) {
		return []*milvuspb.UserResult{{Roles: roles}}, nil
	}
	require.NoError(t, c.authorizeMaterializedView(ctx, "db", "source", true))
	roles = nil
	meta.ListPolicyFunc = func(context.Context, string) ([]*milvuspb.GrantEntity, error) { return nil, failure }
	require.ErrorIs(t, c.authorizeMaterializedView(ctx, "db", "source", true), failure)
	meta.ListPolicyFunc = func(context.Context, string) ([]*milvuspb.GrantEntity, error) { return nil, nil }
	groups := mockey.Mock((*Core).getDefaultAndCustomPrivilegeGroups).Return(nil, failure).Build()
	defer groups.UnPatch()
	require.ErrorIs(t, c.authorizeMaterializedView(ctx, "db", "source", true), failure)
	groups.Return(nil, nil)
	expand := mockey.Mock((*Core).expandPrivilegeGroups).Return(nil, failure).Build()
	defer expand.UnPatch()
	require.ErrorIs(t, c.authorizeMaterializedView(ctx, "db", "source", true), failure)
}

func TestMaterializedViewNamespaceAndQuota(t *testing.T) {
	ctx := t.Context()
	meta := newMockMetaTable()
	c := newTestCore(withMeta(meta))
	missing := merr.WrapErrDatabaseNotFound("db")
	db := &model.Database{ID: 1, Name: "db", Properties: []*commonpb.KeyValuePair{{Key: common.DatabaseMaxCollectionsKey, Value: "2"}}}
	meta.DescribeDatabaseFunc = func(context.Context, string) (*model.Database, error) { return nil, missing }
	require.ErrorIs(t, c.checkMaxCollectionsPerDB(ctx, "db", "target", 0, false), merr.ErrDatabaseNotFound)
	require.ErrorIs(t, c.checkMaxCollectionsPerDB(ctx, "db", "target", 0, true), merr.ErrDatabaseNotFound)
	meta.DescribeDatabaseFunc = func(context.Context, string) (*model.Database, error) { return db, nil }
	require.NoError(t, c.checkMaxCollectionsPerDB(ctx, "db", "target", 1, true))
	require.Error(t, c.checkMaxCollectionsPerDB(ctx, "db", "target", 2, true))
	db.Properties[0].Value = "invalid"
	require.Error(t, c.checkMaxCollectionsPerDB(ctx, "db", "target", 1, true))
	task := &createCollectionTask{Core: c, Req: &milvuspb.CreateCollectionRequest{DbName: "db", CollectionName: "target"}}
	meta.DescribeAliasFunc = func(context.Context, string, string, Timestamp) (string, error) { return "canonical", nil }
	require.Error(t, task.validateIfCollectionExists(ctx))
	meta.DescribeAliasFunc = func(context.Context, string, string, Timestamp) (string, error) {
		return "", merr.WrapErrAliasNotFound("db", "target")
	}
	occupied := newViewTestCollection()
	meta.GetCollectionByNameFunc = func(context.Context, string, Timestamp, bool) (*model.Collection, error) { return occupied, nil }
	occupied.State = etcdpb.CollectionState_CollectionRestoring
	require.ErrorContains(t, task.validateIfCollectionExists(ctx), "being restored")
	occupied.State = etcdpb.CollectionState_CollectionCreated
	occupied.MaterializedView = &etcdpb.MaterializedViewInfo{}
	require.ErrorContains(t, task.validateIfCollectionExists(ctx), "materialized view")
}

func TestMaterializedViewAcknowledgmentRecovery(t *testing.T) {
	ctx := t.Context()
	meta := newMockMetaTable()
	c := &DDLCallback{Core: newTestCore(withMeta(meta))}
	source := newViewTestCollection()
	info, _, err := bindMaterializedView(source, &milvuspb.CreateMaterializedViewRequest{MaterializedViewName: "target", Query: &milvuspb.MaterializedViewQuery{OutputFields: []string{"pk"}}})
	require.NoError(t, err)
	info.Meta.MaterializedViewId = 200
	info.Meta.Shards = []*etcdpb.MaterializedViewShard{{PhysicalChannel: "p", Offset: 0}}
	results := map[string]*message.AppendResult{"p_vcchan": {TimeTick: 5}}
	create := message.NewCreateMaterializedViewMessageBuilderV1().WithHeader(&message.CreateMaterializedViewMessageHeader{MaterializedViewId: 200}).WithBody(&message.CreateMaterializedViewMessageBody{MaterializedViewInfo: info}).WithBroadcast(source.VirtualChannelNames).MustBuildBroadcast().WithBroadcastID(3)
	err = c.createMaterializedViewAck(ctx, message.BroadcastResultCreateMaterializedViewMessageV1{Message: message.MustAsBroadcastCreateMaterializedViewMessageV1(create), Results: results})
	require.ErrorContains(t, err, "missing creation boundary")
	drop := message.NewDropMaterializedViewMessageBuilderV1().WithHeader(&message.DropMaterializedViewMessageHeader{MaterializedViewId: 200}).WithBody(&message.DropMaterializedViewMessageBody{}).WithBroadcast(source.VirtualChannelNames).MustBuildBroadcast().WithBroadcastID(4)
	ack := message.BroadcastResultDropMaterializedViewMessageV1{Message: message.MustAsBroadcastDropMaterializedViewMessageV1(drop), Results: results}
	lookupErr := merr.WrapErrCollectionNotFound(200)
	meta.GetCollectionByIDFunc = func(context.Context, UniqueID, Timestamp, bool) (*model.Collection, error) { return nil, lookupErr }
	require.NoError(t, c.dropMaterializedViewAck(ctx, ack))
	lookupErr = merr.WrapErrServiceInternalMsg("catalog unavailable")
	require.ErrorIs(t, c.dropMaterializedViewAck(ctx, ack), lookupErr)
}

func TestMaterializedViewBindingAdmissionAndRecovery(t *testing.T) {
	source := newViewTestCollection()
	source.Fields = append(source.Fields, &model.Field{FieldID: 101, Name: "counter", DataType: schemapb.DataType_Int64})
	req := &milvuspb.CreateMaterializedViewRequest{MaterializedViewName: "target", Query: &milvuspb.MaterializedViewQuery{OutputFields: []string{"pk", "counter"}}}
	info, _, err := bindMaterializedView(source, req)
	require.NoError(t, err)
	for _, mutate := range []func(*etcdpb.MaterializedViewInfo, *schemapb.CollectionSchema){
		func(_ *etcdpb.MaterializedViewInfo, s *schemapb.CollectionSchema) { s.Fields[1].IsPrimaryKey = true },
		func(_ *etcdpb.MaterializedViewInfo, s *schemapb.CollectionSchema) { s.Fields[1].IsDynamic = true },
		func(i *etcdpb.MaterializedViewInfo, _ *schemapb.CollectionSchema) {
			i.Schema.Fields = i.Schema.Fields[:len(i.Schema.Fields)-1]
		},
		func(i *etcdpb.MaterializedViewInfo, _ *schemapb.CollectionSchema) {
			i.QueryDefinition.OutputFields[1] = "missing"
		},
		func(i *etcdpb.MaterializedViewInfo, s *schemapb.CollectionSchema) {
			s.Fields[0].IsPrimaryKey = false
			typeutil.GetFieldByName(i.Schema, "pk").IsPrimaryKey = false
		},
	} {
		def := proto.CloneOf(info)
		schema := source.ToCollectionSchemaPB()
		mutate(def, schema)
		_, err := materializedview.Bind(def, schema)
		require.Error(t, err)
	}
	req.Query.Filter = "(pk < counter) && pk > 0"
	_, _, err = bindMaterializedView(source, req)
	require.Error(t, err)
	req.Query.Filter = ""
	source.Fields[1].IsPrimaryKey = true
	_, _, err = bindMaterializedView(source, req)
	require.Error(t, err)
	source.Fields[1].IsPrimaryKey = false
	source.Fields[1].IsFunctionOutput = true
	cfg := &Params.FunctionCfg.EnableWriteBeforeMaterialization
	old := cfg.GetValue()
	Params.Save(cfg.Key, "false")
	t.Cleanup(func() { Params.Save(cfg.Key, old) })
	_, _, err = bindMaterializedView(source, req)
	require.ErrorContains(t, err, "computed after WAL append")
}

func TestDropPartitionChecksInheritedIDs(t *testing.T) {
	mt := newViewTestMetaTable(t, nil)
	source := newViewTestCollection()
	info, _, err := bindMaterializedView(source, &milvuspb.CreateMaterializedViewRequest{MaterializedViewName: "target", Query: &milvuspb.MaterializedViewQuery{OutputFields: []string{"pk"}}})
	require.NoError(t, err)
	info.Meta.MaterializedViewId = 200
	target := model.CollectionFromMaterializedView(info)
	target.State = etcdpb.CollectionState_CollectionCreated
	mt.setCollectionLocked(target)
	c := &Core{meta: mt}
	var seen [][2]int64
	c.SetPartitionLoadChecker(func(id, part int64) (bool, error) { seen = append(seen, [2]int64{id, part}); return false, nil })
	require.ErrorContains(t, c.checkPartitionDrop(source, 7, "week"), "missing inherited partition")
	info.Meta.Partitioning.GetInheritSource().Pairs = []*materializedviewpb.InheritedPartitionPair{{SourcePartitionId: 7, TargetPartitionId: 13}}
	seen = nil
	require.NoError(t, c.checkPartitionDrop(source, 7, "week"))
	require.Equal(t, [][2]int64{{source.CollectionID, 7}, {200, 13}}, seen)
	c.SetPartitionLoadChecker(func(id, part int64) (bool, error) { return id == 200, nil })
	require.ErrorContains(t, c.checkPartitionDrop(source, 7, "week"), "target.week")
	c.SetPartitionLoadChecker(func(int64, int64) (bool, error) { return false, context.Canceled })
	require.ErrorIs(t, c.checkPartitionDrop(source, 7, "week"), context.Canceled)
}

func TestMaterializedViewLockRechecksAlias(t *testing.T) {
	for _, op := range []string{"CreateMaterializedView", "DropPartition"} {
		t.Run(op, func(t *testing.T) {
			meta := newMockMetaTable()
			core := &Core{meta: meta}
			var attempts []string
			meta.GetCollectionByNameFunc = func(_ context.Context, name string, _ Timestamp, _ bool) (*model.Collection, error) {
				require.Equal(t, "alias", name)
				if len(attempts) == 0 {
					return &model.Collection{Name: "original"}, nil
				}
				return &model.Collection{Name: "replacement"}, nil
			}
			lock := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(func(_ context.Context, keys ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
				require.Less(t, len(attempts), 2)
				require.Equal(t, message.NewSharedDBNameResourceKey("db"), keys[0])
				attempts = append(attempts, keys[1].Key)
				if op == "CreateMaterializedView" {
					require.Equal(t, message.NewExclusiveCollectionNameResourceKey("db", "target"), keys[2])
				}
				return &materializedViewTestBroadcast{}, nil
			}).Build()
			defer lock.UnPatch()
			if op == "CreateMaterializedView" {
				b, coll, err := core.lockMaterializedView(t.Context(), "db", "alias", "target")
				require.NoError(t, err)
				require.Equal(t, "replacement", coll.Name)
				b.Close()
			} else {
				b, err := core.startBroadcastWithAliasOrCollectionLock(t.Context(), "db", "alias")
				require.NoError(t, err)
				b.Close()
			}
			require.Equal(t, []string{"db:original", "db:replacement"}, attempts)
		})
	}
}

func TestMaterializedViewDatabasePrivileges(t *testing.T) {
	key := Params.CommonCfg.AuthorizationEnabled.Key
	old := Params.CommonCfg.AuthorizationEnabled.GetValue()
	Params.Save(key, "true")
	t.Cleanup(func() { Params.Save(key, old) })
	core := newTestCore(withMeta(newMockMetaTable()))
	ctx := contextutil.AppendToIncomingContext(t.Context(), util.HeaderAuthorize, crypto.Base64Encode("creator:password"))
	role := &milvuspb.RoleEntity{Name: "mv_role"}
	users := []*milvuspb.UserResult{{Roles: []*milvuspb.RoleEntity{role}}}
	defer mockey.Mock(mockMetaTable.SelectUser).Return(users, nil).Build().UnPatch()
	defer mockey.Mock(mockMetaTable.ListPrivilegeGroups).Return(nil, nil).Build().UnPatch()
	grant := func(db, name, action string) *milvuspb.GrantEntity {
		return &milvuspb.GrantEntity{
			Role: role, DbName: db, ObjectName: name,
			Grantor: &milvuspb.GrantorEntity{Privilege: &milvuspb.PrivilegeEntity{Name: action}},
		}
	}
	grants := []*milvuspb.GrantEntity{
		grant("db", "*", "DropCollection"),
		grant("other", "*", "DropMaterializedView"),
		grant("db", "*", "CreateMaterializedView"),
	}
	policies := mockey.Mock(mockMetaTable.ListPolicy).Return(grants, nil).Build()
	defer policies.UnPatch()
	require.ErrorContains(t, core.authorizeMaterializedView(ctx, "db", "target", false), "PrivilegeDropMaterializedView")
	require.ErrorContains(t, core.authorizeMaterializedView(ctx, "db", "source", true), "PrivilegeQuery")
	grants = append(grants, grant("db", "*", "DropMaterializedView"))
	policies.Return(grants, nil)
	require.NoError(t, core.authorizeMaterializedView(ctx, "db", "target", false))
	require.ErrorContains(t, core.authorizeMaterializedView(ctx, "db", "source", true), "PrivilegeQuery")
	policies.Return(append(grants, grant("db", "source", "Query")), nil)
	require.NoError(t, core.authorizeMaterializedView(ctx, "db", "source", true))
	require.ErrorContains(t, core.authorizeMaterializedView(ctx, "db", "another", true), "PrivilegeQuery")
}

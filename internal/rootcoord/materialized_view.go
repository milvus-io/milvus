package rootcoord

import (
	"context"
	"slices"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/materializedview"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	mv "github.com/milvus-io/milvus/pkg/v3/proto/materializedviewpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message/messageutil"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Materialized view DDL and DataCoord share a MixCoord process. Keep shard
// ACKs, version references and job lifetime local to that process.
type materializedViewBackfill interface {
	PrepareMaterializedViewBackfill(context.Context, *etcdpb.MaterializedViewInfo, map[string]*message.AppendResult) error
	StartMaterializedViewBackfill(context.Context, int64) error
	WaitMaterializedViewBackfill(context.Context, int64) error
	CancelMaterializedViewBackfill(context.Context, int64) error
}

func (c *Core) CreateMaterializedView(ctx context.Context, r *milvuspb.CreateMaterializedViewRequest) (*milvuspb.CreateMaterializedViewResponse, error) {
	id, err := c.createMaterializedView(ctx, r)
	// Both a new Create and an identical retry wait only after the source and
	// target DDL locks have been released. Client cancellation detaches here.
	if err == nil {
		jobs, ok := c.mixCoord.(materializedViewBackfill)
		if !ok {
			err = merr.WrapErrServiceNotReadyMsg("materialized view backfill is unavailable")
		} else {
			err = jobs.WaitMaterializedViewBackfill(ctx, id)
		}
	}
	resp := &milvuspb.CreateMaterializedViewResponse{Status: merr.Status(err)}
	if err == nil {
		resp.MaterializedViewId = id
		resp.MaterializedViewName = r.MaterializedViewName
	}
	return resp, nil
}

func (c *Core) createMaterializedView(ctx context.Context, r *milvuspb.CreateMaterializedViewRequest) (int64, error) {
	if err := merr.CheckHealthy(c.GetStateCode()); err != nil {
		return 0, err
	}
	if r.GetMaterializedViewName() == "" || r.GetQuery().GetCollectionName() == "" || len(r.GetQuery().GetOutputFields()) == 0 {
		return 0, merr.WrapErrParameterInvalidMsg("materialized view name, source and output fields are required")
	}
	b, source, err := c.lockMaterializedView(ctx, r.DbName, r.Query.CollectionName, r.MaterializedViewName)
	if err != nil {
		return 0, err
	}
	defer b.Close()
	if source.MaterializedView != nil {
		return 0, merr.WrapErrParameterInvalidMsg("a materialized view cannot source another materialized view")
	}
	if err := c.authorizeMaterializedView(ctx, r.DbName, source.Name, true); err != nil {
		return 0, err
	}
	info, state, err := bindMaterializedView(source, r)
	if err != nil {
		return 0, err
	}
	exists, err := c.meta.GetCollectionByName(ctx, r.DbName, r.MaterializedViewName, typeutil.MaxTimestamp, true)
	if err == nil && exists.State != etcdpb.CollectionState_CollectionDropping {
		if exists.Name == r.MaterializedViewName && exists.Available() &&
			exists.MaterializedView.GetMeta().GetSourceBinding().GetSourceCollectionId() == source.CollectionID {
			old, err := materializedview.Bind(exists.MaterializedView, source.SchemaView())
			if err == nil && proto.Equal(old.Predicate, state.Predicate) && slices.Equal(old.ProjectedSourceFieldIds, state.ProjectedSourceFieldIds) {
				return exists.CollectionID, nil
			}
		}
		return 0, merr.WrapErrParameterInvalidMsg("name %s is already in use with a different definition or object type", r.MaterializedViewName)
	}
	if err != nil && !errors.Is(err, merr.ErrCollectionNotFound) {
		return 0, err
	}
	if err := c.validateCollectionCapacity(ctx, source.DBID, r.DbName, r.MaterializedViewName, int64(source.GetPartitionNum(true)), int32(len(source.VirtualChannelNames))); err != nil {
		return 0, err
	}
	meta := info.Meta
	id, err := c.idAllocator.AllocOne()
	if err != nil {
		return 0, err
	}
	meta.MaterializedViewId = id
	for _, p := range source.Partitions {
		if p.State != etcdpb.PartitionState_PartitionCreated {
			continue
		}
		pid, err := c.idAllocator.AllocOne()
		if err != nil {
			return 0, err
		}
		meta.Partitions = append(meta.Partitions, &etcdpb.PartitionInfo{CollectionId: id, PartitionID: pid, PartitionName: p.PartitionName, State: etcdpb.PartitionState_PartitionCreated})
		inherited := meta.Partitioning.GetInheritSource()
		inherited.Pairs = append(inherited.Pairs, &mv.InheritedPartitionPair{SourcePartitionId: p.PartitionID, TargetPartitionId: pid})
	}
	for _, v := range source.VirtualChannelNames {
		physical, _, offset, err := funcutil.ParseVChannel(v)
		if err != nil {
			return 0, err
		}
		meta.Shards = append(meta.Shards, &etcdpb.MaterializedViewShard{PhysicalChannel: physical, Offset: uint32(offset)})
	}
	msg := message.NewCreateMaterializedViewMessageBuilderV1().
		WithHeader(&message.CreateMaterializedViewMessageHeader{DbId: source.DBID, MaterializedViewId: id}).
		WithBody(&message.CreateMaterializedViewMessageBody{MaterializedViewInfo: info}).
		WithBroadcast(source.VirtualChannelNames, message.OptBuildBroadcastAckBarrier(), message.OptBuildBroadcastDataViewAnchor(source.CollectionID)).
		MustBuildBroadcast()
	_, err = b.Broadcast(ctx, msg)
	return id, err
}

// A create names its source (possibly by alias). A drop resolves the source
// through the target's durable binding. The target key reserves its namespace.
func (c *Core) lockMaterializedView(ctx context.Context, db, sourceName, targetName string) (broadcaster.BroadcastAPI, *model.Collection, error) {
	resolve := func() (*model.Collection, string, error) {
		name := sourceName
		if name == "" {
			name = targetName
		}
		coll, err := c.meta.GetCollectionByName(ctx, db, name, typeutil.MaxTimestamp, false)
		if sourceName == "" && errors.Is(err, merr.ErrCollectionNotFound) {
			return nil, targetName, nil
		}
		if err != nil {
			return nil, "", err
		}
		if sourceName == "" && coll.MaterializedView != nil {
			owner, err := c.meta.GetCollectionByID(ctx, db, coll.MaterializedView.Meta.SourceBinding.SourceCollectionId, typeutil.MaxTimestamp, false)
			if err != nil {
				return nil, "", merr.Wrap(err, "resolve source for materialized view lock")
			}
			return coll, owner.Name, nil
		}
		return coll, coll.Name, nil
	}
	for {
		_, owner, err := resolve()
		if err != nil {
			return nil, nil, err
		}
		b, err := broadcast.StartBroadcastWithResourceKeys(ctx, message.NewSharedDBNameResourceKey(db), message.NewExclusiveCollectionNameResourceKey(db, owner), message.NewExclusiveCollectionNameResourceKey(db, targetName))
		if err != nil {
			return nil, nil, err
		}
		coll, current, err := resolve()
		if err != nil {
			b.Close()
			return nil, nil, err
		}
		if current == owner {
			return b, coll, nil
		}
		b.Close()
	}
}

func bindMaterializedView(source *model.Collection, r *milvuspb.CreateMaterializedViewRequest) (*etcdpb.MaterializedViewInfo, *mv.ShardState, error) {
	schema := source.SchemaView()
	helper, err := typeutil.CreateSchemaHelper(schema)
	if err != nil {
		return nil, nil, err
	}
	q := r.Query
	binding := &mv.SourceBinding{SourceCollectionId: source.CollectionID, SourceFieldIds: map[string]int64{}}
	target := &schemapb.CollectionSchema{Name: r.MaterializedViewName, DbName: r.DbName}
	for _, name := range q.OutputFields {
		f, err := helper.GetFieldFromName(name)
		if err != nil {
			return nil, nil, err
		}
		target.Fields = append(target.Fields, proto.CloneOf(f))
		binding.SourceFieldIds[name] = f.FieldID
	}
	if q.Filter != "" {
		predicate, err := planparserv2.ParseExpr(helper, q.Filter, nil)
		if err != nil {
			return nil, nil, err
		}
		var collect func(*planpb.Expr) error
		collect = func(e *planpb.Expr) error {
			var col *planpb.ColumnInfo
			switch x := e.GetExpr().(type) {
			case *planpb.Expr_BinaryExpr:
				if err := collect(x.BinaryExpr.Left); err != nil {
					return err
				}
				return collect(x.BinaryExpr.Right)
			case *planpb.Expr_UnaryExpr:
				return collect(x.UnaryExpr.Child)
			case *planpb.Expr_TermExpr:
				col = x.TermExpr.ColumnInfo
			case *planpb.Expr_NullExpr:
				col = x.NullExpr.ColumnInfo
			case *planpb.Expr_UnaryRangeExpr:
				col = x.UnaryRangeExpr.ColumnInfo
			case *planpb.Expr_BinaryRangeExpr:
				col = x.BinaryRangeExpr.ColumnInfo
			case *planpb.Expr_AlwaysTrueExpr:
				return nil
			default:
				return merr.WrapErrParameterInvalidMsg("unsupported materialized view predicate %T", x)
			}
			f, err := helper.GetFieldFromID(col.GetFieldId())
			if err != nil {
				return err
			}
			binding.SourceFieldIds[f.Name] = f.FieldID
			return nil
		}
		if err := collect(predicate); err != nil {
			return nil, nil, err
		}
	}
	for _, f := range schema.Fields {
		if _, found := binding.SourceFieldIds[f.Name]; found && f.IsFunctionOutput && !Params.FunctionCfg.EnableWriteBeforeMaterialization.GetAsBool() {
			return nil, nil, merr.WrapErrParameterInvalidMsg("field %s is computed after WAL append", f.Name)
		}
	}
	info := &etcdpb.MaterializedViewInfo{
		Schema:          typeutil.AppendSystemFields(target),
		QueryDefinition: &mv.QueryDefinition{Filter: q.Filter, OutputFields: q.OutputFields},
		Meta: &etcdpb.MaterializedViewMeta{
			DbId:                 source.DBID,
			MaterializedViewName: target.Name,
			SourceBinding:        binding,
			Partitioning: &mv.MaterializedViewPartitioning{
				Strategy: &mv.MaterializedViewPartitioning_InheritSource{InheritSource: &mv.InheritedPartitions{}},
			},
		},
	}
	state, err := materializedview.Bind(info, schema)
	return info, state, err
}

func (c *Core) DropMaterializedView(ctx context.Context, r *milvuspb.DropMaterializedViewRequest) (*milvuspb.DropMaterializedViewResponse, error) {
	err := c.dropMaterializedView(ctx, r)
	return &milvuspb.DropMaterializedViewResponse{Status: merr.Status(err)}, nil
}

func (c *Core) dropMaterializedView(ctx context.Context, r *milvuspb.DropMaterializedViewRequest) error {
	if err := merr.CheckHealthy(c.GetStateCode()); err != nil {
		return err
	}
	if r.GetMaterializedViewName() == "" {
		return merr.WrapErrParameterInvalidMsg("materialized view name is required")
	}

	b, coll, err := c.lockMaterializedView(ctx, r.DbName, "", r.MaterializedViewName)
	if err != nil {
		return err
	}
	defer b.Close()
	if err := c.authorizeMaterializedView(ctx, r.DbName, r.MaterializedViewName, false); err != nil {
		return err
	}
	if coll == nil {
		return nil
	}
	if coll.MaterializedView == nil || coll.Name != r.MaterializedViewName {
		return merr.WrapErrParameterInvalidMsg("%s is not a materialized view's canonical name", r.MaterializedViewName)
	}
	info := coll.MaterializedView.Meta
	channels := make([]string, 0, len(info.Shards))
	for _, s := range info.Shards {
		channels = append(channels, funcutil.GetVirtualChannel(s.PhysicalChannel, info.SourceBinding.SourceCollectionId, int(s.Offset)))
	}
	msg := message.NewDropMaterializedViewMessageBuilderV1().
		WithHeader(&message.DropMaterializedViewMessageHeader{DbId: coll.DBID, MaterializedViewId: coll.CollectionID}).
		WithBody(&message.DropMaterializedViewMessageBody{}).
		WithBroadcast(channels, message.OptBuildBroadcastAckSyncUp()).
		MustBuildBroadcast()
	_, err = b.Broadcast(ctx, msg)
	return err
}

func (c *DDLCallback) createMaterializedViewAck(ctx context.Context, result message.BroadcastResultCreateMaterializedViewMessageV1) error {
	info := proto.CloneOf(result.Message.MustBody().MaterializedViewInfo)
	meta := info.Meta
	tt := result.GetControlChannelResult().TimeTick
	meta.CreateTimetick = tt
	meta.UpdateTimetick = tt
	state := etcdpb.CollectionState_CollectionCreated
	meta.CollectionState = &state
	header := &message.CreateCollectionMessageHeader{CollectionId: meta.MaterializedViewId, DbId: meta.DbId}
	body := &message.CreateCollectionRequest{
		CollectionID: meta.MaterializedViewId, DbID: meta.DbId,
		CollectionName: meta.MaterializedViewName, DbName: info.Schema.DbName,
		CollectionSchema: info.Schema,
	}
	results := map[string]*message.AppendResult{}
	for ch, r := range result.Results {
		if funcutil.IsControlChannel(ch) {
			results[ch] = r
		}
	}
	for _, s := range meta.Shards {
		src := funcutil.GetVirtualChannel(s.PhysicalChannel, meta.SourceBinding.SourceCollectionId, int(s.Offset))
		r := result.Results[src]
		if r == nil {
			return merr.WrapErrServiceInternalMsg("missing creation boundary on %s", src)
		}
		s.CreateTimetick = r.TimeTick
		s.UpdateTimetick = r.TimeTick
		target := funcutil.GetVirtualChannel(s.PhysicalChannel, meta.MaterializedViewId, int(s.Offset))
		results[target] = r
		body.VirtualChannelNames = append(body.VirtualChannelNames, target)
		body.PhysicalChannelNames = append(body.PhysicalChannelNames, s.PhysicalChannel)
	}
	for _, p := range meta.Partitions {
		p.PartitionCreatedTimestamp = tt
		header.PartitionIds = append(header.PartitionIds, p.PartitionID)
		body.PartitionIDs = append(body.PartitionIDs, p.PartitionID)
		body.PartitionNames = append(body.PartitionNames, p.PartitionName)
	}
	msg := message.NewCreateCollectionMessageBuilderV1().
		WithHeader(header).
		WithBody(body).
		WithBroadcast(body.VirtualChannelNames).
		MustBuildBroadcast().
		WithBroadcastID(result.Message.BroadcastHeader().BroadcastID)
	targetResult := message.BroadcastResultCreateCollectionMessageV1{
		Message: message.MustAsBroadcastCreateCollectionMessageV1(msg), Results: results,
	}
	if result.Message.BroadcastHeader().DataViewCollectionID == 0 {
		// Earlier broadcasts have no durable source cut.
		return c.applyCollectionCreationWithDefinition(ctx, targetResult, state, info)
	}
	jobs, ok := c.mixCoord.(materializedViewBackfill)
	if !ok {
		return merr.WrapErrServiceNotReadyMsg("materialized view backfill is unavailable")
	}
	if err := jobs.PrepareMaterializedViewBackfill(ctx, info, result.Results); err != nil {
		return err
	}
	if err := c.applyCollectionCreationWithDefinition(ctx, targetResult, state, info); err != nil {
		return err
	}
	return jobs.StartMaterializedViewBackfill(ctx, meta.MaterializedViewId)
}

func (c *DDLCallback) dropMaterializedViewAck(ctx context.Context, result message.BroadcastResultDropMaterializedViewMessageV1) error {
	id := result.Message.Header().MaterializedViewId
	coll, err := c.meta.GetCollectionByID(ctx, "", id, typeutil.MaxTimestamp, true)
	if errors.Is(err, merr.ErrCollectionNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	return c.releaseMaterializedCollection(ctx, coll, result.Results, result.Message.BroadcastHeader().BroadcastID)
}

func (c *DDLCallback) releaseMaterializedCollection(ctx context.Context, coll *model.Collection, sourceResults map[string]*message.AppendResult, broadcastID uint64) error {
	id := coll.CollectionID
	if jobs, ok := c.mixCoord.(materializedViewBackfill); ok {
		if err := jobs.CancelMaterializedViewBackfill(ctx, id); err != nil {
			return err
		}
	}
	var err error
	for _, alias := range c.meta.ListAliasesByID(ctx, id) {
		msg := message.NewDropAliasMessageBuilderV2().
			WithHeader(&message.DropAliasMessageHeader{DbId: coll.DBID, DbName: coll.DBName, Alias: alias}).
			WithBody(&message.DropAliasMessageBody{}).
			WithControlChannelBroadcast().
			MustBuildBroadcast().
			WithBroadcastID(broadcastID)
		if err := c.dropAliasV2AckCallback(ctx, message.BroadcastResultDropAliasMessageV2{Message: message.MustAsBroadcastDropAliasMessageV2(msg), Results: sourceResults}); err != nil {
			return err
		}
	}
	results := map[string]*message.AppendResult{}
	for ch, r := range sourceResults {
		if !funcutil.IsControlChannel(ch) {
			ch, err = messageutil.MaterializedViewChannel(ch, id)
			if err != nil {
				return err
			}
		}
		results[ch] = r
	}
	msg := message.NewDropCollectionMessageBuilderV1().
		WithHeader(&message.DropCollectionMessageHeader{CollectionId: id, DbId: coll.DBID}).
		WithBody(&message.DropCollectionRequest{CollectionID: id, DbID: coll.DBID, CollectionName: coll.Name, DbName: coll.DBName}).
		WithBroadcast(coll.VirtualChannelNames).
		MustBuildBroadcast().
		WithBroadcastID(broadcastID)
	return c.dropCollectionV1AckCallback(ctx, message.BroadcastResultDropCollectionMessageV1{Message: message.MustAsBroadcastDropCollectionMessageV1(msg), Results: results})
}

package coordinator

import (
	"context"
	"strconv"
	"sync"

	"github.com/cockroachdb/errors"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/internal/util/ddlrequest"
	streamingstatus "github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/rootcoordpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/requestutil"
)

type ddlOwner struct {
	digest string
	done   chan struct{}
}

// Only the active MixCoord admits requests. This map closes the gap between
// lookup and admission, before handlers can reserve IDs, files or pins.
// Durability comes from the catalog, never from the owner map.
type ddlDispatcher struct {
	store   kv.MetaKv
	mu      sync.Mutex
	owners  map[string]ddlOwner
	stopped chan struct{}
}

func newDDLDispatcher() *ddlDispatcher {
	return &ddlDispatcher{owners: make(map[string]ddlOwner), stopped: make(chan struct{})}
}

func (d *ddlDispatcher) stop() {
	d.mu.Lock()
	defer d.mu.Unlock()
	select {
	case <-d.stopped:
	default:
		close(d.stopped)
	}
}

func (d *ddlDispatcher) acquire(ctx context.Context, id ddlrequest.Identity) (func(), error) {
	for {
		d.mu.Lock()
		select {
		case <-d.stopped:
			d.mu.Unlock()
			return nil, merr.ErrServiceUnavailable
		default:
		}
		owner, exists := d.owners[id.Key]
		if !exists {
			done := make(chan struct{})
			d.owners[id.Key] = ddlOwner{digest: id.Digest, done: done}
			d.mu.Unlock()
			return func() {
				d.mu.Lock()
				delete(d.owners, id.Key)
				close(done)
				d.mu.Unlock()
			}, nil
		}
		d.mu.Unlock()
		if owner.digest != id.Digest {
			return nil, ddlrequest.Conflict()
		}
		// A canceled first caller may have handed off a registered task.
		// Re-read the durable owner instead of inheriting that caller's error.
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-d.stopped:
			return nil, merr.ErrServiceUnavailable
		case <-owner.done:
		}
	}
}

// InterceptDDL runs after cluster and server ID validation, and only for
// identified writes. Old clients retain their original retry semantics.
func (s *mixCoordImpl) InterceptDDL(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	method := info.FullMethod
	if !ddlrequest.IsWrite(method) {
		return handler(ctx, req)
	}
	id, mode, err := ddlrequest.Incoming(ctx)
	if err != nil {
		return ddlrequest.NewResponse(method, merr.Status(err)), nil
	}
	if id.Key == "" {
		return handler(ctx, req)
	}
	if mode != "" && !mode.Allowed(method) {
		return ddlrequest.NewResponse(method, merr.Status(merr.WrapErrServiceInternalMsg("invalid DDL request mode"))), nil
	}
	op := &ddlrequest.Operation{Identity: id, Method: method, Mode: mode}
	response, err := s.executeDDL(ddlrequest.Attach(ctx, op), op, req, handler)
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if op.Uncertain && !op.Interrupted {
		// A storage timeout warrants a new lookup, not a reset of the
		// shared gRPC connection to MixCoord.
		return ddlrequest.NewResponse(method, merr.Status(merr.WrapErrServiceUnavailableMsg("cannot confirm DDL receipt"))), nil
	}
	if op.Interrupted || errors.Is(err, merr.ErrServiceUnavailable) || (err != nil && streamingstatus.AsStreamingError(err).IsOnShutdown()) {
		// ReCall resets the stale coordinator connection on Unavailable.
		return nil, status.Error(codes.Unavailable, "DDL interrupted by coordinator shutdown")
	}
	if err != nil {
		return ddlrequest.NewResponse(method, merr.Status(err)), nil
	}
	if mode != "" {
		st, ok := requestutil.GetStatusFromResponse(response)
		if !ok {
			return ddlrequest.NewResponse(method, merr.Status(merr.WrapErrDataIntegrityMsg("missing DDL preflight status"))), nil
		}
		if merr.Ok(st) {
			mode.Confirm(st)
		}
	}
	if partition, ok := response.(*rootcoordpb.CreatePartitionResponse); ok && merr.Ok(partition.GetStatus()) {
		st := partition.GetStatus()
		if st.ExtraInfo == nil {
			st.ExtraInfo = make(map[string]string)
		}
		st.ExtraInfo[ddlrequest.PartitionPublished] = "true"
	}
	return response, nil
}

func (s *mixCoordImpl) executeDDL(ctx context.Context, op *ddlrequest.Operation, req any, handler grpc.UnaryHandler) (proto.Message, error) {
	d := s.ddls
	if d == nil {
		return nil, merr.ErrServiceUnavailable
	}
	release, err := d.acquire(ctx, op.Identity)
	if err != nil {
		return nil, err
	}
	defer release()
	// Recheck after waiting. A late transport retry must not recreate an
	// operation whose tombstone or receipt could already have been collected.
	if _, _, err := ddlrequest.Incoming(ctx); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	bc, err := broadcast.GetWithContext(ctx)
	if err != nil {
		return nil, err
	}
	result, err := broadcaster.LookupDDL(ctx, bc, op)
	if err != nil {
		return nil, err
	}
	// A tombstone alone does not prove handoff, node synchronization
	// or the materialization of the Flush segment list.
	postACK := ddlrequest.NeedsPostACK(op.Method)
	if result == nil || postACK {
		saved, err := op.Load(ctx, d.store)
		if err == nil && op.SnapshotID != 0 {
			job, _ := saved.(*datapb.ExportSnapshotResponse)
			err = s.datacoordServer.ReconcileSnapshotReceipt(ctx, op.SnapshotID, job.GetJobId())
		}
		if err != nil || saved != nil {
			return saved, err
		}
	}
	var reply proto.Message
	switch {
	case result != nil:
		reply, err = s.replayDDL(ctx, op, result)
		if err != nil {
			return nil, err
		}
	case op.Mode == ddlrequest.LookupOnly:
		return ddlrequest.NewResponse(op.Method, ddlrequest.LookupMiss()), nil
	case op.Mode == ddlrequest.RecordNoop:
		reply = merr.Success()
	default:
		response, err := handler(ctx, req)
		if err != nil {
			return nil, err
		}
		var ok bool
		reply, ok = response.(proto.Message)
		if !ok {
			return nil, merr.WrapErrServiceInternalMsg("unexpected DDL response type")
		}
	}
	if op.Interrupted || op.Uncertain {
		return nil, merr.ErrServiceUnavailable
	}
	st, ok := requestutil.GetStatusFromResponse(reply)
	if !ok {
		return nil, merr.WrapErrServiceInternalMsg("missing DDL response status")
	}
	if op.Method == rootcoordpb.RootCoord_CreateCollection_FullMethodName && merr.Ok(st) {
		if op.CollectionID <= 0 {
			return nil, merr.WrapErrDataIntegrityMsg("missing original collection ID")
		}
		if st.ExtraInfo == nil {
			st.ExtraInfo = make(map[string]string)
		}
		st.ExtraInfo[ddlrequest.CreatedCollectionID] = strconv.FormatInt(op.CollectionID, 10)
	}
	if op.Saved || (op.Registered && !postACK) {
		return reply, nil
	}
	// A failed post-ACK step can be resumed, including failures that the
	// transport does not retry automatically. Only record its success.
	if !merr.Ok(st) && (op.Registered || merr.GetErrorType(merr.Error(st)) != merr.InputError) {
		return reply, nil
	}
	// In particular, a successful no-op drop is final. Re-executing it
	// after a lost response could drop a newly created same-name object.
	if err := op.Save(ctx, d.store, reply); err != nil {
		return nil, err
	}
	return reply, nil
}

func (s *mixCoordImpl) replayDDL(ctx context.Context, op *ddlrequest.Operation, result *types.BroadcastAppendResult) (proto.Message, error) {
	msg := result.Duplicated
	reply := ddlrequest.NewResponse(op.Method, merr.Success())
	switch response := reply.(type) {
	case *rootcoordpb.CreatePartitionResponse:
		original, err := message.AsBroadcastCreatePartitionMessageV1(msg)
		if err != nil {
			return nil, err
		}
		response.PartitionID = original.Header().GetPartitionId()
		if response.PartitionID <= 0 {
			return nil, merr.WrapErrDataIntegrityMsg("missing original partition ID")
		}
	case *internalpb.ImportResponse:
		original, err := message.AsBroadcastImportMessageV1(msg)
		if err != nil {
			return nil, err
		}
		body, err := original.Body(ctx)
		if err != nil {
			return nil, err
		}
		if body.GetJobID() <= 0 {
			return nil, merr.WrapErrDataIntegrityMsg("missing original import job ID")
		}
		response.JobID = strconv.FormatInt(body.GetJobID(), 10)
	case *datapb.RestoreSnapshotResponse:
		original, err := message.AsBroadcastRestoreSnapshotMessageV2(msg)
		if err != nil {
			return nil, err
		}
		response.JobId = original.Header().GetJobId()
		if response.JobId <= 0 {
			return nil, merr.WrapErrDataIntegrityMsg("missing original job ID")
		}
	case *datapb.RefreshExternalCollectionResponse:
		original, err := message.AsBroadcastRefreshExternalCollectionMessageV2(msg)
		if err != nil {
			return nil, err
		}
		response.JobId = original.Header().GetJobId()
		if response.JobId <= 0 {
			return nil, merr.WrapErrDataIntegrityMsg("missing original job ID")
		}
	case *datapb.FlushResponse, *datapb.FlushAllResponse:
		return s.datacoordServer.ReplayFlush(ctx, op, result)
	case *datapb.ExportSnapshotResponse, *datapb.PinSnapshotDataResponse:
		return nil, merr.WrapErrDataIntegrityMsg("unexpected broadcast for direct snapshot write")
	case *commonpb.Status:
		switch op.Method {
		case rootcoordpb.RootCoord_CreateCollection_FullMethodName:
			original, err := message.AsBroadcastCreateCollectionMessageV1(msg)
			if err != nil {
				return nil, err
			}
			op.CollectionID = original.Header().GetCollectionId()
		case querypb.QueryCoord_ReleasePartitions_FullMethodName:
			return merr.Status(s.queryCoordServer.ReplayReleasePartitions(ctx, msg)), nil
		case datapb.DataCoord_CreateIndex_FullMethodName:
			return s.datacoordServer.ReplayCreateIndex(op, result)
		case rootcoordpb.RootCoord_AddFileResource_FullMethodName:
			return merr.Status(s.rootcoordServer.SyncFileResources("add")), nil
		case rootcoordpb.RootCoord_RemoveFileResource_FullMethodName:
			return merr.Status(s.rootcoordServer.SyncFileResources("remove")), nil
		}
	}
	return reply, nil
}

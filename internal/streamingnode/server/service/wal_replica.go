package service

import (
	"context"
	"io"
	"sync"
	"time"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/replica"
	"github.com/milvus-io/milvus/internal/streamingnode/server/walmanager"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/contextutil"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type WALReplicaService struct {
	streamingpb.UnimplementedStreamingNodeWALReplicaServiceServer
	manager walmanager.Manager
	control *walmanager.ReplicaControl
}

func NewWALReplicaService(manager walmanager.Manager, control *walmanager.ReplicaControl) *WALReplicaService {
	return &WALReplicaService{manager: manager, control: control}
}

func (s *WALReplicaService) SyncWALReplicas(stream streamingpb.StreamingNodeWALReplicaService_SyncWALReplicasServer) error {
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	control, err := s.control.Connect()
	if err != nil {
		return err
	}
	defer control.Close()
	ctx, cancel := context.WithCancelCause(stream.Context())
	defer cancel(nil)
	requests := make(chan *streamingpb.SyncWALReplicasRequest)
	go func() {
		for {
			req, err := stream.Recv()
			if err != nil {
				cancel(err)
				return
			}
			select {
			case requests <- req:
			case <-ctx.Done():
				return
			}
		}
	}()
	response, err := control.Sync(first)
	for err == nil {
		if err = stream.Send(response); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			if errors.Is(context.Cause(ctx), io.EOF) {
				return nil
			}
			return context.Cause(ctx)
		case <-control.Done():
			return status.NewOnShutdownError("WAL replica control stream replaced")
		case req := <-requests:
			response, err = control.Sync(req)
		case <-control.Changed():
			response, err = control.Inventory()
		}
	}
	return err
}

type replicaWatchTarget interface {
	ReplicaPublisher() *replica.Publisher
	ReplicaTimeTick() (persisted, confirmed uint64)
	MergeShardAccess(qviews.ShardID, uint64)
}

func (s *WALReplicaService) WatchWALReplicaState(stream streamingpb.StreamingNodeWALReplicaService_WatchWALReplicaStateServer) error {
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	open := first.GetOpen()
	if open.GetPchannel() == "" || open.GetWriterTerm() <= 0 || open.GetWriterReplicaId() <= 0 || open.GetSubscriberReplicaId() <= 0 || open.WriterReplicaId == open.SubscriberReplicaId {
		return status.NewInvalidArgument("expected writer and reader identities in opening WAL replica watch")
	}
	route := types.PChannelInfo{Name: open.Pchannel, Term: open.WriterTerm, AccessMode: types.AccessModeRW, WALReplicaID: open.WriterReplicaId}
	local, err := s.manager.GetAvailableWAL(route)
	if err != nil {
		return err
	}
	target, ok := wal.Unwrap(local).(replicaWatchTarget)
	if !ok {
		return status.NewChannelNotExist(open.Pchannel)
	}
	pub := target.ReplicaPublisher()
	if pub == nil {
		return status.NewChannelNotExist(open.Pchannel)
	}
	sub, snapshot, err := pub.Subscribe(open.SubscriberReplicaId)
	if err != nil {
		return err
	}
	defer sub.Close()
	if r := resource.Resource(); r != nil && r.TimeTickInspector() != nil {
		r.TimeTickInspector().TriggerRecoveryBarrier(route)
	}

	if err := stream.Send(&streamingpb.WatchWALReplicaStateResponse{Response: &streamingpb.WatchWALReplicaStateResponse_Snapshot{Snapshot: snapshot}}); err != nil {
		return err
	}
	ctx, cancel := context.WithCancelCause(stream.Context())
	go func() {
		for {
			request, err := stream.Recv()
			if err != nil {
				cancel(err)
				return
			}
			if floor := request.GetBufferFloor(); floor != nil {
				sub.ReportFloor(floor.TimeTick)
				continue
			}
			if access := request.GetShardAccess(); access != nil {
				if active, _ := sub.WatchStatus(); active {
					for _, sample := range access.GetShardAccess() {
						target.MergeShardAccess(qviews.ShardID{ReplicaID: sample.GetReplicaId(), VChannel: sample.GetVchannel()}, sample.GetRequestCount())
					}
				}
				continue
			}
			report := request.GetViewReport()
			key := report.GetView()
			if key.GetShard() == nil || key.GetVersion().GetDataVersion() == nil {
				cancel(status.NewInvalidArgument("expected a versioned View report on WAL replica watch"))
				return
			}
			sub.Report(report)
		}
	}()
	// The receive side belongs to gRPC and unblocks when the RPC returns.
	// Join our subscription worker on every exit, including failed sends.
	var worker sync.WaitGroup
	defer worker.Wait()
	defer cancel(nil)
	updates := make(chan *streamingpb.WALReplicaState)
	worker.Go(func() {
		for {
			change, err := sub.Next(ctx)
			if err != nil {
				cancel(err)
				return
			}
			select {
			case updates <- change:
			case <-ctx.Done():
				return
			}
		}
	})
	// Only the RPC goroutine sends. Each stream starts with its own sample.
	var lastPersisted, lastConfirmed uint64
	sendTimeTick := func() error {
		if active, confirmed := sub.WatchStatus(); !active || !confirmed {
			return nil
		}
		persisted, confirmed := target.ReplicaTimeTick()
		if confirmed == 0 || (persisted == lastPersisted && confirmed == lastConfirmed) {
			return nil
		}
		lastPersisted, lastConfirmed = persisted, confirmed
		tick := &streamingpb.WALReplicaTimeTick{PersistedTimeTick: persisted, ConfirmedTimeTick: confirmed}
		return stream.Send(&streamingpb.WatchWALReplicaStateResponse{Response: &streamingpb.WatchWALReplicaStateResponse_TimeTick{TimeTick: tick}})
	}
	if err := sendTimeTick(); err != nil {
		return err
	}
	timer := time.NewTimer(replicaTimeTickPushInterval())
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			if errors.Is(context.Cause(ctx), io.EOF) {
				return nil
			}
			return context.Cause(ctx)
		case changes := <-updates:
			if err := stream.Send(&streamingpb.WatchWALReplicaStateResponse{Response: &streamingpb.WatchWALReplicaStateResponse_Changes{Changes: changes}}); err != nil {
				return err
			}
		case <-timer.C:
			if err := sendTimeTick(); err != nil {
				return err
			}
			timer.Reset(replicaTimeTickPushInterval())
		}
	}
}

func replicaTimeTickPushInterval() time.Duration {
	cfg := paramtable.Get()
	interval := max(100*time.Millisecond, cfg.ProxyCfg.TimeTickInterval.GetAsDuration(time.Millisecond))
	if grace := cfg.CommonCfg.GracefulTime.GetAsDuration(time.Millisecond); grace > 0 && grace/2 < interval {
		interval = max(50*time.Millisecond, grace/2)
	}
	return min(time.Second, interval)
}

func (s *WALReplicaService) PreparingWALHandoff(ctx context.Context, req *streamingpb.WALHandoffRequest) (*streamingpb.PreparingWALHandoffResponse, error) {
	tick, err := s.control.PreparingHandoff(ctx, req, contextutil.WALReplicaCaller(ctx))
	if err != nil {
		return nil, err
	}
	return &streamingpb.PreparingWALHandoffResponse{PersistedTimeTick: tick}, nil
}

func (s *WALReplicaService) WALHandoffCatchup(ctx context.Context, req *streamingpb.WALHandoffRequest) (*streamingpb.WALHandoffCatchupResponse, error) {
	if err := s.control.CatchupHandoff(ctx, req, contextutil.WALReplicaCaller(ctx)); err != nil {
		return nil, err
	}
	return &streamingpb.WALHandoffCatchupResponse{}, nil
}

func (s *WALReplicaService) SealWALHandoff(ctx context.Context, req *streamingpb.WALHandoffRequest) (*streamingpb.SealWALHandoffResponse, error) {
	if err := s.control.SealHandoff(ctx, req, contextutil.WALReplicaCaller(ctx)); err != nil {
		return nil, err
	}
	return &streamingpb.SealWALHandoffResponse{}, nil
}

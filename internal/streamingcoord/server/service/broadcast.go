package service

import (
	"context"

	"github.com/samber/lo"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/resource"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// BroadcastService is the interface of the broadcast service.
type BroadcastService interface {
	streamingpb.StreamingCoordBroadcastServiceServer
}

// NewBroadcastService creates a new broadcast service.
func NewBroadcastService() BroadcastService {
	return &broadcastServceImpl{}
}

// broadcastServiceeeeImpl is the implementation of the broadcast service.
type broadcastServceImpl struct{}

// Broadcast broadcasts the message to all channels.
//
// Deprecated: This method is deprecated for Import operations. Import now calls
// DataCoord.ImportV2() directly, and DataCoord handles broadcasting internally using
// the local broadcaster. This follows the standard DDL/DCL pattern.
//
// This gRPC method is kept for backward compatibility during upgrades. It may still be
// used by old clients or other operations that haven't been migrated yet.
//
// For Import messages from old proxies, this method forwards the request to DataCoord.ImportV2
// to ensure proper validation and job creation.
func (s *broadcastServceImpl) Broadcast(ctx context.Context, req *streamingpb.BroadcastRequest) (*streamingpb.BroadcastResponse, error) {
	msg := message.NewBroadcastMutableMessageBeforeAppend(req.Message.Payload, req.Message.Properties)

	if message.IsChunkedPayload(msg) {
		return nil, status.NewInvalidArgument("unexpected physical WAL chunk")
	}
	if err := message.ValidateMessageFrame(msg); err != nil {
		return nil, status.NewInvalidArgument("%s", err)
	}

	// Check if this is an import message from old proxy
	// If so, forward to DataCoord.ImportV2 for proper handling
	if msg.MessageType() == message.MessageTypeImport {
		return s.forwardImportToDataCoord(ctx, msg)
	}

	api, err := broadcast.StartBroadcastWithResourceKeys(ctx, msg.BroadcastHeader().ResourceKeys.Collect()...)
	if err != nil {
		return nil, err
	}
	defer api.Close()

	results, err := api.Broadcast(ctx, msg)
	if err != nil {
		return nil, err
	}
	protoResult := make(map[string]*streamingpb.ProduceMessageResponseResult, len(results.AppendResults))
	for vchannel, result := range results.AppendResults {
		protoResult[vchannel] = &streamingpb.ProduceMessageResponseResult{
			Id:              result.MessageID.IntoProto(),
			Timetick:        result.TimeTick,
			LastConfirmedId: result.LastConfirmedMessageID.IntoProto(),
		}
	}
	return &streamingpb.BroadcastResponse{
		BroadcastId: results.BroadcastID,
		Results:     protoResult,
	}, nil
}

// forwardImportToDataCoord forwards import messages from old proxies to DataCoord.ImportV2.
// This ensures backward compatibility during rolling upgrades where old proxy sends import
// via broadcast RPC but new DataCoord expects import via ImportV2 RPC.
func (s *broadcastServceImpl) forwardImportToDataCoord(ctx context.Context, msg message.BroadcastMutableMessage) (*streamingpb.BroadcastResponse, error) {
	// Parse the import message
	importMsg, err := message.AsBroadcastImportMessageV1(msg)
	if err != nil {
		return nil, err
	}
	body := importMsg.MustBody()

	mlog.Info(ctx, "forwarding import message from old proxy to DataCoord.ImportV2",
		mlog.FieldCollectionID(body.GetCollectionID()),
		mlog.FieldCollectionName(body.GetCollectionName()),
		mlog.Int64s("partitionIDs", body.GetPartitionIDs()),
		mlog.Int("fileCount", len(body.GetFiles())))

	// Convert msgpb.ImportFile to internalpb.ImportFile
	files := lo.Map(body.GetFiles(), func(f *msgpb.ImportFile, _ int) *internalpb.ImportFile {
		return &internalpb.ImportFile{
			Id:    f.GetId(),
			Paths: f.GetPaths(),
		}
	})

	// Build ImportRequestInternal from the broadcast message
	importReq := &internalpb.ImportRequestInternal{
		DbID:           0, // deprecated
		CollectionID:   body.GetCollectionID(),
		CollectionName: body.GetCollectionName(),
		PartitionIDs:   body.GetPartitionIDs(),
		ChannelNames:   msg.BroadcastHeader().VChannels,
		Schema:         body.GetSchema(),
		Files:          files,
		Options:        funcutil.Map2KeyValuePair(body.GetOptions()),
		DataTimestamp:  0, // Indicates this is from proxy, not from ack callback
		JobID:          body.GetJobID(),
		Version:        internalpb.ImportVersion(body.GetVersion()),
	}

	// Get MixCoordClient to call DataCoord.ImportV2
	mixCoordClient, err := resource.Resource().MixCoordClient().GetWithContext(ctx)
	if err != nil {
		return nil, err
	}

	// Call DataCoord.ImportV2
	resp, err := mixCoordClient.ImportV2(ctx, importReq)
	if err := merr.CheckRPCCall(resp, err); err != nil {
		return nil, err
	}

	mlog.Info(ctx, "import request forwarded to DataCoord successfully",
		mlog.String("jobID", resp.GetJobID()))

	// Return a response compatible with old proxy expectations
	// The old proxy doesn't really use the response content for import,
	// it just needs a successful response to know the import was accepted
	return &streamingpb.BroadcastResponse{
		BroadcastId: 0, // Not used for import
		Results:     make(map[string]*streamingpb.ProduceMessageResponseResult),
	}, nil
}

// Ack acknowledges the message at the specified vchannel.
func (s *broadcastServceImpl) Ack(ctx context.Context, req *streamingpb.BroadcastAckRequest) (*streamingpb.BroadcastAckResponse, error) {
	broadcaster, err := broadcast.GetWithContext(ctx)
	if err != nil {
		return nil, err
	}
	// Once the ack is reached at streamingcoord, the ack operation should not be cancelable.
	ctx = context.WithoutCancel(ctx)
	if req.Message == nil {
		// before 2.6.1, the request don't have the message field, only have the broadcast id and vchannel.
		// so we need to use the legacy ack interface.
		if err := broadcaster.LegacyAck(ctx, req.BroadcastId, req.Vchannel); err != nil {
			return nil, err
		}
		return &streamingpb.BroadcastAckResponse{}, nil
	}
	if err := broadcaster.Ack(ctx, message.NewImmutableMesasge(
		message.MustUnmarshalMessageID(req.Message.Id),
		req.Message.Payload,
		req.Message.Properties,
	), req.GetExtra()); err != nil {
		return nil, err
	}
	return &streamingpb.BroadcastAckResponse{}, nil
}

// Observe validates the entire batch before registering any WAL copies.
func (s *broadcastServceImpl) Observe(ctx context.Context, req *streamingpb.BroadcastObserveRequest) (*streamingpb.BroadcastObserveResponse, error) {
	if len(req.GetMessages()) == 0 {
		return &streamingpb.BroadcastObserveResponse{}, nil
	}
	msgs := make([]message.ImmutableMessage, len(req.Messages))
	for i, wire := range req.Messages {
		if wire == nil {
			return nil, status.NewInvalidArgument("missing observation message at index %d", i)
		}
		id, err := message.UnmarshalMessageID(wire.Id)
		if err != nil {
			return nil, status.NewInvalidArgument("invalid observation message ID at index %d", i)
		}
		msgs[i] = message.NewImmutableMesasge(id, wire.Payload, wire.Properties)
		if msgs[i].BroadcastHeader() == nil {
			return nil, status.NewInvalidArgument("missing broadcast header at index %d", i)
		}
	}
	broadcaster, err := broadcast.GetWithContext(ctx)
	if err != nil {
		return nil, err
	}
	ctx = context.WithoutCancel(ctx)
	if err := broadcaster.Observe(ctx, msgs...); err != nil {
		return nil, err
	}
	return &streamingpb.BroadcastObserveResponse{}, nil
}

package datacoord

import (
	"context"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/util/ddlrequest"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// ReconcileSnapshotReceipt repairs the in-memory side of an ambiguous
// transaction on the same leader. A replacement leader loads both at startup.
func (s *Server) ReconcileSnapshotReceipt(ctx context.Context, snapshotID, jobID int64) error {
	if err := s.snapshotMeta.ReconcilePins(ctx, snapshotID); err != nil {
		return err
	}
	if jobID != 0 {
		return s.snapshotExportManager.ReconcileJob(ctx, jobID)
	}
	return nil
}

// ReplayCreateIndex evaluates the original PK decision, even if the failed
// index has since been dropped and no metadata about it remains.
func (s *Server) ReplayCreateIndex(op *ddlrequest.Operation, result *types.BroadcastAppendResult) (*commonpb.Status, error) {
	original, err := message.AsBroadcastCreateIndexMessageV2(result.Duplicated)
	if err != nil {
		return nil, err
	}
	header := original.Header()
	if header.GetIndexType() == common.KVIndexType {
		if len(result.AppendResults) == 0 {
			return nil, merr.WrapErrDataIntegrityMsg("missing original primary key index ACKs")
		}
		if err := s.pkIndexCreateResult(header.GetCollectionId(), header.GetIndexId(), result); err != nil {
			return merr.Status(err), nil
		}
	}
	status := merr.Success()
	if err := proto.Unmarshal(op.Prepared, status); err != nil {
		return nil, merr.Wrap(err, "recover CreateIndex response")
	}
	return status, nil
}

// ReplayFlush uses the first operation's seal time, pre-seal checkpoints
// and cluster layout. The post-ACK segment list is materialized only if no
// final response was saved before failover.
func (s *Server) ReplayFlush(ctx context.Context, op *ddlrequest.Operation, result *types.BroadcastAppendResult) (proto.Message, error) {
	if len(op.Prepared) == 0 {
		return nil, merr.WrapErrDataIntegrityMsg("missing original flush metadata")
	}
	if op.Method == datapb.DataCoord_FlushAll_FullMethodName {
		if _, err := message.AsBroadcastFlushAllMessageV2(result.Duplicated); err != nil {
			return nil, err
		}
		cluster := &milvuspb.ClusterInfo{}
		if err := proto.Unmarshal(op.Prepared, cluster); err != nil {
			return nil, merr.Wrap(err, "recover FlushAll cluster info")
		}
		for _, channel := range result.Duplicated.BroadcastHeader().VChannels {
			ack := result.AppendResults[channel]
			if ack == nil || ack.TimeTick == 0 || ack.MessageID == nil || ack.LastConfirmedMessageID == nil {
				return nil, merr.WrapErrDataIntegrityMsg("missing original FlushAll position for %s", channel)
			}
		}
		return flushAllResponse(ctx, result.Duplicated, result, cluster), nil
	}
	original, err := message.AsBroadcastManualFlushMessageV2(result.Duplicated)
	if err != nil {
		return nil, err
	}
	response := &datapb.FlushResponse{}
	if err := proto.Unmarshal(op.Prepared, response); err != nil {
		return nil, merr.Wrap(err, "recover flush result")
	}
	if response.GetCollectionID() != original.Header().GetCollectionId() {
		return nil, merr.WrapErrDataIntegrityMsg("flush collection differs from original broadcast")
	}
	response.FlushSegmentIDs = s.flushedSegments(ctx, response.GetCollectionID())
	return response, nil
}

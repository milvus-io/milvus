package idalloc

import (
	"context"
	"time"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/pkg/v3/proto/rootcoordpb"
	"github.com/milvus-io/milvus/pkg/v3/util/commonpbutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
)

var (
	errExhausted      = errors.New("exhausted")
	errFastPathFailed = errors.New("fast path failed")
)

// newLocalAllocator creates a new local allocator.
func newLocalAllocator() *localAllocator {
	return &localAllocator{
		nextStartID: 0,
		endStartID:  0,
	}
}

// localAllocator allocates timestamp locally.
type localAllocator struct {
	nextStartID uint64 // Allocate timestamp locally.
	endStartID  uint64
}

// AllocateOne allocates a timestamp.
func (a *localAllocator) allocateOne() (uint64, error) {
	if a.nextStartID < a.endStartID {
		id := a.nextStartID
		a.nextStartID++
		return id, nil
	}
	return 0, errExhausted
}

// update updates the local allocator.
func (a *localAllocator) update(start uint64, count int) {
	// local allocator can be only increasing.
	if start >= a.endStartID {
		a.nextStartID = start
		a.endStartID = start + uint64(count)
	}
}

// expire expires all id in the local allocator.
func (a *localAllocator) exhausted() {
	a.nextStartID = a.endStartID
}

// tsoAllocator allocate timestamp from remote root coordinator.
type tsoAllocator struct {
	mix    *syncutil.Future[types.MixCoordClient]
	nodeID int64
}

// AllocateFreshTimestamp obtains a single TSO directly from the coordinator.
func AllocateFreshTimestamp(ctx context.Context, mix *syncutil.Future[types.MixCoordClient]) (uint64, error) {
	ts, _, err := newTSOAllocator(mix).batchAllocate(ctx, 1)
	return ts, err
}

// newTSOAllocator creates a new remote allocator.
func newTSOAllocator(mix *syncutil.Future[types.MixCoordClient]) *tsoAllocator {
	a := &tsoAllocator{
		nodeID: paramtable.GetNodeID(),
		mix:    mix,
	}
	return a
}

func (ta *tsoAllocator) batchAllocate(ctx context.Context, count uint32) (uint64, int, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	req := &rootcoordpb.AllocTimestampRequest{
		Base: commonpbutil.NewMsgBase(
			commonpbutil.WithMsgType(commonpb.MsgType_RequestTSO),
			commonpbutil.WithMsgID(0),
			commonpbutil.WithSourceID(ta.nodeID),
		),
		Count: count,
	}

	mixc, err := ta.mix.GetWithContext(ctx)
	if err != nil {
		return 0, 0, merr.Wrap(err, "get root coordinator client timeout")
	}

	resp, err := mixc.AllocTimestamp(ctx, req)
	if err != nil {
		return 0, 0, merr.Wrap(err, "syncTimestamp Failed")
	}
	if resp.GetStatus().GetErrorCode() != commonpb.ErrorCode_Success {
		return 0, 0, merr.Wrap(merr.Error(resp.GetStatus()), "syncTimeStamp Failed")
	}
	if resp == nil {
		return 0, 0, merr.WrapErrServiceInternalMsg("empty AllocTimestampResponse")
	}
	return resp.GetTimestamp(), int(resp.GetCount()), nil
}

// idAllocator allocate timestamp from remote root coordinator.
type idAllocator struct {
	mix    *syncutil.Future[types.MixCoordClient]
	nodeID int64
}

// newIDAllocator creates a new remote allocator.
func newIDAllocator(mix *syncutil.Future[types.MixCoordClient]) *idAllocator {
	a := &idAllocator{
		nodeID: paramtable.GetNodeID(),
		mix:    mix,
	}
	return a
}

func (ta *idAllocator) batchAllocate(ctx context.Context, count uint32) (uint64, int, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	req := &rootcoordpb.AllocIDRequest{
		Base: commonpbutil.NewMsgBase(
			commonpbutil.WithMsgType(commonpb.MsgType_RequestID),
			commonpbutil.WithMsgID(0),
			commonpbutil.WithSourceID(ta.nodeID),
		),
		Count: count,
	}

	mix, err := ta.mix.GetWithContext(ctx)
	if err != nil {
		return 0, 0, merr.Wrap(err, "get root coordinator client timeout")
	}

	resp, err := mix.AllocID(ctx, req)
	if err != nil {
		return 0, 0, merr.Wrap(err, "AllocID Failed")
	}
	if resp.GetStatus().GetErrorCode() != commonpb.ErrorCode_Success {
		return 0, 0, merr.Wrap(merr.Error(resp.GetStatus()), "AllocID Failed")
	}
	if resp == nil {
		return 0, 0, merr.WrapErrServiceInternalMsg("empty AllocID")
	}
	if resp.GetID() < 0 {
		panic("get unexpected negative id")
	}
	return uint64(resp.GetID()), int(resp.GetCount()), nil
}

package proxy

import (
	"context"

	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/commonpbutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// CollectionPin resolves the name once. The coordinator serializes changes
// against the original collection ID, including drop and recreation.
func (node *Proxy) CollectionPin(ctx context.Context, db, name string, action querypb.CollectionPinRequest_Action, durationMs int64) (*querypb.CollectionPinResponse, error) {
	if err := merr.CheckHealthy(node.GetStateCode()); err != nil {
		return nil, err
	}
	if err := validateCollectionName(name); err != nil {
		return nil, err
	}
	id, err := node.GetMetaCache().GetCollectionID(ctx, db, name)
	if err != nil {
		return nil, err
	}
	return node.MixCoord().CollectionPin(ctx, &querypb.CollectionPinRequest{
		Base: commonpbutil.NewMsgBase(), CollectionID: id, Action: action, DurationMs: durationMs,
	})
}

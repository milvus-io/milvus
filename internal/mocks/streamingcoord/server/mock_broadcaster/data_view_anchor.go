//go:build test && dynamic

package mock_broadcaster

import (
	"context"

	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func (*MockBroadcaster) AttachDataViewAnchor(context.Context, broadcaster.DataViewAnchor) error {
	return merr.ErrServiceUnimplemented
}

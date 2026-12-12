//go:build test && dynamic

package mock_broadcaster

import (
	"context"

	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// AcquireResourceKeys is a Mockey patch point for the newly added API.
// Existing tests that do not install it fail closed; no Mockery generation.
func (m *MockBroadcaster) AcquireResourceKeys(context.Context, ...message.ResourceKey) (broadcaster.Guard, error) {
	return nil, merr.ErrServiceNotReady
}

func (m *MockBroadcaster) TryAcquireResourceKeys(context.Context, ...message.ResourceKey) (broadcaster.Guard, error) {
	return nil, merr.ErrServiceNotReady
}

func (*MockBroadcaster) AttachDataViewAnchor(context.Context, broadcaster.DataViewAnchor) error {
	return merr.ErrServiceUnimplemented
}

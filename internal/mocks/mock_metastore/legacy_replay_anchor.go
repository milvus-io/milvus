//go:build test || dynamic

package mock_metastore

import (
	"context"

	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
)

// GetLegacyReplayAnchor defaults to a migration that has not yet started.
func (*MockStreamingNodeCataLog) GetLegacyReplayAnchor(context.Context, string) (*streamingpb.WALCheckpoint, error) {
	return nil, nil
}

func (c *MockStreamingNodeCataLog) ClaimRecoveryWriter(context.Context, string, int64) (metastore.StreamingNodeCataLog, error) {
	return c, nil
}

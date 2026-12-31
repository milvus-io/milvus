//go:build test

package streamingcoord

import (
	"context"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
)

// SaveLegacyPChannels writes legacy PChannelMeta records, as releases
// before WAL replica topologies did, for tests of MigrateLegacyPChannels.
func SaveLegacyPChannels(ctx context.Context, metaKV kv.MetaKv, metas []*streamingpb.PChannelMeta) error {
	kvs := make(map[string]string, len(metas))
	for _, meta := range metas {
		value, err := proto.Marshal(meta)
		if err != nil {
			return err
		}
		kvs[BuildPChannelInfoPath(meta.GetChannel().GetName())] = string(value)
	}
	return metaKV.MultiSave(ctx, kvs)
}

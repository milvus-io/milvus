// Package dag compiles and runs the dependency graphs used by QueryView clients.
package dag

import (
	"github.com/milvus-io/milvus/internal/util/querymeter"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
)

// Artifact transfers an operator's result and its own contribution to request
// accounting. Operators share inputs read-only. A writer must detach the part
// it modifies, including nested protobuf fields, before publishing its result.
type Artifact[T any] struct {
	Value T
	Delta Delta
}

// Delta contains incremental work from a single node. Retained plans and
// exact per-scan snapshot identities travel in the typed value. The aggregate
// reports the highest observed timestamp per channel, including empty shards.
type Delta struct {
	ScannedRemoteBytes int64
	ScannedTotalBytes  int64
	RelatedDataSize    int64
	ReadUsage          *internalpb.QueryReadUsage
	ChannelSnapshots   map[string]uint64
}

func (total *Delta) add(part Delta) error {
	if part.ReadUsage != nil {
		if total.ReadUsage == nil {
			total.ReadUsage = &internalpb.QueryReadUsage{}
		}
		if err := querymeter.AddReadUsage(total.ReadUsage, part.ReadUsage); err != nil {
			return err
		}
	}
	if len(part.ChannelSnapshots) > 0 {
		if total.ChannelSnapshots == nil {
			total.ChannelSnapshots = make(map[string]uint64, len(part.ChannelSnapshots))
		}
		for channel, ts := range part.ChannelSnapshots {
			total.ChannelSnapshots[channel] = max(total.ChannelSnapshots[channel], ts)
		}
	}
	total.ScannedRemoteBytes += part.ScannedRemoteBytes
	total.ScannedTotalBytes += part.ScannedTotalBytes
	total.RelatedDataSize += part.RelatedDataSize
	return nil
}

//go:build test && dynamic

package segments

import (
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

// Patch the additive watermark API with mockey where a test needs it.
func (*MockLoader) GetResourceWatermarks() *viewpb.NodeResourceWatermarks {
	panic("patch GetResourceWatermarks with mockey")
}

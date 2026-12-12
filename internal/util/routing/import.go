package routing

import (
	"slices"

	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// ImportImage pins the current residue assignment and logical bucket order for
// both phases of import and their worker retries.
func (t *ShardRoutingTable) ImportImage() *internalpb.ImportShardRouting {
	image := &internalpb.ImportShardRouting{ResidueToLogical: make([]uint32, len(t.slots))}
	for _, out := range t.targets {
		image.LogicalVchannels = append(image.LogicalVchannels, out.LogicalVChannel)
		image.PhysicalVchannels = append(image.PhysicalVchannels, out.PhysicalWriteVChannel)
	}
	for i, slot := range t.slots {
		image.ResidueToLogical[i] = uint32(slot - 1)
	}
	return image
}

func ValidateImportImage(image *internalpb.ImportShardRouting) error {
	if image == nil {
		return nil
	}
	n := len(image.LogicalVchannels)
	if n == 0 || n != len(image.PhysicalVchannels) || len(image.ResidueToLogical) < n || len(image.ResidueToLogical) > MaxShardModulus {
		return merr.WrapErrDataIntegrityMsg("invalid import routing bucket counts")
	}
	seen := make(map[string]struct{}, n)
	for i, vc := range image.LogicalVchannels {
		if _, exists := seen[vc]; vc == "" || image.PhysicalVchannels[i] == "" || exists {
			return merr.WrapErrDataIntegrityMsg("invalid import bucket %q", vc)
		}
		seen[vc] = struct{}{}
	}
	used := make([]bool, n)
	for _, idx := range image.ResidueToLogical {
		if uint64(idx) >= uint64(n) {
			return merr.WrapErrDataIntegrityMsg("invalid import residue bucket %d", idx)
		}
		used[idx] = true
	}
	if slices.Contains(used, false) {
		return merr.WrapErrDataIntegrityMsg("import routing contains an unreachable bucket")
	}
	return nil
}

func ImportChannels(image *internalpb.ImportShardRouting, legacy []string) []string {
	if image == nil {
		return legacy
	}
	return image.LogicalVchannels
}

// ImportWALChannels removes the duplicate physical source of preparing targets
// while retaining channel order for the Import/CommitImport acknowledgements.
func ImportWALChannels(image *internalpb.ImportShardRouting, legacy []string) []string {
	if image == nil {
		return legacy
	}
	seen := make(map[string]struct{}, len(image.PhysicalVchannels))
	channels := make([]string, 0, len(image.PhysicalVchannels))
	for _, vc := range image.PhysicalVchannels {
		if _, exists := seen[vc]; !exists {
			seen[vc] = struct{}{}
			channels = append(channels, vc)
		}
	}
	return channels
}

func ImportSegmentRoute(image *internalpb.ImportShardRouting, logical string) (RouteTarget, error) {
	if image == nil {
		return RouteTarget{LogicalVChannel: logical, PhysicalWriteVChannel: logical}, nil
	}
	i := slices.Index(image.LogicalVchannels, logical)
	if i < 0 {
		return RouteTarget{}, merr.WrapErrDataIntegrityMsg("import segment has unknown logical bucket %q", logical)
	}
	return RouteTarget{LogicalVChannel: logical, PhysicalWriteVChannel: image.PhysicalVchannels[i]}, nil
}

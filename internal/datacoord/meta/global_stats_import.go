package meta

import (
	"cmp"
	"context"
	"slices"

	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Import workers describe what they built. The matching instances and truncate
// cutoff are resolved only when the segment becomes visible.
func importReceipt(id int64, deltas []*datapb.GlobalStatsDelta) (model.ImportGlobalStats, error) {
	receipt := make(model.ImportGlobalStats)
	for _, d := range deltas {
		field, format := d.GetFieldId(), d.GetFormat()
		if _, duplicate := receipt[field][format]; field <= 0 || format == "" || duplicate {
			return nil, merr.WrapErrDataIntegrityMsg("invalid import stats receipt for segment %d field %d format %q", id, field, format)
		}
		if receipt[field] == nil {
			receipt[field] = make(map[string][]int64)
		}
		receipt[field][format] = slices.Clone(d.FileIds)
	}
	return receipt, nil
}

// UpdateImportStatsOperator stages the receipt alongside the accepted import result.
func UpdateImportStatsOperator(id int64, deltas []*datapb.GlobalStatsDelta) UpdateOperator {
	return func(pack *UpdateSegmentPack) bool {
		if len(deltas) == 0 {
			found := pack.Meta.globalStats != nil && pack.Meta.globalStats.receipt(id) != nil
			if !found {
				return true
			}
		}
		receipt, err := importReceipt(id, deltas)
		if err != nil {
			return pack.Fail(err)
		}
		pack.importReceipts = append(pack.importReceipts, metastore.UpdateImportGlobalStats(id, receipt))
		return true
	}
}

// Once sort replaces a private segment, replay can no longer repair its receipt.
func (m *Meta) importSortReceipt(output *datapb.SegmentInfo, deltas []*datapb.GlobalStatsDelta) (model.ImportGlobalStats, error) {
	if output.GetNumOfRows() == 0 {
		return nil, nil
	}
	receipt, err := importReceipt(output.GetID(), deltas)
	if err != nil || m.globalStats == nil {
		return receipt, err
	}
	defer m.globalStats.lockSnapshot(output.GetCollectionID())()
	return receipt, m.validateCompleteSegment(output, func(field int64, format string) bool {
		_, found := receipt[field][format]
		return found
	})
}

func (m *Meta) commitImportSortLocked(input, output *datapb.SegmentInfo, deltas []*datapb.GlobalStatsDelta) error {
	receipt, err := m.importSortReceipt(output, deltas)
	if err != nil {
		return err
	}
	var actions []metastore.UpdateAction
	if len(receipt) > 0 {
		actions = append(actions, metastore.UpdateImportGlobalStats(output.GetID(), receipt))
	}
	retire := m.globalStats != nil && m.globalStats.receipt(input.GetID()) != nil
	if len(actions) == 0 && !retire {
		return metastore.AlterSegments(m.Ctx, m.Catalog, []*datapb.SegmentInfo{input, output}, metastore.BinlogsIncrement{Segment: output})
	}
	changes, err := metastore.AlterSegmentActions(m.Ctx, m.Catalog, []*datapb.SegmentInfo{output, input}, metastore.BinlogsIncrement{Segment: output})
	if err != nil {
		return err
	}
	actions = append(actions, changes...)
	if retire {
		actions = append(actions, metastore.UpdateImportGlobalStats(input.GetID(), nil))
	}
	if err := m.Catalog.Update(m.Ctx, actions...); err != nil {
		return err
	}
	m.globalStats.publish(nil, actions)
	return nil
}

func hasCompactionStatsPlan(source model.SegmentChangeSource) bool {
	return source == model.SegmentChangeSourceMixCompaction || source == model.SegmentChangeSourceSortCompaction ||
		source == model.SegmentChangeSourceBumpSchema
}

// A commit fence can cover multiple subgroups. Each visibility write consumes
// just its own final segment IDs, including any replacements made by sort.
func (m *Meta) prepareGroupStats(ctx context.Context, g *model.SegmentChangeGroup, pack *UpdateSegmentPack) ([]*model.GlobalStatsInfo, []metastore.UpdateAction, error) {
	if g == nil || m.globalStats == nil {
		return nil, nil, nil
	}
	// A staged receipt belongs to the segment even if its field has since been dropped.
	compaction := hasCompactionStatsPlan(g.Source)
	if !compaction {
		for _, id := range g.NewSegmentIDs {
			if m.globalStats.receipt(id) != nil {
				pack.importReceipts = append(pack.importReceipts, metastore.UpdateImportGlobalStats(id, nil))
			}
		}
	}
	if len(m.globalStats.fields(g.CollectionID)) == 0 {
		return nil, nil, nil
	}
	if compaction {
		return m.prepareGroupCompactionStats(g, pack)
	}
	return m.prepareImportStats(ctx, pack, g)
}

func appendImportDiffs(next *model.GlobalStatsInfo, segments map[int64]*SegmentInfo, contributions map[int64][]int64) ([]metastore.UpdateAction, error) {
	var actions []metastore.UpdateAction
	// Copy each affected partition once even when many segments enter together.
	next.Partitions = slices.Clone(next.Partitions)
	touched := make(map[int64]int)
	for id, files := range contributions {
		if len(files) == 0 {
			continue // A typed zero advances coverage without creating an owner file.
		}
		pid := segments[id].GetPartitionID()
		i, copied := touched[pid]
		if !copied {
			i = slices.IndexFunc(next.Partitions, func(p model.GlobalStatsPartition) bool { return p.PartitionID == pid })
			if i < 0 {
				i = len(next.Partitions)
				next.Partitions = append(next.Partitions, model.GlobalStatsPartition{PartitionID: pid})
			}
		}
		p := &next.Partitions[i]
		if _, present := p.Diffs[model.GlobalStatsSegment][id]; present {
			continue
		}
		diff := model.GlobalStatsDiff{DmlTs: SegmentEffectiveDmlTs(segments[id].SegmentInfo), FileIDs: files}
		if copied {
			p.Diffs.Add(model.GlobalStatsSegment, id, diff)
		} else {
			*p = p.WithDiff(model.GlobalStatsSegment, id, diff)
			touched[pid] = i
		}
		owner := metastore.GlobalStatsOwner{Key: next.Key, Type: model.GlobalStatsSegment, OwnerID: id}
		actions = append(actions, metastore.SaveGlobalStatsDiff(owner, map[int64][]int64{pid: files}, diff.DmlTs))
	}
	slices.SortFunc(next.Partitions, func(a, b model.GlobalStatsPartition) int { return cmp.Compare(a.PartitionID, b.PartitionID) })
	return actions, next.Validate()
}

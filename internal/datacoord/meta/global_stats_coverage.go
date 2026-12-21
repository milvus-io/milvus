package meta

import (
	"context"
	"maps"
	"math"
	"slices"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/views/coord/resource"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func globalSealed(s *SegmentInfo) bool {
	if s == nil || !IsFlushState(s.GetState()) || s.GetLevel() == datapb.SegmentLevel_L0 ||
		s.GetIsImporting() || s.GetIsFake() {
		return false
	}
	// A visible output can still be indexed by its READY group after a crash.
	if !s.GetIsInvisible() {
		return true
	}
	// A flushed insert segment may wait for sort while still served as growing.
	return s.GetSealedAtDataVersion() != nil || !s.GetCreatedByCompaction() && len(s.GetCompactionFrom()) == 0
}

func (m *Meta) visibleImport(s *SegmentInfo) bool {
	return globalSealed(s) && (!s.GetIsInvisible() || !m.HasStagedSegment(m.Ctx, s.GetCollectionID(), s.GetID()))
}

// ADD can materialize columns before publication. A pending DROP still serves the published fields.
func (m *Meta) globalStatsSchema(ctx context.Context, c *CollectionInfo) (*schemapb.CollectionSchema, error) {
	target, err := m.CollectionForPreparation(ctx, c)
	if err != nil || target == nil {
		return nil, err
	}
	if target.Schema.GetVersion() > c.Schema.GetVersion() && resource.SchemaRequiresMaterialization(c.Schema, target.Schema) {
		return target.Schema, nil
	}
	return c.Schema, nil
}

// Recover registered instances before admitting writes. DataViews own their fallback IDs.
func (m *Meta) restoreGlobalCoverage() error {
	for _, c := range m.GetCollections() {
		schema := c.Schema
		if len(m.globalStats.fields(c.ID)) > 0 {
			var err error
			schema, err = m.globalStatsSchema(m.Ctx, c)
			if err != nil {
				return err
			}
		}
		if _, err := m.initGlobalStats(c.ID, c.VChannelNames, schema, true); err != nil {
			return err
		}
	}
	return nil
}

// Dispatch and adoption both use the coverage of the task's inputs at a collection publication boundary.
func (g *GlobalStatsMeta) unmergedInputs(info *model.GlobalStatsInfo, inputs []int64) []int64 {
	var lacks []int64
	for _, input := range inputs {
		if !g.isMerged(info, input) {
			lacks = append(lacks, input)
		}
	}
	return lacks
}

// GlobalStatsWriteTargets returns full-segment formats, without instance IDs.
// Import V2 shares one target list across all output channels.
func (m *Meta) GlobalStatsWriteTargets(collection int64, channels []string, schema *schemapb.CollectionSchema) ([]*datapb.GlobalStatsDiffTarget, error) {
	fields, err := typeutil.BM25OutputFieldIDs(schema)
	if err != nil || len(fields) == 0 || len(channels) == 0 {
		return nil, err
	}
	defer m.globalStats.lockSnapshot(collection)()
	var targets []*datapb.GlobalStatsDiffTarget
	for _, field := range fields {
		// A partially registered field stays segment-level until all channels have a map.
		if m.globalStats.hasMapTargets(collection, channels, field) {
			targets = append(targets, &datapb.GlobalStatsDiffTarget{FieldId: field, Format: model.GlobalStatsFormatMap})
		}
	}
	return targets, nil
}

func (g *GlobalStatsMeta) hasMapTargets(collection int64, channels []string, field int64) bool {
channels:
	for _, channel := range channels {
		for _, info := range g.fieldInstances(collection, channel, field) {
			if info.Format == model.GlobalStatsFormatMap {
				continue channels
			}
		}
		return false
	}
	return true
}

// The task already owns its input segments. Globals with equal input coverage share one diff.
func (m *Meta) GlobalStatsDiffTargets(collection int64, channel string, fields, inputs []int64) []*datapb.GlobalStatsDiffTarget {
	var targets []*datapb.GlobalStatsDiffTarget
	var importing bool
	if len(inputs) == 1 {
		g := m.GetSegmentChangeGroupBySegmentID(m.Ctx, inputs[0])
		switch {
		case g == nil:
			segment, _ := m.MetaStore.GetSegment(inputs[0])
			importing = segment.GetIsImporting()
		case hasCompactionStatsPlan(g.Source):
			// A private sort inherits its parent plan, even if the plan predates Global Stats.
			for _, d := range g.GlobalStats {
				targets = append(targets, &datapb.GlobalStatsDiffTarget{
					FieldId: d.FieldId, Format: d.Format, GlobalIds: d.TargetGlobalIds,
				})
			}
			return targets
		case g.Source == model.SegmentChangeSourceImportJob || g.Source == model.SegmentChangeSourceCDCReplicated:
			importing = true
		}
	}
	defer m.globalStats.lockSnapshot(collection)()
	for _, field := range fields {
		instances := m.globalStats.fieldInstances(collection, channel, field)
		for _, id := range slices.Sorted(maps.Keys(instances)) {
			info := instances[id]
			// Complete covers published segments only. Import sort must count every retained row.
			lacks := inputs
			if !importing {
				lacks = m.globalStats.unmergedInputs(info, inputs)
			}
			group := slices.IndexFunc(targets, func(t *datapb.GlobalStatsDiffTarget) bool {
				return t.FieldId == field && t.Format == info.Format && slices.Equal(t.LackSegmentIds, lacks)
			})
			if group < 0 {
				targets = append(targets, &datapb.GlobalStatsDiffTarget{FieldId: field, Format: info.Format, LackSegmentIds: lacks})
				group = len(targets) - 1
			}
			targets[group].GlobalIds = append(targets[group].GlobalIds, id)
		}
	}
	return targets
}

func (g *GlobalStatsMeta) matchCompactionDiff(info *model.GlobalStatsInfo, inputs []int64, diff *datapb.GlobalStatsDelta) (*datapb.GlobalStatsDelta, error) {
	lacks := g.unmergedInputs(info, inputs)
	if diff != nil && funcutil.SliceSetEqual(diff.GetMergedInputSegmentIds(), lacks) {
		return diff, nil
	}
	// Only entirely uncounted inputs can pass their gap to the outputs without a diff.
	if len(lacks) == len(inputs) {
		return nil, nil
	}
	return nil, merr.WrapErrIllegalCompactionPlanMsg("no matching Global stats diff for field %d Global %d", info.Key.FieldID, info.Key.GlobalID)
}

// Import adopts only receipts for published segments. A missing result leaves no marker.
func (m *Meta) prepareImportStats(ctx context.Context, pack *UpdateSegmentPack, publishing *model.SegmentChangeGroup) ([]*model.GlobalStatsInfo, []metastore.UpdateAction, error) {
	if pack == nil || m.MetaStore == nil || m.globalStats == nil {
		return nil, nil, nil
	}
	batches := make(map[*model.GlobalStatsInfo]map[int64][]int64)
	for id, seg := range pack.Segments {
		if seg.GetState() != commonpb.SegmentState_Flushed || seg.GetNumOfRows() == 0 {
			continue
		}
		if publishing == nil {
			old := m.Segments.GetSegment(id)
			if m.globalStats.receipt(id) == nil && (old == nil || !old.GetIsImporting()) {
				continue
			}
			if !m.visibleImport(seg) || old != nil && old.GetState() == commonpb.SegmentState_Flushed && m.visibleImport(old) {
				continue
			}
		} else if m.stagedSegmentToGroup[id] != publishing.GroupID {
			// The owning group holds groupMu and has validated its visible members.
			continue
		} else if m.globalStats.receipt(id) == nil && !m.Segments.GetSegment(id).GetIsInvisible() {
			// Recovery can replay READY after publishing the member and consuming its receipt.
			continue
		}
		coll := m.GetCollection(seg.GetCollectionID())
		if !coll.IsCreated() || !slices.Contains(coll.Partitions, seg.GetPartitionID()) {
			continue
		}
		schema, err := m.globalStatsSchema(ctx, coll)
		if err != nil {
			return nil, nil, err
		}
		fields, err := typeutil.BM25OutputFieldIDs(schema)
		if err != nil {
			return nil, nil, err
		}
		for _, field := range fields {
			instances := m.globalStats.fieldInstances(coll.ID, seg.GetInsertChannel(), field)
			receipt := m.globalStats.receipt(id)[field]
			for _, info := range instances {
				files, ok := receipt[info.Format]
				if info.TruncateTT > 0 && SegmentEffectiveDmlTs(seg.SegmentInfo) <= info.TruncateTT {
					continue
				}
				if !ok && info.CompleteVersion > 0 {
					return nil, nil, merr.WrapErrDataIntegrityMsg("missing import stats for field %d segment %d", field, id)
				}
				if !ok || info.CompleteVersion == 0 && m.globalStats.isMerged(info, id) {
					continue
				}
				if batches[info] == nil {
					batches[info] = make(map[int64][]int64)
				}
				batches[info][id] = files
			}
		}
	}
	var infos []*model.GlobalStatsInfo
	var actions []metastore.UpdateAction
	for info, imported := range batches {
		if info.Version == math.MaxInt64 {
			return nil, nil, merr.WrapErrServiceInternalMsg("global stats version exhausted")
		}
		next := *info
		next.Version++

		actions = append(actions, metastore.SaveGlobalStatsVersion(model.GlobalStatsRef{Key: info.Key, Version: next.Version}))
		// A large import can span batches. Persist the version before its first owner.
		diffs, err := appendImportDiffs(&next, pack.Segments, imported)
		if err != nil {
			return nil, nil, err
		}
		actions = append(actions, diffs...)
		if info.CompleteVersion == 0 {
			for id := range imported {
				actions = append(actions, metastore.SaveGlobalStatsMerged(info.Key, id))
			}
		}
		infos = append(infos, &next)
	}
	return infos, actions, nil
}

// A group publishes a collection snapshot and can span channels. A flush names its channel.
func (m *Meta) HasGlobalStats(collectionID int64, channel string) bool {
	defer m.globalStats.lockSnapshot(collectionID)()
	if m.globalStats == nil {
		return false
	}
	for field := range m.globalStats.fields(collectionID) {
		if channel == "" || field.vchannel == channel {
			return true
		}
	}
	return false
}

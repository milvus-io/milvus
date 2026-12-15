package segments

import (
	"context"
	"math"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/util/segcore/loadresource"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const reopenMetadataFloor = 1 << 20

type plannedReopen struct {
	local    *LocalSegment
	planner  segcore.ReopenPlanner
	req      segcore.ReopenRequest
	plan     *segcore.ReopenPlan
	metadata uint64
}

// Keep the batch admission boundary. No segment may publish until all plans
// fit. Returning false delegates the entire batch to the original path.
func (loader *segmentLoader) tryPlannedReopen(ctx context.Context, infos []*querypb.SegmentLoadInfo, mode string) (bool, error) {
	options := loadresource.DefaultSegmentLoadingEstimateOptions()
	if options.TieredEvictionEnabled {
		return false, nil
	}
	batch := make([]plannedReopen, len(infos))
	var metadata uint64
	for i, info := range infos {
		collection := loader.manager.Collection.Get(info.GetCollectionID())
		if collection == nil {
			return false, nil
		}
		batch[i].req.Schema = collection.Schema()
		local, ok := loader.manager.Segment.GetSealed(info.GetSegmentID()).(*LocalSegment)
		if !ok || local.collection != collection || local.Level() == datapb.SegmentLevel_L0 {
			continue
		}
		planner, ok := local.csegment.(segcore.ReopenPlanner)
		schema, version := local.collection.SchemaAndSegcoreVersion()
		if !ok || typeutil.IsExternalCollection(schema) || len(schema.GetStructArrayFields()) != 0 || len(info.GetChildManifestPaths()) != 0 {
			continue
		}
		if info.GetManifestPath() != "" && (len(info.GetBinlogPaths()) != 0 || len(info.GetStats().GetLoadResource().GetColumnGroups()) == 0) {
			continue
		}
		batch[i] = plannedReopen{local: local, planner: planner, req: segcore.ReopenRequest{
			Schema: schema, SchemaVersion: version, InitialSchemaVersion: collection.initialSegcoreVersion,
		}}
		// Both source and target metadata are copied by native diffing.
		batch[i].metadata = reopenMetadataFloor + 8*uint64(proto.Size(info)+proto.Size(schema)) + 4096*uint64(len(schema.GetFields())+len(info.GetIndexInfos())) + 2*planner.ReopenSourceBytes()
		metadata += batch[i].metadata
	}
	if metadata == 0 {
		return false, nil
	}
	logger := mlog.With(mlog.FieldCollectionID(infos[0].GetCollectionID()))
	reservation, err := loader.reserveEstimatedResource(ctx, logger, &ResourceUsage{MemorySize: metadata}, metadata, len(batch))
	if err != nil {
		return true, err
	}
	defer loader.freeRequestResource(reservation)
	return true, loader.applyPlannedReopen(ctx, logger, batch, infos, options, mode)
}

func (loader *segmentLoader) applyPlannedReopen(ctx context.Context, logger *mlog.Logger, batch []plannedReopen, infos []*querypb.SegmentLoadInfo, options loadresource.SegmentLoadingEstimateOptions, mode string) error {
	usage := &ResourceUsage{}
	var largest uint64
	for i := range batch {
		item := &batch[i]
		started := time.Now()
		if item.planner != nil {
			if err := item.local.PinIfNotReleased(); err != nil {
				return err
			}
			defer item.local.Unpin()
			if err := item.prepare(ctx, infos[i]); err != nil {
				return err
			}
			// The file list is known only after planning. Cover any excess
			// over the initial allowance before retaining another manifest.
			if retained := item.plan.Actions.ManifestBytes; retained > reopenMetadataFloor {
				extra := retained - reopenMetadataFloor
				reservation, err := loader.reserveEstimatedResource(ctx, logger, &ResourceUsage{MemorySize: extra}, extra, 1)
				if err != nil {
					item.plan.Release()
					return err
				}
				defer loader.freeRequestResource(reservation)
			}
			defer item.plan.Release()
		}
		peak, err := item.estimate(ctx, infos[i], options, mode, time.Since(started))
		if err != nil {
			return err
		}
		if peak.MemoryBytes > math.MaxInt64-usage.MemorySize || peak.DiskBytes > math.MaxInt64-usage.DiskSize {
			return merr.WrapErrServiceInternalMsg("reopen batch resource peak overflow")
		}
		usage.MemorySize += peak.MemoryBytes
		usage.DiskSize += peak.DiskBytes
		usage.MmapFieldCount += peak.MmapFieldCount
		usage.FieldGpuMemorySize = append(usage.FieldGpuMemorySize, peak.FieldGPUMemoryBytes...)
		largest = max(largest, peak.MemoryBytes)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	execution, err := loader.reserveEstimatedResource(ctx, logger, usage, largest, len(batch))
	if err != nil {
		return err
	}
	defer loader.freeRequestResource(execution)
	for i := range batch {
		item := &batch[i]
		if err := ctx.Err(); err != nil {
			return err
		}
		if item.planner == nil {
			if err := loader.reopenSegment(ctx, infos[i]); err != nil {
				return err
			}
			continue
		}
		schema, version := item.local.collection.SchemaAndSegcoreVersion()
		if loader.manager.Segment.GetSealed(item.local.ID()) != item.local ||
			loader.manager.Collection.Get(item.req.LoadInfo.GetCollectionID()) != item.local.collection ||
			schema != item.req.Schema || version != item.req.SchemaVersion {
			return merr.WrapErrServiceNotReadyMsg("segment %d changed during reopen admission", item.local.ID())
		}
		if err := item.plan.Execute(ctx); err != nil {
			return err
		}
		item.local.publishReopen(ctx, item.req.LoadInfo)
	}
	return nil
}

func (item *plannedReopen) prepare(ctx context.Context, info *querypb.SegmentLoadInfo) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	target := proto.Clone(info).(*querypb.SegmentLoadInfo)
	configureUseTakeForOutput(target, item.req.Schema)
	if err := prepareIndexLoadParams(target.GetIndexInfos()); err != nil {
		return err
	}
	item.req.LoadInfo = target
	// Planning shares the load executor. Queueing must respect the caller's deadline.
	plan, err := item.planner.PlanReopen(ctx, &item.req)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		plan.Release()
		return err
	}
	item.plan = plan
	return nil
}

// Decide fallback per segment, then sum the peaks. One uncertain diff must
// not force unrelated reads in the same request to pay the full load cost.
func (item *plannedReopen) estimate(ctx context.Context, info *querypb.SegmentLoadInfo, options loadresource.SegmentLoadingEstimateOptions, mode string, elapsed time.Duration) (loadresource.SegmentResourceUsage, error) {
	runner := func(fn func() error) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		_, err := GetDynamicPool().Submit(func() (any, error) {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			return nil, fn()
		}).Await()
		return err
	}
	if item.planner == nil {
		return loadresource.EstimateSegmentLoadingResource(ctx, item.req.Schema, info, options, runner)
	}
	actions := item.plan.Actions
	estimate, reason, err := loadresource.EstimateReopenResource(ctx, item.req.Schema, item.req.LoadInfo, actions, options, runner)
	if err != nil {
		if mode != "compare" {
			return loadresource.SegmentResourceUsage{}, err
		}
		reason = "incremental estimate failed"
	}
	if mode == "incremental" && reason == "" {
		return estimate, nil
	}
	full, err := loadresource.EstimateSegmentLoadingResource(ctx, item.req.Schema, item.req.LoadInfo, options, runner)
	if err != nil {
		return loadresource.SegmentResourceUsage{}, err
	}
	mlog.RatedInfo(ctx, 1, "sealed reopen resource estimates", mlog.FieldSegmentID(info.GetSegmentID()),
		mlog.String("mode", mode), mlog.String("fallback", reason), mlog.Duration("planning", elapsed),
		mlog.Int("indexes", len(actions.Indexes)), mlog.Int("binlogs", len(actions.Binlogs)), mlog.Int("groups", len(actions.Groups)),
		mlog.Uint64("fullMemory", full.MemoryBytes), mlog.Uint64("fullDisk", full.DiskBytes),
		mlog.Uint64("incrementalMemory", item.metadata+estimate.MemoryBytes), mlog.Uint64("incrementalDisk", estimate.DiskBytes))
	return full, nil
}

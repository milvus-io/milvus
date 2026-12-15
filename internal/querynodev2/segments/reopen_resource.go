package segments

import (
	"context"
	"math"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/segcore/loadresource"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/stage"
)

// ReopenLoader is available only on the local physical loader. The caller
// retains the exact source read and target collection for this entire call.
type ReopenLoader interface {
	PrepareReopen(context.Context, *LocalSegment, ReadState, *querypb.SegmentLoadInfo, *Collection, string) (ReadState, error)
}

// Budget plan storage separately before pinning a private fork. This covers
// the Go copy, serialized request, current/target protobufs, diff and staged
// metadata, plus per-field reader/index maps and word-aligned state bitsets.
func reopenMetadataBytes(info *querypb.SegmentLoadInfo, schema *schemapb.CollectionSchema) uint64 {
	const fixed = 1 << 20
	return fixed + 8*uint64(proto.Size(info)+proto.Size(schema)) + 4096*uint64(len(schema.GetFields())+len(info.GetIndexInfos()))
}

// Use the same segment_load/reserve histogram as QueryView's full reservation.
var reopenReserve = stage.New("queryNode", "segment_load", "reserve")

func (loader *segmentLoader) reserveReopen(ctx context.Context, logger *mlog.Logger, usage *ResourceUsage) (LoadResource, error) {
	started := time.Now()
	reservation, err := loader.reserveEstimatedResource(ctx, logger, usage, usage.MemorySize)
	reopenReserve.Observe(time.Since(started), stage.Outcome(err))
	return reservation, err
}

func (loader *segmentLoader) PrepareReopen(ctx context.Context, local *LocalSegment, reuse ReadState, target *querypb.SegmentLoadInfo, collection *Collection, mode string) (ReadState, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	started := time.Now()
	schema := collection.Schema()
	logger := mlog.With(mlog.FieldSegmentID(target.GetSegmentID()))
	// ResolveLegacyBinlogChildFields and ComputeDiff copy the source metadata.
	// A small target can replace a much larger source.
	metadata := reopenMetadataBytes(target, schema) + 2*reuse.(*sealedReadState).loadInfoBytes
	plan, err := loader.reserveReopen(ctx, logger, &ResourceUsage{MemorySize: metadata})
	if err != nil {
		return nil, err
	}
	defer loader.freeRequestResource(plan)

	info, err := PrepareSegmentLoadInfo(target, schema)
	if err != nil {
		return nil, err
	}
	var execution LoadResource
	defer func() {
		if !execution.IsZero() {
			loader.freeRequestResource(execution)
		}
	}()
	return local.prepareReadState(ctx, reuse, info, collection, func(actions loadresource.ReopenActions) error {
		elapsed := time.Since(started)
		actions.ReplayBase = local.LoadInfo()
		if len(info.GetDeltalogs()) != 0 {
			actions.LastDeltaTimestamp = local.LastDeltaTimestamp()
		}
		usage, err := loader.reopenUsage(ctx, schema, info, actions, mode, metadata, elapsed)
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if usage.MemorySize > math.MaxInt64 || usage.DiskSize > math.MaxInt64 {
			return merr.WrapErrServiceInternalMsg("reopen resource peak overflow")
		}
		execution, err = loader.reserveReopen(ctx, logger, usage)
		if err != nil {
			return err
		}
		// Same ordering as physical preparation: replay before publication,
		// even when the native plan contains no column or index work.
		return loader.LoadDeltaLogsWithoutResource(ctx, local, info)
	})
}

func runReopenEstimate(ctx context.Context, fn func() error) error {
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

func (loader *segmentLoader) reopenUsage(ctx context.Context, schema *schemapb.CollectionSchema, info *querypb.SegmentLoadInfo, actions loadresource.ReopenActions, mode string, metadata uint64, elapsed time.Duration) (*ResourceUsage, error) {
	options := loadresource.DefaultSegmentLoadingEstimateOptions()
	estimate, reason, err := loadresource.EstimateReopenResource(ctx, schema, info, actions, options, func(fn func() error) error {
		return runReopenEstimate(ctx, fn)
	})
	if ctxErr := ctx.Err(); ctxErr != nil {
		return nil, ctxErr
	}
	if err != nil {
		if mode != "compare" {
			return nil, err
		}
		reason = "incremental estimate failed"
	}
	incremental := &ResourceUsage{MemorySize: estimate.MemoryBytes, DiskSize: estimate.DiskBytes, FieldGpuMemorySize: estimate.FieldGPUMemoryBytes}
	if reason == "" && mode == "incremental" {
		return incremental, nil
	}
	full, _, err := loader.estimateSegmentLoadingResourceUsageWithSchema(ctx, schema, info)
	if err != nil {
		return nil, err
	}
	mlog.RatedInfo(ctx, 1, "sealed reopen resource estimates", mlog.FieldSegmentID(info.GetSegmentID()),
		mlog.String("mode", mode), mlog.String("fallback", reason), mlog.Duration("planning", elapsed),
		mlog.Int("indexes", len(actions.Indexes)), mlog.Int("binlogs", len(actions.Binlogs)), mlog.Int("groups", len(actions.Groups)),
		mlog.Uint64("fullMemory", full.MemorySize), mlog.Uint64("fullDisk", full.DiskSize),
		mlog.Uint64("incrementalMemory", metadata+incremental.MemorySize), mlog.Uint64("incrementalDisk", incremental.DiskSize))
	return full, nil
}

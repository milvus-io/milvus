package qvresource

import (
	"context"
	"sync"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/querynodev2/qnview"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type queryViewTransformSegment struct {
	segment     qvLoadedSegment
	vchannel    string
	startAfter  uint64
	releaseOnce sync.Once
	releaseErr  error
}

func newQueryViewTransformSegment(segment qvLoadedSegment, vchannel string, startAfter uint64) *queryViewTransformSegment {
	return &queryViewTransformSegment{
		segment:    segment,
		vchannel:   vchannel,
		startAfter: startAfter,
	}
}

func (s *queryViewTransformSegment) ID() int64 {
	return s.segment.ID()
}

func (s *queryViewTransformSegment) VChannel() string {
	return s.vchannel
}

func (s *queryViewTransformSegment) PartitionID() int64 {
	return s.segment.Partition()
}

func (s *queryViewTransformSegment) QuerySegment() segments.Segment {
	readable, ok := s.segment.(qvReadableSegment)
	if !ok {
		return nil
	}
	return readable.QuerySegment()
}

func (s *queryViewTransformSegment) Collection() *segments.Collection {
	readable, ok := s.segment.(qvReadableSegment)
	if !ok {
		return nil
	}
	return readable.Collection()
}

func (s *queryViewTransformSegment) TransformStartAfterTimeTick() uint64 {
	return s.startAfter
}

func (s *queryViewTransformSegment) ApplyTransform(ctx context.Context, entry *qnview.PreparedTransformEntry) error {
	if ctx == nil {
		ctx = context.TODO()
	}
	for _, block := range entry.DeleteBlocks() {
		blockPartitionID := block.PartitionID()
		if blockPartitionID != common.AllPartitionsID && blockPartitionID != s.PartitionID() {
			mlog.Debug(ctx, "querynode transform segment skipped delete block by partition",
				mlog.FieldSegmentID(s.ID()),
				mlog.FieldPartitionID(s.PartitionID()),
				mlog.Int64("blockPartitionID", blockPartitionID),
				mlog.Uint64("timeTick", entry.TimeTick()),
			)
			continue
		}
		pks, err := block.PrimaryKeys()
		if err != nil {
			return err
		}
		originalPKCount := pks.Len()
		pks, timestamps := filterMaybeHitPrimaryKeys(s.segment, block, pks)
		if pks == nil || pks.Len() == 0 {
			mlog.Debug(ctx, "querynode transform segment delete block filtered out",
				mlog.FieldSegmentID(s.ID()),
				mlog.FieldPartitionID(s.PartitionID()),
				mlog.Uint64("timeTick", entry.TimeTick()),
				mlog.Int("originalPKCount", originalPKCount),
				mlog.Int("filteredPKCount", 0),
			)
			continue
		}
		mlog.Debug(ctx, "querynode transform segment applies delete block",
			mlog.FieldSegmentID(s.ID()),
			mlog.FieldPartitionID(s.PartitionID()),
			mlog.Uint64("timeTick", entry.TimeTick()),
			mlog.Int("originalPKCount", originalPKCount),
			mlog.Int("filteredPKCount", pks.Len()),
		)
		if err := s.segment.Delete(ctx, pks, timestamps); err != nil {
			return err
		}
	}
	return nil
}

func (s *queryViewTransformSegment) Release(ctx context.Context) error {
	s.releaseOnce.Do(func() {
		s.releaseErr = s.segment.Release(ctx)
	})
	return s.releaseErr
}

func filterMaybeHitPrimaryKeys(segment qvLoadedSegment, block *qnview.PreparedTransformDeleteBlock, pks storage.PrimaryKeys) (storage.PrimaryKeys, []typeutil.Timestamp) {
	if pks == nil || pks.Len() == 0 {
		return nil, nil
	}
	candidate, ok := segment.(qvPKCandidateSegment)
	if !ok || !candidate.PkCandidateExist() {
		return pks, repeatedTimeTicks(block.TimeTick(), pks.Len())
	}

	lc, err := block.LocationsCache()
	if err != nil || lc == nil {
		return pks, repeatedTimeTicks(block.TimeTick(), pks.Len())
	}
	hits := candidate.BatchPkExist(lc)
	if len(hits) != lc.Size() {
		return pks, repeatedTimeTicks(block.TimeTick(), pks.Len())
	}
	hitCount := 0
	for _, hit := range hits {
		if hit {
			hitCount++
		}
	}
	if hitCount == 0 {
		return nil, nil
	}
	if hitCount == len(hits) {
		return pks, repeatedTimeTicks(block.TimeTick(), pks.Len())
	}

	filtered, ok := newPrimaryKeysLike(pks, hitCount)
	if !ok {
		return pks, repeatedTimeTicks(block.TimeTick(), pks.Len())
	}
	filteredTimestamps := make([]typeutil.Timestamp, 0, hitCount)
	for i, hit := range hits {
		if !hit {
			continue
		}
		storage.AppendPrimaryKeyAt(filtered, pks, i)
		filteredTimestamps = append(filteredTimestamps, block.TimeTick())
	}
	return filtered, filteredTimestamps
}

func repeatedTimeTicks(tick uint64, count int) []typeutil.Timestamp {
	timestamps := make([]typeutil.Timestamp, count)
	for i := range timestamps {
		timestamps[i] = tick
	}
	return timestamps
}

func newPrimaryKeysLike(pks storage.PrimaryKeys, capacity int) (storage.PrimaryKeys, bool) {
	switch pks.Type() {
	case schemapb.DataType_Int64:
		return storage.NewInt64PrimaryKeys(int64(capacity)), true
	case schemapb.DataType_VarChar:
		return storage.NewVarcharPrimaryKeys(int64(capacity)), true
	default:
		return nil, false
	}
}

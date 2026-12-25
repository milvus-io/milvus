package importutilv2

import (
	"context"

	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
)

// WriteGlobalStats runs after the writer closes a non-empty segment. The import
// task owns the files until CommitImport publishes the matching field formats.
func WriteGlobalStats(ctx context.Context, cm storage.ChunkManager, alloc allocator.Interface,
	collection int64, channel string, rows int64, targets []*datapb.GlobalStatsDiffTarget,
	fieldStats func(int64) *storage.BM25Stats, writeOpts ...retry.Option,
) ([]*datapb.GlobalStatsDelta, error) {
	if len(writeOpts) == 0 {
		writeOpts = []retry.Option{retry.Attempts(1)}
	}
	var deltas []*datapb.GlobalStatsDelta
	for _, target := range targets {
		field := target.GetFieldId()
		if target.GetFormat() != model.GlobalStatsFormatMap {
			return nil, merr.WrapErrDataIntegrityMsg("unsupported import Global stats format %q", target.GetFormat())
		}
		stats := fieldStats(field)
		if stats == nil || stats.NumRow() != rows {
			return nil, merr.WrapErrDataIntegrityMsg("incomplete import BM25 stats for field %d, expected %d rows", field, rows)
		}
		id, err := alloc.AllocOne()
		if err != nil {
			return nil, err
		}
		key := storage.GlobalBM25DiffPath(cm.RootPath(), collection, channel, field, id)
		data := stats.SerializeGlobalMap()
		if err := retry.Do(ctx, func() error { return cm.Write(ctx, key, data) }, writeOpts...); err != nil {
			return nil, merr.Wrapf(err, "write import Global stats %s", key)
		}
		deltas = append(deltas, &datapb.GlobalStatsDelta{FieldId: field, Format: target.GetFormat(), FileIds: []int64{id}})
	}
	return deltas, nil
}

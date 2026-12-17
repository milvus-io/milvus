package compactor

import (
	"context"
	"io"
	"strings"

	"github.com/apache/arrow/go/v17/arrow/array"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/metastore/kv/binlog"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagecommon"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/materializedview"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// readBackfillRecords checks physical input counts before filtering. Some
// readers can reach EOF without reporting a missing or truncated object.
func readBackfillRecords(ctx context.Context, reader storage.RecordReader, expected int64, consume func(storage.Record) error) error {
	defer reader.Close()
	var rows int64
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		rec, err := reader.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		rows += int64(rec.Len())
		if err := consume(rec); err != nil {
			return err
		}
	}
	// Old delta metadata can omit the count. Every physical log must still
	// yield data. Zero-entry manifest markers have no file and never get here.
	if rows == 0 || (expected != 0 && rows != expected) {
		return merr.WrapErrDataIntegrityMsg("backfill read %d rows, expected %d", rows, expected)
	}
	return nil
}

func (t *materializedViewBackfillTask) openBase(base *datapb.CompactionSegmentBinlogs, schema *schemapb.CollectionSchema) (storage.RecordReader, error) {
	// Binlog decompression and packed column ordering mutate the descriptor.
	segment := proto.CloneOf(base)
	if segment.StorageVersion == storagecommon.StorageV1LegacyAlias {
		segment.StorageVersion = storage.StorageV1
	}
	if segment.Manifest == "" {
		if len(segment.FieldBinlogs) == 0 {
			return nil, merr.WrapErrDataIntegrityMsg("no insert logs for backfill base %d", segment.SegmentID)
		}
		if err := checkBackfillLogs(segment, storage.InsertBinlog, segment.FieldBinlogs); err != nil {
			return nil, err
		}
	}
	opts := []storage.RwOption{
		storage.WithCollectionID(segment.CollectionID), storage.WithVersion(segment.StorageVersion),
		storage.WithStorageConfig(t.GetStorageConfig()), storage.WithDownloader(t.binlogIO.Download),
	}
	if segment.StorageVersion != storage.StorageV1 {
		plugin, err := hookutil.GetCollectionPluginContext(schema.GetProperties(), segment.CollectionID)
		if err != nil {
			return nil, err
		}
		opts = append(opts, storage.WithPluginContext(plugin))
	}
	if len(compaction.GetTEXTFieldIDsFromSchema(schema)) > 0 {
		opts = append(opts, storage.WithResolveTextLob())
	}
	reader, _, err := newCompactionSegmentRecordReader(t.ctx, segment, schema, t.GetStorageConfig(), opts...)
	return reader, err
}

// A frozen full path may use a legacy storage root. Its segment suffix must
// still identify the same collection, partition, segment and log.
func checkBackfillLogs(s *datapb.CompactionSegmentBinlogs, kind storage.BinlogType, groups []*datapb.FieldBinlog) error {
	for _, group := range groups {
		if len(group.GetBinlogs()) == 0 || (kind == storage.InsertBinlog && len(group.Binlogs) != len(groups[0].Binlogs)) {
			return merr.WrapErrDataIntegrityMsg("incomplete backfill logs for segment %d", s.SegmentID)
		}
		for _, log := range group.Binlogs {
			id := log.GetLogID()
			if log.GetLogPath() != "" {
				actual, err := binlog.GetLogIDFromBingLogPath(log.LogPath)
				if err != nil {
					return err
				}
				suffix, err := binlog.BuildLogPathWithRootPath("", kind, s.CollectionID, s.PartitionID, s.SegmentID, group.FieldID, actual)
				if err != nil {
					return err
				}
				if (id != 0 && id != actual) || !strings.HasSuffix("/"+log.LogPath, "/"+suffix) {
					return merr.WrapErrDataIntegrityMsg("mismatched backfill log for segment %d", s.SegmentID)
				}
				id = actual
			}
			if id <= 0 {
				return merr.WrapErrDataIntegrityMsg("missing log ID for backfill segment %d", s.SegmentID)
			}
		}
	}
	return nil
}

func (t *materializedViewBackfillTask) loadDeletes(p *materializedview.HistoryProjector) error {
	pk, err := typeutil.GetPrimaryFieldSchema(p.SourceSchema())
	if err != nil {
		return err
	}
	for _, s := range t.plan.SegmentBinlogs {
		if err := t.ctx.Err(); err != nil {
			return err
		}
		logs, err := t.deltaLogs(s)
		if err != nil {
			return merr.Wrapf(err, "resolve deletes for segment %d", s.SegmentID)
		}
		// Attached deltas already belong to the frozen base. Only standalone
		// L0s replay a suffix, with their own import commit time if present.
		var after, commit uint64
		version := storage.StorageV1
		if s.Manifest != "" {
			version = storage.StorageV3
		}
		if s.Level == datapb.SegmentLevel_L0 {
			after, commit = t.plan.MaterializedViewBackfill.TransformStartAfterTimetick, s.CommitTimestamp
		}
		hasFile := false
		for _, group := range logs {
			for _, log := range group.Binlogs {
				if s.Manifest != "" && log.EntriesNum == 0 {
					continue
				}
				hasFile = true
				reader, err := storage.NewDeltalogReader(t.ctx, pk.DataType, []string{log.LogPath},
					storage.WithVersion(version), storage.WithDownloader(t.binlogIO.Download), storage.WithStorageConfig(t.GetStorageConfig()))
				if err != nil {
					return err
				}
				err = readBackfillRecords(t.ctx, reader, log.EntriesNum, func(rec storage.Record) error {
					return applyBackfillDeletes(p, rec, after, commit)
				})
				if err != nil {
					return merr.Wrapf(err, "read deletes for segment %d", s.SegmentID)
				}
			}
		}
		if !hasFile && s.Level == datapb.SegmentLevel_L0 {
			return merr.WrapErrDataIntegrityMsg("missing delta logs for L0 segment %d", s.SegmentID)
		}
	}
	return nil
}

func (t *materializedViewBackfillTask) deltaLogs(s *datapb.CompactionSegmentBinlogs) ([]*datapb.FieldBinlog, error) {
	if err := storagecommon.ValidateSegmentStorageVersion(s.SegmentID, s.StorageVersion); err != nil {
		return nil, err
	}
	if s.StorageVersion == storage.StorageV3 || s.Manifest != "" {
		base, version, err := packed.UnmarshalManifestPath(s.Manifest)
		suffix := storage.SegmentManifestBasePath("", s.CollectionID, s.PartitionID, s.SegmentID)
		if err != nil || version <= packed.ManifestEarliest || s.StorageVersion != storage.StorageV3 || !strings.HasSuffix("/"+base, "/"+suffix) {
			return nil, merr.WrapErrDataIntegrityMsg("invalid frozen manifest for segment %d", s.SegmentID)
		}
		return packed.GetDeltaLogsFromManifestWithExtfs(s.Manifest, t.GetStorageConfig(), packed.ExternalSpecContext{})
	}
	if err := checkBackfillLogs(s, storage.DeleteBinlog, s.Deltalogs); err != nil {
		return nil, err
	}
	logs := make([]*datapb.FieldBinlog, len(s.Deltalogs))
	for i, group := range s.Deltalogs {
		logs[i] = proto.CloneOf(group)
	}
	err := binlog.DecompressBinLogWithRootPath(t.GetStorageConfig().GetRootPath(), storage.DeleteBinlog, s.CollectionID, s.PartitionID, s.SegmentID, logs)
	return logs, err
}

func applyBackfillDeletes(p *materializedview.HistoryProjector, rec storage.Record, after, commit uint64) error {
	keys, present := storage.TryRecordColumn(rec, 0)
	col, _ := storage.TryRecordColumn(rec, 1)
	times, ok := col.(*array.Int64)
	if !present || !ok || keys.Len() != rec.Len() || times.Len() != rec.Len() || keys.NullN() != 0 || times.NullN() != 0 {
		return merr.WrapErrDataIntegrityMsg("invalid backfill delete columns")
	}
	for i := 0; i < rec.Len(); i++ {
		ts := commit
		if ts == 0 {
			if times.Value(i) <= 0 {
				return merr.WrapErrDataIntegrityMsg("invalid backfill delete timestamp")
			}
			ts = uint64(times.Value(i))
		}
		if ts <= after {
			continue
		}
		var key storage.PrimaryKey
		switch column := keys.(type) {
		case *array.Int64:
			key = storage.NewInt64PrimaryKey(column.Value(i))
		case *array.String:
			// The projector retains the key after this Arrow batch is released.
			key = storage.NewVarCharPrimaryKey(strings.Clone(column.Value(i)))
		default:
			return merr.WrapErrDataIntegrityMsg("unexpected backfill delete key type %s", keys.DataType())
		}
		if err := p.AddDelete(key, ts); err != nil {
			return err
		}
	}
	return nil
}

// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package segmentload

import (
	"cmp"
	"context"
	"fmt"
	"io"
	"slices"
	"strings"

	"github.com/apache/arrow/go/v17/arrow/array"
	"go.opentelemetry.io/otel"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storage/deltacodec"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/internal/util/segcore/loadresource"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// loadDeltalogs applies historical deletes and typed updates under the caller’s resource reservation.
func (loader *Loader) loadDeltalogs(ctx context.Context, segment *segments.LocalSegment, loadInfo *querypb.SegmentLoadInfo, watermark uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	deltaLogs := loadInfo.GetDeltalogs()
	ctx, sp := otel.Tracer(typeutil.QueryNodeRole).Start(ctx, fmt.Sprintf("LoadDeltalogs-%d", segment.ID()))
	defer sp.End()
	mlog.Debug(ctx, "loading delta...")

	var rowNums int64
	// The watermark and row count below apply only to DELETEs. Older
	// UPDATEs can still affect historical reads or entirely different PKs.
	var updateFiles []*datapb.Binlog
	var deletePaths []string
	for _, group := range deltaLogs {
		for _, file := range group.GetBinlogs() {
			if file.GetUpdateKeys() != 0 {
				updateFiles = append(updateFiles, file)
			} else if loadresource.DeltaLogPending(file, watermark) {
				rowNums += file.GetEntriesNum()
				if path := file.GetLogPath(); path != "" {
					deletePaths = append(deletePaths, path)
				}
			}
		}
	}

	metadata := segment.DeltaStorage()
	schema := metadata.Schema
	deltaData, err := storage.NewDeltaDataWithPkType(rowNums, metadata.PrimaryKeyType)
	if err != nil {
		return err
	}

	// Decoded rows own their PK lists and assignments. Check every file
	// before applying updates, including the reader's final count checks.
	var updates []deltacodec.Row
	scope := deltacodec.Layout{
		CollectionID: segment.Collection(), PartitionID: loadInfo.GetPartitionID(),
		VChannel: loadInfo.GetInsertChannel(), PKType: metadata.PrimaryKeyType,
	}
	var projection *deltacodec.FieldProjection
	collectUpdates := func(batch storage.MutationDelta) error {
		updates = append(updates, batch.Rows...)
		return nil
	}

	readDeltaRecords := func(reader storage.RecordReader) error {
		for {
			if err := ctx.Err(); err != nil {
				return err
			}
			dl, err := reader.Next()
			if err != nil {
				if err == io.EOF {
					break
				}
				return err
			}

			for i := 0; i < dl.Len(); i++ {
				var pk storage.PrimaryKey
				switch metadata.PrimaryKeyType {
				case schemapb.DataType_Int64:
					pk = storage.NewInt64PrimaryKey(dl.Column(0).(*array.Int64).Value(i))
				case schemapb.DataType_VarChar:
					pk = storage.NewVarCharPrimaryKey(dl.Column(0).(*array.String).Value(i))
				}
				ts := typeutil.Timestamp(dl.Column(1).(*array.Int64).Value(i))
				err = deltaData.Append(pk, ts)
				if err != nil {
					return err
				}
			}
		}
		return nil
	}

	if metadata.External && !metadata.MilvusTable {
		mlog.Info(context.TODO(), "skip loading delta logs for non-milvus-table external collection")
		return nil
	}
	isMilvusTableRealPK := metadata.MilvusTableRealPK
	useExplicitDeltalogs := isMilvusTableRealPK && len(deltaLogs) > 0
	readPaths := func(paths []string, opts ...storage.RwOption) error {
		if err := ctx.Err(); err != nil || len(paths) == 0 {
			return err
		}
		reader, err := storage.NewDeltalogReader(ctx, metadata.PrimaryKeyType, paths, opts...)
		if err != nil {
			return err
		}
		defer reader.Close()
		return readDeltaRecords(reader)
	}

	// Manifest-backed delta loading is shared by the parent segment and by
	// compact-to child manifests carried as a load-time overlay.
	readManifestDeltas := func(manifestPath string) error {
		// Manifest lookups do not accept a context. Stop between lookups.
		if err := ctx.Err(); err != nil {
			return err
		}
		if isMilvusTableRealPK {
			// Real-PK milvus-table manifests keep source deltalogs. Target-owned
			// deltalogs are only valid for virtual-PK translation.
			extfs := packed.ExternalSpecContext{
				CollectionID: segment.Collection(),
				Source:       metadata.Source,
				Spec:         metadata.Spec,
			}
			sourceDeltalogs, err := packed.GetDeltaLogsFromManifestWithExtfs(
				manifestPath,
				packed.CreateStorageConfig(),
				extfs,
				common.TalonStageManifest,
			)
			if err != nil {
				return err
			}
			if err := validateMilvusTableRealPKDeltalogPaths(manifestPath, milvusTableDeltalogPaths(sourceDeltalogs)); err != nil {
				return err
			}
			if len(sourceDeltalogs) > 0 {
				storageV3Paths := make([]string, 0)
				legacyPaths := make([]string, 0)
				// Manifest files are resolved separately, after admission.
				sourceWatermark := segment.LastDeltaTimestamp()
				for _, deltalog := range sourceDeltalogs {
					for _, binlog := range deltalog.GetBinlogs() {
						if !loadresource.DeltaLogPending(binlog, sourceWatermark) {
							continue
						}
						if packed.IsMilvusTableStorageV3DeltalogPath(binlog.GetLogPath()) {
							storageV3Paths = append(storageV3Paths, binlog.GetLogPath())
						} else {
							legacyPaths = append(legacyPaths, binlog.GetLogPath())
						}
					}
				}
				if len(storageV3Paths) > 0 {
					if err := readPaths(
						storageV3Paths,
						storage.WithVersion(storage.StorageV3),
						storage.WithStorageConfig(packed.CreateStorageConfig()),
						storage.WithExternalReaderContext(extfs),
					); err != nil {
						return err
					}
				}
				if len(legacyPaths) > 0 {
					if err := readPaths(
						legacyPaths,
						storage.WithVersion(storage.StorageV1),
						storage.WithDownloader(func(ctx context.Context, paths []string) ([][]byte, error) {
							return readExternalFiles(ctx, packed.CreateStorageConfig(), extfs, paths)
						}),
					); err != nil {
						return err
					}
				}
			}
		} else {
			// Preserve the per-file row counts, including on a cached manifest.
			cfg := packed.CreateStorageConfig()
			var groups []*datapb.FieldBinlog
			if manifest := packed.LoadManifestFromContext(ctx, manifestPath); manifest != nil {
				groups = manifest.DeltaLogs()
			} else {
				var err error
				groups, err = packed.GetDeltaLogsFromManifestWithExtfs(manifestPath, cfg, packed.ExternalSpecContext{}, common.TalonStageManifest)
				if err != nil {
					return err
				}
			}
			if len(groups) == 0 {
				return nil
			}
			plugin, err := hookutil.GetCollectionPluginContext(schema.GetProperties(), segment.Collection())
			if err != nil {
				return err
			}
			readFile := func(file *datapb.Binlog) (err error) {
				if err := ctx.Err(); err != nil {
					return err
				}
				r, err := packed.NewPackedReader([]string{file.GetLogPath()}, nil, packed.DefaultReadBufferSize, cfg, plugin)
				if err != nil {
					return err
				}
				defer func() {
					if closeErr := r.Close(); err == nil {
						err = closeErr
					}
				}()
				if _, update := r.Schema().Metadata().GetValue("delta_format_version"); update {
					if projection == nil {
						projection = deltacodec.NewFieldProjection(schema)
					}
					return storage.VisitManifestMutationDelta(ctx, r, file, scope, projection, collectUpdates)
				}
				reader, err := storage.NewManifestDeleteReader(r, file, metadata.PrimaryKeyType)
				if err != nil {
					return err
				}
				return readDeltaRecords(reader)
			}
			for _, group := range groups {
				for _, file := range group.GetBinlogs() {
					if file.GetEntriesNum() == 0 {
						continue // Zero-entry markers have no file.
					}
					if err := readFile(file); err != nil {
						return merr.Wrapf(err, "reading manifest delta %s", file.GetLogPath())
					}
				}
			}
		}
		return ctx.Err()
	}

	if manifestPath := loadInfo.GetManifestPath(); manifestPath != "" && !useExplicitDeltalogs {
		if err := readManifestDeltas(manifestPath); err != nil {
			return err
		}
	} else {
		// Typed UPDATE files use the packed format even on a legacy parent.
		if len(updateFiles) > 0 {
			cfg := packed.CreateStorageConfig()
			plugin, err := hookutil.GetCollectionPluginContext(schema.GetProperties(), segment.Collection())
			if err != nil {
				return err
			}
			for _, file := range updateFiles {
				if file.GetUpdateKeys() < 0 || file.GetLogPath() == "" {
					return merr.WrapErrDataIntegrityMsg("invalid UPDATE delta %d", file.GetLogID())
				}
				err := storage.ReadMutationDelta(ctx, file, scope, schema, cfg, plugin, collectUpdates)
				if err != nil {
					return merr.Wrapf(err, "reading segment %d UPDATE delta %d", segment.ID(), file.GetLogID())
				}
			}
		}
		if err := readPaths(deletePaths,
			storage.WithDownloader(func(ctx context.Context, paths []string) ([][]byte, error) {
				return loader.cm.MultiRead(ctx, paths)
			}),
		); err != nil {
			return err
		}
	}

	// Load all DELETEs before resolving UPDATE targets at their respective timestamps.
	for _, manifestPath := range loadInfo.GetChildManifestPaths() {
		if err := readManifestDeltas(manifestPath); err != nil {
			return err
		}
	}

	if err := segment.LoadDeltaData(ctx, deltaData); err != nil {
		return err
	}
	if len(updates) > 0 {
		if err := replaySealedUpdates(ctx, segment, updates, loadInfo.GetCommitTimestamp()); err != nil {
			return err
		}
	}

	if rows := deltaData.DeleteRowCount(); rows > 0 {
		mlog.Info(ctx, "load deleted record done",
			mlog.FieldCollectionID(segment.Collection()),
			mlog.FieldPartitionID(segment.Partition()),
			mlog.FieldSegmentID(segment.ID()),
			mlog.Int64("rowNum", rows),
			mlog.String("segmentType", segment.Type().String()))
	}
	return nil
}

// Parent and child files can overlap. Keep the ordered append path and let
// UpdatesRecord deduplicate equal (field, offset, TS) across files and live replay.
func replaySealedUpdates(ctx context.Context, segment *segments.LocalSegment, updates []deltacodec.Row, commitTS uint64) error {
	if segment.Type() != segments.SegmentTypeSealed {
		return merr.WrapErrServiceInternalMsg("historical UPDATE requires a sealed segment")
	}
	slices.SortStableFunc(updates, func(a, b deltacodec.Row) int { return cmp.Compare(a.TimeTick, b.TimeTick) })
	for _, row := range updates {
		// Imported rows only become eligible strictly after their commit TS.
		if row.TimeTick <= commitTS {
			continue
		}
		body := &messagespb.UpdateMessageBody{PrimaryKeys: row.PrimaryKeys, Assignments: row.Assignments}
		if err := segment.ApplyUpdates(ctx, row.TimeTick, body); err != nil {
			return merr.Wrapf(err, "applying segment %d UPDATE at %d", segment.ID(), row.TimeTick)
		}
	}
	return nil
}

func milvusTableDeltalogPaths(deltaLogs []*datapb.FieldBinlog) []string {
	paths := make([]string, 0)
	for _, deltaLog := range deltaLogs {
		for _, binlog := range deltaLog.GetBinlogs() {
			if binlog.GetLogPath() != "" {
				paths = append(paths, binlog.GetLogPath())
			}
		}
	}
	return paths
}

// validateMilvusTableRealPKDeltalogPaths rejects target-owned deltalogs from a
// real-PK milvus-table manifest. Real-PK load may consume source StorageV3
// deltas and legacy snapshot L0 deltas; target-owned deltas are reserved for
// virtual-PK translation.
func validateMilvusTableRealPKDeltalogPaths(manifestPath string, deltaPaths []string) error {
	basePath, _, err := packed.UnmarshalManifestPath(manifestPath)
	if err != nil {
		return merr.WrapErrServiceInternalErr(err, "parse milvus-table manifest path")
	}
	targetDeltaPrefix := strings.TrimRight(basePath, "/") + "/_delta/"
	for _, deltaPath := range deltaPaths {
		if deltaPath == "" {
			continue
		}
		if strings.HasPrefix(deltaPath, targetDeltaPrefix) {
			return merr.WrapErrServiceInternalMsg("milvus-table real-PK manifest must not contain target-owned deltalog %s", deltaPath)
		}
		if err := packed.ValidateMilvusTableSourceDeltalogPath(deltaPath); err != nil {
			return err
		}
	}
	return nil
}

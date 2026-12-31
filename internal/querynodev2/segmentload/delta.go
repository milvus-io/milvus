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
	"context"
	"fmt"
	"io"
	"math"
	"strings"

	"github.com/apache/arrow/go/v17/arrow/array"
	"go.opentelemetry.io/otel"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/segcore/loadresource"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// loadDeltalogs applies historical deletes under the caller’s resource reservation.
func (loader *Loader) loadDeltalogs(ctx context.Context, segment *segments.LocalSegment, loadInfo *querypb.SegmentLoadInfo, watermark uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	deltaLogs := loadInfo.GetDeltalogs()
	ctx, sp := otel.Tracer(typeutil.QueryNodeRole).Start(ctx, fmt.Sprintf("LoadDeltalogs-%d", segment.ID()))
	defer sp.End()
	mlog.Debug(ctx, "loading delta...")

	var rowNums int64
	for _, group := range deltaLogs {
		for _, log := range group.GetBinlogs() {
			if loadresource.DeltaLogPending(log, watermark) {
				n := log.GetEntriesNum()
				if n < 0 || n > math.MaxInt64-rowNums {
					return merr.WrapErrDataIntegrityMsg("invalid deltalog entry count %d", n)
				}
				rowNums += n
			}
		}
	}

	metadata := segment.DeltaStorage()
	deltaData, err := storage.NewDeltaDataWithPkType(rowNums, metadata.PrimaryKeyType)
	if err != nil {
		return err
	}

	readDeltaRecords := func(reader storage.RecordReader) (err error) {
		defer func() {
			if closeErr := reader.Close(); err == nil {
				err = closeErr
			}
		}()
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
	// Pathless V3 summaries still require resolving the owning manifest.
	useExplicitDeltalogs := isMilvusTableRealPK && len(deltaLogs) > 0 &&
		(loadInfo.GetManifestPath() == "" || len(milvusTableDeltalogPaths(deltaLogs)) > 0)
	readPaths := func(paths []string, opts ...storage.RwOption) error {
		if err := ctx.Err(); err != nil || len(paths) == 0 {
			return err
		}
		reader, err := storage.NewDeltalogReader(ctx, metadata.PrimaryKeyType, paths, opts...)
		if err != nil {
			return err
		}
		return readDeltaRecords(reader)
	}

	// A real-PK table can carry the same source references on the load
	// request or in a manifest. In either case use the source filesystem.
	readSourceDeltas := func(manifestPath string, fields []*datapb.FieldBinlog, mark uint64) error {
		cfg := packed.CreateStorageConfig()
		extfs := packed.ExternalSpecContext{CollectionID: segment.Collection(), Source: metadata.Source, Spec: metadata.Spec}
		if fields == nil {
			var err error
			fields, err = packed.GetDeltaLogsFromManifestWithExtfs(manifestPath, cfg, extfs, common.TalonStageManifest)
			if err != nil {
				return err
			}
			mark = segment.LastDeltaTimestamp()
		}
		if err := validateMilvusTableRealPKDeltalogPaths(manifestPath, milvusTableDeltalogPaths(fields)); err != nil {
			return err
		}
		var native []string
		var overlays []*datapb.Binlog
		for _, field := range fields {
			for _, file := range field.GetBinlogs() {
				if !loadresource.DeltaLogPending(file, mark) {
					continue
				}
				if file.GetLogPath() == "" {
					if file.GetEntriesNum() > 0 {
						return merr.WrapErrDataIntegrityMsg("missing milvus-table source deltalog path")
					}
					continue
				}
				if packed.IsMilvusTableStorageV3DeltalogPath(file.GetLogPath()) {
					native = append(native, file.GetLogPath())
				} else {
					overlays = append(overlays, file)
				}
			}
		}
		if err := readPaths(native, storage.WithVersion(storage.StorageV3),
			storage.WithStorageConfig(cfg), storage.WithExternalReaderContext(extfs)); err != nil {
			return err
		}
		for _, file := range overlays {
			reader, err := storage.NewL0DeltalogReader(ctx, metadata.PrimaryKeyType, file.GetLogPath(),
				storage.WithDeltalogEntries(file.GetEntriesNum()), storage.WithExternalDeltalogSource(cfg, extfs))
			if err != nil {
				return err
			}
			if err := readDeltaRecords(reader); err != nil {
				return err
			}
		}
		return ctx.Err()
	}

	// Child manifests carry a load-time delete overlay for the same segment.
	readManifestDeltas := func(manifestPath string) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if isMilvusTableRealPK {
			return readSourceDeltas(manifestPath, nil, 0)
		}
		// V3: delta data lives in manifest.
		var paths []string
		if manifest := packed.LoadManifestFromContext(ctx, manifestPath); manifest != nil {
			paths = manifest.DeltaPaths()
		} else {
			var err error
			paths, err = packed.GetDeltaLogPathsFromManifest(manifestPath, packed.CreateStorageConfig(), common.TalonStageManifest)
			if err != nil {
				return err
			}
		}
		if err := readPaths(paths,
			storage.WithStorageConfig(packed.CreateStorageConfig()),
			storage.WithVersion(storage.StorageV3),
		); err != nil {
			return err
		}
		return ctx.Err()
	}

	if useExplicitDeltalogs {
		if err := readSourceDeltas(loadInfo.GetManifestPath(), deltaLogs, watermark); err != nil {
			return err
		}
	} else if manifestPath := loadInfo.GetManifestPath(); manifestPath != "" {
		if err := readManifestDeltas(manifestPath); err != nil {
			return err
		}
	} else {
		// V1: delta data referenced by Deltalogs entries
		paths := make([]string, 0)
		for _, deltalog := range deltaLogs {
			for _, binlog := range deltalog.GetBinlogs() {
				if !loadresource.DeltaLogPending(binlog, watermark) {
					continue
				}
				if p := binlog.GetLogPath(); p != "" {
					paths = append(paths, p)
				}
			}
		}
		if err := readPaths(paths,
			storage.WithDownloader(func(ctx context.Context, paths []string) ([][]byte, error) {
				return loader.cm.MultiRead(ctx, paths)
			}),
		); err != nil {
			return err
		}
	}

	// Child manifests are loaded after the parent delete source so all delete
	// records are folded into the same DeltaData before segcore sees the segment.
	for _, manifestPath := range loadInfo.GetChildManifestPaths() {
		if err := readManifestDeltas(manifestPath); err != nil {
			return err
		}
	}

	if err := segment.LoadDeltaData(ctx, deltaData); err != nil {
		return err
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
// deltas and explicit snapshot L0 files. Target-owned deltas are reserved for
// virtual-PK translation.
func validateMilvusTableRealPKDeltalogPaths(manifestPath string, deltaPaths []string) error {
	var targetDeltaPrefix string
	if manifestPath != "" {
		basePath, _, err := packed.UnmarshalManifestPath(manifestPath)
		if err != nil {
			return merr.Wrap(err, "parse milvus-table manifest path")
		}
		targetDeltaPrefix = strings.TrimRight(basePath, "/") + "/_delta/"
	}
	for _, deltaPath := range deltaPaths {
		if deltaPath == "" {
			continue
		}
		if targetDeltaPrefix != "" && strings.HasPrefix(deltaPath, targetDeltaPrefix) {
			return merr.WrapErrServiceInternalMsg("milvus-table real-PK manifest must not contain target-owned deltalog %s", deltaPath)
		}
		if err := packed.ValidateMilvusTableSourceDeltalogPath(deltaPath); err != nil {
			return err
		}
	}
	return nil
}

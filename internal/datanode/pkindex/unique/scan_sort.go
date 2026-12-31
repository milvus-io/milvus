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

package unique

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/compaction"
	pkcompaction "github.com/milvus-io/milvus/internal/datanode/pkindex/compaction"
	"github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/pkindex/codec"
	"github.com/milvus-io/milvus/internal/pkindex/sst"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/pkindexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func validateScanSortRequest(req *pkindexpb.PKScanSortRequest) error {
	if req == nil {
		return merr.WrapErrServiceInternalMsg("nil PKScanSortRequest")
	}
	if req.GetTaskId() <= 0 ||
		req.GetRunId() < 0 ||
		req.GetJobId() <= 0 ||
		req.GetCollectionId() <= 0 ||
		req.GetVchannel() == "" ||
		req.GetSchema() == nil ||
		len(req.GetSegments()) == 0 ||
		req.GetStagingSstBasePath() == "" ||
		req.GetOutputSstId() <= 0 ||
		req.GetStorageConfig() == nil ||
		req.GetCipherContext().GetEzId() < 0 {
		return merr.WrapErrServiceInternalMsg(
			"invalid PKScanSortRequest: taskID=%d runID=%d jobID=%d collID=%d vchannel=%q segs=%d basePath=%q outSST=%d ezID=%d",
			req.GetTaskId(), req.GetRunId(), req.GetJobId(), req.GetCollectionId(),
			req.GetVchannel(), len(req.GetSegments()), req.GetStagingSstBasePath(),
			req.GetOutputSstId(), req.GetCipherContext().GetEzId(),
		)
	}
	switch req.GetMode() {
	case pkindexpb.PKJobMode_PK_JOB_MODE_BACKFILL:
	case pkindexpb.PKJobMode_PK_JOB_MODE_DEDUP:
		return merr.Wrapf(merr.ErrServiceUnimplemented, "PKScanSort dedup mode is not implemented")
	default:
		return merr.WrapErrServiceInternalMsg("invalid PKScanSort mode %v", req.GetMode())
	}
	pkField, err := typeutil.GetPrimaryFieldSchema(req.GetSchema())
	if err != nil {
		return merr.WrapErrServiceInternalErr(err, "missing primary key field in PKScanSort schema")
	}
	if pkField.GetDataType() != schemapb.DataType_Int64 && pkField.GetDataType() != schemapb.DataType_VarChar {
		return merr.WrapErrOperationNotSupportedMsg("unsupported primary key type %v for PKScanSort", pkField.GetDataType())
	}
	for _, seg := range req.GetSegments() {
		if seg == nil {
			return merr.WrapErrServiceInternalMsg("nil segment input in PKScanSortRequest")
		}
		if seg.GetManifestPath() == "" {
			return merr.WrapErrOperationNotSupportedMsg("segment %d missing StorageV3 manifest_path", seg.GetSegmentId())
		}
	}
	return nil
}

type scanKVEntry struct {
	key []byte
	val []byte
}

func runScanSort(
	ctx context.Context,
	req *pkindexpb.PKScanSortRequest,
	dir string,
	sortBudget int64,
	store Store,
	cm storage.ChunkManager,
	processed *atomic.Int64,
) (*pkindexpb.PKScanSortResult, error) {
	pkField, err := typeutil.GetPrimaryFieldSchema(req.GetSchema())
	if err != nil {
		return nil, merr.WrapErrServiceInternalErr(err, "missing primary key field in PKScanSort schema")
	}
	pkType := pkField.GetDataType()
	projectedSchema, neededFields := projectScanSchema(req.GetSchema(), pkField)

	cPluginCtx, err := resolveCPluginContext(req.GetCipherContext(), req.GetCollectionId())
	if err != nil {
		return nil, err
	}

	// Load VChannel L0 deletes partitioned by partitionID (-1 = all partitions).
	l0ByPartition, err := loadL0DeletesByPartition(ctx, req, pkType, cPluginCtx, cm)
	if err != nil {
		return nil, err
	}

	runsDir := filepath.Join(dir, "runs")
	outDir := filepath.Join(dir, "out")
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return nil, pkindex.MarkIO(err, "create scan sort output dir %s", outDir)
	}
	defer func() { _ = os.RemoveAll(runsDir) }()

	liveRowsPerSeg := make(map[int64]int64, len(req.GetSegments()))
	var (
		totalLiveRows int64
		memBuf        []scanKVEntry
		memBytes      int64
		runPaths      []string
		runSeq        int64 = 1
	)

	spillMemBuf := func() error {
		if len(memBuf) == 0 {
			return nil
		}
		if err := sortAndCheckDuplicates(memBuf, req.GetCollectionId(), req.GetVchannel()); err != nil {
			return err
		}
		if err := os.MkdirAll(runsDir, 0o755); err != nil {
			return pkindex.MarkIO(err, "create scan sort runs dir %s", runsDir)
		}
		w, err := sst.NewWriter(runsDir, sst.ID(runSeq))
		if err != nil {
			return err
		}
		for _, e := range memBuf {
			if err := w.Add(e.key, e.val); err != nil {
				w.Abort()
				return err
			}
		}
		if _, err := w.Close(); err != nil {
			return err
		}
		runPaths = append(runPaths, filepath.Join(runsDir, sst.FileName(sst.ID(runSeq))))
		runSeq++
		memBuf = memBuf[:0]
		memBytes = 0
		return nil
	}

	cutTs := req.GetCutTimestamp()
	now := time.Now()
	for _, seg := range req.GetSegments() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		liveRowsPerSeg[seg.GetSegmentId()] = 0

		segDeletes, err := loadSegmentEffectiveDeletes(ctx, seg, req.GetStorageConfig(), pkType, cPluginCtx, cutTs, l0ByPartition)
		if err != nil {
			return nil, err
		}
		// Backfill disables TTL filtering (PR 1 WithDisableTTLFilter(true)) so
		// expired-TTL rows still present in segments are never silently skipped.
		entityFilter := compaction.NewEntityFilter(
			segDeletes,
			0,
			now,
			seg.GetCommitTimestamp(),
			compaction.WithDisableTTLFilter(true),
		)

		partVal := codec.EncodePKEntry(codec.PKEntry{PartitionID: seg.GetPartitionId()})

		if err := scanOneSegment(
			ctx,
			seg,
			req.GetCollectionId(),
			projectedSchema,
			neededFields,
			pkField.GetFieldID(),
			pkType,
			cutTs,
			req.GetStorageConfig(),
			cPluginCtx,
			entityFilter,
			func(encodedPK []byte) error {
				liveRowsPerSeg[seg.GetSegmentId()]++
				totalLiveRows++
				if processed != nil {
					processed.Add(1)
				}
				memBuf = append(memBuf, scanKVEntry{key: encodedPK, val: partVal})
				memBytes += int64(len(encodedPK)) + 32
				if sortBudget > 0 && memBytes >= sortBudget {
					return spillMemBuf()
				}
				return nil
			},
		); err != nil {
			return nil, err
		}
	}

	if totalLiveRows == 0 {
		return &pkindexpb.PKScanSortResult{
			Status:           merr.Success(),
			EntriesProcessed: 0,
			CoarseSst:        nil,
			LiveRowsPerSeg:   liveRowsPerSeg,
		}, nil
	}

	anchorCfg := sst.AnchorConfig{
		Enabled:     true,
		Truncator:   sst.DefaultBackfillTruncator,
		SampleBytes: req.GetAnchorSampleBytes(),
		MaxBytes:    req.GetAnchorMaxBytes(),
	}
	w, err := sst.NewWriter(outDir, sst.ID(req.GetOutputSstId()), sst.WithAnchorCollector(anchorCfg))
	if err != nil {
		return nil, err
	}

	var info sst.Info
	if len(runPaths) == 0 {
		if err := sortAndCheckDuplicates(memBuf, req.GetCollectionId(), req.GetVchannel()); err != nil {
			w.Abort()
			return nil, err
		}
		for _, e := range memBuf {
			if err := w.Add(e.key, e.val); err != nil {
				w.Abort()
				return nil, err
			}
		}
		info, err = w.Close()
		if err != nil {
			return nil, err
		}
	} else {
		if len(memBuf) > 0 {
			if err := spillMemBuf(); err != nil {
				w.Abort()
				return nil, err
			}
		}
		info, err = mergeSpillRuns(ctx, runPaths, w)
		if err != nil {
			return nil, err
		}
		_ = os.RemoveAll(runsDir)
	}

	scopedStore := pkindex.ScopeStore(store, pkindex.CipherScope{
		EzID:         req.GetCipherContext().GetEzId(),
		CollectionID: req.GetCollectionId(),
	})
	localPath := filepath.Join(outDir, sst.FileName(sst.ID(req.GetOutputSstId())))
	remoteKey := pkindex.SSTKey(req.GetStagingSstBasePath(), req.GetOutputSstId())
	if err := scopedStore.UploadFile(ctx, remoteKey, localPath); err != nil {
		return nil, errors.Wrapf(err, "upload coarse sst %d", req.GetOutputSstId())
	}

	return &pkindexpb.PKScanSortResult{
		Status:           merr.Success(),
		EntriesProcessed: totalLiveRows,
		CoarseSst:        sstInfoToRef(info, 0),
		LiveRowsPerSeg:   liveRowsPerSeg,
	}, nil
}

func resolveCPluginContext(cipherCtx *pkindexpb.CipherContext, collectionID int64) (*indexcgopb.StoragePluginContext, error) {
	if cipherCtx == nil {
		return nil, nil
	}
	cPluginCtx, err := hookutil.GetCPluginContext(cipherCtx.GetPluginContext(), collectionID)
	if err != nil {
		return nil, merr.WrapErrServiceInternalErr(err, "decode storage plugin context")
	}
	if cipherCtx.GetEzId() > 0 && cPluginCtx == nil {
		return nil, merr.WrapErrServiceUnavailableMsg("missing %s in cipher plugin context for ez %d", hookutil.CipherConfigUnsafeEZK, cipherCtx.GetEzId())
	}
	return cPluginCtx, nil
}

func projectScanSchema(schema *schemapb.CollectionSchema, pkField *schemapb.FieldSchema) (*schemapb.CollectionSchema, typeutil.Set[int64]) {
	needed := typeutil.NewSet[int64](common.RowIDField, common.TimeStampField, pkField.GetFieldID())
	projected := proto.Clone(schema).(*schemapb.CollectionSchema)
	projected.StructArrayFields = nil
	projected.Functions = nil

	fields := make([]*schemapb.FieldSchema, 0, 3)
	seen := make(map[int64]struct{}, 3)
	for _, f := range projected.GetFields() {
		if needed.Contain(f.GetFieldID()) {
			if _, dup := seen[f.GetFieldID()]; !dup {
				fields = append(fields, f)
				seen[f.GetFieldID()] = struct{}{}
			}
		}
	}
	if _, ok := seen[common.RowIDField]; !ok {
		fields = append(fields, &schemapb.FieldSchema{
			FieldID:  common.RowIDField,
			Name:     common.RowIDFieldName,
			DataType: schemapb.DataType_Int64,
		})
	}
	if _, ok := seen[common.TimeStampField]; !ok {
		fields = append(fields, &schemapb.FieldSchema{
			FieldID:  common.TimeStampField,
			Name:     common.TimeStampFieldName,
			DataType: schemapb.DataType_Int64,
		})
	}
	projected.Fields = fields
	return projected, needed
}

func loadL0DeletesByPartition(
	ctx context.Context,
	req *pkindexpb.PKScanSortRequest,
	pkType schemapb.DataType,
	cPluginCtx *indexcgopb.StoragePluginContext,
	cm storage.ChunkManager,
) (map[int64]map[any]uint64, error) {
	if len(req.GetL0Segments()) == 0 {
		return nil, nil
	}
	cutTs := req.GetCutTimestamp()
	l0ByPartition := make(map[int64]map[any]uint64)

	for _, l0 := range req.GetL0Segments() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if l0 == nil {
			continue
		}
		partID := l0.GetPartitionId()
		target := l0ByPartition[partID]
		ensureTarget := func() map[any]uint64 {
			if target == nil {
				target = make(map[any]uint64)
				l0ByPartition[partID] = target
			}
			return target
		}

		if l0.GetManifestPath() != "" {
			if err := readV3ManifestDeletes(ctx, l0.GetManifestPath(), req.GetStorageConfig(), pkType, cPluginCtx, cutTs, ensureTarget); err != nil {
				return nil, errors.Wrapf(err, "read V3 L0 deltalog for segment %d", l0.GetSegmentId())
			}
			continue
		}
		if len(l0.GetDeltalogs()) > 0 {
			if cm == nil {
				return nil, merr.WrapErrServiceInternalMsg("chunk manager is nil for V1 L0 deltalog segment %d", l0.GetSegmentId())
			}
			if err := readV1Deltalogs(ctx, l0.GetDeltalogs(), req.GetStorageConfig(), pkType, cPluginCtx, cm, cutTs, ensureTarget); err != nil {
				return nil, errors.Wrapf(err, "read V1 L0 deltalog for segment %d", l0.GetSegmentId())
			}
		}
	}
	return l0ByPartition, nil
}

func loadSegmentEffectiveDeletes(
	ctx context.Context,
	seg *pkindexpb.SegmentScanInput,
	storageConfig *indexpb.StorageConfig,
	pkType schemapb.DataType,
	cPluginCtx *indexcgopb.StoragePluginContext,
	cutTs uint64,
	l0ByPartition map[int64]map[any]uint64,
) (map[any]uint64, error) {
	var l1Deletes map[any]uint64
	if err := readV3ManifestDeletes(ctx, seg.GetManifestPath(), storageConfig, pkType, cPluginCtx, cutTs, func() map[any]uint64 {
		if l1Deletes == nil {
			l1Deletes = make(map[any]uint64)
		}
		return l1Deletes
	}); err != nil {
		return nil, errors.Wrapf(err, "read L1 deltalog for segment %d", seg.GetSegmentId())
	}

	allPartL0 := l0ByPartition[common.AllPartitionsID]
	var partL0 map[any]uint64
	if seg.GetPartitionId() != common.AllPartitionsID {
		partL0 = l0ByPartition[seg.GetPartitionId()]
	}

	// Fast paths avoiding map copies when only a single source is non-empty.
	if len(l1Deletes) == 0 && len(partL0) == 0 {
		return allPartL0, nil
	}
	if len(l1Deletes) == 0 && len(allPartL0) == 0 {
		return partL0, nil
	}
	if len(allPartL0) == 0 && len(partL0) == 0 {
		return l1Deletes, nil
	}

	merged := l1Deletes
	if merged == nil {
		merged = make(map[any]uint64, len(allPartL0)+len(partL0))
	}
	for pk, ts := range allPartL0 {
		if existing, ok := merged[pk]; !ok || ts > existing {
			merged[pk] = ts
		}
	}
	for pk, ts := range partL0 {
		if existing, ok := merged[pk]; !ok || ts > existing {
			merged[pk] = ts
		}
	}
	return merged, nil
}

func readV3ManifestDeletes(
	ctx context.Context,
	manifestPath string,
	storageConfig *indexpb.StorageConfig,
	pkType schemapb.DataType,
	cPluginCtx *indexcgopb.StoragePluginContext,
	cutTs uint64,
	targetFn func() map[any]uint64,
) error {
	fields, err := packed.GetDeltaLogsFromManifestWithExtfs(manifestPath, storageConfig, packed.ExternalSpecContext{})
	if err != nil {
		return classifyV3ReadErr(err, "list V3 deltalogs from manifest %s", manifestPath)
	}
	var binlogs []*datapb.Binlog
	for _, field := range fields {
		for _, file := range field.GetBinlogs() {
			if file != nil && file.GetEntriesNum() > 0 {
				binlogs = append(binlogs, file)
			}
		}
	}
	if len(binlogs) == 0 {
		return nil
	}
	reader, err := storage.NewDeltalogReaderFromBinlogs(
		ctx,
		pkType,
		binlogs,
		storage.WithVersion(storage.StorageV3),
		storage.WithStorageConfig(storageConfig),
		storage.WithPluginContext(cPluginCtx),
	)
	if err != nil {
		return classifyV3ReadErr(err, "open V3 deltalog reader for manifest %s", manifestPath)
	}
	defer reader.Close()
	if err := collectDeltalogReader(ctx, reader, pkType, cutTs, targetFn); err != nil {
		return classifyV3ReadErr(err, "read V3 deltalogs from manifest %s", manifestPath)
	}
	return nil
}

// classifyV3ReadErr translates StorageV3 Loon FFI and reader errors so
// transient S3/KMS faults (objectstorage.ErrLoonTransient, even when wrapped in
// merr.ErrStorage) survive as pkindex.ErrUnavailable -> ErrServiceUnavailable
// (retriable=true), while permanent native faults (ErrLoonPermanent) preserve a
// non-retriable typed storage/integrity error instead of collapsing into
// ErrServiceInternal.
func classifyV3ReadErr(err error, format string, args ...any) error {
	if err == nil {
		return nil
	}
	wrapped := errors.Wrapf(err, format, args...)
	switch {
	case errors.Is(err, merr.ErrDuplicatePrimaryKey),
		errors.Is(err, pkindex.ErrCorrupted),
		errors.Is(err, pkindex.ErrUnavailable),
		errors.Is(err, pkindex.ErrIO):
		return wrapped
	case errors.Is(err, objectstorage.ErrLoonTransient):
		return errors.Mark(wrapped, pkindex.ErrUnavailable)
	case errors.Is(err, objectstorage.ErrLoonPermanent):
		if merr.IsMilvusError(err) {
			return wrapped
		}
		return merr.WrapErrDataIntegrity(wrapped, "storagev3 permanent read failure")
	case merr.IsNonRetryableErr(err):
		return wrapped
	case merr.IsCanceledOrTimeout(err) || merr.IsRetryableErr(err):
		return errors.Mark(wrapped, pkindex.ErrUnavailable)
	default:
		return wrapped
	}
}

func readV1Deltalogs(
	ctx context.Context,
	deltalogs []*datapb.FieldBinlog,
	storageConfig *indexpb.StorageConfig,
	pkType schemapb.DataType,
	cPluginCtx *indexcgopb.StoragePluginContext,
	cm storage.ChunkManager,
	cutTs uint64,
	targetFn func() map[any]uint64,
) error {
	downloader := func(dctx context.Context, paths []string) ([][]byte, error) {
		blobs, err := cm.MultiRead(dctx, paths)
		if err != nil {
			ioErr := objectstorage.ToMilvusIoError("pkindex v1 l0 deltalog", err)
			if errors.Is(ioErr, merr.ErrIoKeyNotFound) {
				return nil, errors.Mark(ioErr, pkindex.ErrCorrupted)
			}
			return nil, pkindex.MarkRemote(ioErr, "download v1 l0 deltalog")
		}
		return blobs, nil
	}
	for _, field := range deltalogs {
		for _, binlog := range field.GetBinlogs() {
			if err := ctx.Err(); err != nil {
				return err
			}
			if binlog == nil || binlog.GetLogPath() == "" {
				continue
			}
			reader, err := storage.NewDeltalogReader(
				ctx,
				pkType,
				[]string{binlog.GetLogPath()},
				storage.WithVersion(storage.StorageV1),
				storage.WithDownloader(downloader),
				storage.WithStorageConfig(storageConfig),
				storage.WithPluginContext(cPluginCtx),
			)
			if err != nil {
				return err
			}
			err = collectDeltalogReader(ctx, reader, pkType, cutTs, targetFn)
			reader.Close()
			if err != nil {
				return err
			}
		}
	}
	return nil
}

func collectDeltalogReader(
	ctx context.Context,
	reader storage.RecordReader,
	pkType schemapb.DataType,
	cutTs uint64,
	targetFn func() map[any]uint64,
) error {
	return storage.VisitDeltalog(ctx, reader, pkType, func(batch *storage.DeleteBatch) error {
		if len(batch.Pks) == 0 {
			return nil
		}
		var target map[any]uint64
		for i, pk := range batch.Pks {
			delTs := batch.Tss[i]
			// Defensive cut-boundary guard: deletes after T_cut belong to the
			// (T_cut, T_activate] prewarm WAL window, not to R_base.
			if cutTs > 0 && delTs > cutTs {
				continue
			}
			if target == nil {
				target = targetFn()
			}
			var key any
			switch v := pk.(type) {
			case *storage.Int64PrimaryKey:
				key = v.Value
			case *storage.VarCharPrimaryKey:
				// Clone off Arrow/batch buffer memory before VisitDeltalog advances.
				key = strings.Clone(v.Value)
			default:
				key = pk.GetValue()
			}
			if existing, ok := target[key]; !ok || delTs > existing {
				target[key] = delTs
			}
		}
		return nil
	})
}

func scanOneSegment(
	ctx context.Context,
	seg *pkindexpb.SegmentScanInput,
	collectionID int64,
	projectedSchema *schemapb.CollectionSchema,
	neededFields typeutil.Set[int64],
	pkFieldID int64,
	pkType schemapb.DataType,
	cutTs uint64,
	storageConfig *indexpb.StorageConfig,
	cPluginCtx *indexcgopb.StoragePluginContext,
	entityFilter compaction.EntityFilter,
	emit func(encodedPK []byte) error,
) error {
	reader, err := storage.NewManifestRecordReader(
		ctx,
		seg.GetManifestPath(),
		projectedSchema,
		storage.WithVersion(storage.StorageV3),
		storage.WithStorageConfig(storageConfig),
		storage.WithPluginContext(cPluginCtx),
		storage.WithNeededFields(neededFields),
		storage.WithCollectionID(collectionID),
		storage.WithBufferSize(packed.DefaultReadBufferSize),
	)
	if err != nil {
		return classifyV3ReadErr(err, "open manifest record reader for segment %d", seg.GetSegmentId())
	}
	defer reader.Close()

	// LIFO defer: iter.Release() runs BEFORE reader.Close() per RecordIterator contract.
	iter := storage.NewRecordIterator(reader)
	defer iter.Release()

	commitTs := seg.GetCommitTimestamp()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		rec, err := iter.Next()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return classifyV3ReadErr(err, "read segment %d", seg.GetSegmentId())
		}
		n := rec.Len()
		if n == 0 {
			continue
		}

		tsCol, ok := storage.TryRecordColumn(rec, common.TimeStampField)
		if !ok || tsCol == nil {
			return merr.WrapErrDataIntegrityMsg("segment %d missing timestamp column", seg.GetSegmentId())
		}
		tsArr, ok := tsCol.(*array.Int64)
		if !ok {
			return merr.WrapErrDataIntegrityMsg("segment %d has non-int64 timestamp column", seg.GetSegmentId())
		}

		pkCol, ok := storage.TryRecordColumn(rec, pkFieldID)
		if !ok || pkCol == nil {
			return merr.WrapErrDataIntegrityMsg("segment %d missing primary key column %d", seg.GetSegmentId(), pkFieldID)
		}

		switch pkType {
		case schemapb.DataType_Int64:
			pkArr, ok := pkCol.(*array.Int64)
			if !ok {
				return merr.WrapErrDataIntegrityMsg("segment %d has non-int64 primary key column", seg.GetSegmentId())
			}
			for i := range n {
				if pkArr.IsNull(i) {
					return merr.WrapErrDataIntegrityMsg("segment %d row %d has null primary key", seg.GetSegmentId(), i)
				}
				ts := uint64(tsArr.Value(i))
				effectiveTs := tsoutil.EffectiveTimestamp(ts, commitTs)
				if cutTs > 0 && effectiveTs > cutTs {
					continue
				}
				pkVal := pkArr.Value(i)
				if entityFilter.Filtered(pkVal, ts, -1) {
					continue
				}
				if err := emit(codec.EncodeInt64PK(pkVal)); err != nil {
					return err
				}
			}
		case schemapb.DataType_VarChar:
			pkArr, ok := pkCol.(*array.String)
			if !ok {
				return merr.WrapErrDataIntegrityMsg("segment %d has non-string primary key column", seg.GetSegmentId())
			}
			for i := range n {
				if pkArr.IsNull(i) {
					return merr.WrapErrDataIntegrityMsg("segment %d row %d has null primary key", seg.GetSegmentId(), i)
				}
				ts := uint64(tsArr.Value(i))
				effectiveTs := tsoutil.EffectiveTimestamp(ts, commitTs)
				if cutTs > 0 && effectiveTs > cutTs {
					continue
				}
				pkVal := pkArr.Value(i)
				if entityFilter.Filtered(pkVal, ts, -1) {
					continue
				}
				// []byte(pkVal) copies bytes onto the Go heap before Arrow releases rec.
				if err := emit(codec.EncodeVarcharPK(pkVal)); err != nil {
					return err
				}
			}
		default:
			return merr.WrapErrOperationNotSupportedMsg("unsupported primary key type %v", pkType)
		}
	}
}

func sortAndCheckDuplicates(entries []scanKVEntry, collectionID int64, vchannel string) error {
	slices.SortFunc(entries, func(a, b scanKVEntry) int {
		return sst.Comparer.Compare(a.key, b.key)
	})
	for i := 1; i < len(entries); i++ {
		if bytes.Equal(entries[i-1].key, entries[i].key) {
			return merr.WrapErrDuplicatePrimaryKeyMsg(
				"duplicate primary key in scan batch (collection=%d vchannel=%s)",
				collectionID, vchannel,
			)
		}
	}
	return nil
}

func mergeSpillRuns(ctx context.Context, runPaths []string, w *sst.Writer) (sst.Info, error) {
	readers := make([]*sst.Reader, 0, len(runPaths))
	sources := make([]pkcompaction.Source, 0, len(runPaths))
	defer func() {
		for _, r := range readers {
			_ = r.Close()
		}
	}()
	for _, p := range runPaths {
		r, err := sst.OpenReader(p, nil)
		if err != nil {
			w.Abort()
			return sst.Info{}, err
		}
		readers = append(readers, r)
		sources = append(sources, r)
	}
	if _, err := pkcompaction.MergeWithOptions(ctx, sources, nil, pkcompaction.MergeOptions{
		DropTombstones:   false,
		RejectDuplicates: true,
	}, w, nil); err != nil {
		w.Abort()
		return sst.Info{}, err
	}
	return w.Close()
}

func sstInfoToRef(info sst.Info, sortedRunID int64) *pkindexpb.SSTRef {
	return &pkindexpb.SSTRef{
		Id:          int64(info.ID),
		TableFormat: uint32(info.TableFormat),
		Size:        info.Size,
		MinKey:      info.MinKey,
		MaxKey:      info.MaxKey,
		NumEntries:  info.NumEntries,
		SortedRunId: sortedRunID,
	}
}

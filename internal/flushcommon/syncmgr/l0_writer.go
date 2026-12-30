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

package syncmgr

import (
	"context"
	"math"
	"time"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
)

// observedL0Writer times actual attempts. Retrying a metadata acknowledgement
// does not create a new writer or add another sample.
type observedL0Writer struct {
	storage.RecordWriter
	format string
}

func (w observedL0Writer) observe(stage string, start time.Time, err error) error {
	elapsed := time.Since(start)
	status := metrics.SuccessLabel
	if err != nil {
		status = metrics.FailLabel
	}
	metrics.L0DeltalogWriteDuration.WithLabelValues(w.format, stage, status).Observe(elapsed.Seconds())
	return err
}

func (w observedL0Writer) Write(record storage.Record) error {
	start := time.Now()
	return w.observe("write", start, w.RecordWriter.Write(record))
}

func (w observedL0Writer) Close() error {
	start := time.Now()
	return w.observe("close", start, w.RecordWriter.Close())
}

// streamingL0Output belongs to one ordinary streaming flush. It survives
// retries of that output without retaining the rows or a native writer.
type streamingL0Output struct {
	packed     bool
	written    *datapb.FieldBinlog
	openedAt   time.Time
	registered bool
}

// WithStreamingL0 captures the write choice when assigning a fresh L0 ID.
// Import, compaction and appends to existing segments never opt into it.
func (p *SyncPack) WithStreamingL0() *SyncPack {
	cfg := &paramtable.Get().CommonCfg
	p.level = datapb.SegmentLevel_L0
	p.dataSource = metrics.StreamingDataSourceLabel
	p.streamingL0 = &streamingL0Output{packed: cfg.UseLoonFFI.GetAsBool() && cfg.EnablePackedL0Deltalog.GetAsBool()}
	return p
}

func (out *streamingL0Output) acknowledge() {
	if out.registered || out.written == nil {
		return
	}
	out.registered = true
	format := "legacy"
	if out.packed {
		format = "packed"
	}
	for _, file := range out.written.GetBinlogs() {
		metrics.L0DeltalogRegisteredFiles.WithLabelValues(format).Inc()
		metrics.L0DeltalogRegisteredBytes.WithLabelValues(format).Add(float64(file.GetLogSize()))
	}
}

func (bw *BulkPackWriter) writeStreamingL0(ctx context.Context, pack *SyncPack, pk *schemapb.FieldSchema) (*datapb.FieldBinlog, error) {
	out := pack.streamingL0
	if out.written != nil {
		// A timeout can leave an orphan, or DataCoord may already have
		// registered and compacted the segment. A stat cannot rule out
		// a queued deletion under either GC policy. Leave half the shorter
		// grace period for the retry to finish.
		gc := &paramtable.Get().DataCoordCfg
		grace := min(gc.GCMissingTolerance.GetAsDuration(time.Second), gc.GCDropTolerance.GetAsDuration(time.Second))
		if time.Since(out.openedAt) >= grace/2 {
			return nil, merr.WrapErrDataIntegrityMsg("cannot safely retry L0 registration for segment %d outside the GC window", pack.segmentID)
		}
		return out.written, ctx.Err()
	}
	out.openedAt = time.Now()
	var err error
	if out.packed {
		out.written, err = bw.writePackedL0(ctx, pack, pk)
	} else {
		out.written, err = bw.writeLegacyDelta(ctx, pack, pk)
	}
	return out.written, err
}

func (bw *BulkPackWriter) writePackedL0(ctx context.Context, pack *SyncPack, pk *schemapb.FieldSchema) (*datapb.FieldBinlog, error) {
	data := pack.deltaData
	record, from, to, err := storage.BuildDeleteRecord(data.Pks, data.Tss)
	if err != nil {
		return nil, err
	}
	defer record.Release()

	// Write and Close can consume the native writer on failure. Each
	// attempt owns a new object. Unregistered keys follow normal delta GC.
	var file *datapb.Binlog
	err = retry.Do(ctx, func() error {
		id, err := bw.allocator.AllocOne()
		if err != nil {
			return retry.Unrecoverable(err)
		}
		key := metautil.BuildDeltaLogPath(bw.chunkManager.RootPath(), pack.collectionID, pack.partitionID, pack.segmentID, id)
		w, err := storage.NewDeltalogWriter(ctx, pack.collectionID, pack.partitionID, pack.segmentID, id, pk.DataType, key,
			storage.WithVersion(storage.StorageV2), storage.WithStorageConfig(bw.storageConfig))
		if err != nil {
			return classifyStorageV3Err(err)
		}
		writer := observedL0Writer{RecordWriter: w, format: "packed"}
		if err := writer.Write(record); err != nil {
			// Cleanup is not a commit attempt.
			_ = w.Close()
			return classifyStorageV3Err(err)
		}
		if err := writer.Close(); err != nil {
			return classifyStorageV3Err(err)
		}
		// CloseAndTell reports the exact size of the sole column group.
		sized, ok := w.(interface{ GetColumnGroupWrittenCompressed(int64) uint64 })
		if !ok {
			return retry.Unrecoverable(merr.WrapErrServiceInternalMsg("packed deltalog writer has no size"))
		}
		size := sized.GetColumnGroupWrittenCompressed(0)
		if size == 0 || size > math.MaxInt64 {
			return retry.Unrecoverable(merr.WrapErrDataIntegrityMsg("invalid packed L0 file size %d", size))
		}
		file = &datapb.Binlog{
			LogPath: key, EntriesNum: data.RowCount, TimestampFrom: from, TimestampTo: to,
			LogSize: int64(size), MemorySize: data.Size(),
		}
		return nil
	}, bw.writeRetryOpts...)
	if err != nil {
		return nil, err
	}
	bw.sizeWritten += file.LogSize
	return &datapb.FieldBinlog{FieldID: pk.GetFieldID(), Binlogs: []*datapb.Binlog{file}}, nil
}

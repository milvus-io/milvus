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

package storage

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
)

type WrittenClusterStats struct {
	FieldID      int64
	GroupID      int64
	StatsLogs    []*datapb.FieldBinlog
	BucketCounts map[int64]int64
}

func (s *WrittenClusterStats) GetFieldID() int64 {
	if s == nil {
		return 0
	}
	return s.FieldID
}

func (s *WrittenClusterStats) GetGroupID() int64 {
	if s == nil {
		return 0
	}
	return s.GroupID
}

func (s *WrittenClusterStats) GetStatsLogs() []*datapb.FieldBinlog {
	if s == nil {
		return nil
	}
	return s.StatsLogs
}

const maxClusterStatsChunkRows = 131072

type clusterStatsWriter struct {
	BinlogRecordWriter
	ctx                            context.Context
	options                        *rwOptions
	allocator                      allocator.Interface
	collection, partition, segment int64
	fieldID, groupID               int64
	binlogs                        []*datapb.Binlog
	pendingIDs                     []int64
	pendingDistances               []float32
	counts                         map[int64]int64
	flushedBytes                   int64
	manifest                       string
	closed                         bool
	failed                         error
}

func GetWriterClusterStats(writer BinlogRecordWriter) *WrittenClusterStats {
	if w, ok := writer.(*BinlogValueWriter); ok {
		return GetWriterClusterStats(w.BinlogRecordWriter)
	}
	if w, ok := writer.(*clusterStatsWriter); ok && w.closed && w.failed == nil && w.fieldID > 0 && w.groupID > 0 && len(w.binlogs) > 0 {
		var logs []*datapb.FieldBinlog
		if w.options.version != StorageV3 {
			logs = []*datapb.FieldBinlog{{FieldID: w.fieldID, Binlogs: w.binlogs}}
		}
		return &WrittenClusterStats{FieldID: w.fieldID, GroupID: w.groupID, StatsLogs: logs, BucketCounts: w.counts}
	}
	return nil
}

func (w *clusterStatsWriter) allocChunkPath() (int64, string, error) {
	id, err := w.allocator.AllocOne()
	if err != nil {
		return 0, "", err
	}
	root := w.options.storageConfig.GetRootPath()
	if w.options.version == StorageV3 {
		base := SegmentManifestBasePath(root, w.collection, w.partition, w.segment)
		return id, metautil.BuildClusterStatsLogPathV3(base, w.fieldID, id), nil
	}
	return id, metautil.BuildClusterStatsLogPath(root, w.collection, w.partition, w.segment, w.fieldID, id), nil
}

func (w *clusterStatsWriter) Write(r Record) error {
	if w.failed != nil {
		return w.failed
	}
	if w.closed {
		return merr.WrapErrServiceInternalMsg("write after cluster writer close")
	}
	w.failed = w.write(r)
	return w.failed
}

func (w *clusterStatsWriter) write(r Record) error {
	if r.Len() == 0 {
		return nil
	}
	d := GetRecordClusterData(r)
	if d == nil || !d.aligned(r.Len()) || d.FieldID <= 0 || d.GroupID <= 0 {
		return merr.WrapErrDataIntegrityMsg("missing physical row statistics")
	}
	if w.fieldID == 0 {
		w.fieldID, w.groupID = d.FieldID, d.GroupID
		w.counts = make(map[int64]int64)
	}
	if w.fieldID != d.FieldID || w.groupID != d.GroupID {
		return merr.WrapErrDataIntegrityMsg("cluster field/group changed within segment")
	}
	if _, err := (&clusterutil.VectorRowStats{ClusterIDs: d.Stats.ClusterIDs, Distances: d.Stats.Distances}).Select(nil); err != nil {
		return err
	}
	if wrapped, ok := r.(*clusterRecord); ok {
		r = wrapped.Record
	}
	if err := w.BinlogRecordWriter.Write(r); err != nil {
		return err
	}
	w.pendingIDs = append(w.pendingIDs, d.Stats.ClusterIDs...)
	w.pendingDistances = append(w.pendingDistances, d.Stats.Distances...)
	for _, id := range d.Stats.ClusterIDs {
		w.counts[id]++
	}
	for len(w.pendingIDs) >= maxClusterStatsChunkRows {
		if err := w.flushChunk(maxClusterStatsChunkRows); err != nil {
			return err
		}
	}
	return nil
}

func (w *clusterStatsWriter) flushChunk(n int) error {
	if n <= 0 {
		return nil
	}
	chunk := clusterutil.VectorRowStats{
		ClusterIDs: w.pendingIDs[:n],
		Distances:  w.pendingDistances[:n],
	}
	blob, err := chunk.MarshalBinary()
	if err != nil {
		return err
	}
	logID, key, err := w.allocChunkPath()
	if err != nil {
		return err
	}
	if err := w.options.writeClusterBlob(w.ctx, key, blob); err != nil {
		return err
	}
	w.binlogs = append(w.binlogs, &datapb.Binlog{
		LogID:      logID,
		LogPath:    key,
		EntriesNum: int64(n),
		LogSize:    int64(len(blob)),
		MemorySize: int64(len(blob)),
	})
	w.flushedBytes += int64(len(blob))
	if n == len(w.pendingIDs) {
		w.pendingIDs = w.pendingIDs[:0]
		w.pendingDistances = w.pendingDistances[:0]
	} else {
		w.pendingIDs = append(w.pendingIDs[:0], w.pendingIDs[n:]...)
		w.pendingDistances = append(w.pendingDistances[:0], w.pendingDistances[n:]...)
	}
	return nil
}

func (w *clusterStatsWriter) Close() error {
	if w.closed {
		return w.failed
	}
	w.closed = true
	if err := w.BinlogRecordWriter.Close(); err != nil {
		w.failed = merr.Combine(w.failed, err)
	}
	if w.failed == nil && w.fieldID > 0 {
		w.failed = w.finish()
	}
	return w.failed
}

func (w *clusterStatsWriter) finish() error {
	if len(w.pendingIDs) > 0 {
		if err := w.flushChunk(len(w.pendingIDs)); err != nil {
			return err
		}
	}
	rows := w.BinlogRecordWriter.GetRowNum()
	if err := clusterutil.ValidateClusterStatsLogs(w.fieldID, []*datapb.FieldBinlog{{FieldID: w.fieldID, Binlogs: w.binlogs}}, rows); err != nil {
		return err
	}
	if w.options.version == StorageV3 {
		paths := make([]string, 0, len(w.binlogs))
		rowStrs := make([]string, 0, len(w.binlogs))
		for _, b := range w.binlogs {
			paths = append(paths, b.LogPath)
			rowStrs = append(rowStrs, strconv.FormatInt(b.EntriesNum, 10))
		}
		_, _, _, manifest, _ := w.BinlogRecordWriter.GetLogs()
		var err error
		w.manifest, err = packed.AddStatsToManifest(manifest, w.options.storageConfig, []packed.StatEntry{
			{
				Key:      fmt.Sprintf("cluster.%d", w.fieldID),
				Files:    paths,
				Metadata: map[string]string{"rows": strings.Join(rowStrs, ",")},
			},
		})
		return err
	}
	return nil
}

func (w *clusterStatsWriter) GetStatsBlobSize() int64 {
	pendingBytes := int64(0)
	if len(w.pendingIDs) > 0 {
		pendingBytes = 20 + int64(len(w.pendingIDs))*12
	}
	return w.BinlogRecordWriter.GetStatsBlobSize() + w.flushedBytes + pendingBytes
}

func (w *clusterStatsWriter) GetLogs() (map[FieldID]*datapb.FieldBinlog, *datapb.FieldBinlog, map[FieldID]*datapb.FieldBinlog, string, []int64) {
	i, s, b, m, e := w.BinlogRecordWriter.GetLogs()
	if w.manifest != "" {
		m = w.manifest
	}
	return i, s, b, m, e
}

// V3 writers supply absolute per-field logical sizes to the compaction result.
func (w *clusterStatsWriter) GetFieldLogicalSizes() *datapb.FieldLogicalSizes {
	if provider, ok := w.BinlogRecordWriter.(interface {
		GetFieldLogicalSizes() *datapb.FieldLogicalSizes
	}); ok {
		return provider.GetFieldLogicalSizes()
	}
	return nil
}

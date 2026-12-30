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

	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/clusterparquet"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
)

type WrittenVectorClusterLogs struct {
	FieldID   int64
	GroupID   int64
	StatsLogs []*datapb.FieldBinlog
}

func (s *WrittenVectorClusterLogs) GetFieldID() int64 {
	if s == nil {
		return 0
	}
	return s.FieldID
}

func (s *WrittenVectorClusterLogs) GetGroupID() int64 {
	if s == nil {
		return 0
	}
	return s.GroupID
}

func (s *WrittenVectorClusterLogs) GetStatsLogs() []*datapb.FieldBinlog {
	if s == nil {
		return nil
	}
	return s.StatsLogs
}

type clusterStatsWriter struct {
	BinlogRecordWriter
	ctx                            context.Context
	options                        *rwOptions
	allocator                      allocator.Interface
	collection, partition, segment int64
	fieldID, groupID               int64
	binlogs                        []*datapb.Binlog
	pendingIDs                     []int32
	manifest                       string
	closed                         bool
	aborted                        bool
	failed                         error
}

func GetWriterVectorClusterLogs(writer BinlogRecordWriter) *WrittenVectorClusterLogs {
	if w, ok := writer.(*BinlogValueWriter); ok {
		return GetWriterVectorClusterLogs(w.BinlogRecordWriter)
	}
	if w, ok := writer.(*clusterStatsWriter); ok && w.closed && w.failed == nil && w.fieldID > 0 && w.groupID > 0 && len(w.binlogs) > 0 {
		var logs []*datapb.FieldBinlog
		if w.options.version != StorageV3 {
			logs = []*datapb.FieldBinlog{{FieldID: w.fieldID, Binlogs: w.binlogs}}
		}
		return &WrittenVectorClusterLogs{FieldID: w.fieldID, GroupID: w.groupID, StatsLogs: logs}
	}
	return nil
}

func (w *clusterStatsWriter) allocMCLVPath() (int64, string, error) {
	id, err := w.allocator.AllocOne()
	if err != nil {
		return 0, "", err
	}
	root := w.options.storageConfig.GetRootPath()
	if w.options.version == StorageV3 {
		base := SegmentManifestBasePath(root, w.collection, w.partition, w.segment)
		return id, metautil.BuildVectorClusterLogPathV3(base, w.fieldID, id), nil
	}
	return id, metautil.BuildVectorClusterLogPath(root, w.collection, w.partition, w.segment, w.fieldID, id), nil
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
	d := GetRecordVectorClusterData(r)
	if d == nil || !d.aligned(r.Len()) || d.FieldID <= 0 || d.GroupID <= 0 {
		return merr.WrapErrDataIntegrityMsg("missing physical row statistics")
	}
	if w.fieldID == 0 {
		w.fieldID, w.groupID = d.FieldID, d.GroupID
	}
	if w.fieldID != d.FieldID || w.groupID != d.GroupID {
		return merr.WrapErrDataIntegrityMsg("cluster field/group changed within segment")
	}
	if err := (&clusterutil.VectorRowStats{ClusterIDs: d.Stats.ClusterIDs}).Validate(); err != nil {
		return err
	}
	if wrapped, ok := r.(*clusterRecord); ok {
		r = wrapped.Record
	}
	if err := w.BinlogRecordWriter.Write(r); err != nil {
		return err
	}
	w.pendingIDs = append(w.pendingIDs, d.Stats.ClusterIDs...)
	return nil
}

func (w *clusterStatsWriter) flushSingleMCLV() error {
	if len(w.pendingIDs) == 0 {
		return nil
	}
	blob, err := clusterparquet.MarshalMCLVParquet(w.groupID, w.pendingIDs)
	if err != nil {
		return err
	}
	logID, key, err := w.allocMCLVPath()
	if err != nil {
		return err
	}
	if err := w.options.writeClusterBlob(w.ctx, key, blob); err != nil {
		return err
	}
	n := int64(len(w.pendingIDs))
	w.binlogs = []*datapb.Binlog{{
		LogID:      logID,
		LogPath:    key,
		EntriesNum: n,
		LogSize:    int64(len(blob)),
		MemorySize: n * 4,
	}}
	w.pendingIDs = nil
	return nil
}

// Abort forwards the optional abort hook hidden by BinlogRecordWriter.
// Closing a failed packed writer can retry a partial upload and publish a manifest.
func (w *clusterStatsWriter) Abort() {
	if w.aborted || (w.closed && w.failed == nil) {
		return
	}
	w.aborted = true
	w.closed = true
	w.pendingIDs = nil
	if w.failed == nil {
		w.failed = merr.WrapErrServiceInternalMsg("cluster writer aborted")
	}
	AbortBinlogWriter(w.BinlogRecordWriter)
}

func (w *clusterStatsWriter) Close() error {
	if w.closed {
		return w.failed
	}
	if w.failed != nil {
		w.Abort()
		return w.failed
	}
	w.closed = true
	var v3Injector interface{ addExtraV3Stats(packed.StatEntry) }
	if w.options != nil && w.options.version == StorageV3 && w.fieldID > 0 {
		v3Injector, _ = w.BinlogRecordWriter.(interface{ addExtraV3Stats(packed.StatEntry) })
	}
	if v3Injector != nil {
		writtenRows := int64(len(w.pendingIDs))
		if err := w.flushSingleMCLV(); err != nil {
			w.failed = err
			w.Abort()
			return w.failed
		}
		if err := clusterutil.ValidateVectorClusterLogs(w.fieldID, []*datapb.FieldBinlog{{FieldID: w.fieldID, Binlogs: w.binlogs}}, writtenRows); err != nil {
			w.failed = err
			w.Abort()
			return w.failed
		}
		if len(w.binlogs) == 1 {
			b := w.binlogs[0]
			v3Injector.addExtraV3Stats(packed.StatEntry{
				Key:   fmt.Sprintf("cluster.%d", w.fieldID),
				Files: []string{b.LogPath},
				Metadata: map[string]string{
					"rows":      strconv.FormatInt(b.EntriesNum, 10),
					"file_size": strconv.FormatInt(b.LogSize, 10),
				},
			})
		}
	}
	w.failed = w.BinlogRecordWriter.Close()
	if w.failed == nil && w.fieldID > 0 {
		if v3Injector != nil {
			w.failed = clusterutil.ValidateVectorClusterLogs(w.fieldID, []*datapb.FieldBinlog{{FieldID: w.fieldID, Binlogs: w.binlogs}}, w.GetRowNum())
		} else {
			w.failed = w.finish()
		}
	}
	if w.failed != nil {
		w.Abort()
	}
	return w.failed
}

func (w *clusterStatsWriter) finish() error {
	if err := w.flushSingleMCLV(); err != nil {
		return err
	}
	rows := w.GetRowNum()
	if err := clusterutil.ValidateVectorClusterLogs(w.fieldID, []*datapb.FieldBinlog{{FieldID: w.fieldID, Binlogs: w.binlogs}}, rows); err != nil {
		return err
	}
	if w.options != nil && w.options.version == StorageV3 && len(w.binlogs) == 1 {
		b := w.binlogs[0]
		_, _, _, manifest, _ := w.BinlogRecordWriter.GetLogs()
		var err error
		w.manifest, err = packed.AddStatsToManifest(manifest, w.options.storageConfig, []packed.StatEntry{
			{
				Key:   fmt.Sprintf("cluster.%d", w.fieldID),
				Files: []string{b.LogPath},
				Metadata: map[string]string{
					"rows":      strconv.FormatInt(b.EntriesNum, 10),
					"file_size": strconv.FormatInt(b.LogSize, 10),
				},
			},
		})
		return err
	}
	return nil
}

func (w *clusterStatsWriter) GetStatsBlobSize() int64 {
	return w.BinlogRecordWriter.GetStatsBlobSize()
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

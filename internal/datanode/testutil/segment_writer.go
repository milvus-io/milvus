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

// Package testutil builds input segments for DataNode tests and benchmarks.
package testutil

import (
	"math"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/metastore/kv/binlog"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// SegmentWriter creates one V1 segment. Serialize finalizes all field streams.
type SegmentWriter struct {
	SegmentID                 int64
	RootPath                  string
	partitionID, collectionID int64
	tsFrom, tsTo              typeutil.Timestamp
	writer                    *storage.BinlogSerializeWriter
	streams                   map[storage.FieldID]*storage.BinlogStreamWriter
	pkStats                   *storage.PrimaryKeyStats
	bm25Stats                 map[int64]*storage.BM25Stats
}

func NewSegmentWriter(schema *schemapb.CollectionSchema, maxCount int64, batchSize int, segmentID, partitionID, collectionID int64, bm25Fields []int64) (*SegmentWriter, error) {
	pk, err := typeutil.GetPrimaryFieldSchema(schema)
	if err != nil {
		return nil, err
	}
	stats, err := storage.NewPrimaryKeyStats(pk.GetFieldID(), int64(pk.GetDataType()), maxCount)
	if err != nil {
		return nil, err
	}
	streams := storage.NewBinlogStreamWriters(collectionID, partitionID, segmentID, schema)
	writer, err := storage.NewBinlogSerializeWriter(schema, partitionID, segmentID, streams, batchSize)
	if err != nil {
		return nil, err
	}
	w := &SegmentWriter{
		SegmentID: segmentID, RootPath: binlog.GetRootPath(),
		partitionID: partitionID, collectionID: collectionID,
		tsFrom: math.MaxUint64,
		writer: writer, streams: streams, pkStats: stats,
		bm25Stats: make(map[int64]*storage.BM25Stats, len(bm25Fields)),
	}
	for _, id := range bm25Fields {
		w.bm25Stats[id] = storage.NewBM25Stats()
	}
	return w, nil
}

func (w *SegmentWriter) Write(v *storage.Value) error {
	ts := typeutil.Timestamp(v.Timestamp)
	if ts < w.tsFrom {
		w.tsFrom = ts
	}
	if ts > w.tsTo {
		w.tsTo = ts
	}

	w.pkStats.Update(v.PK)
	for fieldID, stats := range w.bm25Stats {
		data, ok := v.Value.(map[storage.FieldID]interface{})[fieldID]
		if !ok {
			return merr.WrapErrServiceInternalMsg("bm25 field value not found")
		}

		bytes, ok := data.([]byte)
		if !ok {
			return merr.WrapErrServiceInternalMsg("bm25 field value not sparse bytes")
		}
		stats.AppendBytes(bytes)
	}

	return w.writer.WriteValue(v)
}

func (w *SegmentWriter) Serialize(alloc allocator.Interface) (map[string][]byte, map[int64]*datapb.FieldBinlog, error) {
	if err := w.writer.Flush(); err != nil {
		return nil, nil, err
	}
	start, _, err := alloc.Alloc(uint32(len(w.streams)))
	if err != nil {
		return nil, nil, err
	}
	kvs := make(map[string][]byte, len(w.streams))
	logs := make(map[int64]*datapb.FieldBinlog, len(w.streams))
	for id, stream := range w.streams {
		blob, err := stream.Finalize()
		if err != nil {
			return nil, nil, err
		}
		path, err := binlog.BuildLogPathWithRootPath(w.RootPath, storage.InsertBinlog, w.collectionID, w.partitionID, w.SegmentID, id, start+int64(len(logs)))
		if err != nil {
			return nil, nil, err
		}
		kvs[path] = blob.Value
		logs[id] = &datapb.FieldBinlog{FieldID: id, Binlogs: []*datapb.Binlog{{
			LogSize: int64(len(blob.Value)), MemorySize: blob.GetMemorySize(), LogPath: path,
			EntriesNum: blob.RowNum, TimestampFrom: w.tsFrom, TimestampTo: w.tsTo,
		}}}
	}
	return kvs, logs, nil
}

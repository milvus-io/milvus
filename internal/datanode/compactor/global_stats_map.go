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

package compactor

import (
	"github.com/apache/arrow/go/v17/arrow/array"

	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type bm25MapStatsWriter struct {
	fieldID, fileID int64
	path            string
	upload          func(map[string][]byte) error
	diff            storage.BM25StatsSum
}

func (w *bm25MapStatsWriter) Add(record storage.Record, row int) error {
	return w.applyRow(record, row, false)
}

func (w *bm25MapStatsWriter) Delete(record storage.Record, row int) error {
	return w.applyRow(record, row, true)
}

func (w *bm25MapStatsWriter) applyRow(record storage.Record, row int, subtract bool) error {
	col, exists := storage.TryRecordColumn(record, w.fieldID)
	sparse, ok := col.(*array.Binary)
	if !exists || !ok {
		return merr.WrapErrDataIntegrityMsg("BM25 compaction row has no sparse column %d", w.fieldID)
	}
	return w.diff.AccumulateRow(sparse.Value(row), subtract)
}

func (w *bm25MapStatsWriter) Close() (*datapb.GlobalStatsDelta, error) {
	stats, err := w.diff.SignedStats()
	if err != nil {
		return nil, err
	}
	return writeBM25MapDiff(stats, w.fieldID, w.fileID, w.path, w.upload)
}

func writeBM25MapDiff(stats *storage.BM25Stats, fieldID, fileID int64, path string, upload func(map[string][]byte) error) (*datapb.GlobalStatsDelta, error) {
	delta := &datapb.GlobalStatsDelta{FieldId: fieldID, Format: model.GlobalStatsFormatMap}
	if stats.IsZero() {
		return delta, nil
	}
	if err := upload(map[string][]byte{path: stats.SerializeGlobalMap()}); err != nil {
		return nil, merr.Wrapf(err, "write global BM25 compaction field %d", fieldID)
	}
	delta.FileIds = []int64{fileID}
	return delta, nil
}

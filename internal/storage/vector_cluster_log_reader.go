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
	"io"
	"math"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/util/clusterparquet"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type clusterStatsReader struct {
	RecordReader
	ctx            context.Context
	options        *rwOptions
	fieldID, group int64
	paths          []string
	rows           []int64
	next, offset   int
	chunk          *VectorClusterRecordData
}

// WithVectorClusterLogReader combines physical insert rows with the segment's immutable
// single-column Parquet MCLV (<log_id>.parquet) row assignments.
func WithVectorClusterLogReader(ctx context.Context, reader RecordReader, fieldID, groupID int64, paths []string, rows []int64, opts ...RwOption) (RecordReader, error) {
	if fieldID == 0 && groupID == 0 && len(paths) == 0 && len(rows) == 0 {
		return reader, nil
	}
	if fieldID <= 0 || groupID <= 0 {
		return nil, merr.WrapErrDataIntegrityMsg("incomplete segment cluster ownership")
	}
	if len(paths) != len(rows) {
		return nil, merr.WrapErrDataIntegrityMsg("invalid segment cluster statistics: unaligned MCLV chunks (paths=%d, rows=%d)", len(paths), len(rows))
	}
	var total int64
	for i, r := range rows {
		if paths[i] == "" {
			return nil, merr.WrapErrDataIntegrityMsg("invalid segment cluster statistics: empty MCLV path at chunk %d", i)
		}
		if r <= 0 || r > math.MaxInt64-total {
			return nil, merr.WrapErrDataIntegrityMsg("invalid physical cluster row count")
		}
		total += r
	}
	o := DefaultReaderOptions()
	for _, apply := range opts {
		apply(o)
	}
	return &clusterStatsReader{RecordReader: reader, ctx: ctx, options: o, fieldID: fieldID, group: groupID, paths: paths, rows: rows}, nil
}

func (r *clusterStatsReader) load() error {
	if r.next >= len(r.paths) {
		return merr.WrapErrDataIntegrityMsg("cluster statistics ended before physical rows")
	}
	blob, err := r.options.readClusterBlob(r.ctx, r.paths[r.next])
	if err != nil {
		return err
	}
	gotGroup, cids, err := clusterparquet.UnmarshalMCLVParquet(blob, r.rows[r.next])
	if err != nil {
		return err
	}
	if gotGroup != r.group {
		return merr.WrapErrDataIntegrityMsg("MCLV footer group_id %d != segment cluster_group_id %d", gotGroup, r.group)
	}
	r.chunk = &VectorClusterRecordData{
		FieldID: r.fieldID,
		GroupID: r.group,
		Stats:   clusterutil.VectorRowStats{ClusterIDs: cids},
	}
	r.offset = 0
	r.next++
	return nil
}

func (r *clusterStatsReader) Next() (Record, error) {
	record, err := r.RecordReader.Next()
	if err != nil {
		if errors.Is(err, io.EOF) && (r.next < len(r.paths) || r.chunk != nil && r.offset < len(r.chunk.Stats.ClusterIDs)) {
			return nil, merr.WrapErrDataIntegrityMsg("cluster statistics extend past physical rows")
		}
		return nil, err
	}
	d := &VectorClusterRecordData{FieldID: r.fieldID, GroupID: r.group}
	for len(d.Stats.ClusterIDs) < record.Len() {
		if r.chunk == nil || r.offset == len(r.chunk.Stats.ClusterIDs) {
			if err := r.load(); err != nil {
				return nil, err
			}
		}
		n := min(record.Len()-len(d.Stats.ClusterIDs), len(r.chunk.Stats.ClusterIDs)-r.offset)
		if err := d.AppendRange(r.chunk, r.offset, r.offset+n); err != nil {
			return nil, err
		}
		r.offset += n
	}
	return WithRecordVectorClusterData(record, d)
}

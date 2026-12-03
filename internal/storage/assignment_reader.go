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

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"

	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// AssignmentSchema is the storage schema of Analyze's per-segment assignment
// file. Both columns share one packed column group, in physical input row order.
func AssignmentSchema() *arrow.Schema {
	return arrow.NewSchema([]arrow.Field{
		{Name: "centroid_offset", Type: arrow.PrimitiveTypes.Uint32, Metadata: arrow.NewMetadata([]string{packed.ArrowFieldIdMetadataKey}, []string{"0"})},
		{Name: "distance", Type: arrow.PrimitiveTypes.Float32, Metadata: arrow.NewMetadata([]string{packed.ArrowFieldIdMetadataKey}, []string{"1"})},
	}, nil)
}

// AssignmentReader reads consecutive physical rows independently of Parquet
// row-group boundaries. The packed reader owns one borrowed Arrow batch, with
// its prefetch bounded by bufferSize. Each Read allocates only the requested
// rows; it never loads the complete segment or requires a coordinator directory.
// Like other packed readers, a single stored row group can exceed bufferSize.
// Call Finish after consuming all input rows, then Close on every exit path.
type AssignmentReader struct {
	reader      *packed.PackedReader
	batch       arrow.Record
	offset      int
	eof, closed bool
}

func NewAssignmentReader(path string, bufferSize int64, config *indexpb.StorageConfig) (*AssignmentReader, error) {
	if bufferSize <= 0 {
		return nil, merr.WrapErrServiceInternalMsg("assignment reader requires a positive buffer size")
	}
	if path == "" {
		// Analyze retains an empty path for segments containing no physical rows.
		return &AssignmentReader{eof: true}, nil
	}
	reader, err := packed.NewPackedReader([]string{path}, AssignmentSchema(), bufferSize, config, nil)
	if err != nil {
		return nil, merr.Wrap(err, "open assignment file")
	}
	return &AssignmentReader{reader: reader}, nil
}

// Read returns exactly rows consecutive assignments. A short file is data
// corruption, including an empty path paired with nonempty input. Returned
// slices remain valid across subsequent reads and Close.
func (r *AssignmentReader) Read(ctx context.Context, rows int) ([]uint32, []float32, error) {
	if rows < 0 || r.closed {
		return nil, nil, merr.WrapErrServiceInternalMsg("invalid assignment read: rows=%d closed=%t", rows, r.closed)
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	offsets := make([]uint32, rows)
	distances := make([]float32, rows)
	for read := 0; read < rows; {
		if err := r.next(ctx); err != nil {
			if err == io.EOF {
				return nil, nil, merr.WrapErrDataIntegrityMsg("assignment file has fewer rows than input")
			}
			return nil, nil, err
		}
		count := min(rows-read, int(r.batch.NumRows())-r.offset)
		keys := r.batch.Column(0).(*array.Uint32).Uint32Values()[r.offset : r.offset+count]
		values := r.batch.Column(1).(*array.Float32).Float32Values()[r.offset : r.offset+count]
		for _, value := range values {
			if value < 0 || math.IsNaN(float64(value)) || math.IsInf(float64(value), 0) {
				return nil, nil, merr.WrapErrDataIntegrityMsg("assignment file contains an invalid distance")
			}
		}
		copy(offsets[read:], keys)
		copy(distances[read:], values)
		r.offset += count
		read += count
	}
	return offsets, distances, nil
}

// Finish requires EOF exactly where the input segment ends. This detects extra
// assignments even if they begin in a later row group.
func (r *AssignmentReader) Finish(ctx context.Context) error {
	if err := r.next(ctx); err != nil {
		if err == io.EOF {
			return nil
		}
		return err
	}
	return merr.WrapErrDataIntegrityMsg("assignment file has more rows than input")
}

func (r *AssignmentReader) next(ctx context.Context) error {
	if r.closed {
		return merr.WrapErrServiceInternalMsg("assignment reader is closed")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	for r.batch == nil || r.offset == int(r.batch.NumRows()) {
		if r.eof {
			return io.EOF
		}
		// PackedReader releases the previous borrowed batch before reading.
		r.batch = nil
		batch, err := r.reader.ReadNext()
		if err != nil {
			if err == io.EOF {
				r.eof = true
				return io.EOF
			}
			return merr.Wrap(err, "read assignment file")
		}
		if batch == nil || batch.NumCols() != 2 {
			return merr.WrapErrDataIntegrityMsg("assignment file must contain two columns")
		}
		schema := AssignmentSchema()
		for i, field := range batch.Schema().Fields() {
			expected := schema.Field(i)
			if field.Name != expected.Name || !arrow.TypeEqual(field.Type, expected.Type) || batch.Column(i).NullN() != 0 {
				return merr.WrapErrDataIntegrityMsg("assignment file column %d has an invalid schema or null values", i)
			}
		}
		r.batch, r.offset = batch, 0
	}
	return nil
}

func (r *AssignmentReader) Close() error {
	if r == nil || r.closed {
		return nil
	}
	r.closed = true
	r.batch = nil
	if r.reader == nil {
		return nil
	}
	return r.reader.Close()
}

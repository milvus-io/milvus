// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package chain

import (
	"context"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/function/chain/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// MMRVectorReader reads the requested fields at the same ranked hits in one
// batch. Topks retains query boundaries. Returned fields are matched by ID.
type MMRVectorReader func(context.Context, *schemapb.SearchResultData, PhysicalRows, []int64) ([]*schemapb.FieldData, error)

type mmrProjection struct {
	fields map[string]*schemapb.FieldSchema
	read   MMRVectorReader
	page   *LimitOp
}

// BindMMRProjection defers vector reads until fusion has selected the top W.
// The chain and the read callback belong to this search request.
func (fc *FuncChain) BindMMRProjection(fields []*schemapb.FieldSchema, read MMRVectorReader) {
	for i, op := range fc.operators {
		mmr, ok := op.(*MMROp)
		if !ok {
			continue
		}
		projection := &mmrProjection{fields: make(map[string]*schemapb.FieldSchema, len(fields)), read: read}
		for _, field := range fields {
			projection.fields[field.GetName()] = field
		}
		// Only an adjacent Limit consumes a known prefix. A sort or filter
		// between MMR and Limit may still need any row in the window.
		if i+1 < len(fc.operators) {
			if page, ok := fc.operators[i+1].(*LimitOp); ok && page.offset >= 0 && page.limit >= 0 {
				projection.page = page
			}
		}
		mmr.projection = projection
		return
	}
}

// prefixSize bounds greedy work, leaving the actual page slice to Limit.
// A window shorter than offset has no visible rows for this query.
func (o *MMROp) prefixSize(n int) int {
	k := int64(n)
	if o.cfg.SelectCount > 0 {
		k = min(k, o.cfg.SelectCount)
	}
	if o.projection != nil && o.projection.page != nil {
		page := o.projection.page
		if page.offset >= k || page.limit == 0 {
			return 0
		}
		k = page.offset + min(page.limit, k-page.offset)
	}
	return int(k)
}

type mmrReadBatch struct {
	topks        []int64
	rows         int
	variableOnly bool
}

func (o *MMROp) readWindow(ctx *types.FuncContext, input *DataFrame, windows [][]int, cols *mmrColumns) error {
	hasFixed := false
	for i := range cols.fields {
		hasFixed = hasFixed || !cols.fields[i].sim.variableCost()
	}
	// All queries normally request the same columns. Split only when some
	// pages need variable-width costs but no fixed-width comparisons.
	var full mmrReadBatch
	cost := mmrReadBatch{variableOnly: true}
	for i, window := range windows {
		if len(window) < 2 {
			continue
		}
		batch := &full
		if hasFixed && (o.cfg.Lambda == 1 || o.prefixSize(len(window)) <= 1) {
			if !cols.variableCost {
				continue
			}
			batch = &cost
		}
		if batch.topks == nil {
			batch.topks = make([]int64, len(windows))
		}
		batch.topks[i] = int64(len(window))
		batch.rows += len(window)
	}
	if err := o.readBatch(ctx, input, windows, cols, full); err != nil {
		return err
	}
	return o.readBatch(ctx, input, windows, cols, cost)
}

func (o *MMROp) readBatch(ctx *types.FuncContext, input *DataFrame, windows [][]int, cols *mmrColumns, batch mmrReadBatch) error {
	if batch.rows == 0 {
		return nil
	}
	ranked := &schemapb.SearchResultData{
		NumQueries: int64(len(windows)), Topks: batch.topks, Scores: make([]float32, batch.rows),
	}
	rows := PhysicalRows{Segments: make([]int64, batch.rows), Offsets: make([]int64, batch.rows)}
	// Keep physical query indices intact in Topks, but don't allocate
	// empty Arrow arrays for queries absent from this batch.
	offsets := make([]int64, 1, len(windows)+1)
	row := 0
	for i, window := range windows {
		if batch.topks[i] == 0 {
			continue
		}
		if err := ctx.Context().Err(); err != nil {
			return err
		}
		scores := input.Column(types.ScoreFieldName).Chunk(i).(*array.Float32)
		segments := input.Column(segmentColumn).Chunk(i).(*array.Int64)
		positions := input.Column(offsetColumn).Chunk(i).(*array.Int64)
		for _, pos := range window {
			ranked.Scores[row] = scores.Value(pos)
			rows.Segments[row] = segments.Value(pos)
			rows.Offsets[row] = positions.Value(pos)
			row++
		}
		offsets = append(offsets, int64(row))
	}
	ids := make([]int64, 0, len(cols.fields))
	for i := range cols.fields {
		col := &cols.fields[i]
		if !batch.variableOnly || col.sim.variableCost() {
			ids = append(ids, col.field.GetFieldID())
		}
	}
	fields, err := o.projection.read(ctx.Context(), ranked, rows, ids)
	if err != nil {
		return err
	}
	byID := make(map[int64]*schemapb.FieldData, len(fields))
	for _, field := range fields {
		byID[field.GetFieldId()] = field
	}
	for i := range cols.fields {
		col := &cols.fields[i]
		if batch.variableOnly && !col.sim.variableCost() {
			continue
		}
		if err := ctx.Context().Err(); err != nil {
			return err
		}
		field := byID[col.field.GetFieldID()]
		if field == nil || field.GetType() != col.field.GetDataType() {
			return merr.WrapErrServiceInternalMsg("mmr: missing or invalid projected field %q (id %d)", col.field.GetName(), col.field.GetFieldID())
		}
		chunks, err := importVectorFieldData(field, col.field, offsets, ctx.Pool())
		if err != nil {
			return err
		}
		if len(chunks) == len(windows) {
			col.chunks = chunks
			continue
		}
		if col.chunks == nil {
			col.chunks = make([]arrow.Array, len(windows))
		}
		j := 0
		for q, count := range batch.topks {
			if count > 0 {
				col.chunks[q] = chunks[j]
				j++
			}
		}
	}
	return nil
}

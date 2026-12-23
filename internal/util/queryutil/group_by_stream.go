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

package queryutil

import (
	"context"
	"slices"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/agg"
	"github.com/milvus-io/milvus/internal/util/reduce/orderby"
	typeutil2 "github.com/milvus-io/milvus/internal/util/typeutil"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// unorderedGroups merges Query GROUP BY and global aggregate partials without
// depending on child arrival order, matching master's UnOrderedReduceStream.
type unorderedGroups struct {
	running     *agg.AggregationResult // Global aggregate only: one partial for all consumed Chunks.
	reducer     *agg.GroupAggReducer   // Validates partial columns and materializes typed empty results.
	keys        []int64                // Grouping field IDs; empty for global aggregation.
	aggregates  []*planpb.Aggregate    // Requested aggregate definitions for group-key ORDER BY position mapping.
	ops         []agg.AggregateBase    // Partial aggregate operations; AVG is already split into SUM and COUNT.
	buckets     map[uint64]*agg.Bucket // GROUP BY hash table; nil for global aggregation.
	template    []*schemapb.FieldData  // Zero-row column headers captured from the first non-empty group Chunk.
	totalGroups int64                  // Distinct groups accumulated across all consumed Chunks.
	maxGroups   int64                  // Enforced against totalGroups while accepting Chunks.
	groupLimit  int64                  // Unordered GROUP BY without aggregates caps distinct groups at Limit.
}

func newUnorderedGroups(req *internalpb.RetrieveRequest, schema *schemapb.CollectionSchema) (*unorderedGroups, error) {
	if schema == nil {
		return nil, merr.WrapErrServiceInternalMsg("aggregate Query requires a schema")
	}
	keys := req.GetGroupByFieldIds()
	g := &unorderedGroups{
		reducer:    agg.NewGroupAggReducer(keys, req.GetAggregates(), typeutil.Unlimited, schema),
		keys:       keys,
		aggregates: req.GetAggregates(),
		maxGroups:  paramtable.Get().CommonCfg.GroupByMaxGroups.GetAsInt64(),
	}
	if len(keys) > 0 && len(req.GetAggregates()) == 0 && len(req.GetOrderByFields()) == 0 && req.GetLimit() > 0 {
		g.groupLimit = req.GetLimit()
	}
	if len(keys) > 0 {
		g.buckets = make(map[uint64]*agg.Bucket)
	}
	for _, def := range req.GetAggregates() {
		op, err := agg.FromPB(def)
		if err != nil {
			return nil, err
		}
		g.ops = append(g.ops, op)
	}
	return g, nil
}

func (g *unorderedGroups) accept(chunk *internalpb.RetrieveResults) error {
	if len(chunk.FieldsData) == 0 { // Metadata-only Chunk.
		return nil
	}
	partial := agg.NewAggregationResult(chunk.FieldsData, 0)
	// The Batch reducer validates column counts and types against schema without copying a single partial.
	if _, err := g.reducer.Reduce(context.Background(), []*agg.AggregationResult{partial}); err != nil {
		return err
	}
	columns := make([]agg.FieldAccessor, len(chunk.FieldsData))
	for i, fd := range chunk.FieldsData {
		col, err := agg.NewFieldAccessor(fd.GetType())
		if err != nil {
			return err
		}
		col.SetVals(fd)
		if n := len(typeutil.GetFieldDataValidData(fd)); n != 0 && n != col.RowCount() {
			return merr.WrapErrServiceInternalMsg("aggregate column %d has %d validity entries for %d rows", i, n, col.RowCount())
		}
		columns[i] = col
		if col.RowCount() != columns[0].RowCount() {
			return merr.WrapErrServiceInternalMsg("aggregate partial has inconsistent column lengths")
		}
	}
	rowCount := columns[0].RowCount()
	numKeys := len(g.keys)
	if numKeys == 0 {
		if rowCount == 0 {
			return nil
		}
		if rowCount != 1 {
			return merr.WrapErrServiceInternalMsg("global aggregate partial has %d rows, expected one", rowCount)
		}
		inputs := []*agg.AggregationResult{partial}
		if g.running != nil {
			inputs = []*agg.AggregationResult{g.running, partial}
		}
		var err error
		g.running, err = g.reducer.Reduce(context.Background(), inputs)
		return err
	}
	if rowCount == 0 {
		return nil
	}
	if g.groupLimit > 0 && g.totalGroups >= g.groupLimit {
		return nil
	}
	if g.template == nil {
		g.template = typeutil.PrepareResultFieldData(chunk.FieldsData, 0)
	}
	colCount := len(columns)
	for row := 0; row < rowCount; row++ {
		values := make([]*agg.FieldValue, colCount)
		var hashVal uint64
		for col := 0; col < colCount; col++ {
			if col < numKeys {
				if col > 0 {
					hashVal = typeutil2.HashMix(hashVal, columns[col].Hash(row))
				} else {
					hashVal = columns[col].Hash(row)
				}
			}
			if columns[col].IsNullAt(row) {
				values[col] = agg.NewNullFieldValue()
			} else {
				values[col] = agg.NewFieldValue(columns[col].ValAt(row))
			}
		}
		newRow := agg.NewRow(values)
		bucket := g.buckets[hashVal]
		if bucket == nil {
			g.totalGroups++
			if g.totalGroups > g.maxGroups {
				return merr.WrapErrParameterInvalidMsg(
					"GROUP BY produced too many groups (%d). Add filters or increase common.groupBy.maxGroups (current: %d)",
					g.totalGroups, g.maxGroups)
			}
			bucket = agg.NewBucket()
			bucket.AddRow(newRow)
			g.buckets[hashVal] = bucket
			if g.groupLimit > 0 && g.totalGroups >= g.groupLimit {
				break
			}
		} else if rowIdx := bucket.Find(newRow, numKeys); rowIdx == agg.NONE {
			g.totalGroups++
			if g.totalGroups > g.maxGroups {
				return merr.WrapErrParameterInvalidMsg(
					"GROUP BY produced too many groups (%d). Add filters or increase common.groupBy.maxGroups (current: %d)",
					g.totalGroups, g.maxGroups)
			}
			bucket.AddRow(newRow)
			if g.groupLimit > 0 && g.totalGroups >= g.groupLimit {
				break
			}
		} else if err := bucket.Accumulate(newRow, rowIdx, numKeys, g.ops); err != nil {
			return err
		}
	}
	return nil
}

func (s *OrderedReduceStream) prepareGroups() error {
	g := s.groups
	if err := s.children.ReceiveUntilReady(func(int) bool { return false }, s.accept); err != nil {
		return err
	}
	var out *internalpb.RetrieveResults
	if len(g.keys) == 0 {
		if g.running == nil {
			empty, err := g.reducer.EmptyAggResult()
			if err != nil {
				return err
			}
			g.running = empty
		}
		out = agg.AggResult2internalResult(g.running)
	} else if g.totalGroups == 0 {
		empty, err := g.reducer.EmptyAggResult()
		if err != nil {
			return err
		}
		out = agg.AggResult2internalResult(empty)
	} else {
		fieldDatas := typeutil.PrepareResultFieldData(g.template, g.totalGroups)
		for _, bucket := range g.buckets {
			if err := agg.AssembleBucket(bucket, fieldDatas); err != nil {
				return err
			}
		}
		out = &internalpb.RetrieveResults{FieldsData: fieldDatas}
		if s.shard && len(s.orderBy) > 0 && s.remaining > 0 {
			// Match Batch safe-TopK pushdown (pipeline_builders.go): when ORDER BY
			// references only grouping keys, trimming locally to offset+limit is
			// exact and avoids inflating Proxy's distinct-group count against maxGroups.
			fields, err := orderby.ConvertFromPlanOrderByFields(s.orderBy, s.schema)
			if err != nil {
				return err
			}
			allGroupKeys := true
			for _, field := range fields {
				if !slices.Contains(g.keys, field.FieldID) {
					allGroupKeys = false
					break
				}
			}
			if allGroupKeys {
				fields, err = orderby.AppendGroupByTieBreakers(fields, g.keys, s.schema)
				if err != nil {
					return err
				}
				positions, err := ComputeGroupByOrderPositions(fields, g.keys, g.aggregates)
				if err != nil {
					return err
				}
				ordered, err := NewOrderByLimitOperatorWithPositions(fields, positions, s.remaining).Run(context.Background(), nil, out)
				if err != nil {
					return err
				}
				out = ordered[0].(*internalpb.RetrieveResults)
			}
		}
	}
	s.attachMetadata(out)
	g.running, g.buckets, g.template, g.reducer = nil, nil, nil, nil
	return SplitRetrieveResult(out, int(s.chunkBytes), func(chunk *internalpb.RetrieveResults) error {
		s.orderByChunks = append(s.orderByChunks, chunk)
		return nil
	})
}

func (s *OrderedReduceStream) recvGroups() (*internalpb.RetrieveResults, error) {
	if s.orderByChunks == nil {
		if err := s.prepareGroups(); err != nil {
			return nil, err
		}
	}
	chunk := s.orderByChunks[0]
	s.orderByChunks[0] = nil
	s.orderByChunks = s.orderByChunks[1:]
	s.finished = len(s.orderByChunks) == 0
	return chunk, nil
}

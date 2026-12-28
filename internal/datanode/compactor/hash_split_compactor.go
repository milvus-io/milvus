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
	"context"
	"fmt"
	"runtime"

	"github.com/apache/arrow/go/v17/arrow/array"
	"golang.org/x/sync/errgroup"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/datanode/taskcost"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/routing"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Compile the local projection of S's routing table before opening any readers.
// Only T1 and T2 are present: residues belonging to unrelated shards are
// deliberately unassigned and a source row in such a residue fails the task.
func compileHashSplitPlan(plan *datapb.CompactionPlan) (*routing.SplitTargets, error) {
	task := plan.GetSplitRouting()
	targets := task.GetTargets()
	source := task.GetSourceVchannel()
	if source == "" || source != plan.GetChannel() || len(targets) != 2 ||
		targets[0].GetVchannel() == "" || targets[1].GetVchannel() == "" ||
		targets[0].GetVchannel() == targets[1].GetVchannel() ||
		targets[0].GetVchannel() == source || targets[1].GetVchannel() == source {
		return nil, merr.WrapErrServiceInternalMsg("invalid source or targets for hash split plan %d", plan.GetPlanID())
	}

	inputs := plan.GetSegmentBinlogs()
	if len(inputs) == 0 {
		return nil, merr.WrapErrServiceInternalMsg("hash split plan %d has no inputs", plan.GetPlanID())
	}
	for _, input := range inputs {
		if input.GetCollectionID() <= 0 || input.GetCollectionID() != inputs[0].GetCollectionID() || input.GetPartitionID() != inputs[0].GetPartitionID() ||
			input.GetInsertChannel() != source || input.GetSplitTargetVchannel() != "" ||
			(input.GetLevel() != datapb.SegmentLevel_Legacy && input.GetLevel() != datapb.SegmentLevel_L1 && input.GetLevel() != datapb.SegmentLevel_L2) {
			return nil, merr.WrapErrServiceInternalMsg("hash split plan %d contains an ineligible source segment %d", plan.GetPlanID(), input.GetSegmentID())
		}
	}
	ids := plan.GetPreAllocatedSegmentIDs()
	if ids.GetBegin() <= 0 || ids.GetEnd()-ids.GetBegin() < 2 {
		return nil, merr.WrapErrServiceInternalMsg("hash split plan %d needs at least two segment IDs", plan.GetPlanID())
	}
	return routing.CompileSplitTargets(task.GetNewShardModulus(),
		targets[0].GetResidues(), targets[1].GetResidues())
}

// hashSplit streams all mixed segments of one partition through the ordinary
// per-source delete/TTL/schema/commit-timestamp pipeline. Each target's writer
// remains open across source segments so small inputs can form full outputs.
func (t *mixCompactionTask) hashSplit(ctx context.Context) ([]*datapb.CompactionSegment, error) {
	routes, err := compileHashSplitPlan(t.plan)
	if err != nil {
		return nil, err
	}
	schema := t.plan.GetSchema()
	pk, err := typeutil.GetPrimaryFieldSchema(schema)
	if err != nil {
		return nil, err
	}
	if pk.GetDataType() != schemapb.DataType_Int64 && pk.GetDataType() != schemapb.DataType_VarChar {
		return nil, merr.WrapErrServiceInternalMsg("unsupported hash split primary key type %s", pk.GetDataType())
	}

	// TEXT references and their logical-size totals cannot be shared after
	// repartitioning. Decode each source through its own manifest namespace.
	t.lobContext = compaction.NewLOBCompactionContext()
	t.lobContext.ForceRewriteAllAcrossPartitionBases(compaction.GetTEXTFieldIDsFromSchema(schema))
	t.estimatedOutputSegmentCount = max(2, t.estimatedOutputSegmentCount)
	opts := t.buildWriterOptions(ctx)

	ids := t.plan.GetPreAllocatedSegmentIDs()
	segmentIDs := allocator.NewLocalAllocator(ids.Begin+2, ids.End)
	logs := t.plan.GetPreAllocatedLogIDs()
	logIDs := allocator.NewLocalAllocator(logs.GetBegin(), logs.GetEnd())
	var writers [2]*MultiSegmentWriter
	var sinks [2]func(storage.Record) error
	readBasis := compactionReadBasis(t.plan)
	budget := taskcost.NewBudget(readBasis)
	writeBudget := budget.WriteBufferBytes(2)
	readBufferSize := budget.ReadBatchBytes(1)
	for i := range writers {
		alloc := NewCompactionAllocator(segmentIDs, logIDs)
		alloc.firstSegmentID = ids.Begin + int64(i)
		w, err := NewMultiSegmentWriter(ctx, t.binlogIO, alloc, t.targetSize, schema, t.compactionParams,
			t.maxRows, t.partitionID, t.collectionID, t.GetChannelName(), 4096, opts...)
		if err != nil {
			return nil, err
		}
		defer w.Abort()
		w.SetSegmentMaxRows(t.plan.GetMaxSegmentRows())
		w.setWriteBudget(writeBudget)
		writers[i], sinks[i] = w, w.Write
	}
	write := func(r storage.Record) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		return splitHashRecord(r, pk, schema, routes, sinks)
	}

	inputs := t.plan.GetSegmentBinlogs()
	mergeSorted := len(inputs) > 1 && compaction.CanMergeSort(t.plan, t.compactionParams)
	if mergeSorted {
		if err := t.hashSplitMergeSort(ctx, inputs, pk, schema, writeBudget, budget.ReadBatchBytes(len(inputs)), write); err != nil {
			return nil, err
		}
	} else {
		for i, seg := range inputs {
			input, err := t.prepareMixSegment(ctx, seg, pk, readBufferSize)
			if err != nil {
				return nil, err
			}
			_, _, err = t.writeSegmentTo(ctx, seg, input, write, pk, schema, nil, i)
			input.close()
			if err != nil {
				return nil, err
			}
		}
	}
	var outputs []*datapb.CompactionSegment
	for i, writer := range writers {
		if err := writer.Close(); err != nil {
			return nil, err
		}
		for _, output := range writer.GetCompactionSegments() {
			output.SplitTargetVchannel = t.plan.GetSplitRouting().GetTargets()[i].GetVchannel()
			// K-way merge sort over sorted inputs or a single sorted input preserves order.
			if mergeSorted {
				output.IsSorted = true
			} else if len(inputs) == 1 {
				output.IsSorted = inputs[0].GetIsSorted()
				output.IsSortedByNamespace = inputs[0].GetIsSortedByNamespace()
			}
			outputs = append(outputs, output)
		}
	}
	return outputs, nil
}

type hashSplitRecordWriter struct {
	write func(storage.Record) error
}

func (w hashSplitRecordWriter) Write(r storage.Record) error { return w.write(r) }
func (hashSplitRecordWriter) GetWrittenUncompressed() uint64 { return 0 }
func (hashSplitRecordWriter) Close() error                   { return nil }

func (t *mixCompactionTask) hashSplitMergeSort(
	ctx context.Context,
	inputs []*datapb.CompactionSegmentBinlogs,
	pk *schemapb.FieldSchema,
	schema *schemapb.CollectionSchema,
	writeBudget, mergeReadBudget int64,
	write func(storage.Record) error,
) error {
	sortByFields := t.sortByFieldIDs
	if len(sortByFields) == 0 {
		sortByFields = []int64{pk.GetFieldID()}
	}
	ttlFieldID := getTTLFieldID(schema)
	hasTTLField := ttlFieldID >= common.StartOfUserFieldID

	segmentReaders := make([]storage.RecordReader, len(inputs))
	defer func() {
		for _, r := range segmentReaders {
			if r != nil {
				_ = r.Close()
			}
		}
	}()
	segmentFilters := make([]compaction.EntityFilter, len(inputs))
	var loads errgroup.Group
	loads.SetLimit(runtime.GOMAXPROCS(0))
	for i, seg := range inputs {
		loads.Go(func() error {
			in, err := t.prepareMixSegment(ctx, seg, pk, mergeReadBudget)
			if err != nil {
				return err
			}
			materializer, err := NewRecordMaterializer(schema, schema.GetFunctions(), in.existingFields)
			if err != nil {
				in.close()
				return err
			}
			reader := newMaterializedRecordReader(in.reader, materializer)
			segmentReaders[i] = wrapReaderWithTimestampOverwrite(reader, seg.GetCommitTimestamp())
			segmentFilters[i] = compaction.NewEntityFilter(in.delta, t.plan.GetCollectionTtl(), t.currentTime, seg.GetCommitTimestamp())
			return nil
		})
	}
	if err := loads.Wait(); err != nil {
		return err
	}

	rowKeep := func(pkVal any, r storage.Record, ri, row int) bool {
		ts := r.Column(common.TimeStampField).(*array.Int64).Value(row)
		expireTs := int64(-1)
		if hasTTLField {
			if col := r.Column(ttlFieldID).(*array.Int64); col.IsValid(row) {
				expireTs = col.Value(row)
			}
		}
		return !segmentFilters[ri].Filtered(pkVal, uint64(ts), expireTs)
	}
	var predicate func(r storage.Record, ri, row int) bool
	if pk.GetDataType() == schemapb.DataType_Int64 {
		predicate = func(r storage.Record, ri, row int) bool {
			return rowKeep(r.Column(pk.GetFieldID()).(*array.Int64).Value(row), r, ri, row)
		}
	} else {
		predicate = func(r storage.Record, ri, row int) bool {
			return rowKeep(r.Column(pk.GetFieldID()).(*array.String).Value(row), r, ri, row)
		}
	}

	if _, err := storage.MergeSort(uint64(writeBudget), schema, segmentReaders, hashSplitRecordWriter{write: write}, predicate, sortByFields); err != nil {
		return err
	}
	var deltalogEntries, missingDeletes int
	for _, filter := range segmentFilters {
		deltalogEntries += filter.GetDeltalogDeleteCount()
		missingDeletes += filter.GetMissingDeleteCount()
	}
	collLabel := fmt.Sprint(t.collectionID)
	metrics.DataNodeCompactionDeleteCount.WithLabelValues(collLabel).Add(float64(deltalogEntries))
	metrics.DataNodeCompactionMissingDeleteCount.WithLabelValues(collLabel).Add(float64(missingDeletes))
	return nil
}

// Group contiguous runs from a columnar batch, writing at most once per target.
// Empty halves do not open a storage writer or produce a placeholder segment.
func splitHashRecord(r storage.Record, pk *schemapb.FieldSchema, schema *schemapb.CollectionSchema,
	routes *routing.SplitTargets, sinks [2]func(storage.Record) error,
) error {
	var hashAt func(int) (uint32, error)
	switch col := r.Column(pk.GetFieldID()).(type) {
	case *array.Int64:
		hashAt = func(i int) (uint32, error) { return typeutil.Hash32Int64(col.Value(i)) }
	case *array.String:
		hashAt = func(i int) (uint32, error) { return typeutil.HashString2Uint32(col.Value(i)), nil }
	default:
		return merr.WrapErrServiceInternalMsg("unexpected hash split primary key column %T", col)
	}
	var builders [2]*storage.RecordBuilder
	defer func() {
		for _, builder := range builders {
			if builder != nil {
				builder.Release()
			}
		}
	}()
	appendRun := func(target uint32, begin, end int) error {
		if builders[target] == nil {
			builders[target] = storage.NewRecordBuilder(schema)
		}
		return builders[target].Append(r, begin, end)
	}

	var previous uint32
	start := 0
	for i := range r.Len() {
		hash, err := hashAt(i)
		if err != nil {
			return err
		}
		target, ok := routes.LocateByHash(hash)
		if !ok {
			return merr.WrapErrServiceInternalMsg("source primary key hash %d is outside both split targets", hash)
		}
		if i > 0 && previous != target {
			if err := appendRun(previous, start, i); err != nil {
				return err
			}
			start = i
		}
		previous = target
	}
	if r.Len() == 0 {
		return nil
	}
	if start == 0 {
		return sinks[previous](r)
	}
	if err := appendRun(previous, start, r.Len()); err != nil {
		return err
	}
	for target, builder := range builders {
		out := builder.Build()
		err := sinks[target](out)
		out.Release()
		if err != nil {
			return err
		}
	}
	return nil
}

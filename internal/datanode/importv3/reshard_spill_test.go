// Licensed to the LF AI & Data foundation under one or more contributor
// license agreements. See the NOTICE file distributed with this work for
// additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

package importv3

import (
	"os"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datanode/importv2"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type reshardSortedWriter struct {
	testWriter
	path string
}

func (w *reshardSortedWriter) GetWrittenRowNum() int64 { return int64(len(w.values)) }

func (w *reshardSortedWriter) GetWrittenPaths(typeutil.UniqueID) string { return w.path }

func TestBucketSeparatesLayoutFromArrayExpansion(t *testing.T) {
	var b bucket
	for range 2 {
		b.indexRow(importv2.RowSize{Logical: 100, Buffered: 1006}, 200)
	}
	require.Equal(t, []fragmentSize{{rows: 2, bytes: 200, expansion: 1812}}, b.fragments)
}

func TestReshardReplayPreservesBucketShare(t *testing.T) {
	initReshardPipelineParams(t)
	fix := newReshardPipelineFixture()
	fix.schema = testSchema()
	plan := fix.plan(nil, 112)
	for i := 1; i < 16; i++ {
		plan.PartitionIds = append(plan.PartitionIds, int64(10+i))
	}
	req := fix.request(plan, 1)
	req.ReadBasisBytes = 1024
	policy, err := getReshardPolicy(req, plan, 0)
	require.NoError(t, err)
	require.EqualValues(t, 32, policy.write.writers.Share)
	require.True(t, policy.write.writers.Stage)
	require.Equal(t, 1, policy.write.writers.ReplayConcurrency(112))

	var sizes []int64
	var outputs []*reshardSortedWriter
	patch := mockey.Mock(newImportV3PackedRecordWriter).To(
		func(_ string, paths []string, _ *schemapb.CollectionSchema, size int64, _ *indexpb.StorageConfig, _ *indexcgopb.StoragePluginContext) (importV3PackedRecordWriter, error) {
			writer := &reshardSortedWriter{path: paths[0]}
			sizes = append(sizes, size)
			outputs = append(outputs, writer)
			return writer, nil
		}).Build()
	defer patch.UnPatch()

	w := newFragmentWriter(t.Context(), &policy.write, len(plan.PartitionIds))
	defer w.close()
	appendRows := func(partition int, ids ...int64) {
		data := fix.batch(ids...)
		data.Data[common.RowIDField] = &storage.Int64FieldData{Data: ids}
		src := importv2.NewRowBatch(policy.write.fragmentSchema, data)
		rows := make([]int, len(ids))
		for i := range rows {
			rows[i] = i
		}
		require.NoError(t, w.buckets[partition].append(w, src, rows))
	}
	// An exact fit goes to disk without opening a fragment writer.
	appendRows(0, 11, 10)
	appendRows(1, 8)
	appendRows(1, 4)
	require.DirExists(t, storage.OutputSpillRoot())
	require.Empty(t, sizes)
	appendRows(1, 6, 2, 7)
	appendRows(2, 30, 32, 31)
	// The 112-byte target splits the record containing keys 1 and 5.
	appendRows(1, 3, 1, 5, 9)
	for i := range w.buckets {
		require.NoError(t, w.buckets[i].Flush(&w.spill, nil))
		require.Empty(t, w.buckets[i].Records)
	}
	require.Empty(t, sizes)
	require.NoError(t, w.replay())
	require.Equal(t, []int64{32, 32, 32, 32}, sizes)
	require.Equal(t, []int64{10, 11}, outputs[0].values)
	require.Equal(t, []int64{1, 2, 3, 4, 6, 7, 8}, outputs[1].values)
	require.Equal(t, []int64{5, 9}, outputs[2].values)
	require.Equal(t, []int64{30, 31, 32}, outputs[3].values)
	require.Len(t, w.flushed, 4)
	for i, result := range w.flushed {
		require.EqualValues(t, i, result.descriptor.GetSeq())
		require.Equal(t, []int64{10, 11, 11, 12}[i], result.descriptor.GetPartitionId())
		require.EqualValues(t, len(outputs[i].values)*16, result.descriptor.GetLogicalBytes())
	}
}

func TestReshardReplayUsesFragmentTargetAndCleansUp(t *testing.T) {
	for _, tc := range []struct {
		name     string
		writeErr error
	}{
		{"success", nil},
		{"upload failure", merr.ErrIoTooManyRequests},
	} {
		t.Run(tc.name, func(t *testing.T) {
			initReshardPipelineParams(t)
			fix := newReshardPipelineFixture()
			fix.schema = testSchema()
			plan := fix.plan([]*internalpb.ImportFile{fix.source(1)}, 512)
			plan.Vchannels = []string{"a", "b", "c", "d"}
			req := fix.request(plan, 1)
			req.ReadBasisBytes = 1024
			// Equal keys route all 33 rows to one bucket. Four 128-byte pieces
			// make a full 512-byte sort, leaving one row for the next.
			reader := &scriptReader{batches: []*storage.InsertData{fix.batch(make([]int64, 33)...)}, size: 528}
			recorder := &reshardCallRecorder{
				onWrite: func(int, fragmentInput) error { return tc.writeErr },
			}
			mockReshardBoundaries(t, map[int64]reshardReaderBuilder{1: staticReshardReader(reader)}, recorder)
			err := executeReshardPlan(t.Context(), nil, req, plan, nil, nil, NewMetrics(1), nil, 0)
			if tc.writeErr != nil {
				require.ErrorIs(t, err, tc.writeErr)
				require.Empty(t, recorder.published)
			} else {
				require.NoError(t, err)
				require.Equal(t, []int64{32, 1}, recorder.rows)
				require.Len(t, recorder.published, 1)
			}
			entries, err := os.ReadDir(storage.OutputSpillRoot())
			require.NoError(t, err)
			require.Empty(t, entries)
		})
	}
}

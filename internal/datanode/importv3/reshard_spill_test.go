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

func TestReshardReplaySharesOneOutputAcrossBuckets(t *testing.T) {
	initReshardPipelineParams(t)
	fix := newReshardPipelineFixture()
	fix.schema = testSchema()
	plan := fix.plan(nil, 128)
	for i := 1; i < 16; i++ {
		plan.PartitionIds = append(plan.PartitionIds, int64(10+i))
	}
	req := fix.request(plan, 1)
	req.ReadBasisBytes = 1024
	policy, err := getReshardPolicy(req, plan, 0)
	require.NoError(t, err)
	require.EqualValues(t, 32, policy.write.bufferSize)
	require.EqualValues(t, 128, policy.write.replayBatchSize)
	require.EqualValues(t, 512, policy.replayBufferSize)

	// Only bucket 0 writes directly. All other writes share the replay
	// handoff. Keep the real IPC, sort, writer close and row validation.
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
		require.NoError(t, w.buckets[partition].append(w, 0, partition, src, rows))
	}
	// Two 16-byte rows fill a share. Only a third row forces a spill.
	appendRows(0, 11, 10)
	appendRows(1, 8)
	appendRows(1, 4)
	require.NoDirExists(t, storage.OutputSpillRoot())
	appendRows(1, 6, 2, 7)
	require.DirExists(t, storage.OutputSpillRoot())
	appendRows(2, 30, 32, 31)
	appendRows(1, 3, 1, 5, 9)
	for i := range w.buckets {
		require.NoError(t, w.buckets[i].flush(w, 0, i))
		require.Empty(t, w.buckets[i].Records)
	}
	require.NoError(t, w.wait())
	require.Equal(t, []int64{32}, sizes)
	require.NoError(t, w.replay(policy.replayBufferSize))
	require.Equal(t, []int64{32, 512, 512, 512}, sizes)
	require.Equal(t, []int64{10, 11}, outputs[0].values)
	require.Equal(t, []int64{1, 2, 3, 4, 5, 6, 7, 8}, outputs[1].values)
	require.Equal(t, []int64{9}, outputs[2].values)
	require.Equal(t, []int64{30, 31, 32}, outputs[3].values)
	require.Len(t, w.outcomes(), 4)
	for i, result := range w.outcomes() {
		require.EqualValues(t, i, result.descriptor.GetSeq())
		require.Equal(t, []int64{10, 11, 11, 12}[i], result.descriptor.GetPartitionId())
		require.EqualValues(t, len(outputs[i].values)*16, result.descriptor.GetLogicalBytes())
	}
}

func TestReshardReplayRespectsReadBatchAndCleansUp(t *testing.T) {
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
			// Equal keys route all 33 rows to one bucket. Each sort can
			// retain at most one 256-byte read batch (16 rows).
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
				require.Equal(t, []int64{16, 16, 1}, recorder.rows)
				require.Len(t, recorder.published, 1)
			}
			entries, err := os.ReadDir(storage.OutputSpillRoot())
			require.NoError(t, err)
			require.Empty(t, entries)
		})
	}
}

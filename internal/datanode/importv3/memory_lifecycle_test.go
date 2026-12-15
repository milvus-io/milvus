// Licensed to the LF AI & Data foundation under one or more contributor
// license agreements. See the NOTICE file distributed with this work for
// additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

package importv3

import (
	"context"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestPreImportFailureKeepsGrantUntilSiblingReturns(t *testing.T) {
	s := memoryScheduler(t, 8*memoryGiB)
	gate, release := memoryGate(t)
	readerStarted := make(chan struct{})
	canceled := make(chan struct{})
	readerReturned := make(chan struct{})
	patch := mockey.Mock((*preImportTask).countFile).To(
		func(_ *preImportTask, ctx context.Context, _ storage.ChunkManager, file *internalpb.ImportFile, _ int) (*datapb.ImportV3FileStats, error) {
			if file.GetId() == 2 {
				<-readerStarted
				return nil, merr.ErrIoTooManyRequests
			}
			close(readerStarted)
			defer close(readerReturned)
			<-ctx.Done()
			close(canceled)
			<-gate // emulate a reader whose native IO ignores cancellation
			return &datapb.ImportV3FileStats{}, nil
		}).Build()
	defer patch.UnPatch()
	task := NewPreImportTask(&datapb.PreImportRequest{
		TaskID: 1, TaskSlot: 128,
		ImportFiles: []*internalpb.ImportFile{{Id: 1, Paths: []string{"a.json"}}, {Id: 2, Paths: []string{"b.json"}}},
	}, nil, taskcommon.Resource{CPU: 1, Memory: 6 * memoryGiB})
	submitAdmit(t, s, task)
	select {
	case <-canceled:
	case <-time.After(5 * time.Second):
		t.Fatal("later file failure did not cancel the first reader")
	}
	require.Equal(t, 6*memoryGiB, s.Resource().Memory)
	release()
	<-readerReturned
	waitSnapshot(t, s, 1, PreImportV3RunID, datapb.ImportTaskStateV2_Retry)
	require.Eventually(t, func() bool { return s.Resource().Memory == 0 }, time.Second, time.Millisecond)
}

func TestMemoryAdmissionFragmentCleanupDrainsAfterFutureError(t *testing.T) {
	gate, release := memoryGate(t)
	started := make(chan struct{})
	writer := newFragmentWriter(t.Context(), nil, 2)
	require.NoError(t, writer.buckets[0].commits.Seal(func() (*fragmentOutcome, error) {
		return nil, merr.ErrIoTooManyRequests
	}))
	require.NoError(t, writer.buckets[1].commits.Seal(func() (*fragmentOutcome, error) {
		close(started)
		<-gate
		return nil, nil
	}))
	finished := make(chan struct{})
	go func() { writer.close(); close(finished) }()
	<-started
	select {
	case <-finished:
		t.Fatal("cleanup returned while a fragment writer still owned its inputs")
	case <-time.After(100 * time.Millisecond):
	}
	release()
	select {
	case <-finished:
	case <-time.After(5 * time.Second):
		t.Fatal("fragment cleanup did not finish")
	}
}

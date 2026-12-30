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
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
)

type abortTrackingBinlogWriter struct {
	BinlogRecordWriter
	writeErr        error
	closed, aborted int
}

func (w *abortTrackingBinlogWriter) Write(Record) error { return w.writeErr }
func (w *abortTrackingBinlogWriter) Close() error       { w.closed++; return nil }
func (w *abortTrackingBinlogWriter) Abort()             { w.aborted++ }

func TestClusterStatsWriterAbort(t *testing.T) {
	original := mergeSortTestRec(t, map[FieldID][]int64{100: {1, 2}}, nil)
	defer original.Release()
	rec, err := WithRecordVectorClusterData(original, &VectorClusterRecordData{
		FieldID: 101, GroupID: 9, Stats: VectorClusterStats{ClusterIDs: []int32{3, 4}},
	})
	require.NoError(t, err)
	for _, action := range []string{"abort", "write error then abort", "write error then close"} {
		t.Run(action, func(t *testing.T) {
			inner := &abortTrackingBinlogWriter{}
			w := &clusterStatsWriter{BinlogRecordWriter: inner}
			require.NoError(t, w.Write(rec))
			require.Len(t, w.pendingIDs, 2)
			if action != "abort" {
				inner.writeErr = errors.New("upload timed out")
				require.ErrorIs(t, w.Write(rec), inner.writeErr)
			}
			if action == "write error then close" {
				require.ErrorIs(t, w.Close(), inner.writeErr)
			} else {
				AbortBinlogWriter(w)
			}
			require.Equal(t, 1, inner.aborted)
			require.Empty(t, w.pendingIDs)
			require.Nil(t, GetWriterVectorClusterLogs(w))
			require.Error(t, w.Write(rec))
			AbortBinlogWriter(w)
			if inner.writeErr != nil {
				require.ErrorIs(t, w.Close(), inner.writeErr)
			} else {
				require.Error(t, w.Close())
			}
			require.Equal(t, 1, inner.aborted)
			require.Zero(t, inner.closed)
		})
	}
}

func TestClusterStatsWriterAbortAfterClose(t *testing.T) {
	inner := &abortTrackingBinlogWriter{}
	w := &clusterStatsWriter{BinlogRecordWriter: inner}
	require.NoError(t, w.Close())
	AbortBinlogWriter(w)
	require.NoError(t, w.Close())
	require.Equal(t, 1, inner.closed)
	require.Zero(t, inner.aborted)
}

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
	"testing/synctest"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
)

func TestOutputCommitsWaitAtHandoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var commits OutputCommits[int]
		release := make(chan struct{})
		require.NoError(t, commits.Seal(func() (int, error) {
			<-release
			return 1, nil
		}))

		// The producer can fill the second buffer but cannot hand it off yet.
		handedOff := make(chan error, 1)
		started := make(chan struct{})
		go func() {
			handedOff <- commits.Seal(func() (int, error) {
				close(started)
				return 2, nil
			})
		}()
		synctest.Wait()
		require.Empty(t, handedOff)
		select {
		case <-started:
			t.Fatal("two writes ran concurrently for one destination")
		default:
		}
		close(release)
		require.NoError(t, <-handedOff)
		results, err := commits.Wait()
		require.NoError(t, err)
		require.Equal(t, []int{1, 2}, results)
	})
}

func TestOutputCommitsRejectAfterFailure(t *testing.T) {
	var commits OutputCommits[int]
	failure := errors.New("close failed")
	require.NoError(t, commits.Seal(func() (int, error) { return 1, failure }))
	require.ErrorIs(t, commits.Seal(func() (int, error) {
		t.Error("failed handoff transferred ownership")
		return 2, nil
	}), failure)
	results, err := commits.Wait()
	require.ErrorIs(t, err, failure)
	require.Nil(t, results)

	require.NoError(t, commits.Seal(func() (int, error) { return 3, nil }))
	results, err = commits.Wait()
	require.NoError(t, err)
	require.Equal(t, []int{3}, results)
}

func TestOutputCommitsPanicFailsWrite(t *testing.T) {
	var commits OutputCommits[int]
	require.NoError(t, commits.Seal(func() (int, error) { panic("failed upload") }))
	results, err := commits.Wait()
	require.ErrorContains(t, err, "failed upload")
	require.Nil(t, results)
}

func TestRecordOutputRetainsUntilWriteCompletes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		record := &countedRecord{Record: mergeSortTestRec(t, map[FieldID][]int64{100: {1, 2}}, nil), live: 1}
		var output RecordOutput
		release := make(chan struct{})
		require.NoError(t, output.Write(record, func(r Record) error {
			<-release
			require.Equal(t, 2, r.Len())
			return nil
		}))
		record.Release()
		require.Equal(t, 1, record.live)
		close(release)
		require.NoError(t, output.Wait())
		require.Zero(t, record.live)
	})
}

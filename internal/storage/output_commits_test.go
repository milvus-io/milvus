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

func TestOutputCommitsOverlapInOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var commits OutputCommits[int]

		first := make(chan struct{})
		second := make(chan struct{})
		started := make(chan int, 3)
		commits.Seal(func() (int, error) {
			started <- 1
			<-first
			return 1, nil
		})
		commits.Seal(func() (int, error) {
			started <- 2
			<-second
			return 2, nil
		})
		commits.Seal(func() (int, error) {
			started <- 3
			return 3, nil
		})
		synctest.Wait()
		require.Len(t, started, 3)
		close(second)
		close(first)
		results, err := commits.Wait()
		require.NoError(t, err)
		require.Equal(t, []int{1, 2, 3}, results)
	})
}

func TestOutputCommitsWaitDrainsAfterError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var commits OutputCommits[int]

		failure := errors.New("close failed")
		commits.Seal(func() (int, error) { return 1, failure })
		release := make(chan struct{})

		commits.Seal(func() (int, error) {
			<-release
			return 2, nil
		})

		done := make(chan struct{})
		var results []int
		var err error
		go func() {
			results, err = commits.Wait()
			close(done)
		}()
		synctest.Wait()
		select {
		case <-done:
			t.Fatal("Wait returned before the remaining output closed")
		default:
		}
		close(release)
		<-done
		require.ErrorIs(t, err, failure)
		require.Nil(t, results)

		commits.Seal(func() (int, error) { return 3, nil })
		results, err = commits.Wait()
		require.NoError(t, err)
		require.Equal(t, []int{3}, results)
	})
}

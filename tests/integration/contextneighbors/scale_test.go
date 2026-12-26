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

//go:build test

package contextneighbors

import (
	"context"
	"slices"
	"sync"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/proxy"
	"github.com/milvus-io/milvus/internal/util/queryutil/neighbors"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/tests/integration"
)

type scaleSample struct {
	duration   time.Duration
	projection *milvuspb.QueryResults
	result     *neighbors.Result[int64]
	stats      proxy.NeighborReadStats
	err        error
}

func runScale(ctx context.Context, s *contextSuite, node *proxy.Proxy, name string) {
	defer mlog.SetLevel(mlog.GetLevel())
	mlog.SetLevel(mlog.WarnLevel)
	var groups [4][]int64
	for id := int64(100); id < 3*scaleBatchSize; id++ {
		g := scaleTopic(id)
		if g < 4 {
			groups[g] = append(groups[g], id)
		}
	}
	for i, rows := range groups {
		slices.SortFunc(rows, compareEvents)
		require.Len(s.T(), rows, []int{300, 2400, 7800, 24000}[i])
	}
	for _, rows := range groups {
		n := 3
		if len(rows) == 24000 {
			n = 4
		}
		scaleCase(ctx, s, node, name, rows, 16, n)
	}
}

func scaleCase(ctx context.Context, s *contextSuite, node *proxy.Proxy, name string, rows []int64, workers, n int) {
	t := s.T()
	samples := 64
	batches := make([][]int64, samples)
	for i := range batches {
		for j := 0; j < n; j++ {
			pos := 7 + (i*101+j*(len(rows)-14)/n)%(len(rows)-14)
			batches[i] = append(batches[i], rows[pos])
		}
	}
	read := func(ids []int64) scaleSample {
		start := time.Now()
		result, projection, stats, err := node.ReadNeighborsForTest(ctx, name, integration.Int64Field, ids, nil)
		return scaleSample{time.Since(start), projection, result, stats, err}
	}
	warm := read(batches[0])
	require.NoError(t, warm.err)
	t.Logf("warm c=%d group=%d n=%d calls=%d", workers, len(rows), n, warm.stats.Calls)
	results := make([]scaleSample, samples)
	var wg, ready sync.WaitGroup
	ready.Add(workers)
	gate := make(chan struct{})
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ready.Done()
			<-gate
			for j := i; j < samples; j += workers {
				results[j] = read(batches[j])
			}
		}()
	}
	ready.Wait()
	start := time.Now()
	close(gate)
	wg.Wait()
	elapsed := time.Since(start)
	var calls, total, bytes int
	times := make([]time.Duration, samples)
	for i, sample := range results {
		require.NoError(t, sample.err)
		require.Len(t, sample.result.Slots, n)
		fields := map[string][]int64{}
		for _, f := range sample.projection.GetFieldsData() {
			fields[f.FieldName] = f.GetScalars().GetLongData().GetData()
		}
		require.Equal(t, sample.result.Rows, fields[integration.Int64Field])
		for _, field := range []string{"topic", "stamp", "priority"} {
			require.Len(t, fields[field], len(sample.result.Rows))
		}
		for j, id := range sample.result.Rows {
			require.Equal(t, scaleTopic(id), fields["topic"][j])
			require.Equal(t, id%11, fields["stamp"][j])
			require.Equal(t, id%3, fields["priority"][j])
		}
		times[i] = sample.duration
		calls += sample.stats.Calls
		total += sample.stats.Rows
		bytes += sample.stats.Bytes
		for j, slot := range sample.result.Slots {
			id := batches[i][j]
			require.True(t, slot.Found)
			require.Equal(t, id, slot.ID)
			pos := slices.Index(rows, id)
			require.Len(t, slot.Before, 7)
			require.Len(t, slot.After, 7)
			for k := 0; k < 7; k++ {
				require.Equal(t, rows[pos-7+k], sample.result.Rows[slot.Before[k]])
				require.Equal(t, rows[pos+1+k], sample.result.Rows[slot.After[k]])
			}
		}
	}
	slices.Sort(times)
	t.Logf("scale c=%d group=%d n=%d samples=%d p50=%d p95=%d ops=%.2f calls=%d rows=%d bytes=%d", workers, len(rows), n, samples, times[(samples-1)/2].Milliseconds(), times[(samples*95+99)/100-1].Milliseconds(), float64(samples)/elapsed.Seconds(), calls/samples, total/samples, bytes/samples)
}

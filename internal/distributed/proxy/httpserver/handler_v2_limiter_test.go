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

package httpserver

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/proxy"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type fixedLimiter struct {
	err error
}

func (l *fixedLimiter) Check(dbID int64, collectionIDToPartIDs map[int64][]int64, rt internalpb.RateType, n int) error {
	return l.err
}

func (l *fixedLimiter) Alloc(ctx context.Context, dbID int64, collectionIDToPartIDs map[int64][]int64, rt internalpb.RateType, n int) error {
	return l.err
}

type limitedProxy struct {
	mockProxyComponent
	metaCache  proxy.Cache
	limiter    types.Limiter
	limiterErr error
}

// Without a meta cache CheckLimiter cannot resolve the request and lets it pass.
func (p *limitedProxy) GetMetaCache() proxy.Cache {
	return p.metaCache
}

func (p *limitedProxy) GetRateLimiter() (types.Limiter, error) {
	return p.limiter, p.limiterErr
}

// requestCount sums milvus_proxy_req_count over every series of one method,
// keyed by "status/cause".
func requestCount(t *testing.T, method string) map[string]float64 {
	ch := make(chan prometheus.Metric, 1024)
	go func() {
		metrics.ProxyFunctionCall.Collect(ch)
		close(ch)
	}()
	out := map[string]float64{}
	for m := range ch {
		pb := &dto.Metric{}
		require.NoError(t, m.Write(pb))
		labels := map[string]string{}
		for _, l := range pb.GetLabel() {
			labels[l.GetName()] = l.GetValue()
		}
		if labels["function_name"] != method {
			continue
		}
		out[labels["status"]+"/"+labels["cause"]] += pb.GetCounter().GetValue()
	}
	return out
}

func countDelta(before, after map[string]float64) map[string]float64 {
	delta := map[string]float64{}
	for k, v := range after {
		if d := v - before[k]; d != 0 {
			delta[k] = d
		}
	}
	return delta
}

// A request that the REST v2 limiter check refuses must land in the same
// milvus_proxy_req_count series as on the gRPC path, where the rate limit
// interceptor returns the limiter's response: a rate limit is status="retry".
func TestRestV2LimiterRejectionMetricLabel(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "true")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)

	const method = "CreateDatabase"
	path := versionalV2(DataBaseCategory, CreateAction)
	require.Equal(t, method, routeToMethod[path])

	post := func(pxy *limitedProxy) (*ReturnErrMsg, map[string]float64) {
		pxy.metaCache = proxy.NewMockCache(t)
		before := requestCount(t, method)
		w := postJSONBody(initHTTPServerV2(pxy, false), path, `{"dbName": "limited"}`)
		require.Equal(t, http.StatusOK, w.Code)
		body := &ReturnErrMsg{}
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), body))
		return body, countDelta(before, requestCount(t, method))
	}

	t.Run("rate limit counts as retry", func(t *testing.T) {
		body, delta := post(&limitedProxy{limiter: &fixedLimiter{err: merr.WrapErrServiceRateLimit(10.5)}})
		// the HTTP response is unchanged: one body, the REST rate limit code
		assert.Equal(t, merr.Code(merr.ErrHTTPRateLimit), body.Code)
		assert.Contains(t, body.Message, "rate limit exceeded")
		assert.Equal(t, map[string]float64{
			metrics.TotalLabel + "/" + metrics.CauseNA: 1,
			metrics.RetryLabel + "/" + metrics.CauseNA: 1,
		}, delta)
	})

	t.Run("quota exceeded counts as a failure, not a retry", func(t *testing.T) {
		body, delta := post(&limitedProxy{limiter: &fixedLimiter{err: merr.WrapErrServiceQuotaExceeded("disk quota exceeded")}})
		assert.Equal(t, merr.Code(merr.ErrHTTPRateLimit), body.Code)
		assert.Equal(t, float64(1), delta[metrics.TotalLabel+"/"+metrics.CauseNA])
		assert.Zero(t, delta[metrics.RetryLabel+"/"+metrics.CauseNA])
		assert.Zero(t, delta[metrics.RejectedLabel+"/"+metrics.CauseSystem])
		assert.Len(t, delta, 2)
	})

	t.Run("limiter unavailable stays a system rejection", func(t *testing.T) {
		body, delta := post(&limitedProxy{limiterErr: merr.WrapErrServiceInternal("no limiter")})
		assert.Equal(t, merr.Code(merr.ErrHTTPRateLimit), body.Code)
		assert.Equal(t, map[string]float64{
			metrics.TotalLabel + "/" + metrics.CauseNA:        1,
			metrics.RejectedLabel + "/" + metrics.CauseSystem: 1,
		}, delta)
	})
}

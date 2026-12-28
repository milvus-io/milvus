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

package tencent

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func resetGlobalOIDCProviders() {
	globalOIDCProvidersMu.Lock()
	globalOIDCProviders = make(map[oidcConfig]*CredentialProvider)
	globalOIDCProvidersMu.Unlock()
}

func clearTencentEnv(t *testing.T) {
	t.Helper()
	for _, k := range []string{
		envRegion,
		envRoleArn,
		envProviderID,
		envWebIdentityTokenFile,
		envRoleSessionName,
		envSTSEndpoint,
		envSTSEndpointFallback,
		envDurationSeconds,
	} {
		t.Setenv(k, "")
		_ = os.Unsetenv(k)
	}
}

func writeTempTokenFile(t *testing.T, content string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "tke-oidc-token")
	require.NoError(t, os.WriteFile(p, []byte(content), 0o600))
	return p
}

func makeTencentSTSJSON(ak, sk, token string, exp time.Time, reqID string) []byte {
	b, _ := json.Marshal(map[string]any{
		"Response": map[string]any{
			"Credentials": map[string]string{
				"TmpSecretId":  ak,
				"TmpSecretKey": sk,
				"Token":        token,
			},
			"ExpiredTime": exp.UTC().Unix(),
			"Expiration":  exp.UTC().Format(time.RFC3339),
			"RequestId":   reqID,
		},
	})
	return b
}

func makeTencentSTSErrorJSON(code, message, reqID string) []byte {
	b, _ := json.Marshal(map[string]any{
		"Response": map[string]any{
			"Error": map[string]string{
				"Code":    code,
				"Message": message,
			},
			"RequestId": reqID,
		},
	})
	return b
}

func newTestProvider(endpoint, tokenFile string, nowFn func() time.Time, randFn func() float64, client *http.Client) *CredentialProvider {
	p := newOIDCCredentialProvider(oidcConfig{
		region:          "ap-beijing",
		roleArn:         "qcs::cam::uin/1000001:roleName/milvus-role",
		providerID:      "cls-provider-id",
		tokenFile:       tokenFile,
		roleSessionName: defaultRoleSessionName,
		endpoint:        endpoint,
		durationSeconds: defaultDurationSeconds,
	})
	p.nowFunc = nowFn
	p.randFloatFunc = randFn
	if client != nil {
		p.httpClient = client
	}
	return p
}

func waitForInflight(p *CredentialProvider) {
	p.refreshMu.Lock()
	call := p.inflight
	p.refreshMu.Unlock()
	if call != nil {
		<-call.done
	}
}

func Test_NewMinioClient(t *testing.T) {
	resetGlobalOIDCProviders()
	t.Cleanup(resetGlobalOIDCProviders)

	t.Run("ak sk ok", func(t *testing.T) {
		minioCli, err := NewMinioClient("xxx.cos.ap-beijing.myqcloud.com", &minio.Options{
			Creds:  credentials.NewStaticV2("ak", "sk", ""),
			Secure: true,
		})
		assert.NoError(t, err)
		assert.Equal(t, "https", minioCli.EndpointURL().Scheme)
	})

	t.Run("iam failed", func(t *testing.T) {
		clearTencentEnv(t)
		_, err := NewMinioClient("", nil)
		require.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrIoInvalidCredentials)
	})

	t.Run("iam fail fast on each missing required env", func(t *testing.T) {
		required := []string{envRegion, envRoleArn, envProviderID, envWebIdentityTokenFile}
		for _, missing := range required {
			t.Run("missing_"+missing, func(t *testing.T) {
				clearTencentEnv(t)
				t.Setenv(envRegion, "ap-beijing")
				t.Setenv(envRoleArn, "qcs::cam::uin/1:roleName/test")
				t.Setenv(envProviderID, "pid-1")
				t.Setenv(envWebIdentityTokenFile, "/var/run/secrets/token")
				t.Setenv(missing, "")

				_, err := NewCredentialProvider()
				require.Error(t, err)
				assert.ErrorIs(t, err, merr.ErrIoInvalidCredentials)
				assert.Contains(t, err.Error(), missing)
			})
		}
	})

	t.Run("iam singleton dedup and distinct config keys", func(t *testing.T) {
		clearTencentEnv(t)
		t.Setenv(envRegion, "ap-beijing")
		t.Setenv(envRoleArn, "qcs::cam::uin/1:roleName/test")
		t.Setenv(envProviderID, "pid-1")
		t.Setenv(envWebIdentityTokenFile, "/var/run/secrets/token")

		p1, err := NewCredentialProvider()
		require.NoError(t, err)
		p2, err := NewCredentialProvider()
		require.NoError(t, err)
		assert.Same(t, p1, p2, "identical TKE config must return singleton provider")

		// Changing role ARN creates a distinct singleton entry.
		t.Setenv(envRoleArn, "qcs::cam::uin/1:roleName/other")
		p3, err := NewCredentialProvider()
		require.NoError(t, err)
		assert.NotSame(t, p1, p3)

		// Default address uses cos.<region>.myqcloud.com with HTTPS.
		minioCli, err := NewMinioClient("", &minio.Options{Region: "ap-beijing"})
		require.NoError(t, err)
		assert.Equal(t, "cos.ap-beijing.myqcloud.com", minioCli.EndpointURL().Host)
		assert.Equal(t, "https", minioCli.EndpointURL().Scheme)
	})

	t.Run("endpoint and duration env parsing", func(t *testing.T) {
		clearTencentEnv(t)
		t.Setenv(envRegion, "ap-beijing")
		t.Setenv(envRoleArn, "qcs::cam::uin/1:roleName/test")
		t.Setenv(envProviderID, "pid-1")
		t.Setenv(envWebIdentityTokenFile, "/var/run/secrets/token")
		t.Setenv(envSTSEndpoint, "sts.internal.tencentcloudapi.com/")
		t.Setenv(envDurationSeconds, "21600")

		cfg, err := resolveOIDCConfigFromEnv()
		require.NoError(t, err)
		assert.Equal(t, "https://sts.internal.tencentcloudapi.com", cfg.endpoint)
		assert.Equal(t, int64(21600), cfg.durationSeconds)
		assert.Equal(t, defaultRoleSessionName, cfg.roleSessionName)

		// Fallback endpoint env var works when TKE_STS_ENDPOINT is unset.
		t.Setenv(envSTSEndpoint, "")
		t.Setenv(envSTSEndpointFallback, "http://127.0.0.1:8080/")
		cfg, err = resolveOIDCConfigFromEnv()
		require.NoError(t, err)
		assert.Equal(t, "http://127.0.0.1:8080", cfg.endpoint)

		// Invalid TKE_DURATION_SECONDS warns and defaults to 7200.
		for _, bad := range []string{"not-a-number", "899", "43201", "-100"} {
			t.Setenv(envDurationSeconds, bad)
			cfg, err = resolveOIDCConfigFromEnv()
			require.NoError(t, err)
			assert.Equal(t, defaultDurationSeconds, cfg.durationSeconds, "invalid duration %q must fall back to 7200", bad)
		}
	})
}

func TestCredentialProvider_WireProtocolAndHeaders(t *testing.T) {
	baseNow := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	tokenFile := writeTempTokenFile(t, "  my-projected-jwt-token\n")

	var gotMethod, gotPath, gotAuth, gotContentType, gotAction, gotVersion, gotRegion, gotTimestamp, gotLang string
	var gotReq assumeRoleWithWebIdentityRequest

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod = r.Method
		gotPath = r.URL.Path
		gotAuth = r.Header.Get("Authorization")
		gotContentType = r.Header.Get("Content-Type")
		gotAction = r.Header.Get("X-TC-Action")
		gotVersion = r.Header.Get("X-TC-Version")
		gotRegion = r.Header.Get("X-TC-Region")
		gotTimestamp = r.Header.Get("X-TC-Timestamp")
		gotLang = r.Header.Get("X-TC-Language")
		require.NoError(t, json.NewDecoder(r.Body).Decode(&gotReq))

		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(makeTencentSTSJSON("AKID_WIRE_1", "SK_WIRE_1", "TOK_WIRE_1", baseNow.Add(2*time.Hour), "req-wire-1"))
	}))
	defer srv.Close()

	p := newTestProvider(srv.URL, tokenFile, func() time.Time { return baseNow }, func() float64 { return 0.5 }, srv.Client())
	v, err := p.Retrieve()
	require.NoError(t, err)
	assert.Equal(t, "AKID_WIRE_1", v.AccessKeyID)
	assert.Equal(t, "SK_WIRE_1", v.SecretAccessKey)
	assert.Equal(t, "TOK_WIRE_1", v.SessionToken)
	assert.Equal(t, credentials.SignatureV4, v.SignerType)

	assert.Equal(t, http.MethodPost, gotMethod)
	assert.Equal(t, "/", gotPath)
	assert.Equal(t, "SKIP", gotAuth)
	assert.Equal(t, "application/json", gotContentType)
	assert.Equal(t, "AssumeRoleWithWebIdentity", gotAction)
	assert.Equal(t, "2018-08-13", gotVersion)
	assert.Equal(t, "ap-beijing", gotRegion, "X-TC-Region must reflect TKE_REGION, not hardcoded ap-guangzhou")
	assert.Equal(t, fmt.Sprintf("%d", baseNow.Unix()), gotTimestamp)
	assert.Equal(t, "en-US", gotLang)

	assert.Equal(t, "cls-provider-id", gotReq.ProviderID)
	assert.Equal(t, "my-projected-jwt-token", gotReq.WebIdentityToken)
	assert.Equal(t, "qcs::cam::uin/1000001:roleName/milvus-role", gotReq.RoleArn)
	assert.Equal(t, defaultRoleSessionName, gotReq.RoleSessionName)
	assert.Equal(t, int64(7200), gotReq.DurationSeconds)
}

func TestCredentialProvider_ExpirationParsing(t *testing.T) {
	baseNow := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	tokenFile := writeTempTokenFile(t, "jwt")

	t.Run("falls back to ExpiredTime when Expiration is empty", func(t *testing.T) {
		wantExp := baseNow.Add(2 * time.Hour)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = fmt.Fprintf(w, `{"Response":{"Credentials":{"TmpSecretId":"AK1","TmpSecretKey":"SK1","Token":"T1"},"ExpiredTime":%d,"RequestId":"r1"}}`, wantExp.Unix())
		}))
		defer srv.Close()

		p := newTestProvider(srv.URL, tokenFile, func() time.Time { return baseNow }, func() float64 { return 0.0 }, srv.Client())
		v, err := p.Retrieve()
		require.NoError(t, err)
		assert.Equal(t, wantExp, v.Expiration)
	})

	t.Run("chooses earlier timestamp when both Expiration and ExpiredTime are present", func(t *testing.T) {
		earlier := baseNow.Add(1 * time.Hour)
		later := baseNow.Add(2 * time.Hour)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = fmt.Fprintf(w, `{"Response":{"Credentials":{"TmpSecretId":"AK1","TmpSecretKey":"SK1","Token":"T1"},"ExpiredTime":%d,"Expiration":%q,"RequestId":"r2"}}`,
				earlier.Unix(), later.Format(time.RFC3339))
		}))
		defer srv.Close()

		p := newTestProvider(srv.URL, tokenFile, func() time.Time { return baseNow }, func() float64 { return 0.0 }, srv.Client())
		v, err := p.Retrieve()
		require.NoError(t, err)
		assert.Equal(t, earlier, v.Expiration)
	})
}

func TestCredentialProvider_ErrorClassification(t *testing.T) {
	baseNow := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	tokenFile := writeTempTokenFile(t, "jwt")

	tests := []struct {
		name         string
		status       int
		body         []byte
		wantErr      error
		retryable    bool
		nonRetryable bool
		wantSubstr   string
	}{
		{
			name:         "http 200 RequestLimitExceeded",
			status:       http.StatusOK,
			body:         makeTencentSTSErrorJSON("RequestLimitExceeded", "Your current request times equals to or exceeds the frequency limit.", "req-rl-1"),
			wantErr:      merr.ErrIoTooManyRequests,
			retryable:    true,
			nonRetryable: false,
			wantSubstr:   "req-rl-1",
		},
		{
			name:         "http 200 RequestLimitExceeded.UinLimitExceeded",
			status:       http.StatusOK,
			body:         makeTencentSTSErrorJSON("RequestLimitExceeded.UinLimitExceeded", "uin throttled", "req-rl-2"),
			wantErr:      merr.ErrIoTooManyRequests,
			retryable:    true,
			nonRetryable: false,
			wantSubstr:   "RequestLimitExceeded.UinLimitExceeded",
		},
		{
			name:         "http 200 LimitExceeded",
			status:       http.StatusOK,
			body:         makeTencentSTSErrorJSON("LimitExceeded.Quota", "quota exceeded", "req-rl-3"),
			wantErr:      merr.ErrIoTooManyRequests,
			retryable:    true,
			nonRetryable: false,
		},
		{
			name:         "http 200 InvalidParameter.OverLimit checked before generic InvalidParameter",
			status:       http.StatusOK,
			body:         makeTencentSTSErrorJSON("InvalidParameter.OverLimit", "frequency limit exceeded", "req-rl-4"),
			wantErr:      merr.ErrIoTooManyRequests,
			retryable:    true,
			nonRetryable: false,
			wantSubstr:   "InvalidParameter.OverLimit",
		},
		{
			name:         "http 429 plain text",
			status:       http.StatusTooManyRequests,
			body:         []byte("too many requests"),
			wantErr:      merr.ErrIoTooManyRequests,
			retryable:    true,
			nonRetryable: false,
		},
		{
			name:         "http 200 InternalError",
			status:       http.StatusOK,
			body:         makeTencentSTSErrorJSON("InternalError.Backend", "backend error", "req-5xx-1"),
			wantErr:      merr.ErrServiceUnavailable,
			retryable:    true,
			nonRetryable: false,
		},
		{
			name:         "http 200 ResourceUnavailable",
			status:       http.StatusOK,
			body:         makeTencentSTSErrorJSON("ResourceUnavailable.Busy", "resource busy", "req-5xx-2"),
			wantErr:      merr.ErrServiceUnavailable,
			retryable:    true,
			nonRetryable: false,
		},
		{
			name:         "http 200 ServiceUnavailable",
			status:       http.StatusOK,
			body:         makeTencentSTSErrorJSON("ServiceUnavailable", "temporarily unavailable", "req-5xx-3"),
			wantErr:      merr.ErrServiceUnavailable,
			retryable:    true,
			nonRetryable: false,
		},
		{
			name:         "http 503 html",
			status:       http.StatusServiceUnavailable,
			body:         []byte("<html>503 Service Temporarily Unavailable</html>"),
			wantErr:      merr.ErrServiceUnavailable,
			retryable:    true,
			nonRetryable: false,
		},
		{
			name:         "http 502 bad gateway",
			status:       http.StatusBadGateway,
			body:         []byte("bad gateway"),
			wantErr:      merr.ErrServiceUnavailable,
			retryable:    true,
			nonRetryable: false,
		},
		{
			name:         "http 408 request timeout",
			status:       http.StatusRequestTimeout,
			body:         []byte("timeout"),
			wantErr:      merr.ErrServiceUnavailable,
			retryable:    true,
			nonRetryable: false,
		},
		{
			name:         "http 200 cold-start AuthFailure",
			status:       http.StatusOK,
			body:         makeTencentSTSErrorJSON("AuthFailure.SignatureFailure", "bad auth", "req-auth-1"),
			wantErr:      merr.ErrIoInvalidCredentials,
			retryable:    false,
			nonRetryable: true,
		},
		{
			name:         "http 200 cold-start InvalidParameter.ParamError",
			status:       http.StatusOK,
			body:         makeTencentSTSErrorJSON("InvalidParameter.ParamError", "bad param", "req-param-1"),
			wantErr:      merr.ErrIoInvalidCredentials,
			retryable:    false,
			nonRetryable: true,
		},
		{
			name:         "http 200 cold-start InvalidParameter.WebIdentityTokenError",
			status:       http.StatusOK,
			body:         makeTencentSTSErrorJSON("InvalidParameter.WebIdentityTokenError", "invalid token", "req-tok-1"),
			wantErr:      merr.ErrIoInvalidCredentials,
			retryable:    false,
			nonRetryable: true,
		},
		{
			name:         "http 200 invalid json",
			status:       http.StatusOK,
			body:         []byte("{not-json"),
			wantErr:      merr.ErrServiceUnavailable,
			retryable:    true,
			nonRetryable: false,
		},
		{
			name:         "http 200 nil credentials",
			status:       http.StatusOK,
			body:         []byte(`{"Response":{"RequestId":"req-empty"}}`),
			wantErr:      merr.ErrServiceUnavailable,
			retryable:    true,
			nonRetryable: false,
		},
		{
			name:         "http 200 incomplete credentials",
			status:       http.StatusOK,
			body:         makeTencentSTSJSON("AK", "", "TOK", baseNow.Add(time.Hour), "req-inc"),
			wantErr:      merr.ErrServiceUnavailable,
			retryable:    true,
			nonRetryable: false,
		},
		{
			name:         "http 200 already expired credentials",
			status:       http.StatusOK,
			body:         makeTencentSTSJSON("AK", "SK", "TOK", baseNow.Add(-time.Second), "req-exp"),
			wantErr:      merr.ErrServiceUnavailable,
			retryable:    true,
			nonRetryable: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = w.Write(tc.body)
			}))
			defer srv.Close()

			p := newTestProvider(srv.URL, tokenFile, func() time.Time { return baseNow }, func() float64 { return 0.5 }, srv.Client())
			_, err := p.Retrieve()
			require.Error(t, err)
			assert.ErrorIs(t, err, tc.wantErr)
			assert.Equal(t, tc.retryable, merr.IsRetryableErr(err))
			assert.Equal(t, tc.nonRetryable, merr.IsNonRetryableErr(err))
			if tc.wantSubstr != "" {
				assert.Contains(t, err.Error(), tc.wantSubstr)
			}
		})
	}

	t.Run("econnreset maps to ErrIoTooManyRequests", func(t *testing.T) {
		err := classifySTSNetworkError(fmt.Errorf("read tcp: %w", syscall.ECONNRESET))
		assert.ErrorIs(t, err, merr.ErrIoTooManyRequests)
		assert.True(t, merr.IsRetryableErr(err))
	})
}

func TestCredentialProvider_InternalTimeoutDoesNotLeakContextDeadline(t *testing.T) {
	unblock := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-unblock
	}))
	defer func() {
		close(unblock)
		srv.Close()
	}()

	p := newTestProvider(srv.URL, writeTempTokenFile(t, "jwt"), nil, func() float64 { return 0.5 }, &http.Client{Timeout: 50 * time.Millisecond})
	_, err := p.Retrieve()
	require.Error(t, err)
	assert.ErrorIs(t, err, merr.ErrServiceUnavailable)
	assert.True(t, merr.IsRetryableErr(err))
	assert.False(t, merr.IsNonRetryableErr(err))
	assert.False(t, errors.Is(err, context.DeadlineExceeded), "internal STS timeout must not leak context.DeadlineExceeded")
}

func TestCredentialProvider_ThreeZoneLifecycleAndSkewBoundary(t *testing.T) {
	baseNow := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	var currentTime atomic.Int64
	currentTime.Store(baseNow.UnixNano())
	nowFn := func() time.Time { return time.Unix(0, currentTime.Load()).UTC() }
	advance := func(d time.Duration) { currentTime.Store(nowFn().Add(d).UnixNano()) }

	var calls atomic.Int32
	var mode atomic.Int32 // 0 = initial 2h ok, 1 = HTTP 200 RequestLimitExceeded, 2 = refreshed 2h ok

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		switch mode.Load() {
		case 0:
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(makeTencentSTSJSON("AKID_V1", "SK_V1", "TOK_V1", nowFn().Add(2*time.Hour), "req-1"))
		case 1:
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(makeTencentSTSErrorJSON("RequestLimitExceeded", "throttled", "req-throttle"))
		case 2:
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(makeTencentSTSJSON("AKID_V2", "SK_V2", "TOK_V2", nowFn().Add(2*time.Hour), "req-2"))
		}
	}))
	defer srv.Close()

	// randFloat=0.5 -> softWindow = 3m + 0.5*12m = 9m before hardExpiration (exp - 30s),
	// so softRefreshAt = T0 + 1h50m30s; cooldown factor = 1.0 -> normal=30s, urgent=5s.
	p := newTestProvider(srv.URL, writeTempTokenFile(t, "jwt"), nowFn, func() float64 { return 0.5 }, srv.Client())
	c1 := credentials.New(p)
	c2 := credentials.New(p)

	// Zone 1: initial fetch + cache hits across multiple minio clients.
	v1, err := c1.Get()
	require.NoError(t, err)
	assert.Equal(t, "AKID_V1", v1.AccessKeyID)
	assert.True(t, p.IsExpired(), "IsExpired must always return true without I/O")

	advance(1 * time.Hour)
	v2, err := c2.Get()
	require.NoError(t, err)
	assert.Equal(t, "AKID_V1", v2.AccessKeyID)
	assert.EqualValues(t, 1, calls.Load(), "Zone 1 cache hit must not invoke STS")

	// Zone 2: enter soft refresh window (at T0 + 1h51m, 8m30s before hardExpiration).
	advance(51 * time.Minute)
	mode.Store(1)

	v3, err := c1.Get()
	require.NoError(t, err)
	assert.Equal(t, "AKID_V1", v3.AccessKeyID, "Zone 2 must return still-usable cached cred immediately")
	waitForInflight(p)
	assert.EqualValues(t, 2, calls.Load())

	// Normal cooldown (30s): repeated calls return cached cred with 0 STS calls.
	advance(15 * time.Second)
	for range 5 {
		v, getErr := c2.Get()
		require.NoError(t, getErr)
		assert.Equal(t, "AKID_V1", v.AccessKeyID)
	}
	assert.EqualValues(t, 2, calls.Load(), "30s normal cooldown must block STS calls")

	// After 30s normal cooldown, retry still throttled -> still usable at exp - 31s.
	// Jump to T0 + 1h59m29s (exp - 31s, 1s before hardExpiration).
	currentTime.Store(baseNow.Add(2*time.Hour - 31*time.Second).UnixNano())
	v4, err := c1.Get()
	require.NoError(t, err)
	assert.Equal(t, "AKID_V1", v4.AccessKeyID, "exp - 31s is strictly before hardExpirationSkew (30s)")
	waitForInflight(p)
	assert.EqualValues(t, 3, calls.Load())

	// Zone 3: cross hardExpirationSkew boundary to exp - 30s (exact boundary, 1s after failure -> inside 5s urgent cooldown!).
	currentTime.Store(baseNow.Add(2*time.Hour - 30*time.Second).UnixNano())
	v5, err := c1.Get()
	require.Error(t, err, "at exp - 30s (hardExpirationSkew boundary), provider must NEVER return cached cred")
	assert.Empty(t, v5.AccessKeyID)
	assert.ErrorIs(t, err, merr.ErrIoTooManyRequests)
	assert.True(t, merr.IsRetryableErr(err))
	assert.Contains(t, err.Error(), "cooldown")
	assert.EqualValues(t, 3, calls.Load(), "urgent 5s cooldown must still hold 1s after failure")

	// Still in 5s urgent cooldown at +4s after failure.
	advance(3 * time.Second)
	_, err = c2.Get()
	require.Error(t, err)
	assert.ErrorIs(t, err, merr.ErrIoTooManyRequests)
	assert.EqualValues(t, 3, calls.Load())

	// After 5s urgent cooldown (+6s total since failure): retries STS once, still fails -> clears cache & returns error.
	advance(2 * time.Second)
	_, err = c1.Get()
	require.Error(t, err)
	assert.ErrorIs(t, err, merr.ErrIoTooManyRequests)
	assert.EqualValues(t, 4, calls.Load())

	// After next 5s urgent cooldown and STS recovers -> both clients immediately observe AKID_V2!
	advance(6 * time.Second)
	mode.Store(2)
	v6, err := c2.Get()
	require.NoError(t, err)
	assert.Equal(t, "AKID_V2", v6.AccessKeyID)
	assert.EqualValues(t, 5, calls.Load())

	v7, err := c1.Get()
	require.NoError(t, err)
	assert.Equal(t, "AKID_V2", v7.AccessKeyID, "other client sharing singleton must observe refreshed creds immediately")
	assert.EqualValues(t, 5, calls.Load())
}

func TestCredentialProvider_ShortTTLAndJitterBounds(t *testing.T) {
	baseNow := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)

	t.Run("2h TTL jitter bounds", func(t *testing.T) {
		pMin := newTestProvider("http://127.0.0.1:1", "", nil, func() float64 { return 0.0 }, nil)
		hardMin, softMin := pMin.computeLifecycleTimes(baseNow, baseNow.Add(2*time.Hour))
		assert.Equal(t, baseNow.Add(2*time.Hour-30*time.Second), hardMin)
		assert.Equal(t, hardMin.Add(-3*time.Minute), softMin)

		pMax := newTestProvider("http://127.0.0.1:1", "", nil, func() float64 { return 1.0 }, nil)
		hardMax, softMax := pMax.computeLifecycleTimes(baseNow, baseNow.Add(2*time.Hour))
		assert.Equal(t, baseNow.Add(2*time.Hour-30*time.Second), hardMax)
		assert.Equal(t, hardMax.Add(-15*time.Minute), softMax)
	})

	t.Run("short 60s TTL scales skew and soft window", func(t *testing.T) {
		p := newTestProvider("http://127.0.0.1:1", "", nil, func() float64 { return 1.0 }, nil)
		exp := baseNow.Add(60 * time.Second)
		hardExp, softAt := p.computeLifecycleTimes(baseNow, exp)
		// skew = min(30s, 60s/10) = 6s -> hardExp = baseNow + 54s
		assert.Equal(t, baseNow.Add(54*time.Second), hardExp)
		// maxSoftWindow = 60s/3 = 20s -> softAt = hardExp - 20s = baseNow + 34s
		assert.Equal(t, baseNow.Add(34*time.Second), softAt)
		assert.True(t, baseNow.Before(softAt) && softAt.Before(hardExp) && hardExp.Before(exp))
	})

	t.Run("cooldown jitter stays within plus minus 20 percent", func(t *testing.T) {
		p := newTestProvider("http://127.0.0.1:1", "", nil, nil, nil)
		p.lastReloadFailed = true

		p.lastCooldownFactor = 0.8
		assert.Equal(t, 4*time.Second, p.effectiveCooldownLocked(baseNow))
		p.credentials = credentials.Value{AccessKeyID: "AK"}
		p.expiration = baseNow.Add(time.Hour)
		p.hardExpiration = baseNow.Add(time.Hour - 30*time.Second)
		assert.Equal(t, 24*time.Second, p.effectiveCooldownLocked(baseNow))

		p.lastCooldownFactor = 1.2
		assert.Equal(t, 36*time.Second, p.effectiveCooldownLocked(baseNow))
		p.credentials = credentials.Value{}
		assert.Equal(t, 6*time.Second, p.effectiveCooldownLocked(baseNow))
	})
}

func TestCredentialProvider_ClockAdvancesAcrossHardExpiryDuringInflightFailure(t *testing.T) {
	now := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	var mu sync.Mutex
	nowFn := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		mu.Lock()
		now = now.Add(d)
		mu.Unlock()
	}

	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(makeTencentSTSJSON("AKID_OLD", "SK_OLD", "TOK_OLD", nowFn().Add(2*time.Hour), "req-init"))
			return
		}
		// Advance clock past hardExpiration (exp - 30s) while request is in flight.
		advance(10 * time.Second)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(makeTencentSTSErrorJSON("RequestLimitExceeded", "throttled", "req-slow-fail"))
	}))
	defer srv.Close()

	p := newTestProvider(srv.URL, writeTempTokenFile(t, "jwt"), nowFn, func() float64 { return 0.5 }, srv.Client())
	v, err := p.Retrieve()
	require.NoError(t, err)
	assert.Equal(t, "AKID_OLD", v.AccessKeyID)

	// Move to 5s before hardExpiration (exp - 35s) and force a synchronous refresh;
	// STS call takes 10s (ending at exp - 25s) and fails -> must clear cache & return error.
	advance(2*time.Hour - 35*time.Second)
	p.Invalidate()
	v2, err := p.Retrieve()
	require.Error(t, err)
	assert.Empty(t, v2.AccessKeyID, "must never return cred that crossed hardExpiration during in-flight failure")
	assert.ErrorIs(t, err, merr.ErrIoTooManyRequests)
	assert.True(t, merr.IsRetryableErr(err))
}

func TestCredentialProvider_Zone2AsyncClearsCacheWhenClockCrossesHardExpiry(t *testing.T) {
	now := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	var mu sync.Mutex
	nowFn := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		mu.Lock()
		now = now.Add(d)
		mu.Unlock()
	}

	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(makeTencentSTSJSON("AKID_OLD", "SK_OLD", "TOK_OLD", nowFn().Add(2*time.Hour), "req-init"))
			return
		}
		advance(10 * time.Second)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(makeTencentSTSErrorJSON("RequestLimitExceeded", "throttled", "req-slow-fail"))
	}))
	defer srv.Close()

	p := newTestProvider(srv.URL, writeTempTokenFile(t, "jwt"), nowFn, func() float64 { return 0.5 }, srv.Client())
	v, err := p.Retrieve()
	require.NoError(t, err)
	assert.Equal(t, "AKID_OLD", v.AccessKeyID)

	// Enter Zone 2 at exp - 35s: caller receives still-usable AKID_OLD immediately while
	// background refresh runs; when background refresh fails at exp - 25s it clears cache.
	advance(2*time.Hour - 35*time.Second)
	vSoft, err := p.Retrieve()
	require.NoError(t, err)
	assert.Equal(t, "AKID_OLD", vSoft.AccessKeyID)
	waitForInflight(p)

	vAfter, err := p.Retrieve()
	require.Error(t, err)
	assert.Empty(t, vAfter.AccessKeyID)
	assert.ErrorIs(t, err, merr.ErrIoTooManyRequests)
	assert.True(t, merr.IsRetryableErr(err))
}

func TestCredentialProvider_OIDCTokenRotationAndTransientErrors(t *testing.T) {
	baseNow := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	var currentTime atomic.Int64
	currentTime.Store(baseNow.UnixNano())
	nowFn := func() time.Time { return time.Unix(0, currentTime.Load()).UTC() }
	advance := func(d time.Duration) { currentTime.Store(nowFn().Add(d).UnixNano()) }

	tokenFile := writeTempTokenFile(t, "jwt-v1")

	var mu sync.Mutex
	var seenTokens []string
	var rejectToken atomic.Bool

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req assumeRoleWithWebIdentityRequest
		require.NoError(t, json.NewDecoder(r.Body).Decode(&req))
		mu.Lock()
		seenTokens = append(seenTokens, req.WebIdentityToken)
		mu.Unlock()

		if rejectToken.Load() {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(makeTencentSTSErrorJSON("InvalidParameter.WebIdentityTokenError", "token expired during kubelet rotation", "req-jwt-lag"))
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(makeTencentSTSJSON("AK_"+req.WebIdentityToken, "SK_"+req.WebIdentityToken, "TOK_"+req.WebIdentityToken, nowFn().Add(2*time.Hour), "req-ok"))
	}))
	defer srv.Close()

	// Cold-start missing token file -> ErrIoInvalidCredentials (non-retryable).
	pColdMissing := newTestProvider(srv.URL, filepath.Join(t.TempDir(), "missing"), nowFn, func() float64 { return 0.5 }, srv.Client())
	_, err := pColdMissing.Retrieve()
	require.Error(t, err)
	assert.ErrorIs(t, err, merr.ErrIoInvalidCredentials)
	assert.True(t, merr.IsNonRetryableErr(err))

	// Cold-start empty token file -> ErrIoInvalidCredentials (non-retryable).
	pColdEmpty := newTestProvider(srv.URL, writeTempTokenFile(t, "   \n"), nowFn, func() float64 { return 0.5 }, srv.Client())
	_, err = pColdEmpty.Retrieve()
	require.Error(t, err)
	assert.ErrorIs(t, err, merr.ErrIoInvalidCredentials)
	assert.True(t, merr.IsNonRetryableErr(err))

	// Healthy initial fetch with jwt-v1.
	p := newTestProvider(srv.URL, tokenFile, nowFn, func() float64 { return 0.5 }, srv.Client())
	v1, err := p.Retrieve()
	require.NoError(t, err)
	assert.Equal(t, "AK_jwt-v1", v1.AccessKeyID)

	// Rotate token file to jwt-v2 and advance into soft refresh window.
	// Zone 2 returns cached cred immediately and refreshes asynchronously with jwt-v2.
	require.NoError(t, os.WriteFile(tokenFile, []byte("jwt-v2\n"), 0o600))
	advance(1*time.Hour + 55*time.Minute)
	v2Trigger, err := p.Retrieve()
	require.NoError(t, err)
	assert.Equal(t, "AK_jwt-v1", v2Trigger.AccessKeyID)
	waitForInflight(p)

	v2, err := p.Retrieve()
	require.NoError(t, err)
	assert.Equal(t, "AK_jwt-v2", v2.AccessKeyID)

	// Post-success transient errors after hard expiry must stay retryable (ErrServiceUnavailable),
	// never returning ErrIoInvalidCredentials that would fail segments or panic writebuffer.
	advance(2*time.Hour + time.Minute)

	// (a) Post-success empty token file during atomic rotation glitch.
	require.NoError(t, os.WriteFile(tokenFile, []byte(""), 0o600))
	_, err = p.Retrieve()
	require.Error(t, err)
	assert.ErrorIs(t, err, merr.ErrServiceUnavailable)
	assert.True(t, merr.IsRetryableErr(err))
	assert.False(t, merr.IsNonRetryableErr(err))

	// (b) Post-success missing token file during volume remount.
	advance(6 * time.Second)
	require.NoError(t, os.Remove(tokenFile))
	_, err = p.Retrieve()
	require.Error(t, err)
	assert.ErrorIs(t, err, merr.ErrServiceUnavailable)
	assert.True(t, merr.IsRetryableErr(err))
	assert.False(t, merr.IsNonRetryableErr(err))

	// (c) Post-success InvalidParameter.WebIdentityTokenError from STS during JWT rotation lag.
	advance(6 * time.Second)
	require.NoError(t, os.WriteFile(tokenFile, []byte("jwt-stale"), 0o600))
	rejectToken.Store(true)
	_, err = p.Retrieve()
	require.Error(t, err)
	assert.ErrorIs(t, err, merr.ErrServiceUnavailable)
	assert.True(t, merr.IsRetryableErr(err))
	assert.False(t, merr.IsNonRetryableErr(err))

	// (d) Kubelet finishes rotating token to jwt-v3 -> recovers cleanly after urgent cooldown.
	advance(6 * time.Second)
	rejectToken.Store(false)
	require.NoError(t, os.WriteFile(tokenFile, []byte("jwt-v3"), 0o600))
	v3, err := p.Retrieve()
	require.NoError(t, err)
	assert.Equal(t, "AK_jwt-v3", v3.AccessKeyID)

	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, []string{"jwt-v1", "jwt-v2", "jwt-stale", "jwt-v3"}, seenTokens)
}

func TestCredentialProvider_ConcurrentRaceAndNonBlockingSoftRefresh(t *testing.T) {
	baseNow := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	var currentTime atomic.Int64
	currentTime.Store(baseNow.UnixNano())
	nowFn := func() time.Time { return time.Unix(0, currentTime.Load()).UTC() }

	var gen atomic.Int32
	var calls atomic.Int32
	var blockRefresh atomic.Bool
	refreshStarted := make(chan struct{}, 1)
	releaseRefresh := make(chan struct{})
	var releaseOnce sync.Once
	closeRelease := func() {
		releaseOnce.Do(func() {
			close(releaseRefresh)
		})
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if blockRefresh.Load() {
			select {
			case refreshStarted <- struct{}{}:
			default:
			}
			<-releaseRefresh
		} else {
			time.Sleep(15 * time.Millisecond)
		}
		n := gen.Add(1)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(makeTencentSTSJSON(
			fmt.Sprintf("AK-%d", n),
			fmt.Sprintf("SK-%d", n),
			fmt.Sprintf("TOK-%d", n),
			nowFn().Add(2*time.Hour),
			fmt.Sprintf("req-%d", n),
		))
	}))
	defer srv.Close()
	// Registered after srv.Close() so LIFO unblocks any gated handler before Close() waits.
	defer closeRelease()

	p := newTestProvider(srv.URL, writeTempTokenFile(t, "jwt"), nowFn, func() float64 { return 0.5 }, srv.Client())

	verifyTupleConsistent := func(t *testing.T, v credentials.Value) {
		t.Helper()
		suffix := strings.TrimPrefix(v.AccessKeyID, "AK-")
		assert.Equal(t, "SK-"+suffix, v.SecretAccessKey, "torn credential tuple detected")
		assert.Equal(t, "TOK-"+suffix, v.SessionToken, "torn credential tuple detected")
	}

	// 1. Cold-start single-flight: 64 concurrent callers coalesce into 1 STS call.
	const workers = 64
	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			c := credentials.New(p)
			v, err := c.Get()
			assert.NoError(t, err)
			verifyTupleConsistent(t, v)
			assert.Equal(t, "AK-1", v.AccessKeyID)
		}()
	}
	wg.Wait()
	assert.EqualValues(t, 1, calls.Load(), "cold-start concurrent Retrieve must coalesce into 1 STS call")

	// 2. Zone 2 async refresh through ONE shared minio-go *credentials.Credentials:
	// block STS behind a 150ms+ gate, launch concurrent Get() callers on the same
	// Credentials instance, verify none stall on minio-go's Credentials.Get mutex,
	// then unblock STS and verify the refreshed credentials are observed with 1 STS call.
	currentTime.Store(baseNow.Add(1*time.Hour + 55*time.Minute).UnixNano())
	blockRefresh.Store(true)

	sharedCreds := credentials.New(p)
	const softWorkers = 16
	softStart := time.Now()
	var softWg sync.WaitGroup
	softWg.Add(softWorkers)
	for range softWorkers {
		go func() {
			defer softWg.Done()
			v, getErr := sharedCreds.Get()
			assert.NoError(t, getErr)
			assert.Equal(t, "AK-1", v.AccessKeyID)
			verifyTupleConsistent(t, v)
		}()
	}
	doneCh := make(chan struct{})
	go func() {
		softWg.Wait()
		close(doneCh)
	}()
	select {
	case <-doneCh:
	case <-time.After(2 * time.Second):
		require.FailNow(t, "timed out waiting for Zone 2 concurrent callers; Zone 2 refresh may have blocked synchronously")
	}
	assert.Less(t, time.Since(softStart), 100*time.Millisecond,
		"Zone 2 async refresh must not stall concurrent callers under shared minio-go Credentials.Get mutex")

	// Wait until the background STS request has actually entered the blocked handler,
	// keep it blocked briefly to prove callers already finished, then release.
	<-refreshStarted
	closeRelease()
	waitForInflight(p)

	refreshedVal, err := sharedCreds.Get()
	require.NoError(t, err)
	assert.Equal(t, "AK-2", refreshedVal.AccessKeyID)
	verifyTupleConsistent(t, refreshedVal)
	assert.EqualValues(t, 2, calls.Load(), "Zone 2 concurrent callers must trigger only 1 background STS call")

	// 3. Hard-expired concurrent storm: 64 goroutines coalesce into 1 STS call, zero torn tuples.
	blockRefresh.Store(false)
	currentTime.Store(baseNow.Add(4 * time.Hour).UnixNano())
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			assert.True(t, p.IsExpired())
			v, retrieveErr := p.Retrieve()
			assert.NoError(t, retrieveErr)
			verifyTupleConsistent(t, v)
			assert.Equal(t, "AK-3", v.AccessKeyID)
		}()
	}
	wg.Wait()
	assert.EqualValues(t, 3, calls.Load(), "hard-expired concurrent Retrieve must coalesce into 1 STS call")
}

func TestCredentialProvider_InvalidateAndGlobalInvalidate(t *testing.T) {
	resetGlobalOIDCProviders()
	t.Cleanup(resetGlobalOIDCProviders)

	now := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(makeTencentSTSJSON(
			fmt.Sprintf("AKID_INV_%d", n),
			fmt.Sprintf("SK_%d", n),
			fmt.Sprintf("TOK_%d", n),
			now.Add(2*time.Hour),
			fmt.Sprintf("req-inv-%d", n),
		))
	}))
	defer srv.Close()

	clearTencentEnv(t)
	t.Setenv(envRegion, "ap-beijing")
	t.Setenv(envRoleArn, "qcs::cam::uin/1:roleName/inv-test")
	t.Setenv(envProviderID, "pid-inv")
	t.Setenv(envWebIdentityTokenFile, writeTempTokenFile(t, "jwt"))
	t.Setenv(envSTSEndpoint, srv.URL)

	raw, err := NewCredentialProvider()
	require.NoError(t, err)
	p := raw.(*CredentialProvider)
	p.nowFunc = func() time.Time { return now }
	p.randFloatFunc = func() float64 { return 0.5 }
	p.httpClient = srv.Client()

	v1, err := p.Retrieve()
	require.NoError(t, err)
	assert.Equal(t, "AKID_INV_1", v1.AccessKeyID)
	assert.EqualValues(t, 1, calls.Load())

	// Normal call hits cache.
	vCache, err := p.Retrieve()
	require.NoError(t, err)
	assert.Equal(t, "AKID_INV_1", vCache.AccessKeyID)
	assert.EqualValues(t, 1, calls.Load())

	// Global InvalidateCachedCredentials forces immediate refresh.
	InvalidateCachedCredentials()
	v2, err := p.Retrieve()
	require.NoError(t, err)
	assert.Equal(t, "AKID_INV_2", v2.AccessKeyID)
	assert.EqualValues(t, 2, calls.Load())

	// Subsequent call hits cache again.
	vCache2, err := p.Retrieve()
	require.NoError(t, err)
	assert.Equal(t, "AKID_INV_2", vCache2.AccessKeyID)
	assert.EqualValues(t, 2, calls.Load())
}

func TestCredentialProvider_MidFlightInvalidateTriggersFreshFetch(t *testing.T) {
	now := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	var calls atomic.Int32
	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		if n == 1 {
			close(firstStarted)
			<-releaseFirst
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(makeTencentSTSJSON(
			fmt.Sprintf("AKID_MID_%d", n),
			fmt.Sprintf("SK_%d", n),
			fmt.Sprintf("TOK_%d", n),
			now.Add(2*time.Hour),
			fmt.Sprintf("req-mid-%d", n),
		))
	}))
	defer srv.Close()

	p := newTestProvider(srv.URL, writeTempTokenFile(t, "jwt"), func() time.Time { return now }, func() float64 { return 0.5 }, srv.Client())

	firstDone := make(chan credentials.Value, 1)
	go func() {
		v, err := p.Retrieve()
		assert.NoError(t, err)
		firstDone <- v
	}()
	<-firstStarted

	// Invalidate while the initial fetch is in flight, then launch a post-invalidation Retrieve().
	p.Invalidate()
	secondDone := make(chan credentials.Value, 1)
	go func() {
		v, err := p.Retrieve()
		assert.NoError(t, err)
		secondDone <- v
	}()

	// Give the second goroutine a moment to park on the first inflight call, then release.
	time.Sleep(20 * time.Millisecond)
	close(releaseFirst)

	v1 := <-firstDone
	v2 := <-secondDone
	assert.Equal(t, "AKID_MID_1", v1.AccessKeyID)
	assert.Equal(t, "AKID_MID_2", v2.AccessKeyID, "Retrieve after mid-flight Invalidate must obtain post-invalidation credentials")
	assert.EqualValues(t, 2, calls.Load())
}

func TestCredentialProvider_InvalidateRespectsCooldown(t *testing.T) {
	baseNow := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	var currentTime atomic.Int64
	currentTime.Store(baseNow.UnixNano())
	nowFn := func() time.Time { return time.Unix(0, currentTime.Load()).UTC() }
	advance := func(d time.Duration) { currentTime.Store(nowFn().Add(d).UnixNano()) }

	var calls atomic.Int32
	var throttle atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		w.WriteHeader(http.StatusOK)
		if throttle.Load() {
			_, _ = w.Write(makeTencentSTSErrorJSON("RequestLimitExceeded", "throttled", fmt.Sprintf("req-rl-%d", n)))
			return
		}
		_, _ = w.Write(makeTencentSTSJSON(
			fmt.Sprintf("AKID_CD_%d", n),
			fmt.Sprintf("SK_%d", n),
			fmt.Sprintf("TOK_%d", n),
			nowFn().Add(2*time.Hour),
			fmt.Sprintf("req-ok-%d", n),
		))
	}))
	defer srv.Close()

	p := newTestProvider(srv.URL, writeTempTokenFile(t, "jwt"), nowFn, func() float64 { return 0.5 }, srv.Client())

	// 1. Initial fetch succeeds (AKID_CD_1).
	v1, err := p.Retrieve()
	require.NoError(t, err)
	assert.Equal(t, "AKID_CD_1", v1.AccessKeyID)
	assert.EqualValues(t, 1, calls.Load())

	// 2. First Invalidate when not in cooldown hits STS immediately; STS throttles -> enters 30s normal cooldown.
	throttle.Store(true)
	p.Invalidate()
	v2, err := p.Retrieve()
	require.NoError(t, err, "still-usable cached cred is returned as fallback during normal cooldown")
	assert.Equal(t, "AKID_CD_1", v2.AccessKeyID)
	assert.EqualValues(t, 2, calls.Load())

	// 3. Repeated Invalidate() + Retrieve() during 30s cooldown must NOT bypass cooldown or hammer STS.
	advance(10 * time.Second)
	for range 5 {
		p.Invalidate()
		v, retrieveErr := p.Retrieve()
		require.NoError(t, retrieveErr)
		assert.Equal(t, "AKID_CD_1", v.AccessKeyID)
	}
	assert.EqualValues(t, 2, calls.Load(), "Invalidate() must respect active failure cooldown")

	// 4. Once 30s cooldown elapses, forceRefresh is still set and refreshes immediately.
	advance(21 * time.Second)
	throttle.Store(false)
	v3, err := p.Retrieve()
	require.NoError(t, err)
	assert.Equal(t, "AKID_CD_3", v3.AccessKeyID)
	assert.EqualValues(t, 3, calls.Load())
}

func TestCredentialProvider_CoalescedWaiterRechecksHardExpiration(t *testing.T) {
	baseNow := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	hardExp := baseNow.Add(2*time.Hour - 30*time.Second)

	var mu sync.Mutex
	curNow := baseNow
	returnPreHardExpOnce := false
	var waiterObservedOnce sync.Once
	waiterObserved := make(chan struct{})
	watchWaiter := false

	nowFn := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		if returnPreHardExpOnce {
			returnPreHardExpOnce = false
			// Leader observes 1s before hardExpiration and chooses fallback AKID_V1.
			return hardExp.Add(-1 * time.Second)
		}
		if watchWaiter {
			waiterObservedOnce.Do(func() { close(waiterObserved) })
		}
		return curNow
	}

	var calls atomic.Int32
	stsEntered := make(chan struct{})
	releaseSTS := make(chan struct{})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(makeTencentSTSJSON("AKID_V1", "SK_V1", "TOK_V1", baseNow.Add(2*time.Hour), "req-1"))
			return
		}
		close(stsEntered)
		<-releaseSTS
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(makeTencentSTSErrorJSON("RequestLimitExceeded", "throttled", "req-2"))
	}))
	defer srv.Close()

	p := newTestProvider(srv.URL, writeTempTokenFile(t, "jwt"), nowFn, func() float64 { return 0.5 }, srv.Client())

	// 1. Seed cache at baseNow (expiration = baseNow + 2h, hardExpiration = baseNow + 2h - 30s).
	v1, err := p.Retrieve()
	require.NoError(t, err)
	assert.Equal(t, "AKID_V1", v1.AccessKeyID)

	// 2. Enter Zone 2 at hardExp - 5s: triggers async background refresh and blocks inside mock STS.
	mu.Lock()
	curNow = hardExp.Add(-5 * time.Second)
	mu.Unlock()
	vSoft, err := p.Retrieve()
	require.NoError(t, err)
	assert.Equal(t, "AKID_V1", vSoft.AccessKeyID)
	<-stsEntered

	// 3. Advance clock past hardExpiration (hardExp + 1s) and launch a Zone 3 waiter that
	// coalesces on the in-flight background refresh.
	mu.Lock()
	curNow = hardExp.Add(1 * time.Second)
	watchWaiter = true
	mu.Unlock()

	type result struct {
		val credentials.Value
		err error
	}
	waiterResCh := make(chan result, 1)
	go func() {
		v, retrieveErr := p.Retrieve()
		waiterResCh <- result{val: v, err: retrieveErr}
	}()
	<-waiterObserved

	// 4. Let the leader complete while observing hardExp - 1s (so leader populates fallback AKID_V1
	// with credsHardExp = hardExp), while the waiter wakes up at hardExp + 1s.
	mu.Lock()
	watchWaiter = false
	returnPreHardExpOnce = true
	mu.Unlock()
	close(releaseSTS)

	res := <-waiterResCh
	require.Error(t, res.err, "coalesced Zone 3 waiter must reject fallback credentials at/past hardExpiration")
	assert.Empty(t, res.val.AccessKeyID, "expired/skew-unsafe credentials must NEVER be returned to waiter")
	assert.ErrorIs(t, res.err, merr.ErrIoTooManyRequests)
	assert.True(t, merr.IsRetryableErr(res.err))
	assert.EqualValues(t, 2, calls.Load())
}

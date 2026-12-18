package aliyun

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v2/objectstorage/aliyun/mocks"
	"github.com/milvus-io/milvus/pkg/v2/util/merr"
)

func resetGlobalOIDCProviders() {
	globalOIDCProvidersMu.Lock()
	globalOIDCProviders = make(map[oidcConfig]*CredentialProvider)
	globalOIDCProvidersMu.Unlock()
}

func clearAliyunEnv(t *testing.T) {
	t.Helper()
	for _, k := range []string{
		envAccessKeyID,
		envAccessKeyIDLegacy,
		envAccessKeySecret,
		envRoleArn,
		envOIDCProviderArn,
		envOIDCTokenFile,
		envRoleSessionName,
		envSTSEndpoint,
	} {
		t.Setenv(k, "")
		_ = os.Unsetenv(k)
	}
}

func writeTempTokenFile(t *testing.T, content string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "oidc-token")
	require.NoError(t, os.WriteFile(p, []byte(content), 0o600))
	return p
}

func makeSTSJSON(ak, sk, token string, exp time.Time) []byte {
	b, _ := json.Marshal(map[string]any{
		"Credentials": map[string]string{
			"AccessKeyId":     ak,
			"AccessKeySecret": sk,
			"SecurityToken":   token,
			"Expiration":      exp.UTC().Format(time.RFC3339),
		},
	})
	return b
}

func TestNewMinioClient(t *testing.T) {
	resetGlobalOIDCProviders()
	t.Cleanup(resetGlobalOIDCProviders)

	t.Run("ak sk ok", func(t *testing.T) {
		minioCli, err := NewMinioClient(OSSDefaultAddress+":443", &minio.Options{
			Creds:  credentials.NewStaticV2("ak", "sk", ""),
			Secure: true,
		})
		assert.NoError(t, err)
		assert.Equal(t, OSSDefaultAddress+":443", minioCli.EndpointURL().Host)
		assert.Equal(t, "https", minioCli.EndpointURL().Scheme)
	})

	t.Run("iam failed", func(t *testing.T) {
		clearAliyunEnv(t)
		_, err := NewMinioClient("", nil)
		assert.Error(t, err)
	})

	t.Run("iam ok and singleton shared", func(t *testing.T) {
		clearAliyunEnv(t)
		t.Setenv(envRoleArn, "acs:ram::123:role/test")
		t.Setenv(envOIDCProviderArn, "acs:ram::123:oidc-provider/ack")
		t.Setenv(envOIDCTokenFile, "/var/run/secrets/oidc-token")

		p1, err := NewCredentialProvider()
		require.NoError(t, err)
		p2, err := NewCredentialProvider()
		require.NoError(t, err)
		assert.Same(t, p1, p2)

		minioCli, err := NewMinioClient("", nil)
		assert.NoError(t, err)
		assert.Equal(t, OSSDefaultAddress, minioCli.EndpointURL().Host)
		assert.Equal(t, "https", minioCli.EndpointURL().Scheme)
	})

	t.Run("env ak sk takes priority over oidc", func(t *testing.T) {
		clearAliyunEnv(t)
		t.Setenv(envAccessKeyID, "STATIC_AK")
		t.Setenv(envAccessKeySecret, "STATIC_SK")
		t.Setenv(envRoleArn, "acs:ram::123:role/test")
		t.Setenv(envOIDCProviderArn, "acs:ram::123:oidc-provider/ack")
		t.Setenv(envOIDCTokenFile, "/var/run/secrets/oidc-token")

		p, err := NewCredentialProvider()
		require.NoError(t, err)
		cp, ok := p.(*CredentialProvider)
		require.True(t, ok)
		assert.Nil(t, cp.oidc)
		assert.NotNil(t, cp.aliyunCreds)
	})
}

func TestCredentialProvider_OIDC_CachePreservationAndCooldown(t *testing.T) {
	baseNow := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	var currentTime atomic.Int64
	currentTime.Store(baseNow.UnixNano())
	nowFn := func() time.Time { return time.Unix(0, currentTime.Load()).UTC() }
	advance := func(d time.Duration) {
		currentTime.Store(nowFn().Add(d).UnixNano())
	}

	var calls atomic.Int32
	var mode atomic.Int32 // 0 = initial ok, 1 = throttle 400, 2 = refreshed ok

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		assert.Equal(t, http.MethodPost, r.Method)
		assert.Equal(t, "AssumeRoleWithOIDC", r.URL.Query().Get("Action"))
		r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
		require.NoError(t, r.ParseForm())
		assert.Equal(t, "test-jwt-token", r.Form.Get("OIDCToken"))

		switch mode.Load() {
		case 0:
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(makeSTSJSON("STS.AK1", "SK1", "TOKEN1", nowFn().Add(time.Hour)))
		case 1:
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"Code":"Throttling.User","Message":"Request was denied due to user flow control.","RequestId":"REQ-1"}`))
		case 2:
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(makeSTSJSON("STS.AK2", "SK2", "TOKEN2", nowFn().Add(time.Hour)))
		}
	}))
	defer srv.Close()

	tokenFile := writeTempTokenFile(t, "test-jwt-token\n")
	p := newOIDCCredentialProvider(oidcConfig{
		roleArn:         "acs:ram::123:role/test",
		oidcProviderArn: "acs:ram::123:oidc-provider/ack",
		oidcTokenFile:   tokenFile,
		roleSessionName: "milvus",
		endpoint:        srv.URL,
	})
	p.nowFunc = nowFn
	p.httpClient = srv.Client()

	// Multiple minio Credentials wrappers share the same singleton provider.
	c1 := credentials.New(p)
	c2 := credentials.New(p)

	// 1. Initial fetch succeeds; subsequent calls before grace period hit cache (1 STS call total).
	v1, err := c1.Get()
	require.NoError(t, err)
	assert.Equal(t, "STS.AK1", v1.AccessKeyID)
	assert.Equal(t, "SK1", v1.SecretAccessKey)
	assert.Equal(t, "TOKEN1", v1.SessionToken)

	v2, err := c2.Get()
	require.NoError(t, err)
	assert.Equal(t, "STS.AK1", v2.AccessKeyID)
	assert.EqualValues(t, 1, calls.Load(), "cache hit must not call STS again")

	// 2. Enter 3-minute pre-expiry grace period (58m elapsed, 2m left); STS returns Throttling.User.
	// Provider must preserve still-valid cached credentials and NOT amplify STS traffic.
	advance(58 * time.Minute)
	mode.Store(1)

	v3, err := c1.Get()
	require.NoError(t, err)
	assert.Equal(t, "STS.AK1", v3.AccessKeyID, "must fall back to still-valid cached credentials")
	assert.EqualValues(t, 2, calls.Load(), "single refresh attempt (no IsExpired double-hit)")

	// 3. Within 30s normal cooldown, repeated requests must return cached credentials with 0 STS calls.
	advance(10 * time.Second)
	for range 5 {
		v, getErr := c2.Get()
		require.NoError(t, getErr)
		assert.Equal(t, "STS.AK1", v.AccessKeyID)
	}
	assert.EqualValues(t, 2, calls.Load(), "cooldown must prevent STS storm")

	// 4. After 30s normal cooldown expires and STS recovers, refresh succeeds and all clients see new creds.
	advance(25 * time.Second)
	mode.Store(2)

	v4, err := c2.Get()
	require.NoError(t, err)
	assert.Equal(t, "STS.AK2", v4.AccessKeyID)
	assert.EqualValues(t, 3, calls.Load())

	v5, err := c1.Get()
	require.NoError(t, err)
	assert.Equal(t, "STS.AK2", v5.AccessKeyID, "other minio client must immediately observe refreshed creds")
	assert.EqualValues(t, 3, calls.Load())
}

func TestCredentialProvider_OIDC_ExpiredThrottlingReturnsRetryableAndUrgentCooldown(t *testing.T) {
	baseNow := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	var currentTime atomic.Int64
	currentTime.Store(baseNow.UnixNano())
	nowFn := func() time.Time { return time.Unix(0, currentTime.Load()).UTC() }
	advance := func(d time.Duration) {
		currentTime.Store(nowFn().Add(d).UnixNano())
	}

	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"Code":"Throttling.User","Message":"Request was denied due to user flow control.","RequestId":"REQ-2"}`))
	}))
	defer srv.Close()

	tokenFile := writeTempTokenFile(t, "jwt")
	p := newOIDCCredentialProvider(oidcConfig{
		roleArn:         "acs:ram::123:role/test",
		oidcProviderArn: "acs:ram::123:oidc-provider/ack",
		oidcTokenFile:   tokenFile,
		roleSessionName: "milvus",
		endpoint:        srv.URL,
	})
	p.nowFunc = nowFn
	p.httpClient = srv.Client()

	// Seed already-expired credentials to confirm they are cleared and never returned.
	p.credentials = credentials.Value{AccessKeyID: "EXPIRED_AK", SecretAccessKey: "EXPIRED_SK", SessionToken: "EXPIRED_TOK"}
	p.expiration = baseNow.Add(-time.Second)

	_, err := p.Retrieve()
	require.Error(t, err)
	assert.ErrorIs(t, err, merr.ErrIoTooManyRequests)
	assert.True(t, merr.IsRetryableErr(err), "STS Throttling.User must be retryable")
	assert.Empty(t, p.credentials.AccessKeyID, "expired cached credentials must be cleared")
	assert.EqualValues(t, 1, calls.Load())

	// Within 5s urgent cooldown: no STS call, error stays retryable.
	advance(2 * time.Second)
	_, err = p.Retrieve()
	require.Error(t, err)
	assert.ErrorIs(t, err, merr.ErrIoTooManyRequests)
	assert.True(t, merr.IsRetryableErr(err))
	assert.EqualValues(t, 1, calls.Load())

	// After 5s urgent cooldown: STS is retried once.
	advance(4 * time.Second)
	_, err = p.Retrieve()
	require.Error(t, err)
	assert.ErrorIs(t, err, merr.ErrIoTooManyRequests)
	assert.EqualValues(t, 2, calls.Load())
}

func TestCredentialProvider_OIDC_ErrorClassification(t *testing.T) {
	tokenFile := writeTempTokenFile(t, "jwt")

	tests := []struct {
		name      string
		status    int
		body      string
		wantErr   error
		retryable bool
	}{
		{
			name:      "throttling user 400",
			status:    http.StatusBadRequest,
			body:      `{"Code":"Throttling.User","Message":"flow control","RequestId":"r1"}`,
			wantErr:   merr.ErrIoTooManyRequests,
			retryable: true,
		},
		{
			name:      "http 429",
			status:    http.StatusTooManyRequests,
			body:      `{"Code":"TooManyRequests","Message":"slow down"}`,
			wantErr:   merr.ErrIoTooManyRequests,
			retryable: true,
		},
		{
			name:      "http 503",
			status:    http.StatusServiceUnavailable,
			body:      `{"Code":"ServiceUnavailable","Message":"try later"}`,
			wantErr:   merr.ErrServiceUnavailable,
			retryable: true,
		},
		{
			name:      "permanent role not found 404",
			status:    http.StatusNotFound,
			body:      `{"Code":"EntityNotExist.Role","Message":"role does not exist"}`,
			wantErr:   merr.ErrIoInvalidCredentials,
			retryable: false,
		},
		{
			name:      "incomplete 200 payload",
			status:    http.StatusOK,
			body:      `{"Credentials":{"AccessKeyId":"AK","AccessKeySecret":"","SecurityToken":"T","Expiration":"2099-01-01T00:00:00Z"}}`,
			wantErr:   merr.ErrServiceUnavailable,
			retryable: true,
		},
		{
			name:      "already expired 200 payload",
			status:    http.StatusOK,
			body:      `{"Credentials":{"AccessKeyId":"AK","AccessKeySecret":"SK","SecurityToken":"T","Expiration":"2020-01-01T00:00:00Z"}}`,
			wantErr:   merr.ErrServiceUnavailable,
			retryable: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer srv.Close()

			p := newOIDCCredentialProvider(oidcConfig{
				roleArn:         "acs:ram::123:role/test",
				oidcProviderArn: "acs:ram::123:oidc-provider/ack",
				oidcTokenFile:   tokenFile,
				roleSessionName: "milvus",
				endpoint:        srv.URL,
			})
			p.httpClient = srv.Client()

			_, err := p.Retrieve()
			require.Error(t, err)
			assert.ErrorIs(t, err, tc.wantErr)
			assert.Equal(t, tc.retryable, merr.IsRetryableErr(err))
		})
	}

	t.Run("missing token file", func(t *testing.T) {
		p := newOIDCCredentialProvider(oidcConfig{
			roleArn:         "acs:ram::123:role/test",
			oidcProviderArn: "acs:ram::123:oidc-provider/ack",
			oidcTokenFile:   filepath.Join(t.TempDir(), "does-not-exist"),
			roleSessionName: "milvus",
			endpoint:        "http://127.0.0.1:1",
		})
		_, err := p.Retrieve()
		require.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrIoInvalidCredentials)
		assert.False(t, merr.IsRetryableErr(err))
	})
}

func TestCredentialProvider_OIDC_ConcurrentRetrieveSingleFlight(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		time.Sleep(20 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(makeSTSJSON("STS.CONC", "SK", "TOK", time.Now().UTC().Add(time.Hour)))
	}))
	defer srv.Close()

	p := newOIDCCredentialProvider(oidcConfig{
		roleArn:         "acs:ram::123:role/test",
		oidcProviderArn: "acs:ram::123:oidc-provider/ack",
		oidcTokenFile:   writeTempTokenFile(t, "jwt"),
		roleSessionName: "milvus",
		endpoint:        srv.URL,
	})
	p.httpClient = srv.Client()

	const workers = 16
	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			c := credentials.New(p)
			v, err := c.Get()
			assert.NoError(t, err)
			assert.Equal(t, "STS.CONC", v.AccessKeyID)
		}()
	}
	wg.Wait()
	assert.EqualValues(t, 1, calls.Load(), "concurrent callers sharing singleton must coalesce into one STS call")
}

func TestCredentialProvider_Retrieve_Fallback(t *testing.T) {
	ak := "ak"
	sk := "sk"
	token := "token"
	errMock := errors.Errorf("mock")

	t.Run("get ak failed", func(t *testing.T) {
		c := new(CredentialProvider)
		mockAliyunCreds := mocks.NewCredential(t)
		c.aliyunCreds = mockAliyunCreds
		mockAliyunCreds.EXPECT().GetAccessKeyId().Return(nil, errMock).Times(1)
		_, err := c.Retrieve()
		assert.Error(t, err)
	})

	t.Run("get sk failed", func(t *testing.T) {
		c := new(CredentialProvider)
		mockAliyunCreds := mocks.NewCredential(t)
		c.aliyunCreds = mockAliyunCreds
		mockAliyunCreds.EXPECT().GetAccessKeyId().Return(&ak, nil).Times(1)
		mockAliyunCreds.EXPECT().GetAccessKeySecret().Return(nil, errMock).Times(1)
		_, err := c.Retrieve()
		assert.Error(t, err)
	})

	t.Run("get token failed", func(t *testing.T) {
		c := new(CredentialProvider)
		mockAliyunCreds := mocks.NewCredential(t)
		c.aliyunCreds = mockAliyunCreds
		mockAliyunCreds.EXPECT().GetAccessKeyId().Return(&ak, nil).Times(1)
		mockAliyunCreds.EXPECT().GetAccessKeySecret().Return(&sk, nil).Times(1)
		mockAliyunCreds.EXPECT().GetSecurityToken().Return(nil, errMock).Times(1)
		_, err := c.Retrieve()
		assert.Error(t, err)
	})

	t.Run("fallback throttling classified as retryable and enters cooldown", func(t *testing.T) {
		c := new(CredentialProvider)
		mockAliyunCreds := mocks.NewCredential(t)
		c.aliyunCreds = mockAliyunCreds
		throttleErr := errors.New("refresh RoleArn sts token err: httpStatus: 400, Code: Throttling.User")
		mockAliyunCreds.EXPECT().GetAccessKeyId().Return(nil, throttleErr).Times(1)

		_, err := c.Retrieve()
		require.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrIoTooManyRequests)
		assert.True(t, merr.IsRetryableErr(err))

		// Second immediate call hits cooldown without calling GetAccessKeyId again.
		_, err = c.Retrieve()
		require.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrIoTooManyRequests)
		assert.True(t, merr.IsRetryableErr(err))
	})

	t.Run("fallback stringified network errors classified as retryable", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			rawErr  error
			wantErr error
		}{
			{
				name:    "connection refused string",
				rawErr:  errors.New(`refresh EcsRamRole err: Get "http://100.100.100.200/latest/meta-data/ram/security-credentials/role": dial tcp 100.100.100.200:80: connect: connection refused`),
				wantErr: merr.ErrServiceUnavailable,
			},
			{
				name:    "client timeout string",
				rawErr:  errors.New(`refresh EcsRamRole err: context deadline exceeded (Client.Timeout exceeded while awaiting headers)`),
				wantErr: merr.ErrServiceUnavailable,
			},
			{
				name:    "connection reset string",
				rawErr:  errors.New(`refresh RoleArn sts token err: read tcp 10.0.0.1:12345->1.2.3.4:443: read: connection reset by peer`),
				wantErr: merr.ErrIoTooManyRequests,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				c := new(CredentialProvider)
				mockAliyunCreds := mocks.NewCredential(t)
				c.aliyunCreds = mockAliyunCreds
				mockAliyunCreds.EXPECT().GetAccessKeyId().Return(nil, tc.rawErr).Times(1)

				_, err := c.Retrieve()
				require.Error(t, err)
				assert.ErrorIs(t, err, tc.wantErr)
				assert.True(t, merr.IsRetryableErr(err))
				assert.False(t, errors.Is(err, context.DeadlineExceeded))
			})
		}
	})

	t.Run("retries once when session rotates mid-read", func(t *testing.T) {
		c := new(CredentialProvider)
		mockAliyunCreds := mocks.NewCredential(t)
		c.aliyunCreds = mockAliyunCreds

		oldAK := "STS.SESSION_A"
		newAK := "STS.SESSION_B"
		newSK := "SK.SESSION_B"
		newTok := "TOK.SESSION_B"

		// Attempt 1: GetAccessKeyId returns old session A after failed refresh,
		// then GetAccessKeySecret/GetSecurityToken succeed on session B, and
		// verification GetAccessKeyId observes session B -> triggers single retry.
		mockAliyunCreds.EXPECT().GetAccessKeyId().Return(&oldAK, nil).Once()
		mockAliyunCreds.EXPECT().GetAccessKeySecret().Return(&newSK, nil).Once()
		mockAliyunCreds.EXPECT().GetSecurityToken().Return(&newTok, nil).Once()
		mockAliyunCreds.EXPECT().GetAccessKeyId().Return(&newAK, nil).Once()

		// Attempt 2: consistent session B snapshot.
		mockAliyunCreds.EXPECT().GetAccessKeyId().Return(&newAK, nil).Once()
		mockAliyunCreds.EXPECT().GetAccessKeySecret().Return(&newSK, nil).Once()
		mockAliyunCreds.EXPECT().GetSecurityToken().Return(&newTok, nil).Once()
		mockAliyunCreds.EXPECT().GetAccessKeyId().Return(&newAK, nil).Once()

		ret, err := c.Retrieve()
		require.NoError(t, err)
		assert.Equal(t, newAK, ret.AccessKeyID)
		assert.Equal(t, newSK, ret.SecretAccessKey)
		assert.Equal(t, newTok, ret.SessionToken)
		assert.Equal(t, newAK, c.akCache)
	})

	t.Run("returns retryable error when session keeps rotating", func(t *testing.T) {
		c := new(CredentialProvider)
		mockAliyunCreds := mocks.NewCredential(t)
		c.aliyunCreds = mockAliyunCreds

		ak1, ak2, ak3, ak4 := "AK1", "AK2", "AK3", "AK4"
		mockAliyunCreds.EXPECT().GetAccessKeyId().Return(&ak1, nil).Once()
		mockAliyunCreds.EXPECT().GetAccessKeySecret().Return(&sk, nil).Once()
		mockAliyunCreds.EXPECT().GetSecurityToken().Return(&token, nil).Once()
		mockAliyunCreds.EXPECT().GetAccessKeyId().Return(&ak2, nil).Once()

		mockAliyunCreds.EXPECT().GetAccessKeyId().Return(&ak3, nil).Once()
		mockAliyunCreds.EXPECT().GetAccessKeySecret().Return(&sk, nil).Once()
		mockAliyunCreds.EXPECT().GetSecurityToken().Return(&token, nil).Once()
		mockAliyunCreds.EXPECT().GetAccessKeyId().Return(&ak4, nil).Once()

		_, err := c.Retrieve()
		require.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrServiceUnavailable)
		assert.True(t, merr.IsRetryableErr(err))
	})

	t.Run("ok", func(t *testing.T) {
		c := new(CredentialProvider)
		mockAliyunCreds := mocks.NewCredential(t)
		c.aliyunCreds = mockAliyunCreds
		mockAliyunCreds.EXPECT().GetAccessKeyId().Return(&ak, nil).Times(2)
		mockAliyunCreds.EXPECT().GetAccessKeySecret().Return(&sk, nil).Times(1)
		mockAliyunCreds.EXPECT().GetSecurityToken().Return(&token, nil).Times(1)
		ret, err := c.Retrieve()
		assert.NoError(t, err)
		assert.Equal(t, ak, ret.AccessKeyID)
		assert.Equal(t, sk, ret.SecretAccessKey)
		assert.Equal(t, token, ret.SessionToken)
		assert.Equal(t, c.akCache, ret.AccessKeyID)
	})
}

func TestCredentialProvider_IsExpired(t *testing.T) {
	c := new(CredentialProvider)
	mockAliyunCreds := mocks.NewCredential(t)
	c.aliyunCreds = mockAliyunCreds

	// IsExpired must always return true without invoking the underlying credential client.
	assert.True(t, c.IsExpired())
}

func TestCredentialProvider_OIDC_ClockAdvancesDuringFailure(t *testing.T) {
	t.Run("urgent cooldown uses post-request timestamp", func(t *testing.T) {
		now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
		var calls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			// Simulate a slow 10s STS failure before returning 503.
			now = now.Add(10 * time.Second)
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"Code":"ServiceUnavailable","Message":"overloaded"}`))
		}))
		defer srv.Close()

		p := newOIDCCredentialProvider(oidcConfig{
			roleArn:         "acs:ram::123:role/test",
			oidcProviderArn: "acs:ram::123:oidc-provider/ack",
			oidcTokenFile:   writeTempTokenFile(t, "jwt"),
			roleSessionName: "milvus",
			endpoint:        srv.URL,
		})
		p.nowFunc = func() time.Time { return now }
		p.httpClient = srv.Client()

		_, err := p.Retrieve()
		require.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrServiceUnavailable)
		assert.EqualValues(t, 1, calls.Load())

		// 1s after the slow failure returned, urgent 5s cooldown must still hold.
		now = now.Add(1 * time.Second)
		_, err = p.Retrieve()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "cooldown")
		assert.EqualValues(t, 1, calls.Load())
	})

	t.Run("cache expiring during slow failure is not returned", func(t *testing.T) {
		now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
		var calls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n := calls.Add(1)
			if n == 1 {
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write(makeSTSJSON("STS.OLD", "SK.OLD", "TOK.OLD", now.Add(10*time.Minute)))
				return
			}
			// Advance past cached expiration while the refresh request is in flight.
			now = now.Add(8 * time.Second)
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"Code":"Throttling.User","Message":"throttled"}`))
		}))
		defer srv.Close()

		p := newOIDCCredentialProvider(oidcConfig{
			roleArn:         "acs:ram::123:role/test",
			oidcProviderArn: "acs:ram::123:oidc-provider/ack",
			oidcTokenFile:   writeTempTokenFile(t, "jwt"),
			roleSessionName: "milvus",
			endpoint:        srv.URL,
		})
		p.nowFunc = func() time.Time { return now }
		p.httpClient = srv.Client()

		v, err := p.Retrieve()
		require.NoError(t, err)
		assert.Equal(t, "STS.OLD", v.AccessKeyID)

		// Move to 5s before expiry (within grace period); refresh takes 8s and fails.
		now = now.Add(9*time.Minute + 55*time.Second)
		_, err = p.Retrieve()
		require.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrIoTooManyRequests)
		assert.Empty(t, p.credentials.AccessKeyID)
	})
}

func TestCredentialProvider_OIDC_InternalTimeoutDoesNotLeakContextDeadline(t *testing.T) {
	unblock := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-unblock
	}))
	defer func() {
		close(unblock)
		srv.Close()
	}()

	p := newOIDCCredentialProvider(oidcConfig{
		roleArn:         "acs:ram::123:role/test",
		oidcProviderArn: "acs:ram::123:oidc-provider/ack",
		oidcTokenFile:   writeTempTokenFile(t, "jwt"),
		roleSessionName: "milvus",
		endpoint:        srv.URL,
	})
	p.httpClient = &http.Client{Timeout: 50 * time.Millisecond}

	_, err := p.Retrieve()
	require.Error(t, err)
	assert.ErrorIs(t, err, merr.ErrServiceUnavailable)
	assert.True(t, merr.IsRetryableErr(err))
	assert.False(t, errors.Is(err, context.DeadlineExceeded), "internal STS timeout must not look like caller context deadline")
}

func TestCredentialProvider_OIDC_InvalidateForcesRefresh(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		w.WriteHeader(http.StatusOK)
		if n == 1 {
			_, _ = w.Write(makeSTSJSON("STS.FIRST", "SK1", "TOK1", now.Add(1*time.Hour)))
			return
		}
		_, _ = w.Write(makeSTSJSON("STS.SECOND", "SK2", "TOK2", now.Add(2*time.Hour)))
	}))
	defer srv.Close()

	p := newOIDCCredentialProvider(oidcConfig{
		roleArn:         "acs:ram::123:role/test",
		oidcProviderArn: "acs:ram::123:oidc-provider/ack",
		oidcTokenFile:   writeTempTokenFile(t, "jwt"),
		roleSessionName: "milvus",
		endpoint:        srv.URL,
	})
	p.nowFunc = func() time.Time { return now }
	p.httpClient = srv.Client()

	v, err := p.Retrieve()
	require.NoError(t, err)
	assert.Equal(t, "STS.FIRST", v.AccessKeyID)
	assert.EqualValues(t, 1, calls.Load())

	// Normal call hits cache.
	v, err = p.Retrieve()
	require.NoError(t, err)
	assert.Equal(t, "STS.FIRST", v.AccessKeyID)
	assert.EqualValues(t, 1, calls.Load())

	// Invalidate forces next Retrieve to fetch fresh credentials immediately.
	p.Invalidate()
	v, err = p.Retrieve()
	require.NoError(t, err)
	assert.Equal(t, "STS.SECOND", v.AccessKeyID)
	assert.EqualValues(t, 2, calls.Load())

	// Subsequent call hits cache again.
	v, err = p.Retrieve()
	require.NoError(t, err)
	assert.Equal(t, "STS.SECOND", v.AccessKeyID)
	assert.EqualValues(t, 2, calls.Load())
}

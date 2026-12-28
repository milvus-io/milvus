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
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/minio/minio-go/v7"
	minioCred "github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/tencentcloud/tencentcloud-sdk-go/tencentcloud/common"
	"golang.org/x/time/rate"

	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const (
	defaultSTSEndpoint     = "https://sts.tencentcloudapi.com"
	defaultRoleSessionName = "milvus-tke-oidc"
	defaultDurationSeconds = int64(7200)
	minDurationSeconds     = int64(900)
	maxDurationSeconds     = int64(43200)

	stsAPIAction        = "AssumeRoleWithWebIdentity"
	stsAPIVersion       = "2018-08-13"
	stsAPILanguage      = "en-US"
	maxSTSResponseBytes = 1 << 20 // 1 MiB

	stsRequestTimeout = 10 * time.Second
	stsConnectTimeout = 5 * time.Second

	hardExpirationSkew   = 30 * time.Second // safety skew margin before hard expiry
	softRefreshBaseGrace = 3 * time.Minute  // minimum pre-expiry proactive refresh window
	softRefreshMaxJitter = 12 * time.Minute // additional jitter in [0, 12m] -> [3m, 15m]
	reloadCooldownNormal = 30 * time.Second // base cooldown when valid cached credentials still exist
	reloadCooldownUrgent = 5 * time.Second  // base cooldown when credentials are empty or hard-expired

	cooldownWarnRateLimit = rate.Limit(0.2) // at most 1 warn log per 5s on cooldown fast-path

	envRegion     = "TKE_REGION"
	envRoleArn    = "TKE_ROLE_ARN"
	envProviderID = "TKE_PROVIDER_ID"
	//nolint:gosec // env var name, not a hardcoded credential
	envWebIdentityTokenFile = "TKE_WEB_IDENTITY_TOKEN_FILE"
	envRoleSessionName      = "TKE_ROLE_SESSION_NAME"
	envSTSEndpoint          = "TKE_STS_ENDPOINT"
	envSTSEndpointFallback  = "TENCENTCLOUD_STS_ENDPOINT"
	envDurationSeconds      = "TKE_DURATION_SECONDS"
)

type oidcConfig struct {
	region          string
	roleArn         string
	providerID      string
	tokenFile       string
	roleSessionName string
	endpoint        string
	durationSeconds int64
}

type assumeRoleWithWebIdentityRequest struct {
	ProviderID       string `json:"ProviderId"`
	WebIdentityToken string `json:"WebIdentityToken"`
	RoleArn          string `json:"RoleArn"`
	RoleSessionName  string `json:"RoleSessionName"`
	DurationSeconds  int64  `json:"DurationSeconds"`
}

type tencentSTSResponse struct {
	Response struct {
		Error *struct {
			Code    string `json:"Code"`
			Message string `json:"Message"`
		} `json:"Error"`
		Credentials *struct {
			Token        string `json:"Token"`
			TmpSecretID  string `json:"TmpSecretId"`
			TmpSecretKey string `json:"TmpSecretKey"`
		} `json:"Credentials"`
		ExpiredTime int64  `json:"ExpiredTime"`
		Expiration  string `json:"Expiration"`
		RequestID   string `json:"RequestId"`
	} `json:"Response"`
}

type stsAPIError struct {
	StatusCode int
	Code       string
	Message    string
	RequestID  string
}

func (e *stsAPIError) Error() string {
	if e.Code != "" {
		return fmt.Sprintf("tencent STS error: httpStatus=%d code=%s requestId=%s message=%s",
			e.StatusCode, e.Code, e.RequestID, e.Message)
	}
	return fmt.Sprintf("tencent STS error: httpStatus=%d message=%s", e.StatusCode, e.Message)
}

type inflightRefresh struct {
	done         chan struct{}
	startGen     uint64
	creds        minioCred.Value
	credsHardExp time.Time
	err          error
}

var (
	globalOIDCProvidersMu sync.Mutex
	globalOIDCProviders   = make(map[oidcConfig]*CredentialProvider)
)

// NewMinioClient returns a minio.Client which is compatible for Tencent COS.
func NewMinioClient(address string, opts *minio.Options) (*minio.Client, error) {
	if opts == nil {
		opts = &minio.Options{}
	}
	if opts.Creds == nil {
		credProvider, err := NewCredentialProvider()
		if err != nil {
			return nil, merr.Wrap(err, "failed to create credential provider")
		}
		opts.Creds = minioCred.New(credProvider)
	}
	if address == "" {
		address = fmt.Sprintf("cos.%s.myqcloud.com", opts.Region)
		opts.Secure = true
	}
	return minio.New(address, opts)
}

// Credential is defined to mock tencent credential.Credentials
//
//go:generate mockery --name=Credential --with-expecter
type Credential interface {
	common.CredentialIface
}

// CredentialProvider implements "github.com/minio/minio-go/v7/pkg/credentials".Provider
// for Tencent Cloud TKE OIDC workload identity. It calls Tencent STS
// AssumeRoleWithWebIdentity directly over net/http with bounded timeouts,
// process-wide singleton caching, three-zone credential lifecycle (valid /
// jittered soft-refresh with stale-while-valid fallback / hard-expired with
// skew safety margin), jittered cooldowns, and typed merr error classification.
type CredentialProvider struct {
	oidc *oidcConfig

	refreshMu            sync.Mutex
	credentials          minioCred.Value
	expiration           time.Time
	hardExpiration       time.Time
	softRefreshAt        time.Time
	forceRefresh         bool
	generation           uint64
	inflight             *inflightRefresh
	lastReloadFailed     bool
	lastFailedReloadTime time.Time
	lastCooldownFactor   float64
	lastError            error
	stsSuccessCount      atomic.Int64
	stsFailureCount      atomic.Int64

	nowFunc       func() time.Time
	randFloatFunc func() float64
	httpClient    *http.Client
}

func resolveOIDCConfigFromEnv() (*oidcConfig, error) {
	region := strings.TrimSpace(os.Getenv(envRegion))
	if region == "" {
		return nil, merr.WrapErrIoInvalidCredentials("tencent-sts", errors.Errorf("env %s not exist", envRegion))
	}
	roleArn := strings.TrimSpace(os.Getenv(envRoleArn))
	if roleArn == "" {
		return nil, merr.WrapErrIoInvalidCredentials("tencent-sts", errors.Errorf("env %s not exist", envRoleArn))
	}
	providerID := strings.TrimSpace(os.Getenv(envProviderID))
	if providerID == "" {
		return nil, merr.WrapErrIoInvalidCredentials("tencent-sts", errors.Errorf("env %s not exist", envProviderID))
	}
	tokenFile := strings.TrimSpace(os.Getenv(envWebIdentityTokenFile))
	if tokenFile == "" {
		return nil, merr.WrapErrIoInvalidCredentials("tencent-sts", errors.Errorf("env %s not exist", envWebIdentityTokenFile))
	}

	sessionName := strings.TrimSpace(os.Getenv(envRoleSessionName))
	if sessionName == "" {
		sessionName = defaultRoleSessionName
	}

	endpoint := strings.TrimSpace(os.Getenv(envSTSEndpoint))
	if endpoint == "" {
		endpoint = strings.TrimSpace(os.Getenv(envSTSEndpointFallback))
	}
	if endpoint == "" {
		endpoint = defaultSTSEndpoint
	} else if !strings.HasPrefix(endpoint, "http://") && !strings.HasPrefix(endpoint, "https://") {
		endpoint = "https://" + endpoint
	}
	endpoint = strings.TrimRight(endpoint, "/")

	durationSeconds := defaultDurationSeconds
	if rawDur := strings.TrimSpace(os.Getenv(envDurationSeconds)); rawDur != "" {
		parsed, err := strconv.ParseInt(rawDur, 10, 64)
		if err != nil || parsed < minDurationSeconds || parsed > maxDurationSeconds {
			mlog.Warn(context.TODO(), "Tencent credential provider: invalid TKE_DURATION_SECONDS, falling back to default",
				mlog.String("value", rawDur),
				mlog.Int64("min", minDurationSeconds),
				mlog.Int64("max", maxDurationSeconds),
				mlog.Int64("default", defaultDurationSeconds))
		} else {
			durationSeconds = parsed
		}
	}

	return &oidcConfig{
		region:          region,
		roleArn:         roleArn,
		providerID:      providerID,
		tokenFile:       tokenFile,
		roleSessionName: sessionName,
		endpoint:        endpoint,
		durationSeconds: durationSeconds,
	}, nil
}

func defaultSTSHTTPClient() *http.Client {
	return &http.Client{
		Timeout: stsRequestTimeout,
		Transport: &http.Transport{
			Proxy: http.ProxyFromEnvironment,
			DialContext: (&net.Dialer{
				Timeout:   stsConnectTimeout,
				KeepAlive: 30 * time.Second,
			}).DialContext,
			TLSHandshakeTimeout:   stsConnectTimeout,
			ResponseHeaderTimeout: stsConnectTimeout,
			MaxIdleConns:          4,
			IdleConnTimeout:       60 * time.Second,
		},
	}
}

func newOIDCCredentialProvider(cfg oidcConfig) *CredentialProvider {
	cfgCopy := cfg
	return &CredentialProvider{
		oidc:       &cfgCopy,
		httpClient: defaultSTSHTTPClient(),
	}
}

// NewCredentialProvider returns a process-wide singleton TKE OIDC credential
// provider keyed by the resolved OIDC configuration. Required TKE_* environment
// variables are validated eagerly so misconfiguration fails fast at startup,
// while the network STS call is deferred to Retrieve().
func NewCredentialProvider() (minioCred.Provider, error) {
	cfg, err := resolveOIDCConfigFromEnv()
	if err != nil {
		return nil, err
	}

	globalOIDCProvidersMu.Lock()
	defer globalOIDCProvidersMu.Unlock()
	if existing, found := globalOIDCProviders[*cfg]; found {
		return existing, nil
	}
	p := newOIDCCredentialProvider(*cfg)
	globalOIDCProviders[*cfg] = p
	return p, nil
}

// InvalidateCachedCredentials marks cached OIDC providers for refresh on the
// next Retrieve call (e.g. after an IAM 403 client rebuild) while preserving
// still-valid cached credentials as fallback if the refresh fails transiently.
func InvalidateCachedCredentials() {
	globalOIDCProvidersMu.Lock()
	providers := make([]*CredentialProvider, 0, len(globalOIDCProviders))
	for _, p := range globalOIDCProviders {
		providers = append(providers, p)
	}
	globalOIDCProvidersMu.Unlock()
	for _, p := range providers {
		p.Invalidate()
	}
}

// Invalidate forces the next Retrieve call to refresh credentials from STS
// once any active failure cooldown has elapsed.
func (c *CredentialProvider) Invalidate() {
	c.refreshMu.Lock()
	defer c.refreshMu.Unlock()
	c.forceRefresh = true
	c.generation++
}

func (c *CredentialProvider) now() time.Time {
	if c.nowFunc != nil {
		return c.nowFunc().UTC()
	}
	return time.Now().UTC()
}

// randFloat returns a uniform random number in [0.0, 1.0].
func (c *CredentialProvider) randFloat() float64 {
	if c.randFloatFunc != nil {
		v := c.randFloatFunc()
		if v < 0 {
			return 0
		}
		if v > 1 {
			return 1
		}
		return v
	}
	const scale = 1_000_000
	v, err := rand.Int(rand.Reader, big.NewInt(scale+1))
	if err != nil {
		return 0.5
	}
	return float64(v.Int64()) / float64(scale)
}

func (c *CredentialProvider) getHTTPClient() *http.Client {
	if c.httpClient == nil {
		c.httpClient = defaultSTSHTTPClient()
	}
	return c.httpClient
}

// hasUsableCachedCredentials reports whether cached credentials exist and are
// strictly before the skew-adjusted hard expiration boundary.
// Caller must hold c.refreshMu.
func (c *CredentialProvider) hasUsableCachedCredentials(now time.Time) bool {
	if c.credentials.AccessKeyID == "" || c.expiration.IsZero() {
		return false
	}
	if !c.hardExpiration.IsZero() {
		return now.Before(c.hardExpiration)
	}
	return now.Before(c.expiration.Add(-hardExpirationSkew))
}

// effectiveCooldownLocked returns the jittered cooldown duration based on
// whether usable cached credentials remain.
// Caller must hold c.refreshMu.
func (c *CredentialProvider) effectiveCooldownLocked(now time.Time) time.Duration {
	base := reloadCooldownNormal
	if !c.hasUsableCachedCredentials(now) {
		base = reloadCooldownUrgent
	}
	factor := c.lastCooldownFactor
	if factor <= 0 {
		factor = 1.0
	}
	return time.Duration(float64(base) * factor)
}

// isInCooldownLocked reports whether a recent refresh failure occurred and the
// jittered cooldown interval has not yet elapsed.
// Caller must hold c.refreshMu.
func (c *CredentialProvider) isInCooldownLocked(now time.Time) bool {
	if !c.lastReloadFailed {
		return false
	}
	return now.Sub(c.lastFailedReloadTime) < c.effectiveCooldownLocked(now)
}

func (c *CredentialProvider) cooldownErrorLocked() error {
	if c.lastError != nil {
		return merr.Wrap(c.lastError, "tencent STS refresh in cooldown")
	}
	return merr.WrapErrServiceUnavailableMsg("tencent STS refresh in cooldown, no valid cached credentials available")
}

// computeLifecycleTimes computes hardExpiration (with safety skew scaled for
// short TTLs) and jittered softRefreshAt (3m + rand[0, 12m] before hardExpiration,
// clamped to ttl/3).
func (c *CredentialProvider) computeLifecycleTimes(issuedAt, expiration time.Time) (time.Time, time.Time) {
	ttl := expiration.Sub(issuedAt)
	skew := hardExpirationSkew
	if maxSkew := ttl / 10; skew > maxSkew {
		skew = maxSkew
	}
	hardExp := expiration.Add(-skew)

	maxSoftWindow := ttl / 3
	baseGrace := softRefreshBaseGrace
	maxJitter := softRefreshMaxJitter
	if baseGrace+maxJitter > maxSoftWindow {
		if baseGrace > maxSoftWindow {
			baseGrace = maxSoftWindow / 2
			maxJitter = maxSoftWindow - baseGrace
		} else {
			maxJitter = maxSoftWindow - baseGrace
		}
	}
	softWindow := baseGrace + time.Duration(c.randFloat()*float64(maxJitter))
	softRefreshAt := hardExp.Add(-softWindow)
	return hardExp, softRefreshAt
}

// Retrieve returns current credentials, refreshing from Tencent STS when needed.
//   - Zone 1 (now < softRefreshAt): returns cached credentials under lock.
//   - Zone 2 (softRefreshAt <= now < hardExpiration): triggers a single-flight
//     asynchronous background refresh and returns still-usable cached credentials
//     immediately so callers (including minio-go's Credentials.Get mutex) never
//     stall on STS I/O; refresh failures preserve cached credentials with a
//     30s±20% cooldown.
//   - Zone 3 (now >= hardExpiration or empty cache) or forced invalidation:
//     never returns expired credentials; coalesces concurrent callers onto a
//     single synchronous STS request and enforces 5s±20% urgent cooldown on failure.
func (c *CredentialProvider) Retrieve() (minioCred.Value, error) {
	for {
		c.refreshMu.Lock()
		now := c.now()

		// Zone 1: Valid and before soft refresh window.
		if !c.forceRefresh && c.hasUsableCachedCredentials(now) && now.Before(c.softRefreshAt) {
			creds := c.credentials
			c.refreshMu.Unlock()
			return creds, nil
		}

		// Another goroutine is currently refreshing.
		if c.inflight != nil {
			// Zone 2 non-blocking fast-path: return still-usable cached credentials
			// immediately so concurrent COS I/O does not stall on an in-flight STS call.
			if !c.forceRefresh && c.hasUsableCachedCredentials(now) {
				creds := c.credentials
				c.refreshMu.Unlock()
				return creds, nil
			}
			// Zone 3 or forced invalidation: coalesce on the in-flight refresh.
			call := c.inflight
			obsGen := c.generation
			c.refreshMu.Unlock()
			<-call.done
			if call.startGen != obsGen {
				// Invalidate() occurred while that refresh was already in flight; re-check.
				continue
			}
			if call.err == nil {
				c.refreshMu.Lock()
				usable := !call.credsHardExp.IsZero() && c.now().Before(call.credsHardExp)
				c.refreshMu.Unlock()
				if !usable {
					// Credentials returned by the coalesced refresh (e.g. a Zone 2
					// fallback chosen just before hardExpiration) are now at or past
					// hardExpiration; loop to re-evaluate Zone 3.
					continue
				}
			}
			return call.creds, call.err
		}

		// Cooldown check before starting a new STS call.
		if c.isInCooldownLocked(now) {
			if c.hasUsableCachedCredentials(now) {
				creds := c.credentials
				exp := c.expiration
				lastErr := c.lastError
				c.refreshMu.Unlock()
				mlog.RatedWarn(context.TODO(), cooldownWarnRateLimit,
					"Tencent credential provider: in cooldown after failure, returning cached credentials",
					mlog.String("provider", "tencent-sts"),
					mlog.String("region", c.oidc.region),
					mlog.String("cooldown_mode", "normal"),
					mlog.Time("cached_expiration", exp),
					mlog.Err(lastErr))
				return creds, nil
			}
			// Expired/skew-unsafe credentials must not be retained or returned.
			c.credentials = minioCred.Value{}
			c.expiration = time.Time{}
			c.hardExpiration = time.Time{}
			c.softRefreshAt = time.Time{}
			err := c.cooldownErrorLocked()
			lastErr := c.lastError
			c.refreshMu.Unlock()
			mlog.RatedWarn(context.TODO(), cooldownWarnRateLimit,
				"Tencent credential provider: in cooldown after failure, no valid cached credentials available",
				mlog.String("provider", "tencent-sts"),
				mlog.String("region", c.oidc.region),
				mlog.String("cooldown_mode", "urgent"),
				mlog.Err(lastErr))
			return minioCred.Value{}, err
		}

		// Become the single-flight refresh leader.
		startGen := c.generation
		call := &inflightRefresh{
			done:     make(chan struct{}),
			startGen: startGen,
		}
		c.inflight = call
		hasSucceededBefore := c.stsSuccessCount.Load() > 0
		if !c.forceRefresh && c.hasUsableCachedCredentials(now) {
			// Zone 2: run the refresh asynchronously so the caller (and minio-go's
			// Credentials.Get mutex) does not block on STS network I/O while valid
			// credentials are still cached.
			cachedCreds := c.credentials
			c.refreshMu.Unlock()
			go func() {
				_, _ = c.executeRefreshLeader(now, hasSucceededBefore, startGen, call)
			}()
			return cachedCreds, nil
		}
		c.refreshMu.Unlock()

		return c.executeRefreshLeader(now, hasSucceededBefore, startGen, call)
	}
}

func (c *CredentialProvider) executeRefreshLeader(
	now time.Time,
	hasSucceededBefore bool,
	startGen uint64,
	call *inflightRefresh,
) (minioCred.Value, error) {
	resCreds := minioCred.Value{}
	resHardExp := time.Time{}
	resErr := merr.WrapErrServiceUnavailableMsg("tencent STS refresh aborted")
	defer func() {
		call.creds = resCreds
		call.credsHardExp = resHardExp
		call.err = resErr
		c.refreshMu.Lock()
		if c.inflight == call {
			c.inflight = nil
		}
		c.refreshMu.Unlock()
		close(call.done)
	}()

	startWall := time.Now()
	creds, expiration, requestID, err := c.fetchOIDCCredentials(now, hasSucceededBefore)
	latency := time.Since(startWall)

	c.refreshMu.Lock()
	after := c.now()
	if err == nil && !expiration.After(after) {
		err = merr.WrapErrServiceUnavailableMsg(
			"tencent STS returned already-expired credentials (%s)", expiration.Format(time.RFC3339))
	}
	if err != nil {
		c.stsFailureCount.Add(1)
		c.lastReloadFailed = true
		c.lastFailedReloadTime = after
		c.lastCooldownFactor = 0.8 + 0.4*c.randFloat()
		c.lastError = err
		cooldown := c.effectiveCooldownLocked(after)

		if c.hasUsableCachedCredentials(after) {
			fallbackCreds := c.credentials
			cachedExp := c.expiration
			cachedHardExp := c.hardExpiration
			if cachedHardExp.IsZero() {
				cachedHardExp = cachedExp.Add(-hardExpirationSkew)
			}
			c.refreshMu.Unlock()

			mlog.Warn(context.TODO(), "Tencent credential provider: STS refresh failed, falling back to cached credentials",
				mlog.String("provider", "tencent-sts"),
				mlog.String("region", c.oidc.region),
				mlog.String("endpoint", c.oidc.endpoint),
				mlog.Time("cached_expiration", cachedExp),
				mlog.Time("hard_expiration", cachedHardExp),
				mlog.Duration("cooldown", cooldown),
				mlog.Duration("latency", latency),
				mlog.Int64("sts_success", c.stsSuccessCount.Load()),
				mlog.Int64("sts_failure", c.stsFailureCount.Load()),
				mlog.Err(err))
			resCreds = fallbackCreds
			resHardExp = cachedHardExp
			resErr = nil
			return resCreds, resErr
		}

		// Hard-expired or empty: clear cache and NEVER return expired credentials.
		c.credentials = minioCred.Value{}
		c.expiration = time.Time{}
		c.hardExpiration = time.Time{}
		c.softRefreshAt = time.Time{}
		c.refreshMu.Unlock()

		mlog.Warn(context.TODO(), "Tencent credential provider: STS refresh failed with no valid cached credentials",
			mlog.String("provider", "tencent-sts"),
			mlog.String("region", c.oidc.region),
			mlog.String("endpoint", c.oidc.endpoint),
			mlog.Duration("cooldown", cooldown),
			mlog.Duration("latency", latency),
			mlog.Int64("sts_success", c.stsSuccessCount.Load()),
			mlog.Int64("sts_failure", c.stsFailureCount.Load()),
			mlog.Err(err))
		resCreds = minioCred.Value{}
		resHardExp = time.Time{}
		resErr = err
		return resCreds, resErr
	}

	hardExp, softRefreshAt := c.computeLifecycleTimes(after, expiration)
	c.stsSuccessCount.Add(1)
	c.credentials = creds
	c.expiration = expiration
	c.hardExpiration = hardExp
	c.softRefreshAt = softRefreshAt
	if c.generation == startGen {
		c.forceRefresh = false
	}
	c.lastReloadFailed = false
	c.lastError = nil
	c.refreshMu.Unlock()

	akPrefix := "***"
	if len(creds.AccessKeyID) > 4 {
		akPrefix = creds.AccessKeyID[:4] + "***"
	}
	mlog.Info(context.TODO(), "Tencent credential provider: credentials retrieved successfully",
		mlog.String("provider", "tencent-sts"),
		mlog.String("region", c.oidc.region),
		mlog.String("endpoint", c.oidc.endpoint),
		mlog.String("ak_prefix", akPrefix),
		mlog.String("request_id", requestID),
		mlog.Time("expiration", expiration),
		mlog.Time("hard_expiration", hardExp),
		mlog.Time("soft_refresh_at", softRefreshAt),
		mlog.Duration("latency", latency),
		mlog.Int64("sts_success", c.stsSuccessCount.Load()),
		mlog.Int64("sts_failure", c.stsFailureCount.Load()))

	resCreds = creds
	resHardExp = hardExp
	resErr = nil
	return resCreds, resErr
}

func (c *CredentialProvider) fetchOIDCCredentials(now time.Time, hasSucceededBefore bool) (minioCred.Value, time.Time, string, error) {
	tokenBytes, err := os.ReadFile(c.oidc.tokenFile)
	if err != nil {
		if hasSucceededBefore {
			return minioCred.Value{}, time.Time{}, "", merr.WrapErrServiceUnavailableMsg("failed to read Tencent OIDC token file during refresh: %v", err)
		}
		return minioCred.Value{}, time.Time{}, "", merr.WrapErrIoInvalidCredentials("tencent-sts", errors.Wrap(err, "failed to read OIDC token file"))
	}
	oidcToken := strings.TrimSpace(string(tokenBytes))
	if oidcToken == "" {
		if hasSucceededBefore {
			return minioCred.Value{}, time.Time{}, "", merr.WrapErrServiceUnavailableMsg("tencent OIDC token file is temporarily empty during refresh")
		}
		return minioCred.Value{}, time.Time{}, "", merr.WrapErrIoInvalidCredentials("tencent-sts", errors.New("OIDC token file is empty"))
	}

	reqBody, err := json.Marshal(assumeRoleWithWebIdentityRequest{
		ProviderID:       c.oidc.providerID,
		WebIdentityToken: oidcToken,
		RoleArn:          c.oidc.roleArn,
		RoleSessionName:  c.oidc.roleSessionName,
		DurationSeconds:  c.oidc.durationSeconds,
	})
	if err != nil {
		return minioCred.Value{}, time.Time{}, "", merr.WrapErrServiceUnavailableErr(err, "failed to marshal Tencent STS request")
	}

	req, err := http.NewRequest(http.MethodPost, c.oidc.endpoint+"/", bytes.NewReader(reqBody))
	if err != nil {
		return minioCred.Value{}, time.Time{}, "", merr.WrapErrIoInvalidCredentials("tencent-sts", errors.Wrap(err, "failed to build Tencent STS request"))
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept-Encoding", "identity")
	req.Header.Set("Authorization", "SKIP")
	req.Header.Set("X-TC-Action", stsAPIAction)
	req.Header.Set("X-TC-Version", stsAPIVersion)
	req.Header.Set("X-TC-Timestamp", strconv.FormatInt(now.Unix(), 10))
	req.Header.Set("X-TC-Region", c.oidc.region)
	req.Header.Set("X-TC-Language", stsAPILanguage)

	resp, err := c.getHTTPClient().Do(req)
	if err != nil {
		return minioCred.Value{}, time.Time{}, "", classifySTSNetworkError(err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxSTSResponseBytes))
	if err != nil {
		return minioCred.Value{}, time.Time{}, "", classifySTSNetworkError(err)
	}

	if resp.StatusCode != http.StatusOK {
		return minioCred.Value{}, time.Time{}, "", classifySTSHTTPError(resp.StatusCode, body, hasSucceededBefore)
	}

	var parsed tencentSTSResponse
	if err := json.Unmarshal(body, &parsed); err != nil {
		return minioCred.Value{}, time.Time{}, "", merr.WrapErrServiceUnavailableErr(err, "failed to parse Tencent STS response")
	}

	// Tencent Cloud API v3 returns service errors inside HTTP 200 OK JSON.
	if parsed.Response.Error != nil && strings.TrimSpace(parsed.Response.Error.Code) != "" {
		return minioCred.Value{}, time.Time{}, parsed.Response.RequestID, classifySTSError(
			resp.StatusCode,
			parsed.Response.Error.Code,
			parsed.Response.Error.Message,
			parsed.Response.RequestID,
			hasSucceededBefore,
		)
	}

	if parsed.Response.Credentials == nil {
		return minioCred.Value{}, time.Time{}, parsed.Response.RequestID, merr.WrapErrServiceUnavailableMsg("tencent STS returned empty credentials object")
	}

	ak := strings.TrimSpace(parsed.Response.Credentials.TmpSecretID)
	sk := strings.TrimSpace(parsed.Response.Credentials.TmpSecretKey)
	token := strings.TrimSpace(parsed.Response.Credentials.Token)
	if ak == "" || sk == "" || token == "" {
		return minioCred.Value{}, time.Time{}, parsed.Response.RequestID, merr.WrapErrServiceUnavailableMsg("tencent STS returned incomplete credentials")
	}

	expiration, err := parseSTSExpiration(parsed.Response.Expiration, parsed.Response.ExpiredTime)
	if err != nil {
		return minioCred.Value{}, time.Time{}, parsed.Response.RequestID, err
	}
	if !expiration.After(c.now()) {
		return minioCred.Value{}, time.Time{}, parsed.Response.RequestID, merr.WrapErrServiceUnavailableMsg(
			"tencent STS returned already-expired credentials (%s)", expiration.Format(time.RFC3339))
	}

	return minioCred.Value{
		AccessKeyID:     ak,
		SecretAccessKey: sk,
		SessionToken:    token,
		Expiration:      expiration,
		SignerType:      minioCred.SignatureV4,
	}, expiration, strings.TrimSpace(parsed.Response.RequestID), nil
}

func parseSTSExpiration(expStr string, expiredTime int64) (time.Time, error) {
	expStr = strings.TrimSpace(expStr)
	var expFromStr time.Time
	hasStr := false
	if expStr != "" {
		t, err := time.Parse(time.RFC3339, expStr)
		if err != nil {
			return time.Time{}, merr.WrapErrServiceUnavailableErr(err, "failed to parse Tencent STS expiration %q", expStr)
		}
		expFromStr = t.UTC()
		hasStr = true
	}

	var expFromUnix time.Time
	hasUnix := expiredTime > 0
	if hasUnix {
		expFromUnix = time.Unix(expiredTime, 0).UTC()
	}

	switch {
	case hasStr && hasUnix:
		if expFromUnix.Before(expFromStr) {
			return expFromUnix, nil
		}
		return expFromStr, nil
	case hasStr:
		return expFromStr, nil
	case hasUnix:
		return expFromUnix, nil
	default:
		return time.Time{}, merr.WrapErrServiceUnavailableMsg("tencent STS response missing Expiration and ExpiredTime")
	}
}

// IsExpired always returns true so minio's Credentials.Get() calls Retrieve()
// directly without a separate IsExpired() STS round-trip (eliminating 2x-4x STS
// amplification and ensuring every minio client sharing the singleton observes
// refreshed credentials immediately). Retrieve() serves cache hits under a fast
// in-memory check.
func (c *CredentialProvider) IsExpired() bool {
	return true
}

func classifySTSNetworkError(err error) error {
	if errors.Is(err, syscall.ECONNRESET) {
		return merr.WrapErrIoTooManyRequests("tencent-sts", err)
	}
	// Do not retain the underlying http.Client error chain: internal timeouts
	// satisfy errors.Is(err, context.DeadlineExceeded) even though STS uses
	// context.Background(), which would otherwise abort downstream retries.
	return merr.WrapErrServiceUnavailableMsg("tencent STS network error: %v", err)
}

func classifySTSHTTPError(statusCode int, body []byte, hasSucceededBefore bool) error {
	var parsed tencentSTSResponse
	_ = json.Unmarshal(body, &parsed)

	var code, message, requestID string
	if parsed.Response.Error != nil {
		code = parsed.Response.Error.Code
		message = parsed.Response.Error.Message
	}
	requestID = parsed.Response.RequestID
	if strings.TrimSpace(message) == "" && len(body) > 0 {
		msg := strings.TrimSpace(string(body))
		if len(msg) > 256 {
			msg = msg[:256]
		}
		message = msg
	}
	return classifySTSError(statusCode, code, message, requestID, hasSucceededBefore)
}

func classifySTSError(statusCode int, code, message, requestID string, hasSucceededBefore bool) error {
	code = strings.TrimSpace(code)
	message = strings.TrimSpace(message)
	requestID = strings.TrimSpace(requestID)

	apiErr := &stsAPIError{
		StatusCode: statusCode,
		Code:       code,
		Message:    message,
		RequestID:  requestID,
	}

	// Rate-limiting / quota throttling (check InvalidParameter.OverLimit before generic InvalidParameter.*).
	if statusCode == http.StatusTooManyRequests ||
		isCodeOrPrefix(code, "RequestLimitExceeded") ||
		isCodeOrPrefix(code, "LimitExceeded") ||
		code == "InvalidParameter.OverLimit" {
		return merr.WrapErrIoTooManyRequests("tencent-sts", apiErr)
	}

	// Transient server errors.
	if statusCode >= http.StatusInternalServerError ||
		statusCode == http.StatusRequestTimeout ||
		isCodeOrPrefix(code, "InternalError") ||
		isCodeOrPrefix(code, "ResourceUnavailable") ||
		isCodeOrPrefix(code, "ServiceUnavailable") ||
		isCodeOrPrefix(code, "RequestTimeout") {
		return merr.WrapErrServiceUnavailableErr(apiErr, "tencent STS temporarily unavailable")
	}

	// Post-success OIDC token rotation lag: keep retryable so kubelet projected
	// JWT rotation glitches do not fail segments or crash writebuffer.
	if hasSucceededBefore && strings.HasPrefix(code, "InvalidParameter.WebIdentityToken") {
		return merr.WrapErrServiceUnavailableErr(apiErr, "tencent STS transient web identity token error")
	}

	// Permanent auth/parameter misconfiguration.
	return merr.WrapErrIoInvalidCredentials("tencent-sts", apiErr)
}

func isCodeOrPrefix(code, prefix string) bool {
	return code == prefix || strings.HasPrefix(code, prefix+".")
}

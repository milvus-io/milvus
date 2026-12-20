package aliyun

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/aliyun/credentials-go/credentials" // >= v1.2.6
	"github.com/cockroachdb/errors"
	"github.com/minio/minio-go/v7"
	minioCred "github.com/minio/minio-go/v7/pkg/credentials"

	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const (
	OSSAddressFeatureString = "aliyuncs.com"
	OSSDefaultAddress       = "oss.aliyuncs.com"

	defaultSTSEndpoint     = "https://sts.aliyuncs.com"
	defaultRoleSessionName = "defaultSessionName"
	maxSTSResponseBytes    = 1 << 20 // 1 MiB

	reloadCooldownNormal  = 30 * time.Second // cooldown when valid credentials still exist
	reloadCooldownUrgent  = 5 * time.Second  // cooldown when credentials are empty or expired
	expirationGracePeriod = 3 * time.Minute  // refresh before expiration, matching C++ and Huawei layers
	stsRequestTimeout     = 10 * time.Second
	stsConnectTimeout     = 5 * time.Second

	envAccessKeyID       = "ALIBABA_CLOUD_ACCESS_KEY_ID"
	envAccessKeyIDLegacy = "ALIBABA_CLOUD_ACCESS_KEY_Id"
	envAccessKeySecret   = "ALIBABA_CLOUD_ACCESS_KEY_SECRET"
	envRoleArn           = "ALIBABA_CLOUD_ROLE_ARN"
	envOIDCProviderArn   = "ALIBABA_CLOUD_OIDC_PROVIDER_ARN"
	envOIDCTokenFile     = "ALIBABA_CLOUD_OIDC_TOKEN_FILE"
	envRoleSessionName   = "ALIBABA_CLOUD_ROLE_SESSION_NAME"
	envSTSEndpoint       = "ALIBABA_CLOUD_STS_ENDPOINT"
)

type oidcConfig struct {
	roleArn         string
	oidcProviderArn string
	oidcTokenFile   string
	roleSessionName string
	endpoint        string
}

type stsAPIError struct {
	StatusCode int
	Code       string
	Message    string
	RequestID  string
}

func (e *stsAPIError) Error() string {
	if e.Code != "" {
		return fmt.Sprintf("aliyun STS error: httpStatus=%d code=%s requestId=%s message=%s",
			e.StatusCode, e.Code, e.RequestID, e.Message)
	}
	return fmt.Sprintf("aliyun STS error: httpStatus=%d message=%s", e.StatusCode, e.Message)
}

type oidcSTSResponse struct {
	Credentials *struct {
		AccessKeyID     string `json:"AccessKeyId"`
		AccessKeySecret string `json:"AccessKeySecret"`
		SecurityToken   string `json:"SecurityToken"`
		Expiration      string `json:"Expiration"`
	} `json:"Credentials"`
}

type stsErrorBody struct {
	Code      string `json:"Code"`
	Message   string `json:"Message"`
	RequestID string `json:"RequestId"`
}

var (
	globalOIDCProvidersMu sync.Mutex
	globalOIDCProviders   = make(map[oidcConfig]*CredentialProvider)
)

// NewMinioClient returns a minio.Client which is compatible for aliyun OSS
func NewMinioClient(address string, opts *minio.Options) (*minio.Client, error) {
	if opts == nil {
		opts = &minio.Options{}
	}
	if opts.Creds == nil {
		credProvider, err := NewCredentialProvider()
		if err != nil {
			return nil, errors.Wrap(err, "failed to create credential provider")
		}
		opts.Creds = minioCred.New(credProvider)
	}
	if address == "" {
		address = OSSDefaultAddress
		opts.Secure = true
	}
	return minio.New(address, opts)
}

// Credential is defined to mock aliyun credential.Credentials
//
//go:generate mockery --name=Credential --with-expecter
type Credential interface {
	credentials.Credential
}

// CredentialProvider implements "github.com/minio/minio-go/v7/pkg/credentials".Provider.
// For OIDC RRSA (ALIBABA_CLOUD_ROLE_ARN + ALIBABA_CLOUD_OIDC_PROVIDER_ARN +
// ALIBABA_CLOUD_OIDC_TOKEN_FILE), it calls Aliyun STS AssumeRoleWithOIDC directly
// with bounded timeouts, process-wide singleton sharing, valid-cache preservation
// during the pre-expiry refresh window, failure cooldowns, and typed merr errors.
// For other Aliyun credential sources (env AK/SK, profile, ECS RAM role), it
// delegates to aliyun/credentials-go without IsExpired() double-hitting STS.
type CredentialProvider struct {
	akCache     string
	aliyunCreds Credential

	oidc *oidcConfig

	refreshMu            sync.Mutex
	credentials          minioCred.Value
	expiration           time.Time
	forceRefresh         bool
	lastReloadFailed     bool
	lastFailedReloadTime time.Time
	lastError            error
	stsSuccessCount      atomic.Int64
	stsFailureCount      atomic.Int64

	nowFunc    func() time.Time
	httpClient *http.Client
}

func resolveOIDCConfigFromEnv() (*oidcConfig, bool) {
	// Follow aliyun/credentials-go provider chain precedence: static env AK/SK takes priority over OIDC.
	ak := os.Getenv(envAccessKeyID)
	if ak == "" {
		ak = os.Getenv(envAccessKeyIDLegacy)
	}
	if ak != "" && os.Getenv(envAccessKeySecret) != "" {
		return nil, false
	}

	roleArn, ok1 := os.LookupEnv(envRoleArn)
	providerArn, ok2 := os.LookupEnv(envOIDCProviderArn)
	tokenFile, ok3 := os.LookupEnv(envOIDCTokenFile)
	if !ok1 || !ok2 || !ok3 || strings.TrimSpace(roleArn) == "" || strings.TrimSpace(providerArn) == "" || strings.TrimSpace(tokenFile) == "" {
		return nil, false
	}

	sessionName := strings.TrimSpace(os.Getenv(envRoleSessionName))
	if sessionName == "" {
		sessionName = defaultRoleSessionName
	}

	endpoint := strings.TrimSpace(os.Getenv(envSTSEndpoint))
	if endpoint == "" {
		endpoint = defaultSTSEndpoint
	} else if !strings.HasPrefix(endpoint, "http://") && !strings.HasPrefix(endpoint, "https://") {
		endpoint = "https://" + endpoint
	}
	endpoint = strings.TrimRight(endpoint, "/")

	return &oidcConfig{
		roleArn:         strings.TrimSpace(roleArn),
		oidcProviderArn: strings.TrimSpace(providerArn),
		oidcTokenFile:   strings.TrimSpace(tokenFile),
		roleSessionName: sessionName,
		endpoint:        endpoint,
	}, true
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

func NewCredentialProvider() (minioCred.Provider, error) {
	if cfg, ok := resolveOIDCConfigFromEnv(); ok {
		globalOIDCProvidersMu.Lock()
		defer globalOIDCProvidersMu.Unlock()
		if existing, found := globalOIDCProviders[*cfg]; found {
			return existing, nil
		}
		p := newOIDCCredentialProvider(*cfg)
		globalOIDCProviders[*cfg] = p
		return p, nil
	}

	aliyunCreds, err := credentials.NewCredential(nil)
	if err != nil {
		return nil, errors.Wrap(err, "failed to create aliyun credential")
	}
	return &CredentialProvider{aliyunCreds: aliyunCreds}, nil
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

// Invalidate forces the next Retrieve call to refresh credentials from STS.
func (c *CredentialProvider) Invalidate() {
	c.refreshMu.Lock()
	defer c.refreshMu.Unlock()
	c.forceRefresh = true
	c.lastReloadFailed = false
}

func (c *CredentialProvider) now() time.Time {
	if c.nowFunc != nil {
		return c.nowFunc().UTC()
	}
	return time.Now().UTC()
}

func (c *CredentialProvider) getHTTPClient() *http.Client {
	if c.httpClient == nil {
		c.httpClient = defaultSTSHTTPClient()
	}
	return c.httpClient
}

// hasValidCachedCredentials reports whether cached credentials exist and have not yet expired.
// Caller must hold c.refreshMu.
func (c *CredentialProvider) hasValidCachedCredentials(now time.Time) bool {
	return c.credentials.AccessKeyID != "" && !c.expiration.IsZero() && now.Before(c.expiration)
}

// isInCooldown reports whether a recent refresh failure occurred and the cooldown
// interval has not yet elapsed. Uses normal (30s) cooldown while valid credentials
// remain cached and urgent (5s) cooldown when credentials are empty or expired.
// Caller must hold c.refreshMu.
func (c *CredentialProvider) isInCooldown(now time.Time) bool {
	if !c.lastReloadFailed {
		return false
	}
	cooldown := reloadCooldownNormal
	if !c.hasValidCachedCredentials(now) {
		cooldown = reloadCooldownUrgent
	}
	return now.Sub(c.lastFailedReloadTime) < cooldown
}

func (c *CredentialProvider) cooldownError() error {
	if c.lastError != nil {
		return merr.Wrap(c.lastError, "aliyun STS refresh in cooldown")
	}
	return merr.WrapErrServiceUnavailableMsg("aliyun STS refresh in cooldown, no valid cached credentials available")
}

// Retrieve returns current credentials, refreshing from Aliyun STS when needed.
func (c *CredentialProvider) Retrieve() (minioCred.Value, error) {
	c.refreshMu.Lock()
	defer c.refreshMu.Unlock()

	if c.oidc != nil {
		return c.retrieveOIDCLocked()
	}
	return c.retrieveFallbackLocked()
}

func (c *CredentialProvider) retrieveOIDCLocked() (minioCred.Value, error) {
	now := c.now()

	if !c.forceRefresh && c.hasValidCachedCredentials(now) && now.Before(c.expiration.Add(-expirationGracePeriod)) {
		return c.credentials, nil
	}

	if c.isInCooldown(now) {
		if c.hasValidCachedCredentials(now) {
			mlog.Warn(context.TODO(), "Aliyun credential provider: in cooldown after failure, returning cached credentials",
				mlog.Time("cached_expiration", c.expiration))
			return c.credentials, nil
		}
		mlog.Warn(context.TODO(), "Aliyun credential provider: in cooldown after failure, no valid cached credentials available")
		return minioCred.Value{}, c.cooldownError()
	}

	creds, expiration, err := c.fetchOIDCCredentials(now)
	if err != nil {
		after := c.now()
		c.stsFailureCount.Add(1)
		c.lastReloadFailed = true
		c.lastFailedReloadTime = after
		c.lastError = err
		if c.hasValidCachedCredentials(after) {
			mlog.Warn(context.TODO(), "Aliyun credential provider: STS refresh failed, falling back to cached credentials",
				mlog.Time("cached_expiration", c.expiration),
				mlog.Int64("sts_success", c.stsSuccessCount.Load()),
				mlog.Int64("sts_failure", c.stsFailureCount.Load()),
				mlog.Err(err))
			return c.credentials, nil
		}
		c.credentials = minioCred.Value{}
		c.akCache = ""
		c.expiration = time.Time{}
		mlog.Warn(context.TODO(), "Aliyun credential provider: STS refresh failed with no valid cached credentials",
			mlog.Int64("sts_success", c.stsSuccessCount.Load()),
			mlog.Int64("sts_failure", c.stsFailureCount.Load()),
			mlog.Err(err))
		return minioCred.Value{}, err
	}

	c.stsSuccessCount.Add(1)
	c.credentials = creds
	c.akCache = creds.AccessKeyID
	c.expiration = expiration
	c.forceRefresh = false
	c.lastReloadFailed = false
	c.lastError = nil

	akPrefix := creds.AccessKeyID
	if len(akPrefix) > 4 {
		akPrefix = akPrefix[:4] + "***"
	}
	mlog.Info(context.TODO(), "Aliyun credential provider: credentials retrieved successfully",
		mlog.String("ak_prefix", akPrefix),
		mlog.Time("expiration", expiration),
		mlog.Int64("sts_success", c.stsSuccessCount.Load()),
		mlog.Int64("sts_failure", c.stsFailureCount.Load()))

	return creds, nil
}

func (c *CredentialProvider) fetchOIDCCredentials(now time.Time) (minioCred.Value, time.Time, error) {
	tokenBytes, err := os.ReadFile(c.oidc.oidcTokenFile)
	if err != nil {
		return minioCred.Value{}, time.Time{}, merr.WrapErrIoInvalidCredentials("aliyun-sts", errors.Wrap(err, "failed to read OIDC token file"))
	}
	oidcToken := strings.TrimSpace(string(tokenBytes))
	if oidcToken == "" {
		return minioCred.Value{}, time.Time{}, merr.WrapErrIoInvalidCredentials("aliyun-sts", errors.New("OIDC token file is empty"))
	}

	nonce, err := generateSignatureNonce()
	if err != nil {
		return minioCred.Value{}, time.Time{}, merr.WrapErrServiceUnavailableErr(err, "failed to generate Aliyun STS nonce")
	}

	query := url.Values{}
	query.Set("Action", "AssumeRoleWithOIDC")
	query.Set("Format", "JSON")
	query.Set("RoleSessionName", c.oidc.roleSessionName)
	query.Set("SignatureNonce", nonce)
	query.Set("Timestamp", now.Format("2006-01-02T15:04:05Z"))
	query.Set("Version", "2015-04-01")

	form := url.Values{}
	form.Set("OIDCProviderArn", c.oidc.oidcProviderArn)
	form.Set("OIDCToken", oidcToken)
	form.Set("RoleArn", c.oidc.roleArn)

	reqURL := c.oidc.endpoint + "/?" + query.Encode()
	req, err := http.NewRequest(http.MethodPost, reqURL, strings.NewReader(form.Encode()))
	if err != nil {
		return minioCred.Value{}, time.Time{}, merr.WrapErrIoInvalidCredentials("aliyun-sts", errors.Wrap(err, "failed to build Aliyun STS request"))
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept-Encoding", "identity")

	resp, err := c.getHTTPClient().Do(req)
	if err != nil {
		return minioCred.Value{}, time.Time{}, classifySTSNetworkError(err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxSTSResponseBytes))
	if err != nil {
		return minioCred.Value{}, time.Time{}, classifySTSNetworkError(err)
	}

	if resp.StatusCode != http.StatusOK {
		return minioCred.Value{}, time.Time{}, classifySTSHTTPError(resp.StatusCode, body)
	}

	var parsed oidcSTSResponse
	if err := json.Unmarshal(body, &parsed); err != nil {
		return minioCred.Value{}, time.Time{}, merr.WrapErrServiceUnavailableErr(err, "failed to parse Aliyun STS response")
	}
	if parsed.Credentials == nil {
		return minioCred.Value{}, time.Time{}, merr.WrapErrServiceUnavailableMsg("aliyun STS returned empty credentials object")
	}

	ak := strings.TrimSpace(parsed.Credentials.AccessKeyID)
	sk := strings.TrimSpace(parsed.Credentials.AccessKeySecret)
	token := strings.TrimSpace(parsed.Credentials.SecurityToken)
	expStr := strings.TrimSpace(parsed.Credentials.Expiration)
	if ak == "" || sk == "" || token == "" || expStr == "" {
		return minioCred.Value{}, time.Time{}, merr.WrapErrServiceUnavailableMsg("aliyun STS returned incomplete credentials")
	}

	expiration, err := time.Parse(time.RFC3339, expStr)
	if err != nil {
		return minioCred.Value{}, time.Time{}, merr.WrapErrServiceUnavailableErr(err, "failed to parse Aliyun STS expiration %q", expStr)
	}
	expiration = expiration.UTC()
	if !expiration.After(c.now()) {
		return minioCred.Value{}, time.Time{}, merr.WrapErrServiceUnavailableMsg("aliyun STS returned already-expired credentials (%s)", expiration.Format(time.RFC3339))
	}

	return minioCred.Value{
		AccessKeyID:     ak,
		SecretAccessKey: sk,
		SessionToken:    token,
		Expiration:      expiration,
		SignerType:      minioCred.SignatureV4,
	}, expiration, nil
}

func (c *CredentialProvider) retrieveFallbackLocked() (minioCred.Value, error) {
	if c.aliyunCreds == nil {
		return minioCred.Value{}, merr.WrapErrIoInvalidCredentials("aliyun-sts", errors.New("aliyun credential provider is not initialized"))
	}

	if c.isInCooldown(c.now()) {
		return minioCred.Value{}, c.cooldownError()
	}

	recordFailure := func(classified error) error {
		c.lastReloadFailed = true
		c.lastFailedReloadTime = c.now()
		c.lastError = classified
		return classified
	}

	// credentials-go v1.2.7 has no atomic GetCredential snapshot, and each getter
	// may independently trigger a refresh near expiry. Re-read AccessKeyId after
	// reading Secret/Token and retry once if a rotation happened mid-read.
	for range 2 {
		ak, err := c.aliyunCreds.GetAccessKeyId()
		if err != nil {
			return minioCred.Value{}, recordFailure(classifyFallbackSTSError(errors.Wrap(err, "failed to get access key id from aliyun credential")))
		}
		if ak == nil || strings.TrimSpace(*ak) == "" {
			return minioCred.Value{}, recordFailure(merr.WrapErrServiceUnavailableMsg("aliyun credential returned empty access key id"))
		}

		sk, err := c.aliyunCreds.GetAccessKeySecret()
		if err != nil {
			return minioCred.Value{}, recordFailure(classifyFallbackSTSError(errors.Wrap(err, "failed to get access key secret from aliyun credential")))
		}
		if sk == nil || strings.TrimSpace(*sk) == "" {
			return minioCred.Value{}, recordFailure(merr.WrapErrServiceUnavailableMsg("aliyun credential returned empty access key secret"))
		}

		securityToken, err := c.aliyunCreds.GetSecurityToken()
		if err != nil {
			return minioCred.Value{}, recordFailure(classifyFallbackSTSError(errors.Wrap(err, "failed to get security token from aliyun credential")))
		}

		akAfter, err := c.aliyunCreds.GetAccessKeyId()
		if err != nil {
			return minioCred.Value{}, recordFailure(classifyFallbackSTSError(errors.Wrap(err, "failed to verify access key id from aliyun credential")))
		}
		if akAfter == nil || *akAfter != *ak {
			continue
		}

		ret := minioCred.Value{
			AccessKeyID:     *ak,
			SecretAccessKey: *sk,
		}
		c.akCache = *ak
		if securityToken != nil {
			ret.SessionToken = *securityToken
		}
		c.lastReloadFailed = false
		c.lastError = nil
		return ret, nil
	}
	return minioCred.Value{}, recordFailure(merr.WrapErrServiceUnavailableMsg("aliyun credential rotated concurrently during retrieval"))
}

// IsExpired always returns true so minio's Credentials.Get() calls Retrieve()
// directly without a separate IsExpired() STS round-trip (eliminating 2x STS
// amplification and ensuring every minio client sharing the singleton sees
// refreshed credentials immediately). Retrieve() serves cache hits under a fast
// in-memory check.
func (c *CredentialProvider) IsExpired() bool {
	return true
}

func generateSignatureNonce() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

func classifySTSNetworkError(err error) error {
	if errors.Is(err, syscall.ECONNRESET) {
		return merr.WrapErrIoTooManyRequests("aliyun-sts", err)
	}
	// Do not retain the underlying http.Client error chain: internal timeouts
	// satisfy errors.Is(err, context.DeadlineExceeded) even though STS uses
	// context.Background(), which would otherwise abort downstream retries.
	return merr.WrapErrServiceUnavailableMsg("aliyun STS network error: %v", err)
}

func classifySTSHTTPError(statusCode int, body []byte) error {
	var parsed stsErrorBody
	_ = json.Unmarshal(body, &parsed)

	apiErr := &stsAPIError{
		StatusCode: statusCode,
		Code:       strings.TrimSpace(parsed.Code),
		Message:    strings.TrimSpace(parsed.Message),
		RequestID:  strings.TrimSpace(parsed.RequestID),
	}
	if apiErr.Message == "" && len(body) > 0 {
		msg := strings.TrimSpace(string(body))
		if len(msg) > 256 {
			msg = msg[:256]
		}
		apiErr.Message = msg
	}

	if statusCode == http.StatusTooManyRequests ||
		strings.HasPrefix(apiErr.Code, "Throttling") ||
		apiErr.Code == "RequestLimitExceeded" ||
		apiErr.Code == "FlowControl" {
		return merr.WrapErrIoTooManyRequests("aliyun-sts", apiErr)
	}
	if statusCode >= http.StatusInternalServerError ||
		statusCode == http.StatusRequestTimeout ||
		apiErr.Code == "InternalError" ||
		apiErr.Code == "ServiceUnavailable" {
		return merr.WrapErrServiceUnavailableErr(apiErr, "aliyun STS temporarily unavailable")
	}
	return merr.WrapErrIoInvalidCredentials("aliyun-sts", apiErr)
}

func classifyFallbackSTSError(err error) error {
	if err == nil {
		return nil
	}
	if merr.IsMilvusError(err) {
		return err
	}
	msg := err.Error()
	if strings.Contains(msg, "Throttling") ||
		strings.Contains(msg, "RequestLimitExceeded") ||
		strings.Contains(msg, "TooManyRequests") ||
		strings.Contains(msg, "httpStatus: 429") ||
		strings.Contains(msg, "connection reset") ||
		errors.Is(err, syscall.ECONNRESET) {
		return merr.WrapErrIoTooManyRequests("aliyun-sts", err)
	}
	var netErr net.Error
	if errors.As(err, &netErr) ||
		errors.Is(err, syscall.ECONNREFUSED) ||
		errors.Is(err, syscall.EPIPE) ||
		errors.Is(err, syscall.ETIMEDOUT) ||
		strings.Contains(msg, "httpStatus: 5") ||
		strings.Contains(msg, "connection refused") ||
		strings.Contains(msg, "i/o timeout") ||
		strings.Contains(msg, "Client.Timeout") ||
		strings.Contains(msg, "broken pipe") {
		return merr.WrapErrServiceUnavailableMsg("aliyun credential refresh temporarily unavailable: %v", err)
	}
	return err
}

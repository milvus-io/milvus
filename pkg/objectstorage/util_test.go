package objectstorage

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cloud.google.com/go/storage"
	"github.com/cockroachdb/errors"
	"github.com/minio/minio-go/v7"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/googleapi"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestResolveCloudProvider(t *testing.T) {
	for _, tc := range []struct {
		name, provider, address, want string
	}{
		{"explicit_gcp", CloudProviderGCP, "custom.example.com", CloudProviderGCP},
		{"explicit_aliyun", CloudProviderAliyun, "storage.googleapis.com", CloudProviderAliyun},
		{"explicit_tencent", CloudProviderTencent, "storage.googleapis.com", CloudProviderTencent},
		{"explicit_huawei", CloudProviderHuawei, "oss-cn-hangzhou.aliyuncs.com", CloudProviderHuawei},
		{"default_gcp", "", "storage.googleapis.com", CloudProviderGCP},
		{"aws_gcp_with_port", CloudProviderAWS, "storage.googleapis.com:443", CloudProviderGCP},
		{"unknown_gcp", "minio", "storage.googleapis.com", CloudProviderGCP},
		{"default_aliyun", "", "oss-cn-hangzhou.aliyuncs.com", CloudProviderAliyun},
		{"aws_aliyun", CloudProviderAWS, "oss-cn-hangzhou.aliyuncs.com", CloudProviderAliyun},
		{"gcp_endpoint_precedence", "", "storage.googleapis.com.oss.aliyuncs.com", CloudProviderGCP},
		{"aws", CloudProviderAWS, "s3.amazonaws.com", CloudProviderAWS},
		{"default_minio", "", "localhost:9000", ""},
		{"unknown_provider", "minio", "localhost:9000", "minio"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config := Config{CloudProvider: tc.provider, Address: tc.address}
			original := config
			assert.Equal(t, tc.want, ResolveCloudProvider(&config))
			assert.Equal(t, original, config)
			config.CloudProvider = tc.want
			assert.Equal(t, tc.want, ResolveCloudProvider(&config), "resolution must be idempotent")
		})
	}
}

func TestIsGcsNotExist(t *testing.T) {
	notFound := &googleapi.Error{Code: http.StatusNotFound}
	// cloud.google.com/go/storage >= v1.51 formats not-found errors this way
	// (see formatObjectErr / formatBucketError).
	libBucketNotExist := fmt.Errorf("%w: %w", storage.ErrBucketNotExist, notFound)
	libObjectNotExist := fmt.Errorf("%w: %w", storage.ErrObjectNotExist, notFound)

	tests := []struct {
		name         string
		err          error
		bucketExpect bool
		objectExpect bool
	}{
		{"nil", nil, false, false},
		{"unrelated", errors.New("boom"), false, false},
		{"bare googleapi 404", notFound, false, false},
		{"bare bucket sentinel", storage.ErrBucketNotExist, true, false},
		{"bare object sentinel", storage.ErrObjectNotExist, false, true},
		{"multi-wrapped bucket sentinel", libBucketNotExist, true, false},
		{"multi-wrapped object sentinel", libObjectNotExist, false, true},
		{"cockroach-wrapped multi-wrapped bucket", errors.Wrap(libBucketNotExist, "attrs"), true, false},
		{"cockroach-wrapped multi-wrapped object", errors.Wrap(libObjectNotExist, "attrs"), false, true},
		{"nested multi-wrapped object", fmt.Errorf("%w; %w", errors.New("other"), libObjectNotExist), false, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.bucketExpect, IsGcsBucketNotExist(tt.err))
			assert.Equal(t, tt.objectExpect, IsGcsObjectNotExist(tt.err))
		})
	}
}

func TestParseTLSMinVersion(t *testing.T) {
	tests := []struct {
		input    string
		expected uint16
		hasError bool
	}{
		{"1.0", tls.VersionTLS10, false},
		{"1.1", tls.VersionTLS11, false},
		{"1.2", tls.VersionTLS12, false},
		{"1.3", tls.VersionTLS13, false},
		{"", 0, true},
		{"2.0", 0, true},
		{"invalid", 0, true},
	}

	for _, tt := range tests {
		t.Run(tt.input, func(t *testing.T) {
			ver, err := parseTLSMinVersion(tt.input)
			if tt.hasError {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
				assert.Equal(t, tt.expected, ver)
			}
		})
	}
}

// TestNewTLSHTTPClientTransportConfig verifies that newTLSHTTPClient
// correctly sets MinVersion on the Transport's TLSClientConfig.
func TestNewTLSHTTPClientTransportConfig(t *testing.T) {
	tests := []struct {
		input       string
		expectedMin uint16
	}{
		{"1.0", tls.VersionTLS10},
		{"1.1", tls.VersionTLS11},
		{"1.2", tls.VersionTLS12},
		{"1.3", tls.VersionTLS13},
	}
	for _, tt := range tests {
		t.Run("min_version_"+tt.input, func(t *testing.T) {
			client, err := newTLSHTTPClient(tt.input)
			require.NoError(t, err)
			require.NotNil(t, client)

			tr, ok := client.Transport.(*http.Transport)
			require.True(t, ok, "Transport should be *http.Transport")
			require.NotNil(t, tr.TLSClientConfig)
			assert.Equal(t, tt.expectedMin, tr.TLSClientConfig.MinVersion)
		})
	}

	t.Run("invalid_version", func(t *testing.T) {
		_, err := newTLSHTTPClient("2.0")
		assert.Error(t, err)
	})

	t.Run("preserves_default_transport_settings", func(t *testing.T) {
		client, err := newTLSHTTPClient("1.3")
		require.NoError(t, err)

		tr := client.Transport.(*http.Transport)
		defaultTr := http.DefaultTransport.(*http.Transport)
		// Verify key settings from DefaultTransport are preserved
		assert.Equal(t, defaultTr.MaxIdleConns, tr.MaxIdleConns)
		assert.Equal(t, defaultTr.IdleConnTimeout, tr.IdleConnTimeout)
		assert.Equal(t, defaultTr.ForceAttemptHTTP2, tr.ForceAttemptHTTP2)
	})
}

// TestNewTLSHTTPClientRejectsLowerVersion starts a TLS 1.2-only server
// and verifies that a client configured with MinVersion=1.3 cannot connect.
// This proves the TLS version config actually takes effect.
func TestNewTLSHTTPClientRejectsLowerVersion(t *testing.T) {
	// Start a TLS server that only supports TLS 1.2
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	server.TLS = &tls.Config{
		MinVersion: tls.VersionTLS12,
		MaxVersion: tls.VersionTLS12,
	}
	server.StartTLS()
	defer server.Close()

	t.Run("tls13_client_fails_against_tls12_server", func(t *testing.T) {
		client, err := newTLSHTTPClient("1.3")
		require.NoError(t, err)

		// Trust the test server's self-signed cert
		tr := client.Transport.(*http.Transport)
		tr.TLSClientConfig.InsecureSkipVerify = true

		_, err = client.Get(server.URL)
		require.Error(t, err, "TLS 1.3 client must fail against TLS 1.2-only server")
		t.Logf("confirmed: TLS 1.3 client rejected TLS 1.2 server: %v", err)
	})

	t.Run("tls12_client_succeeds_against_tls12_server", func(t *testing.T) {
		client, err := newTLSHTTPClient("1.2")
		require.NoError(t, err)

		tr := client.Transport.(*http.Transport)
		tr.TLSClientConfig.InsecureSkipVerify = true

		resp, err := client.Get(server.URL)
		require.NoError(t, err, "TLS 1.2 client should succeed against TLS 1.2 server")
		defer resp.Body.Close()

		require.NotNil(t, resp.TLS)
		assert.Equal(t, uint16(tls.VersionTLS12), resp.TLS.Version)
		t.Logf("confirmed: negotiated %s", tlsVersionName(resp.TLS.Version))
	})
}

func TestNewMinioClientInferredGCP(t *testing.T) {
	for _, provider := range []string{"", CloudProviderAWS} {
		for _, useIAM := range []bool{false, true} {
			t.Run(fmt.Sprintf("provider=%s/iam=%t", provider, useIAM), func(t *testing.T) {
				config := Config{
					Address: "storage.googleapis.com:443", CloudProvider: provider,
					UseSSL: true, UseIAM: useIAM, SkipBucketCheck: true,
					BucketName: "src-bucket", AccessKeyID: "access-key", SecretAccessKeyID: "secret-key",
				}
				original := config
				client, err := NewMinioClient(context.Background(), &config)
				require.NoError(t, err)
				// The GCP constructor removes the port so the SDK recognizes GCS.
				assert.Equal(t, "storage.googleapis.com", client.EndpointURL().Host)
				assert.Equal(t, original, config)
			})
		}
	}
}

func TestNewMinioClientSkipsBucketCheck(t *testing.T) {
	var requestCount atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestCount.Add(1)
		http.Error(w, "bucket-level access denied", http.StatusForbidden)
	}))
	defer server.Close()

	client, err := NewMinioClient(context.Background(), &Config{
		Address:           strings.TrimPrefix(server.URL, "http://"),
		BucketName:        "restricted-bucket",
		AccessKeyID:       "access-key",
		SecretAccessKeyID: "secret-key",
		SkipBucketCheck:   true,
	})

	require.NoError(t, err)
	assert.NotNil(t, client)
	assert.Zero(t, requestCount.Load())
}

func TestNewAzureClientCredentialPrecedence(t *testing.T) {
	accountKey := base64.StdEncoding.EncodeToString([]byte("01234567890123456789012345678901"))
	t.Setenv("AZURE_STORAGE_CONNECTION_STRING",
		"DefaultEndpointsProtocol=https;AccountName=ambientaccount;AccountKey="+accountKey+";EndpointSuffix=core.windows.net")

	newConfig := func(ignoreConnectionString bool) *Config {
		return &Config{
			Address:                     "core.windows.net",
			BucketName:                  "container",
			AccessKeyID:                 "requestaccount",
			SecretAccessKeyID:           accountKey,
			SkipBucketCheck:             true,
			IgnoreAzureConnectionString: ignoreConnectionString,
		}
	}

	t.Run("instance configuration keeps ambient connection string", func(t *testing.T) {
		client, err := NewAzureObjectStorageClient(context.Background(), newConfig(false))

		require.NoError(t, err)
		assert.Equal(t, "https://ambientaccount.blob.core.windows.net/", client.URL())
	})

	t.Run("request credentials override ambient connection string", func(t *testing.T) {
		client, err := NewAzureObjectStorageClient(context.Background(), newConfig(true))

		require.NoError(t, err)
		assert.Equal(t, "https://requestaccount.blob.core.windows.net/", client.URL())
	})
}

func tlsVersionName(v uint16) string {
	switch v {
	case tls.VersionTLS10:
		return "TLS 1.0"
	case tls.VersionTLS11:
		return "TLS 1.1"
	case tls.VersionTLS12:
		return "TLS 1.2"
	case tls.VersionTLS13:
		return "TLS 1.3"
	default:
		return "unknown"
	}
}

// TestNewMinioClientTLSVersion tests TLS version configuration via NewMinioClient.
// Auth: ACCESS_KEY+SECRET_KEY, or USE_IAM=true.
//
// ACCESS_KEY+SECRET_KEY require:
//   - ADDRESS, BUCKET_NAME, CLOUD_PROVIDER, ACCESS_KEY, SECRET_KEY. Optional: REGION.
//
// USE_IAM require:
//   - ADDRESS, BUCKET_NAME, CLOUD_PROVIDER, USE_IAM=true. Optional: REGION.
//
// CLOUD_PROVIDER: aws or gcp (S3 compatibility mode, supports AK/SK or IAM).
func TestNewMinioClientTLSVersion(t *testing.T) {
	address := os.Getenv("ADDRESS")
	accessKey := os.Getenv("ACCESS_KEY")
	secretKey := os.Getenv("SECRET_KEY")
	bucketName := os.Getenv("BUCKET_NAME")
	region := os.Getenv("REGION")
	cloudProvider := os.Getenv("CLOUD_PROVIDER")
	useIAM := os.Getenv("USE_IAM") == "true"

	if address == "" || bucketName == "" {
		t.Skip("Skipping: set ADDRESS, BUCKET_NAME env vars to run this test")
	}
	hasAKSK := accessKey != "" && secretKey != ""
	if !hasAKSK && !useIAM {
		t.Skip("Skipping: set ACCESS_KEY+SECRET_KEY or USE_IAM=true to run this test")
	}
	if cloudProvider == "" {
		cloudProvider = "aws"
	}

	newConfig := func(tlsMinVersion string) *Config {
		return &Config{
			Address:           address,
			AccessKeyID:       accessKey,
			SecretAccessKeyID: secretKey,
			BucketName:        bucketName,
			Region:            region,
			UseSSL:            true,
			SslTLSMinVersion:  tlsMinVersion,
			CloudProvider:     cloudProvider,
			UseIAM:            useIAM,
		}
	}

	ctx := context.Background()

	t.Run("check_server_tls_support", func(t *testing.T) {
		for _, ver := range []struct {
			name string
			ver  uint16
		}{
			{"TLS 1.2", tls.VersionTLS12},
			{"TLS 1.3", tls.VersionTLS13},
		} {
			conn, err := tls.Dial("tcp", address+":443", &tls.Config{
				MinVersion: ver.ver,
				MaxVersion: ver.ver,
			})
			if err != nil {
				t.Logf("%s -> %s: NOT supported (%v)", address, ver.name, err)
			} else {
				state := conn.ConnectionState()
				t.Logf("%s -> %s: supported (negotiated: %s)", address, ver.name, tlsVersionName(state.Version))
				conn.Close()
			}
		}
	})

	t.Run("tls12_via_NewMinioClient", func(t *testing.T) {
		client, err := NewMinioClient(ctx, newConfig("1.2"))
		require.NoError(t, err, "NewMinioClient with TLS 1.2 should succeed")

		exists, err := client.BucketExists(ctx, bucketName)
		require.NoError(t, err, "BucketExists should succeed over TLS 1.2")
		assert.True(t, exists, "bucket %s should exist", bucketName)
		t.Logf("NewMinioClient(SslTLSMinVersion=1.2, CloudProvider=%s, UseIAM=%v): BucketExists(%s) = %v", cloudProvider, useIAM, bucketName, exists)
	})

	t.Run("tls13_via_NewMinioClient", func(t *testing.T) {
		conn, err := tls.Dial("tcp", address+":443", &tls.Config{
			MinVersion: tls.VersionTLS13,
		})
		if err != nil {
			t.Skipf("Skipping: %s does not support TLS 1.3 (%v)", address, err)
		}
		conn.Close()

		client, err := NewMinioClient(ctx, newConfig("1.3"))
		require.NoError(t, err, "NewMinioClient with TLS 1.3 should succeed")

		exists, err := client.BucketExists(ctx, bucketName)
		require.NoError(t, err, "BucketExists should succeed over TLS 1.3")
		assert.True(t, exists, "bucket %s should exist", bucketName)
		t.Logf("NewMinioClient(SslTLSMinVersion=1.3, CloudProvider=%s, UseIAM=%v): BucketExists(%s) = %v", cloudProvider, useIAM, bucketName, exists)
	})
}

// TestNewAzureClientTLSVersion tests TLS version configuration via NewAzureObjectStorageClient.
//
// Require:
//   - ADDRESS, BUCKET_NAME, CLOUD_PROVIDER=azure, ACCESS_KEY (storage account name), SECRET_KEY (storage account key).
func TestNewAzureClientTLSVersion(t *testing.T) {
	address := os.Getenv("ADDRESS")
	accessKey := os.Getenv("ACCESS_KEY")
	secretKey := os.Getenv("SECRET_KEY")
	bucketName := os.Getenv("BUCKET_NAME")
	cloudProvider := os.Getenv("CLOUD_PROVIDER")

	if cloudProvider != "azure" {
		t.Skip("Skipping: CLOUD_PROVIDER is not azure")
	}
	if address == "" || accessKey == "" || secretKey == "" || bucketName == "" {
		t.Skip("Skipping: set ADDRESS, ACCESS_KEY, SECRET_KEY, BUCKET_NAME env vars to run this test")
	}

	ctx := context.Background()

	// Probe TLS support on the Azure Blob endpoint
	azureHost := accessKey + ".blob." + address
	t.Run("check_server_tls_support", func(t *testing.T) {
		for _, ver := range []struct {
			name string
			ver  uint16
		}{
			{"TLS 1.2", tls.VersionTLS12},
			{"TLS 1.3", tls.VersionTLS13},
		} {
			conn, err := tls.Dial("tcp", azureHost+":443", &tls.Config{
				MinVersion: ver.ver,
				MaxVersion: ver.ver,
			})
			if err != nil {
				t.Logf("%s -> %s: NOT supported (%v)", azureHost, ver.name, err)
			} else {
				state := conn.ConnectionState()
				t.Logf("%s -> %s: supported (negotiated: %s)", azureHost, ver.name, tlsVersionName(state.Version))
				conn.Close()
			}
		}
	})

	t.Run("tls12_via_NewAzureObjectStorageClient", func(t *testing.T) {
		c := &Config{
			Address:           address,
			AccessKeyID:       accessKey,
			SecretAccessKeyID: secretKey,
			BucketName:        bucketName,
			UseSSL:            true,
			SslTLSMinVersion:  "1.2",
			CloudProvider:     cloudProvider,
		}

		client, err := NewAzureObjectStorageClient(ctx, c)
		require.NoError(t, err, "NewAzureObjectStorageClient with TLS 1.2 should succeed")
		require.NotNil(t, client)
		t.Logf("NewAzureObjectStorageClient(SslTLSMinVersion=1.2): success")
	})

	t.Run("tls13_via_NewAzureObjectStorageClient", func(t *testing.T) {
		conn, err := tls.Dial("tcp", azureHost+":443", &tls.Config{
			MinVersion: tls.VersionTLS13,
		})
		if err != nil {
			t.Skipf("Skipping: %s does not support TLS 1.3 (%v)", azureHost, err)
		}
		conn.Close()

		c := &Config{
			Address:           address,
			AccessKeyID:       accessKey,
			SecretAccessKeyID: secretKey,
			BucketName:        bucketName,
			UseSSL:            true,
			SslTLSMinVersion:  "1.3",
			CloudProvider:     cloudProvider,
		}

		client, err := NewAzureObjectStorageClient(ctx, c)
		require.NoError(t, err, "NewAzureObjectStorageClient with TLS 1.3 should succeed")
		require.NotNil(t, client)
		t.Logf("NewAzureObjectStorageClient(SslTLSMinVersion=1.3): success")
	})

	t.Run("no_tls_version_set", func(t *testing.T) {
		c := &Config{
			Address:           address,
			AccessKeyID:       accessKey,
			SecretAccessKeyID: secretKey,
			BucketName:        bucketName,
			UseSSL:            true,
			CloudProvider:     cloudProvider,
		}

		client, err := NewAzureObjectStorageClient(ctx, c)
		require.NoError(t, err, "NewAzureObjectStorageClient without TLS version should succeed")
		require.NotNil(t, client)
		t.Logf("NewAzureObjectStorageClient(SslTLSMinVersion=<empty>): success (default behavior)")
	})
}

// TestNewGcpNativeClientTLSVersion tests TLS version configuration via NewGcpObjectStorageClient.
// Auth: GCP_CREDENTIAL_JSON, or USE_IAM=true (uses ADC).
//
// GCP_CREDENTIAL_JSON require:
//   - BUCKET_NAME, CLOUD_PROVIDER=gcpnative, GCP_CREDENTIAL_JSON (service account JSON string).
//
// USE_IAM require:
//   - BUCKET_NAME, CLOUD_PROVIDER=gcpnative, USE_IAM=true.
func TestNewGcpNativeClientTLSVersion(t *testing.T) {
	bucketName := os.Getenv("BUCKET_NAME")
	cloudProvider := os.Getenv("CLOUD_PROVIDER")
	gcpCredentialJSON := os.Getenv("GCP_CREDENTIAL_JSON")
	useIAM := os.Getenv("USE_IAM") == "true"

	if cloudProvider != "gcpnative" {
		t.Skip("Skipping: CLOUD_PROVIDER is not gcpnative")
	}
	if bucketName == "" {
		t.Skip("Skipping: set BUCKET_NAME env var to run this test")
	}
	if gcpCredentialJSON == "" && !useIAM {
		t.Skip("Skipping: set GCP_CREDENTIAL_JSON or USE_IAM=true to run this test")
	}

	newConfig := func(tlsMinVersion string) *Config {
		return &Config{
			BucketName:        bucketName,
			UseSSL:            true,
			SslTLSMinVersion:  tlsMinVersion,
			CloudProvider:     cloudProvider,
			GcpCredentialJSON: gcpCredentialJSON,
			UseIAM:            useIAM,
		}
	}

	ctx := context.Background()
	tlsHost := "storage.googleapis.com"

	t.Run("check_server_tls_support", func(t *testing.T) {
		for _, ver := range []struct {
			name string
			ver  uint16
		}{
			{"TLS 1.2", tls.VersionTLS12},
			{"TLS 1.3", tls.VersionTLS13},
		} {
			conn, err := tls.Dial("tcp", tlsHost+":443", &tls.Config{
				MinVersion: ver.ver,
				MaxVersion: ver.ver,
			})
			if err != nil {
				t.Logf("%s -> %s: NOT supported (%v)", tlsHost, ver.name, err)
			} else {
				state := conn.ConnectionState()
				t.Logf("%s -> %s: supported (negotiated: %s)", tlsHost, ver.name, tlsVersionName(state.Version))
				conn.Close()
			}
		}
	})

	t.Run("tls12_via_NewGcpObjectStorageClient", func(t *testing.T) {
		client, err := NewGcpObjectStorageClient(ctx, newConfig("1.2"))
		require.NoError(t, err, "NewGcpObjectStorageClient with TLS 1.2 should succeed")
		require.NotNil(t, client)
		t.Logf("NewGcpObjectStorageClient(SslTLSMinVersion=1.2): success")
	})

	t.Run("tls13_via_NewGcpObjectStorageClient", func(t *testing.T) {
		conn, err := tls.Dial("tcp", tlsHost+":443", &tls.Config{
			MinVersion: tls.VersionTLS13,
		})
		if err != nil {
			t.Skipf("Skipping: %s does not support TLS 1.3 (%v)", tlsHost, err)
		}
		conn.Close()

		client, err := NewGcpObjectStorageClient(ctx, newConfig("1.3"))
		require.NoError(t, err, "NewGcpObjectStorageClient with TLS 1.3 should succeed")
		require.NotNil(t, client)
		t.Logf("NewGcpObjectStorageClient(SslTLSMinVersion=1.3): success")
	})

	t.Run("no_tls_version_set", func(t *testing.T) {
		client, err := NewGcpObjectStorageClient(ctx, newConfig(""))
		require.NoError(t, err, "NewGcpObjectStorageClient without TLS version should succeed")
		require.NotNil(t, client)
		t.Logf("NewGcpObjectStorageClient(SslTLSMinVersion=<empty>): success (default behavior)")
	})
}

func TestNewAzureClientSPNCredentialPath(t *testing.T) {
	t.Setenv("AZURE_CLIENT_SECRET", "fake-secret")
	t.Setenv("AZURE_CLIENT_ID", "00000000-0000-0000-0000-000000000001")
	t.Setenv("AZURE_TENANT_ID", "00000000-0000-0000-0000-000000000002")

	cfg := &Config{
		Address:         "core.windows.net",
		BucketName:      "container",
		AccessKeyID:     "testaccount",
		UseIAM:          true,
		SkipBucketCheck: true,
	}

	client, err := NewAzureObjectStorageClient(context.Background(), cfg)
	require.NoError(t, err)
	assert.Equal(t, "https://testaccount.blob.core.windows.net/", client.URL())
}

func TestNewAzureClientSPNMissingVarsReturnsError(t *testing.T) {
	// AZURE_CLIENT_SECRET set but AZURE_CLIENT_ID and AZURE_TENANT_ID missing —
	// the SPN branch must return a hard error rather than silently falling through.
	t.Setenv("AZURE_CLIENT_SECRET", "fake-secret")
	t.Setenv("AZURE_CLIENT_ID", "")
	t.Setenv("AZURE_TENANT_ID", "")
	t.Setenv("AZURE_FEDERATED_TOKEN_FILE", "")

	cfg := &Config{
		Address:         "core.windows.net",
		BucketName:      "container",
		AccessKeyID:     "testaccount",
		UseIAM:          true,
		SkipBucketCheck: true,
	}

	_, err := NewAzureObjectStorageClient(context.Background(), cfg)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "SPN authentication requires")
}

func TestNewAzureClientWITakesPriorityOverSPN(t *testing.T) {
	// Set WI token file + SPN secret, but leave CLIENT_ID and TENANT_ID empty.
	// WI is checked first (correct WI→SPN→MI order): NewWorkloadIdentityCredential
	// fails because CLIENT_ID/TENANT_ID are missing — this is a WI construction error,
	// NOT the SPN validation error ("SPN authentication requires..."), proving the WI
	// branch was entered rather than the SPN branch.
	t.Setenv("AZURE_FEDERATED_TOKEN_FILE", "/nonexistent/token/file")
	t.Setenv("AZURE_CLIENT_SECRET", "fake-secret")
	t.Setenv("AZURE_CLIENT_ID", "")
	t.Setenv("AZURE_TENANT_ID", "")

	cfg := &Config{
		Address:         "core.windows.net",
		BucketName:      "container",
		AccessKeyID:     "testaccount",
		UseIAM:          true,
		SkipBucketCheck: true,
	}

	_, err := NewAzureObjectStorageClient(context.Background(), cfg)
	// WI path taken: error is from WorkloadIdentityCredential (missing tenant/client),
	// not from SPN validation (which would say "SPN authentication requires...").
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "SPN authentication requires")
}

func newSelfSignedTLSServer(t *testing.T, commonName string) (*httptest.Server, string) {
	t.Helper()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: commonName + "-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	require.NoError(t, err)
	caCert, err := x509.ParseCertificate(caDER)
	require.NoError(t, err)

	srvKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	srvTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: commonName},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:     []string{"localhost"},
	}
	srvDER, err := x509.CreateCertificate(rand.Reader, srvTmpl, caCert, &srvKey.PublicKey, caKey)
	require.NoError(t, err)

	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})
	caPath := filepath.Join(t.TempDir(), commonName+"-ca.pem")
	require.NoError(t, os.WriteFile(caPath, caPEM, 0o600))

	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`<LocationConstraint xmlns="http://s3.amazonaws.com/doc/2006-03-01/">us-east-1</LocationConstraint>`))
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	srv.TLS = &tls.Config{
		Certificates: []tls.Certificate{{
			Certificate: [][]byte{srvDER, caDER},
			PrivateKey:  srvKey,
		}},
	}
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return srv, caPath
}

func TestNewMinioClientConcurrentIsolatedCustomCA(t *testing.T) {
	t.Setenv("SSL_CERT_FILE", "")
	srvA, caA := newSelfSignedTLSServer(t, "tenant-a")
	srvB, caB := newSelfSignedTLSServer(t, "tenant-b")

	addrA := strings.TrimPrefix(srvA.URL, "https://")
	addrB := strings.TrimPrefix(srvB.URL, "https://")

	const workers = 8
	var wg sync.WaitGroup
	errs := make(chan error, workers*2)
	for i := range workers {
		wg.Add(2)
		go func(iter int) {
			defer wg.Done()
			cli, err := NewMinioClient(context.Background(), &Config{
				Address:           addrA,
				BucketName:        "bucket-a",
				AccessKeyID:       "ak",
				SecretAccessKeyID: "sk",
				UseSSL:            true,
				SslCACert:         caA,
				SkipBucketCheck:   true,
			})
			if err != nil {
				errs <- fmt.Errorf("tenant A iter %d: %w", iter, err)
				return
			}
			if _, err := cli.BucketExists(context.Background(), "bucket-a"); err != nil {
				errs <- fmt.Errorf("tenant A BucketExists iter %d: %w", iter, err)
			}
		}(i)
		go func(iter int) {
			defer wg.Done()
			cli, err := NewMinioClient(context.Background(), &Config{
				Address:           addrB,
				BucketName:        "bucket-b",
				AccessKeyID:       "ak",
				SecretAccessKeyID: "sk",
				UseSSL:            true,
				SslCACert:         caB,
				SkipBucketCheck:   true,
			})
			if err != nil {
				errs <- fmt.Errorf("tenant B iter %d: %w", iter, err)
				return
			}
			if _, err := cli.BucketExists(context.Background(), "bucket-b"); err != nil {
				errs <- fmt.Errorf("tenant B BucketExists iter %d: %w", iter, err)
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}

	// SSL_CERT_FILE must remain untouched so private CAs never leak process-wide.
	assert.Empty(t, os.Getenv("SSL_CERT_FILE"))

	// A subsequent client without SslCACert must not trust either private CA.
	cliNoCA, err := NewMinioClient(context.Background(), &Config{
		Address:           addrA,
		BucketName:        "bucket-a",
		AccessKeyID:       "ak",
		SecretAccessKeyID: "sk",
		UseSSL:            true,
		SkipBucketCheck:   true,
	})
	require.NoError(t, err)
	_, err = cliNoCA.BucketExists(context.Background(), "bucket-a")
	require.Error(t, err)

	// Invalid PEM content returns an error instead of silently accepting.
	badCA := filepath.Join(t.TempDir(), "bad.pem")
	require.NoError(t, os.WriteFile(badCA, []byte("not-a-cert"), 0o600))
	_, err = NewMinioClient(context.Background(), &Config{
		Address:           addrA,
		BucketName:        "bucket-a",
		AccessKeyID:       "ak",
		SecretAccessKeyID: "sk",
		UseSSL:            true,
		SslCACert:         badCA,
		SkipBucketCheck:   true,
	})
	require.Error(t, err)
}

func startMockIAMServer(t *testing.T) *atomic.Int32 {
	t.Helper()
	var credentialCalls atomic.Int32
	iam := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, `{"AccessKeyId":"iam-key-%d","SecretAccessKey":"secret","Token":"token","Expiration":%q}`,
			credentialCalls.Add(1), time.Now().Add(time.Hour).UTC().Format(time.RFC3339))
	}))
	t.Cleanup(iam.Close)
	t.Setenv("AWS_CONTAINER_CREDENTIALS_FULL_URI", iam.URL)
	t.Setenv("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI", "")
	t.Setenv("AWS_WEB_IDENTITY_TOKEN_FILE", "")
	t.Setenv("AWS_CONTAINER_AUTHORIZATION_TOKEN", "")
	t.Setenv("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE", "")
	return &credentialCalls
}

func TestIsAccessDeniedResponse(t *testing.T) {
	tests := []struct {
		name     string
		response minio.ErrorResponse
		want     bool
	}{
		{name: "empty", response: minio.ErrorResponse{}, want: false},
		{name: "http_403", response: minio.ErrorResponse{StatusCode: http.StatusForbidden}, want: true},
		{name: "code_access_denied", response: minio.ErrorResponse{StatusCode: http.StatusBadRequest, Code: "AccessDenied"}, want: true},
		{name: "http_500", response: minio.ErrorResponse{StatusCode: http.StatusInternalServerError, Code: "InternalError"}, want: false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, isAccessDeniedResponse(tc.response))
		})
	}
}

func TestNewMinioClientBucketRetry(t *testing.T) {
	tests := []struct {
		name         string
		useIAM       bool
		createBucket bool
		status       int
		rebuild      bool
		attempts     uint
	}{
		{name: "iam_head_forbidden", useIAM: true, status: http.StatusForbidden, rebuild: true, attempts: 2},
		{name: "static_head_forbidden", useIAM: false, status: http.StatusForbidden, rebuild: false, attempts: 2},
		{name: "iam_head_server_error", useIAM: true, status: http.StatusInternalServerError, rebuild: false, attempts: 2},
		{name: "iam_final_forbidden", useIAM: true, status: http.StatusForbidden, rebuild: false, attempts: 1},
		{name: "iam_put_forbidden", useIAM: true, createBucket: true, status: http.StatusForbidden, rebuild: true, attempts: 2},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			origAttempts, origMaxRetry := CheckBucketRetryAttempts, minio.MaxRetry
			CheckBucketRetryAttempts, minio.MaxRetry = tc.attempts, 1
			t.Cleanup(func() { CheckBucketRetryAttempts, minio.MaxRetry = origAttempts, origMaxRetry })

			credentialCalls := startMockIAMServer(t)

			type recordedRequest struct {
				method        string
				path          string
				addr          string
				authorization string
			}
			var mu sync.Mutex
			var requests []recordedRequest
			var calls atomic.Int32
			s3 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tc.createBucket && r.Method == http.MethodHead {
					w.WriteHeader(http.StatusNotFound)
					return
				}
				mu.Lock()
				requests = append(requests, recordedRequest{
					method:        r.Method,
					path:          strings.TrimSuffix(r.URL.Path, "/"),
					addr:          r.RemoteAddr,
					authorization: r.Header.Get("Authorization"),
				})
				mu.Unlock()
				if calls.Add(1) == 1 {
					w.WriteHeader(tc.status)
					return
				}
				if tc.rebuild && !strings.Contains(r.Header.Get("Authorization"), "Credential=iam-key-2/") {
					w.WriteHeader(http.StatusForbidden)
					return
				}
				w.WriteHeader(http.StatusOK)
			}))
			defer s3.Close()

			client, err := NewMinioClient(context.Background(), &Config{
				Address:           strings.TrimPrefix(s3.URL, "http://"),
				BucketName:        "bucket",
				Region:            "us-east-1",
				UseIAM:            tc.useIAM,
				CreateBucket:      tc.createBucket,
				AccessKeyID:       "static-key",
				SecretAccessKeyID: "secret",
			})

			expectedMethod := http.MethodHead
			if tc.createBucket {
				expectedMethod = http.MethodPut
			}
			mu.Lock()
			gotRequests := append([]recordedRequest(nil), requests...)
			mu.Unlock()
			for _, req := range gotRequests {
				assert.Equal(t, "/bucket", req.path)
				assert.Equal(t, expectedMethod, req.method)
			}

			if tc.attempts == 1 {
				var response minio.ErrorResponse
				require.ErrorAs(t, err, &response)
				assert.Equal(t, http.StatusForbidden, response.StatusCode)
				assert.Nil(t, client)
				assert.EqualValues(t, 1, credentialCalls.Load())
				require.Len(t, gotRequests, 1)
				return
			}

			require.NoError(t, err)
			require.NotNil(t, client)
			require.Len(t, gotRequests, 2)
			first, second := gotRequests[0], gotRequests[1]
			switch {
			case tc.rebuild:
				assert.EqualValues(t, 2, credentialCalls.Load())
				assert.Contains(t, first.authorization, "Credential=iam-key-1/")
				assert.Contains(t, second.authorization, "Credential=iam-key-2/")
				assert.NotEqual(t, first.addr, second.addr)
			case tc.useIAM:
				assert.EqualValues(t, 1, credentialCalls.Load())
				assert.Equal(t, first.addr, second.addr)
				assert.Contains(t, second.authorization, "Credential=iam-key-1/")
			default:
				assert.Zero(t, credentialCalls.Load())
				assert.Equal(t, first.addr, second.addr)
				assert.Contains(t, second.authorization, "Credential=static-key/")
			}
		})
	}
}

func TestInitMinioClientWithBucketCheckRebuildFailureRecovers(t *testing.T) {
	origMaxRetry := minio.MaxRetry
	minio.MaxRetry = 1
	t.Cleanup(func() { minio.MaxRetry = origMaxRetry })

	credentialCalls := startMockIAMServer(t)

	var s3Calls atomic.Int32
	s3 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s3Calls.Add(1) == 1 || !strings.Contains(r.Header.Get("Authorization"), "Credential=iam-key-2/") {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer s3.Close()

	cfg := &Config{
		Address:    strings.TrimPrefix(s3.URL, "http://"),
		BucketName: "bucket",
		Region:     "us-east-1",
		UseIAM:     true,
	}
	var buildCalls atomic.Int32
	client, err := InitMinioClientWithBucketCheck(context.Background(), MinioBucketCheckOptions{
		BucketName:    cfg.BucketName,
		UseIAM:        true,
		RetryAttempts: 3,
	}, func() (*minio.Client, *http.Transport, error) {
		if buildCalls.Add(1) == 2 {
			return nil, nil, errors.New("transient rebuild failure")
		}
		return buildMinioClient(cfg, ResolveCloudProvider(cfg), 0)
	})
	require.NoError(t, err)
	require.NotNil(t, client)
	assert.EqualValues(t, 3, buildCalls.Load())
	assert.EqualValues(t, 2, credentialCalls.Load())
	assert.EqualValues(t, 2, s3Calls.Load())
}

func TestNewMinioClient_AliyunOIDC403RebuildRefreshesSingleton(t *testing.T) {
	origMaxRetry := minio.MaxRetry
	minio.MaxRetry = 1
	t.Cleanup(func() { minio.MaxRetry = origMaxRetry })

	origCheckAttempts := CheckBucketRetryAttempts
	CheckBucketRetryAttempts = 3
	t.Cleanup(func() { CheckBucketRetryAttempts = origCheckAttempts })

	tokenFile := filepath.Join(t.TempDir(), "oidc-token")
	require.NoError(t, os.WriteFile(tokenFile, []byte("mock-jwt"), 0o600))

	var stsCalls atomic.Int32
	stsServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := stsCalls.Add(1)
		exp := time.Now().UTC().Add(1 * time.Hour).Format(time.RFC3339)
		w.WriteHeader(http.StatusOK)
		_, _ = fmt.Fprintf(w, `{"Credentials":{"AccessKeyId":"STS.KEY%d","AccessKeySecret":"SK%d","SecurityToken":"TOK%d","Expiration":"%s"}}`, n, n, n, exp)
	}))
	defer stsServer.Close()

	var ossCalls atomic.Int32
	ossServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ossCalls.Add(1)
		if !strings.Contains(r.Header.Get("Authorization"), "Credential=STS.KEY2/") {
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`<Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>`))
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer ossServer.Close()

	// CloudProviderAliyun forces DNS-style bucket addressing (bucket.<host>), so
	// route the client's transport directly to the local mock OSS listener.
	origTransport := minio.DefaultTransport
	minio.DefaultTransport = func(secure bool) (*http.Transport, error) {
		tr, err := origTransport(secure)
		if err != nil {
			return nil, err
		}
		var d net.Dialer
		tr.DialContext = func(ctx context.Context, network, _ string) (net.Conn, error) {
			return d.DialContext(ctx, network, ossServer.Listener.Addr().String())
		}
		return tr, nil
	}
	t.Cleanup(func() { minio.DefaultTransport = origTransport })

	t.Setenv("ALIBABA_CLOUD_ACCESS_KEY_ID", "")
	t.Setenv("ALIBABACLOUD_ACCESS_KEY_ID", "")
	t.Setenv("ALIBABA_CLOUD_ACCESS_KEY_SECRET", "")
	t.Setenv("ALIBABA_CLOUD_ROLE_ARN", "acs:ram::123456:role/test-403-rebuild")
	t.Setenv("ALIBABA_CLOUD_OIDC_PROVIDER_ARN", "acs:ram::123456:oidc-provider/ack")
	t.Setenv("ALIBABA_CLOUD_OIDC_TOKEN_FILE", tokenFile)
	t.Setenv("ALIBABA_CLOUD_STS_ENDPOINT", stsServer.URL)

	cfg := &Config{
		Address:       "oss-cn-hangzhou.aliyuncs.com",
		BucketName:    "bucket",
		Region:        "cn-hangzhou",
		CloudProvider: CloudProviderAliyun,
		UseIAM:        true,
		UseSSL:        false,
	}

	client, err := NewMinioClient(context.Background(), cfg)
	require.NoError(t, err)
	require.NotNil(t, client)
	assert.EqualValues(t, 2, stsCalls.Load(), "IAM 403 rebuild must invalidate cached Aliyun OIDC singleton")
	assert.EqualValues(t, 2, ossCalls.Load())
}

func TestNewMinioClient_TencentOIDC403RebuildRefreshesSingleton(t *testing.T) {
	origMaxRetry := minio.MaxRetry
	minio.MaxRetry = 1
	t.Cleanup(func() { minio.MaxRetry = origMaxRetry })

	origCheckAttempts := CheckBucketRetryAttempts
	CheckBucketRetryAttempts = 3
	t.Cleanup(func() { CheckBucketRetryAttempts = origCheckAttempts })

	tokenFile := filepath.Join(t.TempDir(), "tke-oidc-token")
	require.NoError(t, os.WriteFile(tokenFile, []byte("mock-tke-jwt"), 0o600))

	var stsCalls atomic.Int32
	stsServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "ap-beijing", r.Header.Get("X-TC-Region"))
		assert.Equal(t, "SKIP", r.Header.Get("Authorization"))
		n := stsCalls.Add(1)
		exp := time.Now().UTC().Add(2 * time.Hour)
		w.WriteHeader(http.StatusOK)
		_, _ = fmt.Fprintf(w,
			`{"Response":{"Credentials":{"TmpSecretId":"STS.TCKEY%d","TmpSecretKey":"SK%d","Token":"TOK%d"},"ExpiredTime":%d,"Expiration":%q,"RequestId":"req-%d"}}`,
			n, n, n, exp.Unix(), exp.Format(time.RFC3339), n)
	}))
	defer stsServer.Close()

	var cosCalls atomic.Int32
	cosServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cosCalls.Add(1)
		if !strings.Contains(r.Header.Get("Authorization"), "Credential=STS.TCKEY2/") {
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`<Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>`))
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer cosServer.Close()

	// CloudProviderTencent forces DNS-style bucket addressing (bucket.<host>), so
	// route the client's transport directly to the local mock COS listener.
	origTransport := minio.DefaultTransport
	minio.DefaultTransport = func(secure bool) (*http.Transport, error) {
		tr, err := origTransport(secure)
		if err != nil {
			return nil, err
		}
		var d net.Dialer
		tr.DialContext = func(ctx context.Context, network, _ string) (net.Conn, error) {
			return d.DialContext(ctx, network, cosServer.Listener.Addr().String())
		}
		return tr, nil
	}
	t.Cleanup(func() { minio.DefaultTransport = origTransport })

	t.Setenv("TKE_REGION", "ap-beijing")
	t.Setenv("TKE_ROLE_ARN", "qcs::cam::uin/123456:roleName/test-403-rebuild")
	t.Setenv("TKE_PROVIDER_ID", "cls-provider-403-rebuild")
	t.Setenv("TKE_WEB_IDENTITY_TOKEN_FILE", tokenFile)
	t.Setenv("TKE_STS_ENDPOINT", stsServer.URL)

	cfg := &Config{
		Address:       "cos.ap-beijing.myqcloud.com",
		BucketName:    "bucket",
		Region:        "ap-beijing",
		CloudProvider: CloudProviderTencent,
		UseIAM:        true,
		UseSSL:        false,
	}

	client, err := NewMinioClient(context.Background(), cfg)
	require.NoError(t, err)
	require.NotNil(t, client)
	assert.EqualValues(t, 2, stsCalls.Load(), "IAM 403 rebuild must invalidate cached Tencent OIDC singleton")
	assert.EqualValues(t, 2, cosCalls.Load())
}

func TestNewMinioClient_TencentOIDC403RebuildRespectsSTSCooldown(t *testing.T) {
	origMaxRetry := minio.MaxRetry
	minio.MaxRetry = 1
	t.Cleanup(func() { minio.MaxRetry = origMaxRetry })

	origCheckAttempts := CheckBucketRetryAttempts
	CheckBucketRetryAttempts = 5
	t.Cleanup(func() { CheckBucketRetryAttempts = origCheckAttempts })

	tokenFile := filepath.Join(t.TempDir(), "tke-oidc-token")
	require.NoError(t, os.WriteFile(tokenFile, []byte("mock-tke-jwt"), 0o600))

	var stsCalls atomic.Int32
	stsServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := stsCalls.Add(1)
		w.WriteHeader(http.StatusOK)
		if n == 1 {
			exp := time.Now().UTC().Add(2 * time.Hour)
			_, _ = fmt.Fprintf(w,
				`{"Response":{"Credentials":{"TmpSecretId":"STS.CDKEY1","TmpSecretKey":"SK1","Token":"TOK1"},"ExpiredTime":%d,"Expiration":%q,"RequestId":"req-cd-1"}}`,
				exp.Unix(), exp.Format(time.RFC3339))
			return
		}
		_, _ = fmt.Fprintf(w, `{"Response":{"Error":{"Code":"RequestLimitExceeded","Message":"throttled"},"RequestId":"req-cd-%d"}}`, n)
	}))
	defer stsServer.Close()

	var cosCalls atomic.Int32
	cosServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cosCalls.Add(1)
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`<Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>`))
	}))
	defer cosServer.Close()

	origTransport := minio.DefaultTransport
	minio.DefaultTransport = func(secure bool) (*http.Transport, error) {
		tr, err := origTransport(secure)
		if err != nil {
			return nil, err
		}
		var d net.Dialer
		tr.DialContext = func(ctx context.Context, network, _ string) (net.Conn, error) {
			return d.DialContext(ctx, network, cosServer.Listener.Addr().String())
		}
		return tr, nil
	}
	t.Cleanup(func() { minio.DefaultTransport = origTransport })

	t.Setenv("TKE_REGION", "ap-beijing")
	t.Setenv("TKE_ROLE_ARN", "qcs::cam::uin/123456:roleName/test-403-cooldown")
	t.Setenv("TKE_PROVIDER_ID", "cls-provider-403-cooldown")
	t.Setenv("TKE_WEB_IDENTITY_TOKEN_FILE", tokenFile)
	t.Setenv("TKE_STS_ENDPOINT", stsServer.URL)

	cfg := &Config{
		Address:       "cos.ap-beijing.myqcloud.com",
		BucketName:    "bucket",
		Region:        "ap-beijing",
		CloudProvider: CloudProviderTencent,
		UseIAM:        true,
		UseSSL:        false,
	}

	client, err := NewMinioClient(context.Background(), cfg)
	require.Error(t, err)
	assert.Nil(t, client)
	assert.EqualValues(t, 5, cosCalls.Load(), "all 5 bucket check attempts should reach COS")
	assert.EqualValues(t, 2, stsCalls.Load(), "repeated 403 rebuilds during STS cooldown must not hammer STS (1 initial + 1 throttled)")
}

func TestToMilvusIoError_TencentSTSEndToEnd(t *testing.T) {
	tokenFile := filepath.Join(t.TempDir(), "tke-oidc-token")
	require.NoError(t, os.WriteFile(tokenFile, []byte("mock-tke-jwt"), 0o600))

	cases := []struct {
		name       string
		statusCode int
		body       string
		wantErr    error
	}{
		{
			name:       "http 200 RequestLimitExceeded",
			statusCode: http.StatusOK,
			body:       `{"Response":{"Error":{"Code":"RequestLimitExceeded","Message":"throttled"},"RequestId":"req-e2e-1"}}`,
			wantErr:    merr.ErrIoTooManyRequests,
		},
		{
			name:       "http 200 InvalidParameter.OverLimit",
			statusCode: http.StatusOK,
			body:       `{"Response":{"Error":{"Code":"InvalidParameter.OverLimit","Message":"over limit"},"RequestId":"req-e2e-2"}}`,
			wantErr:    merr.ErrIoTooManyRequests,
		},
		{
			name:       "http 503 ServiceUnavailable",
			statusCode: http.StatusServiceUnavailable,
			body:       `{"Response":{"Error":{"Code":"ServiceUnavailable","Message":"unavailable"},"RequestId":"req-e2e-3"}}`,
			wantErr:    merr.ErrServiceUnavailable,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var stsCalls atomic.Int32
			stsServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				stsCalls.Add(1)
				w.WriteHeader(tc.statusCode)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer stsServer.Close()

			var cosCalls atomic.Int32
			cosServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				cosCalls.Add(1)
				w.WriteHeader(http.StatusForbidden)
			}))
			defer cosServer.Close()

			t.Setenv("TKE_REGION", "ap-beijing")
			t.Setenv("TKE_ROLE_ARN", "qcs::cam::uin/123456:roleName/e2e-"+tc.name)
			t.Setenv("TKE_PROVIDER_ID", "cls-provider-e2e")
			t.Setenv("TKE_WEB_IDENTITY_TOKEN_FILE", tokenFile)
			t.Setenv("TKE_STS_ENDPOINT", stsServer.URL)

			client, err := NewMinioClient(context.Background(), &Config{
				Address:         strings.TrimPrefix(cosServer.URL, "http://"),
				BucketName:      "bucket",
				Region:          "ap-beijing",
				CloudProvider:   CloudProviderTencent,
				UseIAM:          true,
				UseSSL:          false,
				SkipBucketCheck: true,
			})
			require.NoError(t, err)

			// First call hits STS, gets classified error through minio-go without calling COS.
			_, rawErr := client.BucketExists(context.Background(), "bucket")
			require.Error(t, rawErr)
			ioErr := ToMilvusIoError("delta_log/1/2/3", rawErr)
			assert.ErrorIs(t, ioErr, tc.wantErr)
			assert.True(t, merr.IsRetryableErr(ioErr))
			assert.False(t, merr.IsNonRetryableErr(ioErr))
			assert.Zero(t, cosCalls.Load(), "expired/failed STS must never send request to COS")
			assert.EqualValues(t, 1, stsCalls.Load())

			// Immediate second call hits urgent cooldown and still preserves retryable merr through ToMilvusIoError.
			_, rawErr2 := client.BucketExists(context.Background(), "bucket")
			require.Error(t, rawErr2)
			ioErr2 := ToMilvusIoError("delta_log/1/2/3", rawErr2)
			assert.ErrorIs(t, ioErr2, tc.wantErr)
			assert.True(t, merr.IsRetryableErr(ioErr2))
			assert.False(t, merr.IsNonRetryableErr(ioErr2))
			assert.Contains(t, ioErr2.Error(), "cooldown")
			assert.EqualValues(t, 1, stsCalls.Load(), "urgent cooldown must absorb immediate retry")
		})
	}
}

func TestNewMinioClientDefaultCloudEndpointTLS(t *testing.T) {
	origTransport := minio.DefaultTransport
	var transport *http.Transport
	minio.DefaultTransport = func(secure bool) (*http.Transport, error) {
		tr, err := origTransport(secure)
		transport = tr
		return tr, err
	}
	t.Cleanup(func() { minio.DefaultTransport = origTransport })

	// minio.DefaultTransport only loads RootCAs when SSL_CERT_FILE is set.
	server := httptest.NewTLSServer(http.NotFoundHandler())
	defer server.Close()
	certFile := filepath.Join(t.TempDir(), "ca.pem")
	require.NoError(t, os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{
		Type:  "CERTIFICATE",
		Bytes: server.Certificate().Raw,
	}), 0o600))
	t.Setenv("SSL_CERT_FILE", certFile)
	t.Setenv("ALIBABA_CLOUD_ROLE_ARN", "roleArn")
	t.Setenv("ALIBABA_CLOUD_OIDC_PROVIDER_ARN", "oidcProviderArn")
	t.Setenv("ALIBABA_CLOUD_OIDC_TOKEN_FILE", "oidcTokenFilePath")

	for _, provider := range []string{CloudProviderGCP, CloudProviderTencent, CloudProviderHuawei, CloudProviderAliyun} {
		t.Run(provider, func(t *testing.T) {
			transport = nil
			client, err := NewMinioClient(context.Background(), &Config{
				CloudProvider:     provider,
				BucketName:        "bucket",
				Region:            "ap-singapore",
				SkipBucketCheck:   true,
				UseIAM:            provider == CloudProviderAliyun,
				AccessKeyID:       "static-key",
				SecretAccessKeyID: "secret",
			})
			require.NoError(t, err)
			assert.Equal(t, "https", client.EndpointURL().Scheme)
			require.NotNil(t, transport)
			require.NotNil(t, transport.TLSClientConfig)
			assert.EqualValues(t, tls.VersionTLS12, transport.TLSClientConfig.MinVersion)
			require.NotNil(t, transport.TLSClientConfig.RootCAs)
			_, err = server.Certificate().Verify(x509.VerifyOptions{Roots: transport.TLSClientConfig.RootCAs})
			assert.NoError(t, err)
		})
	}
}

package objectstorage

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strings"

	"cloud.google.com/go/storage"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/bloberror"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/container"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/service"
	"github.com/cockroachdb/errors"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"golang.org/x/oauth2"
	"golang.org/x/oauth2/google"
	"google.golang.org/api/option"

	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage/aliyun"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage/gcp"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage/huawei"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage/tencent"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
)

// MinioBucketCheckOptions configures startup bucket verification and IAM 403 client rebuilds.
type MinioBucketCheckOptions struct {
	BucketName    string
	CreateBucket  bool
	UseIAM        bool
	RetryAttempts uint
	OnRebuild     func()
}

const (
	CloudProviderGCP       = "gcp"
	CloudProviderGCPNative = "gcpnative"
	CloudProviderAWS       = "aws"
	CloudProviderAliyun    = "aliyun"
	CloudProviderAzure     = "azure"
	CloudProviderTencent   = "tencent"
	CloudProviderHuawei    = "huawei"
)

var CheckBucketRetryAttempts uint = 20

// ResolveCloudProvider applies the endpoint compatibility rules used by the
// MinIO client factory without changing the caller's configuration.
func ResolveCloudProvider(c *Config) string {
	switch c.CloudProvider {
	case CloudProviderAliyun, CloudProviderGCP, CloudProviderTencent, CloudProviderHuawei:
		return c.CloudProvider
	}
	// Preserve endpoint inference for the default S3-compatible client path.
	switch {
	case strings.Contains(c.Address, gcp.GcsDefaultAddress):
		return CloudProviderGCP
	case strings.Contains(c.Address, aliyun.OSSAddressFeatureString):
		return CloudProviderAliyun
	default:
		return c.CloudProvider
	}
}

func NewMinioClient(ctx context.Context, c *Config) (*minio.Client, error) {
	if c.BucketName == "" {
		return nil, merr.WrapErrParameterInvalidMsg("invalid empty bucket name")
	}
	var minVer uint16
	if c.UseSSL && c.SslTLSMinVersion != "" && c.SslTLSMinVersion != "default" {
		var err error
		minVer, err = parseTLSMinVersion(c.SslTLSMinVersion)
		if err != nil {
			return nil, err
		}
	}

	provider := ResolveCloudProvider(c)
	build := func() (*minio.Client, *http.Transport, error) {
		return buildMinioClient(c, provider, minVer)
	}
	if c.SkipBucketCheck {
		client, _, err := build()
		return client, err
	}
	var onRebuild func()
	if c.UseIAM {
		switch provider {
		case CloudProviderAliyun:
			onRebuild = aliyun.InvalidateCachedCredentials
		case CloudProviderTencent:
			onRebuild = tencent.InvalidateCachedCredentials
		}
	}
	return InitMinioClientWithBucketCheck(ctx, MinioBucketCheckOptions{
		BucketName:    c.BucketName,
		CreateBucket:  c.CreateBucket,
		UseIAM:        c.UseIAM,
		RetryAttempts: CheckBucketRetryAttempts,
		OnRebuild:     onRebuild,
	}, build)
}

// InitMinioClientWithBucketCheck builds a MinIO client, verifies or creates the target bucket
// with retries, and rebuilds the client after backoff when IAM requests fail with HTTP 403.
func InitMinioClientWithBucketCheck(
	ctx context.Context,
	opts MinioBucketCheckOptions,
	build func() (*minio.Client, *http.Transport, error),
) (*minio.Client, error) {
	if opts.BucketName == "" {
		return nil, merr.WrapErrParameterInvalidMsg("invalid empty bucket name")
	}
	client, tr, err := build()
	if err != nil {
		return nil, err
	}

	handleBucketErr := func(message string, err error) error {
		var response minio.ErrorResponse
		hasResponse := errors.As(err, &response)
		rebuild := opts.UseIAM && hasResponse && isAccessDeniedResponse(response)
		if rebuild {
			tr.CloseIdleConnections()
			client, tr = nil, nil
		}
		fields := []mlog.Field{
			mlog.String("bucket", opts.BucketName),
			mlog.Err(err),
			mlog.Bool("rebuildClient", rebuild),
		}
		if hasResponse {
			fields = append(fields,
				mlog.Int("statusCode", response.StatusCode),
				mlog.String("errorCode", response.Code),
				mlog.String("requestID", response.RequestID),
				mlog.String("region", response.Region),
			)
		}
		mlog.Warn(ctx, message, fields...)
		return err
	}

	checkBucketFn := func() error {
		if client == nil {
			// Rebuild after retry.Do backoff so IAM propagation can settle before re-fetching credentials.
			if opts.OnRebuild != nil {
				opts.OnRebuild()
			}
			nextClient, nextTransport, err := build()
			if err != nil {
				mlog.Warn(ctx, "failed to rebuild minio client", mlog.String("bucket", opts.BucketName), mlog.Err(err))
				return err
			}
			client, tr = nextClient, nextTransport
		}
		exists, err := client.BucketExists(ctx, opts.BucketName)
		if err != nil {
			return handleBucketErr("failed to check blob bucket exist", err)
		}
		if exists {
			return nil
		}
		if !opts.CreateBucket {
			return merr.WrapErrParameterInvalidMsg("bucket %s not Existed", opts.BucketName)
		}
		mlog.Info(ctx, "blob bucket not exist, create bucket.", mlog.String("bucket name", opts.BucketName))
		if err := client.MakeBucket(ctx, opts.BucketName, minio.MakeBucketOptions{}); err != nil {
			return handleBucketErr("failed to create blob bucket", err)
		}
		return nil
	}
	if err := retry.Do(ctx, checkBucketFn, retry.Attempts(opts.RetryAttempts)); err != nil {
		if tr != nil {
			tr.CloseIdleConnections()
		}
		return nil, err
	}
	return client, nil
}

func buildMinioClient(c *Config, provider string, minVer uint16) (*minio.Client, *http.Transport, error) {
	var creds *credentials.Credentials
	newMinioFn := minio.New
	bucketLookupType := minio.BucketLookupAuto
	if c.UseVirtualHost {
		bucketLookupType = minio.BucketLookupDNS
	}

	secure := c.UseSSL
	switch provider {
	case CloudProviderAliyun:
		// auto doesn't work for aliyun, so we set to dns deliberately
		bucketLookupType = minio.BucketLookupDNS
		if c.UseIAM {
			newMinioFn = aliyun.NewMinioClient
			secure = secure || c.Address == ""
		} else {
			creds = credentials.NewStaticV4(c.AccessKeyID, c.SecretAccessKeyID, "")
		}
	case CloudProviderGCP:
		newMinioFn = gcp.NewMinioClient
		secure = secure || c.Address == ""
		if !c.UseIAM {
			creds = credentials.NewStaticV2(c.AccessKeyID, c.SecretAccessKeyID, "")
		}
	case CloudProviderTencent:
		bucketLookupType = minio.BucketLookupDNS
		newMinioFn = tencent.NewMinioClient
		secure = secure || c.Address == ""
		if !c.UseIAM {
			creds = credentials.NewStaticV4(c.AccessKeyID, c.SecretAccessKeyID, "")
		}
	case CloudProviderHuawei:
		bucketLookupType = minio.BucketLookupDNS
		newMinioFn = huawei.NewMinioClient
		secure = secure || c.Address == ""
		if !c.UseIAM {
			creds = credentials.NewStaticV4(c.AccessKeyID, c.SecretAccessKeyID, "")
		}
	default: // aws, minio
		if c.UseIAM {
			creds = credentials.NewIAM("")
		} else {
			creds = credentials.NewStaticV4(c.AccessKeyID, c.SecretAccessKeyID, "")
		}
	}

	tr, err := minio.DefaultTransport(secure)
	if err != nil {
		return nil, nil, err
	}
	if c.UseSSL && len(c.SslCACert) > 0 {
		caPEM, err := os.ReadFile(c.SslCACert)
		if err != nil {
			tr.CloseIdleConnections()
			return nil, nil, err
		}
		if tr.TLSClientConfig == nil {
			tr.TLSClientConfig = &tls.Config{}
		}
		var rootCAs *x509.CertPool
		if tr.TLSClientConfig.RootCAs != nil {
			rootCAs = tr.TLSClientConfig.RootCAs.Clone()
		} else if sysPool, sysErr := x509.SystemCertPool(); sysErr == nil && sysPool != nil {
			rootCAs = sysPool
		} else {
			rootCAs = x509.NewCertPool()
		}
		if !rootCAs.AppendCertsFromPEM(caPEM) {
			tr.CloseIdleConnections()
			return nil, nil, merr.WrapErrParameterInvalidMsg("failed to parse SSL CA certificate from %s", c.SslCACert)
		}
		tr.TLSClientConfig.RootCAs = rootCAs
	}
	if minVer != 0 {
		if tr.TLSClientConfig == nil {
			tr.TLSClientConfig = &tls.Config{}
		}
		tr.TLSClientConfig.MinVersion = minVer
	}

	client, err := newMinioFn(c.Address, &minio.Options{
		BucketLookup: bucketLookupType,
		Creds:        creds,
		Secure:       secure,
		Region:       c.Region,
		Transport:    tr,
	})
	if err != nil {
		tr.CloseIdleConnections()
		return nil, nil, err
	}
	// Identify Milvus to S3-compatible backends while preserving minio-go's User-Agent.
	client.SetAppInfo("milvus", common.MilvusVersion())
	return client, tr, nil
}

func isAccessDeniedResponse(response minio.ErrorResponse) bool {
	return response.StatusCode == http.StatusForbidden || response.Code == "AccessDenied"
}

func NewAzureObjectStorageClient(ctx context.Context, c *Config) (*service.Client, error) {
	var client *service.Client
	var err error

	svcOpts := &service.ClientOptions{}
	if c.UseSSL && c.SslTLSMinVersion != "" && c.SslTLSMinVersion != "default" {
		httpClient, err := newTLSHTTPClient(c.SslTLSMinVersion)
		if err != nil {
			return nil, err
		}
		svcOpts.Transport = httpClient
	}

	if c.UseIAM {
		var cred azcore.TokenCredential
		var credErr error
		// credentialType names the branch taken below so it can be logged.
		// Only the type is logged: never client/tenant IDs, secrets or tokens.
		var credentialType string
		// Credential priority: WI → SPN → MI.
		// WI is checked first so that pods with valid Workload Identity config are not
		// silently switched to a different identity when AZURE_CLIENT_SECRET is also set.
		if os.Getenv("AZURE_FEDERATED_TOKEN_FILE") != "" {
			credentialType = "WorkloadIdentity"
			cred, credErr = azidentity.NewWorkloadIdentityCredential(&azidentity.WorkloadIdentityCredentialOptions{
				ClientID:      os.Getenv("AZURE_CLIENT_ID"),
				TenantID:      os.Getenv("AZURE_TENANT_ID"),
				TokenFilePath: os.Getenv("AZURE_FEDERATED_TOKEN_FILE"),
			})
		} else if secret := os.Getenv("AZURE_CLIENT_SECRET"); secret != "" {
			credentialType = "ServicePrincipal"
			tenantID := os.Getenv("AZURE_TENANT_ID")
			clientID := os.Getenv("AZURE_CLIENT_ID")
			if tenantID == "" || clientID == "" {
				return nil, merr.WrapErrParameterMissingMsg("SPN authentication requires AZURE_TENANT_ID, AZURE_CLIENT_ID and AZURE_CLIENT_SECRET")
			}
			cred, credErr = azidentity.NewClientSecretCredential(tenantID, clientID, secret, nil)
		} else {
			credentialType = "ManagedIdentity"
			opts := &azidentity.ManagedIdentityCredentialOptions{}
			if clientID := os.Getenv("AZURE_CLIENT_ID"); clientID != "" {
				opts.ID = azidentity.ClientID(clientID)
			}
			cred, credErr = azidentity.NewManagedIdentityCredential(opts)
		}
		if credErr != nil {
			return nil, credErr
		}
		mlog.Info(ctx, "azure object storage credential selected", mlog.String("credentialType", credentialType))
		client, err = service.NewClient("https://"+c.AccessKeyID+".blob."+c.Address+"/", cred, svcOpts)
	} else {
		connectionString := ""
		if !c.IgnoreAzureConnectionString {
			connectionString = os.Getenv("AZURE_STORAGE_CONNECTION_STRING")
		}
		if connectionString == "" {
			connectionString = "DefaultEndpointsProtocol=https;AccountName=" + c.AccessKeyID +
				";AccountKey=" + c.SecretAccessKeyID + ";EndpointSuffix=" + c.Address
		}
		client, err = service.NewClientFromConnectionString(connectionString, svcOpts)
	}
	if err != nil {
		return nil, err
	}
	if c.BucketName == "" {
		return nil, merr.WrapErrParameterInvalidMsg("invalid empty bucket name")
	}
	if c.SkipBucketCheck {
		return client, nil
	}
	// check valid in first query
	checkBucketFn := func() error {
		_, err := client.NewContainerClient(c.BucketName).GetProperties(ctx, &container.GetPropertiesOptions{})
		if err != nil {
			switch err := err.(type) {
			case *azcore.ResponseError:
				if c.CreateBucket && err.ErrorCode == string(bloberror.ContainerNotFound) {
					_, createErr := client.NewContainerClient(c.BucketName).Create(ctx, &azblob.CreateContainerOptions{})
					if createErr != nil {
						return createErr
					}
					return nil
				}
			}
		}
		return err
	}
	err = retry.Do(ctx, checkBucketFn, retry.Attempts(CheckBucketRetryAttempts))
	if err != nil {
		return nil, err
	}
	return client, nil
}

func NewGcpObjectStorageClient(ctx context.Context, c *Config) (*storage.Client, error) {
	var err error

	var opts []option.ClientOption
	var projectId string
	if c.Address != "" {
		completeAddress := "http://"
		if c.UseSSL {
			completeAddress = "https://"
		}
		completeAddress = completeAddress + c.Address + "/storage/v1/"
		opts = append(opts, option.WithEndpoint(completeAddress))
	}
	needTLS := c.UseSSL && c.SslTLSMinVersion != "" && c.SslTLSMinVersion != "default"

	if c.GcpNativeWithoutAuth {
		opts = append(opts, option.WithoutAuthentication())
		if needTLS {
			httpClient, err := newTLSHTTPClient(c.SslTLSMinVersion)
			if err != nil {
				return nil, err
			}
			opts = append(opts, option.WithHTTPClient(httpClient))
		}
	} else if c.GcpCredentialJSON != "" {
		creds, err := google.CredentialsFromJSON(ctx, []byte(c.GcpCredentialJSON), storage.ScopeReadWrite)
		if err != nil {
			return nil, err
		}
		projectId, err = getProjectId(c.GcpCredentialJSON)
		if err != nil {
			return nil, err
		}
		if needTLS {
			// WithHTTPClient overrides WithCredentials, so we must wrap the
			// TLS transport with OAuth2 token injection manually.
			httpClient, err := newTLSHTTPClient(c.SslTLSMinVersion)
			if err != nil {
				return nil, err
			}
			httpClient.Transport = &oauth2.Transport{
				Source: creds.TokenSource,
				Base:   httpClient.Transport,
			}
			opts = append(opts, option.WithHTTPClient(httpClient))
		} else {
			opts = append(opts, option.WithCredentials(creds))
		}
	} else if c.UseIAM {
		// IAM mode: use Application Default Credentials (ADC).
		creds, err := google.FindDefaultCredentials(ctx, storage.ScopeReadWrite)
		if err != nil {
			return nil, err
		}
		if creds.ProjectID != "" {
			projectId = creds.ProjectID
		}
		if needTLS {
			httpClient, err := newTLSHTTPClient(c.SslTLSMinVersion)
			if err != nil {
				return nil, err
			}
			httpClient.Transport = &oauth2.Transport{
				Source: creds.TokenSource,
				Base:   httpClient.Transport,
			}
			opts = append(opts, option.WithHTTPClient(httpClient))
		} else {
			opts = append(opts, option.WithCredentials(creds))
		}
	} else {
		return nil, merr.WrapErrParameterInvalidMsg("gcpnative requires GcpCredentialJSON or UseIAM")
	}

	client, err := storage.NewClient(ctx, opts...)
	if err != nil {
		return nil, err
	}

	if c.BucketName == "" {
		return nil, merr.WrapErrParameterInvalidMsg("invalid empty bucket name")
	}
	if c.SkipBucketCheck {
		return client, nil
	}
	// Check bucket validity
	checkBucketFn := func() error {
		bucket := client.Bucket(c.BucketName)
		_, err = bucket.Attrs(ctx)
		if IsGcsBucketNotExist(err) && c.CreateBucket {
			mlog.Info(ctx, "gcs bucket does not exist, create bucket.", mlog.String("bucket name", c.BucketName))
			err = client.Bucket(c.BucketName).Create(ctx, projectId, nil)
			if err != nil {
				return err
			}
			return nil
		}
		return err
	}
	err = retry.Do(ctx, checkBucketFn, retry.Attempts(CheckBucketRetryAttempts))
	if err != nil {
		return nil, err
	}
	return client, nil
}

// IsGcsBucketNotExist reports whether err carries storage.ErrBucketNotExist.
//
// cloud.google.com/go/storage (>= v1.51) returns not-found as
// fmt.Errorf("%w: %w", ErrBucketNotExist, apiErr). That wrapper only exposes
// Unwrap() []error, which errors.Is from cockroachdb/errors v1.9.1 does not
// traverse, so a plain errors.Is against the sentinel silently returns false.
func IsGcsBucketNotExist(err error) bool {
	return isInErrorTree(err, storage.ErrBucketNotExist)
}

// IsGcsObjectNotExist reports whether err carries storage.ErrObjectNotExist.
// See IsGcsBucketNotExist for why a plain errors.Is is not enough.
func IsGcsObjectNotExist(err error) bool {
	return isInErrorTree(err, storage.ErrObjectNotExist)
}

// isInErrorTree is errors.Is that also descends into multi-%w wrappers
// (Unwrap() []error), which cockroachdb/errors v1.9.1 does not follow.
func isInErrorTree(err, target error) bool {
	if errors.Is(err, target) {
		return true
	}
	for c := err; c != nil; c = errors.UnwrapOnce(c) {
		multi, ok := c.(interface{ Unwrap() []error })
		if !ok {
			continue
		}
		for _, inner := range multi.Unwrap() {
			if isInErrorTree(inner, target) {
				return true
			}
		}
	}
	return false
}

func parseTLSMinVersion(v string) (uint16, error) {
	switch v {
	case "1.0":
		return tls.VersionTLS10, nil
	case "1.1":
		return tls.VersionTLS11, nil
	case "1.2":
		return tls.VersionTLS12, nil
	case "1.3":
		return tls.VersionTLS13, nil
	default:
		return 0, merr.WrapErrParameterInvalidMsg("unsupported TLS version: %s, supported values: default, 1.0, 1.1, 1.2, 1.3", v)
	}
}

func newTLSHTTPClient(minVersion string) (*http.Client, error) {
	minVer, err := parseTLSMinVersion(minVersion)
	if err != nil {
		return nil, err
	}
	tr := http.DefaultTransport.(*http.Transport).Clone()
	if tr.TLSClientConfig == nil {
		tr.TLSClientConfig = &tls.Config{}
	}
	tr.TLSClientConfig.MinVersion = minVer
	return &http.Client{Transport: tr}, nil
}

func getProjectId(gcpCredentialJSON string) (string, error) {
	if gcpCredentialJSON == "" {
		return "", merr.WrapErrParameterInvalidMsg("the JSON string is empty")
	}
	var data map[string]interface{}
	if err := json.Unmarshal([]byte(gcpCredentialJSON), &data); err != nil {
		return "", merr.WrapErrParameterInvalidMsg("failed to parse Google Cloud credentials as JSON")
	}
	propertyValue, ok := data["project_id"]
	projectId := fmt.Sprintf("%v", propertyValue)
	if !ok {
		return "", merr.WrapErrParameterInvalidMsg("projectId doesn't exist")
	}
	return projectId, nil
}

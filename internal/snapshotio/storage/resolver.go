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
	"context"
	"strings"

	milvusstorage "github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func InstanceConfigFromParamtable(params *paramtable.ComponentParam) *objectstorage.Config {
	cfg := objectstorage.NewDefaultConfig()
	cfg.ReadRetryAttempts = params.CommonCfg.StorageReadRetryAttempts.GetAsUint()
	if params.CommonCfg.StorageType.GetValue() == "local" {
		cfg.RootPath = params.LocalStorageCfg.Path.GetValue()
		return cfg
	}

	cfg.Address = params.MinioCfg.Address.GetValue()
	cfg.BucketName = params.MinioCfg.BucketName.GetValue()
	cfg.AccessKeyID = params.MinioCfg.AccessKeyID.GetValue()
	cfg.SecretAccessKeyID = params.MinioCfg.SecretAccessKey.GetValue()
	cfg.UseSSL = params.MinioCfg.UseSSL.GetAsBool()
	cfg.SslCACert = params.MinioCfg.SslCACert.GetValue()
	cfg.SslTLSMinVersion = params.MinioCfg.SslTLSMinVersion.GetValue()
	cfg.CreateBucket = true
	cfg.RootPath = params.MinioCfg.RootPath.GetValue()
	cfg.UseIAM = params.MinioCfg.UseIAM.GetAsBool()
	cfg.CloudProvider = params.MinioCfg.CloudProvider.GetValue()
	cfg.IAMEndpoint = params.MinioCfg.IAMEndpoint.GetValue()
	cfg.UseVirtualHost = params.MinioCfg.UseVirtualHost.GetAsBool()
	cfg.Region = params.MinioCfg.Region.GetValue()
	cfg.RequestTimeoutMs = params.MinioCfg.RequestTimeoutMs.GetAsInt64()
	cfg.GcpCredentialJSON = params.MinioCfg.GcpCredentialJSON.GetValue()
	return cfg
}

// ValidateInstanceSnapshotImportURI binds a public metadata URI or
// bucket-relative object key to the client that Import actually uses when
// external_spec is absent. Matching references against the metadata URI alone
// is insufficient: both could name another endpoint while ChunkManager still
// reads the instance's same-named objects. A bare object key carries no bucket
// or endpoint authority, so each cluster resolves it against its own configured
// remote bucket while still enforcing remote-instance admission and canonical
// bundle key shape. Do not apply this admission check to shared readers or
// persisted task paths.
func ValidateInstanceSnapshotImportURI(instanceCfg *objectstorage.Config, metadataURI string) error {
	trimmed := strings.TrimSpace(metadataURI)
	if !hasURITransportScheme(trimmed) {
		if instanceCfg == nil {
			return merr.WrapErrParameterInvalidMsg("instance storage config is nil")
		}
		if !isRemoteInstanceConfig(instanceCfg) {
			return merr.WrapErrServiceInternal(unsupportedServerSideCopyMessage)
		}
		return validateSnapshotBareMetadataKey(trimmed)
	}
	resolved, err := resolveForeignStorageConfig(instanceCfg, DirectionRestore, trimmed, "")
	if err != nil {
		return err
	}
	// The resolver's cross-bucket/endpoint policy may allow another location.
	// Without extfs, Import does not replace its reader client, so require the
	// same bucket, effective endpoint and transport, even if allowlisted.
	if resolved.foreignBucket != strings.TrimSpace(instanceCfg.BucketName) ||
		effectiveEndpointHost(resolved.foreignCfg) != effectiveEndpointHost(instanceCfg) ||
		resolved.foreignCfg.UseSSL != instanceCfg.UseSSL {
		return merr.WrapErrParameterInvalidMsg("snapshot metadata URI must match instance storage when external_spec is absent")
	}
	return nil
}

// ResolveSnapshotReadStorage reuses snapshot URI, credential and endpoint
// validation without constructing a destination-side copier. Import reads with
// source credentials and writes through its independent target configuration.
// Keep the existing provider/endpoint admission policy; this is not an API for
// arbitrary cross-cloud reads.
func ResolveSnapshotReadStorage(ctx context.Context, instanceCfg *objectstorage.Config,
	metadataURI, externalSpec string,
) (*ResolvedForeignStorage, error) {
	resolved, err := resolveForeignStorageConfig(instanceCfg, DirectionRestore, metadataURI, externalSpec)
	if err != nil {
		return nil, err
	}
	cfg := resolved.foreignCfg
	// extfs accepts "minio", whereas milvus-storage's cloud_provider enum
	// names the S3-compatible protocol "aws". Keep the admitted endpoint and
	// bucket unchanged; never derive an AWS endpoint from this normalization.
	if strings.EqualFold(cfg.CloudProvider, "minio") {
		cfg.CloudProvider = objectstorage.CloudProviderAWS
	}
	// These authorize provider-side copy, not ordinary source GET requests.
	cfg.AzureSourceEndpoint = ""
	cfg.AzureSourceUseSSL = false
	cfg.AzureSourceSAS = ""
	cm, err := milvusstorage.NewRemoteChunkManager(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return &ResolvedForeignStorage{
		ForeignBucket: resolved.foreignBucket, ForeignCM: cm,
		ForeignStorageConfig: storageConfigFromObjectConfig(cfg, resolved.storageType),
	}, nil
}

func ResolveForeignStorage(
	ctx context.Context,
	instanceCfg *objectstorage.Config,
	direction Direction,
	foreignURI string,
	externalSpec string,
) (result *ResolvedForeignStorage, err error) {
	defer func() { err = RedactExternalError(err, externalSpec) }()

	resolvedCfg, err := resolveForeignStorageConfig(instanceCfg, direction, foreignURI, externalSpec)
	if err != nil {
		return nil, err
	}
	// The metadata client only reads and writes the foreign bucket with the
	// foreign credential, so it must not carry the Azure source-copy fields.
	// Besides being wrong in principle, they break construction for
	// Restore/CopySource: AzureSourceEndpoint is populated only on the copier
	// config below, and a source SAS without an endpoint fails client
	// construction. Export keeps the fields because there foreignCM is the
	// copier.
	metadataCfg := resolvedCfg.foreignCfg
	if direction == DirectionRestore || direction == DirectionCopySource {
		metadataCfg = cloneObjectStorageConfig(resolvedCfg.foreignCfg)
		metadataCfg.AzureSourceEndpoint = ""
		metadataCfg.AzureSourceUseSSL = false
		metadataCfg.AzureSourceSAS = ""
	}
	foreignCM, err := milvusstorage.NewRemoteChunkManager(ctx, metadataCfg)
	if err != nil {
		return nil, err
	}
	targetStore := milvusstorage.NewObjectStore(foreignCM)
	if resolvedCfg.hasSpec && (direction == DirectionRestore || direction == DirectionCopySource) {
		var copyCfg *objectstorage.Config
		if strings.TrimSpace(resolvedCfg.foreignCfg.AzureSourceSAS) != "" {
			// Cross-account Azure copies issue the copy request from the
			// instance side: the destination write needs the instance account's
			// credential, and the foreign source read is authorized by the SAS
			// carried on the source URL.
			copyCfg, err = restoreSASCopyConfig(instanceCfg, resolvedCfg.foreignCfg)
		} else {
			// Layer 2 restore uses foreign credentials against the target endpoint so
			// the provider can authorize both sides of the server-side copy request.
			copyCfg = restoreProviderCopyConfig(instanceCfg, resolvedCfg.foreignCfg)
		}
		if err != nil {
			return nil, err
		}
		copyCM, err := milvusstorage.NewRemoteChunkManager(ctx, copyCfg)
		if err != nil {
			return nil, err
		}
		targetStore = milvusstorage.NewObjectStore(copyCM)
	}

	return &ResolvedForeignStorage{
		ForeignBucket:        resolvedCfg.foreignBucket,
		ForeignCM:            foreignCM,
		ForeignStorageConfig: storageConfigFromObjectConfig(resolvedCfg.foreignCfg, resolvedCfg.storageType),
		TargetStore:          targetStore,
	}, nil
}

// ValidateForeignStorageRequest validates URI, provider, endpoint, and
// external-spec structure without constructing a storage client or issuing IO.
func ValidateForeignStorageRequest(
	instanceCfg *objectstorage.Config,
	direction Direction,
	foreignURI string,
	externalSpec string,
) error {
	_, err := resolveForeignStorageConfig(instanceCfg, direction, foreignURI, externalSpec)
	return err
}

type resolvedForeignStorageConfig struct {
	foreignBucket string
	foreignCfg    *objectstorage.Config
	storageType   string
	hasSpec       bool
}

func resolveForeignStorageConfig(
	instanceCfg *objectstorage.Config,
	direction Direction,
	foreignURI string,
	externalSpec string,
) (*resolvedForeignStorageConfig, error) {
	if instanceCfg == nil {
		return nil, merr.WrapErrParameterInvalidMsg("instance storage config is nil")
	}
	if !isRemoteInstanceConfig(instanceCfg) {
		return nil, merr.WrapErrServiceInternal(unsupportedServerSideCopyMessage)
	}

	foreignBucket, foreignRoot, uriScheme, uriEndpoint, err := parseSnapshotForeignURI(direction, foreignURI)
	if err != nil {
		return nil, err
	}
	if foreignBucket == "" {
		foreignBucket = strings.TrimSpace(instanceCfg.BucketName)
	}

	foreignCfg := cloneObjectStorageConfig(instanceCfg)
	foreignCfg.BucketName = foreignBucket
	foreignCfg.RootPath = foreignRoot
	foreignCfg.CreateBucket = direction == DirectionExport && instanceCfg.CreateBucket
	// Request-scoped clients validate access through metadata reads or the first
	// provider-side copy. A bucket-level existence probe would require broader
	// permissions such as ListBucket that the actual object operation does not.
	foreignCfg.SkipBucketCheck = true
	hasSpec, storageType, err := applySnapshotExternalSpecToConfig(
		foreignCfg,
		uriScheme,
		uriEndpoint,
		externalSpec,
	)
	if err != nil {
		return nil, err
	}

	if strings.TrimSpace(foreignCfg.BucketName) == "" {
		return nil, merr.WrapErrServiceInternal(unsupportedServerSideCopyMessage)
	}
	if err := validateProviderEndpointPair(instanceCfg, foreignCfg, uriScheme); err != nil {
		return nil, err
	}
	if direction == DirectionExport && strings.TrimSpace(foreignCfg.AzureSourceSAS) != "" {
		// The export copier works from the foreign account, so the cross-account
		// source URLs must address the instance account directly, authorized by
		// the SAS minted for it.
		instanceEndpoint, err := effectiveAzureSnapshotEndpoint(instanceCfg)
		if err != nil {
			return nil, err
		}
		foreignCfg.AzureSourceEndpoint = instanceEndpoint
		// The source here is the instance account, so the source URL scheme
		// comes from the instance config, not from foreignCfg.
		foreignCfg.AzureSourceUseSSL = instanceCfg.UseSSL
	}
	return &resolvedForeignStorageConfig{
		foreignBucket: foreignBucket,
		foreignCfg:    foreignCfg,
		storageType:   storageType,
		hasSpec:       hasSpec,
	}, nil
}

func validateProviderEndpointPair(
	instanceCfg *objectstorage.Config,
	foreignCfg *objectstorage.Config,
	uriScheme string,
) error {
	// Only provider-side copy is implemented. Different provider families or
	// untrusted custom endpoints would require streaming through Milvus, which
	// is deliberately outside this API contract.
	instanceFamily := providerFamily(instanceCfg)
	foreignFamily := providerFamily(foreignCfg)
	if instanceFamily == providerFamilyUnknown {
		return merr.WrapErrServiceInternal(unsupportedServerSideCopyMessage)
	}
	if foreignFamily == providerFamilyUnknown || instanceFamily != foreignFamily {
		return merr.WrapErrParameterInvalidMsg(unsupportedServerSideCopyMessage)
	}
	_, schemeFamily := providerInfoFromScheme(uriScheme)
	if schemeFamily != providerFamilyUnknown && schemeFamily != foreignFamily {
		return merr.WrapErrParameterInvalidMsg(unsupportedServerSideCopyMessage)
	}

	allowlist := paramtable.Get().DataCoordCfg.SnapshotCrossBucketEndpointAllowlist.GetValue()
	instanceHost := effectiveEndpointHost(instanceCfg)
	foreignHost := effectiveEndpointHost(foreignCfg)
	provider := foreignCfg.CloudProvider
	if provider == "" {
		provider = instanceCfg.CloudProvider
	}
	region := foreignCfg.Region
	if region == "" {
		region = instanceCfg.Region
	}

	switch foreignFamily {
	case providerFamilyGCPNative:
		if instanceHost == "" {
			instanceHost = "storage.googleapis.com"
		}
		if foreignHost == "" {
			foreignHost = "storage.googleapis.com"
		}
		if instanceHost == foreignHost ||
			isCanonicalCloudEndpoint(instanceHost, objectstorage.CloudProviderGCPNative, region) &&
				isCanonicalCloudEndpoint(foreignHost, objectstorage.CloudProviderGCPNative, region) {
			return nil
		}
	case providerFamilyAzure:
		if sourceSAS := strings.TrimSpace(foreignCfg.AzureSourceSAS); sourceSAS != "" {
			// A read-scoped SAS on the source URL is the only way Azure lets one
			// request read a blob in another storage account: neither account's
			// shared key nor the request's own OAuth token covers it. With that
			// grant the copy is still one provider-side request, so allow the
			// account crossing within one sovereign cloud, but never without the
			// SAS — that would only move the rejection to a runtime 403.
			if sameAzureAccountEndpoint(instanceCfg, foreignCfg) {
				return merr.WrapErrParameterInvalidMsg(
					"extfs.source_sas_token applies only when the copy crosses Azure storage accounts",
				)
			}
			if sameAzureCloudSuffix(instanceCfg, foreignCfg) {
				return nil
			}
			return merr.WrapErrParameterInvalidMsg(
				"cross-account Azure snapshot copy with a source SAS must stay within one Azure cloud",
			)
		}
		if !sameAzureAccountEndpoint(instanceCfg, foreignCfg) {
			break
		}
		if foreignHost == "" || foreignHost == instanceHost {
			return nil
		}
	case providerFamilyS3:
		if endpointsCompatible(instanceHost, foreignHost, allowlist, provider, region) {
			return nil
		}
	}

	return merr.WrapErrParameterInvalidMsg(unsupportedServerSideCopyMessage)
}

func applyEndpointToConfig(cfg *objectstorage.Config, raw string) error {
	host, err := normalizeEndpointHost(raw)
	if err != nil {
		return err
	}
	if host != "" {
		cfg.Address = host
	}
	switch {
	case strings.HasPrefix(strings.ToLower(strings.TrimSpace(raw)), "https://"):
		cfg.UseSSL = true
	case strings.HasPrefix(strings.ToLower(strings.TrimSpace(raw)), "http://"):
		cfg.UseSSL = false
	}
	return nil
}

func isRemoteInstanceConfig(cfg *objectstorage.Config) bool {
	if cfg == nil {
		return false
	}
	switch providerFamily(cfg) {
	case providerFamilyGCPNative, providerFamilyAzure:
		return strings.TrimSpace(cfg.BucketName) != ""
	case providerFamilyS3:
		return strings.TrimSpace(cfg.BucketName) != "" &&
			(strings.TrimSpace(cfg.Address) != "" ||
				strings.TrimSpace(cfg.CloudProvider) != "")
	default:
		return false
	}
}

func cloneObjectStorageConfig(cfg *objectstorage.Config) *objectstorage.Config {
	if cfg == nil {
		return nil
	}
	cloned := *cfg
	return &cloned
}

func restoreProviderCopyConfig(instanceCfg, foreignCfg *objectstorage.Config) *objectstorage.Config {
	// For restore the source may need foreign credentials, but the copy request
	// must be made against the target provider endpoint so the target bucket can
	// authorize the write side of a server-side copy.
	copyCfg := cloneObjectStorageConfig(foreignCfg)
	copyCfg.Address = instanceCfg.Address
	copyCfg.BucketName = instanceCfg.BucketName
	copyCfg.RootPath = instanceCfg.RootPath
	copyCfg.UseSSL = instanceCfg.UseSSL
	copyCfg.SslCACert = instanceCfg.SslCACert
	copyCfg.SslTLSMinVersion = instanceCfg.SslTLSMinVersion
	copyCfg.CloudProvider = instanceCfg.CloudProvider
	copyCfg.UseVirtualHost = instanceCfg.UseVirtualHost
	copyCfg.Region = instanceCfg.Region
	copyCfg.RequestTimeoutMs = instanceCfg.RequestTimeoutMs
	copyCfg.ReadRetryAttempts = instanceCfg.ReadRetryAttempts
	return copyCfg
}

// restoreSASCopyConfig builds the copier for an Azure restore whose source lives
// in another storage account. The copy request is authorized by the instance
// account's credential — it writes the instance bucket — while the foreign
// source read is authorized by the SAS appended to each source URL.
func restoreSASCopyConfig(instanceCfg, foreignCfg *objectstorage.Config) (*objectstorage.Config, error) {
	foreignEndpoint, err := effectiveAzureSnapshotEndpoint(foreignCfg)
	if err != nil {
		return nil, err
	}
	copyCfg := cloneObjectStorageConfig(instanceCfg)
	copyCfg.CreateBucket = false
	copyCfg.SkipBucketCheck = true
	copyCfg.AzureSourceEndpoint = foreignEndpoint
	// The copy destination is the instance account (copyCfg), but the source is
	// the foreign account, so the source URL scheme comes from foreignCfg.
	copyCfg.AzureSourceUseSSL = foreignCfg.UseSSL
	copyCfg.AzureSourceSAS = foreignCfg.AzureSourceSAS
	return copyCfg, nil
}

func storageConfigFromObjectConfig(cfg *objectstorage.Config, storageType string) *indexpb.StorageConfig {
	if storageType == "" {
		storageType = "remote"
	}
	return &indexpb.StorageConfig{
		Address:           cfg.Address,
		AccessKeyID:       cfg.AccessKeyID,
		SecretAccessKey:   cfg.SecretAccessKeyID,
		UseSSL:            cfg.UseSSL,
		BucketName:        cfg.BucketName,
		RootPath:          cfg.RootPath,
		UseIAM:            cfg.UseIAM,
		IAMEndpoint:       cfg.IAMEndpoint,
		StorageType:       storageType,
		UseVirtualHost:    cfg.UseVirtualHost,
		Region:            cfg.Region,
		CloudProvider:     cfg.CloudProvider,
		RequestTimeoutMs:  cfg.RequestTimeoutMs,
		SslCACert:         cfg.SslCACert,
		GcpCredentialJSON: cfg.GcpCredentialJSON,
		SslTlsMinVersion:  cfg.SslTLSMinVersion,
		UseCrc32CChecksum: paramtable.Get().MinioCfg.UseCRC32C.GetAsBool(),
	}
}

const (
	providerFamilyS3        = "s3"
	providerFamilyGCPNative = "gcpnative"
	providerFamilyAzure     = "azure"
	providerFamilyUnknown   = "unknown"
)

func providerFamily(cfg *objectstorage.Config) string {
	if cfg == nil {
		return providerFamilyUnknown
	}
	switch strings.ToLower(strings.TrimSpace(cfg.CloudProvider)) {
	case "", objectstorage.CloudProviderAWS, objectstorage.CloudProviderGCP,
		objectstorage.CloudProviderAliyun, objectstorage.CloudProviderTencent,
		objectstorage.CloudProviderHuawei, "minio":
		return providerFamilyS3
	case objectstorage.CloudProviderGCPNative:
		return providerFamilyGCPNative
	case objectstorage.CloudProviderAzure:
		return providerFamilyAzure
	default:
		return providerFamilyUnknown
	}
}

func providerInfoFromScheme(scheme string) (cloudProvider string, family string) {
	switch scheme {
	case "gs", "gcs":
		return objectstorage.CloudProviderGCPNative, providerFamilyGCPNative
	case "az", "azure":
		return objectstorage.CloudProviderAzure, providerFamilyAzure
	case "s3", "minio":
		return "", providerFamilyS3
	default:
		return "", providerFamilyUnknown
	}
}

func sameAzureAccountEndpoint(instanceCfg, foreignCfg *objectstorage.Config) bool {
	instanceEndpoint, err := effectiveAzureSnapshotEndpoint(instanceCfg)
	if err != nil {
		return false
	}
	foreignEndpoint, err := effectiveAzureSnapshotEndpoint(foreignCfg)
	if err != nil {
		return false
	}
	return strings.EqualFold(instanceEndpoint, foreignEndpoint)
}

// sameAzureCloudSuffix reports whether both Azure configs resolve into the same
// sovereign cloud (public, China, US Gov, Germany). A SAS minted in one cloud
// is meaningless in another, so a cross-account copy with a source SAS is
// rejected across clouds.
func sameAzureCloudSuffix(instanceCfg, foreignCfg *objectstorage.Config) bool {
	instanceSuffix := azureEndpointCloudSuffix(instanceCfg)
	foreignSuffix := azureEndpointCloudSuffix(foreignCfg)
	return instanceSuffix != "" && strings.EqualFold(instanceSuffix, foreignSuffix)
}

func azureEndpointCloudSuffix(cfg *objectstorage.Config) string {
	endpoint, err := effectiveAzureSnapshotEndpoint(cfg)
	if err != nil {
		return ""
	}
	// effectiveAzureSnapshotEndpoint yields "<account>.blob.<suffix>" with the
	// default port already stripped; account and suffix are single DNS labels
	// by construction, so the first marker wins.
	if i := strings.Index(strings.ToLower(endpoint), ".blob."); i >= 0 {
		return endpoint[i+len(".blob."):]
	}
	return ""
}

// StorageConfigFromInstance captures the source configuration sent to export workers.
func StorageConfigFromInstance(params *paramtable.ComponentParam) *indexpb.StorageConfig {
	return storageConfigFromObjectConfig(InstanceConfigFromParamtable(params), params.CommonCfg.StorageType.GetValue())
}

func ObjectStorageConfigFromIndexConfig(config *indexpb.StorageConfig) *objectstorage.Config {
	cfg := objectstorage.NewDefaultConfig()
	if config == nil {
		return cfg
	}

	cfg.Address = config.GetAddress()
	cfg.BucketName = config.GetBucketName()
	cfg.AccessKeyID = config.GetAccessKeyID()
	cfg.SecretAccessKeyID = config.GetSecretAccessKey()
	cfg.UseSSL = config.GetUseSSL()
	cfg.SslCACert = config.GetSslCACert()
	cfg.SslTLSMinVersion = config.GetSslTlsMinVersion()
	cfg.CreateBucket = true
	cfg.RootPath = config.GetRootPath()
	cfg.UseIAM = config.GetUseIAM()
	cfg.CloudProvider = config.GetCloudProvider()
	cfg.IAMEndpoint = config.GetIAMEndpoint()
	cfg.UseVirtualHost = config.GetUseVirtualHost()
	cfg.Region = config.GetRegion()
	cfg.RequestTimeoutMs = config.GetRequestTimeoutMs()
	cfg.GcpCredentialJSON = config.GetGcpCredentialJSON()
	return cfg
}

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
// +build test

package packed

import (
	"os"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
)

// EnsureTestBucket creates the configured object-storage bucket or container
// when it does not yet exist so tests calling Loon FFI directly do not depend
// on an earlier ChunkManager test having created the default bucket.
func EnsureTestBucket(t *testing.T, cfg *indexpb.StorageConfig) {
	t.Helper()
	if cfg == nil || cfg.GetStorageType() == "local" || cfg.GetBucketName() == "" {
		return
	}
	osCfg := &objectstorage.Config{
		Address:           cfg.GetAddress(),
		BucketName:        cfg.GetBucketName(),
		AccessKeyID:       cfg.GetAccessKeyID(),
		SecretAccessKeyID: cfg.GetSecretAccessKey(),
		UseSSL:            cfg.GetUseSSL(),
		SslCACert:         cfg.GetSslCACert(),
		SslTLSMinVersion:  cfg.GetSslTlsMinVersion(),
		CreateBucket:      true,
		RootPath:          cfg.GetRootPath(),
		UseIAM:            cfg.GetUseIAM(),
		CloudProvider:     cfg.GetCloudProvider(),
		IAMEndpoint:       cfg.GetIAMEndpoint(),
		UseVirtualHost:    cfg.GetUseVirtualHost(),
		Region:            cfg.GetRegion(),
		RequestTimeoutMs:  cfg.GetRequestTimeoutMs(),
		GcpCredentialJSON: cfg.GetGcpCredentialJSON(),
	}
	if !hasConfiguredEndpoint(osCfg) {
		return
	}
	switch osCfg.CloudProvider {
	case objectstorage.CloudProviderAzure:
		_, err := objectstorage.NewAzureObjectStorageClient(t.Context(), osCfg)
		require.NoError(t, err)
	case objectstorage.CloudProviderGCPNative:
		client, err := objectstorage.NewGcpObjectStorageClient(t.Context(), osCfg)
		require.NoError(t, err)
		if client != nil {
			_ = client.Close()
		}
	default:
		_, err := objectstorage.NewMinioClient(t.Context(), osCfg)
		require.NoError(t, err)
	}
}

func hasConfiguredEndpoint(c *objectstorage.Config) bool {
	if c.Address != "" {
		return true
	}
	switch c.CloudProvider {
	case objectstorage.CloudProviderGCPNative:
		return true
	case objectstorage.CloudProviderAzure:
		return !c.UseIAM && os.Getenv("AZURE_STORAGE_CONNECTION_STRING") != ""
	}
	switch objectstorage.ResolveCloudProvider(c) {
	case objectstorage.CloudProviderGCP:
		return true
	case objectstorage.CloudProviderAliyun:
		return c.UseIAM
	case objectstorage.CloudProviderTencent, objectstorage.CloudProviderHuawei:
		return c.Region != ""
	default:
		return false
	}
}

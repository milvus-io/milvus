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
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
)

func TestEnsureTestBucket_SkipsNoOpConfigs(t *testing.T) {
	t.Setenv("AZURE_STORAGE_CONNECTION_STRING", "")

	cases := []struct {
		name string
		cfg  *indexpb.StorageConfig
	}{
		{
			name: "nil config",
			cfg:  nil,
		},
		{
			name: "local storage",
			cfg: &indexpb.StorageConfig{
				StorageType: "local",
				BucketName:  "a-bucket",
				Address:     "127.0.0.1:1",
			},
		},
		{
			name: "empty bucket name",
			cfg: &indexpb.StorageConfig{
				StorageType: "remote",
				Address:     "127.0.0.1:1",
			},
		},
		{
			name: "aws iam without address",
			cfg: &indexpb.StorageConfig{
				StorageType:   "remote",
				CloudProvider: objectstorage.CloudProviderAWS,
				UseIAM:        true,
				BucketName:    "a-bucket",
			},
		},
		{
			name: "default s3 without address",
			cfg: &indexpb.StorageConfig{
				StorageType: "remote",
				BucketName:  "a-bucket",
			},
		},
		{
			name: "aliyun static creds without address",
			cfg: &indexpb.StorageConfig{
				StorageType:   "remote",
				CloudProvider: objectstorage.CloudProviderAliyun,
				BucketName:    "a-bucket",
			},
		},
		{
			name: "azure without address or connection string",
			cfg: &indexpb.StorageConfig{
				StorageType:   "remote",
				CloudProvider: objectstorage.CloudProviderAzure,
				BucketName:    "a-bucket",
			},
		},
		{
			name: "tencent without address or region",
			cfg: &indexpb.StorageConfig{
				StorageType:   "remote",
				CloudProvider: objectstorage.CloudProviderTencent,
				BucketName:    "a-bucket",
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			EnsureTestBucket(t, tc.cfg)
		})
	}
}

func TestHasConfiguredEndpoint(t *testing.T) {
	t.Setenv("AZURE_STORAGE_CONNECTION_STRING", "")

	require.True(t, hasConfiguredEndpoint(&objectstorage.Config{Address: "localhost:9000"}))
	require.True(t, hasConfiguredEndpoint(&objectstorage.Config{CloudProvider: objectstorage.CloudProviderGCPNative}))
	require.True(t, hasConfiguredEndpoint(&objectstorage.Config{CloudProvider: objectstorage.CloudProviderGCP}))
	require.True(t, hasConfiguredEndpoint(&objectstorage.Config{CloudProvider: objectstorage.CloudProviderAliyun, UseIAM: true}))
	require.False(t, hasConfiguredEndpoint(&objectstorage.Config{CloudProvider: objectstorage.CloudProviderAliyun, UseIAM: false}))
	require.True(t, hasConfiguredEndpoint(&objectstorage.Config{CloudProvider: objectstorage.CloudProviderTencent, Region: "ap-beijing"}))
	require.False(t, hasConfiguredEndpoint(&objectstorage.Config{CloudProvider: objectstorage.CloudProviderTencent}))
	require.True(t, hasConfiguredEndpoint(&objectstorage.Config{CloudProvider: objectstorage.CloudProviderHuawei, Region: "cn-east-3"}))
	require.False(t, hasConfiguredEndpoint(&objectstorage.Config{CloudProvider: objectstorage.CloudProviderHuawei}))
	require.False(t, hasConfiguredEndpoint(&objectstorage.Config{CloudProvider: objectstorage.CloudProviderAWS, UseIAM: true}))
	require.False(t, hasConfiguredEndpoint(&objectstorage.Config{CloudProvider: objectstorage.CloudProviderAzure}))

	t.Setenv("AZURE_STORAGE_CONNECTION_STRING", "DefaultEndpointsProtocol=http;AccountName=dev;AccountKey=abc;BlobEndpoint=http://127.0.0.1:10000/dev;")
	require.True(t, hasConfiguredEndpoint(&objectstorage.Config{CloudProvider: objectstorage.CloudProviderAzure, UseIAM: false}))
	require.False(t, hasConfiguredEndpoint(&objectstorage.Config{CloudProvider: objectstorage.CloudProviderAzure, UseIAM: true}))
}

func TestEnsureTestBucket_S3CreatesMissingBucket(t *testing.T) {
	origRetries := objectstorage.CheckBucketRetryAttempts
	objectstorage.CheckBucketRetryAttempts = 2
	t.Cleanup(func() { objectstorage.CheckBucketRetryAttempts = origRetries })

	var created atomic.Bool
	var putCount atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		bucketPath := strings.TrimRight(r.URL.Path, "/") == "/a-bucket"
		switch {
		case r.Method == http.MethodGet && bucketPath && r.URL.Query().Has("location"):
			w.Header().Set("Content-Type", "application/xml")
			_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><LocationConstraint>us-east-1</LocationConstraint>`))
		case r.Method == http.MethodHead && bucketPath:
			if !created.Load() {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodPut && bucketPath:
			putCount.Add(1)
			created.Store(true)
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	cfg := &indexpb.StorageConfig{
		StorageType:     "remote",
		CloudProvider:   objectstorage.CloudProviderAWS,
		Address:         strings.TrimPrefix(srv.URL, "http://"),
		BucketName:      "a-bucket",
		AccessKeyID:     "minioadmin",
		SecretAccessKey: "minioadmin",
		Region:          "us-east-1",
	}

	EnsureTestBucket(t, cfg)
	require.True(t, created.Load())
	require.EqualValues(t, 1, putCount.Load())

	// Second call is idempotent and does not recreate the bucket.
	EnsureTestBucket(t, cfg)
	require.EqualValues(t, 1, putCount.Load())
}

func TestEnsureTestBucket_AzureCreatesMissingContainer(t *testing.T) {
	origRetries := objectstorage.CheckBucketRetryAttempts
	objectstorage.CheckBucketRetryAttempts = 2
	t.Cleanup(func() { objectstorage.CheckBucketRetryAttempts = origRetries })

	var created atomic.Bool
	var putCount atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/devstoreaccount1/a-bucket" && r.URL.Query().Get("restype") == "container" {
			switch r.Method {
			case http.MethodGet:
				if !created.Load() {
					w.Header().Set("x-ms-error-code", "ContainerNotFound")
					w.WriteHeader(http.StatusNotFound)
					return
				}
				w.WriteHeader(http.StatusOK)
				return
			case http.MethodPut:
				putCount.Add(1)
				created.Store(true)
				w.WriteHeader(http.StatusCreated)
				return
			}
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	accountKey := base64.StdEncoding.EncodeToString([]byte("test-account-key-bytes"))
	t.Setenv("AZURE_STORAGE_CONNECTION_STRING", fmt.Sprintf(
		"DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=%s;BlobEndpoint=%s/devstoreaccount1;",
		accountKey,
		srv.URL,
	))

	cfg := &indexpb.StorageConfig{
		StorageType:   "remote",
		CloudProvider: objectstorage.CloudProviderAzure,
		BucketName:    "a-bucket",
	}

	EnsureTestBucket(t, cfg)
	require.True(t, created.Load())
	require.EqualValues(t, 1, putCount.Load())

	// Second call sees existing container and does not recreate it.
	EnsureTestBucket(t, cfg)
	require.EqualValues(t, 1, putCount.Load())
}

func TestEnsureTestBucket_GCPNativeCreatesMissingBucket(t *testing.T) {
	origRetries := objectstorage.CheckBucketRetryAttempts
	objectstorage.CheckBucketRetryAttempts = 2
	t.Cleanup(func() { objectstorage.CheckBucketRetryAttempts = origRetries })

	var created atomic.Bool
	var createCount atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/token":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"access_token":"fake-token","token_type":"Bearer","expires_in":3600}`))
		case r.Method == http.MethodGet && r.URL.Path == "/storage/v1/b/a-bucket":
			if !created.Load() {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte(`{"error":{"code":404,"message":"The specified bucket does not exist."}}`))
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"name":"a-bucket"}`))
		case r.Method == http.MethodPost && r.URL.Path == "/storage/v1/b":
			createCount.Add(1)
			created.Store(true)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"name":"a-bucket"}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	pkcs8, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)
	privateKeyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: pkcs8})

	credJSON, err := json.Marshal(map[string]string{
		"type":         "service_account",
		"project_id":   "test-project",
		"private_key":  string(privateKeyPEM),
		"client_email": "test@test-project.iam.gserviceaccount.com",
		"token_uri":    srv.URL + "/token",
	})
	require.NoError(t, err)

	cfg := &indexpb.StorageConfig{
		StorageType:       "remote",
		CloudProvider:     objectstorage.CloudProviderGCPNative,
		Address:           strings.TrimPrefix(srv.URL, "http://"),
		BucketName:        "a-bucket",
		GcpCredentialJSON: string(credJSON),
	}

	EnsureTestBucket(t, cfg)
	require.True(t, created.Load())
	require.EqualValues(t, 1, createCount.Load())

	// Second call sees existing bucket and does not recreate it.
	EnsureTestBucket(t, cfg)
	require.EqualValues(t, 1, createCount.Load())
}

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

package packed

import (
	"fmt"
	"strconv"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/externalspec"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// External Tables support object storage only: a non-empty storage_type other
// than "remote" fails at admission and again when a reader is built.
func TestExternalSpecRejectsNonRemoteStorageType(t *testing.T) {
	config := manifestTestStorageConfig(t)
	const source = "s3://bucket/data/part-0.parquet"
	for _, storageType := range []string{"local", "LOCAL", "minio"} {
		t.Run(storageType, func(t *testing.T) {
			spec := fmt.Sprintf(`{"format":"parquet","extfs":{"storage_type":%q,"cloud_provider":"aws","region":"us-east-1","access_key_id":"ak","access_key_value":"sk"}}`, storageType)
			err := externalspec.ValidateSourceAndSpec(source, spec)
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			require.ErrorContains(t, err, `extfs.storage_type must be "remote"`)
			extfs := ExternalSpecContext{CollectionID: 77, Source: source, Spec: spec}
			for name, read := range map[string]func(*indexpb.StorageConfig, string, ExternalSpecContext) ([]byte, error){
				"source":   readExternalSourceFile,
				"resolved": ReadFileWithExternalSpec,
				"probe": func(cfg *indexpb.StorageConfig, file string, source ExternalSpecContext) ([]byte, error) {
					return ReadFileRangeWithExternalSpec(t.Context(), cfg, file, source, 0, 4)
				},
			} {
				data, err := read(config, source, extfs)
				require.ErrorIs(t, err, ErrLoonPermanent, name)
				require.ErrorContains(t, err, `extfs.storage_type must be "remote"`, name)
				require.Empty(t, data, name)
			}
		})
	}

	// An explicit "remote" is the default and stays accepted.
	props, err := MakePropertiesFromStorageConfig(config, nil)
	require.NoError(t, err)
	defer FreeProperties(props)
	require.NoError(t, injectExternalSpecProperties(props, 77, "s3://bucket/data/",
		`{"format":"parquet","extfs":{"storage_type":"remote","cloud_provider":"aws","region":"us-east-1","access_key_id":"ak","access_key_value":"sk"}}`))
	require.Equal(t, "remote", loonPropertyString(props, "extfs.77.storage_type"))
}

// Without a Broker, use_iam, role_arn and gcp_target_service_account read with
// the identity of the process that opens the files. Native injection denies
// them unless common.security.allowExternalTableServerIdentity is true, so a
// persisted spec cannot use that identity either.
func TestInjectExternalSpecPropertiesServerIdentityPolicy(t *testing.T) {
	const broker = "https://broker.example.com/v1/credentials/assume-role"
	paramsWith := func(t *testing.T, allowServerIdentity bool) *paramtable.ComponentParam {
		t.Helper()
		bt := paramtable.NewBaseTable(paramtable.SkipRemote(true), paramtable.SkipEnv(true), paramtable.Files(nil))
		t.Cleanup(bt.Manager().Close)
		require.NoError(t, bt.Save("common.security.allowExternalTableServerIdentity", strconv.FormatBool(allowServerIdentity)))
		params := &paramtable.ComponentParam{}
		params.Init(bt)
		return params
	}
	inject := func(t *testing.T, params *paramtable.ComponentParam, source, spec string) error {
		t.Helper()
		patch := mockey.Mock(paramtable.Get).Return(params).Build()
		defer patch.UnPatch()
		props, err := MakePropertiesFromStorageConfig(&indexpb.StorageConfig{StorageType: "local", RootPath: t.TempDir()}, nil)
		require.NoError(t, err)
		defer FreeProperties(props)
		return injectExternalSpecProperties(props, 42, source, spec)
	}
	serverIdentity := []struct{ source, spec string }{
		{"s3://bucket/data/", `{"format":"parquet","extfs":{"cloud_provider":"aws","region":"us-east-1","use_iam":"true"}}`},
		{"s3://bucket/data/", `{"format":"parquet","extfs":{"cloud_provider":"aws","region":"us-east-1","role_arn":"arn:aws:iam::123456789012:role/reader"}}`},
		{"gs://bucket/data/", `{"format":"parquet","extfs":{"cloud_provider":"gcp","use_iam":"true"}}`},
		{"gs://bucket/data/", `{"format":"parquet","extfs":{"cloud_provider":"gcp","gcp_target_service_account":"reader@project.iam.gserviceaccount.com"}}`},
		{"azure://core.windows.net/container/data/", `{"format":"parquet","extfs":{"cloud_provider":"azure","use_iam":"true","access_key_id":"account"}}`},
	}
	denied, allowed := paramsWith(t, false), paramsWith(t, true)
	for _, tc := range serverIdentity {
		err := inject(t, denied, tc.source, tc.spec)
		require.ErrorIs(t, err, ErrLoonPermanent, tc.spec)
		require.ErrorContains(t, err, "common.security.allowExternalTableServerIdentity", tc.spec)
		require.NoError(t, inject(t, allowed, tc.source, tc.spec), tc.spec)
	}
	// The policy does not affect explicit keys or anonymous access.
	for _, tc := range []struct{ source, spec string }{
		{"s3://bucket/data/", `{"format":"parquet","extfs":{"cloud_provider":"aws","region":"us-east-1","access_key_id":"ak","access_key_value":"sk"}}`},
		{"s3://bucket/data/", `{"format":"parquet","extfs":{"cloud_provider":"aws","region":"us-east-1","anonymous":"true"}}`},
	} {
		require.NoError(t, inject(t, denied, tc.source, tc.spec), tc.spec)
	}
	// With a Broker these fields select the Broker's identity, so only the
	// Broker allowlist applies; this process allows no Broker.
	for _, tc := range []struct{ source, spec string }{
		{"s3://bucket/data/", `{"format":"parquet","extfs":{"cloud_provider":"aws","region":"us-east-1","use_iam":"true","credential_endpoint":"` + broker + `"}}`},
		{"s3://bucket/data/", `{"format":"parquet","extfs":{"cloud_provider":"aws","region":"us-east-1","role_arn":"arn:aws:iam::123456789012:role/reader","credential_endpoint":"` + broker + `"}}`},
		{"gs://bucket/data/", `{"format":"parquet","extfs":{"cloud_provider":"gcp","gcp_target_service_account":"reader@project.iam.gserviceaccount.com","credential_endpoint":"` + broker + `"}}`},
	} {
		err := inject(t, denied, tc.source, tc.spec)
		require.ErrorContains(t, err, "Credential broker endpoint denied by server policy", tc.spec)
		require.NotContains(t, err.Error(), "allowExternalTableServerIdentity", tc.spec)
	}
	// QueryNode and DataNode publish the policy at startup through initcore:
	// segment loading injects specs in native code, not through this package.
	noPackedInit := mockey.Mock(initCredentialBrokerPolicy).Return(nil).Build()
	defer noPackedInit.UnPatch()
	useIAM := serverIdentity[0]
	require.NoError(t, initcore.InitCredentialBrokerPolicy(denied))
	require.ErrorIs(t, inject(t, denied, useIAM.source, useIAM.spec), ErrLoonPermanent)
	require.NoError(t, initcore.InitCredentialBrokerPolicy(allowed))
	require.NoError(t, inject(t, allowed, useIAM.source, useIAM.spec))
}

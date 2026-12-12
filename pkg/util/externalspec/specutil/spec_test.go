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

package specutil

import (
	"encoding/json"
	"fmt"
	"maps"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestParseExternalSpec(t *testing.T) {
	t.Run("empty defaults to parquet", func(t *testing.T) {
		spec, err := ParseExternalSpec("")
		require.NoError(t, err)
		require.Equal(t, FormatParquet, spec.Format)
	})

	t.Run("default format keeps columns", func(t *testing.T) {
		spec, err := ParseExternalSpec(`{"columns":["a","b"]}`)
		require.NoError(t, err)
		require.Equal(t, FormatParquet, spec.Format)
		require.Equal(t, []string{"a", "b"}, spec.Columns)
	})

	t.Run("milvus table accepted", func(t *testing.T) {
		spec, err := ParseExternalSpec(`{"format":"milvus-table"}`)
		require.NoError(t, err)
		require.Equal(t, FormatMilvusTable, spec.Format)
	})

	t.Run("invalid JSON rejected", func(t *testing.T) {
		_, err := ParseExternalSpec("{bad json")
		require.ErrorContains(t, err, "invalid external spec JSON")
	})

	t.Run("unsupported format rejected", func(t *testing.T) {
		_, err := ParseExternalSpec(`{"format":"csv"}`)
		require.ErrorContains(t, err, "unsupported format")
	})

	t.Run("unknown extfs key rejected", func(t *testing.T) {
		_, err := ParseExternalSpec(`{"format":"parquet","extfs":{"unknown":"value"}}`)
		require.ErrorContains(t, err, `extfs key "unknown" is not allowed`)
	})

	t.Run("boolean extfs value validated", func(t *testing.T) {
		_, err := ParseExternalSpec(`{"format":"parquet","extfs":{"use_iam":"yes"}}`)
		require.ErrorContains(t, err, `extfs key "use_iam" must be "true" or "false"`)

		spec, err := ParseExternalSpec(`{"format":"parquet","extfs":{"use_iam":"true"}}`)
		require.NoError(t, err)
		require.Equal(t, "true", spec.Extfs[ExtfsKeyUseIAM])
	})

	t.Run("Azure credential broker keys accepted", func(t *testing.T) {
		spec, err := ParseExternalSpec(`{
			"format":"parquet",
			"extfs":{
				"azure_client_id":"client",
				"azure_tenant_id":"tenant",
				"azure_credential_endpoint":"https://broker.example.com/v1/credentials/assume-role"
			}
		}`)
		require.NoError(t, err)
		require.Equal(t, "client", spec.Extfs[ExtfsKeyAzureClientID])
		require.Equal(t, "tenant", spec.Extfs[ExtfsKeyAzureTenantID])
		require.Equal(t, "https://broker.example.com/v1/credentials/assume-role",
			spec.Extfs[ExtfsKeyAzureCredentialEndpoint])
	})

	t.Run("table snapshot id accepts string and number", func(t *testing.T) {
		for _, format := range []string{FormatIcebergTable, FormatPaimonTable} {
			spec, err := ParseExternalSpec(fmt.Sprintf(`{"format":%q,"snapshot_id":"5320540205222981137"}`, format))
			require.NoError(t, err)
			require.NotNil(t, spec.SnapshotID)
			require.Equal(t, int64(5320540205222981137), *spec.SnapshotID)

			spec, err = ParseExternalSpec(fmt.Sprintf(`{"format":%q,"snapshot_id":5320540205222981137}`, format))
			require.NoError(t, err)
			require.NotNil(t, spec.SnapshotID)
			require.Equal(t, int64(5320540205222981137), *spec.SnapshotID)
		}
	})

	t.Run("paimon table with optional snapshot id", func(t *testing.T) {
		spec, err := ParseExternalSpec(`{"format":"paimon-table"}`)
		require.NoError(t, err)
		require.Equal(t, FormatPaimonTable, spec.Format)
		require.Nil(t, spec.SnapshotID)
		require.Equal(t, "auto", spec.ScanMode)

		spec, err = ParseExternalSpec(`{"format":"paimon-table","snapshot_id":7}`)
		require.NoError(t, err)
		require.NotNil(t, spec.SnapshotID)
		require.Equal(t, int64(7), *spec.SnapshotID)
	})

	t.Run("paimon scan mode", func(t *testing.T) {
		for _, mode := range []string{"auto", "direct-file", "data-split"} {
			spec, err := ParseExternalSpec(fmt.Sprintf(`{"format":"paimon-table","scan_mode":%q}`, mode))
			require.NoError(t, err)
			require.Equal(t, mode, spec.ScanMode)
		}
		_, err := ParseExternalSpec(`{"format":"paimon-table","scan_mode":"native"}`)
		require.ErrorContains(t, err, "unsupported Paimon scan_mode")
		_, err = ParseExternalSpec(`{"format":"iceberg-table","scan_mode":"auto"}`)
		require.ErrorContains(t, err, "only supported")
	})

	t.Run("paimon scan mode defaults", func(t *testing.T) {
		for _, value := range []string{`""`, "null"} {
			spec, err := ParseExternalSpec(fmt.Sprintf(`{"format":"paimon-table","scan_mode":%s}`, value))
			require.NoError(t, err)
			require.Equal(t, "auto", spec.ScanMode)
		}
		for _, value := range []string{"true", "1", "{}", "[]"} {
			_, err := ParseExternalSpec(fmt.Sprintf(`{"format":"paimon-table","scan_mode":%s}`, value))
			require.Error(t, err)
		}
	})

	t.Run("invalid snapshot id rejected", func(t *testing.T) {
		for _, format := range []string{FormatIcebergTable, FormatPaimonTable} {
			_, err := ParseExternalSpec(fmt.Sprintf(`{"format":%q,"snapshot_id":"abc"}`, format))
			require.ErrorContains(t, err, "invalid external spec JSON")
		}
	})

	t.Run("legacy key spelling accepted", func(t *testing.T) {
		for format := range supportedFormats {
			t.Run(format, func(t *testing.T) {
				for _, field := range []string{
					`"SNAPSHOT_ID":1`, `"Snapshot_Id":"1"`,
					`"ſnapshot_id":1`,
					`"COLUMNS":["pk"]`,
					`"EXTFS":{"anonymous":"true"}`,
				} {
					_, err := ParseExternalSpec(fmt.Sprintf(`{"format":%q,%s}`, format, field))
					require.NoError(t, err, field)
				}
				spec, err := ParseExternalSpec(fmt.Sprintf(`{"FORMAT":%q}`, format))
				require.NoError(t, err)
				require.Equal(t, format, spec.Format)
				_, err = ParseExternalSpec(fmt.Sprintf(`{"format":%q,"CUSTOM_OPTION":"unchanged"}`, format))
				require.NoError(t, err)
			})
		}
	})

	t.Run("two spellings of one key rejected", func(t *testing.T) {
		for format := range supportedFormats {
			t.Run(format, func(t *testing.T) {
				for _, field := range []string{
					`"FORMAT":"paimon-table"`,
					`"snapshot_id":1,"SNAPSHOT_ID":2`,
				} {
					_, err := ParseExternalSpec(fmt.Sprintf(`{"format":%q,%s}`, format, field))
					require.ErrorIs(t, err, merr.ErrParameterInvalid, field)
					require.ErrorContains(t, err, "differ only in case", field)
				}
			})
		}
	})
}

// collidingKeySpecs set one key more than once. Each would pass the other
// ParseExternalSpec checks if the second of the two keys were removed. The
// first ten are the inputs that TestNormalizeExternalSpec merged before
// collisions were rejected.
var collidingKeySpecs = []struct {
	name, spec, wantErr string
}{
	{"format then FORMAT", `{"format":"parquet","FORMAT":"vortex"}`, `external spec keys "format" and "FORMAT" differ only in case`},
	{"FORMAT then format", `{"FORMAT":"vortex","format":"parquet"}`, `external spec keys "FORMAT" and "format" differ only in case`},
	{"repeated format", `{"format":"vortex","format":"parquet"}`, `external spec key "format" appears more than once`},
	{"format then FORMAT null", `{"format":"vortex","FORMAT":null}`, `external spec keys "format" and "FORMAT" differ only in case`},
	{"snapshot_id then SNAPSHOT_ID null", `{"snapshot_id":7,"SNAPSHOT_ID":null}`, `external spec keys "snapshot_id" and "SNAPSHOT_ID" differ only in case`},
	{"extfs then EXTFS", `{"extfs":{"region":"us-east-1"},"EXTFS":{"use_ssl":"true"}}`, `external spec keys "extfs" and "EXTFS" differ only in case`},
	{"extfs then EXTFS null", `{"extfs":{"region":"us-east-1"},"EXTFS":null}`, `external spec keys "extfs" and "EXTFS" differ only in case`},
	{"columns then COLUMNS", `{"columns":["a"],"COLUMNS":["b"]}`, `external spec keys "columns" and "COLUMNS" differ only in case`},
	{"columns then COLUMNS null", `{"columns":["a"],"COLUMNS":null}`, `external spec keys "columns" and "COLUMNS" differ only in case`},
	{"SCAN_MODE then scan_mode", `{"Format":"paimon-table","SCAN_MODE":"data-split","scan_mode":"direct-file"}`, `external spec keys "SCAN_MODE" and "scan_mode" differ only in case`},
	{"Extfs then extfs", `{"Extfs":{"use_ssl":"true"},"extfs":{"region":"us-east-1"}}`, `external spec keys "Extfs" and "extfs" differ only in case`},
	{"EXTFS then Extfs", `{"EXTFS":{"region":"us-east-1"},"Extfs":{"use_ssl":"true"}}`, `external spec keys "EXTFS" and "Extfs" differ only in case`},
	{"extfs null then Extfs", `{"extfs":null,"Extfs":{"use_ssl":"true"}}`, `external spec keys "extfs" and "Extfs" differ only in case`},
	{"Format then format", `{"Format":"vortex","format":"parquet"}`, `external spec keys "Format" and "format" differ only in case`},
	{"scan_mode then Unicode fold", `{"format":"paimon-table","scan_mode":"direct-file","ſcan_mode":"data-split"}`, `external spec keys "scan_mode" and "ſcan_mode" differ only in case`},
	{"cloud_extra then Cloud_Extra", `{"cloud_extra":{"volume_id":"v"},"Cloud_Extra":{"volume_id":"w"}}`, `external spec keys "cloud_extra" and "Cloud_Extra" differ only in case`},
	{"repeated extfs", `{"extfs":{"region":"us-east-1"},"extfs":{"use_ssl":"true"}}`, `external spec key "extfs" appears more than once`},
	{"repeated extfs via escape", `{"extfs":{"region":"us-east-1"},"\u0065xtfs":null}`, `external spec key "extfs" appears more than once`},
	{"repeated unknown key", `{"custom":1,"custom":2}`, `external spec key "custom" appears more than once`},
	{"repeated extfs key", `{"extfs":{"region":"us-east-1","region":"eu-west-1"}}`, `extfs key "region" appears more than once`},
	{"extfs keys region then Region", `{"extfs":{"region":"us-east-1","Region":"eu-west-1"}}`, `extfs keys "region" and "Region" differ only in case`},
	{"extfs keys in a lone EXTFS", `{"EXTFS":{"use_iam":"true","USE_IAM":"false"}}`, `extfs keys "use_iam" and "USE_IAM" differ only in case`},
	{
		// A layer in front of Milvus that replaces only the exact "extfs" key
		// leaves the caller's "Extfs" in place; encoding/json would merge its
		// keys into extfs.
		"caller Extfs beside replaced extfs",
		`{"Extfs":{"gcp_target_service_account":"other@project.iam.gserviceaccount.com"},"cloud_extra":{"volume_id":"v"},"extfs":{"cloud_provider":"gcp","use_iam":"true"}}`,
		`external spec keys "Extfs" and "extfs" differ only in case`,
	},
}

func TestParseExternalSpecRejectsCollidingKeys(t *testing.T) {
	for _, tc := range collidingKeySpecs {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseExternalSpec(tc.spec)
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			require.ErrorContains(t, err, tc.wantErr)
			err = ValidateExternalSpecKeys(tc.spec)
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}

func TestValidateExternalSpecKeysAcceptsOneSpellingPerKey(t *testing.T) {
	for _, spec := range []string{
		"", "null", "{}",
		`{"format":"paimon-table","columns":["a"],"snapshot_id":"7","scan_mode":"data-split","extfs":{"cloud_provider":"aws","region":"us-east-1","use_iam":"true"},"cloud_extra":{"volume_id":"v"}}`,
		// A lone other spelling of a known key is folded by encoding/json.
		`{"Format":"paimon-table","COLUMNS":["a"],"Snapshot_Id":7,"ſcan_mode":"data-split","EXTFS":{"region":"us-east-1"},"Cloud_Extra":{}}`,
		`{"format":"parquet","extfs":null}`,
		// encoding/json does not fold unknown keys.
		`{"CUSTOM":1,"custom":2}`,
		// Nested values are not top-level keys.
		`{"cloud_extra":{"Format":"x","format":"y","extfs":{},"Extfs":{}}}`,
		// Other extfs keys are left to the extfs allowlist.
		`{"extfs":{"credential_json":"{}","shell_command":"x"}}`,
	} {
		require.NoError(t, ValidateExternalSpecKeys(spec), spec)
	}
	for _, spec := range []string{"{", `{"format":"parquet"} {}`, " "} {
		require.ErrorIs(t, ValidateExternalSpecKeys(spec), merr.ErrParameterInvalid, spec)
	}
}

func TestCanonicalSpecKey(t *testing.T) {
	for key, want := range map[string]string{
		"format": "format", "Format": "format", "EXTFS": "extfs",
		"ſnapshot_id": "snapshot_id", "Cloud_Extra": "cloud_extra",
		"custom": "custom", "Custom": "Custom",
	} {
		require.Equal(t, want, CanonicalSpecKey(key), key)
	}
}

func TestExternalSpecMarshalJSON(t *testing.T) {
	for _, format := range []string{FormatIcebergTable, FormatPaimonTable} {
		snapshotID := int64(5320540205222981137)
		out, err := json.Marshal(ExternalSpec{
			Format:     format,
			SnapshotID: &snapshotID,
		})
		require.NoError(t, err)
		require.Contains(t, string(out), `"snapshot_id":"5320540205222981137"`)
	}

	out, err := json.Marshal(ExternalSpec{Format: FormatParquet})
	require.NoError(t, err)
	require.NotContains(t, string(out), "snapshot_id")
}

func TestBrokerPolicy(t *testing.T) {
	endpoint := "https://broker.example.com/v1/credentials/assume-role"
	policy, err := NewBrokerPolicy([]string{endpoint, endpoint})
	require.NoError(t, err)
	require.Len(t, policy.Endpoints(), 1)
	for _, tc := range []struct{ raw, normalized string }{
		{"HTTPS://BROKER.example.com:443/v1/credentials/assume-role", endpoint},
		{"http://broker:080/path", "http://broker/path"},
		{"http://[::1]:80/path", "http://[::1]/path"},
		{"https://[2001:db8::1]:8443/path", "https://[2001:db8::1]:8443/path"},
		{"https://broker:8443/a_b/", "https://broker:8443/a_b/"},
		{"https://broker", "https://broker/"},
		{"HTTPS://BROKER:443/path?api-version=1&scope=a%2Fb+x&scope=y", "https://broker/path?api-version=1&scope=a%2Fb+x&scope=y"},
		{"https://broker?", "https://broker/?"},
	} {
		actual, err := NormalizeBrokerEndpoint(tc.raw)
		require.NoError(t, err, tc.raw)
		require.Equal(t, tc.normalized, actual)
	}
	for _, raw := range []string{"", "ftp://broker/path", "https:///path", "https://user:secret@broker/path", "https://broker/path#", "https://broker/path#f", "https://broker:", "https://broker:0/path", "https://broker:65536/path", "https://*.broker/path", "https://broker/%zz", "https://broker/a b", "https://broker:000080/path", "https://[invalid]/path", "https://[gg::1]/path", "https://[::ffff:invalid]/path", "https://[127.0.0.1]/path", "http://2001:db8::1/path", "https://broker!example/path", "https://broker/a%2Fb/", "https://broker/allowed//admin", "https://broker/a/../admin", "https://broker/./admin", "https://broker/a:b"} {
		_, err := NormalizeBrokerEndpoint(raw)
		require.Error(t, err, raw)
		_, err = NewBrokerPolicy([]string{raw})
		require.Error(t, err, raw)
	}
	for _, raw := range []string{endpoint + "/", "http://broker.example.com/v1/credentials/assume-role", "https://broker.example.com.evil/v1/credentials/assume-role", "https://broker.example.com/other"} {
		require.Error(t, policy.Validate(map[string]string{ExtfsKeyCredentialEndpoint: raw}))
	}
	extfs := map[string]string{ExtfsKeyCloudProvider: "azure", ExtfsKeyAzureCredentialEndpoint: endpoint}
	require.NoError(t, policy.Validate(extfs))
	require.NotContains(t, extfs, ExtfsKeyCredentialEndpoint)
	extfs[ExtfsKeyCredentialEndpoint] = "HTTPS://BROKER.example.com:443/v1/credentials/assume-role"
	require.NoError(t, policy.Validate(extfs))
	extfs[ExtfsKeyCredentialEndpoint] = endpoint + "/"
	require.Error(t, policy.Validate(extfs))
	extfs[ExtfsKeyCloudProvider] = "aws"
	require.Error(t, policy.Validate(extfs))
	require.Error(t, policy.Validate(map[string]string{ExtfsKeyCredentialEndpoint: "invalid"}))
	var empty *BrokerPolicy
	require.Empty(t, empty.Endpoints())
	require.NoError(t, empty.Validate(nil))
	require.Error(t, empty.Validate(map[string]string{ExtfsKeyCredentialEndpoint: endpoint}))
	copy := policy.Endpoints()
	copy[0] = "https://other"
	require.NoError(t, policy.Validate(map[string]string{ExtfsKeyCredentialEndpoint: endpoint}))
}

func TestBrokerPolicyServerIdentity(t *testing.T) {
	const endpoint = "https://broker.example.com/v1/credentials/assume-role"
	brokers, err := NewBrokerPolicy([]string{endpoint})
	require.NoError(t, err)
	var unset *BrokerPolicy
	serverIdentity := []map[string]string{
		{ExtfsKeyCloudProvider: "aws", ExtfsKeyUseIAM: "true"},
		{ExtfsKeyCloudProvider: "aws", ExtfsKeyRoleARN: "arn:aws:iam::123456789012:role/reader"},
		{ExtfsKeyCloudProvider: "gcp", ExtfsKeyGCPTargetServiceAccount: "reader@project.iam.gserviceaccount.com"},
		{ExtfsKeyCloudProvider: "gcp", ExtfsKeyUseIAM: "true", ExtfsKeyGCPTargetServiceAccount: "reader@project.iam.gserviceaccount.com"},
		{ExtfsKeyCloudProvider: "azure", ExtfsKeyUseIAM: "true", ExtfsKeyAccessKeyID: "account"},
	}
	for _, extfs := range serverIdentity {
		for _, denied := range []*BrokerPolicy{unset, brokers, brokers.WithServerIdentity(false), unset.WithServerIdentity(false)} {
			require.ErrorIs(t, denied.Validate(extfs), merr.ErrParameterInvalid, extfs)
		}
		require.NoError(t, brokers.WithServerIdentity(true).Validate(extfs), extfs)
		require.NoError(t, unset.WithServerIdentity(true).Validate(extfs), extfs)
		// With a Broker, these fields select the Broker's identity or target.
		viaBroker := map[string]string{ExtfsKeyCredentialEndpoint: endpoint}
		maps.Copy(viaBroker, extfs)
		require.NoError(t, brokers.Validate(viaBroker), viaBroker)
		require.Error(t, unset.WithServerIdentity(true).Validate(viaBroker), viaBroker)
	}
	for _, extfs := range []map[string]string{
		nil,
		{ExtfsKeyCloudProvider: "aws", ExtfsKeyAccessKeyID: "ak", ExtfsKeyAccessKeyValue: "sk"},
		{ExtfsKeyCloudProvider: "aws", ExtfsKeyAnonymous: "true"},
		{ExtfsKeyCloudProvider: "aws", ExtfsKeyUseIAM: "false", ExtfsKeyAccessKeyID: "ak", ExtfsKeyAccessKeyValue: "sk"},
	} {
		require.NoError(t, unset.Validate(extfs), extfs)
	}
	require.False(t, unset.AllowsServerIdentity())
	require.False(t, brokers.AllowsServerIdentity())
	allowed := brokers.WithServerIdentity(true)
	require.True(t, allowed.AllowsServerIdentity())
	require.Equal(t, brokers.Endpoints(), allowed.Endpoints())
	require.False(t, brokers.AllowsServerIdentity(), "WithServerIdentity must not change the receiver")
}

func TestBrokerQuerySyntaxAndExactIdentity(t *testing.T) {
	const endpoint = "https://broker/token?scope=a,b&next=https://nested/token?x=1&scope=a%2Fb+x&scope=a%2fb&json=%5B1%5D&punct=!$'()*+,-._~;=:@/?%25"
	policy, err := NewBrokerPolicy([]string{endpoint})
	require.NoError(t, err)
	normalized, err := NormalizeBrokerEndpoint(endpoint)
	require.NoError(t, err)
	require.Equal(t, endpoint, normalized)
	for _, field := range []string{ExtfsKeyCredentialEndpoint, ExtfsKeyAzureCredentialEndpoint} {
		extfs := map[string]string{ExtfsKeyCloudProvider: "azure", field: endpoint}
		require.NoError(t, policy.Validate(extfs))
		for _, denied := range []string{"https://nested/token?x=1", "https://broker/token?scope=a", endpoint + "&extra=1"} {
			extfs[field] = denied
			require.Error(t, policy.Validate(extfs), denied)
		}
	}
	for _, query := range []string{"x=%", "x=%2", "x=%zz", "x=%0g", "q=[1]", "q={1}", "q=|", "q=^", "q=`", "q=\""} {
		endpoint := "https://broker/token?" + query
		_, err := NormalizeBrokerEndpoint(endpoint)
		require.Error(t, err, query)
		_, err = NewBrokerPolicy([]string{endpoint})
		require.Error(t, err, query)
	}
}

func TestDeltaLakeSnapshotSelection(t *testing.T) {
	for _, test := range []struct {
		selector string
		want     int64
	}{
		{"-1", -1},
		{"0", 0},
		{"42", 42},
		{`"0"`, 0},
		{`"9223372036854775807"`, 9223372036854775807},
	} {
		raw := `{"format":"deltalake-table","snapshot_id":` + test.selector + `}`
		spec, err := ParseExternalSpec(raw)
		require.NoError(t, err)
		require.NotNil(t, spec.SnapshotID, test.selector)
		require.Equal(t, test.want, *spec.SnapshotID, test.selector)
		normalized, err := NormalizeExternalSpec(raw)
		require.NoError(t, err)
		roundTrip, err := ParseExternalSpec(normalized)
		require.NoError(t, err)
		require.Equal(t, spec, roundTrip)
	}
	for _, selector := range []string{"1.5", "9223372036854775808", `"1garbage"`, "true", "{}"} {
		_, err := ParseExternalSpec(`{"format":"deltalake-table","snapshot_id":` + selector + `}`)
		require.Error(t, err, selector)
	}
	for _, raw := range []string{`{"format":"deltalake-table"}`, `{"format":"deltalake-table","snapshot_id":null}`} {
		spec, err := ParseExternalSpec(raw)
		require.NoError(t, err)
		require.Nil(t, spec.SnapshotID)
	}
}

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

//go:build milvus_fips

package fips

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime/debug"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRequireGoFIPS(t *testing.T) {
	require.ErrorContains(t, requireGoFIPS(nil, true), "GOFIPS140")
	require.ErrorContains(t, requireGoFIPS(&debug.BuildInfo{}, true), "GOFIPS140")
	for _, snapshot := range []string{"latest", "v1.26.0", "v1.0.0", "v1.0.0-other"} {
		t.Run(snapshot, func(t *testing.T) {
			info := &debug.BuildInfo{Settings: []debug.BuildSetting{{Key: "GOFIPS140", Value: snapshot}}}
			require.ErrorContains(t, requireGoFIPS(info, true), "GOFIPS140")
		})
	}

	info := &debug.BuildInfo{Settings: []debug.BuildSetting{{Key: "GOFIPS140", Value: certifiedGoSnapshot}}}
	require.ErrorContains(t, requireGoFIPS(info, false), "mode is off")
	require.NoError(t, requireGoFIPS(info, true))
}

// The child reports whether it runs again with the Milvus config and its arguments.
func TestReexecWithConfig(t *testing.T) {
	const testEnv = "MILVUS_TEST_REEXEC"
	if os.Getenv(testEnv) != "" {
		if os.Getenv(opensslConfigEnv) == opensslConfigPath {
			fmt.Printf("restarted with %d args\n", len(os.Args))
			return
		}
		require.NoError(t, ReexecWithConfig())
		fmt.Println("not restarted")
		return
	}
	cmd := exec.Command(os.Args[0], "-test.run=^"+t.Name()+"$") // #nosec G204 G702 -- Re-exec this test in a fresh process.
	cmd.Env = append(os.Environ(), testEnv+"=1", opensslConfigEnv+"=/dev/null")
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "%s", out)
	expected := "restarted with 2 args\n"
	if requiredProviderVersion == "" {
		expected = "not restarted\n"
	}
	require.Contains(t, string(out), expected)
}

// The provider set and default properties belong to the process-wide OpenSSL context.
// Each negative case must run before any other OpenSSL initialization in its process.
func TestOpenSSLFIPSWithInstalledConfig(t *testing.T) {
	const testConfigEnv = "MILVUS_TEST_OPENSSL_POLICY_CONFIG"
	if configPath := os.Getenv(testConfigEnv); configPath != "" {
		code, _ := enableOpenSSLFIPS(configPath)
		fmt.Printf("OpenSSL startup result=%d\n", code)
		return
	}

	name := t.Name()
	check := func(t *testing.T, configPath string, expected int, env ...string) {
		t.Helper()
		cmd := exec.Command(os.Args[0], "-test.run=^"+name+"$") // #nosec G204 G702 -- Re-exec this test in a fresh process.
		cmd.Env = append(os.Environ(), testConfigEnv+"="+configPath)
		cmd.Env = append(cmd.Env, env...)
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, "%s", out)
		require.Contains(t, string(out), fmt.Sprintf("OpenSSL startup result=%d\n", expected))
	}

	if requiredProviderVersion == "" {
		t.Run("system configuration", func(t *testing.T) {
			// Exercise rejection before the Milvus TLS file or any provider is installed.
			systemConfig := filepath.Join(t.TempDir(), "openssl.cnf")
			env := "OPENSSL_CONF=" + systemConfig
			check(t, opensslConfigPath, opensslConfigError, env)
			require.NoError(t, os.WriteFile(systemConfig, []byte("# No FIPS properties\n"), 0o600))
			check(t, opensslConfigPath, 0, env)
		})
	}

	t.Run("installed provider", func(t *testing.T) {
		_, err := os.Stat(opensslConfigPath)
		if os.IsNotExist(err) {
			t.Skip("Milvus OpenSSL configuration is not installed")
		}
		require.NoError(t, err)
		require.True(t, MaybeEnableOpenSSLFIPS())
		require.NotEmpty(t, opensslFIPSVersion())
		for _, override := range []string{"CipherString = DEFAULT:@SECLEVEL=2", "Groups = X25519", "Curves = X25519:P-256"} {
			t.Run(override, func(t *testing.T) {
				path := filepath.Join(t.TempDir(), "tls.cnf")
				config := ".include " + opensslConfigPath + "\n[system_default_sect]\n" + override + "\n"
				require.NoError(t, os.WriteFile(path, []byte(config), 0o600))
				check(t, path, opensslTLSError)
			})
		}
		if requiredProviderVersion == "" {
			// Vendor configuration section names are distribution-specific.
			policy := filepath.Join(t.TempDir(), "openssl-tls.cnf")
			check(t, policy, opensslTLSError)
			require.NoError(t, os.WriteFile(policy, nil, 0o600))
			check(t, policy, opensslTLSError)
			return
		}
		require.Equal(t, requiredProviderVersion, opensslFIPSVersion())
		for _, setting := range []string{"security-checks", "tls1-prf-ems-check", "drbg-no-trunc-md"} {
			t.Run(setting, func(t *testing.T) {
				configPath := filepath.Join(t.TempDir(), "openssl.cnf")
				config := ".include " + opensslConfigPath + "\n[fips_sect]\n" + setting + " = 0\n"
				require.NoError(t, os.WriteFile(configPath, []byte(config), 0o600))
				check(t, configPath, opensslPolicyDisabled)
			})
		}
		t.Run("extra provider", func(t *testing.T) {
			configPath := filepath.Join(t.TempDir(), "openssl.cnf")
			config := ".include " + opensslConfigPath + "\n[provider_sect]\ndefault = default_sect\n[default_sect]\nactivate = 1\n"
			require.NoError(t, os.WriteFile(configPath, []byte(config), 0o600))
			check(t, configPath, opensslProviderError)
		})
	})
}

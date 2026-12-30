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

/*
#cgo LDFLAGS: -lssl -lcrypto
#include <openssl/conf.h>
#include <openssl/core_names.h>
#include <openssl/crypto.h>
#include <openssl/evp.h>
#include <openssl/params.h>
#include <openssl/provider.h>
#include <openssl/rand.h>
#include <openssl/ssl.h>
#include <stdlib.h>
#include <string.h>

#ifdef MILVUS_SYSTEM_OPENSSL
#define MILVUS_OPENSSL_CONFIG "/milvus/configs/ssl/openssl-tls.cnf"
#define MILVUS_REQUIRED_PROVIDER_VERSION ""
#else
#define MILVUS_OPENSSL_CONFIG "/milvus/configs/ssl/openssl-fips.cnf"
#define MILVUS_REQUIRED_PROVIDER_VERSION "3.1.2"
#endif

enum {
	MILVUS_FIPS_CONFIG_ERROR = -1,
	MILVUS_FIPS_RNG_ERROR = -2,
	MILVUS_FIPS_RNG_PROVIDER_ERROR = -3,
	MILVUS_FIPS_PROVIDER_ERROR = -4,
	MILVUS_FIPS_POLICY_DISABLED = -5,
	MILVUS_FIPS_TLS_ERROR = -6
};

// OpenSSL uses base for key encoders/decoders and the validated FIPS provider
// for cryptography. Check the providers active in the running process.
struct activeProviders {
	int base;
	char *version;
	int policyEnabled;
};

static int checkProvider(OSSL_PROVIDER *provider, void *arg) {
	struct activeProviders *active = arg;
	const char *name = OSSL_PROVIDER_get0_name(provider);
	if (strcmp(name, "base") == 0) {
		active->base = 1;
		return 1;
	}
	if (strcmp(name, "fips") != 0)
		return 0;

	// A provider can ignore unknown parameters. Only an explicit 1 passes.
	// Use the parameter names directly for compatibility with OpenSSL 3.0 headers.
	int securityChecks = 0, emsCheck = 0, drbgNoTrunc = 0;
	OSSL_PARAM params[] = {
		OSSL_PARAM_construct_utf8_ptr(OSSL_PROV_PARAM_VERSION, &active->version, 0),
		OSSL_PARAM_construct_int("security-checks", &securityChecks),
		OSSL_PARAM_construct_int("tls1-prf-ems-check", &emsCheck),
		OSSL_PARAM_construct_int("drbg-no-trunc-md", &drbgNoTrunc),
		OSSL_PARAM_construct_end()
	};
	if (!OSSL_PROVIDER_get_params(provider, params) || !active->version || !*active->version)
		return 0;
	if (*MILVUS_REQUIRED_PROVIDER_VERSION &&
	    strcmp(active->version, MILVUS_REQUIRED_PROVIDER_VERSION) != 0)
		return 0;
	active->policyEnabled = securityChecks == 1 && emsCheck == 1 && drbgNoTrunc == 1;
	return 1;
}

static int randUsesFIPSProvider(EVP_RAND_CTX *ctx) {
	EVP_RAND *rand = ctx != NULL ? EVP_RAND_CTX_get0_rand(ctx) : NULL;
	const OSSL_PROVIDER *provider = rand != NULL ? EVP_RAND_get0_provider(rand) : NULL;
	return provider != NULL && strcmp(OSSL_PROVIDER_get0_name(provider), "fips") == 0;
}

// Read the policy from the same config object OpenSSL applies. OpenSSL 3.0
// has no getter for the configured local groups on an unconnected SSL_CTX.
static int loadMilvusConfig(OSSL_LIB_CTX *libctx, const char *path) {
	CONF *conf = NCONF_new_ex(libctx, NULL);
	int result = MILVUS_FIPS_CONFIG_ERROR;
	if (!conf || NCONF_load(conf, path, NULL) <= 0)
		goto done;
	const char *init = NCONF_get_string(conf, NULL, "openssl_conf");
	const char *ssl = init ? NCONF_get_string(conf, init, "ssl_conf") : NULL;
	const char *section = ssl ? NCONF_get_string(conf, ssl, "system_default") : NULL;
	// SSL_CONF accepts aliases (e.g. Curves) and case variants that can
	// override Groups. Only accept the three directives in the shipped profile.
	result = MILVUS_FIPS_TLS_ERROR;
	const STACK_OF(CONF_VALUE) *policy = section ? NCONF_get_section(conf, section) : NULL;
	if (!policy || sk_CONF_VALUE_num(policy) != 3)
		goto done;
	for (int i = 0; i < sk_CONF_VALUE_num(policy); i++) {
		const CONF_VALUE *cmd = sk_CONF_VALUE_value(policy, i);
		if (strcmp(cmd->name, "MinProtocol") == 0 || strcmp(cmd->name, "CipherString") == 0)
			continue;
		if (strcmp(cmd->name, "Groups") != 0 || strcmp(cmd->value, "P-256:P-384:P-521") != 0)
			goto done;
	}
	result = CONF_modules_load(conf, NULL, 0) > 0 ? 1 : MILVUS_FIPS_CONFIG_ERROR;
done:
	NCONF_free(conf);
	return result;
}

// Inspect a fresh context with the defaults native clients will actually use.
static int validTLSDefaults(SSL_CTX *ctx, int minProtocol, int securityLevel) {
	if (!ctx || SSL_CTX_get_min_proto_version(ctx) < minProtocol ||
	    SSL_CTX_get_security_level(ctx) < securityLevel)
		return 0;
	const STACK_OF(SSL_CIPHER) *ciphers = SSL_CTX_get_ciphers(ctx);
	for (int i = 0; i < sk_SSL_CIPHER_num(ciphers); i++) {
		const SSL_CIPHER *cipher = sk_SSL_CIPHER_value(ciphers, i);
		if (strcmp(SSL_CIPHER_get_version(cipher), "TLSv1.3") == 0)
			continue;
		switch (SSL_CIPHER_get_id(cipher)) {
		case TLS1_CK_ECDHE_RSA_WITH_AES_128_GCM_SHA256:
		case TLS1_CK_ECDHE_RSA_WITH_AES_256_GCM_SHA384:
		case TLS1_CK_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256:
		case TLS1_CK_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384:
			break;
		default:
			return 0;
		}
	}
	return sk_SSL_CIPHER_num(ciphers) > 0;
}

static int enableOpenSSLFIPS(const char *configPath, char **version) {
	// Load configuration explicitly, before the first SSL_CTX is created.
	if (!OPENSSL_init_ssl(OPENSSL_INIT_NO_LOAD_CONFIG, NULL))
		return MILVUS_FIPS_CONFIG_ERROR;
	OSSL_LIB_CTX *libctx = OSSL_LIB_CTX_get0_global_default();
	unsigned char buf[1];

	if (libctx == NULL)
		return MILVUS_FIPS_CONFIG_ERROR;
	int minProtocol = TLS1_2_VERSION, securityLevel = 2;
#ifdef MILVUS_SYSTEM_OPENSSL
	// NULL selects OPENSSL_CONF or the distribution's default openssl.cnf.
	// The system owns provider activation, module integrity and fips=yes.
	if (!OSSL_LIB_CTX_load_config(libctx, NULL))
		return MILVUS_FIPS_CONFIG_ERROR;
	if (!EVP_default_properties_is_fips_enabled(libctx))
		return 0;
	// The TLS profile must also meet stricter system minimums.
	SSL_CTX *system = SSL_CTX_new(TLS_method());
	if (!system)
		return MILVUS_FIPS_CONFIG_ERROR;
	if (SSL_CTX_get_min_proto_version(system) > minProtocol)
		minProtocol = SSL_CTX_get_min_proto_version(system);
	if (SSL_CTX_get_security_level(system) > securityLevel)
		securityLevel = SSL_CTX_get_security_level(system);
	SSL_CTX_free(system);
#endif
	int result = loadMilvusConfig(libctx, configPath);
	if (result != 1)
		return *MILVUS_REQUIRED_PROVIDER_VERSION ? result : MILVUS_FIPS_TLS_ERROR;
	if (!EVP_default_properties_is_fips_enabled(libctx))
		return 0;
	struct activeProviders active = {0};
	if (!OSSL_PROVIDER_do_all(libctx, checkProvider, &active) || !active.base || !active.version)
		return MILVUS_FIPS_PROVIDER_ERROR;
	if (!active.policyEnabled)
		return MILVUS_FIPS_POLICY_DISABLED;

	SSL_CTX *probe = SSL_CTX_new(TLS_method());
	int tlsOK = validTLSDefaults(probe, minProtocol, securityLevel);
	SSL_CTX_free(probe);
	if (!tlsOK)
		return MILVUS_FIPS_TLS_ERROR;
	// Properties govern future fetches. An embedding host may already have
	// initialized the shared primary or this thread's child generators.
	if (!randUsesFIPSProvider(RAND_get0_primary(libctx)) ||
	    !randUsesFIPSProvider(RAND_get0_public(libctx)) ||
	    !randUsesFIPSProvider(RAND_get0_private(libctx))) {
		return MILVUS_FIPS_RNG_PROVIDER_ERROR;
	}
	if (RAND_bytes_ex(libctx, buf, sizeof(buf), 0) != 1 ||
	    RAND_priv_bytes_ex(libctx, buf, sizeof(buf), 0) != 1) {
		return MILVUS_FIPS_RNG_ERROR;  // FIPS property set but provider not functional
	}
	*version = active.version; // Owned by the active provider in the global library context.
	return 1;
}
*/
import "C"

import (
	"context"
	"crypto/fips140"
	"os"
	"runtime/debug"
	"sync"
	"syscall"
	"unsafe"

	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Enabled reports whether Milvus was built with MILVUS_FIPS_ENABLED=ON.
const Enabled = true

const (
	opensslConfigEnv        = "OPENSSL_CONF"
	opensslConfigPath       = C.MILVUS_OPENSSL_CONFIG
	requiredProviderVersion = C.MILVUS_REQUIRED_PROVIDER_VERSION
	opensslConfigError      = C.MILVUS_FIPS_CONFIG_ERROR
	opensslPolicyDisabled   = C.MILVUS_FIPS_POLICY_DISABLED
	opensslProviderError    = C.MILVUS_FIPS_PROVIDER_ERROR
	opensslTLSError         = C.MILVUS_FIPS_TLS_ERROR
)

func enableOpenSSLFIPS(configPath string) (int, string) {
	path := C.CString(configPath)
	defer C.free(unsafe.Pointer(path))
	var version *C.char
	code := C.enableOpenSSLFIPS(path, &version)
	return int(code), C.GoString(version)
}

// Cache the version reported by the active provider only after all checks pass.
var opensslFIPSVersion = sync.OnceValue(func() string {
	ctx := context.TODO()
	code, version := enableOpenSSLFIPS(opensslConfigPath)
	switch code {
	case 1:
		mlog.Info(ctx, "OpenSSL FIPS provider enabled", mlog.String("version", version))
		return version
	case 0:
		mlog.Error(ctx, "OpenSSL FIPS config loaded but fips=yes not set in default properties")
	case opensslProviderError:
		mlog.Error(ctx, "FIPS builds require only the base and fips providers with a valid provider version",
			mlog.String("requiredVersion", requiredProviderVersion))
	case opensslPolicyDisabled:
		mlog.Error(ctx, "OpenSSL FIPS provider must report security-checks=1, tls1-prf-ems-check=1 and drbg-no-trunc-md=1")
	case C.MILVUS_FIPS_RNG_PROVIDER_ERROR:
		mlog.Error(ctx, "OpenSSL random generator is unavailable or uses a provider other than fips")
	case C.MILVUS_FIPS_RNG_ERROR:
		mlog.Error(ctx, "OpenSSL FIPS random generation failed")
	case opensslTLSError:
		mlog.Error(ctx, "Milvus TLS policy is missing, invalid, or weaker than the system minimum protocol or security level", mlog.String("path", opensslConfigPath))
	default:
		if requiredProviderVersion == "" {
			mlog.Error(ctx, "Failed to load the system OpenSSL configuration. Check OPENSSL_CONF and the system FIPS provider installation")
		} else {
			mlog.Error(ctx, "Failed to initialize OpenSSL FIPS configuration", mlog.String("path", opensslConfigPath))
		}
	}
	return ""
})

// ReexecWithConfig restarts the process with OPENSSL_CONF set to the Milvus FIPS
// config. The Azure SDK calls curl_global_init from a static constructor, where
// libcurl loads that config and, since 8.23.0, draws random bytes. OpenSSL then
// keeps those random generators, so a config loaded from Go comes too late.
// System OpenSSL needs no restart: its own config already enables FIPS there.
func ReexecWithConfig() error {
	if requiredProviderVersion == "" || os.Getenv(opensslConfigEnv) == opensslConfigPath {
		return nil
	}
	exe, err := os.Executable()
	if err != nil {
		return merr.WrapErrServiceInternalErr(err, "locate the Milvus executable")
	}
	if err := os.Setenv(opensslConfigEnv, opensslConfigPath); err != nil {
		return merr.WrapErrServiceInternalErr(err, "set "+opensslConfigEnv)
	}
	return merr.WrapErrServiceInternalErr(syscall.Exec(exe, os.Args, os.Environ()), "restart Milvus with its OpenSSL FIPS config") // #nosec G204 G702 -- Re-exec this binary.
}

// MaybeEnableOpenSSLFIPS loads OpenSSL's FIPS configuration once for the
// process and reports whether the FIPS provider is in use.
func MaybeEnableOpenSSLFIPS() bool {
	return opensslFIPSVersion() != ""
}

// The certified Go snapshot for CMVP certificate #5247. The public
// fips140.Version() omits the suffix that identifies the exact snapshot.
const certifiedGoSnapshot = "v1.0.0-c2097c7c"

func requireGoFIPS(info *debug.BuildInfo, enabled bool) error {
	var snapshot string
	if info != nil {
		for _, setting := range info.Settings {
			if setting.Key == "GOFIPS140" {
				snapshot = setting.Value
				break
			}
		}
	}
	if snapshot != certifiedGoSnapshot {
		return merr.WrapErrServiceInternalMsg("FIPS build requires Go Cryptographic Module snapshot %q, binary records GOFIPS140=%q", certifiedGoSnapshot, snapshot)
	}
	if !enabled {
		return merr.WrapErrServiceInternalMsg("FIPS build, but Go FIPS 140-3 mode is off; do not set GODEBUG=fips140=off")
	}
	return nil
}

// RequireGoModule checks the Go Cryptographic Module snapshot and mode. It
// needs no configuration, so it can run before the first remote connection.
func RequireGoModule() error {
	info, _ := debug.ReadBuildInfo()
	return requireGoFIPS(info, fips140.Enabled())
}

// Require checks the Go module and mode before enabling the OpenSSL provider.
func Require() error {
	if err := RequireGoModule(); err != nil {
		return err
	}
	if !MaybeEnableOpenSSLFIPS() {
		return merr.WrapErrServiceInternalMsg("FIPS build, but the OpenSSL FIPS provider could not be enabled; see the error logged above")
	}
	return nil
}

// Status describes the FIPS state of the process for the startup banner.
func Status() string {
	return "on (Go Cryptographic Module " + fips140.Version() + ", OpenSSL FIPS provider " + opensslFIPSVersion() + ")"
}

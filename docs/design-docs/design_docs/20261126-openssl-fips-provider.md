# OpenSSL provider and native TLS in FIPS builds

By default, Milvus FIPS builds use the OpenSSL provider covered by
[CMVP certificate #4985](https://csrc.nist.gov/projects/cryptographic-module-validation-program/certificate/4985).
This design carries forward the provider and native TLS work from #55086
for issue #55082, on top of the [Go FIPS build](20261123-fips-go-cryptographic-module.md)
introduced by #55851.

## Build and packaging

Choose the native OpenSSL installation at build time. For FIPS builds this
selection also determines who supplies the provider and its integrity configuration.

| Linux build | Native OpenSSL | FIPS provider | S3 CRT backend |
| --- | --- | --- | --- |
| `make install` | Conan 3.5.10 | Off | Standard s2n |
| `make install MILVUS_FIPS_ENABLED=ON` | Conan 3.5.10 | Bundled 3.1.2 | s2n with private AWS-LC FIPS 4.0.0 |
| `make install WITH_SSL=system` | System 3.x | Off | Standard s2n |
| `make install WITH_SSL=system MILVUS_FIPS_ENABLED=ON` | System 3.x | System provider | Prebuilt s2n with private AWS-LC FIPS |

Both FIPS builds require the Milvus container layout and the same Go FIPS
snapshot. Build external Go plugins with matching toolchains and options.

### Bundled OpenSSL

Run the following command inside a Linux Milvus build environment.

```sh
make install MILVUS_FIPS_ENABLED=ON
```

The build sets the `milvus_fips` Go tag and `GOFIPS140=v1.0.0`.
Image builders that stage their own artifacts can use
`make build-fips-provider MILVUS_FIPS_ENABLED=ON` to generate the provider
and its integrity configuration in `cmake_build/fips_provider/artifacts/`.

The build verifies the OpenSSL 3.1.2 source archive by SHA-256 and builds the
provider separately from Milvus's Conan OpenSSL libraries. It uses the module
build procedure in the
[OpenSSL FIPS Provider Security Policy](https://csrc.nist.gov/CSRC/media/projects/cryptographic-module-validation-program/documents/security-policies/140sp4985.pdf)
and generates and verifies the integrity configuration with the 3.1.2
`fipsinstall -pedantic` command. The installer stages the module and its
configuration together. Runtime images carry them into
`/milvus/lib/ossl-modules/fips.so` and
`/milvus/configs/ssl/fipsmodule-validated.cnf`, respectively. RPM and Debian
packages currently use different layouts and reject this build mode.

The provider pin and the application-facing OpenSSL libraries have separate
version requirements. This build uses the 3.1.2 provider with the OpenSSL
3.5.10 Conan libraries. A later provider upgrade can target the 3.5.9 provider
covered by [CMVP certificate #5586](https://csrc.nist.gov/projects/cryptographic-module-validation-program/certificate/5586).

### System OpenSSL on Linux

Use a fresh build tree with `pkg-config` and the distribution's OpenSSL 3
development package. The build uses the system headers and shared libraries
for cgo and the native dependency graph. Missing dependencies fail the build.

For FIPS builds, also install a compatible s2n with private AWS-LC FIPS on
the build host. Conan looks for the s2n headers in `/usr/include` and the
shared library in `/usr/lib` or `/usr/lib64` by default. To use another
prefix with the same layout, run the following command.

```sh
make install WITH_SSL=system MILVUS_FIPS_ENABLED=ON \
    CONAN_EXTRA="-c:h user.s2n:prebuilt=/opt/s2n-fips"
```

Milvus stages `libs2n.so.1` in `/milvus/lib` for [S3 HTTPS](#s3-https-through-aws-crt)
and skips the bundled OpenSSL provider build. The runtime image must supply
compatible `libssl.so.3` and `libcrypto.so.3`, a validated FIPS provider, and
its matching integrity configuration. Configure the provider using the
distribution's OpenSSL configuration or set `OPENSSL_CONF` to the complete
OpenSSL configuration file. Use `OPENSSL_MODULES` if the distribution requires
a custom module directory. An ordinary OpenSSL installation may lack the
provider or leave FIPS disabled.

The image maintainer is responsible for selecting a validated module and
following its Security Policy for the deployment environment. Milvus reports
the actual provider version at startup. The system build has no bundled
provider to fall back to.

## Startup and TLS

The bundled build loads `openssl-fips.cnf` and requires version 3.1.2.
The milvus binary first sets `OPENSSL_CONF` to that file and restarts itself,
because libcurl draws random bytes in a static constructor, before `main`.
The system `openssl.cnf` and a deployment's own `OPENSSL_CONF` do not apply.
The system build loads the system configuration first and requires it to
enable `fips=yes`. Both use the packaged `/milvus/configs/ssl/openssl-tls.cnf`
for native TLS defaults. The Milvus profile replaces the OpenSSL
`system_default` TLS commands. Startup fails if this would lower the system's
minimum TLS version or security level. Keep the profile's three directives
intact when supplying a custom image.

Before starting service roles, Milvus checks that only the `base` and `fips`
providers are active, and that the provider reports `security-checks=1`,
`tls1-prf-ems-check=1`, and `drbg-no-trunc-md=1`. A missing check fails
startup. Milvus also checks the TLS configuration, the active random
generators, and public and private random generation.

Native TLS connections that inherit OpenSSL's default context policy use
TLS 1.2 or later, OpenSSL security level 2, and the P-256, P-384 and P-521
key exchange groups. TLS 1.2 requires an ECDHE AES-GCM suite with RSA or
ECDSA authentication and a 128-bit or 256-bit AES key. TLS 1.2 peers must
support Extended Master Secret (EMS). A peer that offers
only static RSA, finite-field DHE, or CBC suites cannot negotiate TLS 1.2.
Go TLS continues to follow the Go FIPS module.
Libraries that override the OpenSSL context policy or bring their own TLS
implementation require separate verification.

## S3 HTTPS through AWS CRT

Linux FIPS builds use the published
[`s2n/1.7.13@milvus/fips` recipe](https://github.com/milvus-io/conanfiles/blob/6982772da8a50e475dc78884ed43ed805ce081a8/recipes/s2n/fips/README.md).
By default it embeds AWS-LC FIPS 4.0.0 privately in `libs2n.so.1`, so CRT
can initialize without enabling OpenSSL's default provider. Other native
clients keep using OpenSSL. Ordinary builds keep the original s2n package.

With [system OpenSSL](#system-openssl-on-linux) in FIPS mode, Conan validates
the supplied s2n library. Both FIPS modes check that the staged library
reports FIPS mode and can create a TLS client during `make install`.
The image builder must verify the module and target environment against
the applicable Security Policy.

CRT has its own TLS policy. In particular, the OpenSSL EMS check cannot
enforce EMS on an initial s2n TLS 1.2 handshake. For endpoints supporting
TLS 1.3, set `minio.useSSL: true` and `minio.ssl.tlsMinVersion: "1.3"` to
exclude TLS 1.2. Verify the negotiated algorithms and endpoint policy
separately. Enabling the build flag alone does not enable HTTPS.

## Text analyzers in FIPS builds

With `MILVUS_FIPS_ENABLED=ON`, Tantivy rejects the `grpc` tokenizer before
connecting to an HTTP or HTTPS endpoint, including when reopening an existing
analyzer. Lindera loads an embedded dictionary or prebuilt files under
`function.analyzer.local_resource_path/lindera`. If the dictionary is missing,
analyzer creation returns an error without attempting a download.

## Validation

Verify the module and its matching integrity configuration together.
For system builds, exercise both the default configuration and an explicit
`OPENSSL_CONF`. Verify rejection of missing providers, disabled FIPS properties,
additional providers, and missing or ineffective Milvus TLS settings.
Exercise startup with the 3.1.2 provider, the standard Conan provider, and a
missing integrity configuration. Check native TLS handshakes with TLS 1.3
and P-256, TLS 1.2 and P-384, and an X25519-only peer. Using the same RSA
certificate, verify that TLS 1.2 accepts ECDHE-RSA and rejects static RSA.
Run `bash scripts/test_fips_openssl_build.sh --installed-ciphers` with the
bundled configuration to check the effective TLS 1.2 suite list. The same script
with no arguments tests artifact staging and switching back to an ordinary build.

Certificate applicability depends on the deployed operational environment
and compliance with the module's Security Policy.

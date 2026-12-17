# OpenSSL provider and native TLS in FIPS builds

Milvus FIPS builds use the OpenSSL provider covered by
[CMVP certificate #4985](https://csrc.nist.gov/projects/cryptographic-module-validation-program/certificate/4985).
This design carries forward the provider and native TLS work from #55086
for issue #55082, on top of the [Go FIPS build](20261123-fips-go-cryptographic-module.md)
introduced by #55851.

## Build and packaging

Run the following command inside a Linux Milvus build environment and package
its installed files using the Milvus container layout.

```sh
make install MILVUS_FIPS_ENABLED=ON
```

The build sets the `milvus_fips` Go tag and `GOFIPS140=v1.0.0`.
External Go plugins must match the host's build tags, toolchain, and Go module
snapshot. Image builders that stage their own artifacts can use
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
version requirements. This build uses the 3.1.2 provider with the current
Conan libraries. An upgrade to OpenSSL 3.5 LTS can target the 3.5.9 provider
covered by [CMVP certificate #5586](https://csrc.nist.gov/projects/cryptographic-module-validation-program/certificate/5586).

## Startup and TLS

Milvus loads `openssl-fips.cnf` before starting service roles.
Startup requires `fips=yes`, the OpenSSL `fips` provider at version 3.1.2,
and the `base` provider for encoding and decoding. The running provider must
report `security-checks=1`, `tls1-prf-ems-check=1`, and `drbg-no-trunc-md=1`.
Startup rejects other active providers and checks both public and private
OpenSSL random generation.

Native TLS connections that inherit OpenSSL's default context policy use
TLS 1.2 or later, OpenSSL security level 2, and the P-256, P-384 and P-521
key exchange groups. TLS 1.2 requires an ECDHE AES-GCM suite with RSA or
ECDSA authentication and a 128-bit or 256-bit AES key. A peer that offers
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

With both `WITH_SSL=system` and `MILVUS_FIPS_ENABLED=ON`, supply a compatible
FIPS s2n library and headers under `/usr`, or set
`CONAN_EXTRA="-c:h user.s2n:prebuilt=/opt/s2n-fips"` for another prefix.
Conan stages the supplied library and rejects an invalid installation.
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

Verify the module and its generated integrity configuration together.
Exercise startup with the 3.1.2 provider, the standard Conan provider, and a
missing integrity configuration. Check native TLS handshakes with TLS 1.3
and P-256, TLS 1.2 and P-384, and an X25519-only peer. Using the same RSA
certificate, verify that TLS 1.2 accepts ECDHE-RSA and rejects static RSA.
Run `bash scripts/test_fips_openssl_build.sh --installed-ciphers` with the
target OpenSSL CLI to check the effective TLS 1.2 suite list. The same script
with no arguments tests artifact staging and switching back to an ordinary build.

Certificate applicability depends on the deployed operational environment
and compliance with the module's Security Policy.

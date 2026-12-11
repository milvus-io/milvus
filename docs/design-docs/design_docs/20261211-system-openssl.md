# Build Milvus with system OpenSSL on Linux

## Summary

Linux image builders can select their distribution's OpenSSL 3 development
package with a single build option.

```sh
make install WITH_SSL=system
```

## Motivation

Milvus currently stages the same pinned pair of OpenSSL libraries with every
Linux binary. Distributors that maintain and patch OpenSSL in their base
image want native Milvus consumers to use those shared libraries. Dropping
the bundled libraries from an existing image can break startup when a
dependency imports symbols introduced after the distribution's OpenSSL
release. Selecting the libraries at build time lets those dependencies
compile against the target distribution's API.

## Design

The option selects the native Linux `libssl.so.3` and `libcrypto.so.3`
together. The builder needs matching development headers, shared libraries
and pkg-config metadata. Conan represents that installation as a distinct
OpenSSL package for the host dependency graph, including Kafka, curl and
Arrow. The CMake and cgo build steps use the same headers and libraries.
The Go Kafka binding uses its dynamic build tag to link to that librdkafka.

The runtime image supplies the shared libraries. Build and runtime images
must provide compatible OpenSSL symbols. Use a fresh native build tree
when changing the selection. Omitting the option uses the existing
Conan dependency and packaging.

Image builders may combine the selector with `MILVUS_FIPS_ENABLED=ON`.
Milvus then builds its pinned OpenSSL 3.1.2 FIPS provider and stages the
matching integrity configuration. Existing startup checks verify the
provider, policy and RNG. Go TLS continues to use the selected Go
cryptographic module. Selecting a distribution-supplied FIPS provider
would require a separate design.

## Test plan

- Resolve the production Conan graph in both modes and check which
  OpenSSL package each host consumer receives.
- Build a native TLS client and the Milvus FIPS Go test with the
  distribution's development package. Inspect the runtime loader paths
  for both OpenSSL libraries.
- Verify FIPS startup and provider-policy rejection cases with the
  staged 3.1.2 provider. Exercise TLS 1.2 with and without EMS.
- Stage both modes in succession, check the packaged files, and reject
  an image whose system libraries lack a required OpenSSL symbol.

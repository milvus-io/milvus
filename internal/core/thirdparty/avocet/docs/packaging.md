# Base SDK and independent backends

Avocet can install a base-only CMake package. The SDK contains `libavocet.a`,
public headers, and `avocetConfig.cmake`.

The installed API uses `InvertedIndexBuilder`, `InvertedIndex`, and request views.

The build and consumer must supply compatible CMake packages for `milvus-common`
and `re2`. Linux also needs the `aio` system library. Milvus builds common from the source revision and patch in
`internal/core/thirdparty/milvus-common`. The historical standalone
[recipe and patches](../dependencies/milvus-common/README.md) reproduce a separate
SDK dependency revision; do not mix its binaries with the host runtime. Other dependencies
must be available locally or from the configured dependency service. Installing
Avocet does not bundle or publish these dependencies.

Given a configured dependency toolchain:

```sh
cmake -S path/to/avocet -B build-sdk \
  -DCMAKE_TOOLCHAIN_FILE=path/to/deps/conan_toolchain.cmake \
  -DCMAKE_BUILD_TYPE=Release \
  -DAVOCET_BUILD_TESTS=OFF \
  -DAVOCET_INSTALL=ON \
  -DCMAKE_INSTALL_PREFIX=/path/to/avocet-sdk
cmake --build build-sdk --parallel 16
cmake --install build-sdk
```

`AVOCET_INSTALL` defaults to `OFF`, so embedding Avocet in Milvus does not add an
SDK installation to Milvus's install step. The base target never automatically
registers optional backends. Their registration headers belong to their own directory.

A consumer uses `find_package(avocet CONFIG REQUIRED)` and links
`avocet::avocet`. Set `CMAKE_PREFIX_PATH` to the SDK installation prefix.

The SDK prefix can be moved after installation. Exported targets use paths
relative to the prefix; dependency packages and Linux AIO are found on the
consumer machine. The version file requires an exact release version; that is
not a promise of ABI compatibility between different development revisions.

Local package consumption must be checked with a relocated installation prefix
and a consumer using only `find_package(avocet)`. Publication, dependency recipe
distribution and cross-platform builds are separate checks.

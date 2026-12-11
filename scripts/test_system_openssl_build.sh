#!/usr/bin/env bash

# Licensed to the LF AI & Data foundation under one
# or more contributor license agreements. See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership. The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License. You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

set -euo pipefail

# Offline smoke test for WITH_SSL=system on a native Linux build host.
repo=$(cd "$(dirname "$0")/.." && pwd)
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
cd "$scratch"
export CONAN_HOME="$scratch/conan"
unset PKG_CONFIG_PATH PKG_CONFIG_LIBDIR PKG_CONFIG_SYSROOT_DIR
unset LD_PRELOAD LD_LIBRARY_PATH LIBRARY_PATH
version=$(pkg-config --modversion libssl)
channel="system-$version"
ref="openssl/$version@milvus/$channel"
conan=${CONAN_CMD:-conan}
"$conan" profile detect
"$conan" export "$repo/internal/core/conan/system-openssl" --version="$version" --user=milvus --channel="$channel"
"$conan" install --requires="$ref" -g CMakeDeps -g CMakeToolchain --output-folder=deps --build=missing --no-remote

cat >CMakeLists.txt <<'CMAKE'
cmake_minimum_required(VERSION 3.20)
project(system_openssl C)
find_package(OpenSSL 3 REQUIRED CONFIG)
add_executable(probe probe.c)
target_link_libraries(probe PRIVATE OpenSSL::SSL OpenSSL::Crypto)
add_executable(legacy probe.c)
target_include_directories(legacy PRIVATE "${OPENSSL_INCLUDE_DIR}")
target_link_libraries(legacy PRIVATE ${OPENSSL_LIBRARIES})
CMAKE
cat >probe.c <<'C'
#include <openssl/ssl.h>
#include <string.h>
int main(void) {
    SSL_CTX *ctx = SSL_CTX_new(TLS_method());
    if (!ctx) return 1;
    SSL_CTX_free(ctx);
    return strcmp(OPENSSL_VERSION_STR, OpenSSL_version(OPENSSL_VERSION_STRING)) != 0;
}
C
cmake -S . -B build -DCMAKE_TOOLCHAIN_FILE="$scratch/deps/conan_toolchain.cmake" -DCMAKE_BUILD_TYPE=Release
cmake --build build
for probe in build/probe build/legacy; do
    "$probe"
    libs=$(ldd "$probe")
    for lib in libssl libcrypto; do
        wanted=$(pkg-config --variable=libdir "$lib")/$lib.so.3
        actual=$(awk -v soname="$lib.so.3" '$1 == soname && $2 == "=>" {print $3}' <<<"$libs")
        [[ "$actual" -ef "$wanted" ]] || { echo "$probe loaded $actual, expected $wanted" >&2; exit 1; }
    done
done

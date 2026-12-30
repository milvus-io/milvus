#!/usr/bin/env bash

# Licensed to the LF AI & Data foundation under one
# or more contributor license agreements. See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership. The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License. You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

set -e

fips_provider_dir="$PWD/cmake_build/fips_provider/artifacts"
fips_module_config=fipsmodule-validated.cnf
fips_provider_config="$PWD/configs/ssl/$fips_module_config"
if [[ "${WITH_SSL:-}" == system ]]; then
    # Never remove files from the system installation when cleaning a staging tree.
    system_libdir=$(env -u PKG_CONFIG_PATH -u PKG_CONFIG_LIBDIR -u PKG_CONFIG_SYSROOT_DIR \
        pkg-config --variable=libdir libcrypto)
    if [[ "$LIBRARY_PATH" -ef "$system_libdir" ]]; then
        echo "Cannot stage Milvus over the system OpenSSL installation in $system_libdir" >&2
        exit 1
    fi
elif [[ "${MILVUS_FIPS_ENABLED:-OFF}" == "ON" ]]; then
    if [[ ! -s "$fips_provider_dir/fips.so" || ! -s "$fips_provider_dir/$fips_module_config" ]]; then
        echo "FIPS install requires the staged OpenSSL provider and integrity configuration" >&2
        exit 1
    fi
fi

mkdir -p "$GOPATH/bin" && cp -f "$PWD/bin/milvus" "$GOPATH/bin/milvus"
mkdir -p "$LIBRARY_PATH"
# Preserve linker and SONAME aliases instead of duplicating their library payloads.
cp -a "$PWD"/internal/core/output/lib/*.dylib* "$LIBRARY_PATH" 2>/dev/null || true
shopt -s nullglob
svs_files=()
for lib_dir in "$PWD/internal/core/output/lib" "$PWD/internal/core/output/lib64"; do
    libraries=()
    for library in "$lib_dir"/*.so*; do
        if [[ ${library##*/} != libsvs_runtime.so* ]]; then
            libraries+=("$library")
        fi
    done
    if (( ${#libraries[@]} )); then
        cp -a "${libraries[@]}" "$LIBRARY_PATH/"
    fi
    # A cached native installation may be staged without its CMake build tree.
    if [[ -f "$lib_dir/libsvs_runtime.so" ]]; then
        svs_files=("$lib_dir"/libsvs_runtime.so*)
    fi
done
# In reused build trees, the install prefix may still contain a disabled or older SVS.
manifest="$PWD/cmake_build/install_manifest.txt"
if [[ -f "$manifest" ]]; then
    svs_files=()
    while IFS= read -r path || [[ -n "$path" ]]; do
        case "${path##*/}" in
            libsvs_runtime.so*) svs_files+=("$path") ;;
        esac
    done < "$manifest"
fi
rm -f -- "$LIBRARY_PATH"/libsvs_runtime.so*
if (( ${#svs_files[@]} )); then
    cp -a "${svs_files[@]}" "$LIBRARY_PATH/"
fi
shopt -u nullglob
# The plan parser libraries exist for the C++ unit tests, which link them from
# internal/core/output/lib. Nothing at runtime loads them, so keep them out of
# the runtime directory, including copies left there by an older installer.
rm -f "$LIBRARY_PATH"/libmilvus-planparser*
rm -f -- "$LIBRARY_PATH/milvus-system-fips"
if [[ "${WITH_SSL:-}" == system ]]; then
    # A reused staging directory may still contain the Conan libraries and providers.
    rm -f -- "$LIBRARY_PATH"/libssl.so* "$LIBRARY_PATH"/libcrypto.so* "$fips_provider_config"
    rm -rf -- "$LIBRARY_PATH/ossl-modules"
    if [[ "${MILVUS_FIPS_ENABLED:-OFF}" == "ON" ]]; then
        # A stale lib64 copy can overwrite the prebuilt s2n selected by Conan.
        selected_s2n="$PWD/cmake_build/lib/libs2n.so.1"
        if [[ -f "$selected_s2n" ]] && ! cmp -s "$selected_s2n" "$LIBRARY_PATH/libs2n.so.1"; then
            echo "Staged libs2n.so.1 differs from $selected_s2n. Rebuild in a clean tree." >&2
            exit 1
        fi
        # Packaging cannot infer system FIPS mode from a bundled integrity file.
        touch "$LIBRARY_PATH/milvus-system-fips"
    fi
elif [[ "${MILVUS_FIPS_ENABLED:-OFF}" == "ON" ]]; then
    install -d "$LIBRARY_PATH/ossl-modules"
    install -m 0644 "$fips_provider_dir/fips.so" "$LIBRARY_PATH/ossl-modules/fips.so"
    install -m 0644 "$fips_provider_dir/$fips_module_config" "$fips_provider_config"
    rm -f -- "$LIBRARY_PATH/ossl-modules/legacy.so"
else
    if [[ -e "$fips_provider_config" ]]; then
        rm -f -- "$LIBRARY_PATH/ossl-modules/fips.so" "$fips_provider_config"
    fi
    cp -r "$PWD/internal/core/output/lib/ossl-modules" "$LIBRARY_PATH" 2>/dev/null || true
fi
for marker in "$PWD/internal/core/output/lib/milvus-sanitizer" "$PWD/internal/core/output/lib64/milvus-sanitizer"; do
    if [[ -f "$marker" ]]; then
        cp "$marker" "$LIBRARY_PATH/"
    fi
done
for metadata in milvus-archer tsan-dependencies.json tsan.supp; do
    if [[ -f "$PWD/internal/core/output/lib/$metadata" ]]; then
        cp "$PWD/internal/core/output/lib/$metadata" "$LIBRARY_PATH/"
    fi
done
if [[ -d "$PWD/internal/core/output/lib/tsan-symbolizer" ]]; then
    cp -r "$PWD/internal/core/output/lib/tsan-symbolizer" "$LIBRARY_PATH/"
    cp "$PWD/internal/core/output/lib/llvm-symbolizer" "$LIBRARY_PATH/"
fi

PYUDF_WHEEL_DIR="$PWD/cmake_build/runtime/pyudf/wheels"
PYUDF_RUNTIME_DIR="$LIBRARY_PATH/pyudf"
shopt -s nullglob
PYUDF_WHEELS=("$PYUDF_WHEEL_DIR"/milvus_pyudf_runtime-*.whl)
shopt -u nullglob
if [[ ${#PYUDF_WHEELS[@]} -ne 1 ]]; then
    echo "ERROR: expected exactly one PyUDF runtime wheel, found ${#PYUDF_WHEELS[@]}" >&2
    exit 1
fi
rm -rf "$PYUDF_RUNTIME_DIR"
mkdir -p "$PYUDF_RUNTIME_DIR"
cp "${PYUDF_WHEELS[0]}" "$PWD/internal/util/function/pyudf/python/requirements.lock" "$PYUDF_RUNTIME_DIR/"

for LIB_PATH in $(ldd ./bin/milvus | grep -E '(asan|tsan|atomic)' | awk '{print $3}'); do
    cp "$LIB_PATH" "$LIBRARY_PATH" 2>/dev/null
done

if [[ -f "$LIBRARY_PATH/milvus-archer" ]]; then
    python3 "$PWD/internal/core/milvus_tsan.py" verify "$LIBRARY_PATH"
    python3 "$PWD/internal/core/milvus_tsan.py" verify-runtime "$LIBRARY_PATH"
fi

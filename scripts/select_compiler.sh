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

# Source this script to resolve WITH_COMPILER into the compiler toolchain
# environment. When WITH_COMPILER is set (e.g. gcc-15, clang-19), it exports
# CC, CXX and CONAN_EXTRA so both the 3rdparty dependency graph (conan install)
# and the C++ core build with the requested compiler instead of the system
# default. When WITH_COMPILER is unset this script is a no-op.
#
#   make milvus WITH_COMPILER=gcc-15
#
# Supported forms: gcc-<major>, clang-<major>.
#
# The compiler binaries must be installed and reachable under their versioned
# names (gcc-N/g++-N, clang-N/clang++-N on Linux; llvm@N via Homebrew on macOS).
# Because Conan and name-calling build tools resolve the compiler by its
# generic name (gcc/g++, clang/clang++, cc/c++) and ignore CC/CXX, the generic
# name must ALSO point at the requested version (update-alternatives, or the
# compiler's bin dir prepended to PATH). This script verifies that and fails
# fast otherwise, instead of silently building the 3rdparty dependency graph
# with a different compiler than the C++ core.

# This script must be sourced (its `return` statements and exported variables
# only make sense in the caller's shell). Running it directly would emit a
# cascade of `return` errors and misleading output.
if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
  echo "ERROR: scripts/select_compiler.sh must be sourced, not executed: source scripts/select_compiler.sh" >&2
  exit 1
fi

if [[ -z "${WITH_COMPILER:-}" ]]; then
  return 0
fi

case "$WITH_COMPILER" in
  gcc-*) WITH_COMPILER_TYPE="gcc" ;;
  clang-*) WITH_COMPILER_TYPE="clang" ;;
  *)
    echo "ERROR: WITH_COMPILER must be of the form gcc-<version> or clang-<version>, got '${WITH_COMPILER}'" >&2
    return 1
    ;;
esac
WITH_COMPILER_VERSION="${WITH_COMPILER#${WITH_COMPILER_TYPE}-}"
if [[ ! "$WITH_COMPILER_VERSION" =~ ^[0-9]+$ ]]; then
  echo "ERROR: WITH_COMPILER version must be numeric, got '${WITH_COMPILER_VERSION}'" >&2
  return 1
fi

uname_out="$(uname -s)"

resolve_tool() {
  local name="$1"
  local path
  path="$(command -v "$name" 2>/dev/null || true)"
  if [[ -z "$path" && -x "/usr/bin/$name" ]]; then
    path="/usr/bin/$name"
  fi
  printf '%s' "$path"
}

# Verify that the generic compiler names Conan and name-calling build tools
# use actually resolve to the requested major version. CC/CXX alone do not
# influence them, so a mismatch silently builds a mixed toolchain.
verify_generic_toolchain() {
  local cc_name="$1" cxx_name="$2" expected="$3"
  local name path line ver major
  for name in "$cc_name" "$cxx_name"; do
    path="$(command -v "$name" 2>/dev/null || true)"
    if [[ -z "$path" ]]; then
      echo "ERROR: WITH_COMPILER=${WITH_COMPILER}: '$name' not found on PATH. Conan resolves '$name' by name; make the requested compiler reachable as '$name' (update-alternatives or prepend its bin dir to PATH)." >&2
      return 1
    fi
    line="$("$path" --version 2>&1 | head -n 1)"
    ver="$(echo "$line" | grep -oE '[0-9]+(\.[0-9]+)+' | head -n 1)"
    major="${ver%%.*}"
    if [[ "$major" != "$expected" ]]; then
      echo "ERROR: WITH_COMPILER=${WITH_COMPILER}: '$name' resolves to '$path' (reports '$line', major $major), but version $expected was requested. Conan builds the 3rdparty dependency graph with '$name'; point it at the requested version (update-alternatives or PATH)." >&2
      return 1
    fi
  done
  return 0
}

case "${WITH_COMPILER_TYPE}" in
  gcc)
    if [[ "${uname_out}" == "Darwin" ]]; then
      echo "ERROR: WITH_COMPILER=gcc is not supported on macOS: the C++ build requires the Homebrew LLVM/clang toolchain; use WITH_COMPILER=clang-<version>." >&2
      return 1
    fi
    CC="$(resolve_tool "gcc-${WITH_COMPILER_VERSION}")"
    CXX="$(resolve_tool "g++-${WITH_COMPILER_VERSION}")"
    WITH_COMPILER_CONAN_EXTRA="-s compiler=gcc -s compiler.version=${WITH_COMPILER_VERSION} -s compiler.libcxx=libstdc++11"
    verify_generic_toolchain gcc g++ "${WITH_COMPILER_VERSION}" || return 1
    ;;
  clang)
    if [[ "${uname_out}" == "Darwin" ]]; then
      llvm_prefix="$(brew --prefix "llvm@${WITH_COMPILER_VERSION}" 2>/dev/null || true)"
      if [[ -z "${llvm_prefix}" ]]; then
        echo "ERROR: WITH_COMPILER=clang-${WITH_COMPILER_VERSION} requires llvm@${WITH_COMPILER_VERSION} (brew install llvm@${WITH_COMPILER_VERSION})" >&2
        return 1
      fi
      CC="${llvm_prefix}/bin/clang"
      CXX="${llvm_prefix}/bin/clang++"
      WITH_COMPILER_CONAN_EXTRA="-s compiler=clang -s compiler.version=${WITH_COMPILER_VERSION} -s compiler.libcxx=libc++"
      # Homebrew LLVM is keg-only; `clang`/`clang++` on PATH usually resolve to
      # the Apple clang, so a generic-name check here would always misreport.
      # setenv.sh already validates the milvus_core toolchain; Conan's macOS
      # profile is driven by llvm_version exported from setenv.sh.
    else
      CC="$(resolve_tool "clang-${WITH_COMPILER_VERSION}")"
      CXX="$(resolve_tool "clang++-${WITH_COMPILER_VERSION}")"
      WITH_COMPILER_CONAN_EXTRA="-s compiler=clang -s compiler.version=${WITH_COMPILER_VERSION} -s compiler.libcxx=libstdc++11"
      verify_generic_toolchain clang clang++ "${WITH_COMPILER_VERSION}" || return 1
    fi
    ;;
esac

if [[ -z "$CC" || -z "$CXX" ]]; then
  echo "ERROR: WITH_COMPILER=${WITH_COMPILER}: ${WITH_COMPILER_TYPE}/${WITH_COMPILER_VERSION} compiler binaries not found on PATH (looked for ${WITH_COMPILER_TYPE}-${WITH_COMPILER_VERSION})" >&2
  return 1
fi
if [[ ! -x "$CC" || ! -x "$CXX" ]]; then
  echo "ERROR: WITH_COMPILER=${WITH_COMPILER}: '$CC' / '$CXX' not executable" >&2
  return 1
fi

# Append WITH_COMPILER's -s settings to a caller-provided CONAN_EXTRA instead of
# replacing it, so extra args (e.g. -c tools.build:jobs=2 or macOS headerpad
# confs) survive. The -s settings come last so they win the compiler selection.
if [[ -n "${CONAN_EXTRA:-}" ]]; then
  CONAN_EXTRA="${CONAN_EXTRA} ${WITH_COMPILER_CONAN_EXTRA}"
  echo "WITH_COMPILER=${WITH_COMPILER}: appended -s settings to existing CONAN_EXTRA"
else
  CONAN_EXTRA="${WITH_COMPILER_CONAN_EXTRA}"
fi

# Note: CUDAHOSTCXX is intentionally NOT exported here. It only matters for
# GPU builds (scripts/core_build.sh derives CMAKE_CUDA_HOST_COMPILER from it
# when WITH_GPU=ON); exporting it for CPU builds would be meaningless.
export CC CXX CONAN_EXTRA
echo "WITH_COMPILER=${WITH_COMPILER}: CC=${CC} CXX=${CXX}"
echo "CONAN_EXTRA=${CONAN_EXTRA}"
return 0

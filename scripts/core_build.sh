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

# Compile jobs variable; Usage: $ jobs=12 ./core_build.sh ...
if [[ ! ${jobs+1} ]]; then
    if command -v nproc &> /dev/null
    # For linux
    then
        jobs=$(nproc)
    elif command -v sysctl &> /dev/null
    # For macOS
    then
        jobs=$(sysctl -n hw.logicalcpu)
    else
        jobs=4
    fi
fi

function get_cpu_arch {
  local CPU_ARCH=$1

  local OS
  OS=$(uname)
  local MACHINE
  MACHINE=$(uname -m)
  ADDITIONAL_FLAGS=""

  if [ -z "$CPU_ARCH" ]; then

    if [ "$OS" = "Darwin" ]; then

      if [ "$MACHINE" = "x86_64" ]; then
        local CPU_CAPABILITIES
        CPU_CAPABILITIES=$(sysctl -a | grep machdep.cpu.features | awk '{print tolower($0)}')

        if [[ $CPU_CAPABILITIES =~ "avx" ]]; then
          CPU_ARCH="avx"
        else
          CPU_ARCH="sse"
        fi

      elif [[ $(sysctl -a | grep machdep.cpu.brand_string) =~ "Apple" ]]; then
        # Apple silicon.
        CPU_ARCH="arm64"
      fi

    else [ "$OS" = "Linux" ];

      local CPU_CAPABILITIES
      CPU_CAPABILITIES=$(cat /proc/cpuinfo | grep flags | head -n 1| awk '{print tolower($0)}')

      if [[ "$CPU_CAPABILITIES" =~ "avx" ]]; then
            CPU_ARCH="avx"
      elif [[ "$CPU_CAPABILITIES" =~ "sse" ]]; then
            CPU_ARCH="sse"
      elif [ "$MACHINE" = "aarch64" ]; then
            CPU_ARCH="aarch64"
      fi
    fi
  fi
  echo -n $CPU_ARCH
}

SOURCE="${BASH_SOURCE[0]}"
while [ -h "$SOURCE" ]; do # resolve $SOURCE until the file is no longer a symlink
  DIR="$( cd -P "$( dirname "$SOURCE" )" && pwd )"
  SOURCE="$(readlink "$SOURCE")"
  [[ $SOURCE != /* ]] && SOURCE="$DIR/$SOURCE" # if $SOURCE was a relative symlink, we need to resolve it relative to the path where the symlink file was located
done
ROOT_DIR="$( cd -P "$( dirname "$SOURCE" )/.." && pwd )"

CPP_SRC_DIR="${ROOT_DIR}/internal/core"

BUILD_OUTPUT_DIR="${ROOT_DIR}/cmake_build"
BUILD_TYPE="Release"
BUILD_UNITTEST="OFF"
INSTALL_PREFIX="${CPP_SRC_DIR}/output"
BUILD_COVERAGE="OFF"
RUN_CPPLINT="OFF"
CUDA_COMPILER=${CUDACXX:-/usr/local/cuda/bin/nvcc}
WITH_GPU="OFF"
CUDA_ARCH="DEFAULT"
EMBEDDED_MILVUS="OFF"
BUILD_DISK_ANN="OFF"
USE_ASAN="OFF"
USE_TSAN="${USE_TSAN:-OFF}"
USE_DYNAMIC_SIMD="ON"
USE_SVS="AUTO"
WITH_CRT="OFF"
TANTIVY_FEATURES=""
: "${TANTIVY_ANALYZER_REMOTE_TLS:=ON}"
INDEX_ENGINE="KNOWHERE"
ENABLE_AZURE_FS="ON"
if [[ "$(uname)" == "Darwin" ]]; then
  ENABLE_AZURE_FS="OFF"
fi
# Build acceleration options (override via env vars)
: "${USE_PCH:="ON"}"
: "${USE_SPLIT_DWARF:="OFF"}"

while getopts "p:t:s:n:a:T:y:x:G:f:S:R:ulcbZh" arg; do
  case $arg in
  p)
    INSTALL_PREFIX=$OPTARG
    ;;
  t)
    BUILD_TYPE=$OPTARG # BUILD_TYPE
    ;;
  u)
    echo "Build and run unittest cases"
    BUILD_UNITTEST="ON"
    ;;
  l)
    RUN_CPPLINT="ON"
    ;;
  c)
    BUILD_COVERAGE="ON"
    ;;
  s)
    CUDA_ARCH=$OPTARG
    ;;
  b)
    EMBEDDED_MILVUS="ON"
    ;;
  n)
    BUILD_DISK_ANN=$OPTARG
    ;;
  a)
    ENV_VAL=$OPTARG
    if [[ ${ENV_VAL} == 'ON' ]]; then
        echo "Set USE_ASAN to ON"
        USE_ASAN="ON"
    fi
    ;;
  T)
    USE_TSAN=$OPTARG
    ;;
  y)
    USE_DYNAMIC_SIMD=$OPTARG
    ;;
  x)
    INDEX_ENGINE=$OPTARG
    ;;
  G)
    WITH_GPU=$OPTARG
    ;;
  S)
    USE_SVS=$OPTARG
    ;;
  R)
    WITH_CRT=$OPTARG
    ;;
  f)
    TANTIVY_FEATURES=$OPTARG
    ;;
  h) # help
    echo "

parameter:
-p: install prefix(default: $(pwd)/milvus)
-d: db data path(default: /tmp/milvus)
-t: build type: Release/RelWithDebInfo/Debug/MinSizeRel (default: Release)
-u: building unit test options(default: OFF)
-l: run cpplint, clang-format and clang-tidy(default: OFF)
-c: code coverage(default: OFF)
-x: index engine: knowhere/cardinal(default: knowhere)
-G: build with GPU support: ON/OFF(default: OFF)
-e: build without prometheus(default: OFF)
-s: build with CUDA arch(default:DEFAULT), for example '-gencode=compute_61,code=sm_61;-gencode=compute_75,code=sm_75'
-b: build embedded milvus(default: OFF)
-a: build milvus with AddressSanitizer(default: false)
-T: build milvus with ThreadSanitizer (ON/OFF, default: OFF; Linux CPU only)
-Z: build milvus without azure-sdk-for-cpp, so cannot use azure blob
-S: build milvus with SVS (AUTO/ON/OFF, default: AUTO enables SVS on Linux x86-64 without TSan)
-R: build milvus-storage with AWS S3 CRT read path(default: OFF)
-f: build milvus with tantivy features(default: '')
-h: help

environment:
TANTIVY_ANALYZER_REMOTE_TLS: ON/OFF (default: ON). Enable Lindera downloads and gRPC tokenizer TLS.
MILVUS_FIPS_ENABLED: ON disables all remote gRPC tokenizers and runtime dictionary downloads.
USE_SERVER_COVERAGE: ON/OFF (default: OFF). Instrument the server for E2E coverage (Linux CPU/GCC only).

usage:
./core_build.sh -p \${INSTALL_PREFIX} -t \${BUILD_TYPE} -s \${CUDA_ARCH} -f \${TANTIVY_FEATURES} [-x \${INDEX_ENGINE}] [-G \${WITH_GPU}] [-u] [-l] [-c] [-z] [-m] [-e] [-h] [-b] [-o] [-R \${WITH_CRT}]
                "
    exit 0
    ;;
  ?)
    echo "ERROR! unknown argument"
    exit 1
    ;;
  esac
done

case "${USE_TSAN}" in
  ON|OFF) ;;
  *) echo "ERROR: -T must be ON or OFF" >&2; exit 1 ;;
esac
if [[ "${USE_TSAN}" == "ON" ]]; then
  if [[ "${USE_ASAN}" == "ON" || "${WITH_GPU}" =~ ^(ON|on|TRUE|True|true|1)$ ]]; then
    echo "ERROR: ThreadSanitizer cannot be combined with AddressSanitizer or GPU builds" >&2
    exit 1
  fi
  if [[ "$(uname -s)" != "Linux" ]]; then
    echo "ERROR: ThreadSanitizer builds currently require Linux" >&2
    exit 1
  fi
fi
export USE_TSAN

USE_SERVER_COVERAGE="${USE_SERVER_COVERAGE:-OFF}"
case "${USE_SERVER_COVERAGE}" in
  ON|OFF) ;;
  *) echo "ERROR: USE_SERVER_COVERAGE must be ON or OFF" >&2; exit 1 ;;
esac
if [[ "${USE_SERVER_COVERAGE}" == "ON" ]]; then
  if [[ "${USE_TSAN}" == "ON" || "${WITH_GPU}" =~ ^(ON|on|TRUE|True|true|1)$ ]]; then
    echo "ERROR: USE_SERVER_COVERAGE cannot be combined with ThreadSanitizer or GPU builds" >&2
    exit 1
  fi
  if [[ "$(uname -s)" != "Linux" ]]; then
    echo "ERROR: USE_SERVER_COVERAGE currently requires Linux" >&2
    exit 1
  fi
fi
export USE_SERVER_COVERAGE

# Azure SDK build has been removed as we now use Arrow with Azure support directly

if [[ ! -d ${BUILD_OUTPUT_DIR} ]]; then
  mkdir ${BUILD_OUTPUT_DIR}
fi
source "${ROOT_DIR}/scripts/setenv.sh" --build || exit 1

# Use Ninja if available for faster builds, fallback to Unix Makefiles
if command -v ninja &> /dev/null; then
    CMAKE_GENERATOR="Ninja"
    # If ninja is available but build dir has Makefile (not build.ninja), clean it
    if [[ -f "${BUILD_OUTPUT_DIR}/Makefile" && ! -f "${BUILD_OUTPUT_DIR}/build.ninja" ]]; then
        echo "Detected Makefile build but ninja is available, cleaning build directory..."
        rm -rf "${BUILD_OUTPUT_DIR}"
        mkdir -p "${BUILD_OUTPUT_DIR}"
    fi
else
    CMAKE_GENERATOR="Unix Makefiles"
fi

if [[ -n "${MILVUS_CARGO_TARGET_ROOT:-}" ]]; then
  if [[ "${MILVUS_CARGO_TARGET_ROOT}" != /* ]]; then
    echo "ERROR: MILVUS_CARGO_TARGET_ROOT must be an absolute path" >&2
    exit 1
  fi

  mkdir -p "${MILVUS_CARGO_TARGET_ROOT}/tantivy" "${MILVUS_CARGO_TARGET_ROOT}/milvus-storage"

  # Corrosion passes --target-dir=${BUILD_OUTPUT_DIR}/cargo/build explicitly,
  # so CARGO_TARGET_DIR cannot relocate milvus-storage's Rust artifacts.
  # Keep Corrosion's generated command unchanged and redirect its parent
  # directory to the persistent cache instead.
  CORROSION_CARGO_DIR="${BUILD_OUTPUT_DIR}/cargo"
  MILVUS_STORAGE_CARGO_DIR="${MILVUS_CARGO_TARGET_ROOT}/milvus-storage"
  if [[ -L "${CORROSION_CARGO_DIR}" ]]; then
    ln -sfn "${MILVUS_STORAGE_CARGO_DIR}" "${CORROSION_CARGO_DIR}"
  elif [[ -d "${CORROSION_CARGO_DIR}" ]]; then
    # Migrate a generated target directory left by builds that predate the
    # persistent Cargo root. Cargo can safely recreate all of its contents.
    echo "Migrating ${CORROSION_CARGO_DIR} to persistent Cargo target storage"
    rm -rf -- "${CORROSION_CARGO_DIR}"
    ln -s "${MILVUS_STORAGE_CARGO_DIR}" "${CORROSION_CARGO_DIR}"
  elif [[ -e "${CORROSION_CARGO_DIR}" ]]; then
    echo "ERROR: ${CORROSION_CARGO_DIR} already exists and is not a symbolic link" >&2
    exit 1
  else
    ln -s "${MILVUS_STORAGE_CARGO_DIR}" "${CORROSION_CARGO_DIR}"
  fi
fi

# build with diskann index if OS is ubuntu or rocky or amzn
if [ -f /etc/os-release ]; then
    . /etc/os-release
    OS=$ID
fi
if [ "$OS" = "ubuntu" ] || [ "$OS" = "rocky" ] || [ "$OS" = "amzn" ]; then
  BUILD_DISK_ANN=ON
fi

pushd ${BUILD_OUTPUT_DIR}

# Remove make cache since build.sh -l use default variables
# Force update the variables each time
make rebuild_cache >/dev/null 2>&1

CPU_ARCH=$(get_cpu_arch $CPU_TARGET)

# In case any 3rdparty (e.g. libavrocpp) requires a minimum version of CMake lower than 3.5
export CMAKE_POLICY_VERSION_MINIMUM=3.5

arch=$(uname -m)
# nvcc compiles the CPU-side code in .cu files with a separate host compiler,
# so its -ccbin must match the C++ toolchain. Only for GPU builds: pin it to
# CUDAHOSTCXX (set by the caller, e.g. WITH_COMPILER via CXX) or CXX, so nvcc
# does not silently fall back to the default gcc on PATH. CMAKE_CUDA_HOST_COMPILER
# is meaningless for CPU-only builds, so it is computed here (WITH_GPU is parsed
# by getopts above) and omitted when not building with GPU.
CUDA_HOST_COMPILER_ARGS=""
if [[ "${WITH_GPU}" =~ ^(ON|on|TRUE|True|true|1)$ ]]; then
  CUDA_HOST_COMPILER="${CUDAHOSTCXX:-${CXX:-}}"
  if [[ -n "${CUDA_HOST_COMPILER}" ]]; then
    CUDA_HOST_COMPILER_ARGS="-DCMAKE_CUDA_HOST_COMPILER=${CUDA_HOST_COMPILER}"
  else
    # No explicit host compiler this run. `make rebuild_cache` re-runs cmake
    # without clearing the cache, so a CMAKE_CUDA_HOST_COMPILER value cached by
    # an earlier GPU configure (e.g. WITH_COMPILER=gcc-15) would silently
    # persist and keep nvcc on the stale toolchain. Clear it explicitly so
    # nvcc falls back to its default host compiler, matching this run.
    CUDA_HOST_COMPILER_ARGS="-U CMAKE_CUDA_HOST_COMPILER"
  fi
  # cuVS compiles its CUDA kernels with -Werror forwarded to nvcc's host
  # compiler (-Xcompiler=-Wall,-Werror in cuVS's ConfigureCUDA.cmake), so
  # warnings such as -Wformat-truncation become errors with newer GCC host
  # compilers (e.g. gcc-15). Relax that specific warning via nvcc's
  # environment variable, preserving any caller-provided NVCC_APPEND_FLAGS.
  # The flag is harmless for a clang host compiler.
  if [[ -n "${NVCC_APPEND_FLAGS:-}" ]]; then
    NVCC_APPEND_FLAGS="${NVCC_APPEND_FLAGS} -Xcompiler=-Wno-error=format-truncation"
  else
    NVCC_APPEND_FLAGS="-Xcompiler=-Wno-error=format-truncation"
  fi
  export NVCC_APPEND_FLAGS
fi
# Recompute the unity default when switching ASan on or off in a reused build tree.
CMAKE_CMD="cmake \
-UMILVUS_UNITY_BUILD \
${CMAKE_EXTRA_ARGS} \
-DCMAKE_TOOLCHAIN_FILE=${BUILD_OUTPUT_DIR}/conan/conan_toolchain.cmake \
-DBUILD_UNIT_TEST=${BUILD_UNITTEST} \
-DMILVUS_AUDIT_AWS_RUNTIME=${MILVUS_AUDIT_AWS_RUNTIME:-${BUILD_UNITTEST}} \
-DCMAKE_INSTALL_PREFIX=${INSTALL_PREFIX} \
-DCMAKE_BUILD_TYPE=${BUILD_TYPE} \
-DCMAKE_CUDA_COMPILER=${CUDA_COMPILER} \
${CUDA_HOST_COMPILER_ARGS} \
-DCMAKE_LIBRARY_ARCHITECTURE=${arch} \
-DBUILD_COVERAGE=${BUILD_COVERAGE} \
-DBUILD_SERVER_COVERAGE=${USE_SERVER_COVERAGE:-OFF} \
-DWITH_GPU=${WITH_GPU} \
-DMILVUS_CUDA_ARCH=${CUDA_ARCH} \
-DEMBEDDED_MILVUS=${EMBEDDED_MILVUS} \
-DBUILD_DISK_ANN=${BUILD_DISK_ANN} \
-DUSE_ASAN=${USE_ASAN} \
-DUSE_TSAN=${USE_TSAN} \
-DUSE_DYNAMIC_SIMD=${USE_DYNAMIC_SIMD} \
-DCPU_ARCH=${CPU_ARCH} \
-DWITH_SVS:STRING=${USE_SVS} \
-DINDEX_ENGINE=${INDEX_ENGINE} \
-DMILVUS_FIPS_ENABLED=${MILVUS_FIPS_ENABLED:-OFF} \
-DTANTIVY_FEATURES_LIST=${TANTIVY_FEATURES} \
-DTANTIVY_ANALYZER_REMOTE_TLS=${TANTIVY_ANALYZER_REMOTE_TLS} \
-DENABLE_AZURE_FS=${ENABLE_AZURE_FS} \
-DWITH_CRT=${WITH_CRT} \
-DWITH_SSL:STRING=${WITH_SSL:-} \
-DMILVUS_USE_PCH=${USE_PCH} \
${USE_UNITY_BUILD:+-DMILVUS_UNITY_BUILD=${USE_UNITY_BUILD}} \
-DMILVUS_USE_SPLIT_DWARF=${USE_SPLIT_DWARF} \
-DMILVUS_CARGO_TARGET_ROOT=${MILVUS_CARGO_TARGET_ROOT:-} "
# Azure build variables removed as we now use Arrow with Azure support directly
CMAKE_CMD=${CMAKE_CMD}"${CPP_SRC_DIR}"

echo "CC $CC"
echo ${CMAKE_CMD}
${CMAKE_CMD} -G "${CMAKE_GENERATOR}" || exit 1

# Export PROTOC for Rust crates (e.g. lance-encoding) that need it at build time
if [ -z "$PROTOC" ]; then
  _PROTOC=$(grep -m1 "^Protobuf_PROTOC_EXECUTABLE" CMakeCache.txt 2>/dev/null | cut -d= -f2-)
  if [ -n "$_PROTOC" ] && [ -f "$_PROTOC" ]; then
    export PROTOC="$_PROTOC"
    echo "Exported PROTOC=$PROTOC for Rust builds"
  fi
fi

if [[ ${RUN_CPPLINT} == "ON" ]]; then
  if [ "$CMAKE_GENERATOR" = "Ninja" ]; then
    BUILD_CMD="ninja"
  else
    BUILD_CMD="make"
  fi

  # cpplint check
  ${BUILD_CMD} lint
  if [ $? -ne 0 ]; then
    echo "ERROR! cpplint check failed"
    exit 1
  fi
  echo "cpplint check passed!"

  # clang-format check
  ${BUILD_CMD} check-clang-format
  if [ $? -ne 0 ]; then
    echo "ERROR! clang-format check failed"
    exit 1
  fi
  echo "clang-format check passed!"
else
  # compile and build
  if [ "$CMAKE_GENERATOR" = "Ninja" ]; then
    ninja -k 10 -j ${jobs} install || exit 1
  else
    make -j ${jobs} install || exit 1
  fi
fi

if command -v ccache &> /dev/null
then
	ccache -s
fi

# Report the compiler the build actually used, so callers can confirm a
# WITH_COMPILER/CC/CXX/update-alternatives override took effect. Conan's
# toolchain sets the compiler as a plain variable
# (set(CMAKE_CXX_COMPILER "g++-15")) rather than a CMake cache FILEPATH entry,
# so check the generated toolchain first, then the cache, then PATH.
print_compiler_version() {
    local toolchain_file="${BUILD_OUTPUT_DIR}/conan/conan_toolchain.cmake"
    local cache_file="${BUILD_OUTPUT_DIR}/CMakeCache.txt"
    local cxx_compiler=""
    if [ -f "${toolchain_file}" ]; then
        cxx_compiler="$(sed -n 's/^set(CMAKE_CXX_COMPILER "\(.*\)")/\1/p' "${toolchain_file}" | head -n1)"
    fi
    if [ -z "${cxx_compiler}" ] && [ -f "${cache_file}" ]; then
        cxx_compiler="$(sed -n 's/^CMAKE_CXX_COMPILER:FILEPATH=//p' "${cache_file}" | head -n1)"
    fi
    if [ -z "${cxx_compiler}" ]; then
        cxx_compiler="${CXX:-$(command -v c++ 2>/dev/null || true)}"
    fi
    if [ -n "${cxx_compiler}" ] && command -v "${cxx_compiler}" >/dev/null 2>&1; then
        echo "Build succeeded with compiler: ${cxx_compiler} ($("${cxx_compiler}" --version 2>/dev/null | head -n1))"
    else
        echo "Build succeeded (could not determine compiler version)"
    fi
}

print_compiler_version

popd

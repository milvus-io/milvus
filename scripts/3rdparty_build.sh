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

# Skip the installation and compilation of third-party code, 
# if the developer is certain that it has already been done.
if [[ ${SKIP_3RDPARTY} -eq 1 ]]; then
  exit 0
fi

usage() {
  echo "Usage: $0 [-t BUILD_TYPE] [-h]"
  echo "  -t BUILD_TYPE     Set build type (Debug/Release/RelWithDebInfo/MinSizeRel, default: Release)"
  echo "  -h                Show this help message"
  echo "  CONAN_HOST_PROFILE: optional host profile (generate the full TSan profile with milvus_tsan.py profile --all)"
  echo ""
  echo "Examples:"
  echo "  $0                          # Build with default settings (Release)"
  echo "  $0 -t Debug                 # Build in Debug mode"
  echo "  $0 -t RelWithDebInfo        # Build with RelWithDebInfo"
}

SOURCE="${BASH_SOURCE[0]}"
while [ -h "$SOURCE" ]; do # resolve $SOURCE until the file is no longer a symlink
  DIR="$( cd -P "$( dirname "$SOURCE" )" && pwd )"
  SOURCE="$(readlink "$SOURCE")"
  [[ $SOURCE != /* ]] && SOURCE="$DIR/$SOURCE" # if $SOURCE was a relative symlink, we need to resolve it relative to the path where the symlink file was located
done

BUILD_TYPE="Release"
while getopts "t:h" arg; do
  case $arg in
  t)
    BUILD_TYPE=$OPTARG
    ;;
  h)
    usage
    exit 0
    ;;
  *)
    usage
    exit 1
    ;;
 esac
done

# Validate build type
case "${BUILD_TYPE}" in
  Debug|Release|RelWithDebInfo|MinSizeRel)
    echo "Build type: ${BUILD_TYPE}"
    ;;
  *)
    echo "Invalid build type: ${BUILD_TYPE}. Valid options are: Debug, Release, RelWithDebInfo, MinSizeRel"
    exit 1
    ;;
esac

# The Conan dependency build type can be decoupled from the project's own build
# type via CONAN_BUILD_TYPE: the manual try-build workflow builds deps as
# Release even for Debug dispatches, because Debug DWARF .o files exhaust the
# hosted runner's disk. Defaults to BUILD_TYPE (unchanged behavior).
CONAN_BUILD_TYPE="${CONAN_BUILD_TYPE:-${BUILD_TYPE}}"

ROOT_DIR="$( cd -P "$( dirname "$SOURCE" )/.." && pwd )"
CPP_SRC_DIR="${ROOT_DIR}/internal/core"
BUILD_OUTPUT_DIR="${ROOT_DIR}/cmake_build"
CONAN_PROFILE_ARGS=()
if [[ -n "${CONAN_HOST_PROFILE:-}" ]]; then
  if [[ "${CONAN_HOST_PROFILE}" != /* && -f "${CONAN_HOST_PROFILE}" ]]; then
    CONAN_HOST_PROFILE="$(cd "$(dirname "${CONAN_HOST_PROFILE}")" && pwd)/$(basename "${CONAN_HOST_PROFILE}")"
  fi
  CONAN_PROFILE_ARGS=(-pr:h "${CONAN_HOST_PROFILE}")
fi

# Extra -s/-o/-c args appended to every conan install. The manual try-build
# workflow uses this to select the requested compiler toolchain, e.g.
# CONAN_EXTRA="-s compiler=gcc -s compiler.version=16 -s compiler.libcxx=libstdc++11".
# `make ... WITH_COMPILER=gcc-16` (scripts/select_compiler.sh) generates this
# for you. Command-line -s overrides profile/default settings, so this takes
# precedence over the hardcoded settings below.
CONAN_EXTRA="${CONAN_EXTRA:-}"

if [[ ! -d ${BUILD_OUTPUT_DIR} ]]; then
  mkdir ${BUILD_OUTPUT_DIR}
fi

source "${ROOT_DIR}/scripts/setenv.sh" --build || exit 1

if [[ "${WITH_SSL:-}" == system ]]; then
    # Check before installing dependencies, independently of any previous Conan build.
    system_pkg_config=(env -u PKG_CONFIG_PATH -u PKG_CONFIG_LIBDIR -u PKG_CONFIG_SYSROOT_DIR pkg-config)
    if ! openssl_version=$("${system_pkg_config[@]}" --modversion libssl) ||
       [[ "$openssl_version" != 3.* ]] ||
       ! "${system_pkg_config[@]}" --exists "libcrypto = $openssl_version" "openssl = $openssl_version"; then
        echo "WITH_SSL=system requires pkg-config and matching OpenSSL 3 development files for libssl and libcrypto" >&2
        exit 1
    fi
fi

# Allow overriding the Conan binary via CONAN_CMD, e.g. for developers who
# keep Conan 1.x as their default `conan` (for release-2.5/2.6) but need 2.x
# here:
#   CONAN_CMD=conan-2 make
CONAN="${CONAN_CMD:-conan}"

# Add conan to PATH if installed in user's local bin directory
if [[ -f "$HOME/.local/bin/conan" ]]; then
    export PATH="$HOME/.local/bin:$PATH"
fi

# Ensure conan version matches the required version (2.33.0)
# CI Docker images may have an older version pre-installed
# CONAN_REQUIRED_VERSION overrides it if a different version is needed.
REQUIRED_CONAN_VERSION="${CONAN_REQUIRED_VERSION:-2.33.0}"
CURRENT_CONAN_VERSION=$("$CONAN" --version 2>/dev/null | grep -oE '[0-9]+\.[0-9]+\.[0-9]+' || echo "0.0.0")
if [[ "${CURRENT_CONAN_VERSION}" != "${REQUIRED_CONAN_VERSION}" ]]; then
    # When the user explicitly points at a Conan binary, don't silently
    # pip-install over some unrelated interpreter -- fail loudly instead.
    if [[ -n "${CONAN_CMD:-}" ]]; then
        echo "ERROR: CONAN_CMD=${CONAN_CMD} reports version ${CURRENT_CONAN_VERSION}, but this branch needs ${REQUIRED_CONAN_VERSION}." >&2
        echo "If your default 'conan' is already ${REQUIRED_CONAN_VERSION}, unset CONAN_CMD and retry." >&2
        echo "Otherwise install a matching Conan, e.g.: pipx install conan==${REQUIRED_CONAN_VERSION}" >&2
        exit 1
    fi
    echo "Conan version mismatch: ${CURRENT_CONAN_VERSION} != ${REQUIRED_CONAN_VERSION}, upgrading..."
    # Some CI images (e.g. the TCUS milvus-env image pre-installing conan
    # 2.25.1) ship no pip/pip3, so try each installer in turn: pip3, python3
    # -m pip, uv tool, pipx. After each attempt, re-check the conan version
    # instead of trusting the installer's exit code (pip3 may target a
    # different interpreter than the `conan` already on PATH).
    UPGRADE_OK=0
    # Each installer gets the version as a single quoted argument instead of
    # building a command string, so a CONAN_REQUIRED_VERSION with shell
    # metacharacters can never be executed.
    upgrade_conan() {
        local tool="$1"
        case "${tool}" in
            pip3)
                command pip3 install "conan==${REQUIRED_CONAN_VERSION}" >/dev/null 2>&1
                ;;
            "python3 -m pip")
                command python3 -m pip install "conan==${REQUIRED_CONAN_VERSION}" >/dev/null 2>&1
                ;;
            uv)
                command uv tool install --python python3 "conan==${REQUIRED_CONAN_VERSION}" >/dev/null 2>&1
                ;;
            pipx)
                command pipx install "conan==${REQUIRED_CONAN_VERSION}" >/dev/null 2>&1
                ;;
            *)
                return 1
                ;;
        esac
    }
    for installer in pip3 "python3 -m pip" uv pipx; do
        if command -v "${installer%% *}" >/dev/null 2>&1; then
            if upgrade_conan "${installer}"; then
                if [[ "$("$CONAN" --version 2>/dev/null | grep -oE '[0-9]+\.[0-9]+\.[0-9]+')" == "${REQUIRED_CONAN_VERSION}" ]]; then
                    UPGRADE_OK=1
                    break
                fi
            fi
        fi
    done
    if [[ "${UPGRADE_OK}" != "1" ]]; then
        echo "ERROR: could not upgrade conan to ${REQUIRED_CONAN_VERSION} (no usable pip/pip3/python3-pip/uv/pipx, or install left the active conan below ${REQUIRED_CONAN_VERSION})." >&2
        echo "Install conan ${REQUIRED_CONAN_VERSION} manually, e.g.: pipx install conan==${REQUIRED_CONAN_VERSION}" >&2
        exit 1
    fi
fi

# Ensure a default profile exists (Conan 2.x requires it; CI images may not have one)
if [[ ! -f "$("$CONAN" config home)/profiles/default" ]]; then
    "$CONAN" profile detect
fi

pushd ${BUILD_OUTPUT_DIR}

# Unset LD_PRELOAD and LD_LIBRARY_PATH to prevent jemalloc and other shared
# libraries (set by setenv.sh) from being injected into conan's Python process.
# - LD_PRELOAD with jemalloc causes immediate segfaults in Python.
# - LD_LIBRARY_PATH with cmake_build/lib/ (populated by conan imports on
#   previous runs) causes the Python ssl module to load a mismatched
#   libssl.so during the conan update check, also triggering segfaults.
# The pre_build hook (below) handles setting LD_LIBRARY_PATH per-build
# for tools like grpc_cpp_plugin that need shared libs at build time.
SAVED_LD_LIBRARY_PATH="${LD_LIBRARY_PATH:-}"
SAVED_LD_PRELOAD="${LD_PRELOAD:-}"
SAVED_DYLD_LIBRARY_PATH="${DYLD_LIBRARY_PATH:-}"
SAVED_DYLD_INSERT_LIBRARIES="${DYLD_INSERT_LIBRARIES:-}"
unset LD_PRELOAD
unset LD_LIBRARY_PATH
unset DYLD_LIBRARY_PATH
unset DYLD_INSERT_LIBRARIES

# Enable parallel downloads for faster dependency resolution
export CONAN_CPU_COUNT=${CONAN_CPU_COUNT:-$(nproc 2>/dev/null || sysctl -n hw.logicalcpu 2>/dev/null || echo 4)}
export CXXFLAGS="-Wno-error=address -Wno-error=deprecated-declarations -include cstdint"
export CFLAGS="-Wno-error=address -Wno-error=deprecated-declarations"
# LLVM from Homebrew doesn't set TARGET_OS_OSX=1 (unlike Apple's clang), which causes
# macOS SDK headers to exclude macOS-specific APIs (SecImportExport, SCPreferences, etc.).
# This fixes aws-c-cal, c-ares, and other packages that depend on macOS Security/SystemConfig APIs.
if [[ "$(uname -s)" == "Darwin" ]]; then
    arm_crypto_flags=""
    if [[ "$(uname -m)" == "arm64" ]]; then
        # Homebrew LLVM needs ARM crypto enabled for libsodium armcrypto sources on macOS arm64.
        # +crc: Apple Silicon enables __ARM_FEATURE_CRC32 by default, so milvus core/knowhere
        # compile folly's F14 hash table in SimdAndCrc mode. 3rdparty deps (folly) must match,
        # else folly::f14::F14LinkCheck<mode> is undefined at link time.
        arm_crypto_flags=" -march=armv8-a+crypto+crc"
    fi
    export CFLAGS="${CFLAGS} -DTARGET_OS_OSX=1${arm_crypto_flags}"
    export CXXFLAGS="${CXXFLAGS} -DTARGET_OS_OSX=1${arm_crypto_flags}"
fi
# Allow CMake 4.x to build packages with old cmake_minimum_required versions (< 3.5)
export CMAKE_POLICY_VERSION_MINIMUM=3.5

# Determine the Conan remote URL, using the environment variable if set, otherwise defaulting
# Always ensure the default-conan-local2 remote is the highest priority (index 0) to avoid conflicts with other remotes that may have the same packages
CONAN_ARTIFACTORY_URL="${CONAN_ARTIFACTORY_URL:-https://milvus01.jfrog.io/artifactory/api/conan/default-conan-local2}"

if "$CONAN" remote list | grep -q default-conan-local2; then
    "$CONAN" remote remove default-conan-local2
fi
"$CONAN" remote add default-conan-local2 $CONAN_ARTIFACTORY_URL --index 0

# Install a conan pre_build hook that sets LD_LIBRARY_PATH (Linux) or
# DYLD_LIBRARY_PATH (macOS) before each package build. This ensures that
# tools like grpc_cpp_plugin can find shared libraries (e.g. libprotoc.so)
# when invoked during downstream package builds (opentelemetry-cpp, googleapis).
# Use "conan config home" to get the correct conan home directory, as ~ may
# differ from the conan home in CI containers.
CONAN_HOME_DIR=$("$CONAN" config home 2>/dev/null || echo "${CONAN_HOME:-$HOME/.conan2}")
mkdir -p "$CONAN_HOME_DIR/extensions/hooks"
if [[ "${USE_TSAN:-OFF}" == "ON" ]]; then
    # Rebuild synchronization-critical native dependencies by default. An
    # explicit profile may select a different diagnostic coverage policy.
    if [[ -z "${CONAN_HOST_PROFILE:-}" ]]; then
        python3 "${CPP_SRC_DIR}/milvus_tsan.py" profile > "${BUILD_OUTPUT_DIR}/tsan.profile" || exit 1
        CONAN_PROFILE_ARGS=(-pr:h default -pr:h "${BUILD_OUTPUT_DIR}/tsan.profile")
    fi
    cp "${CPP_SRC_DIR}/milvus_tsan.py" "$CONAN_HOME_DIR/extensions/hooks/hook_milvus_tsan.py"
fi
if [[ "${WITH_SSL:-}" == system ]]; then
    "$CONAN" export "$CPP_SRC_DIR/conan/system-openssl" --version="$openssl_version" --user=milvus --channel="system-$openssl_version" || exit 1
    CONAN_PROFILE_ARGS+=(-c:h "user.milvus:system_openssl_version=$openssl_version")
fi
if [[ "${MILVUS_FIPS_ENABLED:-OFF}" == "ON" ]]; then
    # Keep Kafka TLS and built-in SASL mechanisms; disable the Cyrus GSSAPI provider.
    CONAN_PROFILE_ARGS+=(-o:h "librdkafka/*:sasl_cyrus=False")
    CONAN_PROFILE_ARGS+=(-c:h user.milvus:fips=True)
    if [[ "${WITH_SSL:-}" == system ]]; then
        # A custom prefix can be supplied via CONAN_EXTRA.
        CONAN_PROFILE_ARGS+=(-c:h user.s2n:prebuilt=/usr)
    fi
fi
cat > "$CONAN_HOME_DIR/extensions/hooks/hook_fix_shared_lib_env.py" << 'HOOK_EOF'
import os, platform

_saved_env = {}

def pre_build(conanfile, **kwargs):
    """Set library path before build so tools like grpc_cpp_plugin can find
    shared libs (e.g. libprotoc.so). Saved state is restored in post_build
    to avoid polluting the conan process environment."""
    dep_lib_dirs = []
    try:
        for dep in conanfile.dependencies.values():
            if dep.package_folder:
                lib_dir = os.path.join(dep.package_folder, "lib")
                if os.path.isdir(lib_dir):
                    dep_lib_dirs.append(lib_dir)
    except Exception:
        return
    if not dep_lib_dirs:
        return
    env_var = "DYLD_LIBRARY_PATH" if platform.system() == "Darwin" else "LD_LIBRARY_PATH"
    _saved_env[env_var] = os.environ.get(env_var)
    runtime = os.environ.get("MILVUS_TSAN_RUNTIME")
    if runtime and os.path.isfile(runtime):
        dep_lib_dirs.insert(0, os.path.dirname(runtime))
    existing = os.environ.get(env_var, "")
    new_val = ":".join(dep_lib_dirs) + (":" + existing if existing else "")
    os.environ[env_var] = new_val
    conanfile.output.info("Set %s for %d dependency lib dirs" % (env_var, len(dep_lib_dirs)))

def post_build(conanfile, **kwargs):
    """Restore library path after build to prevent conan process corruption."""
    for env_var, old_val in _saved_env.items():
        if old_val is None:
            os.environ.pop(env_var, None)
        else:
            os.environ[env_var] = old_val
    _saved_env.clear()
HOOK_EOF

unameOut="$(uname -s)"
case "${unameOut}" in
  Darwin*)
    # Use ccache as compiler launcher
    export CMAKE_C_COMPILER_LAUNCHER=ccache
    export CMAKE_CXX_COMPILER_LAUNCHER=ccache
    echo "Using CXX: $CXX"
    echo "Using CC: $CC"
    # Match Linux CI: do not refresh every recipe revision during a normal build.
    # An upstream recipe revision can change transitive requirements without a
    # Milvus source change, making a previously valid dependency graph fail.
    CONAN_ARGS="--output-folder conan --build=missing -s build_type=${CONAN_BUILD_TYPE} -s compiler=clang -s compiler.version=${llvm_version} -s compiler.libcxx=libc++ -s compiler.cppstd=20 -s:b compiler.cppstd=20"

    # On macOS, Conan packages with shared libraries (protobuf, grpc) produce
    # binaries (protoc, grpc_cpp_plugin) whose install rpaths don't include
    # dependency lib dirs (e.g. abseil). This causes dyld failures when
    # downstream packages (opentelemetry-cpp, googleapis) invoke them.
    #
    # Fix: install a Conan post_package hook that adds dependency rpaths to
    # each package's binaries right after it is built (before the manifest is
    # sealed), so every tool binary works the first time it is invoked.
    mkdir -p "$CONAN_HOME_DIR/extensions/hooks"
    cat > "$CONAN_HOME_DIR/extensions/hooks/hook_fix_macos_rpaths.py" << 'HOOK_EOF'
import os, platform, subprocess, stat

def post_package(conanfile, **kwargs):
    if platform.system() != "Darwin":
        return
    pkg = conanfile.package_folder
    if not pkg:
        return
    bin_dir = os.path.join(pkg, "bin")
    if not os.path.isdir(bin_dir):
        return
    dep_lib_dirs = []
    try:
        for dep in conanfile.dependencies.values():
            if dep.package_folder:
                lib_dir = os.path.join(dep.package_folder, "lib")
                if os.path.isdir(lib_dir):
                    dep_lib_dirs.append(lib_dir)
    except Exception:
        return
    if not dep_lib_dirs:
        return
    fixed = []
    for name in os.listdir(bin_dir):
        fp = os.path.join(bin_dir, name)
        if not os.path.isfile(fp) or not (os.stat(fp).st_mode & stat.S_IXUSR):
            continue
        r = subprocess.run(["file", fp], capture_output=True, text=True)
        if "Mach-O" not in r.stdout:
            continue
        for lib_path in dep_lib_dirs:
            r = subprocess.run(["install_name_tool", "-add_rpath", lib_path, fp],
                               capture_output=True, text=True)
            if r.returncode != 0:
                conanfile.output.warning("install_name_tool failed for %s: %s" % (name, r.stderr.strip()))
        fixed.append(name)
    if fixed:
        conanfile.output.info("Fixed macOS rpaths for: %s" % ", ".join(fixed))
HOOK_EOF

    "$CONAN" install ${CPP_SRC_DIR} ${CONAN_ARGS} "${CONAN_PROFILE_ARGS[@]}" ${CONAN_EXTRA} || { echo 'conan install failed'; exit 1; }
    ;;
  Linux*)
    if [ -f /etc/os-release ]; then
        OS_NAME=$(grep '^PRETTY_NAME=' /etc/os-release | cut -d '=' -f2 | tr -d '"')
    else
        OS_NAME="Linux"
    fi
    echo "Running on ${OS_NAME}"
    export CPU_TARGET=avx
    GCC_VERSION=`gcc -dumpversion`
    CONAN_ENV=()
    if [[ "${USE_TSAN:-OFF}" == "ON" ]]; then
      # Ordinary/build-context packages retain their declared GCC toolchain.
      # Scoped compiler_executables select Clang for Core and TSan packages.
      CONAN_ENV=(env CC=gcc CXX=g++)
    fi
    if [[ -n "${CONAN_HOST_PROFILE:-}" ]]; then
      # An explicit profile owns compiler/ABI selection (including Clang).
      "${CONAN_ENV[@]}" "$CONAN" install ${CPP_SRC_DIR} --output-folder conan --build=missing -s build_type=${CONAN_BUILD_TYPE} -s compiler.cppstd=20 -s:b compiler.cppstd=20 "${CONAN_PROFILE_ARGS[@]}" ${CONAN_EXTRA} || { echo 'conan install failed'; exit 1; }
    elif [[ `gcc -v 2>&1 | sed -n 's/.*\(--with-default-libstdcxx-abi\)=\(\w*\).*/\2/p'` == "gcc4" ]]; then
      "${CONAN_ENV[@]}" "$CONAN" install ${CPP_SRC_DIR} --output-folder conan --build=missing -s build_type=${CONAN_BUILD_TYPE} -s compiler.version=${GCC_VERSION} -s compiler.cppstd=20 -s:b compiler.cppstd=20 "${CONAN_PROFILE_ARGS[@]}" ${CONAN_EXTRA} || { echo 'conan install failed'; exit 1; }
    else
      "${CONAN_ENV[@]}" "$CONAN" install ${CPP_SRC_DIR} --output-folder conan --build=missing -s build_type=${CONAN_BUILD_TYPE} -s compiler.version=${GCC_VERSION} -s compiler.libcxx=libstdc++11 -s compiler.cppstd=20 -s:b compiler.cppstd=20 "${CONAN_PROFILE_ARGS[@]}" ${CONAN_EXTRA} || { echo 'conan install failed'; exit 1; }
    fi
    ;;
  *)
    echo "Cannot build on windows"
    ;;
esac

# Restore LD_LIBRARY_PATH/LD_PRELOAD/DYLD vars so downstream build steps can find shared libs
if [[ -n "${SAVED_LD_LIBRARY_PATH}" ]]; then
    export LD_LIBRARY_PATH="${SAVED_LD_LIBRARY_PATH}"
fi
if [[ -n "${SAVED_LD_PRELOAD}" ]]; then
    export LD_PRELOAD="${SAVED_LD_PRELOAD}"
fi
if [[ -n "${SAVED_DYLD_LIBRARY_PATH}" ]]; then
    export DYLD_LIBRARY_PATH="${SAVED_DYLD_LIBRARY_PATH}"
fi
if [[ -n "${SAVED_DYLD_INSERT_LIBRARIES}" ]]; then
    export DYLD_INSERT_LIBRARIES="${SAVED_DYLD_INSERT_LIBRARIES}"
fi

popd

mkdir -p ${ROOT_DIR}/internal/core/output/lib
mkdir -p ${ROOT_DIR}/internal/core/output/include

pushd ${ROOT_DIR}/cmake_build/thirdparty
if command -v rustup >/dev/null 2>&1; then
    # Corrosion selects this exact toolchain; an existing cargo from an older
    # builder image does not satisfy the storage bridge's Rust requirement.
    if ! rustup run 1.95.0 rustc --version >/dev/null 2>&1; then
        rustup toolchain install 1.95.0 --profile minimal || { echo 'rust 1.95.0 install failed'; exit 1; }
    fi
else
    bash -c "curl https://sh.rustup.rs -sSf | sh -s -- --default-toolchain=1.95.0 -y" || { echo 'rustup install failed'; exit 1;}
    source $HOME/.cargo/env
fi

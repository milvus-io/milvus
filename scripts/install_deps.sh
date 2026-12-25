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

# Milvus Development Dependencies Installation Script
#
# Supported platforms:
#   - macOS 12, 13, 14, 15 (Intel and Apple Silicon)
#   - Ubuntu 20.04, 22.04, 24.04
#   - Rocky Linux 9
#   - Amazon Linux 2023
#
# Compiler requirements:
#   - macOS: LLVM/Clang 15-17
#   - Linux: GCC 11-14 (GCC >= 13 for the GPU build, cuVS >= 26.10; installed on Ubuntu)
#
# Usage:
#   ./scripts/install_deps.sh
#
# After installation, build with:
#   make

set -e

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

print_info() {
    echo -e "${GREEN}[INFO]${NC} $1"
}

print_warn() {
    echo -e "${YELLOW}[WARN]${NC} $1"
}

print_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

# Minimum version requirements
# cuVS >= 26.10 (GPU build) pulls in RAPIDS.cmake, which needs CMake >= 4.0 (knowhere asks for 4.3).
MIN_CMAKE_VERSION="4.3"
CMAKE_INSTALL_VERSION="4.3.0"
MIN_GO_VERSION="1.21"
CONAN_VERSION="2.25.1"
RUST_VERSION="1.94.1"

#######################################
# Check if a command exists
#######################################
command_exists() {
    command -v "$1" &> /dev/null
}

#######################################
# Compare version strings
# Returns 0 if $1 >= $2
#######################################
version_ge() {
    [ "$(printf '%s\n' "$2" "$1" | sort -V | head -n1)" = "$2" ]
}

#######################################
# Ubuntu: ensure GCC >= GCC_MIN_VERSION is the default compiler.
# cuVS >= 26.10 (GPU build) needs a C++20 standard library with <format>,
# i.e. GCC >= 13. Ubuntu 20.04/22.04 only ship older GCC, so GCC 13 comes
# from ppa:ubuntu-toolchain-r/test.
#######################################
GCC_MIN_VERSION="${GCC_MIN_VERSION:-13}"
install_recent_gcc_ubuntu() {
    local ubuntu_version="$1"
    local current
    current=$(gcc -dumpversion 2>/dev/null | cut -d. -f1)
    if [ -n "$current" ] && version_ge "$current" "$GCC_MIN_VERSION"; then
        print_info "GCC ${current} satisfies >= ${GCC_MIN_VERSION}"
        return
    fi

    case "$ubuntu_version" in
        20.04|22.04)
            print_info "Installing GCC ${GCC_MIN_VERSION} from ppa:ubuntu-toolchain-r/test..."
            sudo apt-get install -y software-properties-common
            sudo add-apt-repository -y ppa:ubuntu-toolchain-r/test
            sudo apt-get update
            ;;
    esac

    sudo apt-get install -y "gcc-${GCC_MIN_VERSION}" "g++-${GCC_MIN_VERSION}"
    # Make it the default so `conan profile detect` and CMake pick it up.
    # Some hosts already register g++ as a slave of the gcc alternative; then g++ cannot
    # be installed as its own master. Try the linked (slave) form first, which also works
    # when no gcc alternative exists yet, and fall back to independent alternatives.
    # --set pins the choice even if an existing alternative has a higher priority.
    if sudo update-alternatives --install /usr/bin/gcc gcc "/usr/bin/gcc-${GCC_MIN_VERSION}" "${GCC_MIN_VERSION}0" \
        --slave /usr/bin/g++ g++ "/usr/bin/g++-${GCC_MIN_VERSION}"; then
        sudo update-alternatives --set gcc "/usr/bin/gcc-${GCC_MIN_VERSION}"
    else
        sudo update-alternatives --install /usr/bin/gcc gcc "/usr/bin/gcc-${GCC_MIN_VERSION}" "${GCC_MIN_VERSION}0"
        sudo update-alternatives --install /usr/bin/g++ g++ "/usr/bin/g++-${GCC_MIN_VERSION}" "${GCC_MIN_VERSION}0"
        sudo update-alternatives --set gcc "/usr/bin/gcc-${GCC_MIN_VERSION}"
        sudo update-alternatives --set g++ "/usr/bin/g++-${GCC_MIN_VERSION}"
    fi
    print_info "Default compiler is now $(gcc --version | head -n1)"
}

#######################################
# Install Rust
#######################################
install_rust() {
    if command_exists cargo; then
        print_info "Rust already installed, ensuring version ${RUST_VERSION}..."
        rustup install ${RUST_VERSION}
        rustup default ${RUST_VERSION}
    else
        print_info "Installing Rust ${RUST_VERSION}..."
        curl https://sh.rustup.rs -sSf | sh -s -- --default-toolchain=${RUST_VERSION} -y || {
            print_error "Rust installation failed"
            exit 1
        }
        source "$HOME/.cargo/env"
    fi
}

#######################################
# Install CMake if version is too old
#######################################
install_cmake_linux() {
    local current_version=""
    if command_exists cmake; then
        current_version=$(cmake --version | head -1 | grep -oE '[0-9]+\.[0-9]+')
    fi

    if [ -z "$current_version" ] || ! version_ge "$current_version" "$MIN_CMAKE_VERSION"; then
        print_info "Installing CMake >= ${MIN_CMAKE_VERSION}..."
        local arch=$(uname -m)
        wget -qO- "https://github.com/Kitware/CMake/releases/download/v${CMAKE_INSTALL_VERSION}/cmake-${CMAKE_INSTALL_VERSION}-linux-${arch}.tar.gz" | \
            sudo tar --strip-components=1 -xz -C /usr/local
        # An older cmake earlier on PATH (e.g. /usr/bin) would shadow /usr/local/bin/cmake.
        hash -r
        local installed
        installed=$(cmake --version | head -1 | grep -oE '[0-9]+\.[0-9]+')
        if ! version_ge "$installed" "$MIN_CMAKE_VERSION"; then
            print_error "CMake ${installed} on PATH ($(command -v cmake)) is older than ${MIN_CMAKE_VERSION}; /usr/local/bin must come first in PATH."
            exit 1
        fi
    else
        print_info "CMake ${current_version} already installed"
    fi
}

#######################################
# Install Conan package manager
#######################################
install_conan() {
    print_info "Installing Conan ${CONAN_VERSION}..."

    local pip_cmd=""
    if command_exists pip3; then
        pip_cmd="pip3"
    elif command_exists pip; then
        pip_cmd="pip"
    else
        print_error "pip not found. Please install Python 3 with pip."
        exit 1
    fi

    # Try direct user install first (works on Ubuntu 20.04/22.04)
    if $pip_cmd install --user "conan==${CONAN_VERSION}" 2>/dev/null; then
        :
    else
        # Ubuntu 24.04+ enforces PEP 668 — use an isolated venv instead
        print_info "System pip blocked (PEP 668). Installing Conan in isolated venv..."
        local venv_dir="${HOME}/.venv/conan"
        python3 -m venv "$venv_dir"
        "$venv_dir/bin/pip" install "conan==${CONAN_VERSION}"
        # Expose the binary via ~/.local/bin
        mkdir -p "${HOME}/.local/bin"
        ln -sf "$venv_dir/bin/conan" "${HOME}/.local/bin/conan"
    fi

    # Add local bin to PATH if not already there
    if [[ ":$PATH:" != *":$HOME/.local/bin:"* ]]; then
        export PATH="$HOME/.local/bin:$PATH"
        print_info "Added ~/.local/bin to PATH"
    fi
}

#######################################
# macOS: Detect best available LLVM version
#######################################
detect_llvm_version() {
    # Try versions from newest to oldest
    for version in 17 16 15 14; do
        if brew list llvm@${version} &>/dev/null; then
            echo $version
            return 0
        fi
    done
    echo ""
}

#######################################
# macOS: Install dependencies
#######################################
install_mac_deps() {
    print_info "Installing macOS dependencies..."

    # Check for Homebrew
    if ! command_exists brew; then
        print_error "Homebrew not found. Please install from https://brew.sh"
        exit 1
    fi

    # Install Xcode command line tools if needed
    if ! xcode-select -p &>/dev/null; then
        print_info "Installing Xcode command line tools..."
        xcode-select --install
        print_warn "Please complete Xcode tools installation and re-run this script"
        exit 0
    fi

    # Detect architecture
    local arch=$(uname -m)
    print_info "Detected architecture: ${arch}"

    # Detect or install LLVM
    local llvm_version=$(detect_llvm_version)
    if [ -z "$llvm_version" ]; then
        # Install LLVM 17 as default (good balance of features and stability)
        print_info "Installing LLVM 17..."
        brew install llvm@17
        llvm_version=17
    else
        print_info "Using existing LLVM ${llvm_version}"
    fi

    # Core build dependencies
    print_info "Installing core dependencies..."
    brew install --quiet \
        libomp \
        cmake \
        ninja \
        ccache \
        pkg-config \
        zip \
        unzip \
        grep

    # Architecture-specific dependencies
    if [[ "$arch" == "arm64" ]]; then
        print_info "Installing Apple Silicon specific dependencies..."
        brew install --quiet openssl librdkafka
    fi

    # Create symlink for LLVM (for scripts that expect /usr/local/opt/llvm)
    # Note: setenv.sh detects LLVM version directly, so symlink is optional
    local llvm_prefix=$(brew --prefix llvm@${llvm_version})
    local target_link="/usr/local/opt/llvm"
    if [[ "$arch" == "arm64" ]]; then
        target_link="/opt/homebrew/opt/llvm"
    fi

    if [ ! -L "$target_link" ] || [ "$(readlink "$target_link")" != "$llvm_prefix" ]; then
        print_info "Creating LLVM symlink (may require sudo)..."
        if sudo -n true 2>/dev/null; then
            sudo rm -f "$target_link" 2>/dev/null || true
            sudo ln -sf "$llvm_prefix" "$target_link"
        else
            print_warn "Skipping LLVM symlink creation (no sudo access). Build will still work."
        fi
    fi

    # Install Conan
    install_conan

    # Install Rust
    install_rust

    print_info "macOS dependencies installed successfully!"
    print_info "LLVM version: ${llvm_version}"
    print_info ""
    print_info "To build Milvus, run: make"
}

#######################################
# Ubuntu: Detect version
#######################################
detect_ubuntu_version() {
    if [ -f /etc/os-release ]; then
        . /etc/os-release
        echo "$VERSION_ID"
    else
        echo ""
    fi
}

#######################################
# Ubuntu: Install dependencies
#######################################
install_ubuntu_deps() {
    local ubuntu_version=$(detect_ubuntu_version)
    print_info "Detected Ubuntu ${ubuntu_version}"

    # Update package lists
    sudo apt-get update

    # Base packages for all Ubuntu versions
    local base_packages=(
        wget curl ca-certificates gnupg2
        git make ninja-build ccache
        libssl-dev zlib1g-dev zip unzip
        lcov libtool m4 autoconf automake
        python3 python3-pip python3-venv
        pkg-config uuid-dev libaio-dev
        libgoogle-perftools-dev
    )

    # Version-specific GCC and clang-format. CI runs the cpp format checker on
    # ubuntu22.04 with clang-format-15, so 22.04 must install that exact version.
    local gcc_packages=()
    local clang_format_package=""

    case "$ubuntu_version" in
        20.04)
            gcc_packages=(g++ gcc gfortran)
            clang_format_package="clang-format-12 clang-tidy-12"
            ;;
        22.04)
            gcc_packages=(g++ gcc gfortran g++-11 gcc-11)
            clang_format_package="clang-format-15 clang-tidy-15"
            ;;
        24.04)
            gcc_packages=(g++ gcc gfortran g++-13 gcc-13)
            clang_format_package="clang-format-18 clang-tidy-18"
            ;;
        *)
            print_warn "Ubuntu ${ubuntu_version} not explicitly supported, using default packages"
            gcc_packages=(g++ gcc gfortran)
            clang_format_package="clang-format clang-tidy"
            ;;
    esac

    print_info "Installing packages..."
    sudo apt-get install -y "${base_packages[@]}" "${gcc_packages[@]}" $clang_format_package

    # GCC >= 13 (required by cuVS >= 26.10 for the GPU build)
    install_recent_gcc_ubuntu "$ubuntu_version"

    # Install CMake if needed
    install_cmake_linux

    # Install Conan
    install_conan

    # Install Rust
    install_rust

    print_info "Ubuntu dependencies installed successfully!"
    print_info ""
    print_info "To build Milvus, run: make"
}

#######################################
# Rocky Linux: Detect version
#######################################
detect_rocky_version() {
    if [ -f /etc/os-release ]; then
        . /etc/os-release
        echo "${VERSION_ID%%.*}"
    else
        echo ""
    fi
}

#######################################
# Rocky Linux: Install dependencies
#######################################
install_rocky_deps() {
    local rocky_version=$(detect_rocky_version)
    print_info "Detected Rocky Linux ${rocky_version}"

    if [ "$rocky_version" -lt 9 ]; then
        print_error "Rocky Linux ${rocky_version} is no longer supported. Please upgrade to Rocky Linux 9+."
        exit 1
    fi

    # Enable EPEL and CRB repositories
    sudo dnf install -y epel-release dnf-plugins-core
    sudo dnf config-manager --set-enabled crb

    # Rocky 9 ships with GCC 11 by default — no toolset needed
    print_info "Installing GCC and build dependencies for Rocky ${rocky_version}..."
    sudo dnf install -y \
        gcc gcc-c++ gcc-gfortran \
        wget curl which git make ninja-build \
        automake python3-devel python3-pip \
        libaio libuuid-devel \
        zip unzip ccache lcov libtool m4 autoconf

    # Install clang-tools for formatting
    sudo dnf install -y clang-tools-extra || sudo dnf install -y clang

    # Install CMake if needed
    install_cmake_linux

    # Install Conan
    install_conan

    # Configure Conan profile to match the active GCC toolset
    local gcc_ver
    gcc_ver=$(gcc -dumpversion 2>/dev/null | cut -d. -f1)
    if [ -n "$gcc_ver" ]; then
        print_info "Configuring Conan profile for GCC ${gcc_ver}..."
        conan profile detect --force 2>/dev/null || true
    fi

    # Install Rust
    install_rust

    print_info "Rocky Linux dependencies installed successfully!"
    print_info ""
    print_info "To build Milvus, run: make"
}

#######################################
# Amazon Linux: Install dependencies
#######################################
install_amazon_linux_deps() {
    print_info "Detected Amazon Linux"

    # Install base packages
    sudo dnf install -y \
        wget curl which git make ninja-build \
        gcc gcc-c++ gcc-gfortran \
        automake python3-devel python3-pip \
        libaio libuuid-devel \
        zip unzip ccache libtool m4 autoconf \
        openssl-devel zlib-devel

    # Install CMake if needed
    install_cmake_linux

    # Install Conan
    install_conan

    # Install Rust
    install_rust

    print_info "Amazon Linux dependencies installed successfully!"
    print_info ""
    print_info "To build Milvus, run: make"
}

#######################################
# CentOS: Install dependencies (legacy support)
#######################################
install_centos_deps() {
    print_info "Detected CentOS (legacy support)"
    print_warn "CentOS is EOL. Consider migrating to Rocky Linux."

    # Try to use similar approach to Rocky
    sudo yum install -y epel-release centos-release-scl-rh || true

    sudo yum install -y \
        wget curl which git make \
        automake python3-devel python3-pip \
        devtoolset-11-gcc devtoolset-11-gcc-c++ devtoolset-11-gcc-gfortran devtoolset-11-libatomic-devel \
        llvm-toolset-11.0-clang llvm-toolset-11.0-clang-tools-extra \
        libaio libuuid-devel \
        zip unzip ccache lcov libtool m4 autoconf automake

    # Enable devtoolset
    echo "source scl_source enable devtoolset-11" | sudo tee /etc/profile.d/devtoolset-11.sh
    echo "source scl_source enable llvm-toolset-11.0" | sudo tee /etc/profile.d/llvm-toolset-11.sh
    echo "export CLANG_TOOLS_PATH=/opt/rh/llvm-toolset-11.0/root/usr/bin" | sudo tee -a /etc/profile.d/llvm-toolset-11.sh
    source /etc/profile.d/devtoolset-11.sh
    source /etc/profile.d/llvm-toolset-11.sh

    # Install CMake if needed
    install_cmake_linux

    # Install Conan
    install_conan

    # Install Rust
    install_rust

    print_info "CentOS dependencies installed successfully!"
}

#######################################
# Detect Linux distribution
#######################################
detect_linux_distro() {
    if [ -f /etc/os-release ]; then
        . /etc/os-release
        echo "$ID"
    elif [ -f /etc/centos-release ]; then
        echo "centos"
    else
        echo "unknown"
    fi
}

#######################################
# Main: Install dependencies based on OS
#######################################
main() {
    print_info "Milvus Development Dependencies Installer"
    print_info "=========================================="

    # Check for Go first
    if ! command_exists go; then
        print_error "Go not found. Please install Go >= ${MIN_GO_VERSION} first."
        print_info "Download from: https://go.dev/dl/"
        exit 1
    fi

    # Check Go version
    local go_version=$(go version | grep -oE 'go[0-9]+\.[0-9]+' | sed 's/go//')
    if ! version_ge "$go_version" "$MIN_GO_VERSION"; then
        print_error "Go version ${go_version} is too old. Please install Go >= ${MIN_GO_VERSION}"
        exit 1
    fi
    print_info "Go version: ${go_version}"

    # Detect OS and install dependencies
    local os_type=$(uname -s)
    case "$os_type" in
        Darwin)
            install_mac_deps
            ;;
        Linux)
            local distro=$(detect_linux_distro)
            case "$distro" in
                ubuntu|debian)
                    install_ubuntu_deps
                    ;;
                rocky|almalinux)
                    install_rocky_deps
                    ;;
                amzn)
                    install_amazon_linux_deps
                    ;;
                centos|rhel)
                    install_centos_deps
                    ;;
                *)
                    print_error "Unsupported Linux distribution: ${distro}"
                    print_info "Supported distributions: Ubuntu, Rocky Linux, Amazon Linux, CentOS"
                    exit 1
                    ;;
            esac
            ;;
        *)
            print_error "Unsupported operating system: ${os_type}"
            exit 1
            ;;
    esac
}

main "$@"

# Development

This document will help to set up your Milvus development environment and to run tests. Please [file an issue](https://github.com/milvus-io/milvus/issues/new/choose) if there's a problem.

# Table of contents

- [Development](#development)
- [Table of contents](#table-of-contents)
  - [Quick Start](#quick-start)
  - [Building Milvus with Docker](#building-milvus-with-docker)
  - [Building Milvus on a local OS/shell environment](#building-milvus-on-a-local-osshell-environment)
    - [Hardware Requirements](#hardware-requirements)
    - [Software Requirements](#software-requirements)
      - [Supported Platforms](#supported-platforms)
      - [Prerequisites](#prerequisites)
      - [Installing Dependencies](#installing-dependencies)
      - [Caveats](#caveats)
      - [CMake \& Conan](#cmake--conan)
      - [Go](#go)
      - [Docker \& Docker Compose](#docker--docker-compose)
    - [Building Milvus](#building-milvus)
  - [A Quick Start for Testing Milvus](#a-quick-start-for-testing-milvus)
    - [Pre-submission Verification](#pre-submission-verification)
    - [Unit Tests](#unit-tests)
    - [Code coverage](#code-coverage)
    - [E2E Tests](#e2e-tests)
      - [Run with shared test configuration](#run-with-shared-test-configuration)
    - [Test on local branch](#test-on-local-branch)
      - [With Linux and MacOS](#with-linux-and-macos)
      - [With docker](#with-docker)
  - [GitHub Flow](#github-flow)
  - [FAQs](#faqs)

## Quick Start

For a clean machine, you can build Milvus with just 2 commands:

```bash
# Step 1: Install the Go version specified in go.mod, then install all dependencies
./scripts/install_deps.sh

# Step 2: Build Milvus
make
```

The compiled binary will be at `bin/milvus`.

On Linux, use `make install WITH_SSL=system` in a fresh build tree to use
the distribution's OpenSSL 3 development package and shared libraries.
If you also set `MILVUS_FIPS_ENABLED=ON`, supply a prebuilt s2n with private
AWS-LC FIPS and its headers on the build host, plus the OpenSSL FIPS provider
in the runtime image. See [System OpenSSL on Linux](docs/design-docs/design_docs/20261126-openssl-fips-provider.md#system-openssl-on-linux).

## Building Milvus with Docker

Our official Milvus versions are releases as Docker images. To build Milvus Docker on your own, please follow [these instructions](https://github.com/milvus-io/milvus/blob/master/build/README.md).

## Building Milvus on a local OS/shell environment

The details below outline the hardware and software requirements for building on Linux and MacOS.

### Hardware Requirements

The following specification (either physical or virtual machine resources) is recommended for Milvus to build and run from source code.

```yaml
- 8GB of RAM
- 50GB of free disk space
```

### Software Requirements

#### Supported Platforms

| Platform | Versions | Architecture | Notes |
|----------|----------|--------------|-------|
| macOS | 12, 13, 14, 15 | Intel (x86_64), Apple Silicon (arm64) | Requires Homebrew |
| Ubuntu | 20.04, 22.04, 24.04 | x86_64, arm64 | |
| Rocky Linux | 9 | x86_64, arm64 | RHEL compatible |
| Amazon Linux | 2023 | x86_64, arm64 | |
| CentOS | 7 (legacy) | x86_64 | EOL, use Rocky Linux instead |

#### Prerequisites

**Compiler Requirements:**

| Platform | Compiler | Supported Versions |
|----------|----------|-------------------|
| macOS | LLVM/Clang | 19-23 |
| Linux | GCC | 12-16 (also clang 19-23) |

**Tool Requirements:**

| Tool | Minimum Version | Notes |
|------|----------------|-------|
| Go | See [go.mod](go.mod) | Required. Install from https://go.dev/dl/ |
| CMake | 3.26 | Auto-installed by install_deps.sh |
| Conan | 2.33.0 | Auto-installed by install_deps.sh |
| Rust | 1.94 | Auto-installed by install_deps.sh |

### Compiler Setup

You can use Vscode to integrate C++ and Go together. Please replace user.settings file with below configs:

```json
{
    "go.toolsEnvVars": {
        "PKG_CONFIG_PATH": "${env:PKG_CONFIG_PATH}:${workspaceFolder}/internal/core/output/lib/pkgconfig:${workspaceFolder}/internal/core/output/lib64/pkgconfig",
        "LD_LIBRARY_PATH": "${env:LD_LIBRARY_PATH}:${workspaceFolder}/internal/core/output/lib:${workspaceFolder}/internal/core/output/lib64",
        "RPATH": "${env:RPATH}:${workspaceFolder}/internal/core/output/lib:${workspaceFolder}/internal/core/output/lib64"
    },
    "go.testEnvVars": {
        "PKG_CONFIG_PATH": "${env:PKG_CONFIG_PATH}:${workspaceFolder}/internal/core/output/lib/pkgconfig:${workspaceFolder}/internal/core/output/lib64/pkgconfig",
        "LD_LIBRARY_PATH": "${env:LD_LIBRARY_PATH}:${workspaceFolder}/internal/core/output/lib:${workspaceFolder}/internal/core/output/lib64",
        "RPATH": "${env:RPATH}:${workspaceFolder}/internal/core/output/lib:${workspaceFolder}/internal/core/output/lib64"
    },
    "go.buildFlags": [
        "-ldflags=-r=${workspaceFolder}/internal/core/output/lib"
    ],
    "terminal.integrated.env.linux": {
        "PKG_CONFIG_PATH": "${env:PKG_CONFIG_PATH}:${workspaceFolder}/internal/core/output/lib/pkgconfig:${workspaceFolder}/internal/core/output/lib64/pkgconfig",
        "LD_LIBRARY_PATH": "${env:LD_LIBRARY_PATH}:${workspaceFolder}/internal/core/output/lib:${workspaceFolder}/internal/core/output/lib64",
        "RPATH": "${env:RPATH}:${workspaceFolder}/internal/core/output/lib:${workspaceFolder}/internal/core/output/lib64"
    },
    "go.useLanguageServer": true,
    "gopls": {
        "formatting.gofumpt": true
    },
    "go.formatTool": "gofumpt",
    "go.lintTool": "golangci-lint",
    "go.testTags": "test,dynamic",
    "go.testTimeout": "10m"
}
```

#### Installing Dependencies

In the Milvus repository root, simply run:

```bash
./scripts/install_deps.sh
```

This script will:
- Detect your OS and version automatically
- Install the appropriate compiler (LLVM on macOS, GCC on Linux)
- Install CMake, Ninja, ccache, and other build tools
- Install Conan package manager
- Install Rust toolchain

#### Caveats

- [Google Test](https://github.com/google/googletest.git) is automatically cloned from GitHub, which in some case could conflict with your local google test library.

Once you have finished, confirm that the compiler is installed:

```shell
# On macOS
clang --version

# On Linux
gcc --version
```

#### CMake & Conan

The algorithm library of Milvus, Knowhere is written in c++. CMake is required in the Milvus compilation. If you don't have it, please follow the instructions in the [Installing CMake](https://cmake.org/install/).

Confirm that cmake is available:

```shell
cmake --version
```

Note: CMake 3.26 or higher is required to build Milvus.

Milvus uses Conan to manage third-party dependencies for c++.

Install Conan:

```shell
pip install conan==2.33.0
```

##### Working on master and release-2.5 / release-2.6 on the same machine

The release-2.5 and release-2.6 branches still use Conan 1.x, while master
requires Conan 2.x. If you switch between branches on the same machine, keep
Conan 2.x as your default `conan` and install Conan 1.x alongside with a
`-1` suffix via `pipx`:

```shell
# Default conan stays 2.x (as above)
pipx install conan==2.33.0

# Add Conan 1.x for release-2.5 / release-2.6 work
pipx install conan==1.66.0 --suffix=-1
```

Then build as usual:

```shell
# master: uses the default conan (2.x), no override needed
make

# release-2.5 / release-2.6: point at the 1.x binary
CONAN_CMD=conan-1 make

# Or export once per shell session:
#   export CONAN_CMD=conan-1
#   make
```

If `CONAN_CMD` is unset, the build scripts fall back to the default `conan`
binary on your `PATH`, preserving the existing behavior.

#### Go

Milvus is written in [Go](http://golang.org/). If you don't have a Go development environment, please follow the instructions in the [Go Getting Started guide](https://golang.org/doc/install).

Confirm that your `GOPATH` and `GOBIN` environment variables are correctly set as detailed in [How to Write Go Code](https://golang.org/doc/code.html) before proceeding.

```shell
go version
```

The `go` directive in [go.mod](go.mod) sets the minimum Go version for this
branch. Install the version specified there before building Milvus.

With `GOTOOLCHAIN=auto`, Go can download and switch to a newer toolchain when
required. For offline builds or `GOTOOLCHAIN=local`, install a toolchain that
meets the requirement yourself. See [Go toolchain selection](https://go.dev/doc/toolchain#select).

#### Docker & Docker Compose

Milvus depends on etcd, Pulsar and MinIO. Using Docker Compose to manage these is an easy way in local development. To install Docker and Docker Compose in your development environment, follow the instructions from the Docker website below:

- Docker: <https://docs.docker.com/get-docker/>
- Docker Compose: <https://docs.docker.com/compose/install/>

### Building Milvus

(Note: if you are building Milvus on an operating system that uses large memory page size, ensure the MILVUS_JEMALLOC_LG_PAGE configuration variable is adjusted in the build script. For step-by-step guidance, refer to the FAQs section.)

To build the Milvus project, run the following command:

```shell
make
```

When switching an existing GPU build to CPU, run `make clean` before rebuilding to remove cached CUDA and cuVS settings and previous build outputs.

Milvus uses `conan` to manage 3rd-party dependencies. `conan` will check the consistency of these dependencies every time you run `make`. This process can take a considerable amount of time, especially if the network is poor. If you make sure that the 3rd-party dependencies are consistent, you can use the following command to skip this step:

```shell
make SKIP_3RDPARTY=1
```

If this command succeeds, you will now have an executable at `bin/milvus` in your Milvus project directory.

If you want to run the `bin/milvus` executable on the host machine, you need to set `LD_LIBRARY_PATH` temporarily:

```shell
# Linux
LD_LIBRARY_PATH=./internal/core/output/lib:lib:$LD_LIBRARY_PATH ./bin/milvus

# macOS
DYLD_LIBRARY_PATH=./internal/core/output/lib:lib:$DYLD_LIBRARY_PATH ./bin/milvus
```

If you want to update proto file before `make`, we can use the following command:

```shell
make generated-proto-go
```

If you want to know more, you can read Makefile.

#### Building with a specific compiler version (gcc 12-16 / clang 19-23)

Milvus C++ is validated across the gcc-12..16 / clang-19..23 toolchain matrix (see the
`try-build` workflow and the [conanfiles BUILD_MATRIX](https://github.com/milvus-io/conanfiles/blob/master/BUILD_MATRIX.md)).
The build system selects the compiler once via `WITH_COMPILER`, which exports
`CC`/`CXX` and the matching `CONAN_EXTRA` at the start of the build
(`scripts/select_compiler.sh`). The compiler binaries must be installed and
reachable under their versioned names (`gcc-N`/`g++-N` on Linux, `llvm@N` via
Homebrew on macOS). Because Conan and name-calling build tools resolve the
compiler by its **generic name** (`gcc`/`g++` or `clang`/`clang++`) and ignore
`CC`/`CXX`, that generic name must also point at the requested version
(`update-alternatives`, or the compiler's bin dir prepended to `PATH`);
`scripts/select_compiler.sh` verifies this and fails fast otherwise.

Linux (gcc-16):

```bash
sudo apt-get install gcc-16 g++-16
sudo update-alternatives --install /usr/bin/gcc gcc /usr/bin/gcc-16 100
sudo update-alternatives --install /usr/bin/g++ g++ /usr/bin/g++-16 100

make milvus WITH_COMPILER=gcc-16
```

Linux (clang-19):

```bash
sudo apt-get install clang-19 libomp-19-dev
sudo update-alternatives --install /usr/bin/clang clang /usr/bin/clang-19 100
sudo update-alternatives --install /usr/bin/clang++ clang++ /usr/bin/clang++-19 100

make milvus WITH_COMPILER=clang-19
```

macOS (clang-23):

```bash
brew install llvm@23

make milvus WITH_COMPILER=clang-23
```

`WITH_COMPILER` translates `gcc-N` into:

```bash
export CC=/usr/bin/gcc-N
export CXX=/usr/bin/g++-N
export CONAN_EXTRA="-s compiler=gcc -s compiler.version=N -s compiler.libcxx=libstdc++11"
```

and `clang-N` into the analogous clang/clang++ paths (Homebrew on macOS, with
`libc++` as the libcxx on macOS). `WITH_COMPILER` appends its `-s` settings to
an already-set `CONAN_EXTRA` rather than replacing it, so extra conan args
(such as `-c tools.build:jobs=2`) survive. The script is source-only
(`source scripts/select_compiler.sh`); running it directly exits with an error.
Its parsing and failure modes are covered by `scripts/tests/test_select_compiler.py`.

For full control, you can still set the variables yourself instead of using
`WITH_COMPILER`:

| Variable | Purpose |
|---|---|
| `CONAN_REQUIRED_VERSION` | Overrides the hardcoded conan 2.33.0 pin in `scripts/3rdparty_build.sh`. Needed to express `gcc-16`/`clang-22`/`clang-23` settings, which conan 2.33.0 is the first to know. |
| `CONAN_EXTRA` | Appended to every `conan install`: `-s compiler=... -s compiler.version=... -s compiler.libcxx=...` to select the dependency toolchain. |
| `CC` / `CXX` | The actual compilers used by CMake and the conan recipes. |

The requested compiler must be reachable under its generic name on `PATH`
(`gcc`/`g++` or `clang`/`clang++`) — Conan resolves those names, not `gcc-16`.

Linux (gcc-16), manual:

```bash
# Make gcc/g++ resolve to gcc-16 (update-alternatives, or prepend its bin dir to PATH)
sudo update-alternatives --install /usr/bin/gcc gcc /usr/bin/gcc-16 100
sudo update-alternatives --install /usr/bin/g++ g++ /usr/bin/g++-16 100

export CONAN_REQUIRED_VERSION=2.33.0
export CONAN_EXTRA="-s compiler=gcc -s compiler.version=16 -s compiler.libcxx=libstdc++11"
export CC=gcc CXX=g++
make build-cpp
```

macOS (clang-23), manual:

```bash
brew install llvm@23

export CC=/opt/homebrew/opt/llvm@23/bin/clang
export CXX=/opt/homebrew/opt/llvm@23/bin/clang++
export CONAN_REQUIRED_VERSION=2.33.0
export CONAN_EXTRA="-s compiler=clang -s compiler.version=23 -s compiler.libcxx=libc++"
make build-cpp
```

Notes:

- `make build-cpp` compiles only the C++ library; `make` additionally builds the Go
  server and the pyudf runtime.
- For a Debug build of the C++ part, keep the Conan dependency graph at Release to
  avoid exhausting disk (every dependency's DWARF debug info is huge): export
  `CONAN_BUILD_TYPE=Release` so only `milvus_core` builds with the requested type.
- On macOS, `scripts/setenv.sh` honors a preset `CC`/`CXX` only when they are a
  Homebrew LLVM clang (`*/llvm*/bin/clang`); macOS/gcc is not supported by the C++ build.

#### GPU builds (WITH_GPU=ON)

A GPU build needs three things on top of the CPU prerequisites, because the
GPU backend is **cuVS** (knowhere's GPU index library) built from source:

1. **The CUDA host compiler must match the C++ toolchain — GPU builds only.**
   `nvcc` is not a standalone compiler: for the CPU-side code inside `.cu`
   files it invokes a host compiler, selected by `CUDAHOSTCXX`. If it is
   unset, CMake does not pass `-ccbin` to `nvcc`, and `nvcc` falls back to
   the default `gcc`/`g++` on `PATH`, which may be a different version than
   the compiler the C++ side was built with. `scripts/core_build.sh` derives
   `CMAKE_CUDA_HOST_COMPILER` from `CUDAHOSTCXX` (falling back to `CXX`)
   **only when `WITH_GPU=ON`**; CPU builds do not set it. `WITH_COMPILER`
   exports the same `CXX` that this derivation uses, so `make milvus
   WITH_GPU=ON WITH_COMPILER=gcc-15` is consistent by construction; building
   manually, export it too:

   ```bash
   export CUDAHOSTCXX=/usr/bin/g++-15
   make milvus WITH_GPU=ON
   ```

2. **cuVS compiles its CUDA kernels with `-Werror` forwarded to nvcc's host
   compiler**, so warnings like `-Wformat-truncation` become hard errors with
   newer GCC hosts (e.g. gcc-15). `scripts/core_build.sh` exports
   `NVCC_APPEND_FLAGS="-Xcompiler=-Wno-error=format-truncation"` for GPU
   builds (appending to a caller-provided value if any); the flag is harmless
   for a clang host compiler.

3. **The `cuda-tile` Python package is required only when the cuVS backend
   is enabled.** cuVS uses the **cuTile** kernel generator (`import
   cuda.tile`) and fails configuration if it is missing when the CUDA toolkit
   is 13.1+. cuVS is the default GPU backend (`WITH_GPU=ON` with the default
   `index_engine=knowhere`); the Cardinal engine compiles its own CUDA
   kernels and does not need cuTile. Install it into the same Python
   interpreter that CMake probes (the default `python3` on `PATH`,
   `/usr/bin/python3.12` on the GPU host):

   ```bash
   python3 -m pip install 'cuda-tile[tileiras]'
   ```

   The GPU builder images (`build/docker/builder/gpu/*/Dockerfile`) already
   install it into their Python 3.12. Note cuTile targets Blackwell and
   Ampere/Ada GPUs; Hopper support is pending upstream.

## A Quick Start for Testing Milvus

### Pre-submission Verification

Pre-submission verification provides a battery of checks and tests to give your pull request the best chance of being accepted. Developers need to run as many verification tests as possible locally.

To run all pre-submission verification tests, use this command:

```shell
make verifiers
```

### Unit Tests

It is required that all pull request candidates should pass all Milvus unit tests.

Before running unit tests, you need to first bring up the Milvus deployment environment.
You may set up a local docker environment with our docker compose yaml file to start unit testing.
For Apple Silicon users (Apple M1):

```shell
cd deployments/docker/dev
docker compose -f docker-compose-apple-silicon.yml up -d
cd ../../../
make unittest
```

The Apple Silicon compose file uses the Milvus Harbor Docker Hub proxy for
Pulsar by default. To pull Pulsar directly from Docker Hub instead, set
`PULSAR_IMAGE=milvusdb/pulsar:v2.8.2-m1`.

For others:

```shell
cd deployments/docker/dev
docker compose up -d
cd ../../../
make unittest
```

To run only cpp test:

```shell
make test-cpp
```

To run only go test:

```shell
make test-go
```

To run a single test case (TestSearchTask in /internal/proxy directory, for example):

```shell
source scripts/setenv.sh && go test -v ./internal/proxy/ -test.run TestSearchTask
```

If using Mac with M1 chip

```
source scripts/setenv.sh && go test -tags=dynamic -v ./internal/proxy/ -test.run TestSearchTask
```

### Code coverage

Before submitting your pull request, make sure your code change is covered by unit test. Use the following commands to check code coverage rate:

Run unit test and generate code coverage report:

```shell
make codecov
```

This command will generate html report for Golang and C++ respectively.
For Golang report, open the `go_coverage.html` under milvus project path.
For C++ report, open the `cpp_coverage/index.html` under milvus project path.

You also can generate Golang coverage report by:

```shell
make codecov-go
```

Or C++ coverage report by:

```shell
make codecov-cpp
```

### E2E Tests

Milvus uses Python SDK to write test cases to verify the correctness of Milvus functions. Before running E2E tests, you need a running Milvus. There are two modes of operation to build Milvus — Milvus Standalone and Milvus Cluster. Milvus Standalone operates independently as a single instance. Milvus Cluster operates across multiple nodes. All milvus instances are clustered together to form a unified system to support larger volumes of data and higher traffic loads.

Both include three components:

1. Milvus: The core functional component.
2. Etcd: The metadata engine. Access and store metadata of Milvus' internal components.
3. MinIO: The storage engine. Responsible for data persistence for Milvus.
Milvus Cluster includes further component — Pulsar, to be distributed through Pub/Sub mechanism.

```shell
# Running Milvus cluster
$ cd deployments/docker/dev
$ docker compose up -d
$ cd ../../../
$ ./scripts/start_cluster.sh

# Or running Milvus standalone
$ cd deployments/docker/dev
$ docker compose up -d
$ cd ../../../
$ ./scripts/start_standalone.sh
```

To run E2E tests, use these commands:

```shell
cd tests/python_client
pip install -r requirements.txt
pytest --tags=L0 -n auto
```

#### Run with shared test configuration

Use [`configs/_test.yaml`](configs/_test.yaml) to exercise a future default once
it is ready for broad regression testing. A feature may ship as an option for
several releases before it becomes the default. Keep workload-specific tuning,
fault injection, test acceleration and forced index downgrades in the jobs that
need them.

- **Adding an override.** Describe the behavior to test and when to remove the
  override. Link the tracking issue if available. Include a behavior test.
  For a new setting, extend [`matchesReleaseDefault`](pkg/util/paramtable/test_config_test.go)
  to validate its value and compare it with the release default.
- **Reviewing a change.** Check both startup modes and consider whether a renamed
  parameter or a change to a default affects existing overrides.
- **Removing an override.** Remove it in the same PR that makes the value the
  default on this branch. Also remove it if the feature is dropped, will remain
  opt-in or is no longer suitable for broad testing. Leave only comments when
  there are no overrides.

Place the comment directly above the setting it describes. For example, a job
using the shared profile could exercise Vortex before it becomes the default.

```yaml
dataNode:
  storage:
    # Purpose: Exercise Vortex for new writes in regression tests.
    # Remove when: Vortex becomes the default storage format on this branch.
    # Tracking issue: #<number>
    format: vortex
```

Replace `#<number>` with the issue reference or omit that line. A single comment
is fine when the purpose and removal condition are clear. CI does not enforce
the comment format.

Run the profile checks from the repository root.

```bash
(cd pkg && go test -tags dynamic,test -gcflags="all=-N -l" -count=1 -run '^TestRepositoryTestConfig(Files)?$' ./util/paramtable)
```

The check rejects unknown settings, invalid values and overrides that already
match the release defaults in `milvus.yaml` or the built-in parameter definitions.
It does not require an owner, a tracking issue or a target release.

For `dataCoord.targetVecIndexVersion`, the profile check rejects values below
`-1`. The QueryNode test checks explicit targets against the linked index
engine's supported range. After building the native dependencies, run it with

```bash
go test -tags dynamic,test -gcflags="all=-N -l" -count=1 -run '^TestRepositoryTestConfigVectorIndexVersion$' ./internal/querynodev2
```

Set `MILVUS_ENABLE_TEST_CONFIG=true` on the Milvus processes at startup to load the
file shipped in the image. Leave it unset to test release defaults with the same image.
Milvus loads `milvus.yaml`, the enabled `_test.yaml`, `default.yaml` and `user.yaml`
in that order. To override a shared setting, use the same parameter name in a later file.
All four files use the same YAML loader. CI checks the repository's shared file for
a single mapping, unique parameter names and valid feature values. Quote nested
keys such as `"01"` when the leading zero is part of the name.

If the enabled test file exists and the local configuration fails to load, startup
fails. If the file is absent, startup continues with the other files. Deployments
that previously loaded a local `_test.yaml` automatically must set the variable
when upgrading. When rolling back to a binary that predates the switch, restore
its configuration directory as well. Older binaries load any `_test.yaml` they find.

For Helm, include the following in the CI values passed with `-f`. Set `extraEnv` on
each enabled Milvus component. This example covers standalone and a cluster with
MixCoord. If a component already uses `extraEnv`, append the variable to its list.
Helm writes the chart's log level to `default.yaml`, which takes precedence
over `_test.yaml`. Set `log.level` in the chart values if a job needs debug logs.

```yaml
standalone:
  extraEnv: &testEnv
    - name: MILVUS_ENABLE_TEST_CONFIG
      value: "true"
proxy:
  extraEnv: *testEnv
mixCoordinator:
  extraEnv: *testEnv
queryNode:
  extraEnv: *testEnv
dataNode:
  extraEnv: *testEnv
streamingNode:
  extraEnv: *testEnv
```

For Milvus Operator, set the shared environment on the Milvus custom resource.

```yaml
spec:
  components:
    env:
      - name: MILVUS_ENABLE_TEST_CONFIG
        value: "true"
```

### Test on local branch

#### With Linux and MacOS

After preparing deployment environment, we can start the cluster on your host machine

```shell
./scripts/start_cluster.sh
```

#### With docker

start the cluster on your host machine

```shell
$ ./build/builder.sh make install // build milvus
$ ./build/build_image.sh // build milvus latest docker image
$ docker images // check if milvus latest image is ready
REPOSITORY                 TAG                                 IMAGE ID       CREATED          SIZE
milvusdb/milvus            latest                              63c62ff7c1b7   52 minutes ago   570MB
```

## GitHub Flow

To check out code to work on, please refer to the [GitHub Flow](https://guides.github.com/introduction/flow/).

## FAQs

Q: The go building phase fails on Apple Silicon (Mac M1) machines.

A: Please double-check that you have [right Go version](https://go.dev/dl/) installed, i.e. with OS=macOS and Arch=ARM64.

---

Q: "make" fails with "_ld: library not found for -lSystem_" on MacOS.

A: There are a couple of things you could try:

1. Use **Software Update** (from **About this Mac** -> **Overview**) to install updates.
2. Try the following commands:

```bash
sudo rm -rf /Library/Developer/CommandLineTools
sudo xcode-select --install
```

---

Q: Rocksdb fails to compile with "_ld: warning: object file was built for newer macOS version (11.6) than being linked (11.0)._" on MacOS.

A: Use **Software Update** (from **About this Mac** -> **Overview**) to install updates.

---

Q: Some Go unit tests failed.

A: We are aware that some tests can be flaky occasionally. If there's something you believe is abnormal (i.e. tests that fail every single time). You are more than welcome to [file an issue](https://github.com/milvus-io/milvus/issues/new/choose)!

---

Q: Brew: Unexpected Disconnect while reading sideband packet

```bash
==> Tapping homebrew/core
remote: Enumerating objects: 1107077, done.
remote: Counting objects: 100% (228/228), done.
remote: Compressing objects: 100% (157/157), done.
error: 545 bytes of body are still expected.44 MiB | 341.00 KiB/s
fetch-pack: unexpected disconnect while reading sideband packet
fatal: early EOF
fatal: index-pack failed
Failed during: git fetch --force origin refs/heads/master:refs/remotes/origin/master
```

A: try to increase http post buffer

```bash
git config --global http.postBuffer 1M
```

---

Q: Brew: command not found" after installation

A: set up git config

```bash
git config --global user.email xxx
git config --global user.name xxx
```

---

Q: Docker: error getting credentials - err: exit status 1, out: ``

A: removing "credsStore":from ~/.docker/config.json

---

Q: ModuleNotFoundError: No module named 'imp'

A: Python 3.12 has removed the imp module, please downgrade to 3.11 for now.

---

Q: Conan: Unrecognized arguments: — install-folder conan

A: The version is not correct. Please use Conan 2.33.0.

---

Q: Conan command not found

A: Fixed by exporting Python bin PATH in your bash:

```bash
export PATH="$HOME/.local/bin:$PATH"
```

---

Q: LLVM: use of undeclared identifier 'kSecFormatOpenSSL'

A: This is a known issue on macOS 15+. Try using a newer version of LLVM:

```bash
brew install llvm@19
```

The build scripts automatically detect an installed LLVM (14-23); the
try-build-validated matrix is 19-23.

---

Q: The binary fails to open on my OS with the error "Unsupported system page size"?

A: This occurs when your OS uses a large memory page size, which must be explicitly declared during compilation. Follow these steps to resolve it:

First, check your OS page size by running the following command:

```bash
getconf PAGESIZE
```

If the output is 65536, your system uses 64KB pages.

The `MILVUS_JEMALLOC_LG_PAGE` variable's primary function is to specify the size of large pages during the compilation of jemalloc. Jemalloc is a memory allocator designed to enhance the performance and efficiency of applications in a multi-threaded environment. By specifying the size of large pages, memory management and access can be optimized, thereby improving performance.

Large page support allows the operating system to manage and allocate memory in larger blocks, reducing the number of page table entries, thereby decreasing the time for page table lookups and improving the efficiency of memory access. This is particularly important when processing large amounts of data, as it can significantly reduce page faults and Translation Lookaside Buffer (TLB) misses, enhancing application performance.

On ARM64 architectures, different systems may support different page sizes, such as 4KB and 64KB. The `MILVUS_JEMALLOC_LG_PAGE` setting allows developers to customize the compilation of jemalloc for the target platform, ensuring it can efficiently operate on systems with varying page sizes. By specifying the `--with-lg-page` configuration option, jemalloc can utilize the optimal page size supported by the system when managing memory.

For example, if a system supports a 64KB page size, by setting `MILVUS_JEMALLOC_LG_PAGE` to the corresponding value (the power of 2, 64KB is 2 to the 16th power, so the value is 16), jemalloc can allocate and manage memory in 64KB units, which can improve the performance of applications running on that system.

Modify the make configuration file, located at: `./milvus/scripts/core_build.sh`, with the following changes:

```diff
arch=$(uname -m)
CMAKE_CMD="cmake \
${CMAKE_EXTRA_ARGS} \
 -DBUILD_UNIT_TEST=${BUILD_UNITTEST} \
 -DCMAKE_INSTALL_PREFIX=${INSTALL_PREFIX}
 -DCMAKE_BUILD_TYPE=${BUILD_TYPE} \
 -DCMAKE_CUDA_COMPILER=${CUDA_COMPILER} \
 -DCMAKE_LIBRARY_ARCHITECTURE=${arch} \
 -DBUILD_COVERAGE=${BUILD_COVERAGE} \
 -DWITH_GPU=${WITH_GPU} \
 -DMILVUS_CUDA_ARCH=${CUDA_ARCH} \
 -DEMBEDDED_MILVUS=${EMBEDDED_MILVUS} \
 -DBUILD_DISK_ANN=${BUILD_DISK_ANN} \
+ -DMILVUS_JEMALLOC_LG_PAGE=16 \
 -DUSE_ASAN=${USE_ASAN} \
 -DUSE_DYNAMIC_SIMD=${USE_DYNAMIC_SIMD} \
 -DCPU_ARCH=${CPU_ARCH} \
 -DINDEX_ENGINE=${INDEX_ENGINE} \
 -DENABLE_AZURE_FS=${ENABLE_AZURE_FS} "
CMAKE_CMD=${CMAKE_CMD}"${CPP_SRC_DIR}"
```

Using `-DMILVUS_JEMALLOC_LG_PAGE=16` as a compilation option for jemalloc is because it specifies the size of "large pages" as 2 to the 16th power bytes, which equals 65536 bytes or 64KB. This value is set to optimize memory management and improve performance, especially on systems that support or prefer using large pages to reduce the overhead of page table management.

Specifying `-DMILVUS_JEMALLOC_LG_PAGE=16` during the compilation of jemalloc informs jemalloc to assume the system's large page size is 64KB. This allows jemalloc to work more efficiently with the operating system's memory manager, using large pages to optimize performance. This is crucial for ensuring optimal performance on systems with different default page sizes, particularly in environments that might have different memory management needs due to varying hardware or system configurations.

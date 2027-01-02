# Copyright (C) 2019-2020 Zilliz. All rights reserved.
#
# Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance
# with the License. You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software distributed under the License
# is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
# or implied. See the License for the specific language governing permissions and limitations under the License.

GO		  ?= go
PYTHON	  ?= python3
RUFF	  ?= ruff
PWD 	  := $(shell pwd)
GOPATH	:= $(shell $(GO) env GOPATH)
SHELL 	:= /bin/bash
OBJPREFIX := "github.com/milvus-io/milvus/cmd/milvus"
VERSION_PREFIX := "github.com/milvus-io/milvus/cmd/internal/version"
# Temporary synchronization workaround for the race between Go plugin loading
# and github.com/bytedance/sonic/loader registering JIT moduledata. All Go
# plugins loaded by Milvus must use the same tag and linker flag.
SONIC_PLUGIN_SYNC_TAG := bytedance_tango
SONIC_PLUGIN_SYNC_LDFLAG := -checklinkname=0
MILVUS_GO_BUILD_TAGS := dynamic,sonic,with_jemalloc,$(SONIC_PLUGIN_SYNC_TAG)

INSTALL_PATH := $(PWD)/bin
LIBRARY_PATH := $(PWD)/lib
PGO_PATH := $(PWD)/configs/pgo
OS := $(shell uname -s)
mode = Release

# Optional compiler toolchain override for the whole build, e.g.
#   make milvus WITH_COMPILER=gcc-15
#   make milvus WITH_COMPILER=clang-19
# scripts/select_compiler.sh resolves WITH_COMPILER into CC/CXX/CONAN_EXTRA and
# exports them, so both the 3rdparty dependency graph (conan install) and the
# C++ core build with the requested compiler instead of the system default.
# It is a no-op when WITH_COMPILER is unset.
# WITH_COMPILER=gcc-15 is supported in the cpu/gpu ubuntu22.04, cpu ubuntu20.04,
# cpu ubuntu24.04 and cpu rockylinux9 builder images; other env images (e.g.
# amazonlinux2023) do not ship a gcc-15 package and error out cleanly.
WITH_COMPILER ?=
export WITH_COMPILER

# Optional persistent root for Cargo build artifacts. Individual Rust
# workspaces select their own subdirectories below this root.
MILVUS_CARGO_TARGET_ROOT ?=
export MILVUS_CARGO_TARGET_ROOT

# Set disk_index default based on OS
# macOS (Darwin) does not support aio, so disable disk_index
ifeq ($(OS),Darwin)
    use_disk_index = OFF
else
    use_disk_index = ON
endif

# Allow manual override via disk_index variable
ifdef disk_index
    use_disk_index = ${disk_index}
endif

use_asan = OFF
ifeq ($(USE_ASAN), ON)
	use_asan = ${USE_ASAN}
	CGO_LDFLAGS += -fno-stack-protector -fno-omit-frame-pointer -fno-var-tracking -fsanitize=address
	CGO_CFLAGS += -fno-stack-protector -fno-omit-frame-pointer -fno-var-tracking -fsanitize=address
	asan_go_tag := ,use_asan
endif

USE_TSAN ?= OFF
export USE_TSAN
ifneq ($(USE_TSAN),ON)
ifneq ($(USE_TSAN),OFF)
$(error USE_TSAN must be ON or OFF)
endif
endif
use_tsan = $(USE_TSAN)
TSAN_GO_LDFLAGS :=
ifeq ($(USE_TSAN), ON)
ifneq ($(OS),Linux)
$(error USE_TSAN currently requires Linux)
endif
ifneq ($(strip $(WITH_COMPILER)),)
$(error WITH_COMPILER cannot be combined with USE_TSAN: TSan pins its own clang toolchain via MILVUS_LLVM_ROOT)
endif
ifeq ($(USE_ASAN), ON)
$(error USE_ASAN and USE_TSAN are mutually exclusive)
endif
ifneq ($(filter -race -race=true,$(GOFLAGS) $(shell $(GO) env GOFLAGS)),)
$(error USE_TSAN cannot be combined with Go -race)
endif
# Preserve Go's default C++ flags before appending TSan flags so ordinary
# builds do not stamp CGO_CXXFLAGS="-O2 -g" into Go buildinfo.
	CGO_CXXFLAGS ?= $(shell $(GO) env CGO_CXXFLAGS)
	override CGO_CFLAGS += -fsanitize=thread -g -fno-omit-frame-pointer
	override CGO_CXXFLAGS += -fsanitize=thread -g -fno-omit-frame-pointer
	override CGO_LDFLAGS += -fsanitize=thread -shared-libsan
	MILVUS_LLVM_ROOT ?= /usr/lib/llvm-20
	override CC := $(MILVUS_LLVM_ROOT)/bin/clang
	override CXX := $(MILVUS_LLVM_ROOT)/bin/clang++
	export CC CXX MILVUS_LLVM_ROOT
	MILVUS_GO_BUILD_TAGS := dynamic,sonic,$(SONIC_PLUGIN_SYNC_TAG)
	TSAN_GO_LDFLAGS := -linkmode=external
endif

# Instrument the server used by SDK/REST E2E tests; normal builds are unchanged.
USE_SERVER_COVERAGE ?= OFF
export USE_SERVER_COVERAGE
ifneq ($(USE_SERVER_COVERAGE),ON)
ifneq ($(USE_SERVER_COVERAGE),OFF)
$(error USE_SERVER_COVERAGE must be ON or OFF)
endif
endif
SERVER_COVERAGE_GO_FLAGS :=
ifeq ($(USE_SERVER_COVERAGE),ON)
ifneq ($(OS),Linux)
$(error USE_SERVER_COVERAGE currently requires Linux)
endif
ifeq ($(USE_TSAN),ON)
$(error USE_SERVER_COVERAGE and USE_TSAN are mutually exclusive)
endif
	SERVER_COVERAGE_GO_FLAGS := -cover -covermode=atomic -coverpkg=github.com/milvus-io/milvus/...,command-line-arguments
endif

use_dynamic_simd = ON
ifdef USE_DYNAMIC_SIMD
	use_dynamic_simd = ${USE_DYNAMIC_SIMD}
endif

tantivy_features = ""
ifdef TANTIVY_FEATURES
	tantivy_features = ${TANTIVY_FEATURES}
endif

# FIPS builds always use offline analyzers; this option controls other builds.
tantivy_analyzer_remote_tls = ON
ifdef TANTIVY_ANALYZER_REMOTE_TLS
	tantivy_analyzer_remote_tls = ${TANTIVY_ANALYZER_REMOTE_TLS}
endif


use_svs = AUTO
ifdef USE_SVS
	use_svs = ${USE_SVS}
endif

with_crt = OFF
ifdef WITH_CRT
	with_crt = ${WITH_CRT}
endif

# golangci-lint
GOLANGCI_LINT_VERSION := 2.11.3
GOLANGCI_LINT_OUTPUT := $(shell $(INSTALL_PATH)/golangci-lint --version 2>/dev/null)
INSTALL_GOLANGCI_LINT := $(findstring $(GOLANGCI_LINT_VERSION), $(GOLANGCI_LINT_OUTPUT))
# mockery
MOCKERY_VERSION := 2.53.3
MOCKERY_OUTPUT := $(shell $(INSTALL_PATH)/mockery --version 2>/dev/null)
INSTALL_MOCKERY := $(findstring $(MOCKERY_VERSION),$(MOCKERY_OUTPUT))
# gci
GCI_VERSION := 0.13.7
GCI_OUTPUT := $(shell $(INSTALL_PATH)/gci --version 2>/dev/null)
INSTALL_GCI := $(findstring $(GCI_VERSION),$(GCI_OUTPUT))
# gofumpt
GOFUMPT_VERSION := 0.5.0
GOFUMPT_OUTPUT := $(shell $(INSTALL_PATH)/gofumpt --version 2>/dev/null)
INSTALL_GOFUMPT := $(findstring $(GOFUMPT_VERSION),$(GOFUMPT_OUTPUT))
# gotestsum
GOTESTSUM_VERSION := 1.13.0
GOTESTSUM_OUTPUT := $(shell $(INSTALL_PATH)/gotestsum --version 2>/dev/null)
INSTALL_GOTESTSUM := $(findstring $(GOTESTSUM_VERSION),$(GOTESTSUM_OUTPUT))
# protoc-gen-go
PROTOC_GEN_GO_VERSION := 1.33.0
PROTOC_GEN_GO_OUTPUT := $(shell echo | $(INSTALL_PATH)/protoc-gen-go --version 2>/dev/null)
INSTALL_PROTOC_GEN_GO := $(findstring $(PROTOC_GEN_GO_VERSION),$(PROTOC_GEN_GO_OUTPUT))
# protoc-gen-go-grpc
PROTOC_GEN_GO_GRPC_VERSION := 1.3.0
PROTOC_GEN_GO_GRPC_OUTPUT := $(shell echo | $(INSTALL_PATH)/protoc-gen-go-grpc  --version 2>/dev/null)
INSTALL_PROTOC_GEN_GO_GRPC := $(findstring $(PROTOC_GEN_GO_GRPC_VERSION),$(PROTOC_GEN_GO_GRPC_OUTPUT))

index_engine = knowhere
WITH_GPU ?= OFF
unexport WITH_GPU

ifneq ($(filter ON on TRUE True true 1,$(WITH_GPU)),)
    ifeq ($(USE_TSAN),ON)
        $(error USE_TSAN does not support GPU builds)
    endif
    ifeq ($(USE_SERVER_COVERAGE),ON)
        $(error USE_SERVER_COVERAGE does not support GPU builds)
    endif
    ifneq ($(index_engine),cardinal)
        cuda_go_tag := ,cuda
    endif
endif

ifneq ($(WITH_SSL),)
ifneq ($(WITH_SSL)/$(OS),system/Linux)
$(error WITH_SSL accepts system on Linux or can be left unset)
endif
# cgo uses the same OpenSSL prefix as the native dependency graph.
system_openssl_dir := $(PWD)/cmake_build/conan/system-openssl
override CGO_CPPFLAGS := -DMILVUS_SYSTEM_OPENSSL -I$(system_openssl_dir)/include $(CGO_CPPFLAGS)
override CGO_LDFLAGS := -L$(system_openssl_dir)/lib $(CGO_LDFLAGS)
export CGO_CPPFLAGS CGO_LDFLAGS
endif

# All Go artifacts loaded into the same process must use the same snapshot.
# Go 1.26.10 resolves v1.0.0 to the certified v1.0.0-c2097c7c (CMVP #5247).
override GO_FIPS_SNAPSHOT := v1.0.0
override fips_build_tag := $(if $(filter ON,$(MILVUS_FIPS_ENABLED)),milvus_fips)
ifeq ($(MILVUS_FIPS_ENABLED),ON)
ifneq ($(filter rpm,$(MAKECMDGOALS)),)
$(error MILVUS_FIPS_ENABLED=ON requires the Milvus container layout and is not supported by make rpm)
endif
	override GOFIPS140 := $(GO_FIPS_SNAPSHOT)
	export GOFIPS140
endif
ifneq ($(strip $(fips_build_tag) $(WITH_SSL)),)
ifneq ($(findstring ',$(MILVUS_GO_BUILD_TAGS))$(findstring ",$(MILVUS_GO_BUILD_TAGS)),)
$(error Go build tags must not contain literal quote characters)
endif
	# The static Kafka client embeds its own OpenSSL. Use the shared librdkafka.
	empty :=
	space := $(empty) $(empty)
	comma := ,
	native_go_tags := $(subst $(comma), ,$(MILVUS_GO_BUILD_TAGS)$(asan_go_tag)$(cuda_go_tag))
	override MILVUS_GO_BUILD_TAGS := $(subst $(space),$(comma),$(strip dynamic $(filter-out dynamic $(fips_build_tag),$(native_go_tags)) $(fips_build_tag)))
else
	MILVUS_GO_BUILD_TAGS := $(MILVUS_GO_BUILD_TAGS)$(asan_go_tag)$(cuda_go_tag)
endif
ifeq ($(USE_SERVER_COVERAGE),ON)
	empty :=
	space := $(empty) $(empty)
	comma := ,
	server_coverage_tags := $(subst $(comma), ,$(MILVUS_GO_BUILD_TAGS))
	override MILVUS_GO_BUILD_TAGS := $(subst $(space),$(comma),$(strip $(filter-out servercoverage,$(server_coverage_tags)) servercoverage))
endif

# Ensure git works inside containers where .git is owned by a different user.
# Must use git config --global: git without 2.38's protected config reads
# safe.directory only from system/global config, ignoring -c and
# GIT_CONFIG_COUNT. That includes Ubuntu focal's git and jammy's before
# 2.34.1-1ubuntu1.16; #47916 hit it in the CI build container.
# Every make run parses this line, so write only when `git rev-parse` fails and
# '*' is not in the global config yet. An unconditional --add appended a
# duplicate entry to ~/.gitconfig on each run and disabled git's ownership
# check for all repos on developer machines that never needed it.
$(shell git rev-parse --git-dir >/dev/null 2>&1 || git config --global --get-all safe.directory 2>/dev/null | grep -qxF '*' || git config --global --add safe.directory '*' 2>/dev/null)

export GIT_BRANCH=$(shell git rev-parse --abbrev-ref HEAD 2>/dev/null | grep -v '^HEAD$$' || echo "$${GITHUB_REF_NAME:-$${BRANCH_NAME:-unknown}}")
GIT_BRANCH_SAFE=$(shell echo "$(GIT_BRANCH)" | tr '/' '-')

ifeq (${ENABLE_AZURE}, false)
	AZURE_OPTION := -Z
endif

milvus: build-cpp print-build-info build-go build-pyudf-runtime-wheel
ifneq ($(MAKECMDGOALS),build-go)
build-go: | $(if $(WITH_SSL),build-cpp)
endif
ifeq ($(MILVUS_FIPS_ENABLED)/$(WITH_SSL),ON/)
milvus: build-fips-provider

.PHONY: build-fips-provider
build-fips-provider:
	@bash "$(PWD)/scripts/build_fips_provider.sh" "$(PWD)/cmake_build/fips_provider/artifacts"
endif

# Expose the server's Go module selection to external packaging builds.
.PHONY: print-fips-go-module
print-fips-go-module:
	@printf '%s\n' "$$GOFIPS140"

build-go:
ifeq ($(WITH_SSL),system)
	@test -f "$(system_openssl_dir)/lib/libssl.so" && test -f "$(system_openssl_dir)/lib/libcrypto.so" || \
		{ echo "Run make build-cpp WITH_SSL=system with the OpenSSL 3 development package installed" >&2; exit 1; }
endif
	@echo "Building Milvus ..."
	@source $(PWD)/scripts/select_compiler.sh && \
		source $(PWD)/scripts/setenv.sh --build && \
		mkdir -p $(INSTALL_PATH) && go env -w CGO_ENABLED="1" && \
		CGO_LDFLAGS="$(CGO_LDFLAGS)" CGO_CFLAGS="$(CGO_CFLAGS)" CGO_CXXFLAGS="$(CGO_CXXFLAGS)" GO111MODULE=on $(GO) build $(SERVER_COVERAGE_GO_FLAGS) -pgo=$(PGO_PATH)/default.pgo -ldflags="$(TSAN_GO_LDFLAGS) $(SONIC_PLUGIN_SYNC_LDFLAG) -r $${RPATH} $(BUILD_INFO_LDFLAGS)" \
		-tags "$(MILVUS_GO_BUILD_TAGS)" -o $(INSTALL_PATH)/milvus $(PWD)/cmd/main.go 1>/dev/null

get-build-deps:
	@(env bash $(PWD)/scripts/install_deps.sh)

# attention: upgrade golangci-lint should also change Dockerfiles in build/docker/builder/cpu/<os>
getdeps:
	@mkdir -p $(INSTALL_PATH)
	@if [ -z "$(INSTALL_GOLANGCI_LINT)" ]; then \
		echo "Installing golangci-lint into ./bin/" && curl -sSfL https://raw.githubusercontent.com/golangci/golangci-lint/master/install.sh | sh -s -- -b $(INSTALL_PATH) v${GOLANGCI_LINT_VERSION} ; \
	else \
		echo "golangci-lint v@$(GOLANGCI_LINT_VERSION) already installed"; \
	fi
	@if [ -z "$(INSTALL_MOCKERY)" ]; then \
		echo "Installing mockery v$(MOCKERY_VERSION) to ./bin/" && GOBIN=$(INSTALL_PATH) go install github.com/vektra/mockery/v2@v$(MOCKERY_VERSION); \
	else \
		echo "Mockery v$(MOCKERY_VERSION) already installed"; \
	fi
	@if [ -z "$(INSTALL_GOTESTSUM)" ]; then \
		echo "Install gotestsum v$(GOTESTSUM_VERSION) to ./bin/" && GOBIN=$(INSTALL_PATH) go install -ldflags="-X 'gotest.tools/gotestsum/cmd.version=$(GOTESTSUM_VERSION)'" gotest.tools/gotestsum@v$(GOTESTSUM_VERSION); \
	else \
		echo "gotestsum v$(GOTESTSUM_VERSION) already installed";\
	fi

get-proto-deps:
	@mkdir -p $(INSTALL_PATH) # make sure directory exists
	@if [ -z "$(INSTALL_PROTOC_GEN_GO)" ]; then \
		echo "install protoc-gen-go $(PROTOC_GEN_GO_VERSION) to $(INSTALL_PATH)" && GOBIN=$(INSTALL_PATH) go install google.golang.org/protobuf/cmd/protoc-gen-go@v$(PROTOC_GEN_GO_VERSION); \
	else \
		echo "protoc-gen-go@v$(PROTOC_GEN_GO_VERSION) already installed";\
	fi
	@if [ -z "$(INSTALL_PROTOC_GEN_GO_GRPC)" ]; then \
		echo "install protoc-gen-go-grpc $(PROTOC_GEN_GO_GRPC_VERSION) to $(INSTALL_PATH)" && GOBIN=$(INSTALL_PATH) go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v$(PROTOC_GEN_GO_GRPC_VERSION); \
	else \
		echo "protoc-gen-go-grpc@v$(PROTOC_GEN_GO_GRPC_VERSION) already installed";\
	fi

tools/bin/revive: tools/check/go.mod
	cd tools/check; \
	$(GO) build -pgo=$(PGO_PATH)/default.pgo -o ../bin/revive github.com/mgechev/revive

cppcheck:
	@#(env bash ${PWD}/scripts/core_build.sh -l)
	@(env bash ${PWD}/scripts/check_cpp_fmt.sh)
	@cmake -DWORK_DIR=$(PWD)/cmake_build/compile-checks -P $(PWD)/internal/core/unittest/check_compile_options.cmake

TIDY_BASE ?= origin/master
TIDY_JOBS ?= $(shell nproc 2>/dev/null || sysctl -n hw.logicalcpu 2>/dev/null || echo 4)
CLANG_TIDY_BIN ?= auto
TIDY_FILES ?=
TIDY_CHECKS ?=
TIDY_LOG ?= cmake_build/clang-tidy.log

.PHONY: tidy-check tidy-check-all tidy-fix
tidy-check:
	@python3 $(PWD)/scripts/run_clang_tidy_ci.py \
		--clang-tidy-binary "$(CLANG_TIDY_BIN)" \
		--jobs "$(TIDY_JOBS)" \
		--log-file "$(TIDY_LOG)" \
		$(if $(TIDY_CHECKS),--checks "$(TIDY_CHECKS)",) \
		$(if $(TIDY_FILES),--files $(TIDY_FILES),--git-diff "$(TIDY_BASE)")

tidy-check-all:
	@python3 $(PWD)/scripts/run_clang_tidy_ci.py \
		--clang-tidy-binary "$(CLANG_TIDY_BIN)" \
		--jobs "$(TIDY_JOBS)" \
		--log-file "$(TIDY_LOG)" \
		$(if $(TIDY_CHECKS),--checks "$(TIDY_CHECKS)",) \
		--all

tidy-fix:
	@python3 $(PWD)/scripts/run_clang_tidy_ci.py \
		--clang-tidy-binary "$(CLANG_TIDY_BIN)" \
		--jobs "$(TIDY_JOBS)" \
		--log-file "$(TIDY_LOG)" \
		--fix \
		$(if $(TIDY_CHECKS),--checks "$(TIDY_CHECKS)",) \
		$(if $(TIDY_ALL),--all,$(if $(TIDY_FILES),--files $(TIDY_FILES),--git-diff "$(TIDY_BASE)"))

rustfmt:
	@echo  "Running cargo format"
	@env bash ${PWD}/scripts/run_cargo_format.sh ${PWD}/internal/core/thirdparty/tantivy/tantivy-binding/

rustcheck:
	@echo  "Running cargo check"
	@env bash ${PWD}/scripts/run_cargo_format.sh ${PWD}/internal/core/thirdparty/tantivy/tantivy-binding/ --check

fmt:
ifdef GO_DIFF_FILES
	@echo "Running $@ check"
	@GO111MODULE=on env bash $(PWD)/scripts/gofmt.sh $(GO_DIFF_FILES)
else
	@echo "Running $@ check"
	@GO111MODULE=on env bash $(PWD)/scripts/gofmt.sh cmd/
	@GO111MODULE=on env bash $(PWD)/scripts/gofmt.sh internal/
	@GO111MODULE=on env bash $(PWD)/scripts/gofmt.sh tests/integration/
	@GO111MODULE=on env bash $(PWD)/scripts/gofmt.sh tests/go/
	@GO111MODULE=on env bash $(PWD)/scripts/gofmt.sh pkg/
endif

lint-fix: getdeps
	@mkdir -p $(INSTALL_PATH)
	@if [ -z "$(INSTALL_GCI)" ]; then \
		echo "Installing gci v$(GCI_VERSION) to ./bin/" && GOBIN=$(INSTALL_PATH) go install github.com/daixiang0/gci@v$(GCI_VERSION); \
	else \
		echo "gci v$(GCI_VERSION) already installed"; \
	fi
	@if [ -z "$(INSTALL_GOFUMPT)" ]; then \
		echo "Installing gofumpt v$(GOFUMPT_VERSION) to ./bin/" && GOBIN=$(INSTALL_PATH) go install mvdan.cc/gofumpt@v$(GOFUMPT_VERSION); \
	else \
		echo "gofumpt v$(GOFUMPT_VERSION) already installed"; \
	fi
	@echo "Running gofumpt fix"
	@$(INSTALL_PATH)/gofumpt -l -w internal/
	@$(INSTALL_PATH)/gofumpt -l -w cmd/
	@$(INSTALL_PATH)/gofumpt -l -w pkg/
	@$(INSTALL_PATH)/gofumpt -l -w client/
	@$(INSTALL_PATH)/gofumpt -l -w tests/go_client/
	@$(INSTALL_PATH)/gofumpt -l -w tests/integration/
	@echo "Running gci fix"
	@$(INSTALL_PATH)/gci write cmd/ --skip-generated -s standard -s default -s "prefix(github.com/milvus-io)" --custom-order
	@$(INSTALL_PATH)/gci write internal/ --skip-generated -s standard -s default -s "prefix(github.com/milvus-io)" --custom-order
	@$(INSTALL_PATH)/gci write pkg/ --skip-generated -s standard -s default -s "prefix(github.com/milvus-io)" --custom-order
	@$(INSTALL_PATH)/gci write client/ --skip-generated -s standard -s default -s "prefix(github.com/milvus-io)" --custom-order
	@$(INSTALL_PATH)/gci write tests/ --skip-generated -s standard -s default -s "prefix(github.com/milvus-io)" --custom-order
	@echo "Running golangci-lint auto-fix"
	@source $(PWD)/scripts/setenv.sh && GO111MODULE=on $(INSTALL_PATH)/golangci-lint run --fix --timeout=30m --config $(PWD)/.golangci.yml;
	@source $(PWD)/scripts/setenv.sh && cd pkg && GO111MODULE=on $(INSTALL_PATH)/golangci-lint run --fix --timeout=30m --config $(PWD)/.golangci.yml
	@source $(PWD)/scripts/setenv.sh && cd client && GO111MODULE=on $(INSTALL_PATH)/golangci-lint run --fix --timeout=30m --config $(PWD)/client/.golangci.yml

#TODO: Check code specifications by golangci-lint
static-check: getdeps
	@echo "Running $@ check"
	@echo "Start check core packages"
	@source $(PWD)/scripts/setenv.sh && GO111MODULE=on GOFLAGS=-buildvcs=false $(INSTALL_PATH)/golangci-lint run --build-tags dynamic,test --timeout=30m --config $(PWD)/.golangci.yml
	@echo "Start check pkg package"
	@source $(PWD)/scripts/setenv.sh && cd pkg && GO111MODULE=on GOFLAGS=-buildvcs=false $(INSTALL_PATH)/golangci-lint run --build-tags dynamic,test --timeout=30m --config $(PWD)/.golangci.yml
	@echo "Start check client package"
	@source $(PWD)/scripts/setenv.sh && cd client && GO111MODULE=on GOFLAGS=-buildvcs=false $(INSTALL_PATH)/golangci-lint run --timeout=30m --config $(PWD)/client/.golangci.yml
	@echo "Start check go_client e2e package"
	@source $(PWD)/scripts/setenv.sh && cd tests/go_client && GO111MODULE=on GOFLAGS=-buildvcs=false $(INSTALL_PATH)/golangci-lint run --build-tags L0,L1,L2,test --timeout=30m --config $(PWD)/tests/go_client/.golangci.yml
	@echo "Start check segcore error boundaries"
	@$(PWD)/scripts/check_segcore_error_boundaries.sh

verifiers: build-cpp getdeps cppcheck rustcheck fmt static-check
	@echo "Vetting server coverage build tag and exporter protocol"
	@source $(PWD)/scripts/setenv.sh && GO111MODULE=on GOFLAGS=-buildvcs=false $(GO) vet -tags dynamic,test,servercoverage ./cmd/coverage/... ./cmd/milvus/...
	@bash $(PWD)/tests/scripts/test_server_coverage_export.sh
ifeq ($(OS),Linux)
	@echo "Compiling and linking the FIPS package tests"
	@cd pkg && CGO_ENABLED=1 GOFIPS140=$(GO_FIPS_SNAPSHOT) $(GO) test -tags=milvus_fips -c -o /dev/null ./util/fips
	@if pkg-config --exists 'libssl >= 3' 'libssl < 4'; then \
		bash "$(PWD)/scripts/test_system_openssl_build.sh" && \
		cd pkg && CGO_ENABLED=1 CGO_CPPFLAGS="-DMILVUS_SYSTEM_OPENSSL $(CGO_CPPFLAGS)" GOFIPS140=$(GO_FIPS_SNAPSHOT) \
			$(GO) test -tags=milvus_fips -count=1 ./util/fips; \
	else echo "Skipping system OpenSSL test: Linux OpenSSL 3 development package unavailable"; fi
endif

# Build various components locally.
binlog:
	@echo "Building binlog ..."
	@source $(PWD)/scripts/setenv.sh && \
		mkdir -p $(INSTALL_PATH) && go env -w CGO_ENABLED="1" && \
		GO111MODULE=on $(GO) build -pgo=$(PGO_PATH)/default.pgo -ldflags="-r $${RPATH}" -o $(INSTALL_PATH)/binlog $(PWD)/cmd/tools/binlog/main.go 1>/dev/null

MIGRATION_PATH = $(PWD)/cmd/tools/migration
meta-migration:
	@echo "Building migration tool ..."
	@source $(PWD)/scripts/setenv.sh && \
    		mkdir -p $(INSTALL_PATH) && go env -w CGO_ENABLED="1" && \
		GO111MODULE=on $(GO) build -pgo=$(PGO_PATH)/default.pgo -ldflags="-r $${RPATH} $(BUILD_INFO_LDFLAGS)" \
    		-tags dynamic -o $(INSTALL_PATH)/meta-migration $(MIGRATION_PATH)/main.go 1>/dev/null

INTERATION_PATH = $(PWD)/tests/integration
CMEK_FIXTURE_PATH = $(INSTALL_PATH)/cmek-fixtures

.PHONY: build-cmek-fixtures build-failpoint-fixture integration-test integration-test-base integration-test-cmek integration-test-failpoint
.NOTPARALLEL: integration-test

FAILPOINT_FIXTURE_PATH ?= $(PWD)/cmake_build/failpoint-fixture

build-failpoint-fixture:
	@bash $(PWD)/scripts/build_failpoint_fixture.sh "$(FAILPOINT_FIXTURE_PATH)"

# Both packages share one coverage file. Only the first invocation may reset it.
integration-test-failpoint: getdeps build-failpoint-fixture
	@env MILVUS_FAILPOINT_WORK_DIR="$(FAILPOINT_FIXTURE_PATH)" MILVUS_INTEGRATION_COVERAGE_APPEND="$(MILVUS_INTEGRATION_COVERAGE_APPEND)" bash $(PWD)/scripts/run_intergration_test.sh --package ./idempotency "$(INSTALL_PATH)/gotestsum --"
	@env MILVUS_FAILPOINT_WORK_DIR="$(FAILPOINT_FIXTURE_PATH)" MILVUS_INTEGRATION_COVERAGE_APPEND="true" bash $(PWD)/scripts/run_intergration_test.sh --package ./pklookup "$(INSTALL_PATH)/gotestsum --"

build-cmek-fixtures:
	@echo "Building CMEK fixture plugins ..."
	@(env GO="$(GO)" bash $(PWD)/scripts/build_cmek_fixtures.sh "$(CMEK_FIXTURE_PATH)")

integration-test: MILVUS_INTEGRATION_COVERAGE_APPEND = true
integration-test: integration-test-base integration-test-cmek integration-test-failpoint

integration-test-base: getdeps
	@echo "Running integration tests excluding CMEK and failpoint fixtures ..."
	@(bash $(PWD)/scripts/run_intergration_test.sh --exclude-package ./cmek/... --exclude-package ./idempotency --exclude-package ./pklookup "$(INSTALL_PATH)/gotestsum --")

integration-test-cmek: getdeps build-cmek-fixtures
	@echo "Running CMEK integration tests ..."
	@(env MILVUS_CMEK_FIXTURE_DIR="$(CMEK_FIXTURE_PATH)" MILVUS_INTEGRATION_COVERAGE_APPEND="$(MILVUS_INTEGRATION_COVERAGE_APPEND)" bash $(PWD)/scripts/run_intergration_test.sh --package ./cmek/... "$(INSTALL_PATH)/gotestsum --")

BUILD_TAGS = $(shell git describe --tags --always --dirty="-dev")
ifneq ($(filter ON on TRUE True true 1,$(WITH_GPU)),)
    BUILD_TAGS := $(BUILD_TAGS)-gpu
endif
BUILD_TIME = $(shell date -u)
GIT_COMMIT = $(shell git rev-parse --short HEAD)
GO_VERSION = $(shell go version)
BUILD_DATE = $(shell date -u +%Y%m%d)
MILVUS_VERSION := $(shell tag=$$(git describe --exact-match --tags --match 'v*' 2>/dev/null) && echo "$$tag" | sed 's/^v//' || echo "$(GIT_BRANCH_SAFE)-$(BUILD_DATE)-$(GIT_COMMIT)")
BUILD_INFO_LDFLAGS = -X '$(OBJPREFIX).BuildTags=$(BUILD_TAGS)' \
                     -X '$(OBJPREFIX).BuildTime=$(BUILD_TIME)' \
                     -X '$(OBJPREFIX).GitCommit=$(GIT_COMMIT)' \
                     -X '$(OBJPREFIX).GoVersion=$(GO_VERSION)' \
                     -X '$(VERSION_PREFIX).BuildVersion=$(MILVUS_VERSION)'

print-build-info:
	@echo "Index Engine: $(index_engine)"
	@echo "WITH_GPU: $(WITH_GPU)"
	@echo "WITH_COMPILER: $(WITH_COMPILER)"
	@echo "Build Tag: $(BUILD_TAGS)"
	@echo "Build Time: $(BUILD_TIME)"
	@echo "Git Commit: $(GIT_COMMIT)"
	@echo "Go Version: $(GO_VERSION)"

update-milvus-api: download-milvus-proto
	@echo "Update milvus/api version ..."
	@(env bash $(PWD)/scripts/update-api-version.sh $(PROTO_API_VERSION))

download-milvus-proto:
	@echo "Download milvus-proto repo ..."
	@(env bash $(PWD)/scripts/download_milvus_proto.sh)

build-3rdparty:
	@echo "Build 3rdparty ..."
	@(source $(PWD)/scripts/select_compiler.sh && env bash $(PWD)/scripts/3rdparty_build.sh -t ${mode})

generated-proto-without-cpp: download-milvus-proto get-proto-deps
	@echo "Generate proto ..."
	@(env bash $(PWD)/scripts/generate_proto.sh ${INSTALL_PATH})

generated-proto: download-milvus-proto build-3rdparty get-proto-deps
	@echo "Generate proto ..."
	@(env bash $(PWD)/scripts/generate_proto.sh ${INSTALL_PATH})

generate-segcore-codes:
	@echo "Generating segcore error code list from milvus-common ..."
	@(env bash $(PWD)/scripts/generate_segcore_codes.sh)

# CI gate: regenerate the segcore code list and fail on drift, so a
# milvus-common pin bump that adds an ErrorCode cannot ship without the
# generated snapshot (and therefore the classForCode switch) catching up.
# Mirrors check-proto-product.
check-segcore-codes-product: generate-segcore-codes
	@git diff --exit-code -- pkg/util/merr/segcore_codes_gen.go || \
		(echo "segcore_codes_gen.go is out of date with milvus-common's EasyAssert.h; run 'make generate-segcore-codes' and classify any new code in classForCode" && exit 1)

build-cpp: generated-proto plan-parser-lib
	@echo "Building Milvus cpp library ..."
	@(source $(PWD)/scripts/select_compiler.sh && env TANTIVY_ANALYZER_REMOTE_TLS=$(tantivy_analyzer_remote_tls) bash $(PWD)/scripts/core_build.sh -t ${mode} -a ${use_asan} -T ${use_tsan} -n ${use_disk_index} -y ${use_dynamic_simd} ${AZURE_OPTION} -x ${index_engine} -G ${WITH_GPU} -f $(tantivy_features) -S ${use_svs} -R ${with_crt})

build-cpp-with-unittest: generated-proto plan-parser-lib
	@echo "Building Milvus cpp library with unittest ... "
	@(source $(PWD)/scripts/select_compiler.sh && env TANTIVY_ANALYZER_REMOTE_TLS=$(tantivy_analyzer_remote_tls) bash $(PWD)/scripts/core_build.sh -t ${mode} -a ${use_asan} -T ${use_tsan} -u -n ${use_disk_index} -y ${use_dynamic_simd} ${AZURE_OPTION} -x ${index_engine} -G ${WITH_GPU} -f $(tantivy_features) -S ${use_svs} -R ${with_crt})

build-cpp-with-coverage: generated-proto plan-parser-lib
	@echo "Building Milvus cpp library with coverage and unittest ..."
	@(source $(PWD)/scripts/select_compiler.sh && env TANTIVY_ANALYZER_REMOTE_TLS=$(tantivy_analyzer_remote_tls) bash $(PWD)/scripts/core_build.sh -t ${mode} -a ${use_asan} -T ${use_tsan} -u -c -n ${use_disk_index} -y ${use_dynamic_simd} ${AZURE_OPTION} -x ${index_engine} -G ${WITH_GPU} -f $(tantivy_features) -S ${use_svs} -R ${with_crt})

check-proto-product: generated-proto
	 @(env bash $(PWD)/scripts/check_proto_product.sh)

generate-message-codegen:
	@if [ -z "$(INSTALL_GOFUMPT)" ]; then \
		echo "Installing gofumpt v$(GOFUMPT_VERSION) to ./bin/" && GOBIN=$(INSTALL_PATH) go install mvdan.cc/gofumpt@v$(GOFUMPT_VERSION); \
	else \
		echo "gofumpt v$(GOFUMPT_VERSION) already installed"; \
	fi
	@echo "Generating message codegen ..."
	@(cd pkg/streaming/util/message/codegen && PATH=$(INSTALL_PATH):$(PATH) go generate .)

# Run the tests.
unittest: test-cpp test-go

PYUDF_RUNTIME_PYTHON_DIR := $(PWD)/internal/util/function/pyudf/python
PYUDF_RUNTIME_WHEEL_DIR := $(PWD)/cmake_build/runtime/pyudf/wheels

# Python codegen uses the matching versions from the runtime wheel's codegen extra.
# Generated Python modules are checked in; building/installing a wheel needs no compiler.
generate-pyudf-python-proto:
	@$(PYTHON) $(PWD)/scripts/generate_pyudf_python_proto.py

generate-pyudf-proto: generated-proto-without-cpp generate-pyudf-python-proto

check-pyudf-proto-product:
	@$(PYTHON) $(PWD)/scripts/generate_pyudf_python_proto.py --check

.PHONY: generate-pyudf-python-proto generate-pyudf-proto check-pyudf-proto-product

check-pyudf-python:
	@command -v $(RUFF) >/dev/null 2>&1 || { echo "ERROR: ruff is required; install ruff or set RUFF=/path/to/ruff" >&2; exit 1; }
	@echo "Checking trusted PyUDF runtime Python code ..."
	@$(RUFF) check --config $(PYUDF_RUNTIME_PYTHON_DIR)/pyproject.toml $(PYUDF_RUNTIME_PYTHON_DIR)
	@$(RUFF) format --check --config $(PYUDF_RUNTIME_PYTHON_DIR)/pyproject.toml $(PYUDF_RUNTIME_PYTHON_DIR)

format-pyudf-python:
	@command -v $(RUFF) >/dev/null 2>&1 || { echo "ERROR: ruff is required; install ruff or set RUFF=/path/to/ruff" >&2; exit 1; }
	@echo "Formatting trusted PyUDF runtime Python code ..."
	@$(RUFF) check --fix --config $(PYUDF_RUNTIME_PYTHON_DIR)/pyproject.toml $(PYUDF_RUNTIME_PYTHON_DIR)
	@$(RUFF) format --config $(PYUDF_RUNTIME_PYTHON_DIR)/pyproject.toml $(PYUDF_RUNTIME_PYTHON_DIR)

.PHONY: build-pyudf-runtime-wheel install-pyudf-runtime-wheel check-pyudf-python

build-pyudf-runtime-wheel:
	@echo "Building trusted PyUDF runtime wheel ..."
	@rm -rf $(PYUDF_RUNTIME_WHEEL_DIR) \
		$(PYUDF_RUNTIME_PYTHON_DIR)/build \
		$(PYUDF_RUNTIME_PYTHON_DIR)/*.egg-info
	@mkdir -p $(PYUDF_RUNTIME_WHEEL_DIR)
	@$(PYTHON) -c 'import setuptools, wheel; major = int(setuptools.__version__.split(".", 1)[0]); assert major >= 61, "setuptools>=61 is required, found " + setuptools.__version__'
	@$(PYTHON) -m pip wheel \
		--disable-pip-version-check \
		--no-index \
		--no-build-isolation \
		--no-deps \
		--wheel-dir $(PYUDF_RUNTIME_WHEEL_DIR) \
		$(PYUDF_RUNTIME_PYTHON_DIR)
	@rm -rf $(PYUDF_RUNTIME_PYTHON_DIR)/build \
		$(PYUDF_RUNTIME_PYTHON_DIR)/*.egg-info

# This explicitly modifies the selected Python environment. Set PYTHON to the
# Python environment intended for PyUDF workers before running this target.
install-pyudf-runtime-wheel: build-pyudf-runtime-wheel
	@echo "Installing trusted PyUDF runtime wheel into $(PYTHON) ..."
	@set -e; \
		set -- $(PYUDF_RUNTIME_WHEEL_DIR)/milvus_pyudf_runtime-*.whl; \
		count=$$#; \
		[ -f "$$1" ] || count=0; \
		if [ "$$count" -ne 1 ]; then \
			echo "ERROR: expected exactly one PyUDF runtime wheel, found $$count" >&2; \
			exit 1; \
		fi; \
		PIP_USER=0 PYTHONNOUSERSITE=1 \
			$(PYTHON) -m pip install --disable-pip-version-check "$$1"; \
		PIP_USER=0 PYTHONNOUSERSITE=1 \
			$(PYTHON) -m pip install --disable-pip-version-check \
				--no-deps --force-reinstall "$$1"; \
		$(PYTHON) -I -c 'import milvus_pyudf_runtime, pyarrow; print("Verified trusted PyUDF runtime:", milvus_pyudf_runtime.__file__); print("Verified pyarrow:", pyarrow.__file__)'

test-util:
	@echo "Running go unittests..."
	@(env bash $(PWD)/scripts/run_go_unittest.sh -t util)

test-storage:
	@echo "Running go unittests..."
	@(env bash $(PWD)/scripts/run_go_unittest.sh -t storage)

test-allocator:
	@echo "Running go unittests..."
	@(env bash $(PWD)/scripts/run_go_unittest.sh -t allocator)

test-config:
	@echo "Running go unittests..."
	@(env bash $(PWD)/scripts/run_go_unittest.sh -t config)

test-tso:
	@echo "Running go unittests..."
	@(env bash $(PWD)/scripts/run_go_unittest.sh -t tso)

test-pkg:
	@echo "Running go unittests..."
	@(env bash $(PWD)/scripts/run_go_unittest.sh -t pkg)

test-kv:
	@echo "Running go unittests..."
	@(env bash $(PWD)/scripts/run_go_unittest.sh -t kv)

test-mq:
	@echo "Running go unittests..."
	@(env bash $(PWD)/scripts/run_go_unittest.sh -t mq)

test-rootcoord:
	@echo "Running go unittests..."
	@(env bash $(PWD)/scripts/run_go_unittest.sh -t rootcoord)

test-indexcoord:
	@echo "Running go unittests..."
	@(env bash $(PWD)/scripts/run_go_unittest.sh -t indexcoord)

test-proxy:
	@echo "Running go unittests..."
	@(env bash $(PWD)/scripts/run_go_unittest.sh -t proxy)

test-datacoord:
	@echo "Running go unittests..."
	@(env bash $(PWD)/scripts/run_go_unittest.sh -t datacoord)

test-datanode:
	@echo "Running go unittests..."
	@(env bash $(PWD)/scripts/run_go_unittest.sh -t datanode)

test-querynode:
	@echo "Running go unittests..."
	@(env bash $(PWD)/scripts/run_go_unittest.sh -t querynode)

test-querycoord:
	@echo "Running go unittests..."
	@(env bash $(PWD)/scripts/run_go_unittest.sh -t querycoord)

test-metastore:
	@echo "Running go unittests..."
	@(env bash $(PWD)/scripts/run_go_unittest.sh -t metastore)

test-streaming:
	@echo "Running go unittests..."
	@(env bash $(PWD)/scripts/run_go_unittest.sh -t streaming)

test-mixcoord:
	@echo "Running go unittests..."
	@(env bash $(PWD)/scripts/run_go_unittest.sh -t mixcoord)

test-cdc:
	@echo "Running cdc unittests..."
	@(env bash $(PWD)/scripts/run_go_unittest.sh -t cdc)

test-go: build-cpp-with-unittest
	@echo "Running go unittests..."
	@(env bash $(PWD)/scripts/run_go_unittest.sh)

test-cpp: build-cpp-with-unittest
	@echo "Running cpp unittests..."
	@(env bash $(PWD)/scripts/run_cpp_unittest.sh)

run-test-cpp:
	@echo "Running cpp unittests..."
	@echo $(PWD)/scripts/run_cpp_unittest.sh arg=${filter}
	@(env bash $(PWD)/scripts/run_cpp_unittest.sh arg=${filter})

plan-parser-lib:
	@(env bash $(PWD)/scripts/build_plan_parser.sh)

# Run code coverage.
codecov: codecov-go codecov-cpp

# Run codecov-go
codecov-go: build-cpp-with-coverage
	@echo "Running go coverage..."
	@(env bash $(PWD)/scripts/run_go_codecov.sh)

# Run codecov-go without build core again, used in github action
codecov-go-without-build: getdeps
	@echo "Running go coverage..."
	@(env bash $(PWD)/scripts/run_go_codecov.sh "$(INSTALL_PATH)/gotestsum --")

# Run codecov-cpp
codecov-cpp: build-cpp-with-coverage
	@echo "Running cpp coverage..."
	@(env bash $(PWD)/scripts/run_cpp_codecov.sh)

# Build each component and install binary to $GOPATH/bin.
# Package builds audit the AWS runtime even without native unit tests.
# An explicit environment or command-line value can override this default.
install: export MILVUS_AUDIT_AWS_RUNTIME ?= ON

install: milvus build-pyudf-runtime-wheel
	@echo "Installing binary to './bin'"
	@(env GOPATH=$(GOPATH) LIBRARY_PATH=$(LIBRARY_PATH) MILVUS_FIPS_ENABLED="$(MILVUS_FIPS_ENABLED)" bash $(PWD)/scripts/install_milvus.sh)
ifeq ($(MILVUS_FIPS_ENABLED),ON)
	@python3 scripts/check_fips_s2n.py "$(LIBRARY_PATH)"
endif
ifeq ($(OS),Linux)
	@source "$(PWD)/scripts/select_compiler.sh" && bash "$(PWD)/scripts/prepare_kiwi.sh" --library-only "$(LIBRARY_PATH)"
endif
	@echo "Installation successful."

clean:
	@echo "Cleaning up all the generated files"
	@rm -rf bin/
	@rm -rf lib/
	@rm -rf $(GOPATH)/bin/milvus
	@rm -rf cmake_build
	@rm -rf internal/core/output

milvus-tools: print-build-info
	@echo "Building tools ..."
	@. $(PWD)/scripts/setenv.sh && mkdir -p $(INSTALL_PATH)/tools && go env -w CGO_ENABLED="1" && GO111MODULE=on $(GO) build \
		-pgo=$(PGO_PATH)/default.pgo -ldflags="-X 'main.BuildTags=$(BUILD_TAGS)' -X 'main.BuildTime=$(BUILD_TIME)' -X 'main.GitCommit=$(GIT_COMMIT)' -X 'main.GoVersion=$(GO_VERSION)'" \
		-o $(INSTALL_PATH)/tools $(PWD)/cmd/tools/binlog $(PWD)/cmd/tools/config $(PWD)/cmd/tools/datameta $(PWD)/cmd/tools/config-docs-generator $(PWD)/cmd/tools/migration 1>/dev/null
# explain is a pure-Go HTTP client, built without cgo (statically linked on Linux).
	@CGO_ENABLED=0 GO111MODULE=on $(GO) build -o $(INSTALL_PATH)/tools/explain $(PWD)/cmd/tools/explain 1>/dev/null

rpm-setup:
	@echo "Setuping rpm env ...;"
	@build/rpm/setup-env.sh

rpm: install
	@echo "Note: run 'make rpm-setup' to setup build env for rpm builder"
	@echo "Building rpm ...;"
	@yum -y install rpm-build rpmdevtools wget
	@rm -rf ~/rpmbuild/BUILD/*
	@rpmdev-setuptree
	@wget https://github.com/etcd-io/etcd/releases/download/v3.5.0/etcd-v3.5.0-linux-amd64.tar.gz && tar -xf etcd-v3.5.0-linux-amd64.tar.gz
	@cp etcd-v3.5.0-linux-amd64/etcd bin/etcd
	@wget https://dl.min.io/server/minio/release/linux-amd64/archive/minio.RELEASE.2021-02-14T04-01-33Z -O bin/minio
	@cp -r bin ~/rpmbuild/BUILD/
	@cp -r lib ~/rpmbuild/BUILD/
	@cp -r configs ~/rpmbuild/BUILD/
	@cp -r build/rpm/services ~/rpmbuild/BUILD/
	@QA_RPATHS="$$[ 0x001|0x0002|0x0020 ]" rpmbuild $(if $(filter system,$(WITH_SSL)),--with system_openssl) $(if $(wildcard $(LIBRARY_PATH)/libsvs_runtime.so),--with,--without) svs -ba ./build/rpm/milvus.spec

generate-mockery-types: getdeps
	# MixCoord
	$(INSTALL_PATH)/mockery --name=MixCoordComponent --dir=$(PWD)/internal/types --output=$(PWD)/internal/mocks --filename=mock_mixcoord.go --with-expecter --structname=MixCoord
	# Proxy
	$(INSTALL_PATH)/mockery --name=ProxyComponent --dir=$(PWD)/internal/types --output=$(PWD)/internal/mocks --filename=mock_proxy.go --with-expecter --structname=MockProxy
	# QueryNode
	$(INSTALL_PATH)/mockery --name=QueryNodeComponent --dir=$(PWD)/internal/types --output=$(PWD)/internal/mocks --filename=mock_querynode.go --with-expecter --structname=MockQueryNode
	# DataNode
	$(INSTALL_PATH)/mockery --name=DataNodeComponent --dir=$(PWD)/internal/types --output=$(PWD)/internal/mocks --filename=mock_datanode.go --with-expecter --structname=MockDataNode
	# RootCoord
	$(INSTALL_PATH)/mockery --name=RootCoordComponent --dir=$(PWD)/internal/types --output=$(PWD)/internal/mocks --filename=mock_rootcoord.go --with-expecter --structname=MockRootCoord
	# QueryCoord
	$(INSTALL_PATH)/mockery --name=QueryCoordComponent --dir=$(PWD)/internal/types --output=$(PWD)/internal/mocks --filename=mock_querycoord.go --with-expecter --structname=MockQueryCoord
	# DataCoord
	$(INSTALL_PATH)/mockery --name=DataCoordComponent --dir=$(PWD)/internal/types --output=$(PWD)/internal/mocks --filename=mock_datacoord.go --with-expecter --structname=MockDataCoord

	# Clients
	$(INSTALL_PATH)/mockery --name=MixCoordClient --dir=$(PWD)/internal/types --output=$(PWD)/internal/mocks --filename=mock_mixcoord_client.go --with-expecter --structname=MockMixCoordClient
	$(INSTALL_PATH)/mockery --name=RootCoordClient --dir=$(PWD)/internal/types --output=$(PWD)/internal/mocks --filename=mock_rootcoord_client.go --with-expecter --structname=MockRootCoordClient
	$(INSTALL_PATH)/mockery --name=QueryCoordClient --dir=$(PWD)/internal/types --output=$(PWD)/internal/mocks --filename=mock_querycoord_client.go --with-expecter --structname=MockQueryCoordClient
	$(INSTALL_PATH)/mockery --name=DataCoordClient --dir=$(PWD)/internal/types --output=$(PWD)/internal/mocks --filename=mock_datacoord_client.go --with-expecter --structname=MockDataCoordClient
	$(INSTALL_PATH)/mockery --name=QueryNodeClient --dir=$(PWD)/internal/types --output=$(PWD)/internal/mocks --filename=mock_querynode_client.go --with-expecter --structname=MockQueryNodeClient
	$(INSTALL_PATH)/mockery --name=DataNodeClient --dir=$(PWD)/internal/types --output=$(PWD)/internal/mocks --filename=mock_datanode_client.go --with-expecter --structname=MockDataNodeClient
	$(INSTALL_PATH)/mockery --name=ProxyClient --dir=$(PWD)/internal/types --output=$(PWD)/internal/mocks --filename=mock_proxy_client.go --with-expecter --structname=MockProxyClient
	go run ./scripts/mockery_adapter_filter internal/mocks/dataview_retention_testonly.go internal/mocks

generate-mockery-rootcoord: getdeps
	$(INSTALL_PATH)/mockery --name=IMetaTable --dir=$(PWD)/internal/rootcoord --output=$(PWD)/internal/rootcoord/mocks --filename=meta_table.go --with-expecter --outpkg=mockrootcoord
	$(INSTALL_PATH)/mockery --name=FileResourceObserver --dir=$(PWD)/internal/rootcoord --output=$(PWD)/internal/rootcoord --filename=mock_file_resource_observer.go --with-expecter --structname=MockFileResourceObserver  --inpackage


generate-mockery-proxy: getdeps
	$(INSTALL_PATH)/mockery --config $(PWD)/internal/proxy/.mockery.yaml

generate-mockery-querycoord: getdeps
	$(INSTALL_PATH)/mockery --config $(PWD)/internal/querycoordv2/.mockery.yaml

generate-mockery-querynode-without-cpp:
	@source $(PWD)/scripts/setenv.sh && \
	$(INSTALL_PATH)/mockery --config $(PWD)/internal/querynodev2/.mockery.yaml

generate-mockery-querynode: build-cpp generate-mockery-querynode-without-cpp

generate-mockery-datacoord: getdeps
	$(INSTALL_PATH)/mockery --config $(PWD)/internal/datacoord/.mockery.yaml

generate-mockery-datanode: getdeps
	$(INSTALL_PATH)/mockery --config $(PWD)/internal/datanode/.mockery.yaml

generate-mockery-flushcommon: getdeps
	$(INSTALL_PATH)/mockery --name=Broker --dir=$(PWD)/internal/flushcommon/broker --output=$(PWD)/internal/flushcommon/broker/ --filename=mock_broker.go --with-expecter --structname=MockBroker --outpkg=broker --inpackage
	$(INSTALL_PATH)/mockery --name=MetaCache --dir=$(PWD)/internal/flushcommon/metacache --output=$(PWD)/internal/flushcommon/metacache --filename=mock_meta_cache.go --with-expecter --structname=MockMetaCache --outpkg=metacache --inpackage
	$(INSTALL_PATH)/mockery --name=SyncManager --dir=$(PWD)/internal/flushcommon/syncmgr --output=$(PWD)/internal/flushcommon/syncmgr --filename=mock_sync_manager.go --with-expecter --structname=MockSyncManager --outpkg=syncmgr --inpackage
	$(INSTALL_PATH)/mockery --name=MetaWriter --dir=$(PWD)/internal/flushcommon/syncmgr --output=$(PWD)/internal/flushcommon/syncmgr --filename=mock_meta_writer.go --with-expecter --structname=MockMetaWriter --outpkg=syncmgr --inpackage
	$(INSTALL_PATH)/mockery --name=Task --dir=$(PWD)/internal/flushcommon/syncmgr --output=$(PWD)/internal/flushcommon/syncmgr --filename=mock_task.go --with-expecter --structname=MockTask --outpkg=syncmgr --inpackage
	$(INSTALL_PATH)/mockery --name=BinlogIO --dir=$(PWD)/internal/flushcommon/io --output=$(PWD)/internal/mocks/flushcommon/mock_util --filename=mock_binlogio.go --with-expecter --structname=MockBinlogIO --outpkg=mock_util --inpackage=false

generate-mockery-metastore: getdeps
	$(INSTALL_PATH)/mockery --name=RootCoordCatalog --dir=$(PWD)/internal/metastore --output=$(PWD)/internal/metastore/mocks --filename=mock_rootcoord_catalog.go --with-expecter --structname=RootCoordCatalog --outpkg=mocks
	$(INSTALL_PATH)/mockery --name=GenericCatalog --dir=$(PWD)/internal/metastore --output=$(PWD)/internal/metastore/mocks --filename=mock_generic_catalog.go --with-expecter --structname=GenericCatalog --outpkg=mocks
	$(INSTALL_PATH)/mockery --name=QueryCoordCatalog --dir=$(PWD)/internal/metastore --output=$(PWD)/internal/metastore/mocks --filename=mock_querycoord_catalog.go --with-expecter --structname=QueryCoordCatalog --outpkg=mocks

generate-mockery-utils: getdeps
	# dependency.Factory
	$(INSTALL_PATH)/mockery --name=Factory --dir=internal/util/dependency --output=internal/util/dependency --filename=mock_factory.go --with-expecter --structname=MockFactory --inpackage
	# tso.Allocator
	$(INSTALL_PATH)/mockery --name=Allocator --dir=internal/tso --output=internal/tso/mocks --filename=allocator.go --with-expecter --structname=Allocator --outpkg=mocktso
	$(INSTALL_PATH)/mockery --name=SessionInterface --dir=$(PWD)/internal/util/sessionutil --output=$(PWD)/internal/util/sessionutil --filename=mock_session.go --with-expecter --structname=MockSession --inpackage
	$(INSTALL_PATH)/mockery --name=SessionWatcher --dir=$(PWD)/internal/util/sessionutil --output=$(PWD)/internal/util/sessionutil --filename=mock_session_watcher.go --with-expecter --structname=MockSessionWatcher --inpackage
	$(INSTALL_PATH)/mockery --name=GrpcClient --dir=$(PWD)/internal/util/grpcclient --output=$(PWD)/internal/mocks --filename=mock_grpc_client.go --with-expecter --structname=MockGrpcClient
	# proxy_client_manager.go
	$(INSTALL_PATH)/mockery --name=ProxyClientManagerInterface --dir=$(PWD)/internal/util/proxyutil --output=$(PWD)/internal/util/proxyutil --filename=mock_proxy_client_manager.go --with-expecter --structname=MockProxyClientManager --inpackage
	# function
	$(INSTALL_PATH)/mockery --name=FunctionRunner --dir=$(PWD)/internal/util/function --output=$(PWD)/internal/util/function --filename=mock_function.go --with-expecter --structname=MockFunctionRunner --inpackage
	$(INSTALL_PATH)/mockery --name=GlobalIDAllocatorInterface --dir=internal/allocator --output=internal/allocator --filename=mock_global_id_allocator.go --with-expecter --structname=MockGlobalIDAllocator --inpackage

generate-mockery-kv: getdeps
	$(INSTALL_PATH)/mockery --name=TxnKV --dir=$(PWD)/pkg/kv --output=$(PWD)/internal/kv/mocks --filename=txn_kv.go --with-expecter
	$(INSTALL_PATH)/mockery --name=MetaKv --dir=$(PWD)/pkg/kv --output=$(PWD)/internal/kv/mocks --filename=meta_kv.go --with-expecter
	$(INSTALL_PATH)/mockery --name=WatchKV --dir=$(PWD)/pkg/kv --output=$(PWD)/internal/kv/mocks --filename=watch_kv.go --with-expecter
	$(INSTALL_PATH)/mockery --name=Predicate --dir=$(PWD)/pkg/kv/predicates --output=$(PWD)/internal/kv/predicates --filename=mock_predicate.go --with-expecter --inpackage

generate-mockery-chunk-manager: getdeps
	$(INSTALL_PATH)/mockery --name=ChunkManager --dir=$(PWD)/internal/storage --output=$(PWD)/internal/mocks --filename=mock_chunk_manager.go --with-expecter

generate-mockery-pkg:
	$(MAKE) -C pkg generate-mockery

generate-mockery-internal: getdeps
	$(INSTALL_PATH)/mockery --config $(PWD)/internal/.mockery.yaml
	go run ./scripts/mockery_adapter_filter internal/mocks/mock_metastore/legacy_replay_anchor.go internal/mocks/mock_metastore

generate-mockery-client:
	$(MAKE) -C client generate-mockery

generate-mockery-cdc: getdeps
	$(INSTALL_PATH)/mockery --config $(PWD)/internal/cdc/.mockery.yaml

generate-mockery: generate-mockery-types generate-mockery-kv generate-mockery-rootcoord generate-mockery-proxy generate-mockery-querycoord generate-mockery-querynode generate-mockery-datacoord generate-mockery-pkg generate-mockery-internal generate-mockery-client

generate-yaml: milvus-tools
	@echo "Updating milvus config yaml"
	@$(PWD)/bin/tools/config gen-yaml && mv milvus.yaml configs/milvus.yaml

MMAP_MIGRATION_PATH = $(PWD)/cmd/tools/migration/mmap/tool
mmap-migration:
	@echo "Building migration tool ..."
	@source $(PWD)/scripts/setenv.sh && \
    		mkdir -p $(INSTALL_PATH) && go env -w CGO_ENABLED="1" && \
		GO111MODULE=on $(GO) build -pgo=$(PGO_PATH)/default.pgo -ldflags="-r $${RPATH} $(BUILD_INFO_LDFLAGS)" \
    		-tags dynamic -o $(INSTALL_PATH)/mmap-migration $(MMAP_MIGRATION_PATH)/main.go 1>/dev/null

# Wire-format limits that segcore and Go both enforce are one contract with two
# compilers, and nothing else in the build links them. Generating segcore's copy
# from the Go one removes the second copy rather than checking it; the checked-in
# header is what C++ compiles against, so it has to be committed.
generate-cpp-constants:
	@echo "Generating segcore's copy of the MRB1 limits from the Go constants"
	@source $(PWD)/scripts/setenv.sh && $(GO) run $(PWD)/cmd/tools/genmrb1limits

generate-parser:
	@echo "Updating milvus expression parser"
	@(cd $(PWD)/internal/parser/planparserv2 && env bash generate.sh)

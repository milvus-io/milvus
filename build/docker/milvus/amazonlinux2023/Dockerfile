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

# The distribution CLI disables fipsinstall. Use Jammy's CLI with the
# bundled libraries only when configuring a bundled provider.
FROM ubuntu:22.04 AS openssl-cli
RUN apt-get update && apt-get install -y --no-install-recommends openssl && rm -rf /var/lib/apt/lists/*

FROM amazonlinux:2023

ARG TARGETARCH
ARG MILVUS_ASAN_LIB
ARG MILVUS_ARCHER_LIB
ARG MILVUS_TSAN_OPTIONS=halt_on_error=1:exitcode=66
ARG MILVUS_JEMALLOC_LIB=/milvus/lib/libjemalloc.so
ARG MILVUS_RUNTIME_USER=milvus:milvus

# A cached AL2023 base is locked to its original repository release.
# Match whichever curl/libcurl flavor is installed, including minimal packages.
RUN yum --releasever=latest install -y wget libgomp libaio libatomic tzdata openssl shadow-utils && \
    yum --releasever=latest upgrade -y openssl openssl-libs 'curl*' 'libcurl*' tar zlib glibc && \
    yum --releasever=latest upgrade -y --security && \
    rm -rf /var/cache/yum/*

# Add Tini
RUN curl -L -o /tini https://github.com/krallin/tini/releases/download/v0.19.0/tini-$TARGETARCH && \
    chmod +x /tini

RUN groupadd -r milvus && useradd -r -g milvus milvus && \
    install -d -o milvus -g milvus /milvus /milvus/bin /var/lib/milvus
COPY --chown=milvus:milvus --chmod=774 ./bin/milvus /milvus/bin/milvus

COPY --chown=milvus:milvus --chmod=774 ./configs/ /milvus/configs/

COPY --chown=milvus:milvus --chmod=774 ./lib/ /milvus/lib/

ENV PATH=/milvus/bin:$PATH
ENV LD_LIBRARY_PATH=/milvus/lib:$LD_LIBRARY_PATH:/usr/lib
ENV LD_PRELOAD=${MILVUS_ASAN_LIB}:${MILVUS_JEMALLOC_LIB}
ENV TSAN_OPTIONS=${MILVUS_TSAN_OPTIONS}
ENV OMP_TOOL_LIBRARIES=${MILVUS_ARCHER_LIB}
ENV MALLOC_CONF=background_thread:true
# Milvus provides task-level parallelism; keep BLAS calls single-threaded by default.
ENV OPENBLAS_NUM_THREADS=1
ENV OPENSSL_MODULES=/milvus/lib/ossl-modules

# Generate fipsmodule.cnf for FIPS module integrity self-test.
# FIPS activation is handled programmatically at startup — no OPENSSL_CONF needed.
USER milvus:milvus
RUN --mount=from=openssl-cli,source=/usr/bin/openssl,target=/milvus/bin/bundled-openssl \
    /milvus/bin/bundled-openssl fipsinstall -out /milvus/configs/ssl/fipsmodule.cnf -module /milvus/lib/ossl-modules/fips.so && \
    /milvus/bin/bundled-openssl fipsinstall -verify -in /milvus/configs/ssl/fipsmodule.cnf -module /milvus/lib/ossl-modules/fips.so

# protobuf 5.x RepeatedField adds container annotations that trigger ASAN
# container-overflow false positives during static initialization, disable it.
ENV ASAN_OPTIONS=detect_leaks=1:detect_container_overflow=0

# Run as milvus by default; downstream images may select another user at build time.
USER ${MILVUS_RUNTIME_USER}

ENTRYPOINT ["/tini", "--"]

WORKDIR /milvus

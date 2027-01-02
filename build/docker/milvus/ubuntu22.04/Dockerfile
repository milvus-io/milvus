# Copyright (C) 2019-2022 Zilliz. All rights reserved.
#
# Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance
# with the License. You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software distributed under the License
# is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
# or implied. See the License for the specific language governing permissions and limitations under the License.

FROM ghcr.io/astral-sh/uv:0.13.17@sha256:8378047194bd6f361220fb1a9af9cebb3f348ae967f2c7d5997d47fc3dd64fe9 AS uv

FROM ubuntu:jammy-20240530

ARG TARGETARCH
ARG MILVUS_ASAN_LIB
ARG MILVUS_ARCHER_LIB
ARG MILVUS_TSAN_OPTIONS=halt_on_error=1:exitcode=66
ARG MILVUS_JEMALLOC_LIB=/milvus/lib/libjemalloc.so
ARG MILVUS_RUNTIME_USER=milvus:milvus

ENV UV_PYTHON_INSTALL_DIR=/opt/uv/python
ENV UV_PYTHON_BIN_DIR=/usr/local/bin
ENV PYTHON=python3.12

# Install ca-certificates first, then switch to HTTPS and install other packages
RUN apt-get update && \
    apt-get install -y --no-install-recommends ca-certificates && \
    sed -i 's/http:/https:/g' /etc/apt/sources.list && \
    apt-get update && \
    apt-get upgrade -y apt openssl libssl3 curl libcurl4 tar zlib1g libc6 libc-bin && \
    apt-get install -y --no-install-recommends gpgv curl libaio-dev libgomp1 && \
    DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends tzdata && \
        ln -sf /usr/share/zoneinfo/Etc/UTC /etc/localtime && \
        echo "Etc/UTC" > /etc/timezone && \
    apt-get remove --purge -y && \
    rm -rf /var/lib/apt/lists/*

RUN --mount=from=uv,source=/uv,target=/usr/local/bin/uv \
    uv --no-cache python install 3.12.13 && \
    ln -s /usr/local/bin/python3.12 /usr/local/bin/python3 && \
    rm -rf /opt/uv/python/*/lib/python3.12/site-packages/pip*

# Add Tini
RUN curl -L -o /tini https://github.com/krallin/tini/releases/download/v0.19.0/tini-$TARGETARCH && \
    chmod +x /tini

RUN groupadd -r milvus && useradd -r -g milvus milvus && \
    install -d -o milvus -g milvus /milvus /milvus/bin /var/lib/milvus
COPY --chown=milvus:milvus --chmod=774 ./bin/milvus /milvus/bin/milvus

COPY --chown=milvus:milvus --chmod=774 ./configs/ /milvus/configs/

COPY --chown=milvus:milvus --chmod=774 ./lib/ /milvus/lib/

RUN --mount=from=uv,source=/uv,target=/usr/local/bin/uv \
    uv --no-cache pip install --python python3.12 --system --break-system-packages \
        --require-hashes --only-binary :all: --no-deps -r /milvus/lib/pyudf/requirements.lock && \
    uv --no-cache pip install --python python3.12 --system --break-system-packages \
        --no-deps /milvus/lib/pyudf/milvus_pyudf_runtime-*.whl && \
    rm -rf /milvus/lib/pyudf

ENV PATH=/milvus/bin:$PATH
ENV LD_LIBRARY_PATH=/milvus/lib:$LD_LIBRARY_PATH:/usr/lib
ENV LD_PRELOAD=${MILVUS_ASAN_LIB}:${MILVUS_JEMALLOC_LIB}
ENV TSAN_OPTIONS=${MILVUS_TSAN_OPTIONS}
ENV OMP_TOOL_LIBRARIES=${MILVUS_ARCHER_LIB}
ENV MALLOC_CONF=background_thread:true
# Milvus provides task-level parallelism; keep BLAS calls single-threaded by default.
ENV OPENBLAS_NUM_THREADS=1
ENV OPENSSL_MODULES=/milvus/lib/ossl-modules

# Use the distribution's module directory with system OpenSSL. Only bundled
# builds ship providers, with a precomputed integrity file for FIPS builds.
USER milvus:milvus
RUN if [ -e /milvus/lib/libcrypto.so.3 ]; then \
        test -e /milvus/lib/libssl.so.3 && test ! -e /milvus/lib/milvus-system-fips && \
        if [ -e /milvus/configs/ssl/fipsmodule-validated.cnf ]; then \
            test -s /milvus/configs/ssl/fipsmodule-validated.cnf && test -s /milvus/lib/ossl-modules/fips.so; \
        else \
            openssl fipsinstall -out /milvus/configs/ssl/fipsmodule.cnf -module /milvus/lib/ossl-modules/fips.so; \
        fi; \
    else \
        test ! -e /milvus/lib/libssl.so.3 && test ! -e /milvus/lib/ossl-modules && \
        deps=$(LC_ALL=C ldd /milvus/bin/milvus 2>&1) && \
        echo "$deps" | awk '/lib(ssl|crypto)\.so\.3 => \// {n++} /OPENSSL_.*not found/ {print; bad=1} END {exit n != 2 || bad}' && \
        { test ! -e /milvus/lib/milvus-system-fips || echo "$deps" | grep -F 'libs2n.so.1 => /milvus/lib/libs2n.so.1 '; } && \
        ln -s "$(openssl info -modulesdir)" /milvus/lib/ossl-modules; \
    fi

# protobuf 5.x RepeatedField adds container annotations that trigger ASAN
# container-overflow false positives during static initialization, disable it.
ENV ASAN_OPTIONS=detect_leaks=1:detect_container_overflow=0

# Run as milvus by default; downstream images may select another user at build time.
USER ${MILVUS_RUNTIME_USER}

ENTRYPOINT ["/tini", "--"]

WORKDIR /milvus/

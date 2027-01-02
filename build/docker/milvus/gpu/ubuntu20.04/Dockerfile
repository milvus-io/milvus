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
ARG MILVUS_BASE_IMAGE_REPO="milvusdb/milvus-base"
ARG MILVUS_BASE_IMAGE_TAG="gpu-20230822-34f9067"
FROM ghcr.io/astral-sh/uv:0.13.17@sha256:8378047194bd6f361220fb1a9af9cebb3f348ae967f2c7d5997d47fc3dd64fe9 AS uv
FROM ${MILVUS_BASE_IMAGE_REPO}:${MILVUS_BASE_IMAGE_TAG}

ARG MILVUS_RUNTIME_USER=milvus:milvus

ENV UV_PYTHON_INSTALL_DIR=/opt/uv/python
ENV UV_PYTHON_BIN_DIR=/usr/local/bin
ENV PYTHON=python3.12

# Upgrade openssl to fix CVE-2026-45447 (base image is a pinned/legacy ubuntu20.04 build)
RUN apt-get update && \
    apt-get upgrade -y openssl libssl1.1 curl libcurl4 tar zlib1g libc6 libc-bin && \
    rm -rf /var/lib/apt/lists/*

RUN --mount=from=uv,source=/uv,target=/usr/local/bin/uv \
    uv --no-cache python install 3.12.13 && \
    ln -s /usr/local/bin/python3.12 /usr/local/bin/python3 && \
    rm -rf /opt/uv/python/*/lib/python3.12/site-packages/pip*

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
ENV LD_PRELOAD=/milvus/lib/libjemalloc.so
ENV MALLOC_CONF=background_thread:true
# Milvus provides task-level parallelism; keep BLAS calls single-threaded by default.
ENV OPENBLAS_NUM_THREADS=1

# Run as milvus by default; downstream images may select another user at build time.
USER ${MILVUS_RUNTIME_USER}

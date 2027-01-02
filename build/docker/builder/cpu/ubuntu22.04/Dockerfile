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

FROM ghcr.io/astral-sh/uv:0.11.23 AS uv

FROM ubuntu:jammy-20240530

ARG TARGETARCH

RUN apt-get update && apt-get install -y --no-install-recommends wget curl ca-certificates gnupg2 \
    g++ gcc gfortran gdb gdbserver ninja-build git make ccache libssl-dev zlib1g-dev zip unzip \
    clang-format-15 clang-tidy-15 lcov libtool m4 autoconf automake \
    pkg-config uuid-dev libaio-dev software-properties-common lld && \
    DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends tzdata && \
        ln -sf /usr/share/zoneinfo/Etc/UTC /etc/localtime && \
        echo "Etc/UTC" > /etc/timezone && \
    apt-get remove --purge -y && \
    rm -rf /var/lib/apt/lists/*

COPY --from=uv /uv /usr/local/bin/uv
ENV UV_PYTHON_INSTALL_DIR=/opt/uv/python
ENV UV_PYTHON_BIN_DIR=/usr/local/bin
ENV UV_TOOL_DIR=/opt/uv/tools
ENV UV_TOOL_BIN_DIR=/usr/local/bin
ENV PYTHON=python3.12
RUN uv python install 3.12.13 && \
    ln -s /usr/local/bin/python3.12 /usr/local/bin/python3 && \
    uv pip install --python python3.12 --system --break-system-packages \
        setuptools==80.9.0 wheel==0.45.1 && \
    uv tool install --python python3.12 conan==2.33.0


# upgrade gcc to 12 (keep as fallback for `WITH_COMPILER=gcc-12` opt-outs)
RUN apt-get update && apt-get install -y gcc-12 g++-12 && cd /usr/bin \
    && unlink gcc && ln -s gcc-12 gcc \
    && unlink g++ && ln -s g++-12 g++ \
    && unlink gcov && ln -s gcov-12 gcov


# Install gcc-15 and make it the default compiler.
# Note: the toolchain PPA also upgrades the libstdc++6 runtime to its newest
# PPA build (currently 16.x), which applies to every build in this image, not
# only gcc-15 builds.
RUN add-apt-repository -y ppa:ubuntu-toolchain-r/test && \
    apt-get update && apt-get install -y \
        gcc-15=15.2.0-15ubuntu1~22~ppa2 g++-15=15.2.0-15ubuntu1~22~ppa2 && \
    cd /usr/bin && \
    unlink gcc && ln -s gcc-15 gcc && \
    unlink g++ && ln -s g++-15 g++ && \
    unlink gcov && ln -s gcov-15 gcov && \
    apt-get clean && rm -rf /var/cache/apt/archives/* /var/lib/apt/lists/*


RUN echo "target arch $TARGETARCH"
RUN wget -qO- "https://cmake.org/files/v3.31/cmake-3.31.8-linux-`uname -m`.tar.gz" | tar --strip-components=1 -xz -C /usr/local

# Install Go
ENV GOPATH /go
ENV GOROOT /usr/local/go
ENV GO111MODULE on
ENV PATH $GOPATH/bin:$GOROOT/bin:$PATH
RUN mkdir -p /usr/local/go && wget -qO- "https://go.dev/dl/go1.26.12.linux-$TARGETARCH.tar.gz" | tar --strip-components=1 -xz -C /usr/local/go && \
    mkdir -p "$GOPATH/src" "$GOPATH/bin" && \
    go clean --modcache && \
    chmod -R 777 "$GOPATH" && chmod -R a+w $(go env GOTOOLDIR)

# refer: https://code.visualstudio.com/docs/remote/containers-advanced#_avoiding-extension-reinstalls-on-container-rebuild
RUN mkdir -p /home/milvus/.vscode-server/extensions \
    /home/milvus/.vscode-server-insiders/extensions \
    && chmod -R 777 /home/milvus

COPY --chown=0:0 build/docker/builder/entrypoint.sh /

RUN curl https://sh.rustup.rs -sSf | \
    sh -s -- --default-toolchain=1.95.0 -y

ENV PATH=/root/.cargo/bin:$PATH

ENTRYPOINT [ "/entrypoint.sh" ]
CMD ["tail", "-f", "/dev/null"]

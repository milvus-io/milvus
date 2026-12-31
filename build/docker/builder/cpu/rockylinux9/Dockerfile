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

FROM rockylinux/rockylinux:9

ARG TARGETARCH

# Rocky 9 ships with GCC 11 and Python 3.9 by default.
# Enable CRB (CodeReady Builder) repo for texinfo and related build tools.
RUN dnf install -y dnf-plugins-core epel-release && \
    dnf config-manager --set-enabled crb && \
    dnf install -y \
        wget g++ gcc gcc-gfortran gdb libatomic libstdc++-static ninja-build git make zip unzip tar which \
        autoconf automake perl-FindBin texinfo ccache \
        pkg-config openssl-devel libuuid-devel libaio libaio-devel perl-IPC-Cmd perl-Digest-SHA \
        libasan tzdata libtool && \
    rm -rf /var/cache/dnf/*

# Install gcc-toolset-15 and make it the default compiler (the gcc-11 default
# is kept installed as a fallback for `WITH_COMPILER=gcc-11` opt-outs). The
# toolset ships its own runtime under /opt/rh and does not upgrade the system
# libstdc++. Link the versioned binaries into /usr/bin so
# scripts/select_compiler.sh can find them, then point the unversioned
# `gcc`/`g++` at the toolset. Rocky 9's /usr/bin/gcc is a plain file (not an
# update-alternatives symlink), so `alternatives --install` cannot manage it;
# replace it with a symlink like the ubuntu images do.
RUN dnf install -y gcc-toolset-15-15.0-9.el9 \
        gcc-toolset-15-gcc-15.2.1-7.4.el9_9 \
        gcc-toolset-15-gcc-c++-15.2.1-7.4.el9_9 && \
    ln -sf /opt/rh/gcc-toolset-15/root/usr/bin/gcc /usr/bin/gcc-15 && \
    ln -sf /opt/rh/gcc-toolset-15/root/usr/bin/g++ /usr/bin/g++-15 && \
    cd /usr/bin && \
    rm -f gcc && ln -s gcc-15 gcc && \
    rm -f g++ && ln -s g++-15 g++ && \
    rm -rf /var/cache/dnf/*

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


ENV GOPATH /go
ENV GOROOT /usr/local/go
ENV GO111MODULE on
ENV PATH $GOPATH/bin:$GOROOT/bin:$PATH
RUN mkdir -p /usr/local/go && wget -qO- "https://go.dev/dl/go1.26.12.linux-$TARGETARCH.tar.gz" | tar --strip-components=1 -xz -C /usr/local/go && \
    mkdir -p "$GOPATH/src" "$GOPATH/bin" && \
    go clean --modcache && \
    chmod -R 777 "$GOPATH" && chmod -R a+w $(go env GOTOOLDIR)


RUN echo "target arch $TARGETARCH"
RUN wget -qO- "https://cmake.org/files/v3.27/cmake-3.27.5-linux-`uname -m`.tar.gz" | tar --strip-components=1 -xz -C /usr/local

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

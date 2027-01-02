FROM ghcr.io/astral-sh/uv:0.11.23 AS uv

FROM nvidia/cuda:13.2.0-devel-ubuntu22.04 as builder

ARG TARGETARCH

RUN apt-get update && apt-get install -y --no-install-recommends wget curl ca-certificates gnupg2 ninja-build && \
    wget -qO- "https://cmake.org/files/v3.31/cmake-3.31.8-linux-`uname -m`.tar.gz" | tar --strip-components=1 -xz -C /usr/local && \
    apt-get update && apt-get install -y --no-install-recommends \
    g++ gcc gfortran git make ccache libssl-dev zlib1g-dev zip unzip \
    clang-format-15 clang-tidy-15  lcov libtool m4 autoconf automake \
    pkg-config uuid-dev libaio-dev libgoogle-perftools-dev software-properties-common lld && \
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
# cuda-tile is the cuTile kernel generator that the cuVS GPU backend (the
# default knowhere index engine with WITH_GPU=ON) requires at configure time.
RUN uv python install 3.12.13 && \
    ln -s /usr/local/bin/python3.12 /usr/local/bin/python3 && \
    uv pip install --python python3.12 --system --break-system-packages \
        setuptools==80.9.0 wheel==0.45.1 \
        'cuda-tile[tileiras]==1.9.0' && \
    uv tool install --python python3.12 conan==2.33.0

# upgrade gcc to 12 (keep as fallback for `WITH_COMPILER=gcc-12` opt-outs)
RUN apt-get update && apt-get install -y gcc-12 g++-12 && cd /usr/bin \
    && unlink gcc && ln -s gcc-12 gcc \
    && unlink g++ && ln -s g++-12 g++ \
    && unlink gcov && ln -s gcov-12 gcov


# Install gcc-15 and make it the default compiler. nvcc uses the selected host
# compiler via CMAKE_CUDA_HOST_COMPILER (from CXX).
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


# Install go
RUN mkdir -p /usr/local/go && wget -qO- "https://go.dev/dl/go1.26.12.linux-$TARGETARCH.tar.gz" | tar --strip-components=1 -xz -C /usr/local/go
# Install conan
# Install rust
RUN curl https://sh.rustup.rs -sSf | \
    sh -s -- --default-toolchain=1.95.0 -y
ENV PATH=/root/.cargo/bin:/usr/local/bin:/usr/local/go/bin:$PATH

# refer: https://code.visualstudio.com/docs/remote/containers-advanced#_avoiding-extension-reinstalls-on-container-rebuild
RUN mkdir -p /home/milvus/.vscode-server/extensions \
    /home/milvus/.vscode-server-insiders/extensions \
    && chmod -R 777 /home/milvus



RUN wget -O /tini https://github.com/krallin/tini/releases/download/v0.19.0/tini-$TARGETARCH && \
    chmod +x /tini


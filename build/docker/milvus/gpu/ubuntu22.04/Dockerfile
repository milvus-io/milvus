FROM nvidia/cuda:13.2.0-runtime-ubuntu22.04

ARG TARGETARCH
ARG MILVUS_RUNTIME_USER=milvus:milvus

# Install ca-certificates first, then switch to HTTPS and install other packages
# Include installed packages with Ubuntu security updates. A full upgrade also replaces CUDA libraries.
RUN apt-get update && \
    apt-get install -y --no-install-recommends ca-certificates && \
    sed -i 's/http:/https:/g' /etc/apt/sources.list && \
    apt-get update && \
    apt-get install -y --no-install-recommends --only-upgrade \
        '?and(?upgradable,?archive(^jammy-security$))' \
        apt openssl libssl3 curl libcurl4 tar zlib1g libc6 libc-bin && \
    apt-get install -y --no-install-recommends curl libaio-dev libgomp1 && \
    DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends tzdata && \
        ln -sf /usr/share/zoneinfo/Etc/UTC /etc/localtime && \
        echo "Etc/UTC" > /etc/timezone && \
    apt-get remove --purge -y && \
    rm -rf /var/lib/apt/lists/*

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
ENV LD_PRELOAD=/milvus/lib/libjemalloc.so
ENV MALLOC_CONF=background_thread:true
# Milvus provides task-level parallelism; keep BLAS calls single-threaded by default.
ENV OPENBLAS_NUM_THREADS=1
ENV OPENSSL_MODULES=/milvus/lib/ossl-modules

# Generate fipsmodule.cnf for FIPS module integrity self-test.
# FIPS activation is handled programmatically at startup — no OPENSSL_CONF needed.
USER milvus:milvus
RUN openssl fipsinstall -out /milvus/configs/ssl/fipsmodule.cnf -module /milvus/lib/ossl-modules/fips.so

# Run as milvus by default; downstream images may select another user at build time.
USER ${MILVUS_RUNTIME_USER}

ENTRYPOINT ["/tini", "--"]

WORKDIR /milvus

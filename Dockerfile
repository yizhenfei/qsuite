# syntax=docker/dockerfile:1

# -----------------------------------------------------------------------------
# Stage 1: Build Web Console static assets
# -----------------------------------------------------------------------------
FROM node:22-bookworm-slim AS web-builder
WORKDIR /src/web
COPY web/package.json web/package-lock.json ./
RUN --mount=type=cache,id=qsuite-npm-cache,target=/root/.npm \
    npm ci --include=dev
COPY web/ ./
RUN npm run build

# -----------------------------------------------------------------------------
# Stage 2: Fetch & verify official LightGBM shared library (lib_lightgbm.so)
# -----------------------------------------------------------------------------
FROM debian:bookworm-slim AS lgbm-fetcher
ARG LIGHTGBM_VERSION=v4.6.0
ARG LIGHTGBM_SO_SHA256=237f15e1362a5abab4be0fae14aebba7bb278763f3412a82c50ab9d1fc0dc8bd
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates curl \
    && rm -rf /var/lib/apt/lists/* \
    && curl -fsSL "https://github.com/lightgbm-org/LightGBM/releases/download/${LIGHTGBM_VERSION}/lib_lightgbm.so" \
       -o /tmp/lib_lightgbm.so \
    && echo "${LIGHTGBM_SO_SHA256}  /tmp/lib_lightgbm.so" | sha256sum -c - \
    && chmod 0755 /tmp/lib_lightgbm.so

# -----------------------------------------------------------------------------
# Stage 3: Build QSuite release binaries with embedded QSUITE_BUILD_ID
# -----------------------------------------------------------------------------
FROM rust:1-bookworm AS rust-builder
WORKDIR /src
ARG TARGETARCH
COPY Cargo.toml Cargo.lock qsuited.toml.example qworker.toml.example ./
COPY data/ ./data/
COPY deploy/run-remote-worker.sh ./deploy/run-remote-worker.sh
COPY crates/ ./crates/
COPY bins/ ./bins/
ARG QSUITE_BUILD_ID=""
ENV QSUITE_BUILD_ID=${QSUITE_BUILD_ID}
RUN --mount=type=cache,id=qsuite-cargo-registry,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,id=qsuite-cargo-git,target=/usr/local/cargo/git,sharing=locked \
    --mount=type=cache,id=qsuite-cargo-target-${TARGETARCH},target=/src/target,sharing=locked \
    cargo build --release --locked \
      --bin qsuited \
      --bin qworker \
      --bin qdata \
      --bin qsuite \
    && mkdir -p /out \
    && cp /src/target/release/qsuited \
          /src/target/release/qworker \
          /src/target/release/qdata \
          /src/target/release/qsuite \
          /out/

# -----------------------------------------------------------------------------
# Stage 3.5: Minimal release payload (binaries + web static assets only)
# Used by scripts/deploy-prod.sh to transfer only the ~25-30 MiB app payload.
# -----------------------------------------------------------------------------
FROM scratch AS artifacts
COPY --from=rust-builder \
    /out/qsuited \
    /out/qworker \
    /out/qdata \
    /out/qsuite \
    /bin/
COPY --from=web-builder /src/web/dist /web/dist

# -----------------------------------------------------------------------------
# Stage 4: Shared minimal runtime base (Master & Remote stateless Worker)
# -----------------------------------------------------------------------------
FROM debian:bookworm-slim AS runtime-base

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    libgomp1=12.2.0-14+deb12u1 \
    libstdc++6 \
    tini \
    tzdata \
    && rm -rf /var/lib/apt/lists/*

COPY --from=lgbm-fetcher /tmp/lib_lightgbm.so /usr/local/lib/lib_lightgbm.so
RUN ldconfig

# -----------------------------------------------------------------------------
# Stage 5: Minimal stateless remote Worker image (qworker + LightGBM runtime only)
# -----------------------------------------------------------------------------
FROM runtime-base AS worker-runtime

COPY --from=rust-builder /out/qworker /usr/local/bin/qworker

# Match the local worker's glibc policy. Repeated projections on different
# pool threads should return large, temporary buffers to the OS.
ENV MALLOC_MMAP_THRESHOLD_=1048576 MALLOC_ARENA_MAX=4 MALLOC_TRIM_THRESHOLD_=131072
ENV RUST_LOG=info CANDLE_NUM_THREADS=1 RAYON_NUM_THREADS=1
ENTRYPOINT ["/usr/bin/tini", "--"]
CMD ["qworker", "--config", "/etc/qsuite/qworker.toml"]

# -----------------------------------------------------------------------------
# Stage 6: Master control-plane image (final default target)
# Ordered from lowest-change base environment to highest-change app layer
# so daily SSH-tunnel `docker push` only transfers the ~15-25 MiB top layer.
# -----------------------------------------------------------------------------
FROM runtime-base AS master-runtime

RUN apt-get update && apt-get install -y --no-install-recommends \
    curl \
    gnupg \
    gcc \
    libc6-dev \
    python3 \
    python3-pip \
    python3-venv \
    && mkdir -p /etc/apt/keyrings \
    && curl -fsSL https://deb.nodesource.com/gpgkey/nodesource-repo.gpg.key -o /tmp/nodesource.asc \
    && gpg --batch --dearmor -o /etc/apt/keyrings/nodesource.gpg /tmp/nodesource.asc \
    && rm -f /tmp/nodesource.asc \
    && echo "deb [signed-by=/etc/apt/keyrings/nodesource.gpg] https://deb.nodesource.com/node_22.x nodistro main" \
       > /etc/apt/sources.list.d/nodesource.list \
    && apt-get update \
    && apt-get install -y --no-install-recommends nodejs \
    && npm install -g @openai/codex \
    && npm cache clean --force \
    && rm -rf /var/lib/apt/lists/*

COPY --from=rust-builder /usr/local/rustup /usr/local/rustup
COPY --from=rust-builder /usr/local/cargo/bin/cargo /usr/local/cargo/bin/rustc /usr/local/cargo/bin/
ENV RUSTUP_HOME=/usr/local/rustup CARGO_HOME=/usr/local/cargo PATH="/usr/local/cargo/bin:${PATH}"

# Frequently updated application layer placed last for fast incremental push/pull
COPY --from=rust-builder \
    /out/qsuited \
    /out/qworker \
    /out/qdata \
    /out/qsuite \
    /usr/local/bin/
COPY --from=web-builder /src/web/dist /app/web/dist

ENV RUST_LOG=info CANDLE_NUM_THREADS=1 RAYON_NUM_THREADS=1
ENTRYPOINT ["/usr/bin/tini", "--"]
CMD ["qsuited", "--config", "/data/qsuite/qsuited.toml"]

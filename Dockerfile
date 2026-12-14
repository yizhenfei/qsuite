# syntax=docker/dockerfile:1

# -----------------------------------------------------------------------------
# Stage 1: Build Web Console static assets
# -----------------------------------------------------------------------------
FROM node:22-bookworm-slim AS web-builder
WORKDIR /src/web
COPY web/package.json web/package-lock.json ./
RUN npm ci --include=dev
COPY web/ ./
RUN npm run build

# -----------------------------------------------------------------------------
# Stage 2: Build LightGBM shared library (lib_lightgbm.so with OpenMP)
# -----------------------------------------------------------------------------
FROM debian:bookworm-slim AS lgbm-builder
ARG LIGHTGBM_VERSION=v4.6.0
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential cmake git ca-certificates libomp-dev \
    && rm -rf /var/lib/apt/lists/*
RUN git clone --recursive --branch "${LIGHTGBM_VERSION}" --depth 1 \
    https://github.com/microsoft/LightGBM.git /tmp/LightGBM \
    && cmake -B /tmp/LightGBM/build -S /tmp/LightGBM -DCMAKE_BUILD_TYPE=Release \
    && cmake --build /tmp/LightGBM/build --target _lightgbm -j"$(nproc)"

# -----------------------------------------------------------------------------
# Stage 3: Build QSuite release binaries with embedded QSUITE_BUILD_ID
# -----------------------------------------------------------------------------
FROM rust:1.89-bookworm AS rust-builder
WORKDIR /src
ARG QSUITE_BUILD_ID=""
ENV QSUITE_BUILD_ID=${QSUITE_BUILD_ID}
COPY Cargo.toml Cargo.lock qsuited.toml.example qworker.toml.example ./
COPY crates/ ./crates/
COPY bins/ ./bins/
RUN cargo build --release --locked \
    --bin qsuited \
    --bin qworker \
    --bin qdata \
    --bin qfactor \
    --bin qbacktest

# -----------------------------------------------------------------------------
# Stage 4: Unified Runtime Image (Master qsuited + Remote stateless qworker)
# Ordered from lowest-change base environment to highest-change app layer
# so daily SSH-tunnel `docker push` only transfers the ~15-25 MiB top layer.
# -----------------------------------------------------------------------------
FROM debian:bookworm-slim AS runtime

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    curl \
    gnupg \
    libgomp1 \
    libstdc++6 \
    python3 \
    python3-pip \
    python3-venv \
    tini \
    tzdata \
    && mkdir -p /etc/apt/keyrings \
    && curl -fsSL https://deb.nodesource.com/gpgkey/nodesource-repo.gpg.key \
       | gpg --dearmor -o /etc/apt/keyrings/nodesource.gpg \
    && echo "deb [signed-by=/etc/apt/keyrings/nodesource.gpg] https://deb.nodesource.com/node_22.x nodistro main" \
       > /etc/apt/sources.list.d/nodesource.list \
    && apt-get update \
    && apt-get install -y --no-install-recommends nodejs \
    && npm install -g @openai/codex \
    && npm cache clean --force \
    && rm -rf /var/lib/apt/lists/*

COPY --from=lgbm-builder /tmp/LightGBM/lib_lightgbm.so /usr/local/lib/lib_lightgbm.so
RUN ldconfig

# Frequently updated application layer placed last for fast incremental push/pull
COPY --from=rust-builder \
    /src/target/release/qsuited \
    /src/target/release/qworker \
    /src/target/release/qdata \
    /src/target/release/qfactor \
    /src/target/release/qbacktest \
    /usr/local/bin/
COPY --from=web-builder /src/web/dist /app/web/dist

ENV RUST_LOG=info
ENTRYPOINT ["/usr/bin/tini", "--"]
CMD ["qsuited", "--config", "/data/qsuite/qsuited.toml"]

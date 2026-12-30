# Multi-stage build for ox-runtime Kubernetes pod (Mix release + zero-import WASM evaluator, non-root, minimal runtime).
FROM rust:1.93-slim-bookworm AS wasm-builder

RUN rustup target add wasm32-unknown-unknown

WORKDIR /src/guests/eval_js
COPY guests/eval_js ./
RUN cargo build --release --target wasm32-unknown-unknown

WORKDIR /src/guests/chat_agent
COPY guests/chat_agent ./
RUN cargo build --release --target wasm32-unknown-unknown

# --- Self-hosted FTLC WASM compiler stage (ftlc.wasm: C23/C++23 -> wasm32-wasi) ---
FROM debian:bookworm-20250317-slim AS ftlc-builder

ARG FTLC_VERSION=0.5.4
RUN apt-get update -y && \
    apt-get install -y --no-install-recommends curl git ca-certificates && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /src/ftlc
RUN set -eux; \
    ARCH="$(uname -m)"; \
    case "$ARCH" in \
      x86_64)  ASSET="ftlc-x64-linux"; SHA="34b5bee74a1f50a0aeea374d0bfaa38757973dea15dae98f3fb5132285d7d3f7" ;; \
      aarch64) ASSET="ftlc-a64-linux"; SHA="1e63ac208841fcfb80c8973afe1ff97ba67f9b5726decf472aec80c090d60ac5" ;; \
      *) echo "Unsupported arch: $ARCH" >&2; exit 1 ;; \
    esac; \
    curl -fsSL "https://github.com/rysana-os/ftlc/releases/download/${FTLC_VERSION}/${ASSET}" -o /usr/local/bin/ftlc; \
    echo "${SHA}  /usr/local/bin/ftlc" | sha256sum -c -; \
    chmod +x /usr/local/bin/ftlc; \
    git clone --depth 1 --branch "${FTLC_VERSION}" https://github.com/rysana-os/ftlc.git /src/ftlc; \
    mkdir -p build/gen/wasm32-wasi build/wasm32-wasi; \
    ftlc -std=c++23 -O3 src/tools/mkembed.cpp -o build/mkembed; \
    build/mkembed src build/gen/wasm32-wasi wasm32-wasi; \
    ftlc -std=c++23 -O3 -DFTL_ARCH_WASM32 -DFTL_OS_WASI -Isrc -Ibuild/gen/wasm32-wasi src/tools/mkimage.cpp -o build/mkimage-wasm32-wasi; \
    build/mkimage-wasm32-wasi build/gen/wasm32-wasi/libimage.bin build/gen/wasm32-wasi/libimage_embed.cpp; \
    ftlc -std=c++23 -O3 -Wall -Wextra -Wno-unused-parameter -DFTL_ARCH_WASM32 -DFTL_OS_WASI -Isrc -Ibuild/gen/wasm32-wasi src/unity.cpp -static -o build/cross-wasm32-wasi; \
    ./build/cross-wasm32-wasi -std=c++23 -O3 -Wall -Wextra -Wno-unused-parameter -DFTL_ARCH_WASM32 -DFTL_OS_WASI -Isrc -Ibuild/gen/wasm32-wasi src/unity.cpp -o build/wasm32-wasi/ftlc.wasm

# --- Hardened DuckDB CLI + pre-bundled httpfs/parquet extensions stage ---
FROM debian:bookworm-20250317-slim AS duckdb-builder

ARG DUCKDB_VERSION=1.1.3
RUN apt-get update -y && \
    apt-get install -y --no-install-recommends curl unzip ca-certificates && \
    rm -rf /var/lib/apt/lists/* && \
    set -eux; \
    ARCH="$(uname -m)"; \
    case "$ARCH" in \
      x86_64)  ASSET="duckdb_cli-linux-amd64.zip";   SHA="efd0fccdb1a28d9ec7a6ebfcde59900068b8ba43a846c9b553c0fd2bbe4acf43" ;; \
      aarch64) ASSET="duckdb_cli-linux-aarch64.zip"; SHA="6e6caaab69a9c8d77c4400e88197695b072a98b678f6f8ffb015af4f02b13618" ;; \
      *) echo "Unsupported arch for DuckDB: $ARCH" >&2; exit 1 ;; \
    esac; \
    curl -fsSL "https://github.com/duckdb/duckdb/releases/download/v${DUCKDB_VERSION}/${ASSET}" -o /tmp/duckdb.zip; \
    echo "${SHA}  /tmp/duckdb.zip" | sha256sum -c -; \
    unzip -q /tmp/duckdb.zip -d /usr/local/bin; \
    chmod 0755 /usr/local/bin/duckdb; \
    rm -f /tmp/duckdb.zip; \
    mkdir -p /opt/duckdb_extensions; \
    /usr/local/bin/duckdb :memory: -bail -batch -c "SET extension_directory='/opt/duckdb_extensions'; INSTALL httpfs; INSTALL parquet; INSTALL json;" -no-stdin

# --- Elixir release stage ---
FROM hexpm/elixir:1.18.3-erlang-27.3-debian-bookworm-20250317-slim AS builder

ENV MIX_ENV=prod

RUN apt-get update -y && \
    apt-get install -y --no-install-recommends build-essential git ca-certificates && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /app

RUN mix local.hex --force && mix local.rebar --force

COPY mix.exs mix.lock ./
RUN mix deps.get --only $MIX_ENV
COPY config config
RUN mix deps.compile

COPY lib lib
RUN mix compile && mix release

# --- Runtime stage ---
FROM debian:bookworm-20250317-slim AS runtime

RUN apt-get update -y && \
    apt-get install -y --no-install-recommends libstdc++6 openssl libncurses6 ca-certificates procps && \
    rm -rf /var/lib/apt/lists/* && \
    groupadd --gid 1000 ox && \
    useradd --uid 1000 --gid 1000 --create-home --shell /usr/sbin/nologin ox && \
    mkdir -p /data && chown 1000:1000 /data

ENV LANG=C.UTF-8 \
    MIX_ENV=prod \
    HOME=/tmp \
    RELEASE_TMP=/tmp \
    RELEASE_DISTRIBUTION=none \
    ERL_CRASH_DUMP=/dev/null \
    OX_RUNTIME_DATA_DIR=/data \
    OX_RUNTIME_HEALTH_PORT=8080 \
    OX_RUNTIME_API_PORT=4000 \
    OX_RUNTIME_DUCKDB_BIN=/usr/local/bin/duckdb \
    OX_RUNTIME_DUCKDB_EXTENSION_DIR=/app/priv/duckdb_extensions

WORKDIR /app
COPY --from=builder --chown=0:0 /app/_build/prod/rel/ox_runtime ./
COPY --from=wasm-builder --chown=0:0 /src/guests/eval_js/target/wasm32-unknown-unknown/release/eval_js.wasm /app/priv/evaluators/eval_js.wasm
COPY --from=wasm-builder --chown=0:0 /src/guests/chat_agent/target/wasm32-unknown-unknown/release/chat_agent.wasm /app/priv/guests/chat_agent.wasm
COPY --from=ftlc-builder --chown=0:0 /src/ftlc/build/wasm32-wasi/ftlc.wasm /app/priv/evaluators/ftlc.wasm
COPY --from=duckdb-builder --chown=0:0 /usr/local/bin/duckdb /usr/local/bin/duckdb
COPY --from=duckdb-builder --chown=0:0 /opt/duckdb_extensions /app/priv/duckdb_extensions

USER 1000:1000
VOLUME ["/data"]
EXPOSE 8080 4000

ENTRYPOINT ["/app/bin/ox_runtime"]
CMD ["start"]

# Multi-stage build for ox-runtime Kubernetes pod (Mix release + zero-import WASM evaluator, non-root, minimal runtime).
FROM rust:1.93-slim-bookworm AS wasm-builder

RUN rustup target add wasm32-unknown-unknown

WORKDIR /src/guests/eval_js
COPY guests/eval_js ./
RUN cargo build --release --target wasm32-unknown-unknown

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
    apt-get install -y --no-install-recommends libstdc++6 openssl libncurses6 ca-certificates && \
    rm -rf /var/lib/apt/lists/* && \
    groupadd --gid 1000 ox && \
    useradd --uid 1000 --gid 1000 --create-home --shell /usr/sbin/nologin ox && \
    mkdir -p /data && chown 1000:1000 /data

ENV LANG=C.UTF-8 \
    MIX_ENV=prod \
    HOME=/tmp \
    RELEASE_TMP=/tmp \
    RELEASE_DISTRIBUTION=none \
    OX_RUNTIME_DATA_DIR=/data \
    OX_RUNTIME_HEALTH_PORT=8080

WORKDIR /app
COPY --from=builder --chown=1000:1000 /app/_build/prod/rel/ox_runtime ./
COPY --from=wasm-builder --chown=1000:1000 /src/guests/eval_js/target/wasm32-unknown-unknown/release/eval_js.wasm /app/priv/evaluators/eval_js.wasm

USER 1000:1000
VOLUME ["/data"]
EXPOSE 8080

ENTRYPOINT ["/app/bin/ox_runtime"]
CMD ["start"]

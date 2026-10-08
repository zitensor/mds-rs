# 编译器版本刻意用较新的 slim 镜像:
# Cargo.lock 里的传递依赖 (time / icu_*) 会不断上抬 MSRV ——
# 1.78 挂在 time-0.3.47 的 edition2024, 1.85 又挂在 icu_*@2.2 要求的 1.86。
# 锁死一个刚好够用的版本只会在下次 cargo update 后再炸一遍。
FROM rust:1-slim-trixie AS builder

RUN apt-get update && apt-get install -y pkg-config libssl-dev && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY src ./src

RUN cargo build --release --locked

FROM debian:trixie-slim

RUN apt-get update && apt-get install -y ca-certificates libssl3t64 && rm -rf /var/lib/apt/lists/*

COPY --from=builder /app/target/release/mds-rs /usr/local/bin/mds

ENTRYPOINT ["mds"]

# 1. Aşama: Bağımlılık önbellekli Rust derleyici katmanı (Builder)
FROM rust:slim-bookworm AS builder

WORKDIR /app

# Yalnızca Cargo manifestlerini kopyala ve sahte main.rs ile bağımlılık katmanını önbellekle
COPY Cargo.toml Cargo.lock ./
RUN mkdir src \
    && echo "fn main() {}" > src/main.rs \
    && cargo build --release --locked \
    && rm -rf src target/release/deps/l2_stream* target/release/l2-stream*

# Gerçek kaynak kodunu kopyala ve yalnızca uygulama katmanını derle
COPY src ./src
RUN touch src/main.rs && cargo build --release --locked

# 2. Aşama: Minimum saldırı yüzeyli çalışma imajı (Runtime)
FROM debian:bookworm-slim AS runtime

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
RUN mkdir -p /app/data

COPY --from=builder /app/target/release/l2-stream /usr/local/bin/l2-stream

ENV L2_DATA_DIR=/app/data

CMD ["/usr/local/bin/l2-stream"]

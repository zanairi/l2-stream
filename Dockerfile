# 1. Aşama: Bağımlılık önbellekli Rust derleyici katmanı (Builder)
FROM rust:1.100-slim-bookworm AS builder

WORKDIR /app

# Yalnızca Cargo manifestlerini kopyala ve sahte main.rs ile bağımlılık katmanını önbellekle
COPY Cargo.toml Cargo.lock ./
RUN mkdir src \
    && echo "fn main() {}" > src/main.rs \
    && cargo build --release --locked \
    && rm -rf src target/release/deps/l2_stream* target/release/l2-stream*

# Gerçek kaynak kodunu kopyala ve yalnızca uygulama katmanını derle
COPY src ./src
RUN touch src/main.rs && cargo build --release --locked && mkdir data

# 2. Aşama: Yalnızca program, C kütüphanesi ve kök sertifikalar; kabuk ve paket yöneticisi yok (Runtime)
FROM gcr.io/distroless/cc-debian13 AS runtime

COPY --from=builder /app/target/release/l2-stream /usr/local/bin/l2-stream
COPY --from=builder --chown=1000:1000 /app/data /app/data

ENV L2_DATA_DIR=/app/data

# Root yetkisi gerekmez
USER 1000:1000

CMD ["/usr/local/bin/l2-stream"]

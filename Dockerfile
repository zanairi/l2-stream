# Stage 1: build, with dependencies cached in their own layer
FROM rust:1.100-slim-bookworm AS builder

WORKDIR /app

# Build only the dependencies first, using a placeholder main.rs
COPY Cargo.toml Cargo.lock ./
RUN mkdir src \
    && echo "fn main() {}" > src/main.rs \
    && cargo build --release --locked \
    && rm -rf src target/release/deps/l2_stream* target/release/l2-stream*

# Then build the application itself
COPY src ./src
RUN touch src/main.rs && cargo build --release --locked && mkdir data

# Stage 2: runtime with only the program, the C library and root certificates; no shell or package manager
FROM gcr.io/distroless/cc-debian13 AS runtime

COPY --from=builder /app/target/release/l2-stream /usr/local/bin/l2-stream
COPY --from=builder --chown=1000:1000 /app/data /app/data

ENV L2_DATA_DIR=/app/data

# Root is not needed
USER 1000:1000

CMD ["/usr/local/bin/l2-stream"]

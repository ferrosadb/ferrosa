FROM mirror.gcr.io/library/rust:1.94-slim@sha256:cf09adf8c3ebaba10779e5c23ff7fe4df4cccdab8a91f199b0c142c53fef3e1a AS builder
WORKDIR /tests
COPY Cargo.toml Cargo.lock* ./
COPY src ./src
RUN cargo build --release

FROM mirror.gcr.io/library/debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/*
WORKDIR /tests
COPY --from=builder /tests/target/release/ferrosa-rust-driver-test .
CMD ["./ferrosa-rust-driver-test"]

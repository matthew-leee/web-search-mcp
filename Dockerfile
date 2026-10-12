# syntax=docker/dockerfile:1
# Engine daemon image (arm64 and amd64; build natively or with buildx).
# Rust core per Decisions S007; TLS uses rustls+ring, SQLite is bundled, so the
# runtime needs only glibc.

FROM rust:1-slim-bookworm AS build
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked -p mcp --bin wsm-mcp \
 && install -D -m 0755 target/release/wsm-mcp /out/wsm-mcp \
 && install -d -o 65532 -g 65532 /out/data

FROM gcr.io/distroless/cc-debian12:nonroot
COPY --from=build /out/wsm-mcp /usr/local/bin/wsm-mcp
# Named volumes inherit this ownership, so the non-root daemon can write its
# ledger and lock file.
COPY --from=build --chown=65532:65532 /out/data /data
USER 65532:65532
EXPOSE 8787
ENTRYPOINT ["/usr/local/bin/wsm-mcp"]
CMD ["daemon"]

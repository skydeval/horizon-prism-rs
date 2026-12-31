# horizon-prism-rs image (design v1 §11.4).
# Build context: repository root (compose sets context: ..).

# ---- builder ----
FROM rust:1.90-bookworm AS builder

RUN apt-get update \
    && apt-get install -y --no-install-recommends pkg-config libssl-dev \
    && rm -rf /var/lib/apt/lists/*

# kryphocron-lexicons' build script invokes proto-blue-codegen as a subprocess.
RUN cargo install proto-blue-codegen --locked --version 0.3.3
# The official image installs the minimal rustup profile, which omits clippy.
RUN rustup component add clippy

WORKDIR /build
# The whole workspace: Cargo.toml, Cargo.lock, src/, crates/ (migrations/, which
# sqlx::migrate! embeds, is in crates/core) and clippy.toml (the disallowed
# codec surface, enforced by the clippy step below). target/ is excluded by
# .dockerignore.
COPY horizon-prism-rs/ ./
# The custom lexicons, compiled in by build.rs from ../lexicons (the admin
# Instance page serves them).
COPY lexicons/ /lexicons/

# Private-table source check: private tables may only be named under
# src/private_tier/ and src/private_contract/, and the system accounts'
# tables only under src/system_accounts/. Any other source file of any crate
# naming one fails the build.
RUN sh scripts/check-private-tables.sh

# A deploy image never carries the stand-in exception: no cargo config or
# flags that could turn debug assertions on in a release build.
ENV RUSTFLAGS="" CARGO_ENCODED_RUSTFLAGS="" CARGO_PROFILE_RELEASE_DEBUG_ASSERTIONS=false
RUN test ! -e .cargo/config.toml && test ! -e .cargo/config

# Enforces the private-tier codec guard (design §6.3); a violation fails the build.
# What ships is linted on its own as well: beside the tests, the libraries
# are built with their test helpers.
RUN cargo clippy --release --locked --workspace --lib --bins -- -D warnings
RUN cargo clippy --release --locked --workspace --all-targets -- -D warnings
RUN sh scripts/check-no-testing.sh
RUN cargo build --release --locked --bin horizon-prism-rs
RUN mkdir -p /out && cp target/release/horizon-prism-rs /out/horizon-prism-rs
# The lock: the binary that ships is grepped for the feature's marker, and a
# missing file (grep exit 2) fails the build too.
RUN rc=0; grep -a -q 'HPRS_STANDIN_HOSTS_BUILD' /out/horizon-prism-rs || rc=$?; \
    if [ "$rc" -eq 0 ]; then echo 'refusing: this binary carries the standin-hosts feature'; exit 1; fi; \
    if [ "$rc" -ne 1 ]; then echo "standin check: grep failed ($rc)"; exit 1; fi

# The same for the test helpers' feature.
RUN rc=0; grep -a -q 'HPRS_TESTING_FEATURE_BUILD' /out/horizon-prism-rs || rc=$?; \
    if [ "$rc" -eq 0 ]; then echo 'refusing: this binary carries the testing feature'; exit 1; fi; \
    if [ "$rc" -ne 1 ]; then echo "testing check: grep failed ($rc)"; exit 1; fi

# Writable data dir for kryphocron at-rest state, owned by distroless nonroot (65532).
RUN mkdir -p /out/data

# ---- the libraries' licences ----
FROM rust:1.90-bookworm AS licences
RUN cargo install cargo-about --locked --version 0.9.3 --features cli
WORKDIR /build
COPY horizon-prism-rs/ ./
RUN python3 scripts/rust-licenses.py /RUST-LICENSES.txt

# ---- runtime ----
FROM gcr.io/distroless/cc-debian12:nonroot

WORKDIR /app
COPY --from=builder /out/horizon-prism-rs /app/horizon-prism-rs
COPY --from=builder --chown=65532:65532 /out/data /app/data
COPY LICENSE THIRD-PARTY-NOTICES.md /app/
COPY --from=licences /RUST-LICENSES.txt /app/RUST-LICENSES.txt

USER nonroot:nonroot
EXPOSE 3030 9091

ENTRYPOINT ["/app/horizon-prism-rs"]
CMD ["serve"]

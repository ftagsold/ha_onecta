# Multi-stage build for the ha-onecta bridge.
# The headless-browser login needs Node + a Chromium, so the runtime image is
# the Playwright base (Node + browsers preinstalled). The Rust binary is built
# separately and copied in.
#
# Build:  podman build -t ha-onecta .
# Run:    podman compose up -d        (or: docker compose up -d)

FROM docker.io/library/rust:1.100-slim AS builder
WORKDIR /build
# Cache dependencies first.
COPY Cargo.toml Cargo.lock* ./
RUN mkdir src && echo 'fn main() {}' > src/main.rs && cargo build --release || true
# Build the real sources.
COPY src ./src
RUN touch src/main.rs && cargo build --release

# Runtime: Playwright image (matches playwright-core 1.49.1) with Chromium.
FROM mcr.microsoft.com/playwright:v1.49.1-noble
WORKDIR /app
# Install the browser login engine's JS dependencies (playwright-core; tesseract.js optional).
COPY browser/package.json browser/package-lock.json* /app/browser/
RUN cd /app/browser && npm install --omit=dev --no-audit --no-fund
COPY browser/ /app/browser/
COPY --from=builder /build/target/release/ha-onecta /usr/local/bin/ha-onecta

ENV TOKEN_STORE_PATH=/data/tokens.json \
    BROWSER_LOGIN_SCRIPT=/app/browser/login.js \
    NODE_BIN=node
VOLUME ["/data"]
ENTRYPOINT ["/usr/local/bin/ha-onecta"]

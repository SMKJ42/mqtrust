FROM debian:bookworm AS builder

RUN apt-get update && apt-get install -y \
  curl \
  build-essential \
  pkg-config \
  libssl-dev \
  libsqlite3-dev \
  ca-certificates

RUN curl https://sh.rustup.rs -sSf | sh -s -- -y && \
    . "$HOME/.cargo/env" && \
    cargo --version

# seems redundant but fixes path issues from curl install
ENV PATH="/root/.cargo/bin:$PATH"

WORKDIR /app
COPY . .

RUN cargo build --release

FROM debian:bookworm-slim

RUN apt-get update && apt-get install -y sqlite3 --no-install-recommends && rm -rf /var/lib/apt/lists/*

# Copy executable
COPY --from=builder /app/target/release/mqtrust /usr/local/bin/mqtrust

ENTRYPOINT [ "sh", "-c", "mqtrust" ]
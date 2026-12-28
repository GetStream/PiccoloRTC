FROM rust:1.92.0-bookworm AS rust-builder
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
COPY third_party ./third_party
COPY bench/webrtc-compare/piccolo-peer ./bench/webrtc-compare/piccolo-peer
RUN cargo build --release --manifest-path bench/webrtc-compare/piccolo-peer/Cargo.toml

FROM golang:1.27.4-bookworm AS go-builder
WORKDIR /src
COPY go/go.mod go/go.sum ./go/
COPY examples/showcase/sfu/go.mod examples/showcase/sfu/go.sum ./examples/showcase/sfu/
RUN echo "precedence ::ffff:0:0/96 100" >> /etc/gai.conf \
    && cd examples/showcase/sfu \
    && GODEBUG=netdns=cgo go mod download
COPY go ./go
COPY examples/showcase/sfu ./examples/showcase/sfu
RUN cd examples/showcase/sfu && go build -o /out/showcase-sfu .

FROM node:22.24.0-bookworm-slim AS runtime
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    coturn \
    espeak-ng \
    ffmpeg \
    gcc \
    iproute2 \
    iptables \
    python3 \
    python3-dev \
    python3-pip \
    python3-venv \
    && rm -rf /var/lib/apt/lists/*

RUN python3 -m venv /opt/venv \
    && /opt/venv/bin/pip install --no-cache-dir numpy==2.4.6 scipy==1.17.1 pesq==0.0.4 pystoi==0.4.1
ENV PATH="/opt/venv/bin:${PATH}"

WORKDIR /opt/bench
COPY bench/webrtc-compare/webrtc-peer/package.json ./webrtc-peer/package.json
RUN cd webrtc-peer && npm install --no-audit --no-fund && npx playwright install --with-deps chromium

COPY --from=rust-builder /src/bench/webrtc-compare/piccolo-peer/target/release/piccolo-peer /usr/local/bin/piccolo-peer
COPY --from=go-builder /out/showcase-sfu /usr/local/bin/showcase-sfu
COPY bench/webrtc-compare/webrtc-peer/peer.mjs ./webrtc-peer/peer.mjs
COPY bench/audio_dsp.py ./audio_dsp.py
COPY bench/webrtc-compare/generate_ref.py bench/webrtc-compare/orchestrator.py bench/webrtc-compare/score.py bench/webrtc-compare/test_score.py ./

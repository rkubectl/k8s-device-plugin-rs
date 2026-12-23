# syntax=docker/dockerfile:1
# Build from the workspace root with the kubelet submodule present.
FROM rust:1.98-slim AS build
ARG TARGETARCH
RUN test "$TARGETARCH" = arm64
ADD --checksum=sha256:8ce448e40add804c5ed7be3fffe6d0e821d62afe4206c3241dad5c1266434d93 https://github.com/nats-io/nats-server/releases/download/v2.15.4/nats-server-v2.15.4-linux-arm64.tar.gz /nats.tar.gz
WORKDIR /src
COPY . .
RUN mkdir /out && tar -xzf /nats.tar.gz -C /out --strip-components=1 nats-server-v2.15.4-linux-arm64/nats-server \
    && K8S_OPENAPI_ENABLED_VERSION=1.37 cargo build --locked --release \
        -p k8s-device-plugin-dra --example nats_fabric --example shared_fabric --example liveness_probe \
    && cp target/release/examples/shared_fabric /out/k8s-device-plugin-dra-example \
    && cp target/release/examples/liveness_probe /out/k8s-device-plugin-dra-liveness \
    && cp target/release/examples/nats_fabric /out/

FROM debian:trixie-slim
COPY --from=build /out/ /usr/local/bin/
ENTRYPOINT ["/usr/local/bin/k8s-device-plugin-dra-example"]

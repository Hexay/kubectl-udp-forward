# Relay image: a stdlib-only binary started inside the target pod.
FROM --platform=$BUILDPLATFORM golang:1.26 AS build
ARG TARGETOS TARGETARCH
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -ldflags="-s -w" -o /out/udp-forward-relay ./cmd/udp-forward-relay

FROM scratch
COPY --from=build /out/udp-forward-relay /udp-forward-relay
USER 65532:65532
ENTRYPOINT ["/udp-forward-relay"]

# Relay image: the same binary, run as `relay` inside the target pod.
FROM --platform=$BUILDPLATFORM golang:1.26 AS build
ARG TARGETOS TARGETARCH
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -ldflags="-s -w" -o /out/kubectl-udp_forward ./cmd/kubectl-udp_forward

FROM scratch
COPY --from=build /out/kubectl-udp_forward /kubectl-udp_forward
USER 65532:65532
ENTRYPOINT ["/kubectl-udp_forward"]
CMD ["relay"]

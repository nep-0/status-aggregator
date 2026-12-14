FROM --platform=$BUILDPLATFORM golang:1.27.5 AS build

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG TARGETOS
ARG TARGETARCH
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -ldflags="-s -w" -o /out/status-aggregator ./cmd/status-aggregator \
    && mkdir -p /out/status-data \
    && chmod 0770 /out/status-data

FROM gcr.io/distroless/static-debian13:nonroot

COPY --from=build /out/status-aggregator /status-aggregator
COPY --from=build --chown=nonroot:nonroot /out/status-data /var/lib/status-aggregator
USER nonroot:nonroot
EXPOSE 8080
ENTRYPOINT ["/status-aggregator"]
CMD ["-config", "/etc/status-aggregator/config.yaml"]

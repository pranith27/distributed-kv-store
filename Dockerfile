# syntax=docker/dockerfile:1

# ---- build stage ----
FROM golang:1.23-alpine AS build

WORKDIR /src

# Download modules first so this layer is cached unless go.mod/go.sum change.
COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/kvnode ./cmd/kvnode \
 && CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/kvclient ./cmd/kvclient

# ---- runtime stage ----
FROM alpine:3.20

RUN apk add --no-cache ca-certificates \
 && addgroup -S kvstore && adduser -S kvstore -G kvstore \
 && mkdir -p /data && chown kvstore:kvstore /data

COPY --from=build /out/kvnode /usr/local/bin/kvnode
COPY --from=build /out/kvclient /usr/local/bin/kvclient

USER kvstore
VOLUME ["/data"]

# Raft transport, HTTP API, gRPC API.
EXPOSE 7000 8080 9090

ENTRYPOINT ["kvnode"]
CMD ["-data-dir", "/data"]

# syntax=docker/dockerfile:1

FROM --platform=$BUILDPLATFORM golang:1.25-alpine AS builder

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY api ./api
COPY cmd ./cmd
COPY deploy ./deploy
COPY internal ./internal
COPY migrations ./migrations

ARG TARGETOS=linux
ARG TARGETARCH

RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} \
    go build -trimpath -ldflags="-s -w" -o /out/miniacp ./cmd/miniacp

FROM alpine:3.21

RUN apk add --no-cache ca-certificates tzdata \
    && addgroup -S -g 10001 miniacp \
    && adduser -S -D -H -u 10001 -G miniacp miniacp

COPY --from=builder /out/miniacp /usr/local/bin/miniacp

USER 10001:10001
EXPOSE 8080 8081 8082

ENTRYPOINT ["/usr/local/bin/miniacp"]

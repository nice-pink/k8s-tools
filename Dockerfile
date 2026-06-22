FROM golang:1.22-alpine AS builder

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" \
    -o /out/deploy-observer ./cmd/deploy-observer

# ----

FROM alpine:3.19

# bash is required for script execution (distroless does not include bash).
RUN apk add --no-cache bash ca-certificates && \
    addgroup -g 1000 observer && \
    adduser -D -u 1000 -G observer observer

USER 1000:1000

COPY --from=builder /out/deploy-observer /usr/local/bin/deploy-observer

ENTRYPOINT ["/usr/local/bin/deploy-observer"]

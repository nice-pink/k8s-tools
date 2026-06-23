FROM cgr.dev/chainguard/go:latest AS builder

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" \
    -o /out/deploy-observer ./cmd/deploy-observer

# ----
# wolfi-base (not static/distroless) because deploy-observer executes playbook
# scripts under bash — see internal/executor/executor.go.

FROM cgr.dev/chainguard/wolfi-base:latest

RUN apk add --no-cache bash ca-certificates

USER 65532:65532

COPY --from=builder /out/deploy-observer /usr/local/bin/deploy-observer

ENTRYPOINT ["/usr/local/bin/deploy-observer"]

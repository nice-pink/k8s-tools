FROM cgr.dev/chainguard/go:latest AS builder

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" \
    -o /out/pod-killer ./cmd/pod-killer

# ----
# static base: pod-killer is a self-contained Go binary with no shell/exec
# dependency. ca-certificates are bundled, runs as nonroot (65532) by default.

FROM cgr.dev/chainguard/static:latest

COPY --from=builder /out/pod-killer /usr/local/bin/pod-killer

ENTRYPOINT ["/usr/local/bin/pod-killer"]

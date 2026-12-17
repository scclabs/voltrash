# Build the manager binary natively on $BUILDPLATFORM and cross-compile for $TARGETOS/$TARGETARCH.
# Override BASE_IMAGE to build from another registry, e.g. docker.io/library/golang:1.26
ARG BASE_IMAGE=golang:1.26.12@sha256:5f240956f965ebed294243ca174e775f8357e25d3a7bce8923d69c0909b08f7f
FROM --platform=$BUILDPLATFORM ${BASE_IMAGE} AS builder
ARG TARGETOS=linux
ARG TARGETARCH

WORKDIR /workspace
# Copy the Go Modules manifests first to maximize layer caching.
COPY go.mod go.sum ./
RUN --mount=type=cache,id=gomod,target=/go/pkg/mod \
    GOMODCACHE=/go/pkg/mod go mod download

# Copy only the Go source directories needed to build ./cmd.
COPY api/ api/
COPY cmd/ cmd/
COPY internal/ internal/

# Cross-compile natively on the host architecture with BuildKit caches and stripped symbols.
RUN --mount=type=cache,id=gomod,target=/go/pkg/mod \
    --mount=type=cache,id=gobuild-${TARGETOS:-linux}-${TARGETARCH:-native},target=/root/.cache/go-build \
    GOMODCACHE=/go/pkg/mod GOCACHE=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=${TARGETOS:-linux} GOARCH=${TARGETARCH} \
    go build -trimpath -ldflags="-s -w" -o manager ./cmd

# Use distroless as minimal base image to package the manager binary
# Refer to https://github.com/GoogleContainerTools/distroless for more details
FROM gcr.io/distroless/static:nonroot@sha256:8ce6dd87e9823c5b48dcfb2c8604714ccb351ce59607327bcc4957448da279b5
LABEL org.opencontainers.image.title="voltrash" \
      org.opencontainers.image.description="Kubernetes persistent volume recycle bin operator" \
      org.opencontainers.image.source="https://github.com/scclabs/voltrash" \
      org.opencontainers.image.licenses="Apache-2.0"
WORKDIR /
COPY --from=builder /workspace/manager .
USER 65532:65532

ENTRYPOINT ["/manager"]

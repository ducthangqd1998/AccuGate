FROM --platform=$BUILDPLATFORM golang:1.27.5-alpine@sha256:116c17d8c68fa18fe4d06e6701246279c4640780f2b45d91282fa33b3bc8e3b1 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
ARG VERSION=dev
ARG REVISION=unknown
# The build stage runs natively and cross-compiles for the target platform.
ARG TARGETOS=linux
ARG TARGETARCH
RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -mod=readonly -buildvcs=false -trimpath \
    -ldflags="-s -w -X github.com/ducthangqd1998/AccuGate/internal/version.Version=${VERSION} -X github.com/ducthangqd1998/AccuGate/internal/version.Revision=${REVISION}" \
    -o /accugate ./cmd/accugate

FROM scratch
COPY --from=build /accugate /accugate
USER 65532:65532
EXPOSE 9091
ENTRYPOINT ["/accugate"]
CMD ["-config", "/etc/accugate/accugate.yaml"]

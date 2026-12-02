FROM golang:1.27.4-alpine@sha256:70bd7ddea8b6cbe5d6943cde279d6b67feb10cc924fb9100d1d8757c1575b280 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
RUN CGO_ENABLED=0 go build -mod=readonly -buildvcs=false -trimpath -ldflags="-s -w" -o /accugate ./cmd/accugate

FROM scratch
COPY --from=build /accugate /accugate
USER 65532:65532
EXPOSE 9091
ENTRYPOINT ["/accugate"]
CMD ["-config", "/etc/accugate/accugate.yaml"]

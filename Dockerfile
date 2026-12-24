ARG GO_VERSION=1.27.5
FROM --platform=$BUILDPLATFORM golang:${GO_VERSION}-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
ARG TARGETOS TARGETARCH
ARG VERSION=dev
ARG COMMIT=unknown
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath \
    -ldflags="-s -w -X github.com/d1ys3nk0/mag/internal/buildinfo.Version=$VERSION -X github.com/d1ys3nk0/mag/internal/buildinfo.Commit=$COMMIT" \
    -o /mag ./cmd/mag

FROM scratch
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=build /mag /mag
ENV MAG_HOME=/data MAG_CREDENTIAL_STORE=file MAG_CONFIG=/config.yaml
USER 65532:65532
EXPOSE 8080
ENTRYPOINT ["/mag"]
CMD ["run"]

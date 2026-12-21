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
    -ldflags="-s -w -X github.com/d1ys3nk0/stp/internal/buildinfo.Version=$VERSION -X github.com/d1ys3nk0/stp/internal/buildinfo.Commit=$COMMIT" \
    -o /stp ./cmd/stp

FROM scratch
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=build /stp /stp
ENV STP_HOME=/data STP_CREDENTIAL_STORE=file
USER 65532:65532
EXPOSE 8080
ENTRYPOINT ["/stp"]
CMD ["run", "main", "--host", "0.0.0.0"]

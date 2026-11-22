FROM --platform=$BUILDPLATFORM golang:1.25.5-bookworm AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG TARGETOS TARGETARCH
RUN --mount=type=cache,target=/root/.cache/go-build mkdir -p /out/state && CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -ldflags="-s -w" -o /out/orunara ./cmd/orunara
RUN ./ops/notices.sh /out/licenses
FROM alpine:3.22.2
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=build --chown=65532:65532 /out/state /state
COPY --from=build /out/orunara /usr/local/bin/orunara
COPY --from=build /out/licenses /usr/share/licenses/orunara
USER 65532:65532
ENV ORUNARA_STATE=/state LISTEN=:8080
ENTRYPOINT ["orunara"]
CMD ["serve"]

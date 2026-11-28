# Imagen mínima del relay Onyx para cualquier host (VPS, contenedor, etc.).
# Para GitHub Actions no es necesaria (el workflow compila directamente).

FROM golang:1.22-alpine AS builder
WORKDIR /src
COPY go.mod ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/relay ./cmd/relay

FROM gcr.io/distroless/static-debian12:nonroot
WORKDIR /
COPY --from=builder /out/relay /relay
USER nonroot:nonroot
ENTRYPOINT ["/relay"]

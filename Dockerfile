# syntax=docker/dockerfile:1

# Etapa de build: contém o compilador e é descartada ao final.
FROM golang:1.27.5-alpine AS build
WORKDIR /src

# go.mod antes do código: as dependências só são baixadas de novo se ele mudar.
# O curinga torna go.sum opcional, pois ainda não há dependências externas.
COPY go.mod go.sum* ./
RUN go mod download

COPY . .

# Executável a compilar: nome de uma pasta em cmd/ (ex.: api).
ARG SERVICE
RUN --mount=type=cache,target=/root/.cache/go-build \
    test -n "$SERVICE" && \
    CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/app "./cmd/$SERVICE"

# Etapa final: somente o executável, sem root.
FROM alpine:3.25.1
COPY --from=build /out/app /app
USER 65532:65532
ENTRYPOINT ["/app"]

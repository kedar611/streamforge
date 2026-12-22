FROM golang:1.26 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -o /out/ ./cmd/...
FROM alpine:3
WORKDIR /app
COPY --from=build /out/ /usr/local/bin/
COPY dashboard/dist/ dashboard/dist/
COPY examples/ examples/
RUN mkdir -p data && chown 10001:10001 data
USER 10001:10001
CMD ["coordinator"]

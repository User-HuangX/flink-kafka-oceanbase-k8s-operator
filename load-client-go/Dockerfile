FROM golang:1.23-alpine AS builder
WORKDIR /app
COPY go.mod ./
COPY main.go ./
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -ldflags="-s -w" -o load-client .

FROM scratch
COPY --from=builder /app/load-client /load-client
ENTRYPOINT ["/load-client"]

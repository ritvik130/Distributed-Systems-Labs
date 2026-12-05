FROM golang:1.27.3 AS builder

WORKDIR /app

COPY go.mod ./
COPY . .

RUN CGO_ENABLED=0 GOOS=linux go build -o chord .
RUN mkdir -p /data/primary /data/replicas

FROM scratch

COPY --from=builder /app/chord /chord
COPY --from=builder /data /data

ENTRYPOINT ["/chord"]
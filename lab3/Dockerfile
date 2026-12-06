
FROM golang:1.27.3 AS builder

WORKDIR /app

COPY go.mod *.go ./

RUN CGO_ENABLED=0 go build -o /chord .

FROM scratch

COPY --from=builder /chord /chord

ENTRYPOINT ["/chord"]

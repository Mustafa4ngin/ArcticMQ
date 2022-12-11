FROM golang:1.22.3-bookworm

ENTRYPOINT []

WORKDIR /testbed/ArcticMQ

COPY . .

RUN go build -o /usr/local/bin/arcticmq ./cmd/arcticmq

RUN go test ./... -count=1 -timeout=120s